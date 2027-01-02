// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;

use arrow_schema::ArrowError;
use auth::UserProviderRef;
use common_error::ext::{ErrorExt, RetryHint};
use common_error::status_code::with_error_metadata;
use common_telemetry::error;
use futures::SinkExt;
use otel_arrow_rust::Consumer;
use otel_arrow_rust::error::Error as OtelArrowError;
use otel_arrow_rust::proto::opentelemetry::arrow::v1::arrow_metrics_service_server::ArrowMetricsService;
use otel_arrow_rust::proto::opentelemetry::arrow::v1::{
    BatchArrowRecords, BatchStatus, StatusCode as ArrowStatusCode,
};
use otel_arrow_rust::proto::opentelemetry::collector::metrics::v1::ExportMetricsServiceRequest;
use otel_arrow_rust::proto::opentelemetry::metrics::v1::metric;
use session::protocol_ctx::{OtlpMetricCtx, ProtocolCtx};
use snafu::IntoError;
use tonic::metadata::{Entry, MetadataValue};
use tonic::service::Interceptor;
use tonic::{Request, Response, Status, Streaming};

use crate::error;
use crate::grpc::context_auth;
use crate::grpc::memory_limit::PreDecodeMemoryReservation;
use crate::query_handler::{MetricsIngestOutcome, OpenTelemetryProtocolHandlerRef};
use crate::request_memory_limiter::ServerMemoryLimiter;

const EXPONENTIAL_HISTOGRAM_UNSUPPORTED: &str = "OTel Arrow exponential histograms are unsupported because the Arrow wire format omits zero_threshold";

pub struct OtelArrowServiceHandler<T> {
    handler: T,
    user_provider: Option<UserProviderRef>,
}

impl<T> OtelArrowServiceHandler<T> {
    pub fn new(handler: T, user_provider: Option<UserProviderRef>) -> Self {
        Self {
            handler,
            user_provider,
        }
    }
}

/// Removes unsupported Arrow histograms before ingestion, preserving other metrics.
fn remove_exponential_histograms(request: &mut ExportMetricsServiceRequest) -> bool {
    let mut has_data_points = false;
    for scope in request
        .resource_metrics
        .iter_mut()
        .flat_map(|resource| &mut resource.scope_metrics)
    {
        scope.metrics.retain(|item| {
            if let Some(metric::Data::ExponentialHistogram(histogram)) = &item.data {
                has_data_points |= !histogram.data_points.is_empty();
                false
            } else {
                true
            }
        });
    }
    has_data_points
}

fn batch_status(
    batch_id: i64,
    outcome: MetricsIngestOutcome,
    has_exponential_histogram_data_points: bool,
) -> BatchStatus {
    let status_code = if outcome.accepted_data_points == 0
        && (outcome.rejected_data_points > 0 || has_exponential_histogram_data_points)
    {
        ArrowStatusCode::InvalidArgument
    } else {
        ArrowStatusCode::Ok
    };
    let status_message = if has_exponential_histogram_data_points {
        EXPONENTIAL_HISTOGRAM_UNSUPPORTED.to_string()
    } else {
        outcome.error_message.unwrap_or_default()
    };
    BatchStatus {
        batch_id,
        status_code: status_code as i32,
        status_message,
    }
}

fn decode_error(err: OtelArrowError) -> error::Error {
    let reason = match &err {
        OtelArrowError::EmptyBatch { .. } => "empty OTel Arrow batch",
        OtelArrowError::UnsupportedPayloadType { .. } => "unsupported OTel Arrow payload type",
        OtelArrowError::BuildStreamReader { source, .. }
        | OtelArrowError::ReadRecordBatch { source, .. } => match source {
            ArrowError::IpcError(_) | ArrowError::ParseError(_) => "invalid Arrow IPC stream",
            ArrowError::IoError(_, e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                "truncated Arrow IPC stream"
            }
            _ => return error::HandleOtelArrowRequestSnafu.into_error(err),
        },
        _ => return error::HandleOtelArrowRequestSnafu.into_error(err),
    };
    error::InvalidOtlpMetricInputSnafu { reason }.build()
}

#[async_trait::async_trait]
impl ArrowMetricsService for OtelArrowServiceHandler<OpenTelemetryProtocolHandlerRef> {
    type ArrowMetricsStream = futures::channel::mpsc::Receiver<Result<BatchStatus, Status>>;
    async fn arrow_metrics(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowMetricsStream>, Status> {
        let (mut sender, receiver) = futures::channel::mpsc::channel(100);

        let (headers, extensions, mut incoming_requests) = request.into_parts();

        // OTEL Arrow is currently used only for external ingestion. Its service bypasses
        // the frontend router middleware, so even the internal listener defaults to
        // Channel::Grpc and remains rate-limited. Before using this path internally,
        // propagate the server-owned Channel::Internal marker to this service.
        let query_ctx =
            context_auth::create_query_context_from_grpc_metadata(&headers, &extensions)?;
        context_auth::check_auth(self.user_provider.clone(), &headers, query_ctx.clone()).await?;
        let query_ctx = {
            let mut ctx = query_ctx.fork();
            ctx.set_protocol_ctx(ProtocolCtx::OtlpMetric(OtlpMetricCtx::default()));
            Arc::new(ctx)
        };

        let handler = self.handler.clone();
        let memory_limiter = extensions.get::<ServerMemoryLimiter>().cloned();
        let decode_reservation = extensions.get::<PreDecodeMemoryReservation>().cloned();

        // handles incoming requests
        common_runtime::spawn_global(async move {
            let mut consumer = Consumer::default();
            while let Some(batch_res) = incoming_requests.message().await.transpose() {
                let mut batch = match batch_res {
                    Ok(batch) => batch,
                    Err(e) => {
                        error!(
                            "Failed to receive batch from otel-arrow client, error: {}",
                            e
                        );
                        let _ = sender.send(Err(e)).await;
                        return;
                    }
                };
                let batch_id = batch.batch_id;
                let mut request = match consumer.consume_metrics_batches(&mut batch) {
                    Ok(request) => request,
                    Err(e) => {
                        let _ = sender.send(Err(decode_error(e).into())).await;
                        return;
                    }
                };
                let has_exponential_histogram_data_points =
                    remove_exponential_histograms(&mut request);
                let memory_limiter = memory_limiter.clone().map(|limiter| {
                    let held_bytes = decode_reservation
                        .as_ref()
                        .map_or(0, PreDecodeMemoryReservation::reserved_bytes);
                    (limiter, held_bytes)
                });
                let outcome = match handler
                    .metrics(request, query_ctx.clone(), memory_limiter)
                    .await
                {
                    Ok(outcome) => outcome,
                    Err(error::Error::InvalidOtlpMetricInput { reason }) => {
                        let _ = sender
                            .send(Ok(BatchStatus {
                                batch_id,
                                status_code: ArrowStatusCode::InvalidArgument as i32,
                                status_message: reason,
                            }))
                            .await;
                        continue;
                    }
                    Err(e) => {
                        // A terminal status has no batch ID. Earlier batches or part of
                        // this batch may already be committed.
                        let code = e.status_code();
                        let status = with_error_metadata(e.into(), code, RetryHint::NonRetryable);
                        let _ = sender.send(Err(status)).await;
                        return;
                    }
                };
                let batch_status =
                    batch_status(batch_id, outcome, has_exponential_histogram_data_points);
                let _ = sender.send(Ok(batch_status)).await;
            }
        });
        Ok(Response::new(receiver))
    }
}

/// This serves as a workaround for otel-arrow collector's custom header.
#[derive(Clone)]
pub struct HeaderInterceptor;

impl Interceptor for HeaderInterceptor {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if let Ok(Entry::Occupied(mut e)) = request.metadata_mut().entry("grpc-encoding") {
            // This works as a workaround to handle customized compression type (zstdarrow*) in otel-arrow.
            if e.get().as_bytes().starts_with(b"zstdarrow") {
                e.insert(MetadataValue::from_static("zstd"));
            }
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use common_error::status_code::StatusCode;
    use otel_arrow_rust::proto::opentelemetry::arrow::v1::{ArrowPayload, ArrowPayloadType};

    use super::*;

    #[test]
    fn test_decode_error() {
        let metrics = Some(ArrowPayloadType::UnivariateMetrics as i32);
        let unsupported = "unsupported OTel Arrow payload type";
        for (payload_type, record, reason) in [
            (None, vec![], "empty OTel Arrow batch"),
            (Some(ArrowPayloadType::Logs as i32), vec![], unsupported),
            (Some(i32::MAX), vec![], unsupported),
            (metrics, vec![1, 2, 3], "invalid Arrow IPC stream"),
            (
                metrics,
                (-2_i32).to_le_bytes().to_vec(),
                "invalid Arrow IPC stream",
            ),
            (metrics, vec![0xff; 4], "truncated Arrow IPC stream"),
        ] {
            let mut batch = BatchArrowRecords::default();
            if let Some(payload_type) = payload_type {
                batch.arrow_payloads.push(ArrowPayload {
                    r#type: payload_type,
                    record,
                    ..Default::default()
                });
            }
            let err = Consumer::default()
                .consume_metrics_batches(&mut batch)
                .unwrap_err();
            let err = decode_error(err);
            assert_eq!(err.status_code(), StatusCode::InvalidArguments);
            assert_eq!(
                err.output_msg(),
                format!("Invalid OTLP metric input: {reason}")
            );
        }

        let err = otel_arrow_rust::error::BuildStreamReaderSnafu
            .into_error(ArrowError::MemoryError("private details".into()));
        let err = decode_error(err);
        assert_eq!(err.status_code(), StatusCode::Internal);
        assert!(
            err.root_cause()
                .unwrap()
                .to_string()
                .contains("private details")
        );
        let status = Status::from(err);
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), "Internal error: 1003");
    }

    #[test]
    fn removes_arrow_exponential_histograms_and_preserves_other_metrics() {
        use otel_arrow_rust::proto::opentelemetry::metrics::v1::{
            ExponentialHistogram, ExponentialHistogramDataPoint, Gauge, Metric, ResourceMetrics,
            ScopeMetrics,
        };

        let mut request = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![
                        Metric {
                            data: Some(metric::Data::ExponentialHistogram(ExponentialHistogram {
                                data_points: vec![ExponentialHistogramDataPoint::default()],
                                ..Default::default()
                            })),
                            ..Default::default()
                        },
                        Metric {
                            data: Some(metric::Data::Gauge(Gauge::default())),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        assert!(remove_exponential_histograms(&mut request));
        let metrics = &request.resource_metrics[0].scope_metrics[0].metrics;
        assert_eq!(metrics.len(), 1);
        assert!(matches!(metrics[0].data, Some(metric::Data::Gauge(_))));
        assert!(!remove_exponential_histograms(&mut request));
    }

    #[test]
    fn batch_status_explains_arrow_exponential_histogram_limit() {
        for accepted_data_points in [0, 1] {
            let status = batch_status(
                7,
                MetricsIngestOutcome {
                    accepted_data_points,
                    ..Default::default()
                },
                true,
            );
            assert_eq!(7, status.batch_id);
            assert_eq!(
                if accepted_data_points == 0 {
                    ArrowStatusCode::InvalidArgument
                } else {
                    ArrowStatusCode::Ok
                } as i32,
                status.status_code
            );
            assert_eq!(EXPONENTIAL_HISTOGRAM_UNSUPPORTED, status.status_message);
        }
    }
}
