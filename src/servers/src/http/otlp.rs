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

use axum::Extension;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{self, MethodRouter};
use axum_extra::TypedHeader;
use bytes::Bytes;
use common_catalog::consts::{TRACE_TABLE_NAME, TRACE_TABLE_NAME_SESSION_KEY};
use common_error::GREPTIME_DB_HEADER_ERROR_RETRY_HINT;
use common_error::ext::ErrorExt;
use common_telemetry::tracing;
use headers::ContentType;
use mime_guess::mime;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use otel_arrow_rust::proto::opentelemetry::collector::metrics::v1::ExportMetricsServiceRequest;
use pipeline::PipelineWay;
use prost::Message;
use servers_api::error::{self, PipelineSnafu};
use session::context::{Channel, QueryContext};
use session::protocol_ctx::{MetricType, OtlpMetricCtx, ProtocolCtx};
use snafu::prelude::*;

use crate::http::extractor::{
    LogTableName, OtlpMetricOptions, PipelineInfo, SelectInfoWrapper, TraceTableName,
};
use crate::http::header::{
    CONTENT_TYPE_PROTOBUF, CONTENT_TYPE_PROTOBUF_STR, write_cost_header_map,
};
use crate::http::memory_limit::BodyMemoryAccounting;
use crate::metrics::METRIC_HTTP_OPENTELEMETRY_LOGS_ELAPSED;
use crate::query_handler::{
    MetricsIngestOutcome, OpenTelemetryProtocolHandlerRef, PipelineHandler, TraceIngestOutcome,
};
use crate::request_memory_limiter::ServerMemoryLimiter;

#[derive(Clone, prost::Message)]
pub struct GoogleRpcStatus {
    #[prost(int32, tag = "1")]
    pub code: i32,
    #[prost(string, tag = "2")]
    pub message: String,
}

/// Encodes handler errors as protobuf google.rpc.Status for OTLP/HTTP clients.
#[derive(Debug)]
pub(crate) struct OtlpError(error::Error);

type OtlpResult<T> = std::result::Result<T, OtlpError>;

impl From<error::Error> for OtlpError {
    fn from(error: error::Error) -> Self {
        Self(error)
    }
}

fn http_status_to_grpc_code(status: StatusCode) -> tonic::Code {
    match status.as_u16() {
        401 => tonic::Code::Unauthenticated,
        403 => tonic::Code::PermissionDenied,
        404 => tonic::Code::NotFound,
        408 | 504 => tonic::Code::DeadlineExceeded,
        409 => tonic::Code::AlreadyExists,
        413 | 429 => tonic::Code::ResourceExhausted,
        499 => tonic::Code::Cancelled,
        501 => tonic::Code::Unimplemented,
        502 | 503 => tonic::Code::Unavailable,
        400..=499 => tonic::Code::InvalidArgument,
        _ => tonic::Code::Internal,
    }
}

impl IntoResponse for OtlpError {
    fn into_response(self) -> Response {
        error::log_error_if_necessary(&self.0);
        let status = self.0.status_code();
        let http_status = error::status_code_to_http_status(&status);
        let body = GoogleRpcStatus {
            code: http_status_to_grpc_code(http_status) as i32,
            message: self.0.output_msg(),
        };
        (
            http_status,
            [
                (header::CONTENT_TYPE.as_str(), CONTENT_TYPE_PROTOBUF_STR),
                (
                    GREPTIME_DB_HEADER_ERROR_RETRY_HINT,
                    self.0.retry_hint().as_str(),
                ),
            ],
            body.encode_to_vec(),
        )
            .into_response()
    }
}

/// Covers extractor and route middleware rejections before the handler runs.
pub(crate) async fn otlp_error_response_middleware(req: Request, next: Next) -> Response {
    normalize_otlp_error_response(next.run(req).await).await
}

/// Covers rejections from shared middleware before the OTLP router runs.
pub(crate) async fn otlp_path_error_response_middleware(req: Request, next: Next) -> Response {
    if req.uri().path().starts_with("/v1/otlp/") {
        otlp_error_response_middleware(req, next).await
    } else {
        next.run(req).await
    }
}

async fn normalize_otlp_error_response(resp: Response) -> Response {
    let status = resp.status();
    if (!status.is_client_error() && !status.is_server_error())
        || resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|media| media.trim().eq_ignore_ascii_case(CONTENT_TYPE_PROTOBUF_STR))
    {
        return resp;
    }

    let code = http_status_to_grpc_code(status);
    let (mut parts, body) = resp.into_parts();
    let bytes = axum::body::to_bytes(body, 64 * 1024)
        .await
        .unwrap_or_default();
    let json = serde_json::from_slice::<serde_json::Value>(&bytes).ok();
    let message = json
        .as_ref()
        .and_then(|value| value.get("error")?.as_str())
        .or_else(|| std::str::from_utf8(&bytes).ok())
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| status.canonical_reason().unwrap_or_default());
    let body = GoogleRpcStatus {
        code: code as i32,
        message: message.to_string(),
    };
    parts
        .headers
        .insert(header::CONTENT_TYPE, CONTENT_TYPE_PROTOBUF.clone());
    parts.headers.remove(header::CONTENT_LENGTH);
    Response::from_parts(parts, body.encode_to_vec().into())
}

/// Answers an export whose items were all rejected: HTTP 400 with a
/// protobuf `google.rpc.Status`, as the OTLP/HTTP spec requires.
fn rejected_export_response(error_message: Option<String>) -> axum::response::Response {
    let status = GoogleRpcStatus {
        code: tonic::Code::InvalidArgument as i32,
        message: error_message.unwrap_or_default(),
    };
    (
        StatusCode::BAD_REQUEST,
        [(header::CONTENT_TYPE, CONTENT_TYPE_PROTOBUF.as_ref())],
        status.encode_to_vec(),
    )
        .into_response()
}

fn is_json_content_type(content_type: Option<&ContentType>) -> bool {
    match content_type {
        None => false,
        Some(ct) => {
            let mime: mime::Mime = ct.clone().into();
            mime.subtype() == mime::JSON
        }
    }
}

fn content_type_to_string(content_type: Option<&TypedHeader<ContentType>>) -> String {
    content_type
        .map(|h| h.0.to_string())
        .unwrap_or_else(|| "not specified".to_string())
}

#[derive(Clone)]
pub struct OtlpState {
    pub with_metric_engine: bool,
    pub handler: OpenTelemetryProtocolHandlerRef,
}

/// Returns the OTLP/HTTP metrics POST route for routers that mount signals separately.
/// The caller supplies the path, query context and request middleware.
pub fn metrics_route() -> MethodRouter<OtlpState> {
    routing::post(metrics)
}

#[axum_macros::debug_handler]
#[tracing::instrument(skip_all, fields(protocol = "otlp", request_type = "metrics"))]
async fn metrics(
    State(state): State<OtlpState>,
    Extension(mut query_ctx): Extension<QueryContext>,
    http_opts: OtlpMetricOptions,
    content_type: Option<TypedHeader<ContentType>>,
    extensions: http::Extensions,
    bytes: Bytes,
) -> OtlpResult<OtlpMetricsResponse> {
    if is_json_content_type(content_type.as_ref().map(|h| &h.0)) {
        return Err(error::UnsupportedJsonContentTypeSnafu {}.build().into());
    }

    let db = query_ctx.get_db_string();
    query_ctx.set_channel(Channel::Otlp);

    let _timer = crate::metrics::METRIC_HTTP_OPENTELEMETRY_METRICS_ELAPSED
        .with_label_values(&[db.as_str()])
        .start_timer();
    let request = ExportMetricsServiceRequest::decode(bytes).with_context(|_| {
        error::DecodeOtlpRequestSnafu {
            content_type: content_type_to_string(content_type.as_ref()),
        }
    })?;

    let OtlpState {
        with_metric_engine,
        handler,
    } = state;

    query_ctx.set_protocol_ctx(ProtocolCtx::OtlpMetric(OtlpMetricCtx {
        promote_all_resource_attrs: http_opts.promote_all_resource_attrs,
        resource_attrs: http_opts.resource_attrs,
        promote_scope_attrs: http_opts.promote_scope_attrs,
        with_metric_engine,
        // set by the frontend from its config
        resource_info: false,
        store_exemplars: false,
        metric_type: MetricType::Init,
        metric_translation_strategy: http_opts.metric_translation_strategy,
    }));
    let query_ctx = Arc::new(query_ctx);

    let memory_limiter = extensions
        .get::<ServerMemoryLimiter>()
        .cloned()
        .map(|limiter| {
            let held_bytes = extensions
                .get::<BodyMemoryAccounting>()
                .map_or(0, BodyMemoryAccounting::reserved_bytes);
            (limiter, held_bytes)
        });
    match handler.metrics(request, query_ctx, memory_limiter).await {
        Ok(outcome) => {
            if outcome.accepted_data_points == 0 && outcome.rejected_data_points > 0 {
                Ok(OtlpMetricsResponse::Failure(outcome))
            } else if outcome.rejected_data_points > 0 || outcome.error_message.is_some() {
                Ok(OtlpMetricsResponse::PartialSuccess(outcome))
            } else {
                Ok(OtlpMetricsResponse::FullSuccess(outcome))
            }
        }
        Err(error::Error::InvalidOtlpMetricInput { reason }) => {
            Ok(OtlpMetricsResponse::Failure(MetricsIngestOutcome {
                error_message: Some(reason),
                ..Default::default()
            }))
        }
        Err(error) => Err(error.into()),
    }
}

#[axum_macros::debug_handler]
#[tracing::instrument(skip_all, fields(protocol = "otlp", request_type = "traces"))]
pub(crate) async fn traces(
    State(state): State<OtlpState>,
    TraceTableName(table_name): TraceTableName,
    pipeline_info: PipelineInfo,
    Extension(mut query_ctx): Extension<QueryContext>,
    content_type: Option<TypedHeader<ContentType>>,
    bytes: Bytes,
) -> OtlpResult<OtlpTraceResponse> {
    if is_json_content_type(content_type.as_ref().map(|h| &h.0)) {
        return Err(error::UnsupportedJsonContentTypeSnafu {}.build().into());
    }

    let db = query_ctx.get_db_string();
    let table_name = table_name.unwrap_or_else(|| TRACE_TABLE_NAME.to_string());

    query_ctx.set_channel(Channel::Otlp);
    query_ctx.set_extension(TRACE_TABLE_NAME_SESSION_KEY, &table_name);

    let query_ctx = Arc::new(query_ctx);
    let _timer = crate::metrics::METRIC_HTTP_OPENTELEMETRY_TRACES_ELAPSED
        .with_label_values(&[db.as_str()])
        .start_timer();
    let request = ExportTraceServiceRequest::decode(bytes).with_context(|_| {
        error::DecodeOtlpRequestSnafu {
            content_type: content_type_to_string(content_type.as_ref()),
        }
    })?;

    let pipeline = PipelineWay::from_name_and_default(
        pipeline_info.pipeline_name.as_deref(),
        pipeline_info.pipeline_version.as_deref(),
        None,
    )
    .context(PipelineSnafu)?;

    let pipeline_params = pipeline_info.pipeline_params;

    let OtlpState { handler, .. } = state;

    // here we use nightly feature `trait_upcasting` to convert handler to
    // pipeline_handler
    let pipeline_handler: Arc<dyn PipelineHandler + Send + Sync> = handler.clone();

    handler
        .traces(
            pipeline_handler,
            request,
            pipeline,
            pipeline_params,
            table_name,
            query_ctx,
        )
        .await
        .map_err(OtlpError)
        .map(|outcome| {
            if outcome.accepted_spans == 0 && outcome.rejected_spans > 0 {
                OtlpTraceResponse::Failure(outcome)
            } else if outcome.rejected_spans > 0 || outcome.error_message.is_some() {
                OtlpTraceResponse::PartialSuccess(outcome)
            } else {
                OtlpTraceResponse::FullSuccess(outcome)
            }
        })
}

#[axum_macros::debug_handler]
#[tracing::instrument(skip_all, fields(protocol = "otlp", request_type = "logs"))]
pub(crate) async fn logs(
    State(state): State<OtlpState>,
    Extension(mut query_ctx): Extension<QueryContext>,
    pipeline_info: PipelineInfo,
    LogTableName(tablename): LogTableName,
    SelectInfoWrapper(select_info): SelectInfoWrapper,
    content_type: Option<TypedHeader<ContentType>>,
    bytes: Bytes,
) -> OtlpResult<OtlpResponse<ExportLogsServiceResponse>> {
    if is_json_content_type(content_type.as_ref().map(|h| &h.0)) {
        return Err(error::UnsupportedJsonContentTypeSnafu {}.build().into());
    }

    let tablename = tablename.unwrap_or_else(|| "opentelemetry_logs".to_string());
    let db = query_ctx.get_db_string();
    query_ctx.set_channel(Channel::Otlp);
    let query_ctx = Arc::new(query_ctx);
    let _timer = METRIC_HTTP_OPENTELEMETRY_LOGS_ELAPSED
        .with_label_values(&[db.as_str()])
        .start_timer();
    let request = ExportLogsServiceRequest::decode(bytes).with_context(|_| {
        error::DecodeOtlpRequestSnafu {
            content_type: content_type_to_string(content_type.as_ref()),
        }
    })?;

    let pipeline = PipelineWay::from_name_and_default(
        pipeline_info.pipeline_name.as_deref(),
        pipeline_info.pipeline_version.as_deref(),
        Some(PipelineWay::OtlpLogDirect(Box::new(select_info))),
    )
    .context(PipelineSnafu)?;
    let pipeline_params = pipeline_info.pipeline_params;

    let OtlpState { handler, .. } = state;

    // here we use nightly feature `trait_upcasting` to convert handler to
    // pipeline_handler
    let pipeline_handler: Arc<dyn PipelineHandler + Send + Sync> = handler.clone();
    handler
        .logs(
            pipeline_handler,
            request,
            pipeline,
            pipeline_params,
            tablename,
            query_ctx,
        )
        .await
        .map_err(OtlpError)
        .map(|o| OtlpResponse {
            resp_body: ExportLogsServiceResponse {
                partial_success: None,
            },
            write_cost: o.iter().map(|o| o.meta.cost).sum(),
        })
}

pub struct OtlpResponse<T: Message> {
    resp_body: T,
    write_cost: usize,
}

pub enum OtlpMetricsResponse {
    FullSuccess(MetricsIngestOutcome),
    PartialSuccess(MetricsIngestOutcome),
    Failure(MetricsIngestOutcome),
}

impl IntoResponse for OtlpMetricsResponse {
    fn into_response(self) -> axum::response::Response {
        match self {
            OtlpMetricsResponse::FullSuccess(outcome) => {
                let mut header_map = write_cost_header_map(outcome.write_cost);
                header_map.insert(header::CONTENT_TYPE, CONTENT_TYPE_PROTOBUF.clone());
                let body = ExportMetricsServiceResponse {
                    partial_success: None,
                };
                (header_map, body.encode_to_vec()).into_response()
            }
            OtlpMetricsResponse::PartialSuccess(outcome) => {
                let mut header_map = write_cost_header_map(outcome.write_cost);
                header_map.insert(header::CONTENT_TYPE, CONTENT_TYPE_PROTOBUF.clone());
                let body = ExportMetricsServiceResponse {
                    partial_success: Some(ExportMetricsPartialSuccess {
                        rejected_data_points: outcome.rejected_data_points,
                        error_message: outcome.error_message.unwrap_or_default(),
                    }),
                };
                (header_map, body.encode_to_vec()).into_response()
            }
            OtlpMetricsResponse::Failure(outcome) => {
                rejected_export_response(outcome.error_message)
            }
        }
    }
}

impl<T: Message> IntoResponse for OtlpResponse<T> {
    fn into_response(self) -> axum::response::Response {
        let mut header_map = write_cost_header_map(self.write_cost);
        header_map.insert(header::CONTENT_TYPE, CONTENT_TYPE_PROTOBUF.clone());

        (header_map, self.resp_body.encode_to_vec()).into_response()
    }
}

pub enum OtlpTraceResponse {
    FullSuccess(TraceIngestOutcome),
    PartialSuccess(TraceIngestOutcome),
    Failure(TraceIngestOutcome),
}

impl IntoResponse for OtlpTraceResponse {
    fn into_response(self) -> axum::response::Response {
        match self {
            OtlpTraceResponse::FullSuccess(outcome) => {
                let mut header_map = write_cost_header_map(outcome.write_cost);
                header_map.insert(header::CONTENT_TYPE, CONTENT_TYPE_PROTOBUF.clone());
                let body = ExportTraceServiceResponse {
                    partial_success: None,
                };
                (header_map, body.encode_to_vec()).into_response()
            }
            OtlpTraceResponse::PartialSuccess(outcome) => {
                let mut header_map = write_cost_header_map(outcome.write_cost);
                header_map.insert(header::CONTENT_TYPE, CONTENT_TYPE_PROTOBUF.clone());
                let body = ExportTraceServiceResponse {
                    partial_success: outcome.error_message.map(|error_message| {
                        ExportTracePartialSuccess {
                            rejected_spans: outcome.rejected_spans as i64,
                            error_message,
                        }
                    }),
                };
                (header_map, body.encode_to_vec()).into_response()
            }
            OtlpTraceResponse::Failure(outcome) => rejected_export_response(outcome.error_message),
        }
    }
}

#[cfg(test)]
mod tests;
