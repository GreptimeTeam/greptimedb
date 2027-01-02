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

mod stream;

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use api::v1::GreptimeRequest;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use async_trait::async_trait;
use bytes::{self, Bytes};
use common_error::ext::{BoxedError, ErrorExt, RetryHint};
use common_error::status_code::{StatusCode, status_to_tonic_code, with_error_metadata};
use common_grpc::flight::do_put::DoPutMetadata;
use common_grpc::flight::{
    FLOW_EXTENSIONS_METADATA_KEY, FlightDecoder, FlightMessage, SNAPSHOT_SEQS_METADATA_KEY,
};
use common_memory_manager::MemoryGuard;
use common_query::{Output, OutputData};
use common_recordbatch::DfRecordBatch;
use common_telemetry::debug;
use common_telemetry::tracing::info_span;
use common_telemetry::tracing_context::{FutureExt, TracingContext};
use datatypes::arrow::datatypes::SchemaRef;
use futures::{Stream, future, ready};
use futures_util::{StreamExt, TryStreamExt};
use prost::Message;
use query::metrics::terminal_recordbatch_metrics_from_plan_if_requested;
use query::options::FlowQueryExtensions;
use session::context::{Channel, QueryContextRef};
use snafu::{IntoError, OptionExt, ResultExt, ensure};
use table::requests::AUTO_CREATE_TABLE_KEY;
use table::table_name::TableName;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::error::{InvalidParameterSnafu, InvalidQuerySnafu, Result, ToJsonSnafu};
pub use crate::grpc::flight::stream::{
    FlightRecordBatchSource, FlightRecordBatchStream, FlightRecordBatchStreamInput,
};
use crate::grpc::greptime_handler::{
    GreptimeRequestHandler, create_query_context, get_request_type,
};
use crate::grpc::memory_limit::PreDecodeMemoryReservation;
use crate::grpc::{FlightCompression, TonicResult, context_auth};
use crate::request_memory_limiter::ServerMemoryLimiter;
use crate::request_memory_metrics::RequestMemoryMetrics;
use crate::{error, hint_headers};

pub type TonicStream<T> = Pin<Box<dyn Stream<Item = TonicResult<T>> + Send + 'static>>;

/// A subset of [FlightService]
#[async_trait]
pub trait FlightCraft: Send + Sync + 'static {
    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> TonicResult<Response<FlightInfo>> {
        let _ = request;
        Err(super::unsupported("Not yet implemented"))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> TonicResult<Response<TonicStream<FlightData>>>;

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> TonicResult<Response<TonicStream<PutResult>>> {
        let _ = request;
        Err(super::unsupported("Not yet implemented"))
    }
}

pub type FlightCraftRef = Arc<dyn FlightCraft>;

pub struct FlightCraftWrapper<T: FlightCraft>(pub T);

impl<T: FlightCraft> From<T> for FlightCraftWrapper<T> {
    fn from(t: T) -> Self {
        Self(t)
    }
}

#[async_trait]
impl FlightCraft for FlightCraftRef {
    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> TonicResult<Response<FlightInfo>> {
        (**self).get_flight_info(request).await
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> TonicResult<Response<TonicStream<FlightData>>> {
        (**self).do_get(request).await
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> TonicResult<Response<TonicStream<PutResult>>> {
        self.as_ref().do_put(request).await
    }
}

#[async_trait]
impl<T: FlightCraft> FlightService for FlightCraftWrapper<T> {
    type HandshakeStream = TonicStream<HandshakeResponse>;

    async fn handshake(
        &self,
        _: Request<Streaming<HandshakeRequest>>,
    ) -> TonicResult<Response<Self::HandshakeStream>> {
        Err(super::unsupported("Not yet implemented"))
    }

    type ListFlightsStream = TonicStream<FlightInfo>;

    async fn list_flights(
        &self,
        _: Request<Criteria>,
    ) -> TonicResult<Response<Self::ListFlightsStream>> {
        Err(super::unsupported("Not yet implemented"))
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> TonicResult<Response<FlightInfo>> {
        self.0.get_flight_info(request).await
    }

    async fn poll_flight_info(
        &self,
        _: Request<FlightDescriptor>,
    ) -> TonicResult<Response<PollInfo>> {
        Err(super::unsupported("Not yet implemented"))
    }

    async fn get_schema(
        &self,
        _: Request<FlightDescriptor>,
    ) -> TonicResult<Response<SchemaResult>> {
        Err(super::unsupported("Not yet implemented"))
    }

    type DoGetStream = TonicStream<FlightData>;

    async fn do_get(&self, request: Request<Ticket>) -> TonicResult<Response<Self::DoGetStream>> {
        self.0.do_get(request).await
    }

    type DoPutStream = TonicStream<PutResult>;

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> TonicResult<Response<Self::DoPutStream>> {
        self.0.do_put(request).await
    }

    type DoExchangeStream = TonicStream<FlightData>;

    async fn do_exchange(
        &self,
        _: Request<Streaming<FlightData>>,
    ) -> TonicResult<Response<Self::DoExchangeStream>> {
        Err(super::unsupported("Not yet implemented"))
    }

    type DoActionStream = TonicStream<arrow_flight::Result>;

    async fn do_action(&self, _: Request<Action>) -> TonicResult<Response<Self::DoActionStream>> {
        Err(super::unsupported("Not yet implemented"))
    }

    type ListActionsStream = TonicStream<ActionType>;

    async fn list_actions(
        &self,
        _: Request<Empty>,
    ) -> TonicResult<Response<Self::ListActionsStream>> {
        Err(super::unsupported("Not yet implemented"))
    }
}

#[async_trait]
impl FlightCraft for GreptimeRequestHandler {
    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> TonicResult<Response<FlightInfo>> {
        // Public Frontend and standalone Flight endpoints must not serve or forward internal
        // Datanode scan-bounds `GetFlightInfo` descriptors, so external clients cannot probe
        // region row bounds or spend Datanode metadata inspection budgets.
        let _ = request;
        Err(super::unsupported("Not yet implemented"))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> TonicResult<Response<TonicStream<FlightData>>> {
        let mut hints = hint_headers::extract_hints(request.metadata());
        hints = hint_headers::validate_public_hints(hints)?;
        hints.extend(extract_flow_extensions(request.metadata())?);
        let snapshot_seqs = extract_snapshot_seqs(request.metadata())?;
        let channel = request
            .extensions()
            .get::<Channel>()
            .copied()
            .unwrap_or(Channel::Grpc);

        let ticket = request.into_inner().ticket;
        let request =
            GreptimeRequest::decode(ticket.as_ref()).context(error::InvalidFlightTicketSnafu)?;
        let query_ctx =
            create_query_context(channel, request.header.as_ref(), hints, snapshot_seqs)?;
        // Validate flow hint syntax at the transport boundary before dispatching the request.
        // This does not authorize or execute anything; `handle_request()` below still performs
        // the normal frontend handling and auth checks before query execution.
        let flow_extensions = FlowQueryExtensions::parse_flow_extensions(&query_ctx.extensions())
            .map_err(BoxedError::new)
            .context(error::OtherSnafu)?;
        let should_emit_terminal_metrics = flow_extensions
            .as_ref()
            .is_some_and(|extensions| extensions.should_collect_region_watermark());

        // The Grpc protocol pass query by Flight. It needs to be wrapped under a span, in order to record stream
        let span = info_span!(
            "GreptimeRequestHandler::do_get",
            protocol = "grpc",
            request_type = get_request_type(&request)
        );
        let flight_compression = self.flight_compression;
        async {
            let query = request.request.context(InvalidQuerySnafu {
                reason: "Expecting non-empty GreptimeRequest.",
            })?;
            self.auth_and_bind_schema(request.header.as_ref(), &query, &query_ctx)
                .await?;
            let output = self.handle_request_with_query_ctx(query, query_ctx.clone());
            let stream = to_flight_data_stream(
                output,
                TracingContext::from_current_span(),
                flight_compression,
                query_ctx,
                should_emit_terminal_metrics,
            );
            Ok(Response::new(stream))
        }
        .trace(span)
        .await
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> TonicResult<Response<TonicStream<PutResult>>> {
        let (headers, extensions, stream) = request.into_parts();

        let decode_reservation = extensions.get::<PreDecodeMemoryReservation>().cloned();
        // Handlers drop each batch before polling the next, so the reservation
        // covers the decoded batch and replaces the per-message charge.
        let limiter = decode_reservation
            .is_none()
            .then(|| extensions.get::<ServerMemoryLimiter>().cloned())
            .flatten();

        let mut query_ctx =
            context_auth::create_query_context_from_grpc_metadata(&headers, &extensions)?;
        // Bulk streams use the same schema-on-write switch as row inserts.
        for (key, value) in hint_headers::extract_hints(&headers) {
            if key == AUTO_CREATE_TABLE_KEY {
                Arc::make_mut(&mut query_ctx).set_extension(key, value);
            }
        }
        context_auth::check_auth(self.user_provider.clone(), &headers, query_ctx.clone()).await?;

        let mut stream = PutRecordBatchRequestStream::new(
            stream,
            query_ctx.current_catalog().to_string(),
            query_ctx.current_schema(),
            limiter,
        )
        .await?;
        stream._decode_reservation = decode_reservation;
        let response = self
            .put_record_batches(stream, query_ctx)
            .and_then(|response| {
                future::ready({
                    serde_json::to_vec(&response)
                        .context(ToJsonSnafu)
                        .map(|x| PutResult {
                            app_metadata: Bytes::from(x),
                        })
                        .map_err(Into::into)
                })
            })
            .boxed();
        Ok(Response::new(response))
    }
}

pub struct PutRecordBatchRequest {
    pub table_name: TableName,
    pub request_id: i64,
    pub timestamp_range: Option<(i64, i64)>,
    pub record_batch: DfRecordBatch,
    pub schema_bytes: Bytes,
    pub flight_data: FlightData,
    pub(crate) _guard: Option<MemoryGuard<RequestMemoryMetrics>>,
}

impl PutRecordBatchRequest {
    fn try_new(
        table_name: TableName,
        record_batch: DfRecordBatch,
        request_id: i64,
        timestamp_range: Option<(i64, i64)>,
        schema_bytes: Bytes,
        flight_data: FlightData,
        limiter: Option<&ServerMemoryLimiter>,
    ) -> Result<Self> {
        let memory_usage = flight_data.data_body.len()
            + flight_data.app_metadata.len()
            + flight_data.data_header.len();

        let _guard = if let Some(limiter) = limiter {
            let guard = limiter.try_acquire(memory_usage as u64).ok_or_else(|| {
                let inner_err = common_memory_manager::Error::MemoryLimitExceeded {
                    requested_bytes: memory_usage as u64,
                    limit_bytes: limiter.limit_bytes(),
                };
                error::MemoryLimitExceededSnafu.into_error(inner_err)
            })?;
            Some(guard)
        } else {
            None
        };

        Ok(Self {
            table_name,
            request_id,
            timestamp_range,
            record_batch,
            schema_bytes,
            flight_data,
            _guard,
        })
    }
}

pub struct PutRecordBatchRequestStream {
    flight_data_stream: TonicStream<FlightData>,
    catalog: String,
    schema_name: String,
    limiter: Option<ServerMemoryLimiter>,
    /// Tonic decompresses every later message of a compressed DoPut while this stream
    /// polls, after `do_put` has returned and dropped the request extensions.
    _decode_reservation: Option<PreDecodeMemoryReservation>,
    // Client now lazily sends schema data so we cannot eagerly wait for it.
    // Instead, we need to decode while receiving record batches.
    state: StreamState,
}

enum StreamState {
    Init,
    Ready {
        table_name: TableName,
        schema: SchemaRef,
        schema_bytes: Bytes,
        decoder: FlightDecoder,
    },
}

impl PutRecordBatchRequestStream {
    /// Creates a new `PutRecordBatchRequestStream` in Init state.
    /// The stream will transition to Ready state when it receives the schema message.
    pub async fn new(
        flight_data_stream: impl Stream<Item = TonicResult<FlightData>> + Send + 'static,
        catalog: String,
        schema: String,
        limiter: Option<ServerMemoryLimiter>,
    ) -> TonicResult<Self> {
        Ok(Self {
            flight_data_stream: Box::pin(flight_data_stream),
            catalog,
            schema_name: schema,
            limiter,
            _decode_reservation: None,
            state: StreamState::Init,
        })
    }

    /// Returns the table name extracted from the flight descriptor.
    /// Returns None if the stream is still in Init state.
    pub fn table_name(&self) -> Option<&TableName> {
        match &self.state {
            StreamState::Init => None,
            StreamState::Ready { table_name, .. } => Some(table_name),
        }
    }

    /// Returns the Arrow schema decoded from the first flight message.
    /// Returns None if the stream is still in Init state.
    pub fn schema(&self) -> Option<&SchemaRef> {
        match &self.state {
            StreamState::Init => None,
            StreamState::Ready { schema, .. } => Some(schema),
        }
    }

    /// Returns the raw schema bytes in IPC format.
    /// Returns None if the stream is still in Init state.
    pub fn schema_bytes(&self) -> Option<&Bytes> {
        match &self.state {
            StreamState::Init => None,
            StreamState::Ready { schema_bytes, .. } => Some(schema_bytes),
        }
    }

    fn extract_table_name(mut descriptor: FlightDescriptor) -> Result<String> {
        ensure!(
            descriptor.r#type == arrow_flight::flight_descriptor::DescriptorType::Path as i32,
            InvalidParameterSnafu {
                reason: "expect FlightDescriptor::type == 'Path' only",
            }
        );
        ensure!(
            descriptor.path.len() == 1,
            InvalidParameterSnafu {
                reason: "expect FlightDescriptor::path has only one table name",
            }
        );
        Ok(descriptor.path.remove(0))
    }
}

fn invalid_put_request(code: Code, message: impl Into<String>) -> Status {
    with_error_metadata(
        Status::new(code, message),
        StatusCode::InvalidArguments,
        RetryHint::NonRetryable,
    )
}

impl Stream for PutRecordBatchRequestStream {
    type Item = TonicResult<PutRecordBatchRequest>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            let poll = ready!(self.flight_data_stream.poll_next_unpin(cx));

            match poll {
                Some(Ok(flight_data)) => {
                    let limiter = self.limiter.clone();

                    match &mut self.state {
                        StreamState::Init => {
                            // First message - expecting schema
                            let flight_descriptor =
                                flight_data.flight_descriptor.clone().ok_or_else(|| {
                                    invalid_put_request(
                                        Code::FailedPrecondition,
                                        "table to put is not found in flight descriptor",
                                    )
                                })?;
                            let table_name_str = Self::extract_table_name(flight_descriptor)?;
                            let table_name = TableName::new(
                                self.catalog.clone(),
                                self.schema_name.clone(),
                                table_name_str,
                            );

                            // Decode the schema
                            let mut decoder = FlightDecoder::default();
                            let schema_message = decoder.try_decode(&flight_data).map_err(|e| {
                                invalid_put_request(
                                    Code::InvalidArgument,
                                    format!("Failed to decode schema: {e}"),
                                )
                            })?;

                            match schema_message {
                                Some(FlightMessage::Schema(schema)) => {
                                    let schema_bytes = decoder.schema_bytes().ok_or_else(|| {
                                        Status::internal(
                                            "decoder should have schema bytes after decoding schema",
                                        )
                                    })?;

                                    // Transition to Ready state with all necessary data
                                    self.state = StreamState::Ready {
                                        table_name,
                                        schema,
                                        schema_bytes,
                                        decoder,
                                    };
                                    // Continue to next iteration to process RecordBatch messages
                                    continue;
                                }
                                _ => {
                                    return Poll::Ready(Some(Err(invalid_put_request(
                                        Code::FailedPrecondition,
                                        "first message must be a Schema message",
                                    ))));
                                }
                            }
                        }
                        StreamState::Ready {
                            table_name,
                            schema: _,
                            schema_bytes,
                            decoder,
                        } => {
                            // Extract request_id and time range from FlightData before decoding.
                            // Empty metadata is accepted and acknowledged as request 0.
                            let metadata = if !flight_data.app_metadata.is_empty() {
                                match serde_json::from_slice::<DoPutMetadata>(
                                    &flight_data.app_metadata,
                                ) {
                                    Ok(metadata) => Some(metadata),
                                    Err(e) => {
                                        return Poll::Ready(Some(Err(invalid_put_request(
                                            Code::InvalidArgument,
                                            format!("Invalid DoPut metadata JSON: {e}"),
                                        ))));
                                    }
                                }
                            } else {
                                None
                            };
                            let request_id = metadata
                                .as_ref()
                                .map(|meta| meta.request_id())
                                .unwrap_or_default();
                            let timestamp_range = metadata.and_then(|meta| meta.timestamp_range());

                            // Decode FlightData to RecordBatch
                            match decoder.try_decode(&flight_data) {
                                Ok(Some(FlightMessage::RecordBatch(record_batch))) => {
                                    let table_name = table_name.clone();
                                    let schema_bytes = schema_bytes.clone();
                                    return Poll::Ready(Some(
                                        PutRecordBatchRequest::try_new(
                                            table_name,
                                            record_batch,
                                            request_id,
                                            timestamp_range,
                                            schema_bytes,
                                            flight_data,
                                            limiter.as_ref(),
                                        )
                                        .map_err(|e| {
                                            // Earlier batches may already have been written. Do not
                                            // advertise the whole stream as safe to replay.
                                            let code = e.status_code();
                                            with_error_metadata(
                                                Status::new(
                                                    status_to_tonic_code(code),
                                                    e.output_msg(),
                                                ),
                                                code,
                                                RetryHint::NonRetryable,
                                            )
                                        }),
                                    ));
                                }
                                Ok(Some(other)) => {
                                    debug!("Unexpected flight message: {:?}", other);
                                    return Poll::Ready(Some(Err(invalid_put_request(
                                        Code::InvalidArgument,
                                        "Expected RecordBatch message, got other message type",
                                    ))));
                                }
                                Ok(None) => {
                                    // Dictionary batch - processed internally by decoder, continue polling
                                    continue;
                                }
                                Err(e) => {
                                    return Poll::Ready(Some(Err(invalid_put_request(
                                        Code::InvalidArgument,
                                        format!("Failed to decode RecordBatch: {e}"),
                                    ))));
                                }
                            }
                        }
                    }
                }
                Some(Err(e)) => {
                    return Poll::Ready(Some(Err(e)));
                }
                None => {
                    return Poll::Ready(None);
                }
            }
        }
    }
}

fn extract_flow_extensions(
    metadata: &tonic::metadata::MetadataMap,
) -> TonicResult<Vec<(String, String)>> {
    Ok(extract_json_metadata(metadata, FLOW_EXTENSIONS_METADATA_KEY)?.unwrap_or_default())
}

fn extract_snapshot_seqs(
    metadata: &tonic::metadata::MetadataMap,
) -> TonicResult<HashMap<u64, u64>> {
    Ok(extract_json_metadata(metadata, SNAPSHOT_SEQS_METADATA_KEY)?.unwrap_or_default())
}

fn extract_json_metadata<T: serde::de::DeserializeOwned>(
    metadata: &tonic::metadata::MetadataMap,
    key: &'static str,
) -> TonicResult<Option<T>> {
    let Some(value) = metadata.get(key) else {
        return Ok(None);
    };

    let value = value.to_str().map_err(|e| {
        InvalidParameterSnafu {
            reason: format!("Invalid {key} metadata value: {e}"),
        }
        .build()
    })?;

    let parsed = serde_json::from_str::<T>(value).map_err(|e| {
        InvalidParameterSnafu {
            reason: format!("Invalid {key} metadata JSON: {e}"),
        }
        .build()
    })?;
    Ok(Some(parsed))
}

fn to_flight_data_stream<F>(
    output: F,
    tracing_context: TracingContext,
    flight_compression: FlightCompression,
    query_ctx: QueryContextRef,
    should_emit_terminal_metrics: bool,
) -> TonicStream<FlightData>
where
    F: std::future::Future<Output = Result<Output>> + Send + 'static,
{
    let initializer = async move {
        let output = output.await.map_err(Status::from)?;
        output_to_flight_record_batch_source(output, should_emit_terminal_metrics)
    };
    let stream = FlightRecordBatchStream::new(
        FlightRecordBatchStreamInput::initializer(initializer),
        tracing_context,
        flight_compression,
        query_ctx,
    );
    Box::pin(stream) as _
}

fn output_to_flight_record_batch_source(
    output: Output,
    should_emit_terminal_metrics: bool,
) -> TonicResult<FlightRecordBatchSource> {
    match output.data {
        OutputData::Stream(stream) => Ok(FlightRecordBatchSource::RecordBatches(stream)),
        OutputData::RecordBatches(x) => Ok(FlightRecordBatchSource::RecordBatches(x.as_stream())),
        OutputData::AffectedRows(rows) => {
            let terminal_metrics = match terminal_recordbatch_metrics_from_plan_if_requested(
                output.meta.plan,
                should_emit_terminal_metrics,
            ) {
                Some(metrics) => match serde_json::to_string(&metrics) {
                    Ok(metrics) => Some(metrics),
                    Err(e) => {
                        return Err(Status::internal(format!(
                            "Failed to serialize terminal metrics: {e}"
                        )));
                    }
                },
                None => None,
            };
            Ok(FlightRecordBatchSource::AffectedRows {
                rows,
                metrics: terminal_metrics,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use common_error::{GREPTIME_DB_HEADER_ERROR_CODE, GREPTIME_DB_HEADER_ERROR_RETRY_HINT};
    use query::options::{
        FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, FLOW_RETURN_REGION_SEQ,
        FLOW_SCHEDULED_TIME_MILLIS, FLOW_SINK_TABLE_ID, FlowIncrementalMode,
    };
    use tonic::metadata::{AsciiMetadataValue, MetadataMap};

    use super::*;

    #[test]
    fn test_extract_flow_extensions_preserves_comma_bearing_values() {
        let mut metadata = MetadataMap::new();
        metadata.insert(
            FLOW_EXTENSIONS_METADATA_KEY,
            AsciiMetadataValue::try_from(
                r#"[["flow.return_region_seq","true"],["flow.incremental_after_seqs","{\"1\":10,\"2\":20}"]]"#,
            )
            .unwrap(),
        );

        let extensions = extract_flow_extensions(&metadata).unwrap();
        assert_eq!(
            extensions,
            vec![
                ("flow.return_region_seq".to_string(), "true".to_string()),
                (
                    "flow.incremental_after_seqs".to_string(),
                    r#"{"1":10,"2":20}"#.to_string()
                ),
            ]
        );
    }

    #[test]
    fn test_flow_extensions_can_carry_scheduled_time() {
        let mut metadata = MetadataMap::new();
        metadata.insert(
            FLOW_EXTENSIONS_METADATA_KEY,
            AsciiMetadataValue::try_from(r#"[["flow.scheduled_time_millis","1700000000000"]]"#)
                .unwrap(),
        );

        let flow_extensions = extract_flow_extensions(&metadata).unwrap();
        let query_ctx =
            create_query_context(Channel::Grpc, None, flow_extensions, HashMap::new()).unwrap();

        assert_eq!(
            query_ctx.extension(FLOW_SCHEDULED_TIME_MILLIS),
            Some("1700000000000")
        );
    }

    #[test]
    fn test_flow_extensions_forward_sequence_range_to_query_context() {
        let mut metadata = MetadataMap::new();
        metadata.insert(
            FLOW_EXTENSIONS_METADATA_KEY,
            AsciiMetadataValue::try_from(
                r#"[["flow.return_region_seq","true"],["flow.incremental_mode","sequence_range"],["flow.incremental_after_seqs","{\"1\":10,\"2\":20}"],["flow.sink_table_id","42"]]"#,
            )
            .unwrap(),
        );

        let flow_extensions = extract_flow_extensions(&metadata).unwrap();
        let query_ctx =
            create_query_context(Channel::Grpc, None, flow_extensions, HashMap::new()).unwrap();
        let parsed =
            query::options::FlowQueryExtensions::parse_flow_extensions(&query_ctx.extensions())
                .unwrap()
                .unwrap();

        assert_eq!(
            parsed.incremental_mode,
            Some(FlowIncrementalMode::SequenceRange)
        );
        assert_eq!(
            parsed.incremental_after_seqs,
            Some(HashMap::from([(1, 10), (2, 20)]))
        );
        assert!(parsed.return_region_seq);
        assert_eq!(parsed.sink_table_id, Some(42));
        assert_eq!(
            query_ctx.extension(FLOW_INCREMENTAL_MODE),
            Some("sequence_range")
        );
        assert_eq!(
            query_ctx.extension(FLOW_INCREMENTAL_AFTER_SEQS),
            Some(r#"{"1":10,"2":20}"#)
        );
        assert_eq!(query_ctx.extension(FLOW_RETURN_REGION_SEQ), Some("true"));
        assert_eq!(query_ctx.extension(FLOW_SINK_TABLE_ID), Some("42"));
    }

    #[test]
    fn test_extract_flow_extensions_rejects_invalid_json() {
        let mut metadata = MetadataMap::new();
        metadata.insert(
            FLOW_EXTENSIONS_METADATA_KEY,
            AsciiMetadataValue::try_from("not-json").unwrap(),
        );

        let err = extract_flow_extensions(&metadata).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    /// Encodes the schema message and one single-row batch carrying `app_metadata`.
    fn put_flight_data(app_metadata: &[u8]) -> Vec<FlightData> {
        use datatypes::arrow::array::Int64Array;
        use datatypes::arrow::datatypes::{DataType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch =
            DfRecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))])
                .unwrap();
        let mut encoder = common_grpc::flight::FlightEncoder::default();
        let mut schema_data = encoder.encode_schema(&schema);
        schema_data.flight_descriptor = Some(FlightDescriptor::new_path(vec!["t".to_string()]));
        let mut batch_data = encoder
            .encode(FlightMessage::RecordBatch(batch))
            .split_off_last()
            .1;
        batch_data.app_metadata = Bytes::copy_from_slice(app_metadata);
        vec![schema_data, batch_data]
    }

    #[tokio::test]
    async fn test_put_stream_rejects_malformed_metadata() {
        let stream = PutRecordBatchRequestStream::new(
            futures::stream::iter(put_flight_data(b"not-json").into_iter().map(Ok)),
            "greptime".to_string(),
            "public".to_string(),
            None,
        )
        .await
        .unwrap();
        let results = stream.collect::<Vec<_>>().await;
        let [Err(status)] = results.as_slice() else {
            panic!(
                "expected one error, got {:?}",
                results
                    .iter()
                    .map(|r| r.as_ref().map(|req| req.request_id))
                    .collect::<Vec<_>>()
            );
        };
        assert_flight_rejection(status, Code::InvalidArgument, StatusCode::InvalidArguments);
        assert!(status.message().starts_with("Invalid DoPut metadata JSON:"));
    }

    #[tokio::test]
    async fn test_put_stream_accepts_absent_metadata() {
        let stream = PutRecordBatchRequestStream::new(
            futures::stream::iter(put_flight_data(b"").into_iter().map(Ok)),
            "greptime".to_string(),
            "public".to_string(),
            None,
        )
        .await
        .unwrap();
        let request_ids = stream
            .map_ok(|req| req.request_id)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(request_ids, vec![0]);
    }

    #[tokio::test]
    async fn test_put_stream_memory_rejection_does_not_advise_replay() {
        use common_memory_manager::OnExhaustedPolicy;

        // Valid JSON with enough trailing whitespace to exceed the entire quota.
        let mut oversized = br#"{"request_id":1}"#.to_vec();
        oversized.resize(2048, b' ');
        for (metadata, grpc_code, code) in [
            (
                oversized.as_slice(),
                Code::InvalidArgument,
                StatusCode::InvalidArguments,
            ),
            (&[][..], Code::ResourceExhausted, StatusCode::RateLimited),
        ] {
            let limiter = ServerMemoryLimiter::new(1024, OnExhaustedPolicy::Fail);
            let _held = limiter.try_acquire(1024).unwrap();
            let mut stream = PutRecordBatchRequestStream::new(
                futures::stream::iter(put_flight_data(metadata).into_iter().map(Ok)),
                "greptime".to_string(),
                "public".to_string(),
                Some(limiter),
            )
            .await
            .unwrap();
            let Some(Err(status)) = stream.next().await else {
                panic!("expected the batch to be rejected");
            };
            assert_flight_rejection(&status, grpc_code, code);
        }
    }

    #[tokio::test]
    async fn test_compressed_put_holds_decode_reservation_until_stream_ends() {
        use std::time::Duration;

        use api::v1::greptime_request::Request as ApiRequest;
        use axum::body::Body;
        use common_grpc::flight::do_put::DoPutResponse;
        use common_memory_manager::OnExhaustedPolicy;
        use futures::stream::BoxStream;
        use tokio::sync::mpsc;
        use tokio::time::timeout;
        use tokio_stream::wrappers::ReceiverStream;
        use tonic::codec::CompressionEncoding;
        use tower::{Layer, ServiceExt};

        use crate::grpc::memory_limit::MemoryLimiterExtensionLayer;
        use crate::query_handler::grpc::GrpcQueryHandler;

        struct DrainingPutHandler(mpsc::UnboundedSender<std::result::Result<i64, String>>);

        #[async_trait]
        impl GrpcQueryHandler for DrainingPutHandler {
            async fn do_query(&self, _: ApiRequest, _: QueryContextRef) -> Result<Output> {
                unreachable!()
            }

            fn handle_put_record_batch_stream(
                &self,
                requests: PutRecordBatchRequestStream,
                _: QueryContextRef,
            ) -> BoxStream<'static, Result<DoPutResponse>> {
                let handled = self.0.clone();
                Box::pin(requests.filter_map(move |request| {
                    // Reports each batch after dropping it, so a rejection shows its status.
                    let result = request
                        .map(|request| request.request_id)
                        .map_err(|e| e.to_string());
                    let _ = handled.send(result.clone());
                    future::ready(result.ok().map(|id| Ok(DoPutResponse::new(id, 1, 0.0))))
                }))
            }
        }

        const RESERVATION: usize = 2048;
        // The reservation takes the whole quota; a second charge for the batch would fail.
        let limiter = ServerMemoryLimiter::new(RESERVATION as u64, OnExhaustedPolicy::Fail);
        let (handled, mut handled_rx) = mpsc::unbounded_channel();
        let handler = GreptimeRequestHandler::new(
            Arc::new(DrainingPutHandler(handled)),
            None,
            None,
            FlightCompression::default(),
        );
        let service = arrow_flight::flight_service_server::FlightServiceServer::new(
            FlightCraftWrapper(handler),
        )
        .accept_compressed(CompressionEncoding::Zstd);
        let service = MemoryLimiterExtensionLayer::new(limiter.clone(), RESERVATION).layer(service);

        let (frames, body) = mpsc::channel::<std::result::Result<Bytes, std::io::Error>>(4);
        let request = http::Request::post("/arrow.flight.protocol.FlightService/DoPut")
            .header("content-type", "application/grpc")
            .header("grpc-encoding", "zstd")
            .body(Body::from_stream(ReceiverStream::new(body)))
            .unwrap();
        for data in put_flight_data(b"") {
            let payload = zstd::encode_all(data.encode_to_vec().as_slice(), 1).unwrap();
            let mut frame = vec![1u8];
            frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            frame.extend(payload);
            frames.send(Ok(Bytes::from(frame))).await.unwrap();
        }

        let wait = Duration::from_secs(5);
        let response = timeout(wait, service.oneshot(request))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), http::StatusCode::OK);
        let handled = timeout(wait, handled_rx.recv()).await.unwrap().unwrap();
        assert!(handled.is_ok(), "batch rejected: {handled:?}");
        // `do_put` has returned, but the client can still send compressed messages.
        assert_eq!(limiter.used_bytes(), RESERVATION as u64);

        drop(frames);
        timeout(wait, async {
            while limiter.used_bytes() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    fn rejecting_handler() -> GreptimeRequestHandler {
        use api::v1::greptime_request::Request as ApiRequest;
        use futures::stream::{self, BoxStream};

        use crate::query_handler::grpc::GrpcQueryHandler;

        struct RejectingGrpcQueryHandler;

        #[async_trait]
        impl GrpcQueryHandler for RejectingGrpcQueryHandler {
            async fn do_query(&self, _: ApiRequest, _: QueryContextRef) -> Result<Output> {
                panic!("request must be rejected before query execution")
            }

            fn handle_put_record_batch_stream(
                &self,
                _: PutRecordBatchRequestStream,
                _: QueryContextRef,
            ) -> BoxStream<'static, Result<common_grpc::flight::do_put::DoPutResponse>>
            {
                Box::pin(stream::empty())
            }
        }

        GreptimeRequestHandler::new(
            Arc::new(RejectingGrpcQueryHandler),
            None,
            None,
            FlightCompression::default(),
        )
    }

    fn assert_flight_rejection(status: &Status, grpc_code: Code, code: StatusCode) {
        assert_eq!(status.code(), grpc_code);
        assert_eq!(
            status
                .metadata()
                .get(GREPTIME_DB_HEADER_ERROR_CODE)
                .unwrap(),
            (code as u32).to_string().as_str()
        );
        assert_eq!(
            status
                .metadata()
                .get(GREPTIME_DB_HEADER_ERROR_RETRY_HINT)
                .unwrap(),
            RetryHint::NonRetryable.as_str()
        );
    }

    #[tokio::test]
    async fn test_put_stream_rejects_invalid_descriptors_and_schema() {
        for (flight_descriptor, expected) in [
            (None, Code::FailedPrecondition),
            (
                Some(FlightDescriptor::new_path(vec![])),
                Code::InvalidArgument,
            ),
            (
                Some(FlightDescriptor::new_path(vec!["t".to_string()])),
                Code::InvalidArgument,
            ),
        ] {
            let data = FlightData {
                flight_descriptor,
                ..Default::default()
            };
            let mut stream = PutRecordBatchRequestStream::new(
                futures::stream::iter([Ok(data)]),
                "greptime".to_string(),
                "public".to_string(),
                None,
            )
            .await
            .unwrap();
            let Err(status) = stream.next().await.unwrap() else {
                panic!("expected invalid DoPut request");
            };
            assert_flight_rejection(&status, expected, StatusCode::InvalidArguments);
        }
    }

    #[tokio::test]
    async fn test_do_get_rejects_invalid_flow_metadata() {
        let handler = rejecting_handler();
        for (value, expected) in [
            (
                "not-json",
                "Invalid request parameter: Invalid x-greptime-flow-extensions metadata JSON:",
            ),
            (
                r#"[["flow.incremental_mode","invalid"]]"#,
                "Invalid query context extension: Invalid value for flow.incremental_mode: invalid",
            ),
        ] {
            let mut request = Request::new(Ticket::default());
            request.metadata_mut().insert(
                FLOW_EXTENSIONS_METADATA_KEY,
                AsciiMetadataValue::try_from(value).unwrap(),
            );
            let Err(status) = handler.do_get(request).await else {
                panic!("expected rejection for {value}");
            };
            assert_flight_rejection(&status, Code::InvalidArgument, StatusCode::InvalidArguments);
            assert!(status.message().starts_with(expected), "{status}");
        }
    }

    #[tokio::test]
    async fn test_public_flight_handler_rejects_scan_bounds_get_flight_info() {
        use std::time::Duration;

        use common_query::request::BatchScanBoundsRequest;
        use store_api::storage::RegionId;

        let handler = rejecting_handler();
        let scan_bounds_req = BatchScanBoundsRequest::empty_for_test(
            1024,
            vec![RegionId::new(1024, 0)],
            Duration::from_secs(2),
        );
        let wire_bytes = scan_bounds_req.encode_flight_cmd().unwrap();
        let descriptor = FlightDescriptor::new_cmd(wire_bytes);

        let direct_err = FlightService::get_flight_info(
            &FlightCraftWrapper(handler.clone()),
            Request::new(descriptor.clone()),
        )
        .await
        .unwrap_err();

        let boxed_handler: FlightCraftRef = Arc::new(handler);
        let wrapped_err = FlightService::get_flight_info(
            &FlightCraftWrapper(boxed_handler),
            Request::new(descriptor),
        )
        .await
        .unwrap_err();
        for err in [direct_err, wrapped_err] {
            assert_flight_rejection(&err, Code::Unimplemented, StatusCode::Unsupported);
            assert_eq!(err.message(), "Not yet implemented");
        }
    }
}
