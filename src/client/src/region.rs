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

mod codec;

use std::borrow::Borrow;
use std::error::Error as StdError;
use std::sync::Arc;
use std::time::{Duration, Instant};

use api::region::{BatchRegionResponse, RegionResponse};
use api::v1::ResponseHeader;
use api::v1::region::RegionResponse as PbRegionResponse;
use api::v1::region::{
    RegionRequest, RegionRequestHeader, RemoteDynFilterRequest, RemoteDynFilterUnregister,
    RemoteDynFilterUpdate, region_request, remote_dyn_filter_request,
};
use arc_swap::ArcSwapOption;
use arrow_flight::{FlightDescriptor, Ticket};
use async_stream::stream;
use async_trait::async_trait;
use common_error::ext::{BoxedError, ErrorExt, SubmissionDisposition};
use common_error::status_code::StatusCode;
use common_grpc::flight::{FlightDecoder, FlightMessage};
use common_meta::error::{self as meta_error, Result as MetaResult};
use common_meta::node_manager::Datanode;
use common_query::request::{BatchScanBoundsRequest, BatchScanBoundsResponse, QueryRequest};
use common_recordbatch::error::ExternalSnafu;
use common_recordbatch::{RecordBatch, RecordBatchStreamWrapper, SendableRecordBatchStream};
use common_telemetry::tracing::Span;
use common_telemetry::tracing_context::TracingContext;
use common_telemetry::{debug, error};
use futures_util::Stream;
use prost::Message;
use snafu::{OptionExt, ResultExt, location};
use substrait::{DFLogicalSubstraitConvertor, DefaultSerializer, SubstraitPlan};
use tokio_stream::StreamExt;
use tonic::codec::CompressionEncoding;

use crate::error::{
    self, FlightGetSnafu, IllegalDatabaseResponseSnafu, IllegalFlightMessagesSnafu,
    MissingFieldSnafu, Result,
};
use crate::flight::{FlightMessageReader, decode_flight_data};
use crate::region::codec::RegionCodec;
use crate::{Client, metrics};

const FLIGHT_DO_GET_TIMEOUT: Duration = Duration::from_secs(10);

/// Sends region operations through a configured gRPC client.
#[derive(Debug)]
pub struct RegionRequester {
    client: Client,
    send_compression: bool,
    accept_compression: bool,
}

#[async_trait]
impl Datanode for RegionRequester {
    async fn handle_request(&self, request: Arc<RegionRequest>) -> MetaResult<RegionResponse> {
        self.handle_inner(request).await.map_err(Into::into)
    }

    async fn handle_query(&self, request: QueryRequest) -> MetaResult<SendableRecordBatchStream> {
        let plan = match request.prepared_plan {
            Some(bytes) => bytes.to_vec(),
            None => DFLogicalSubstraitConvertor
                .encode(&request.plan, DefaultSerializer)
                .map_err(BoxedError::new)
                .context(meta_error::ExternalSnafu)?
                .to_vec(),
        };
        let request = api::v1::region::QueryRequest {
            header: request.header,
            region_id: request.region_id.as_u64(),
            plan,
        };

        let ticket = Ticket {
            ticket: request.encode_to_vec().into(),
        };
        self.do_get_inner(ticket)
            .await
            .map_err(BoxedError::new)
            .context(meta_error::ExternalSnafu)
    }

    async fn handle_scan_bounds(
        &self,
        request: BatchScanBoundsRequest,
    ) -> MetaResult<BatchScanBoundsResponse> {
        Ok(self.get_scan_bounds_inner(request).await)
    }
}

impl RegionRequester {
    pub fn new(client: Client, send_compression: bool, accept_compression: bool) -> Self {
        Self {
            client,
            send_compression,
            accept_compression,
        }
    }

    pub async fn do_get_inner(&self, ticket: Ticket) -> Result<SendableRecordBatchStream> {
        let mut flight_client = self
            .client
            .make_flight_client(self.send_compression, self.accept_compression)?;
        // Limit Flight DoGet response time without limiting query stream execution.
        let addr = flight_client.addr().to_string();
        let mut request = tonic::Request::new(ticket);
        request.set_timeout(FLIGHT_DO_GET_TIMEOUT);
        let response = flight_client
            .mut_inner()
            .do_get(request)
            .await
            .or_else(|e| {
                let tonic_code = e.code();
                let e: error::Error = e.into();
                error!(
                    e; "Failed to do Flight get, addr: {}, code: {}",
                    addr,
                    tonic_code
                );
                Err(BoxedError::new(e)).with_context(|_| FlightGetSnafu {
                    addr: addr.clone(),
                    tonic_code,
                })
            })?;

        let flight_data_stream = response.into_inner();
        let mut decoder = FlightDecoder::default();

        let flight_message_stream = flight_data_stream
            .filter_map(move |flight_data| decode_flight_data(&mut decoder, flight_data));

        recordbatches_from_flight_message_stream(addr, flight_message_stream).await
    }

    /// Queries memory-resident scan upper bounds over `FlightService::get_flight_info`.
    ///
    /// Degrades expired budgets, `Status::unimplemented` from pre-upgrade datanodes, transport
    /// errors, and malformed metadata cleanly to all-`None` bounds so planning never fails.
    pub async fn get_scan_bounds_inner(
        &self,
        request: BatchScanBoundsRequest,
    ) -> BatchScanBoundsResponse {
        let fallback = || BatchScanBoundsResponse::unknown_for_regions(&request.region_ids);
        if request.region_ids.is_empty() || Instant::now() >= request.deadline {
            return fallback();
        }
        let Ok(cmd_bytes) = request.encode_flight_cmd() else {
            return fallback();
        };
        let remaining = request.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return fallback();
        }
        let Ok(mut flight_client) = self
            .client
            .make_flight_client(self.send_compression, self.accept_compression)
        else {
            return fallback();
        };
        let addr = flight_client.addr().to_string();
        let mut grpc_request = tonic::Request::new(FlightDescriptor::new_cmd(cmd_bytes));
        grpc_request.set_timeout(remaining);
        match tokio::time::timeout_at(
            request.deadline.into(),
            flight_client.mut_inner().get_flight_info(grpc_request),
        )
        .await
        {
            Ok(Ok(response)) => {
                let info = response.into_inner();
                match BatchScanBoundsResponse::decode_flight_metadata(info.app_metadata) {
                    Ok(decoded) => decoded,
                    Err(err) => {
                        debug!(
                            "Degrading Flight get_flight_info scan_bounds decode error from {}: {}",
                            addr, err
                        );
                        fallback()
                    }
                }
            }
            Ok(Err(status)) => {
                debug!(
                    "Degrading Flight get_flight_info scan_bounds RPC from {} (code={}): {}",
                    addr,
                    status.code(),
                    status.message()
                );
                fallback()
            }
            Err(_) => {
                debug!(
                    "Degrading Flight get_flight_info scan_bounds timeout from {}",
                    addr
                );
                fallback()
            }
        }
    }

    /// Sends an owned or shared request without deep-cloning its protobuf payload.
    ///
    /// Accepts both [`RegionRequest`] and [`Arc<RegionRequest>`]. Callers can retain a
    /// shared request for another attempt; this method does not retry or determine
    /// whether replaying the request is safe. Callers accepting partial results in the
    /// request header must inspect failed entries before retrying.
    pub async fn handle<R>(&self, request: R) -> Result<RegionResponse>
    where
        R: Borrow<RegionRequest> + Send + Sync + 'static,
    {
        self.handle_inner(request).await
    }

    /// Queries persisted sketch buckets and returns estimates with explicit gaps.
    pub async fn sketch_query(
        &self,
        request: api::v1::region::SketchRequest,
    ) -> Result<api::v1::region::SketchResponse> {
        let sampled = request.sampling.is_some();
        let response = self
            .handle_inner(RegionRequest {
                header: Some(RegionRequestHeader {
                    tracing_context: TracingContext::from_current_span().to_w3c(),
                    ..Default::default()
                }),
                body: Some(region_request::Body::SketchQuery(request)),
            })
            .await?
            .sketch
            .context(MissingFieldSnafu { field: "sketch" })?;
        if sampled {
            response.sampling_info.as_ref().context(MissingFieldSnafu {
                field: "sketch.sampling_info",
            })?;
        }
        Ok(response)
    }

    /// Sends a remote dynamic filter update to the region service.
    pub async fn handle_remote_dyn_filter_update(
        &self,
        query_id: impl Into<String>,
        update: RemoteDynFilterUpdate,
    ) -> Result<RegionResponse> {
        self.handle_inner(build_remote_dyn_filter_update_request(query_id, update))
            .await
    }

    /// Unregisters a remote dynamic filter in the region service.
    pub async fn handle_remote_dyn_filter_unregister(
        &self,
        query_id: impl Into<String>,
        unregister: RemoteDynFilterUnregister,
    ) -> Result<RegionResponse> {
        self.handle_inner(build_remote_dyn_filter_unregister_request(
            query_id, unregister,
        ))
        .await
    }

    async fn handle_inner<R>(&self, request: R) -> Result<RegionResponse>
    where
        R: Borrow<RegionRequest> + Send + Sync + 'static,
    {
        let request_body = request
            .borrow()
            .body
            .as_ref()
            .context(MissingFieldSnafu { field: "body" })?;
        let write_entries = partial_write_entry_count(request.borrow());
        let is_insert = matches!(
            request_body,
            region_request::Body::Inserts(_) | region_request::Body::BulkInsert(_)
        );
        let request_type = request_body.as_ref().to_string();
        let _timer = metrics::METRIC_REGION_REQUEST_GRPC
            .with_label_values(&[request_type.as_str()])
            .start_timer();

        let (addr, mut client) = self.client.raw_region_client()?;
        if is_insert {
            if self.send_compression {
                client = client.send_compressed(CompressionEncoding::Zstd);
            }
            if self.accept_compression {
                client = client.accept_compressed(CompressionEncoding::Zstd);
            }
        }

        let response = async {
            client
                .ready()
                .await
                .map_err(|e| tonic::Status::unknown(format!("Service was not ready: {e}")))?;
            let mut request = tonic::Request::new(request);
            request.extensions_mut().insert(tonic::GrpcMethod::new(
                "greptime.v1.region.Region",
                "Handle",
            ));
            client
                .unary(
                    request,
                    tonic::codegen::http::uri::PathAndQuery::from_static(
                        "/greptime.v1.region.Region/Handle",
                    ),
                    RegionCodec::default(),
                )
                .await
        }
        .await
        .map_err(|status| map_region_error(status, addr))?
        .into_inner();

        decode_region_response_for_write(response, write_entries)
    }
}

fn map_region_error(status: tonic::Status, addr: String) -> error::Error {
    let submission_disposition = submission_disposition_from_status(&status);
    error::Error::RegionServer {
        addr,
        code: status.code(),
        source: BoxedError::new(error::Error::from(status))
            .with_submission_disposition(submission_disposition),
        location: location!(),
    }
}

/// Returns [`SubmissionDisposition::NotSubmitted`] only when the status source
/// chain contains tonic's typed [`tonic::ConnectError`].
///
/// tonic maps a connect failure to `Unavailable` and reattaches the original
/// error as the status source, so the type remains recoverable. Status codes
/// and messages are never inspected: `Unavailable`, `Unknown`, deadlines and
/// disconnects may all describe a request the server already received.
fn submission_disposition_from_status(status: &tonic::Status) -> SubmissionDisposition {
    let mut source = StdError::source(status);
    while let Some(err) = source {
        if err.downcast_ref::<tonic::ConnectError>().is_some() {
            return SubmissionDisposition::NotSubmitted;
        }
        source = StdError::source(err);
    }
    SubmissionDisposition::PotentiallySubmitted
}

async fn recordbatches_from_flight_message_stream<S>(
    addr: String,
    flight_message_stream: S,
) -> Result<SendableRecordBatchStream>
where
    S: Stream<Item = Result<FlightMessage>> + Send + Unpin + 'static,
{
    let mut reader = FlightMessageReader::new(addr.clone(), flight_message_stream);
    let FlightMessage::Schema(schema) = reader
        .read_first()
        .await
        .map_err(|error| flight_stream_error(reader.remote_addr(), error))?
    else {
        return IllegalFlightMessagesSnafu {
            reason: "Expect schema to be the first flight message",
        }
        .fail()
        .map_err(|error| flight_stream_error(reader.remote_addr(), error));
    };

    let metrics = Arc::new(ArcSwapOption::from(None));
    let metrics_ref = metrics.clone();

    let tracing_context = TracingContext::from_current_span();

    let schema =
        Arc::new(datatypes::schema::Schema::try_from(schema).context(error::ConvertSchemaSnafu)?);
    let schema_cloned = schema.clone();
    let stream_addr = addr;
    let stream = Box::pin(stream!({
        let _span = tracing_context.attach(common_telemetry::tracing::info_span!(
            "poll_flight_data_stream"
        ));

        loop {
            let flight_message = match reader.read_next().await {
                Ok(Some(message)) => message,
                Ok(None) => break,
                Err(error) => {
                    yield Err(BoxedError::new(flight_stream_error(&stream_addr, error)))
                        .context(ExternalSnafu);
                    break;
                }
            };

            match flight_message {
                FlightMessage::RecordBatch(record_batch) => {
                    // Deliver each batch immediately. In particular, do not
                    // wait for a possible following Metrics message; it is
                    // consumed on the next poll of this stream.
                    yield Ok(RecordBatch::from_df_record_batch(
                        schema_cloned.clone(),
                        record_batch,
                    ));
                }
                FlightMessage::Metrics(s) => {
                    // Metrics may arrive before the next RecordBatch.
                    match serde_json::from_str(&s) {
                        Ok(metrics) => {
                            metrics_ref.swap(Some(Arc::new(metrics)));
                        }
                        Err(error) => {
                            common_telemetry::warn!(
                                "Failed to decode region Flight metrics: {}",
                                error
                            );
                        }
                    }
                    continue;
                }
                _ => {
                    yield IllegalFlightMessagesSnafu {
                        reason: "A Schema message must be succeeded exclusively by a set of RecordBatch messages"
                    }
                    .fail()
                    .map_err(BoxedError::new)
                    .context(ExternalSnafu);
                    break;
                }
            }
        }
    }));
    let record_batch_stream = RecordBatchStreamWrapper {
        schema,
        stream,
        output_ordering: None,
        metrics,
        span: Span::current(),
    };
    Ok(Box::pin(record_batch_stream))
}

fn flight_stream_error(addr: &str, error: error::Error) -> error::Error {
    let tonic_code = error.tonic_code().unwrap_or(tonic::Code::Unknown);
    if error.status_code().should_log_error() {
        error!(
            error; "Failed to receive Flight data, addr: {}, code: {}",
            addr,
            tonic_code
        );
    }

    // The failure's own sentence travels with it: a region read crosses a process boundary, and
    // the message is the only thing that says what the region refused.
    let message = error.to_string();
    error::Error::FlightStream {
        addr: addr.to_string(),
        tonic_code,
        message,
        source: BoxedError::new(error),
        location: snafu::location!(),
    }
}

pub fn build_remote_dyn_filter_update_request(
    query_id: impl Into<String>,
    update: RemoteDynFilterUpdate,
) -> RegionRequest {
    build_remote_dyn_filter_request(
        query_id.into(),
        remote_dyn_filter_request::Action::Update(update),
    )
}

pub fn build_remote_dyn_filter_unregister_request(
    query_id: impl Into<String>,
    unregister: RemoteDynFilterUnregister,
) -> RegionRequest {
    build_remote_dyn_filter_request(
        query_id.into(),
        remote_dyn_filter_request::Action::Unregister(unregister),
    )
}

fn build_remote_dyn_filter_request(
    query_id: String,
    action: remote_dyn_filter_request::Action,
) -> RegionRequest {
    RegionRequest {
        header: Some(RegionRequestHeader {
            tracing_context: TracingContext::from_current_span().to_w3c(),
            ..Default::default()
        }),
        body: Some(region_request::Body::RemoteDynFilter(
            RemoteDynFilterRequest {
                query_id,
                action: Some(action),
            },
        )),
    }
}

/// Checks that the response contains a successful application status.
pub fn check_response_header(header: &Option<ResponseHeader>) -> Result<()> {
    let status = header
        .as_ref()
        .and_then(|header| header.status.as_ref())
        .context(IllegalDatabaseResponseSnafu {
            err_msg: "either response header or status is missing",
        })?;

    if StatusCode::is_success(status.status_code) {
        Ok(())
    } else {
        Err(error::Error::try_from_response_status(status)?)
    }
}

/// Decodes an ordinary region response without per-entry write failures.
pub fn decode_region_response(response: PbRegionResponse) -> Result<RegionResponse> {
    if !response.failures.is_empty() {
        return IllegalDatabaseResponseSnafu {
            err_msg: "Failure details are only valid for inserts/deletes",
        }
        .fail();
    }
    check_response_header(&response.header)?;
    Ok(RegionResponse::from_region_response(response))
}

/// Number of write entries when `request` opted into per-entry partial results
/// through its header. `None` for other requests, including legacy callers whose
/// header keeps failing the whole RPC.
pub fn partial_write_entry_count(request: &RegionRequest) -> Option<usize> {
    let entry_count = match request.body.as_ref()? {
        region_request::Body::Inserts(requests) => requests.requests.len(),
        region_request::Body::Deletes(requests) => requests.requests.len(),
        _ => return None,
    };
    let accept_partial_result = request
        .header
        .as_ref()
        .and_then(|header| header.query_context.as_ref())
        .and_then(|context| context.extensions.get(api::region::ACCEPT_PARTIAL_RESULT))
        .is_some_and(|value| value == "true");
    accept_partial_result.then_some(entry_count)
}

/// Decodes a region response for the write described by [`partial_write_entry_count`].
/// Callers that did not negotiate per-entry results must pass `None`.
pub fn decode_region_response_for_write(
    response: PbRegionResponse,
    partial_entry_count: Option<usize>,
) -> Result<RegionResponse> {
    match partial_entry_count {
        Some(entry_count) => decode_write_response(response, entry_count),
        None => decode_region_response(response),
    }
}

/// Decodes an inserts/deletes response, validating failures against the original entry count.
/// A failed single-entry request returns its underlying error.
fn decode_write_response(response: PbRegionResponse, entry_count: usize) -> Result<RegionResponse> {
    if response.failures.is_empty() {
        if response
            .header
            .as_ref()
            .and_then(|header| header.status.as_ref())
            .is_some_and(|status| status.status_code == StatusCode::PartialFailure as u32)
        {
            return IllegalDatabaseResponseSnafu {
                err_msg: "Partial failure has no failed entries",
            }
            .fail();
        }
        return decode_region_response(response);
    }
    let status = response
        .header
        .as_ref()
        .and_then(|header| header.status.as_ref())
        .context(IllegalDatabaseResponseSnafu {
            err_msg: "Missing region response status",
        })?;
    if status.status_code != StatusCode::PartialFailure as u32 {
        return IllegalDatabaseResponseSnafu {
            err_msg: "Failure details require a partial-failure status",
        }
        .fail();
    }
    let mut seen = std::collections::HashSet::with_capacity(response.failures.len());
    let mut failures = Vec::with_capacity(response.failures.len());
    for error in response.failures {
        let index = error.request_index as usize;
        if index >= entry_count || !seen.insert(index) {
            return IllegalDatabaseResponseSnafu {
                err_msg: "Invalid or duplicate batch error index",
            }
            .fail();
        }
        let status = error.status.context(IllegalDatabaseResponseSnafu {
            err_msg: "Missing batch error status",
        })?;
        if StatusCode::is_success(status.status_code) {
            return IllegalDatabaseResponseSnafu {
                err_msg: "Batch error contains a success status",
            }
            .fail();
        }
        failures.push((index, error::Error::try_from_response_status(&status)?));
    }
    // A single failed entry has no successful peers to preserve.
    if entry_count == 1
        && let Some((_, error)) = failures.pop()
    {
        return Err(error);
    }
    Err(error::Error::PartialRegion {
        response: Box::new(BatchRegionResponse {
            affected_rows: response.affected_rows as _,
            extensions: response.extensions,
            failures,
        }),
    })
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use std::collections::VecDeque;
    use std::io;
    use std::sync::Mutex;

    use api::v1::ResponseHeader;
    use api::v1::region::region_server::{Region, RegionServer};
    use api::v1::region::{
        BulkInsertRequest, InsertRequest, InsertRequests, RegionRequestFailure,
        RegionResponse as PbRegionResponse, RemoteDynFilterUnregister, RemoteDynFilterUpdate,
        region_request, remote_dyn_filter_request,
    };
    use api::v1::value::ValueData;
    use api::v1::{
        ColumnDataType, ColumnSchema as PbColumnSchema, Row, Rows, Status as PbStatus, Value,
    };
    use common_error::ext::RetryHint;
    use common_error::status_code::StatusCode;
    use common_grpc::channel_manager::{ChannelConfig, ChannelManager};
    use common_recordbatch::adapter::RecordBatchMetrics;
    use datatypes::arrow::array::Int32Array;
    use datatypes::prelude::{ConcreteDataType, VectorRef};
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::Int32Vector;
    use futures_util::stream;
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::codec::CompressionEncoding;
    use tonic::{Request, Response, Status};

    use super::*;
    use crate::Error;

    #[derive(Clone, Default)]
    struct RecordingRegionService {
        requests: Arc<Mutex<Vec<(RegionRequest, bool, bool)>>>,
        responses: Arc<Mutex<VecDeque<std::result::Result<PbRegionResponse, Status>>>>,
        entered: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
    }

    #[tonic::async_trait]
    impl Region for RecordingRegionService {
        async fn handle(
            &self,
            request: Request<RegionRequest>,
        ) -> std::result::Result<Response<PbRegionResponse>, Status> {
            let entered = self.entered.lock().unwrap().take();
            if let Some(entered) = entered {
                let _ = entered.send(());
                std::future::pending::<()>().await;
            }
            let metadata = request.metadata();
            let sends_zstd = metadata.get("grpc-encoding").is_some_and(|v| v == "zstd");
            let accepts_zstd = metadata
                .get("grpc-accept-encoding")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.split(',').any(|encoding| encoding == "zstd"));
            self.requests
                .lock()
                .unwrap()
                .push((request.into_inner(), sends_zstd, accepts_zstd));
            self.responses
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Ok(build_response(StatusCode::Success)))
                .map(Response::new)
        }
    }

    struct RegionTestServer {
        addr: String,
        service: RecordingRegionService,
        task: JoinHandle<()>,
    }

    impl RegionTestServer {
        async fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let service = RecordingRegionService::default();
            let server_service = service.clone();
            let task = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(
                        RegionServer::new(server_service)
                            .accept_compressed(CompressionEncoding::Zstd)
                            .send_compressed(CompressionEncoding::Zstd),
                    )
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
            Self {
                addr,
                service,
                task,
            }
        }

        fn create_requester(
            &self,
            config: ChannelConfig,
            send: bool,
            accept: bool,
        ) -> RegionRequester {
            RegionRequester::new(
                Client::with_manager_and_urls(
                    ChannelManager::with_config(config, None),
                    [self.addr.clone()],
                ),
                send,
                accept,
            )
        }
    }

    impl Drop for RegionTestServer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    fn requester_for(addr: String, manager: ChannelManager) -> RegionRequester {
        RegionRequester::new(Client::with_manager_and_urls(manager, [addr]), false, false)
    }

    #[tokio::test]
    async fn test_closed_port_connect_error_is_not_submitted() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        drop(listener);

        let manager = ChannelManager::with_config(ChannelConfig::default(), None);
        let requester = requester_for(addr, manager);

        // The lazy channel may report ready before the connection is attempted,
        // so the refusal can surface from `unary` as a typed `ConnectError`.
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            requester.handle_request(Arc::new(build_insert_request())),
        )
        .await
        .expect("request must fail promptly")
        .unwrap_err();

        let meta_error::Error::External { source, .. } = &error else {
            panic!("expected an external error: {error:?}");
        };
        assert_eq!(
            error.submission_disposition(),
            Some(SubmissionDisposition::NotSubmitted)
        );
        assert_eq!(error.status_code(), StatusCode::StorageUnavailable);
        assert_eq!(error.retry_hint(), RetryHint::Retryable);

        let region_error = source
            .as_any()
            .downcast_ref::<Error>()
            .expect("external source is the original client error");
        assert_eq!(region_error.tonic_code(), Some(tonic::Code::Unavailable));
        assert_eq!(
            region_error.submission_disposition(),
            Some(SubmissionDisposition::NotSubmitted)
        );
        assert_eq!(region_error.retry_hint(), RetryHint::Retryable);
        let Error::RegionServer { source, .. } = region_error else {
            panic!("expected a region server error: {region_error:?}");
        };
        assert_eq!(
            source.submission_disposition(),
            Some(SubmissionDisposition::NotSubmitted)
        );

        let batch_error = meta_error::Error::BatchRequest {
            source: Arc::new(error),
        };
        assert_eq!(
            batch_error.submission_disposition(),
            Some(SubmissionDisposition::NotSubmitted)
        );
        assert_eq!(batch_error.status_code(), StatusCode::StorageUnavailable);
        assert_eq!(batch_error.retry_hint(), RetryHint::Retryable);
    }

    #[tokio::test]
    async fn test_tcp_close_after_accept_is_potentially_submitted() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        // Accepting then closing a TCP connection does not show whether the
        // request reached the server and carries no typed `ConnectError`
        // evidence of failure before submission, so the client must remain
        // conservative. This says nothing about application-handler delivery.
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            drop(socket);
        });
        let requester = requester_for(
            addr,
            ChannelManager::with_config(ChannelConfig::default(), None),
        );

        // The timeout makes a stalled runtime fail the test instead of hanging.
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            requester.handle(build_insert_request()),
        )
        .await
        .expect("request must fail promptly")
        .unwrap_err();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("server should accept the client connection")
            .unwrap();

        assert_eq!(
            error.submission_disposition(),
            Some(SubmissionDisposition::PotentiallySubmitted)
        );
    }

    #[tokio::test]
    async fn test_timeout_after_handler_entry_is_potentially_submitted() {
        let server = RegionTestServer::start().await;
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        *server.service.entered.lock().unwrap() = Some(entered_tx);
        let requester = server.create_requester(
            ChannelConfig {
                timeout: Some(Duration::from_secs(1)),
                ..Default::default()
            },
            false,
            false,
        );

        // The timeout guards the test against hanging if the handler entry
        // signal or the RPC stalls.
        let error = tokio::time::timeout(Duration::from_secs(5), async {
            let call = requester.handle(build_insert_request());
            tokio::pin!(call);
            tokio::select! {
                entered = entered_rx => entered.expect("server handler must receive the request"),
                result = &mut call => panic!("RPC settled before handler entry: {result:?}"),
            }
            call.await.unwrap_err()
        })
        .await
        .expect("request must time out");

        assert_eq!(error.tonic_code(), Some(tonic::Code::Cancelled));
        assert_eq!(
            error.submission_disposition(),
            Some(SubmissionDisposition::PotentiallySubmitted)
        );
    }

    #[test]
    fn test_region_error_preserves_transport_semantics_and_propagates_disposition() {
        let connect_io = io::Error::new(io::ErrorKind::ConnectionRefused, "refused");
        let cases = [
            (
                Status::from_error(Box::new(tonic::ConnectError(Box::new(connect_io)))),
                SubmissionDisposition::NotSubmitted,
            ),
            (
                Status::unavailable("transport failed"),
                SubmissionDisposition::PotentiallySubmitted,
            ),
        ];

        for (status, expected) in cases {
            let original = Error::from(status.clone());
            let original_status_code = original.status_code();
            let original_retry_hint = original.retry_hint();
            let original_tonic_code = original.tonic_code();
            let original_display = original.to_string();
            let original_debug = format!("{original:?}");
            let original_has_source = StdError::source(&original).is_some();

            let region_error = map_region_error(status.clone(), "127.0.0.1:1".to_string());
            let region_status_code = region_error.status_code();
            let region_retry_hint = region_error.retry_hint();
            assert_eq!(region_status_code, original_status_code);
            assert_eq!(region_error.submission_disposition(), Some(expected));

            let Error::RegionServer {
                addr, code, source, ..
            } = region_error
            else {
                panic!("expected a region server error: {region_error:?}");
            };
            assert_eq!(addr, "127.0.0.1:1");
            assert_eq!(Some(code), original_tonic_code);
            assert_eq!(source.submission_disposition(), Some(expected));
            assert_eq!(source.status_code(), original_status_code);
            assert_eq!(source.retry_hint(), original_retry_hint);
            assert_eq!(source.to_string(), original_display);
            assert_eq!(format!("{source:?}"), original_debug);
            assert_eq!(StdError::source(&source).is_some(), original_has_source);

            let original_error = source
                .as_any()
                .downcast_ref::<Error>()
                .expect("boxed source downcasts to the original client error");
            assert_eq!(original_error.tonic_code(), original_tonic_code);
            assert_eq!(original_error.status_code(), original_status_code);
            assert_eq!(original_error.retry_hint(), original_retry_hint);

            let owned: Box<dyn StdError + Send + Sync> = source.into_inner();
            let owned = owned.downcast::<Error>().expect("original client error");
            assert!(matches!(*owned, Error::Tonic { .. }));
            assert_eq!(owned.tonic_code(), original_tonic_code);

            let external: meta_error::Error = map_region_error(status.clone(), addr).into();
            assert!(matches!(external, meta_error::Error::External { .. }));
            assert_eq!(external.submission_disposition(), Some(expected));
            assert_eq!(external.status_code(), region_status_code);
            assert_eq!(external.retry_hint(), region_retry_hint);

            let batch = meta_error::Error::BatchRequest {
                source: Arc::new(external),
            };
            assert_eq!(batch.submission_disposition(), Some(expected));
            assert_eq!(batch.status_code(), region_status_code);
            assert_eq!(batch.retry_hint(), region_retry_hint);

            let client_external = Error::External {
                source: BoxedError::new(map_region_error(status, "127.0.0.1:1".to_string())),
                location: location!(),
            };
            assert_eq!(client_external.submission_disposition(), Some(expected));
            assert_eq!(client_external.status_code(), region_status_code);
            assert_eq!(client_external.retry_hint(), region_retry_hint);
        }
    }

    #[test]
    fn test_error_without_evidence_keeps_disposition_none() {
        let error = Error::from(Status::internal("boom"));
        let status_code = error.status_code();
        let retry_hint = error.retry_hint();
        assert_eq!(error.submission_disposition(), None);

        let external: meta_error::Error = error.into();
        assert!(matches!(external, meta_error::Error::External { .. }));
        assert_eq!(external.submission_disposition(), None);
        assert_eq!(external.status_code(), status_code);
        assert_eq!(external.retry_hint(), retry_hint);

        let batch = meta_error::Error::BatchRequest {
            source: Arc::new(external),
        };
        assert_eq!(batch.submission_disposition(), None);
        assert_eq!(batch.status_code(), status_code);
        assert_eq!(batch.retry_hint(), retry_hint);
    }

    #[tokio::test]
    async fn test_server_unavailable_is_potentially_submitted() {
        let server = RegionTestServer::start().await;
        // The message is a decoy: only the typed status and metadata matter.
        let mut status = Status::unavailable("connection refused");
        status.metadata_mut().insert(
            common_error::GREPTIME_DB_HEADER_ERROR_CODE,
            (StatusCode::RegionNotReady as u32)
                .to_string()
                .parse()
                .unwrap(),
        );
        status.metadata_mut().insert(
            common_error::GREPTIME_DB_HEADER_ERROR_RETRY_HINT,
            RetryHint::Retryable.as_str().parse().unwrap(),
        );
        server
            .service
            .responses
            .lock()
            .unwrap()
            .push_back(Err(status));
        let requester = server.create_requester(ChannelConfig::default(), false, false);

        let error = requester.handle(build_insert_request()).await.unwrap_err();

        assert_eq!(error.status_code(), StatusCode::RegionNotReady);
        assert_eq!(error.tonic_code(), Some(tonic::Code::Unavailable));
        assert_eq!(error.retry_hint(), RetryHint::Retryable);
        assert_eq!(
            error.submission_disposition(),
            Some(SubmissionDisposition::PotentiallySubmitted)
        );
    }

    #[test]
    fn test_tonic_status_preserves_typed_connect_error() {
        let io = io::Error::new(io::ErrorKind::ConnectionRefused, "refused");
        let status = Status::from_error(Box::new(tonic::ConnectError(Box::new(io))));
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(
            submission_disposition_from_status(&status),
            SubmissionDisposition::NotSubmitted
        );

        // No typed connect error: text, `Unavailable`, `Unknown` and deadline
        // statuses must all stay potentially submitted.
        for status in [
            Status::unavailable("connection refused"),
            Status::unknown("connect error"),
            Status::deadline_exceeded("Timeout expired"),
        ] {
            assert_eq!(
                submission_disposition_from_status(&status),
                SubmissionDisposition::PotentiallySubmitted
            );
        }
    }

    fn build_response(code: StatusCode) -> PbRegionResponse {
        PbRegionResponse {
            header: Some(ResponseHeader {
                status: Some(PbStatus {
                    status_code: code as u32,
                    ..Default::default()
                }),
            }),
            affected_rows: 1,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_cancel_compaction_through_handle() {
        let server = RegionTestServer::start().await;
        let requester = server.create_requester(ChannelConfig::default(), false, false);
        let request = RegionRequest {
            header: Some(RegionRequestHeader::default()),
            body: Some(region_request::Body::CancelCompaction(
                api::v1::region::CancelCompactionRequest {
                    region_id: 42,
                    task_id: "cycle-id".into(),
                },
            )),
        };
        for affected_rows in [0, 1] {
            let mut response = build_response(StatusCode::Success);
            response.affected_rows = affected_rows;
            server
                .service
                .responses
                .lock()
                .unwrap()
                .push_back(Ok(response));
            assert_eq!(
                requester
                    .handle(request.clone())
                    .await
                    .unwrap()
                    .affected_rows,
                affected_rows as usize
            );
        }
        let requests = server.service.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for (actual, _, _) in requests.iter() {
            assert_eq!(actual.body, request.body);
        }
    }

    #[tokio::test]
    async fn test_sketch_rpc_preserves_request_and_response() {
        let server = RegionTestServer::start().await;
        let requester = server.create_requester(ChannelConfig::default(), false, false);
        let request = api::v1::region::SketchRequest {
            sampling: Some(api::v1::region::SketchSamplingOptions {
                max_files: 512,
                seed: 42,
            }),
            region_id: 42,
            time_range: Some(api::v1::region::SketchTimeRange {
                start: 1001,
                end: 2001,
                time_unit: api::v1::TimeUnit::Microsecond as i32,
            }),
            items: vec![api::v1::region::ColumnSketchQuery {
                column: "__table_id".into(),
                op: Some(api::v1::region::SketchQuery {
                    query: Some(api::v1::region::sketch_query::Query::DistinctCount(
                        api::v1::region::SketchDistinctCountQuery {},
                    )),
                }),
            }],
        };
        let expected = api::v1::region::SketchResponse {
            sampling_info: Some(api::v1::region::SketchSamplingInfo {
                candidate_files: 1000,
                sampled_files: 512,
                fingerprint: 42,
                rows_squared_sum: 512.0,
                max_file_rows: 1,
            }),
            groups: vec![api::v1::region::SketchResultGroup {
                column_name: "__table_id".into(),
                column_id: 42,
                ..Default::default()
            }],
            results: vec![api::v1::region::ColumnSketchResult {
                group_index: 0,
                query: request.items[0].op.clone(),
                value: None,
            }],
        };
        let mut response = build_response(StatusCode::Success);
        response.sketch = Some(expected.clone());
        server
            .service
            .responses
            .lock()
            .unwrap()
            .push_back(Ok(response));
        assert_eq!(
            requester.sketch_query(request.clone()).await.unwrap(),
            expected
        );
        let requests = server.service.requests.lock().unwrap();
        assert_eq!(
            requests[0].0.body,
            Some(region_request::Body::SketchQuery(request))
        );
    }

    #[tokio::test]
    async fn test_sketch_rpc_rejects_missing_sampling_info() {
        let server = RegionTestServer::start().await;
        let requester = server.create_requester(ChannelConfig::default(), false, false);
        for sampled in [false, true] {
            let mut response = build_response(StatusCode::Success);
            response.sketch = Some(Default::default());
            server
                .service
                .responses
                .lock()
                .unwrap()
                .push_back(Ok(response));
            let request = api::v1::region::SketchRequest {
                sampling: sampled.then_some(api::v1::region::SketchSamplingOptions {
                    max_files: u32::MAX,
                    seed: 0,
                }),
                ..Default::default()
            };
            let result = requester.sketch_query(request).await;
            if sampled {
                assert!(matches!(
                    result,
                    Err(error::Error::MissingField {
                        field, ..
                    }) if field == "sketch.sampling_info"
                ));
            } else {
                assert_eq!(result.unwrap(), Default::default());
            }
        }
    }

    fn build_insert_request() -> RegionRequest {
        RegionRequest {
            header: Some(RegionRequestHeader {
                dbname: "shared-request-test".to_string(),
                ..Default::default()
            }),
            body: Some(region_request::Body::Inserts(InsertRequests {
                requests: vec![InsertRequest {
                    region_id: 42,
                    rows: Some(Rows {
                        schema: vec![
                            PbColumnSchema {
                                column_name: "message".to_string(),
                                datatype: ColumnDataType::String as i32,
                                ..Default::default()
                            },
                            PbColumnSchema {
                                column_name: "payload".to_string(),
                                datatype: ColumnDataType::Binary as i32,
                                ..Default::default()
                            },
                        ],
                        rows: vec![Row {
                            values: vec![
                                Value {
                                    value_data: Some(ValueData::StringValue(
                                        "hello 世界".to_string(),
                                    )),
                                },
                                Value {
                                    value_data: Some(ValueData::BinaryValue(vec![0, 1, 127, 255])),
                                },
                            ],
                        }],
                    }),
                    ..Default::default()
                }],
            })),
        }
    }

    fn with_partial_result(mut request: RegionRequest) -> RegionRequest {
        request
            .header
            .get_or_insert_with(Default::default)
            .query_context
            .get_or_insert_with(Default::default)
            .extensions
            .insert(
                api::region::ACCEPT_PARTIAL_RESULT.to_string(),
                "true".to_string(),
            );
        request
    }

    #[tokio::test]
    async fn test_owned_and_shared_requests_preserve_payload_and_compression() {
        let server = RegionTestServer::start().await;
        let shared = Arc::new(build_insert_request());
        for (send, accept) in [(false, false), (true, false), (false, true), (true, true)] {
            let requester = server.create_requester(ChannelConfig::default(), send, accept);
            let channel =
                tonic::transport::Endpoint::from_shared(format!("http://{}", server.addr))
                    .unwrap()
                    .connect()
                    .await
                    .unwrap();
            let mut baseline = api::v1::region::region_client::RegionClient::new(channel);
            if send {
                baseline = baseline.send_compressed(CompressionEncoding::Zstd);
            }
            if accept {
                baseline = baseline.accept_compressed(CompressionEncoding::Zstd);
            }
            assert_eq!(
                baseline
                    .handle(build_insert_request())
                    .await
                    .unwrap()
                    .into_inner()
                    .affected_rows,
                1
            );
            assert_eq!(
                requester
                    .handle(build_insert_request())
                    .await
                    .unwrap()
                    .affected_rows,
                1
            );
            assert_eq!(
                requester
                    .handle(Arc::clone(&shared))
                    .await
                    .unwrap()
                    .affected_rows,
                1
            );
        }
        let requests = server.service.requests.lock().unwrap();
        assert_eq!(requests.len(), 12);
        for ((request, sends, accepts), (send, accept)) in requests.iter().zip(
            [(false, false), (true, false), (false, true), (true, true)]
                .into_iter()
                .flat_map(|settings| [settings, settings, settings]),
        ) {
            assert_eq!(request, shared.as_ref());
            assert_eq!((*sends, *accepts), (send, accept));
        }
    }

    #[tokio::test]
    async fn test_partial_result_requires_explicit_acceptance() {
        let server = RegionTestServer::start().await;
        let requester = server.create_requester(ChannelConfig::default(), false, false);
        for accepted in [false, true] {
            let request = if accepted {
                with_partial_result(build_insert_request())
            } else {
                build_insert_request()
            };
            let shared = Arc::new(request);
            server
                .service
                .responses
                .lock()
                .unwrap()
                .push_back(Ok(PbRegionResponse {
                    header: Some(ResponseHeader {
                        status: Some(PbStatus {
                            status_code: StatusCode::PartialFailure as u32,
                            ..Default::default()
                        }),
                    }),
                    failures: vec![RegionRequestFailure {
                        request_index: 0,
                        status: Some(PbStatus {
                            status_code: StatusCode::RegionNotFound as u32,
                            retry_hint: RetryHint::RetryAfterRouteRefresh.as_str().to_string(),
                            ..Default::default()
                        }),
                    }],
                    ..Default::default()
                }));
            let error = requester.handle(Arc::clone(&shared)).await.unwrap_err();
            if accepted {
                assert_eq!(error.status_code(), StatusCode::RegionNotFound);
                assert_eq!(error.retry_hint(), RetryHint::RetryAfterRouteRefresh);
            } else {
                assert!(matches!(error, Error::IllegalDatabaseResponse { .. }));
            }
            assert_eq!(
                &server.service.requests.lock().unwrap().last().unwrap().0,
                shared.as_ref()
            );
            assert_eq!(Arc::strong_count(&shared), 1);
        }
    }

    #[tokio::test]
    async fn test_shared_request_can_be_resent_after_transport_error() {
        let server = RegionTestServer::start().await;
        let mut status = Status::unavailable("migrating");
        status.metadata_mut().insert(
            common_error::GREPTIME_DB_HEADER_ERROR_RETRY_HINT,
            RetryHint::Retryable.as_str().parse().unwrap(),
        );
        server
            .service
            .responses
            .lock()
            .unwrap()
            .push_back(Err(status));
        let requester = server.create_requester(ChannelConfig::default(), false, false);
        let shared = Arc::new(build_insert_request());
        let error = requester.handle(Arc::clone(&shared)).await.unwrap_err();
        assert_eq!(error.retry_hint(), RetryHint::Retryable);
        assert!(
            matches!(error, Error::RegionServer { addr, code: tonic::Code::Unavailable, .. } if addr == server.addr)
        );
        requester.handle(Arc::clone(&shared)).await.unwrap();
        let requests = server.service.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(&requests[0].0, shared.as_ref());
        assert_eq!(&requests[1].0, shared.as_ref());
    }

    #[test]
    fn test_retry_hint_wire_compatibility() {
        for (name, wire_hint, expected_hint) in [
            ("legacy_missing", None, RetryHint::NonRetryable),
            ("legacy_retryable", Some("retryable"), RetryHint::Retryable),
            (
                "legacy_non_retryable",
                Some("non_retryable"),
                RetryHint::NonRetryable,
            ),
            (
                "route_refresh",
                Some("retry_after_route_refresh"),
                RetryHint::RetryAfterRouteRefresh,
            ),
            (
                "unknown_future_hint",
                Some("future_retry_hint"),
                RetryHint::NonRetryable,
            ),
        ] {
            let mut status = Status::failed_precondition("region unavailable");
            status.metadata_mut().insert(
                common_error::GREPTIME_DB_HEADER_ERROR_CODE,
                (StatusCode::RegionNotReady as u32)
                    .to_string()
                    .parse()
                    .unwrap(),
            );
            if let Some(hint) = wire_hint {
                status.metadata_mut().insert(
                    common_error::GREPTIME_DB_HEADER_ERROR_RETRY_HINT,
                    hint.parse().unwrap(),
                );
            }
            let error: Error = status.into();
            assert_eq!(error.retry_hint(), expected_hint, "{name}");
            assert_eq!(error.status_code(), StatusCode::RegionNotReady, "{name}");
            assert_eq!(
                error.tonic_code(),
                Some(tonic::Code::FailedPrecondition),
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn test_transport_error_parity_and_datanode_mapping() {
        let server = RegionTestServer::start().await;
        let requester = server.create_requester(ChannelConfig::default(), false, false);
        for hint in [
            RetryHint::Retryable,
            RetryHint::RetryAfterRouteRefresh,
            RetryHint::NonRetryable,
        ] {
            let mut status = Status::failed_precondition("region unavailable");
            status.metadata_mut().insert(
                common_error::GREPTIME_DB_HEADER_ERROR_RETRY_HINT,
                hint.as_str().parse().unwrap(),
            );
            status.metadata_mut().insert(
                common_error::GREPTIME_DB_HEADER_ERROR_CODE,
                (StatusCode::RegionNotFound as u32)
                    .to_string()
                    .parse()
                    .unwrap(),
            );
            server
                .service
                .responses
                .lock()
                .unwrap()
                .extend((0..4).map(|_| Err(status.clone())));
            let mut baseline = api::v1::region::region_client::RegionClient::connect(format!(
                "http://{}",
                server.addr
            ))
            .await
            .unwrap();
            let baseline: Error = baseline
                .handle(build_insert_request())
                .await
                .unwrap_err()
                .into();
            assert_eq!(baseline.status_code(), StatusCode::RegionNotFound);
            assert_eq!(baseline.retry_hint(), hint);
            assert_eq!(baseline.tonic_code(), Some(tonic::Code::FailedPrecondition));
            let owned = requester.handle(build_insert_request()).await.unwrap_err();
            let shared = requester
                .handle(Arc::new(build_insert_request()))
                .await
                .unwrap_err();
            for error in [owned, shared] {
                assert_eq!(error.status_code(), baseline.status_code());
                assert_eq!(error.retry_hint(), baseline.retry_hint());
                assert_eq!(error.tonic_code(), baseline.tonic_code());
            }
            let datanode: &dyn Datanode = &requester;
            let error = datanode
                .handle_request(Arc::new(build_insert_request()))
                .await
                .unwrap_err();
            assert_eq!(error.status_code(), StatusCode::RegionNotFound);
            assert_eq!(error.retry_hint(), hint);
            assert!(matches!(error, meta_error::Error::External { .. }));
        }
    }

    #[tokio::test]
    async fn test_datanode_transport_retry_hints() {
        let server = RegionTestServer::start().await;
        let requester = server.create_requester(ChannelConfig::default(), false, false);
        let datanode: &dyn Datanode = &requester;
        let statuses = [
            tonic::Code::Unavailable,
            tonic::Code::Cancelled,
            tonic::Code::DeadlineExceeded,
            tonic::Code::FailedPrecondition,
        ]
        .into_iter()
        .flat_map(|code| {
            [
                None,
                Some(RetryHint::NonRetryable),
                Some(RetryHint::Retryable),
                Some(RetryHint::RetryAfterRouteRefresh),
            ]
            .into_iter()
            .map(move |hint| (code, hint))
        });
        for (code, hint) in statuses {
            for body in [
                region_request::Body::Inserts(Default::default()),
                region_request::Body::Deletes(Default::default()),
                region_request::Body::BulkInsert(Default::default()),
                region_request::Body::Create(Default::default()),
                region_request::Body::RemoteDynFilter(Default::default()),
            ] {
                let request_type = body.as_ref().to_string();
                let mut status = Status::new(code, "request failed");
                // Metadata status is deliberately different from the transport status.
                status.metadata_mut().insert(
                    common_error::GREPTIME_DB_HEADER_ERROR_CODE,
                    (StatusCode::RegionNotReady as u32)
                        .to_string()
                        .parse()
                        .unwrap(),
                );
                if let Some(hint) = hint {
                    status.metadata_mut().insert(
                        common_error::GREPTIME_DB_HEADER_ERROR_RETRY_HINT,
                        hint.as_str().parse().unwrap(),
                    );
                }
                let original = Error::from(status.clone());
                let expected = if original.should_retry() && !original.retry_hint().is_retryable() {
                    RetryHint::Retryable
                } else {
                    original.retry_hint()
                };
                server
                    .service
                    .responses
                    .lock()
                    .unwrap()
                    .extend([Err(status.clone()), Err(status)]);
                let request = RegionRequest {
                    header: None,
                    body: Some(body),
                };
                let shared = Arc::new(request);
                let shared_error = datanode
                    .handle_request(Arc::clone(&shared))
                    .await
                    .unwrap_err();
                assert_eq!(Arc::strong_count(&shared), 1);
                let request = Arc::try_unwrap(shared).unwrap();
                let owned_error = datanode
                    .handle_request(Arc::new(request))
                    .await
                    .unwrap_err();
                for error in [owned_error, shared_error] {
                    assert_eq!(
                        error.retry_hint(),
                        expected,
                        "{code:?}, {hint:?}, {request_type}"
                    );
                    assert_eq!(error.retry_hint().is_retryable(), original.should_retry());
                    assert_eq!(
                        error.submission_disposition(),
                        Some(SubmissionDisposition::PotentiallySubmitted),
                        "{code:?}, {hint:?}, {request_type}"
                    );
                    assert_eq!(error.status_code(), StatusCode::RegionNotReady);
                    let meta_error::Error::External { source, .. } = error else {
                        panic!("expected an external error");
                    };
                    assert_eq!(source.retry_hint(), expected);
                    let Error::RegionServer {
                        source,
                        code: actual_code,
                        ..
                    } = source.as_any().downcast_ref::<Error>().unwrap()
                    else {
                        panic!("expected a region server error");
                    };
                    assert_eq!(*actual_code, code);
                    assert_eq!(source.retry_hint(), original.retry_hint());
                    assert_eq!(source.to_string(), original.to_string());
                }
            }
        }
    }

    #[tokio::test]
    async fn test_shared_request_preserves_response_header_errors() {
        let server = RegionTestServer::start().await;
        server.service.responses.lock().unwrap().extend([
            Ok(PbRegionResponse::default()),
            Ok(build_response(StatusCode::RegionNotFound)),
        ]);
        let requester = server.create_requester(ChannelConfig::default(), false, false);
        let shared = Arc::new(build_insert_request());
        assert!(matches!(
            requester.handle(Arc::clone(&shared)).await.unwrap_err(),
            Error::IllegalDatabaseResponse { .. }
        ));
        assert!(matches!(
            requester.handle(shared).await.unwrap_err(),
            Error::Server {
                code: StatusCode::RegionNotFound,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn test_shared_request_respects_configured_message_limits() {
        let server = RegionTestServer::start().await;
        let shared = Arc::new(build_insert_request());
        for send_limit in [true, false] {
            let mut config = ChannelConfig::default();
            if send_limit {
                config.max_send_message_size = "1B".parse().unwrap();
            } else {
                config.max_recv_message_size = "1B".parse().unwrap();
            }
            let mut baseline = api::v1::region::region_client::RegionClient::connect(format!(
                "http://{}",
                server.addr
            ))
            .await
            .unwrap()
            .max_encoding_message_size(config.max_send_message_size.as_bytes() as usize)
            .max_decoding_message_size(config.max_recv_message_size.as_bytes() as usize);
            let baseline: Error = baseline
                .handle(build_insert_request())
                .await
                .unwrap_err()
                .into();
            if !send_limit {
                assert_eq!(
                    baseline.tonic_code(),
                    Some(tonic::Code::OutOfRange),
                    "{baseline:?}"
                );
            }
            let requester = server.create_requester(config, false, false);
            let error = requester.handle(Arc::clone(&shared)).await.unwrap_err();
            assert_eq!(
                error.tonic_code(),
                baseline.tonic_code(),
                "shared: {error:?}; generated: {baseline:?}"
            );
            assert_eq!(
                error.status_code(),
                baseline.status_code(),
                "shared: {error:?}; generated: {baseline:?}"
            );
            let Error::RegionServer { source, .. } = &error else {
                panic!("expected a region server error: {error:?}");
            };
            assert_eq!(
                source.retry_hint(),
                baseline.retry_hint(),
                "shared: {error:?}; generated: {baseline:?}"
            );
            assert_eq!(
                server.service.requests.lock().unwrap().len(),
                if send_limit { 0 } else { 2 }
            );
        }
        let requester = server.create_requester(ChannelConfig::default(), false, false);
        requester.handle(shared).await.unwrap();
    }

    #[tokio::test]
    async fn test_inserts_and_bulk_insert_use_transport_compression() {
        let server = RegionTestServer::start().await;
        let requester = server.create_requester(ChannelConfig::default(), true, true);
        let send_only_requester = server.create_requester(ChannelConfig::default(), true, false);
        let accept_only_requester = server.create_requester(ChannelConfig::default(), false, true);
        let disabled_requester = server.create_requester(ChannelConfig::default(), false, false);
        let inserts = || RegionRequest {
            body: Some(region_request::Body::Inserts(Default::default())),
            ..Default::default()
        };
        let bulk_insert = || RegionRequest {
            body: Some(region_request::Body::BulkInsert(
                BulkInsertRequest::default(),
            )),
            ..Default::default()
        };

        requester.handle(inserts()).await.unwrap();
        send_only_requester.handle(inserts()).await.unwrap();
        accept_only_requester.handle(inserts()).await.unwrap();
        requester.handle(bulk_insert()).await.unwrap();
        disabled_requester.handle(bulk_insert()).await.unwrap();
        requester
            .handle(build_remote_dyn_filter_unregister_request(
                "query-1",
                RemoteDynFilterUnregister {
                    filter_id: "filter-1".to_string(),
                },
            ))
            .await
            .unwrap();

        assert_eq!(
            vec![
                (true, true),
                (true, false),
                (false, true),
                (true, true),
                (false, false),
                (false, false)
            ],
            server
                .service
                .requests
                .lock()
                .unwrap()
                .iter()
                .map(|(_, send, accept)| (*send, *accept))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_flight_stream_error_preserves_peer_address() {
        let error = flight_stream_error(
            "127.0.0.1:4001",
            tonic::Status::unavailable("datanode unavailable").into(),
        );

        assert!(matches!(
            error,
            error::Error::FlightStream {
                addr,
                tonic_code: tonic::Code::Unavailable,
                ..
            } if addr == "127.0.0.1:4001"
        ));
    }

    #[tokio::test]
    async fn test_empty_flight_stream_preserves_peer_address() {
        let Err(error) = recordbatches_from_flight_message_stream(
            "127.0.0.1:4001".to_string(),
            stream::empty::<Result<FlightMessage>>(),
        )
        .await
        else {
            panic!("expected empty Flight stream to fail");
        };

        assert!(matches!(
            error,
            error::Error::FlightStream {
                addr,
                tonic_code: tonic::Code::Unknown,
                ..
            } if addr == "127.0.0.1:4001"
        ));
    }

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![ColumnSchema::new(
            "v",
            ConcreteDataType::int32_datatype(),
            false,
        )]))
    }

    fn test_metrics_json() -> String {
        serde_json::to_string(&RecordBatchMetrics {
            elapsed_compute: 7,
            ..Default::default()
        })
        .unwrap()
    }

    #[tokio::test]
    async fn test_partial_response_validation_and_compression() {
        let server = RegionTestServer::start().await;
        let requester = server.create_requester(ChannelConfig::default(), true, true);
        let mut request = build_insert_request();
        if let Some(region_request::Body::Inserts(inserts)) = &mut request.body {
            inserts.requests.push(inserts.requests[0].clone());
        }
        let request = Arc::new(with_partial_result(request));
        let failure = RegionRequestFailure {
            request_index: 0,
            status: Some(PbStatus {
                status_code: StatusCode::RegionNotFound as u32,
                err_msg: "moved".to_string(),
                retry_hint: "retry_after_route_refresh".to_string(),
            }),
        };
        for (failures, valid) in [
            (vec![], true),
            (vec![failure.clone()], true),
            (vec![failure.clone(), failure.clone()], false),
            (
                vec![RegionRequestFailure {
                    request_index: u32::MAX,
                    ..failure.clone()
                }],
                false,
            ),
            (
                vec![RegionRequestFailure {
                    request_index: 0,
                    status: None,
                }],
                false,
            ),
            (
                vec![RegionRequestFailure {
                    request_index: 0,
                    status: Some(PbStatus::default()),
                }],
                false,
            ),
            (
                vec![RegionRequestFailure {
                    request_index: 0,
                    status: Some(PbStatus {
                        status_code: u32::MAX,
                        ..Default::default()
                    }),
                }],
                false,
            ),
        ] {
            let has_error = !failures.is_empty();
            server
                .service
                .responses
                .lock()
                .unwrap()
                .push_back(Ok(PbRegionResponse {
                    header: Some(ResponseHeader {
                        status: Some(PbStatus {
                            status_code: if has_error {
                                StatusCode::PartialFailure
                            } else {
                                StatusCode::Success
                            } as u32,
                            ..Default::default()
                        }),
                    }),
                    affected_rows: 3,
                    extensions: std::collections::HashMap::from([("test".to_string(), vec![1, 2])]),
                    failures,
                    ..Default::default()
                }));
            let response = requester.handle_inner(Arc::clone(&request)).await;
            if valid {
                if has_error {
                    let error = response.unwrap_err();
                    assert!(error.output_msg().contains("entry 0"));
                    assert_eq!(error.submission_disposition(), None);
                    assert!(error.output_msg().contains("moved"));
                    let error: common_meta::error::Error = error.into();
                    assert_eq!(error.submission_disposition(), None);
                    assert!(error.output_msg().contains("moved"));
                    let common_meta::error::Error::PartialRegion { response } = error else {
                        panic!("Expected partial region failure");
                    };
                    assert_eq!(response.affected_rows, 3);
                    assert_eq!(response.extensions["test"], vec![1, 2]);
                    assert_eq!(response.failures[0].1.submission_disposition(), None);
                    assert_eq!(
                        response.failures[0].1.retry_hint(),
                        RetryHint::RetryAfterRouteRefresh
                    );
                } else {
                    let response = response.unwrap();
                    assert_eq!(response.affected_rows, 3);
                    assert_eq!(response.extensions["test"], vec![1, 2]);
                }
            } else {
                assert!(matches!(
                    response.unwrap_err(),
                    Error::IllegalDatabaseResponse { .. }
                ));
            }
        }
        for (received, send, accept) in server.service.requests.lock().unwrap().iter() {
            assert_eq!(received, request.as_ref());
            assert!(*send && *accept);
        }
        assert_eq!(Arc::strong_count(&request), 1);
    }

    #[test]
    fn test_partial_response_envelope() {
        let failure = RegionRequestFailure {
            request_index: 0,
            status: Some(PbStatus {
                status_code: StatusCode::RegionNotFound as u32,
                retry_hint: RetryHint::RetryAfterRouteRefresh.as_str().to_string(),
                ..Default::default()
            }),
        };
        for (status, failures, count) in [
            (Some(StatusCode::Success), vec![failure.clone()], Some(2)),
            (Some(StatusCode::PartialFailure), vec![], Some(2)),
            (
                Some(StatusCode::PartialFailure),
                vec![failure.clone()],
                None,
            ),
            (None, vec![failure.clone()], Some(2)),
        ] {
            let response = PbRegionResponse {
                header: status.map(|code| ResponseHeader {
                    status: Some(PbStatus {
                        status_code: code as u32,
                        ..Default::default()
                    }),
                }),
                failures,
                ..Default::default()
            };
            assert!(matches!(
                match count {
                    Some(count) => decode_write_response(response, count),
                    None => decode_region_response(response),
                },
                Err(Error::IllegalDatabaseResponse { .. })
            ));
        }
        let response = PbRegionResponse {
            header: Some(ResponseHeader {
                status: Some(PbStatus {
                    status_code: StatusCode::PartialFailure as u32,
                    ..Default::default()
                }),
            }),
            failures: vec![failure],
            ..Default::default()
        };
        // A partial envelope must not be interpreted as success by the header-only decoder.
        assert!(check_response_header(&response.header).is_err());
        let error = decode_write_response(response, 1).unwrap_err();
        assert_eq!(error.submission_disposition(), None);
        assert_eq!(error.status_code(), StatusCode::RegionNotFound);
        assert_eq!(error.retry_hint(), RetryHint::RetryAfterRouteRefresh);
    }

    #[test]
    fn test_partial_write_entry_count_requires_header_opt_in() {
        let mut request = build_insert_request();
        assert_eq!(None, partial_write_entry_count(&request));
        request = with_partial_result(request);
        assert_eq!(Some(1), partial_write_entry_count(&request));
        if let Some(region_request::Body::Inserts(inserts)) = &mut request.body {
            inserts.requests.push(inserts.requests[0].clone());
        }
        assert_eq!(Some(2), partial_write_entry_count(&request));
        request.body = Some(region_request::Body::BulkInsert(Default::default()));
        assert_eq!(None, partial_write_entry_count(&request));

        // A negotiated count is enforced: an index outside the entries is not a notification.
        let response = PbRegionResponse {
            header: Some(ResponseHeader {
                status: Some(PbStatus {
                    status_code: StatusCode::PartialFailure as u32,
                    ..Default::default()
                }),
            }),
            failures: vec![RegionRequestFailure {
                request_index: 1,
                status: Some(PbStatus {
                    status_code: StatusCode::RegionNotFound as u32,
                    ..Default::default()
                }),
            }],
            ..Default::default()
        };
        assert!(matches!(
            decode_region_response_for_write(response, Some(1)),
            Err(Error::IllegalDatabaseResponse { .. })
        ));
    }

    #[test]
    fn test_partial_error_preserves_status_and_retry_hint() {
        let expected_message = "Region request has 2 failed entries; entry 0: first input failed";
        for code in [StatusCode::StorageUnavailable, StatusCode::InvalidArguments] {
            let response = PbRegionResponse {
                header: Some(ResponseHeader {
                    status: Some(PbStatus {
                        status_code: StatusCode::PartialFailure as u32,
                        ..Default::default()
                    }),
                }),
                failures: vec![
                    RegionRequestFailure {
                        request_index: 1,
                        status: Some(PbStatus {
                            status_code: StatusCode::Internal as u32,
                            err_msg: "later input failed".to_string(),
                            ..Default::default()
                        }),
                    },
                    RegionRequestFailure {
                        request_index: 0,
                        status: Some(PbStatus {
                            status_code: code as u32,
                            err_msg: "first input failed".to_string(),
                            retry_hint: RetryHint::NonRetryable.as_str().to_string(),
                        }),
                    },
                ],
                ..Default::default()
            };
            let error = decode_write_response(response, 2).unwrap_err();
            assert_eq!(code, error.status_code());
            assert_eq!(expected_message, error.to_string());
            assert_eq!(RetryHint::Retryable, error.retry_hint());
            let error: common_meta::error::Error = error.into();
            assert_eq!(code, error.status_code());
            assert_eq!(expected_message, error.to_string());
            assert_eq!(RetryHint::Retryable, error.retry_hint());
            let common_meta::error::Error::PartialRegion { response } = error else {
                panic!("expected partial result")
            };
            assert!(
                response
                    .failures
                    .iter()
                    .all(|(_, error)| error.retry_hint() == RetryHint::NonRetryable)
            );
        }
    }

    #[tokio::test]
    async fn test_region_rpc_errors() {
        let server = RegionTestServer::start().await;
        let requester = server.create_requester(ChannelConfig::default(), false, false);
        let request = Arc::new(build_insert_request());
        let mut business_error = Status::unimplemented("unsupported write");
        business_error.metadata_mut().insert(
            common_error::GREPTIME_DB_HEADER_ERROR_CODE,
            (StatusCode::Unsupported as u32)
                .to_string()
                .parse()
                .unwrap(),
        );
        for status in [
            Status::unimplemented("unknown method"),
            business_error,
            Status::unavailable("lost response"),
            Status::deadline_exceeded("timeout"),
        ] {
            let code = status.code();
            server
                .service
                .responses
                .lock()
                .unwrap()
                .push_back(Err(status));
            let error = requester
                .handle_inner(Arc::clone(&request))
                .await
                .unwrap_err();
            assert!(matches!(error, Error::RegionServer { code: actual, .. } if actual == code));
        }
        assert_eq!(server.service.requests.lock().unwrap().len(), 4);
    }

    #[test]
    fn test_check_response_header() {
        for (hint, expected) in [
            ("retryable", RetryHint::Retryable),
            (
                "retry_after_route_refresh",
                RetryHint::RetryAfterRouteRefresh,
            ),
            ("non_retryable", RetryHint::NonRetryable),
            ("", RetryHint::NonRetryable),
            ("future_hint", RetryHint::NonRetryable),
        ] {
            let error = check_response_header(&Some(ResponseHeader {
                status: Some(PbStatus {
                    status_code: StatusCode::RegionNotFound as u32,
                    err_msg: "region moved".to_string(),
                    retry_hint: hint.to_string(),
                }),
            }))
            .unwrap_err();
            assert_eq!(error.retry_hint(), expected, "{hint}");
        }

        let result = check_response_header(&None);
        assert!(matches!(
            result.unwrap_err(),
            Error::IllegalDatabaseResponse { .. }
        ));

        let result = check_response_header(&Some(ResponseHeader { status: None }));
        assert!(matches!(
            result.unwrap_err(),
            Error::IllegalDatabaseResponse { .. }
        ));

        let result = check_response_header(&Some(ResponseHeader {
            status: Some(PbStatus {
                status_code: StatusCode::Success as u32,
                err_msg: String::default(),
                ..Default::default()
            }),
        }));
        assert!(result.is_ok());

        let result = check_response_header(&Some(ResponseHeader {
            status: Some(PbStatus {
                status_code: u32::MAX,
                err_msg: String::default(),
                ..Default::default()
            }),
        }));
        assert!(matches!(
            result.unwrap_err(),
            Error::IllegalDatabaseResponse { .. }
        ));

        let result = check_response_header(&Some(ResponseHeader {
            status: Some(PbStatus {
                status_code: StatusCode::Internal as u32,
                err_msg: "blabla".to_string(),
                ..Default::default()
            }),
        }));
        let Error::Server { code, msg, .. } = result.unwrap_err() else {
            unreachable!()
        };
        assert_eq!(code, StatusCode::Internal);
        assert_eq!(msg, "blabla");
    }

    #[test]
    fn test_build_remote_dyn_filter_request_sets_header_and_body() {
        let request = build_remote_dyn_filter_update_request(
            "query-1",
            RemoteDynFilterUpdate {
                filter_id: "filter-1".to_string(),
                payload: vec![1, 2, 3],
                generation: 7,
                is_complete: false,
            },
        );

        request.header.expect("remote dyn filter header must exist");

        let body = request.body.expect("remote dyn filter body must exist");
        let region_request::Body::RemoteDynFilter(remote_request) = body else {
            panic!("expected remote dyn filter request body");
        };

        assert_eq!(remote_request.query_id, "query-1");
        assert!(matches!(
            remote_request.action,
            Some(remote_dyn_filter_request::Action::Update(_))
        ));
    }

    #[test]
    fn test_build_remote_dyn_filter_unregister_request_sets_header_and_body() {
        let request = build_remote_dyn_filter_unregister_request(
            "query-1",
            RemoteDynFilterUnregister {
                filter_id: "filter-9".to_string(),
            },
        );

        request.header.expect("remote dyn filter header must exist");

        let body = request.body.expect("remote dyn filter body must exist");
        let region_request::Body::RemoteDynFilter(remote_request) = body else {
            panic!("expected remote dyn filter request body");
        };

        assert_eq!(remote_request.query_id, "query-1");
        assert!(matches!(
            remote_request.action,
            Some(remote_dyn_filter_request::Action::Unregister(_))
        ));
    }

    #[tokio::test]
    async fn test_record_batch_stream_continues_after_pre_batch_metrics() {
        let schema = test_schema();
        let batch = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_slice([1])) as VectorRef],
        )
        .unwrap();

        let mut recordbatches = recordbatches_from_flight_message_stream(
            "test-peer".to_string(),
            stream::iter(vec![
                Ok(FlightMessage::Schema(schema.arrow_schema().clone())),
                Ok(FlightMessage::Metrics(test_metrics_json())),
                Ok(FlightMessage::RecordBatch(batch.into_df_record_batch())),
            ]),
        )
        .await
        .unwrap();

        let batch = recordbatches.next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(recordbatches.next().await.is_none());

        let metrics = recordbatches.metrics().unwrap();
        assert_eq!(metrics.elapsed_compute, 7);
    }

    #[tokio::test]
    async fn test_record_batch_is_yielded_without_waiting_for_next_message() {
        let schema = test_schema();
        let batch = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_slice([1])) as VectorRef],
        )
        .unwrap();

        let messages = stream::iter(vec![
            Ok(FlightMessage::Schema(schema.arrow_schema().clone())),
            Ok(FlightMessage::RecordBatch(batch.into_df_record_batch())),
        ])
        .chain(stream::pending::<Result<FlightMessage>>());
        let mut recordbatches =
            recordbatches_from_flight_message_stream("test-peer".to_string(), messages)
                .await
                .unwrap();

        let batch = tokio::time::timeout(Duration::from_secs(1), recordbatches.next())
            .await
            .expect("the first batch must not wait for lookahead")
            .unwrap()
            .unwrap();
        assert_eq!(batch.num_rows(), 1);
    }

    #[tokio::test]
    async fn test_malformed_region_metrics_are_non_fatal() {
        let schema = test_schema();
        let batch = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_slice([1])) as VectorRef],
        )
        .unwrap();
        let mut recordbatches = recordbatches_from_flight_message_stream(
            "test-peer".to_string(),
            stream::iter(vec![
                Ok(FlightMessage::Schema(schema.arrow_schema().clone())),
                Ok(FlightMessage::Metrics("{not-json}".to_string())),
                Ok(FlightMessage::RecordBatch(batch.into_df_record_batch())),
            ]),
        )
        .await
        .unwrap();

        assert_eq!(recordbatches.next().await.unwrap().unwrap().num_rows(), 1);
        assert!(recordbatches.next().await.is_none());
    }

    #[tokio::test]
    async fn test_record_batch_stream_preserves_following_record_batch() {
        let schema = test_schema();
        let first_batch = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_slice([1])) as VectorRef],
        )
        .unwrap();
        let second_batch = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_slice([2])) as VectorRef],
        )
        .unwrap();

        let mut recordbatches = recordbatches_from_flight_message_stream(
            "test-peer".to_string(),
            stream::iter(vec![
                Ok(FlightMessage::Schema(schema.arrow_schema().clone())),
                Ok(FlightMessage::RecordBatch(
                    first_batch.into_df_record_batch(),
                )),
                Ok(FlightMessage::RecordBatch(
                    second_batch.into_df_record_batch(),
                )),
            ]),
        )
        .await
        .unwrap();

        let first_batch = recordbatches.next().await.unwrap().unwrap();
        let second_batch = recordbatches.next().await.unwrap().unwrap();
        assert_eq!(
            first_batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            1
        );
        assert_eq!(
            second_batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            2
        );
        assert!(recordbatches.next().await.is_none());
    }

    #[tokio::test]
    async fn test_record_batch_stream_captures_final_metrics_after_record_batch() {
        let schema = test_schema();
        let batch = RecordBatch::new(
            schema.clone(),
            vec![Arc::new(Int32Vector::from_slice([1])) as VectorRef],
        )
        .unwrap();
        let final_metrics = serde_json::to_string(&RecordBatchMetrics {
            elapsed_compute: 99,
            ..Default::default()
        })
        .unwrap();
        let mut recordbatches = recordbatches_from_flight_message_stream(
            "test-peer".to_string(),
            stream::iter(vec![
                Ok(FlightMessage::Schema(schema.arrow_schema().clone())),
                Ok(FlightMessage::RecordBatch(batch.into_df_record_batch())),
                Ok(FlightMessage::Metrics(final_metrics)),
            ]),
        )
        .await
        .unwrap();

        assert_eq!(recordbatches.next().await.unwrap().unwrap().num_rows(), 1);
        assert!(recordbatches.next().await.is_none());
        assert_eq!(recordbatches.metrics().unwrap().elapsed_compute, 99);
    }

    #[tokio::test]
    async fn test_record_batch_stream_exposes_error_after_pre_batch_metrics() {
        let schema = test_schema();
        let mut recordbatches = recordbatches_from_flight_message_stream(
            "test-peer".to_string(),
            stream::iter(vec![
                Ok(FlightMessage::Schema(schema.arrow_schema().clone())),
                Ok(FlightMessage::Metrics(test_metrics_json())),
                Err(Error::from(Status::internal("boom after metrics"))),
            ]),
        )
        .await
        .unwrap();

        let err = recordbatches.next().await.unwrap().unwrap_err();
        // The failure keeps its message: a client reading the error learns what went wrong, not
        // just that a stream failed.
        assert!(
            err.to_string().starts_with("External error: "),
            "unexpected error: {err}"
        );
        assert!(
            err.to_string().contains("boom after metrics"),
            "unexpected error: {err}"
        );
        assert!(recordbatches.next().await.is_none());
    }

    #[tokio::test]
    async fn test_flight_scan_bounds_roundtrip_and_unimplemented_degradation() {
        use std::pin::Pin;

        use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
        use arrow_flight::{
            Action, ActionType, Criteria, Empty, FlightData, FlightInfo, HandshakeRequest,
            HandshakeResponse, PollInfo, PutResult, SchemaResult,
        };
        use common_query::request::{BatchScanBoundsWireRequest, RegionScanBoundsEntry};
        use store_api::region_engine::RegionScanBounds;
        use store_api::storage::RegionId;

        type FlightStream<T> =
            Pin<Box<dyn futures_util::Stream<Item = std::result::Result<T, Status>> + Send>>;

        #[derive(Clone)]
        enum TestFlightBoundsService {
            Upgraded,
            Legacy,
            Metadata(&'static [u8]),
        }

        #[tonic::async_trait]
        impl FlightService for TestFlightBoundsService {
            type HandshakeStream = FlightStream<HandshakeResponse>;
            type ListFlightsStream = FlightStream<FlightInfo>;
            type DoGetStream = FlightStream<FlightData>;
            type DoPutStream = FlightStream<PutResult>;
            type DoExchangeStream = FlightStream<FlightData>;
            type DoActionStream = FlightStream<arrow_flight::Result>;
            type ListActionsStream = FlightStream<ActionType>;

            async fn handshake(
                &self,
                _: Request<tonic::Streaming<HandshakeRequest>>,
            ) -> std::result::Result<Response<Self::HandshakeStream>, Status> {
                Err(Status::unimplemented("unimplemented"))
            }

            async fn list_flights(
                &self,
                _: Request<Criteria>,
            ) -> std::result::Result<Response<Self::ListFlightsStream>, Status> {
                Err(Status::unimplemented("unimplemented"))
            }

            async fn get_flight_info(
                &self,
                request: Request<FlightDescriptor>,
            ) -> std::result::Result<Response<FlightInfo>, Status> {
                match self {
                    Self::Legacy => return Err(Status::unimplemented("pre-upgrade datanode")),
                    Self::Metadata(bytes) => {
                        return Ok(Response::new(FlightInfo::new().with_app_metadata(*bytes)));
                    }
                    Self::Upgraded => {}
                }
                let wire_req =
                    BatchScanBoundsWireRequest::from_cmd(request.into_inner().cmd).unwrap();
                let req = wire_req.into_request(Instant::now()).unwrap();
                let resp = BatchScanBoundsResponse {
                    regions: req
                        .region_ids
                        .into_iter()
                        .map(|id| RegionScanBoundsEntry {
                            region_id: id,
                            bounds: Some(RegionScanBounds {
                                max_rows: 1024,
                                scan_cost_bytes: 8192,
                            }),
                        })
                        .collect(),
                    consumed_work_units: 7,
                };
                let bytes = resp.encode_flight_metadata();
                Ok(Response::new(FlightInfo::new().with_app_metadata(bytes)))
            }

            async fn poll_flight_info(
                &self,
                _: Request<FlightDescriptor>,
            ) -> std::result::Result<Response<PollInfo>, Status> {
                Err(Status::unimplemented("unimplemented"))
            }

            async fn get_schema(
                &self,
                _: Request<FlightDescriptor>,
            ) -> std::result::Result<Response<SchemaResult>, Status> {
                Err(Status::unimplemented("unimplemented"))
            }

            async fn do_get(
                &self,
                _: Request<Ticket>,
            ) -> std::result::Result<Response<Self::DoGetStream>, Status> {
                Err(Status::unimplemented("unimplemented"))
            }

            async fn do_put(
                &self,
                _: Request<tonic::Streaming<FlightData>>,
            ) -> std::result::Result<Response<Self::DoPutStream>, Status> {
                Err(Status::unimplemented("unimplemented"))
            }

            async fn do_exchange(
                &self,
                _: Request<tonic::Streaming<FlightData>>,
            ) -> std::result::Result<Response<Self::DoExchangeStream>, Status> {
                Err(Status::unimplemented("unimplemented"))
            }

            async fn do_action(
                &self,
                _: Request<Action>,
            ) -> std::result::Result<Response<Self::DoActionStream>, Status> {
                Err(Status::unimplemented("unimplemented"))
            }

            async fn list_actions(
                &self,
                _: Request<Empty>,
            ) -> std::result::Result<Response<Self::ListActionsStream>, Status> {
                Err(Status::unimplemented("unimplemented"))
            }
        }

        async fn start_flight(
            service: TestFlightBoundsService,
        ) -> (RegionRequester, JoinHandle<()>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let task = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(FlightServiceServer::new(service))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
            let requester = RegionRequester::new(
                Client::with_manager_and_urls(
                    ChannelManager::with_config(ChannelConfig::default(), None),
                    [addr],
                ),
                false,
                false,
            );
            (requester, task)
        }

        let r0 = RegionId::new(77, 0);
        let r1 = RegionId::new(77, 1);

        // 1. Upgraded datanode returns real bounds and consumed_work_units.
        let (upgraded_client, upgraded_task) =
            start_flight(TestFlightBoundsService::Upgraded).await;
        let resp = upgraded_client
            .handle_scan_bounds(BatchScanBoundsRequest::empty_for_test(
                77,
                vec![r0, r1],
                Duration::from_secs(2),
            ))
            .await
            .unwrap();
        assert_eq!(resp.consumed_work_units, 7);
        assert_eq!(resp.regions.len(), 2);
        assert_eq!(
            resp.regions[0].bounds,
            Some(RegionScanBounds {
                max_rows: 1024,
                scan_cost_bytes: 8192,
            })
        );
        upgraded_task.abort();

        // A valid estimate without work accounting must degrade just like an unsupported peer.
        let missing_work = include_bytes!(
            "../../../tests/compatibility/wire/flight_scan_bounds/response_v1_missing_consumed_work_units.pb"
        );
        let region_id = RegionId::new(1024, 0);
        for service in [
            TestFlightBoundsService::Legacy,
            TestFlightBoundsService::Metadata(missing_work),
            // Future envelope version with an opaque payload.
            TestFlightBoundsService::Metadata(&[0x08, 0x02, 0x12, 0x01, 0xff]),
        ] {
            let (client, task) = start_flight(service).await;
            let response = client
                .handle_scan_bounds(BatchScanBoundsRequest::empty_for_test(
                    1024,
                    vec![region_id],
                    Duration::from_secs(2),
                ))
                .await
                .unwrap();
            assert_eq!(
                response,
                BatchScanBoundsResponse::unknown_for_regions(&[region_id])
            );
            task.abort();
        }
    }
}
