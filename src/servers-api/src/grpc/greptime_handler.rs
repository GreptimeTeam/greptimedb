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

//! Handler for Greptime Database service. It's implemented by frontend.

use std::collections::HashMap;
use std::future::Future;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::str::FromStr;
use std::sync::{Arc, RwLock};
use std::time::Instant;

use api::helper::request_type;
use api::v1::greptime_request::Request as QueryRequest;
use api::v1::query_request::Query;
use api::v1::{GreptimeRequest, QueryRequest as ApiQueryRequest, RequestHeader};
use auth::UserProviderRef;
use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_grpc::flight::do_put::DoPutResponse;
use common_query::Output;
use common_runtime::Runtime;
use common_runtime::runtime::RuntimeTrait;
use common_session::ReadPreference;
use common_telemetry::tracing_context::{FutureExt, TracingContext};
use common_telemetry::{debug, error, tracing, warn};
use common_time::Timezone;
use common_time::timezone::parse_timezone;
use futures_util::{FutureExt as _, Stream, StreamExt, future, stream};
use session::context::{Channel, QueryContextBuilder, QueryContextRef};
use session::hints::{INSERT_SKIP_WAL_HINT, READ_PREFERENCE_HINT, is_reserved_extension_key};
use snafu::{OptionExt, ResultExt};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;

use crate::error::{
    AuthSnafu, InvalidParameterSnafu, InvalidQuerySnafu, Result, UnknownHintSnafu,
    UnreadPutResponsesSnafu,
};
use crate::grpc::cancellation::{TaskDropPolicy, await_request_task};
use crate::grpc::flight::PutRecordBatchRequestStream;
use crate::grpc::memory_limit::RequestCharge;
use crate::grpc::{FlightCompression, TonicResult, context_auth};
use crate::metrics::{self, METRIC_AUTH_FAILURE, METRIC_SERVER_GRPC_DB_REQUEST_TIMER};
use crate::query_handler::grpc::ServerGrpcQueryHandlerRef;

/// Responses a DoPut stream holds for a client that has not read them; past this the stream
/// ends with `ResourceExhausted`. A queued response is 32 bytes (`Status` is boxed), so this
/// caps a stream at about 32 KiB plus the messages of queued errors.
const MAX_PENDING_PUT_RESPONSES: usize = 1024;

#[derive(Clone)]
pub struct GreptimeRequestHandler {
    handler: ServerGrpcQueryHandlerRef,
    pub(crate) user_provider: Option<UserProviderRef>,
    runtime: Option<Runtime>,
    pub(crate) flight_compression: FlightCompression,
}

impl GreptimeRequestHandler {
    pub fn new(
        handler: ServerGrpcQueryHandlerRef,
        user_provider: Option<UserProviderRef>,
        runtime: Option<Runtime>,
        flight_compression: FlightCompression,
    ) -> Self {
        Self {
            handler,
            user_provider,
            runtime,
            flight_compression,
        }
    }

    /// Returns whether requests execute on their own task instead of inline in the caller.
    pub(crate) fn spawns_requests(&self) -> bool {
        self.runtime.is_some()
    }

    #[tracing::instrument(skip_all, fields(protocol = "grpc", request_type = get_request_type(&request)))]
    pub(crate) async fn handle_request(
        &self,
        request: GreptimeRequest,
        hints: Vec<(String, String)>,
        channel: Channel,
        charge: Option<RequestCharge>,
    ) -> Result<Output> {
        let header = request.header.as_ref();
        let hints = crate::hint_headers::validate_public_hints(hints)?;
        let query_ctx = create_query_context(channel, header, hints, HashMap::new())?;
        let query = request.request.context(InvalidQuerySnafu {
            reason: "Expecting non-empty GreptimeRequest.",
        })?;
        self.auth_and_bind_schema(request.header.as_ref(), &query, &query_ctx)
            .await?;
        self.execute_request(query, query_ctx, charge).await
    }

    pub(crate) async fn auth_and_bind_schema(
        &self,
        header: Option<&RequestHeader>,
        query: &QueryRequest,
        query_ctx: &QueryContextRef,
    ) -> Result<()> {
        let user_info = context_auth::authenticate(self.user_provider.clone(), header).await?;
        query_ctx.set_current_user(user_info.clone());

        let is_sql = matches!(
            query,
            QueryRequest::Query(ApiQueryRequest {
                query: Some(Query::Sql(_)),
            })
        );
        if !is_sql {
            if query_ctx.current_schema().is_empty() {
                query_ctx.set_current_schema(DEFAULT_SCHEMA_NAME);
            }
            return context_auth::authorize_schema(
                self.user_provider.as_ref(),
                query_ctx.current_catalog(),
                &query_ctx.current_schema(),
                &user_info,
            )
            .await;
        }

        if !query_ctx.current_schema().is_empty() {
            return context_auth::authorize_schema(
                self.user_provider.as_ref(),
                query_ctx.current_catalog(),
                &query_ctx.current_schema(),
                &user_info,
            )
            .await;
        }

        let catalog = query_ctx.current_catalog().to_string();
        if let Some(provider) = &self.user_provider
            && let Err(error) = provider
                .authorize(&catalog, DEFAULT_SCHEMA_NAME, &user_info)
                .await
        {
            if matches!(
                error.status_code(),
                StatusCode::AccessDenied | StatusCode::PermissionDenied
            ) {
                return Ok(());
            }
            METRIC_AUTH_FAILURE
                .with_label_values(&[error.status_code().as_ref()])
                .inc();
            return Err(error).context(AuthSnafu);
        }

        // The frontend checks DEFAULT_SCHEMA_NAME via cached schema_exists before
        // GrpcQueryInterceptor::pre_execute and SqlQueryInterceptor::pre_parsing.
        query_ctx.set_allow_default_schema_fallback(true);
        Ok(())
    }

    pub(crate) fn handle_request_with_query_ctx(
        &self,
        query: QueryRequest,
        query_ctx: QueryContextRef,
    ) -> impl Future<Output = Result<Output>> + Send + 'static {
        self.execute_request(query, query_ctx, None)
    }

    fn execute_request(
        &self,
        query: QueryRequest,
        query_ctx: QueryContextRef,
        charge: Option<RequestCharge>,
    ) -> impl Future<Output = Result<Output>> + Send + 'static {
        let handler = self.handler.clone();
        let runtime = self.runtime.clone();
        // SQL can contain writes or DDL; only explicit read-query variants are cancellable.
        let policy = match &query {
            QueryRequest::Query(ApiQueryRequest {
                query: Some(Query::LogicalPlan(_) | Query::PromRangeQuery(_)),
            }) => TaskDropPolicy::Abort,
            _ => TaskDropPolicy::Detach,
        };
        let request_type = request_type(&query).to_string();
        let timer = RequestTimer::new(query_ctx.clone(), request_type);
        let tracing_context = TracingContext::from_current_span();

        async move {
            let result_future = async move {
                // The write can outlive a cancelled RPC. Its quota follows the task.
                let _charge = charge;
                handler
                .do_query(query, query_ctx)
                .trace(tracing_context.attach(tracing::info_span!(
                    "GreptimeRequestHandler::handle_request_runtime"
                )))
                .await
                .map_err(|e| {
                    if e.status_code().should_log_error() {
                        let root_error = e.root_cause().unwrap_or(&e);
                        error!(e; "Failed to handle request, error: {}", root_error.to_string());
                    } else {
                        // Currently, we still print a debug log.
                        debug!("Failed to handle request, err: {:?}", e);
                    }
                    e
                })
            };

            let result = match runtime {
                Some(runtime) => await_request_task(runtime.spawn(result_future), policy).await,
                None => match AssertUnwindSafe(result_future).catch_unwind().await {
                    Ok(result) => result,
                    Err(payload) => {
                        timer.record(StatusCode::Unexpected);
                        resume_unwind(payload);
                    }
                },
            };

            let status_code = match &result {
                Ok(_) => StatusCode::Success,
                Err(e) => e.status_code(),
            };
            timer.record(status_code);
            result
        }
    }

    /// Returns an initial ack followed by one response per handled batch.
    pub(crate) fn put_record_batches(
        &self,
        stream: PutRecordBatchRequestStream,
        query_ctx: QueryContextRef,
    ) -> impl Stream<Item = TonicResult<DoPutResponse>> + Send + 'static {
        let (result_sender, result_receiver) = mpsc::channel(MAX_PENDING_PUT_RESPONSES);
        let (exhausted_sender, exhausted_receiver) = oneshot::channel();
        // Ack immediately when the stream is created successfully (in Init state).
        let _ = result_sender.try_send(Ok(DoPutResponse::new(0, 0, 0.0)));

        let handler = self.handler.clone();
        let runtime = self
            .runtime
            .clone()
            .unwrap_or_else(common_runtime::global_runtime);
        runtime.spawn(async move {
            let mut result_stream = handler.handle_put_record_batch_stream(stream, query_ctx);

            while let Some(result) = result_stream.next().await {
                match &result {
                    Ok(response) => {
                        // Record the elapsed time metric from the response
                        metrics::GRPC_BULK_INSERT_ELAPSED.observe(response.elapsed_secs());
                    }
                    Err(e) => {
                        error!(e; "Failed to handle flight record batches");
                    }
                }

                match result_sender.try_send(result.map_err(Status::from)) {
                    Ok(()) => {}
                    Err(TrySendError::Full(_)) => {
                        warn!(r#""DoPut" client stopped reading responses, abort handling its message"#);
                        let _ = exhausted_sender.send(Status::from(
                            UnreadPutResponsesSnafu {
                                pending: MAX_PENDING_PUT_RESPONSES,
                            }
                            .build(),
                        ));
                        break;
                    }
                    Err(TrySendError::Closed(_)) => {
                        warn!(r#""DoPut" client maybe unreachable, abort handling its message"#);
                        break;
                    }
                }
            }
        });

        // The queue ends when the task above drops its sender, so the terminal error, if
        // any, always comes after every queued response.
        ReceiverStream::new(result_receiver).chain(
            stream::once(exhausted_receiver)
                .filter_map(|status| future::ready(status.ok().map(Err))),
        )
    }
}

pub fn get_request_type(request: &GreptimeRequest) -> &'static str {
    request
        .request
        .as_ref()
        .map(request_type)
        .unwrap_or_default()
}

/// Creates a new `QueryContext` from the provided request header and extensions.
/// Strongly recommend setting an appropriate channel, as this is very helpful for statistics.
pub fn create_query_context(
    channel: Channel,
    header: Option<&RequestHeader>,
    extensions: Vec<(String, String)>,
    snapshot_seqs: HashMap<u64, u64>,
) -> Result<QueryContextRef> {
    let (catalog, schema) = match header {
        Some(header) => {
            // We provide dbname field in newer versions of protos/sdks
            // parse dbname from header in priority
            if let Some(scope) = context_auth::parse_grpc_db_string(&header.dbname)? {
                scope
            } else {
                (
                    if !header.catalog.is_empty() {
                        header.catalog.to_lowercase()
                    } else {
                        DEFAULT_CATALOG_NAME.to_string()
                    },
                    if !header.schema.is_empty() {
                        header.schema.to_lowercase()
                    } else {
                        String::new()
                    },
                )
            }
        }
        None => (DEFAULT_CATALOG_NAME.to_string(), String::new()),
    };
    let timezone = match header.map(|h| h.timezone.as_str()) {
        None | Some("") => parse_timezone(None),
        Some(timezone) => Timezone::from_tz_string(timezone).map_err(|e| {
            InvalidParameterSnafu {
                reason: format!("invalid timezone in request header: {}", e.output_msg()),
            }
            .build()
        })?,
    };
    let mut ctx_builder = QueryContextBuilder::default()
        .current_catalog(catalog)
        .current_schema(schema)
        .timezone(timezone)
        .channel(channel)
        .snapshot_seqs(Arc::new(RwLock::new(snapshot_seqs)));

    for (key, value) in extensions {
        match key.as_str() {
            READ_PREFERENCE_HINT => {
                let Ok(read_preference) = ReadPreference::from_str(&value) else {
                    return UnknownHintSnafu {
                        hint: format!("{key}={value}"),
                    }
                    .fail();
                };
                ctx_builder = ctx_builder.read_preference(read_preference);
            }
            INSERT_SKIP_WAL_HINT => {
                let skip_wal = value.parse::<bool>().map_err(|_| {
                    UnknownHintSnafu {
                        hint: format!("{key}={value}"),
                    }
                    .build()
                })?;
                ctx_builder = ctx_builder.skip_wal(skip_wal);
            }
            _ if is_reserved_extension_key(&key) => {
                debug!(
                    key = key.as_str(),
                    "Ignoring reserved external query context extension key"
                );
            }
            _ => {
                ctx_builder = ctx_builder.set_extension(key, value);
            }
        }
    }
    Ok(ctx_builder.build().into())
}

/// Histogram timer for handling gRPC request.
///
/// Records the elapsed time with the status passed to [`RequestTimer::record`],
/// or [`StatusCode::Cancelled`] when dropped before completion.
pub(crate) struct RequestTimer {
    start: Instant,
    query_ctx: QueryContextRef,
    request_type: String,
    status_code: StatusCode,
}

impl RequestTimer {
    /// Returns a new timer.
    pub fn new(query_ctx: QueryContextRef, request_type: String) -> RequestTimer {
        RequestTimer {
            start: Instant::now(),
            query_ctx,
            request_type,
            status_code: StatusCode::Cancelled,
        }
    }

    /// Consumes the timer and records the elapsed time with specific `status_code`.
    pub fn record(mut self, status_code: StatusCode) {
        self.status_code = status_code;
    }
}

impl Drop for RequestTimer {
    fn drop(&mut self) {
        let db = self.query_ctx.get_db_string();
        METRIC_SERVER_GRPC_DB_REQUEST_TIMER
            .with_label_values(&[
                db.as_str(),
                self.request_type.as_str(),
                self.status_code.as_ref(),
            ])
            .observe(self.start.elapsed().as_secs_f64());
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::error::Error as StdError;
    use std::result::Result as StdResult;
    use std::time::Duration;

    use async_trait::async_trait;
    use chrono::FixedOffset;
    use common_error::ext::BoxedError;
    use common_error::{GREPTIME_DB_HEADER_ERROR_CODE, GREPTIME_DB_HEADER_ERROR_RETRY_HINT};
    use futures::future::BoxFuture;
    use futures::stream::{self, BoxStream};
    use query::options::FLOW_SCHEDULED_TIME_MILLIS;
    use session::context::QueryContext;
    use session::hints::{
        INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY, READ_PREFERENCE_EXTENSION_KEY,
        REMOTE_QUERY_ID_EXTENSION_KEY,
    };
    use snafu::ResultExt;
    use tokio::sync::Notify;
    use tokio::time::timeout;
    use tokio_util::task::AbortOnDropHandle;
    use tonic::Code;

    use super::*;
    use crate::error::{ExecuteGrpcRequestSnafu, InvalidParameterSnafu};
    use crate::query_handler::grpc::GrpcQueryHandler;
    use crate::request_memory_limiter::ServerMemoryLimiter;

    struct BlockingQueryHandler {
        started: Arc<Notify>,
        finished: Arc<Notify>,
        resume: Arc<Notify>,
        completed: Arc<Notify>,
    }

    struct QueryFinished(Arc<Notify>);

    impl Drop for QueryFinished {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }

    #[async_trait]
    impl GrpcQueryHandler for BlockingQueryHandler {
        async fn do_query(&self, _: QueryRequest, _: QueryContextRef) -> Result<Output> {
            let _finished = QueryFinished(self.finished.clone());
            self.started.notify_one();
            self.resume.notified().await;
            self.completed.notify_one();
            Ok(Output::new_with_affected_rows(1))
        }

        fn handle_put_record_batch_stream(
            &self,
            _: PutRecordBatchRequestStream,
            _: QueryContextRef,
        ) -> BoxStream<'static, Result<DoPutResponse>> {
            Box::pin(stream::empty())
        }
    }

    async fn check_request_cancellation(
        request: QueryRequest,
        query_ctx: QueryContextRef,
        runtime: Option<Runtime>,
        cancels: bool,
    ) -> StdResult<(), Box<dyn StdError + Send + Sync>> {
        let req_type = request_type(&request);
        let db = query_ctx.get_db_string();
        let before_success = timer_sample_count(&db, req_type, StatusCode::Success);
        let before_cancelled = timer_sample_count(&db, req_type, StatusCode::Cancelled);

        let started = Arc::new(Notify::new());
        let finished = Arc::new(Notify::new());
        let resume = Arc::new(Notify::new());
        let completed = Arc::new(Notify::new());
        let handler = GreptimeRequestHandler::new(
            Arc::new(BlockingQueryHandler {
                started: started.clone(),
                finished: finished.clone(),
                resume: resume.clone(),
                completed: completed.clone(),
            }),
            None,
            runtime,
            FlightCompression::default(),
        );
        let task = AbortOnDropHandle::new(tokio::spawn(
            handler.handle_request_with_query_ctx(request, query_ctx),
        ));
        timeout(Duration::from_secs(5), started.notified()).await?;
        task.abort();
        assert!(task.await.is_err_and(|error| error.is_cancelled()));
        if !cancels {
            // Resuming after the caller is gone proves execution can still finish normally.
            resume.notify_one();
            timeout(Duration::from_secs(5), completed.notified()).await?;
        }
        timeout(Duration::from_secs(5), finished.notified()).await?;

        assert_eq!(
            timer_sample_count(&db, req_type, StatusCode::Cancelled),
            before_cancelled + 1
        );
        assert_eq!(
            timer_sample_count(&db, req_type, StatusCode::Success),
            before_success
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_drop_read_request_cancels_execution()
    -> StdResult<(), Box<dyn StdError + Send + Sync>> {
        let query_ctx: QueryContextRef =
            QueryContext::with(DEFAULT_CATALOG_NAME, "cancel_read").into();
        // Payloads are opaque here; cancellation is tested before do_query returns Output.
        for query in [
            Query::LogicalPlan(Vec::new()),
            Query::PromRangeQuery(Default::default()),
        ] {
            let request = QueryRequest::Query(ApiQueryRequest { query: Some(query) });
            for runtime in [None, Some(common_runtime::query_runtime())] {
                check_request_cancellation(request.clone(), query_ctx.clone(), runtime, true)
                    .await?;
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_drop_other_request_preserves_spawned_execution()
    -> StdResult<(), Box<dyn StdError + Send + Sync>> {
        let query_ctx: QueryContextRef =
            QueryContext::with(DEFAULT_CATALOG_NAME, "cancel_other").into();
        let requests = [
            QueryRequest::Inserts(Default::default()),
            QueryRequest::RowInserts(Default::default()),
            QueryRequest::Deletes(Default::default()),
            QueryRequest::RowDeletes(Default::default()),
            QueryRequest::Ddl(Default::default()),
            QueryRequest::Query(ApiQueryRequest {
                query: Some(Query::InsertIntoPlan(Default::default())),
            }),
            QueryRequest::Query(ApiQueryRequest { query: None }),
            QueryRequest::Query(ApiQueryRequest {
                query: Some(Query::Sql("SELECT * FROM numbers".into())),
            }),
            QueryRequest::Query(ApiQueryRequest {
                query: Some(Query::Sql("INSERT INTO t VALUES (1)".into())),
            }),
            QueryRequest::Query(ApiQueryRequest {
                query: Some(Query::Sql(
                    "CREATE TABLE t (ts TIMESTAMP TIME INDEX)".into(),
                )),
            }),
        ];
        for request in requests {
            for runtime in [None, Some(common_runtime::query_runtime())] {
                // Without a separate runtime, preserve the existing inline cancellation behavior.
                let cancels = runtime.is_none();
                check_request_cancellation(request.clone(), query_ctx.clone(), runtime, cancels)
                    .await?;
            }
        }
        Ok(())
    }

    type TestResult<T> = StdResult<T, Box<dyn StdError + Send + Sync>>;
    type WriteRpc = BoxFuture<'static, StdResult<axum::response::Response, Infallible>>;

    /// Returns a write RPC whose query blocks, with the limiter that charges it.
    fn blocking_write_rpc(
        method: &str,
        compressed: bool,
        schema: &str,
        runtime: Option<Runtime>,
    ) -> TestResult<(ServerMemoryLimiter, Arc<BlockingQueryHandler>, WriteRpc)> {
        use api::v1::greptime_database_server::GreptimeDatabaseServer;
        use axum::body::Body;
        use common_memory_manager::OnExhaustedPolicy;
        use prost::Message;
        use tonic::codec::CompressionEncoding;
        use tower::{Layer, ServiceExt};

        use crate::grpc::database::DatabaseService;
        use crate::grpc::memory_limit::MemoryLimiterExtensionLayer;

        let limiter = ServerMemoryLimiter::new(2048, OnExhaustedPolicy::Fail);
        let work = Arc::new(BlockingQueryHandler {
            started: Arc::new(Notify::new()),
            finished: Arc::new(Notify::new()),
            resume: Arc::new(Notify::new()),
            completed: Arc::new(Notify::new()),
        });
        let handler =
            GreptimeRequestHandler::new(work.clone(), None, runtime, FlightCompression::default());
        let service = GreptimeDatabaseServer::new(DatabaseService::new(handler))
            .accept_compressed(CompressionEncoding::Zstd);
        let service = MemoryLimiterExtensionLayer::new(limiter.clone(), 2048).layer(service);
        let mut payload = GreptimeRequest {
            header: Some(RequestHeader {
                schema: schema.to_string(),
                ..Default::default()
            }),
            request: Some(QueryRequest::RowInserts(Default::default())),
        }
        .encode_to_vec();
        let mut request = http::Request::post(format!("/greptime.v1.GreptimeDatabase/{method}"))
            .header("content-type", "application/grpc");
        if compressed {
            request = request.header("grpc-encoding", "zstd");
            payload = zstd::encode_all(payload.as_slice(), 1)?;
        }
        let mut frame = vec![u8::from(compressed)];
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend(payload);
        let rpc = Box::pin(service.oneshot(request.body(Body::from(frame))?));
        Ok((limiter, work, rpc))
    }

    async fn check_detached_charge(method: &str, compressed: bool, schema: &str) -> TestResult<()> {
        let db = QueryContext::with(DEFAULT_CATALOG_NAME, schema).get_db_string();
        let req_type = request_type(&QueryRequest::RowInserts(Default::default()));
        let cancelled = || timer_sample_count(&db, req_type, StatusCode::Cancelled);
        let (limiter, work, rpc) = blocking_write_rpc(
            method,
            compressed,
            schema,
            Some(common_runtime::query_runtime()),
        )?;
        let task = AbortOnDropHandle::new(tokio::spawn(rpc));
        let wait = Duration::from_secs(5);
        timeout(wait, work.started.notified()).await?;
        // The limiter rounds a small plain message to 1 KiB. A compressed
        // request uses its 2 KiB decode reservation exactly once.
        let charged = if compressed { 2048 } else { 1024 };
        assert_eq!(limiter.used_bytes(), charged);
        task.abort();
        assert!(task.await.is_err_and(|e| e.is_cancelled()));
        // `with_cancellation_handler` drops the request on another task, which
        // records the cancelled sample. The detached task keeps the quota until
        // it finishes.
        timeout(wait, async {
            while cancelled() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let while_detached = limiter.used_bytes();
        work.resume.notify_one();
        timeout(wait, work.completed.notified()).await?;
        timeout(wait, async {
            while limiter.used_bytes() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        assert_eq!(while_detached, charged);
        Ok(())
    }

    #[tokio::test]
    async fn test_cancel_unary_keeps_write_charge() -> TestResult<()> {
        check_detached_charge("Handle", false, "cancel_unary").await
    }

    #[tokio::test]
    async fn test_cancel_stream_keeps_write_charge() -> TestResult<()> {
        check_detached_charge("HandleRequests", false, "cancel_stream").await
    }

    #[tokio::test]
    async fn test_cancel_zstd_unary_keeps_write_charge() -> TestResult<()> {
        check_detached_charge("Handle", true, "cancel_zstd_unary").await
    }

    #[tokio::test]
    async fn test_cancel_zstd_stream_keeps_write_charge() -> TestResult<()> {
        check_detached_charge("HandleRequests", true, "cancel_zstd_stream").await
    }

    #[tokio::test]
    async fn test_drop_inline_unary_releases_charge() -> TestResult<()> {
        for (compressed, charged) in [(false, 1024), (true, 2048)] {
            let (limiter, work, mut rpc) =
                blocking_write_rpc("Handle", compressed, "drop_inline_unary", None)?;
            tokio::select! {
                _ = &mut rpc => return Err("the write must block".into()),
                started = timeout(Duration::from_secs(5), work.started.notified()) => started?,
            }
            assert_eq!(limiter.used_bytes(), charged);
            drop(rpc);
            // No await in between: the quota returns with the RPC, before the
            // task that runs the request is polled again.
            assert_eq!(limiter.used_bytes(), 0);
        }
        Ok(())
    }

    enum MockQueryHandler {
        Ok,
        InvalidParam,
        Panic,
    }

    #[async_trait]
    impl GrpcQueryHandler for MockQueryHandler {
        async fn do_query(&self, _: QueryRequest, _: QueryContextRef) -> Result<Output> {
            match self {
                Self::Ok => Ok(Output::new_with_affected_rows(1)),
                Self::InvalidParam => InvalidParameterSnafu {
                    reason: "invalid request param",
                }
                .fail(),
                Self::Panic => panic!("mock do_query panic"),
            }
        }

        fn handle_put_record_batch_stream(
            &self,
            _: PutRecordBatchRequestStream,
            _: QueryContextRef,
        ) -> BoxStream<'static, Result<DoPutResponse>> {
            Box::pin(stream::empty())
        }
    }

    fn timer_sample_count(db: &str, request_type: &str, status_code: StatusCode) -> u64 {
        METRIC_SERVER_GRPC_DB_REQUEST_TIMER
            .with_label_values(&[db, request_type, status_code.as_ref()])
            .get_sample_count()
    }

    #[tokio::test]
    async fn test_request_timer_records_ok_and_error_status_code() {
        let request = QueryRequest::Inserts(Default::default());
        let req_type = request_type(&request);
        let query_ctx: QueryContextRef =
            QueryContext::with(DEFAULT_CATALOG_NAME, "timer_ok_and_err").into();
        let db = query_ctx.get_db_string();

        for (label, runtime) in [
            ("inline", None),
            ("spawned", Some(common_runtime::query_runtime())),
        ] {
            for (outcome, expected_status) in [
                (MockQueryHandler::Ok, StatusCode::Success),
                (MockQueryHandler::InvalidParam, StatusCode::InvalidArguments),
            ] {
                let before_expected = timer_sample_count(&db, req_type, expected_status);
                let before_success = timer_sample_count(&db, req_type, StatusCode::Success);
                let handler = GreptimeRequestHandler::new(
                    Arc::new(outcome),
                    None,
                    runtime.clone(),
                    FlightCompression::default(),
                );
                let result = handler
                    .handle_request_with_query_ctx(request.clone(), query_ctx.clone())
                    .await;
                if expected_status == StatusCode::Success {
                    result.unwrap();
                } else {
                    assert_eq!(result.unwrap_err().status_code(), expected_status);
                    assert_eq!(
                        timer_sample_count(&db, req_type, StatusCode::Success),
                        before_success,
                        "did not expect Success timer sample on error for {label} path"
                    );
                }
                assert_eq!(
                    timer_sample_count(&db, req_type, expected_status),
                    before_expected + 1,
                    "expected {expected_status:?} timer sample for {label} path"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_request_timer_records_panic_status_code() {
        let request = QueryRequest::Inserts(Default::default());
        let req_type = request_type(&request);

        let spawned_ctx: QueryContextRef =
            QueryContext::with(DEFAULT_CATALOG_NAME, "timer_panic_spawned").into();
        let spawned_db = spawned_ctx.get_db_string();
        let before_success = timer_sample_count(&spawned_db, req_type, StatusCode::Success);
        let before_unexpected = timer_sample_count(&spawned_db, req_type, StatusCode::Unexpected);
        let handler = GreptimeRequestHandler::new(
            Arc::new(MockQueryHandler::Panic),
            None,
            Some(common_runtime::query_runtime()),
            FlightCompression::default(),
        );
        let err = handler
            .handle_request_with_query_ctx(request.clone(), spawned_ctx)
            .await
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::Unexpected);
        assert_eq!(
            timer_sample_count(&spawned_db, req_type, StatusCode::Unexpected),
            before_unexpected + 1
        );
        assert_eq!(
            timer_sample_count(&spawned_db, req_type, StatusCode::Success),
            before_success
        );

        let inline_ctx: QueryContextRef =
            QueryContext::with(DEFAULT_CATALOG_NAME, "timer_panic_inline").into();
        let inline_db = inline_ctx.get_db_string();
        let before_inline_success = timer_sample_count(&inline_db, req_type, StatusCode::Success);
        let before_inline_unexpected =
            timer_sample_count(&inline_db, req_type, StatusCode::Unexpected);
        let inline_handler = GreptimeRequestHandler::new(
            Arc::new(MockQueryHandler::Panic),
            None,
            None,
            FlightCompression::default(),
        );
        let join_err =
            tokio::spawn(inline_handler.handle_request_with_query_ctx(request, inline_ctx))
                .await
                .unwrap_err();
        assert_eq!(
            join_err.into_panic().downcast_ref::<&str>(),
            Some(&"mock do_query panic")
        );
        assert_eq!(
            timer_sample_count(&inline_db, req_type, StatusCode::Unexpected),
            before_inline_unexpected + 1
        );
        assert_eq!(
            timer_sample_count(&inline_db, req_type, StatusCode::Success),
            before_inline_success
        );
    }

    #[test]
    fn test_request_timer_records_cancelled_when_dropped_before_poll() {
        let request = QueryRequest::Query(ApiQueryRequest {
            query: Some(Query::LogicalPlan(Vec::new())),
        });
        let req_type = request_type(&request);
        let query_ctx: QueryContextRef =
            QueryContext::with(DEFAULT_CATALOG_NAME, "timer_drop_before_poll").into();
        let db = query_ctx.get_db_string();
        let handler = GreptimeRequestHandler::new(
            Arc::new(MockQueryHandler::Ok),
            None,
            None,
            FlightCompression::default(),
        );

        let before_cancelled = timer_sample_count(&db, req_type, StatusCode::Cancelled);
        let before_success = timer_sample_count(&db, req_type, StatusCode::Success);
        drop(handler.handle_request_with_query_ctx(request.clone(), query_ctx.clone()));
        assert_eq!(
            timer_sample_count(&db, req_type, StatusCode::Cancelled),
            before_cancelled + 1
        );
        assert_eq!(
            timer_sample_count(&db, req_type, StatusCode::Success),
            before_success
        );

        let before_cancelled = timer_sample_count(&db, req_type, StatusCode::Cancelled);
        let before_unexpected = timer_sample_count(&db, req_type, StatusCode::Unexpected);
        let unwind_result = std::panic::catch_unwind(AssertUnwindSafe(|| {
            let _future = handler.handle_request_with_query_ctx(request, query_ctx);
            panic!("unrelated caller panic");
        }));
        assert!(unwind_result.is_err());
        assert_eq!(
            timer_sample_count(&db, req_type, StatusCode::Cancelled),
            before_cancelled + 1
        );
        assert_eq!(
            timer_sample_count(&db, req_type, StatusCode::Unexpected),
            before_unexpected
        );
    }

    struct PutResponsesHandler {
        ok_responses: i64,
        fail_last: bool,
        stream_dropped: Arc<Notify>,
    }

    struct NotifyOnDrop(Arc<Notify>);

    impl Drop for NotifyOnDrop {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }

    #[async_trait]
    impl GrpcQueryHandler for PutResponsesHandler {
        async fn do_query(&self, _: QueryRequest, _: QueryContextRef) -> Result<Output> {
            unreachable!()
        }

        fn handle_put_record_batch_stream(
            &self,
            _: PutRecordBatchRequestStream,
            _: QueryContextRef,
        ) -> BoxStream<'static, Result<DoPutResponse>> {
            let guard = NotifyOnDrop(self.stream_dropped.clone());
            let responses = (1..=self.ok_responses).map(|id| Ok(DoPutResponse::new(id, 1, 0.0)));
            let error = self.fail_last.then(|| {
                InvalidParameterSnafu {
                    reason: "bad batch",
                }
                .fail()
            });
            Box::pin(
                stream::iter(responses)
                    .chain(stream::iter(error))
                    .map(move |response| {
                        let _ = &guard;
                        response
                    }),
            )
        }
    }

    /// Runs `put_record_batches` with no reader until the handler drops its stream, then
    /// returns the request id of each OK response and each error.
    async fn put_responses_read_late(
        ok_responses: i64,
        fail_last: bool,
    ) -> (Vec<i64>, Vec<Status>) {
        let stream_dropped = Arc::new(Notify::new());
        let handler = GreptimeRequestHandler::new(
            Arc::new(PutResponsesHandler {
                ok_responses,
                fail_last,
                stream_dropped: stream_dropped.clone(),
            }),
            None,
            None,
            FlightCompression::default(),
        );
        let requests = PutRecordBatchRequestStream::new(
            stream::empty::<TonicResult<arrow_flight::FlightData>>(),
            DEFAULT_CATALOG_NAME.to_string(),
            DEFAULT_SCHEMA_NAME.to_string(),
            None,
        )
        .await
        .unwrap();
        let responses = handler.put_record_batches(requests, QueryContext::arc());

        timeout(Duration::from_secs(5), stream_dropped.notified())
            .await
            .expect("the handler waited for the client to read responses");

        let mut ok_ids = Vec::new();
        let mut errors = Vec::new();
        let responses = timeout(Duration::from_secs(5), responses.collect::<Vec<_>>())
            .await
            .unwrap();
        for response in responses {
            match response {
                Ok(response) => ok_ids.push(response.request_id()),
                Err(status) => errors.push(status),
            }
        }
        (ok_ids, errors)
    }

    #[tokio::test]
    async fn test_put_record_batches_does_not_wait_for_a_late_reader() {
        let (ok_ids, errors) = put_responses_read_late(40, true).await;
        assert_eq!(ok_ids, (0..=40).collect::<Vec<_>>());
        assert_eq!(
            errors.iter().map(Status::code).collect::<Vec<_>>(),
            vec![Code::InvalidArgument]
        );
    }

    #[tokio::test]
    async fn test_put_record_batches_ends_with_resource_exhausted_over_budget() {
        let (ok_ids, errors) =
            put_responses_read_late(MAX_PENDING_PUT_RESPONSES as i64 + 100, false).await;
        assert_eq!(
            ok_ids,
            (0..MAX_PENDING_PUT_RESPONSES as i64).collect::<Vec<_>>()
        );
        let [status] = errors.as_slice() else {
            panic!("expected one terminal error, got {errors:?}");
        };
        assert_eq!(status.code(), Code::ResourceExhausted);
        // Clients read the status code from metadata and mask the message of anything
        // without one as an internal error.
        assert_eq!(
            status
                .metadata()
                .get(GREPTIME_DB_HEADER_ERROR_CODE)
                .unwrap(),
            &(StatusCode::RateLimited as u32).to_string()
        );
        assert_eq!(
            status
                .metadata()
                .get(GREPTIME_DB_HEADER_ERROR_RETRY_HINT)
                .unwrap(),
            "non_retryable"
        );
        assert_eq!(
            status.message(),
            format!("DoPut client has {MAX_PENDING_PUT_RESPONSES} unread responses")
        );
    }

    #[test]
    fn test_create_query_context_typed_skip_wal() {
        let ctx = create_query_context(Channel::Grpc, None, vec![], HashMap::new()).unwrap();
        assert!(!ctx.skip_wal());
        let legacy = create_query_context(
            Channel::Grpc,
            None,
            vec![("skip_wal".to_string(), "true".to_string())],
            HashMap::new(),
        )
        .unwrap();
        assert!(!legacy.skip_wal());
        assert_eq!(legacy.extension("skip_wal"), Some("true"));
        for (value, expected) in [("true", true), ("false", false)] {
            let ctx = create_query_context(
                Channel::Grpc,
                None,
                vec![(INSERT_SKIP_WAL_HINT.to_string(), value.to_string())],
                HashMap::new(),
            )
            .unwrap();
            assert_eq!(ctx.skip_wal(), expected);
            assert_eq!(ctx.extension(INSERT_SKIP_WAL_HINT), None);
        }
        for value in ["", "TRUE", "1", "invalid"] {
            assert!(
                create_query_context(
                    Channel::Grpc,
                    None,
                    vec![(INSERT_SKIP_WAL_HINT.to_string(), value.to_string())],
                    HashMap::new()
                )
                .is_err()
            );
        }
        let ctx = create_query_context(
            Channel::Grpc,
            None,
            vec![
                (INSERT_SKIP_WAL_HINT.to_string(), "true".to_string()),
                (INSERT_SKIP_WAL_HINT.to_string(), "false".to_string()),
            ],
            HashMap::new(),
        )
        .unwrap();
        assert!(!ctx.skip_wal());
        assert_eq!(ctx.extension(INSERT_SKIP_WAL_HINT), None);
    }

    #[test]
    fn test_create_query_context_read_preference_duplicates() {
        for (values, valid) in [
            (["leader", "LEADER"], true),
            (["invalid", "leader"], false),
            (["leader", "invalid"], false),
        ] {
            let result = create_query_context(
                Channel::Grpc,
                None,
                values
                    .into_iter()
                    .map(|value| (READ_PREFERENCE_HINT.to_string(), value.to_string()))
                    .collect(),
                HashMap::new(),
            );
            if valid {
                let ctx = result.unwrap();
                assert!(matches!(ctx.read_preference(), ReadPreference::Leader));
                assert_eq!(ctx.extension(READ_PREFERENCE_HINT), None);
            } else {
                assert!(result.is_err());
            }
        }
    }

    #[test]
    fn test_create_query_context() {
        let header = RequestHeader {
            catalog: "cat-a-log".to_string(),
            timezone: "+01:00".to_string(),
            ..Default::default()
        };
        let query_context = create_query_context(
            Channel::Unknown,
            Some(&header),
            vec![
                ("auto_create_table".to_string(), "true".to_string()),
                ("read_preference".to_string(), "leader".to_string()),
                (
                    READ_PREFERENCE_EXTENSION_KEY.to_string(),
                    "follower".to_string(),
                ),
                (
                    REMOTE_QUERY_ID_EXTENSION_KEY.to_string(),
                    "spoofed".to_string(),
                ),
                (
                    INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY.to_string(),
                    "spoofed-regs".to_string(),
                ),
                (
                    FLOW_SCHEDULED_TIME_MILLIS.to_string(),
                    "1700000000000".to_string(),
                ),
            ],
            HashMap::from([(7, 88)]),
        )
        .unwrap();
        assert_eq!(query_context.get_snapshot(7), Some(88));
        assert_eq!(query_context.current_catalog(), "cat-a-log");
        assert_eq!(query_context.current_schema(), "");
        assert_eq!(
            query_context.timezone(),
            Timezone::Offset(FixedOffset::east_opt(3600).unwrap())
        );
        assert!(matches!(
            query_context.read_preference(),
            ReadPreference::Leader
        ));
        assert_eq!(query_context.extension("auto_create_table"), Some("true"));
        assert_eq!(query_context.extension(READ_PREFERENCE_HINT), None);
        assert_eq!(query_context.extension(READ_PREFERENCE_EXTENSION_KEY), None);
        assert_ne!(query_context.remote_query_id(), Some("spoofed"));
        assert!(
            query_context
                .extension(INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY)
                .is_none()
        );
        assert_eq!(
            query_context.extension(FLOW_SCHEDULED_TIME_MILLIS),
            Some("1700000000000")
        );
    }

    #[test]
    fn test_create_query_context_rejects_invalid_timezone() {
        let header = |timezone: &str| RequestHeader {
            timezone: timezone.to_string(),
            ..Default::default()
        };
        let ctx =
            create_query_context(Channel::Grpc, Some(&header("")), vec![], HashMap::new()).unwrap();
        assert_eq!(ctx.timezone(), parse_timezone(None));

        let err = create_query_context(
            Channel::Grpc,
            Some(&header("Mars/Olympus")),
            vec![],
            HashMap::new(),
        )
        .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::InvalidArguments);
        assert!(err.output_msg().contains("Mars/Olympus"), "{err}");
    }

    #[test]
    fn test_create_query_context_ignores_remote_query_id_extension() {
        let query_context = create_query_context(
            Channel::Grpc,
            None,
            vec![(
                REMOTE_QUERY_ID_EXTENSION_KEY.to_string(),
                "spoofed-query-id".to_string(),
            )],
            HashMap::new(),
        )
        .unwrap();

        assert_ne!(query_context.remote_query_id(), Some("spoofed-query-id"));
        assert_eq!(
            query_context.extension(REMOTE_QUERY_ID_EXTENSION_KEY),
            query_context.remote_query_id()
        );
    }

    #[test]
    fn test_record_batch_error_to_status_preserves_error_details() {
        let inner = InvalidParameterSnafu {
            reason: "Column not found, column: new_col",
        }
        .build();
        let err = Err::<(), _>(BoxedError::new(inner))
            .context(ExecuteGrpcRequestSnafu)
            .unwrap_err();

        let status = Status::from(err);

        assert_eq!(status.code(), Code::InvalidArgument);
        assert!(
            status
                .message()
                .contains("Column not found, column: new_col")
        );
        assert!(
            status
                .message()
                .contains("Invalid request parameter: Column not found")
        );
        assert!(
            status
                .metadata()
                .contains_key(GREPTIME_DB_HEADER_ERROR_CODE)
        );
        assert!(
            status
                .metadata()
                .contains_key(GREPTIME_DB_HEADER_ERROR_RETRY_HINT)
        );
    }

    #[tokio::test]
    async fn test_grpc_sql_and_non_sql_decoupled_schema_admission() {
        use api::v1::auth_header::AuthScheme;
        use api::v1::{AuthHeader, Basic, DdlRequest, InsertRequests};
        use arrow_flight::Ticket;
        use prost::Message;

        use crate::grpc::flight::FlightCraft;

        struct AnalyticsOnlyProvider;

        #[async_trait]
        impl auth::UserProvider for AnalyticsOnlyProvider {
            fn name(&self) -> &str {
                "analytics-only"
            }

            async fn authenticate(
                &self,
                id: auth::Identity<'_>,
                password: auth::Password<'_>,
            ) -> auth::error::Result<auth::UserInfoRef> {
                let auth::Identity::UserId(username, _) = id;
                let auth::Password::PlainText(pwd) = password else {
                    unreachable!()
                };
                if username == "analyst"
                    && common_base::secrets::ExposeSecret::expose_secret(&pwd) == "pwd"
                {
                    Ok(auth::userinfo_by_name(Some(username.to_string())))
                } else {
                    auth::error::UserPasswordMismatchSnafu {
                        username: username.to_string(),
                    }
                    .fail()
                }
            }

            async fn authorize(
                &self,
                catalog: &str,
                schema: &str,
                user: &auth::UserInfoRef,
            ) -> auth::error::Result<()> {
                if catalog == "greptime" && schema == "analytics" {
                    Ok(())
                } else {
                    auth::error::AccessDeniedSnafu {
                        catalog: catalog.to_string(),
                        schema: schema.to_string(),
                        username: user.username().to_string(),
                    }
                    .fail()
                }
            }
        }

        struct RecordingGrpcHandler {
            seen_schemas: std::sync::Mutex<Vec<(String, bool)>>,
        }

        #[async_trait]
        impl GrpcQueryHandler for RecordingGrpcHandler {
            async fn do_query(&self, _: QueryRequest, ctx: QueryContextRef) -> Result<Output> {
                self.seen_schemas.lock().unwrap().push((
                    ctx.current_schema(),
                    ctx.take_allow_default_schema_fallback(),
                ));
                Ok(Output::new_with_affected_rows(1))
            }

            fn handle_put_record_batch_stream(
                &self,
                _: PutRecordBatchRequestStream,
                _: QueryContextRef,
            ) -> std::pin::Pin<Box<dyn futures::Stream<Item = Result<DoPutResponse>> + Send>>
            {
                Box::pin(stream::empty())
            }
        }

        let header_with = |dbname: &str, password: &str| {
            Some(RequestHeader {
                dbname: dbname.to_string(),
                authorization: Some(AuthHeader {
                    auth_scheme: Some(AuthScheme::Basic(Basic {
                        username: "analyst".to_string(),
                        password: password.to_string(),
                    })),
                }),
                ..Default::default()
            })
        };

        let inner = Arc::new(RecordingGrpcHandler {
            seen_schemas: std::sync::Mutex::new(Vec::new()),
        });
        let handler = GreptimeRequestHandler::new(
            inner.clone(),
            Some(Arc::new(AnalyticsOnlyProvider)),
            None,
            FlightCompression::default(),
        );

        // 1. Unary Handle SQL with omitted dbname succeeds with current_schema == "" and fallback disabled.
        let req = GreptimeRequest {
            header: header_with("", "pwd"),
            request: Some(QueryRequest::Query(ApiQueryRequest {
                query: Some(Query::Sql(
                    "INSERT INTO analytics.t VALUES (1, 2)".to_string(),
                )),
            })),
        };
        handler
            .handle_request(req, vec![], Channel::Grpc, None)
            .await
            .unwrap();
        assert_eq!(
            vec![("".to_string(), false)],
            *inner.seen_schemas.lock().unwrap()
        );

        // 2. Flight DoGet SQL with omitted dbname succeeds with current_schema == "" and fallback disabled.
        let flight_req = GreptimeRequest {
            header: header_with("", "pwd"),
            request: Some(QueryRequest::Query(ApiQueryRequest {
                query: Some(Query::Sql("SELECT * FROM analytics.t".to_string())),
            })),
        };
        let ticket = Ticket::new(flight_req.encode_to_vec());
        let resp = handler.do_get(tonic::Request::new(ticket)).await.unwrap();
        let mut stream = resp.into_inner();
        while let Some(item) = stream.next().await {
            item.unwrap();
        }
        assert_eq!(
            vec![("".to_string(), false), ("".to_string(), false)],
            *inner.seen_schemas.lock().unwrap()
        );

        // 3. Explicit dbname="public" on SQL fails with PermissionDenied.
        let explicit_public = GreptimeRequest {
            header: header_with("public", "pwd"),
            request: Some(QueryRequest::Query(ApiQueryRequest {
                query: Some(Query::Sql("SELECT 1".to_string())),
            })),
        };
        let status = Status::from(
            handler
                .handle_request(explicit_public, vec![], Channel::Grpc, None)
                .await
                .unwrap_err(),
        );
        assert_eq!(status.code(), Code::PermissionDenied);

        // 4. Malformed trailing-dash dbname="greptime-" fails with InvalidArgument.
        let malformed = GreptimeRequest {
            header: header_with("greptime-", "pwd"),
            request: Some(QueryRequest::Query(ApiQueryRequest {
                query: Some(Query::Sql("SELECT 1".to_string())),
            })),
        };
        let status = Status::from(
            handler
                .handle_request(malformed, vec![], Channel::Grpc, None)
                .await
                .unwrap_err(),
        );
        assert_eq!(status.code(), Code::InvalidArgument);

        // 5. Bad credentials fail with Unauthenticated.
        let bad_creds = GreptimeRequest {
            header: header_with("", "wrong"),
            request: Some(QueryRequest::Query(ApiQueryRequest {
                query: Some(Query::Sql("SELECT 1".to_string())),
            })),
        };
        let status = Status::from(
            handler
                .handle_request(bad_creds, vec![], Channel::Grpc, None)
                .await
                .unwrap_err(),
        );
        assert_eq!(status.code(), Code::Unauthenticated);

        // 6. Non-SQL raw Ddl / Inserts with omitted dbname default to public and fail with PermissionDenied.
        for request in [
            QueryRequest::Ddl(DdlRequest::default()),
            QueryRequest::Inserts(InsertRequests::default()),
        ] {
            let req = GreptimeRequest {
                header: header_with("", "pwd"),
                request: Some(request),
            };
            let status = Status::from(
                handler
                    .handle_request(req, vec![], Channel::Grpc, None)
                    .await
                    .unwrap_err(),
            );
            assert_eq!(status.code(), Code::PermissionDenied);
        }

        // 7. Non-SQL raw Inserts with allowed dbname="analytics" succeed.
        let allowed_inserts = GreptimeRequest {
            header: header_with("analytics", "pwd"),
            request: Some(QueryRequest::Inserts(InsertRequests::default())),
        };
        handler
            .handle_request(allowed_inserts, vec![], Channel::Grpc, None)
            .await
            .unwrap();
        assert_eq!(
            vec![
                ("".to_string(), false),
                ("".to_string(), false),
                ("analytics".to_string(), false),
            ],
            *inner.seen_schemas.lock().unwrap()
        );

        // 8. When `public` is allowed (or no user provider), omitted-db SQL leaves
        // `current_schema == ""` and authorizes the frontend to resolve the default schema.
        let open_inner = Arc::new(RecordingGrpcHandler {
            seen_schemas: std::sync::Mutex::new(Vec::new()),
        });
        let open_handler = GreptimeRequestHandler::new(
            open_inner.clone(),
            None,
            None,
            FlightCompression::default(),
        );
        let open_req = GreptimeRequest {
            header: None,
            request: Some(QueryRequest::Query(ApiQueryRequest {
                query: Some(Query::Sql("SELECT 1".to_string())),
            })),
        };
        open_handler
            .handle_request(open_req, vec![], Channel::Grpc, None)
            .await
            .unwrap();
        assert_eq!(
            vec![("".to_string(), true)],
            *open_inner.seen_schemas.lock().unwrap()
        );
    }
}
