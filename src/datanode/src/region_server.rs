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

mod catalog;
mod registrations;
mod remote_dyn_filter;
mod scan_bounds;

use std::collections::HashMap;
use std::fmt::Debug;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use api::region::{BatchRegionResponse, RegionResponse};
use api::v1::meta::TopicStat;
use api::v1::region::sync_request::ManifestInfo;
use api::v1::region::{
    ListMetadataRequest, RegionRequest as RegionRequestV1, RegionRequestFailure,
    RegionResponse as RegionResponseV1, SyncRequest, region_request,
};
use api::v1::{ResponseHeader, Status};
use arrow_flight::{FlightData, FlightDescriptor, FlightInfo, Ticket};
use async_trait::async_trait;
use bytes::Bytes;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_meta::datanode::TopicStatsReporter;
use common_meta::key::datanode_table::RegionInfo;
use common_query::OutputData;
use common_query::request::QueryRequest;
use common_recordbatch::adapter::RecordBatchMetrics;
use common_recordbatch::{OrderOption, RecordBatch, RecordBatchStream, SendableRecordBatchStream};
use common_runtime::{JoinHandle, Runtime};
use common_telemetry::tracing::{self, info_span};
use common_telemetry::tracing_context::{FutureExt, TracingContext};
use common_telemetry::{debug, error, info, warn};
use dashmap::{DashMap, DashSet};
use datafusion::datasource::TableProvider;
use datafusion_common::tree_node::TreeNode;
use datatypes::schema::SchemaRef;
use either::Either;
use futures_util::stream::FuturesUnordered;
use futures_util::{Stream, StreamExt};
use metric_engine::engine::MetricEngine;
use mito2::engine::{MITO_ENGINE_NAME, MitoEngine};
use prost::Message;
use query::QueryEngineRef;
pub use query::dummy_catalog::{
    DummyCatalogList, DummyTableProviderFactory, TableProviderFactoryRef,
};
use query::options::should_collect_region_watermark_from_extensions;
use serde_json;
use servers_api::error::{
    self as servers_error, ExecuteGrpcRequestSnafu, Result as ServerResult, SuspendedSnafu,
};
use servers_api::grpc::FlightCompression;
use servers_api::grpc::flight::{
    FlightCraft, FlightRecordBatchSource, FlightRecordBatchStream, FlightRecordBatchStreamInput,
    TonicStream,
};
use servers_api::grpc::region_server::RegionServerHandler;
use session::context::{
    FLIGHT_METRICS_HEARTBEAT_INTERVAL, QueryContext, QueryContextBuilder, QueryContextRef,
};
use snafu::{IntoError, OptionExt, ResultExt, ensure};
use store_api::logstore::EntryId;
use store_api::metric_engine_consts::{
    FILE_ENGINE_NAME, LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME, RELATIONAL_ENGINE_NAME,
    SYNC_COLUMNS_PRIMARY_KEY_EXTENSION_KEY,
};
use store_api::region_engine::{
    RegionEngineRef, RegionManifestInfo, RegionRole, RegionStatistic, RemapManifestsRequest,
    RemapManifestsResponse, SetRegionRoleStateResponse, SettableRegionRoleState,
    SyncRegionFromRequest,
};
use store_api::region_request::{
    self as store_region_request, AffectedRows, BatchRegionDdlRequest, RegionCatchupRequest,
    RegionCloseRequest, RegionOpenRequest, RegionRequest,
};
use store_api::storage::{RegionId, ReplicaRequirement};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::time::{self, timeout};
use tonic::{Request, Response, Result as TonicResult};

use crate::datanode::record_shutdown_error;
use crate::error::{
    self, BuildRegionRequestsSnafu, ConcurrentQueryLimiterClosedSnafu,
    ConcurrentQueryLimiterTimeoutSnafu, DataFusionSnafu, DecodeLogicalPlanSnafu,
    ExecuteLogicalPlanSnafu, FindLogicalRegionsSnafu, GetRegionMetadataSnafu,
    HandleBatchDdlRequestSnafu, HandleBatchOpenRequestSnafu, HandleRegionRequestSnafu,
    NewPlanDecoderSnafu, RegionEngineNotFoundSnafu, RegionNotFoundSnafu, RegionNotReadySnafu,
    Result, RuntimeJoinSnafu, SerializeJsonSnafu, StopRegionEngineSnafu, UnexpectedSnafu,
    UnsupportedOutputSnafu,
};
use crate::event_listener::RegionServerEventListenerRef;
use crate::query_stream::QueryRuntimeStream;
use crate::region_server::catalog::{NameAwareCatalogList, NameAwareDataSourceInjectorBuilder};
use crate::region_server::registrations::RemoteDynFilterRegistry;
use crate::region_server::remote_dyn_filter::wrap_remote_dyn_filter_guarded_stream;
use crate::utils::build_region_open_request;

const QUERY_RUNTIME_STREAM_BUFFER_SIZE: usize = 8;

#[derive(Clone)]
pub struct RegionServer {
    inner: Arc<RegionServerInner>,
    flight_compression: FlightCompression,
    suspend: Arc<AtomicBool>,
}

const _: fn(&RegionServer) = |this| {
    fn assert_send_sync<T: Send + Sync>(_: &T) {}
    let RegionServer {
        inner,
        flight_compression,
        suspend,
    } = this;
    assert_send_sync(inner);
    assert_send_sync(flight_compression);
    assert_send_sync(suspend);
};

// SAFETY: Every field of `RegionServer` is verified `Send + Sync` by the exhaustive
// destructuring above.
unsafe impl Send for RegionServer {}
unsafe impl Sync for RegionServer {}

pub struct RegionStat {
    pub region_id: RegionId,
    pub engine: String,
    pub role: RegionRole,
}

impl RegionServer {
    pub fn new(
        query_engine: QueryEngineRef,
        runtime: Runtime,
        event_listener: RegionServerEventListenerRef,
        flight_compression: FlightCompression,
    ) -> Self {
        Self::with_table_provider(
            query_engine,
            runtime,
            event_listener,
            Arc::new(DummyTableProviderFactory),
            0,
            Duration::from_millis(0),
            flight_compression,
        )
    }

    pub fn with_table_provider(
        query_engine: QueryEngineRef,
        runtime: Runtime,
        event_listener: RegionServerEventListenerRef,
        table_provider_factory: TableProviderFactoryRef,
        max_concurrent_queries: usize,
        concurrent_query_limiter_timeout: Duration,
        flight_compression: FlightCompression,
    ) -> Self {
        Self {
            inner: Arc::new(RegionServerInner::new(
                query_engine,
                runtime,
                event_listener,
                table_provider_factory,
                RegionServerParallelism::from_opts(
                    max_concurrent_queries,
                    concurrent_query_limiter_timeout,
                ),
            )),
            flight_compression,
            suspend: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Registers an engine.
    pub fn register_engine(&mut self, engine: RegionEngineRef) {
        self.inner.register_engine(engine);
    }

    /// Sets the topic stats.
    pub fn set_topic_stats_reporter(&mut self, topic_stats_reporter: Box<dyn TopicStatsReporter>) {
        self.inner.set_topic_stats_reporter(topic_stats_reporter);
    }

    /// Finds the region's engine by its id. If the region is not ready, returns `None`.
    pub fn find_engine(&self, region_id: RegionId) -> Result<Option<RegionEngineRef>> {
        match self.inner.get_engine(region_id, &RegionChange::None) {
            Ok(CurrentEngine::Engine(engine)) => Ok(Some(engine)),
            Ok(CurrentEngine::EarlyReturn(_)) => Ok(None),
            Err(error::Error::RegionNotFound { .. }) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Gets the MitoEngine if it's registered.
    pub fn mito_engine(&self) -> Option<MitoEngine> {
        if let Some(mito) = self.inner.mito_engine.read().unwrap().clone() {
            Some(mito)
        } else {
            self.inner
                .engines
                .read()
                .unwrap()
                .get(MITO_ENGINE_NAME)
                .cloned()
                .and_then(|e| {
                    let mito = e.as_any().downcast_ref::<MitoEngine>().cloned();
                    if mito.is_none() {
                        warn!("Mito engine not found in region server engines");
                    }
                    mito
                })
        }
    }

    /// Returns the WAL release bound of `region_id` from the engine registered under
    /// `region_info.engine`; see
    /// [`RegionEngine::wal_release_bound`](store_api::region_engine::RegionEngine::wal_release_bound)
    /// for what the bound keeps and the caller's conditions.
    ///
    /// `region_id` is the id the region's WAL entries carry, for example a metric metadata region
    /// in group 1. The open request is built for the region's id in group 0, which keys the table
    /// metadata, and a mito region outside group 0 is refused before dispatch, since a mito table
    /// has no region in another group. `region_info` is the [RegionInfo] of the table on any
    /// datanode and must carry the WAL options of the region. The caller takes `entry_id` before
    /// it reads the table route it uses to decide that this node no longer writes the region.
    pub async fn wal_release_bound(
        &self,
        region_id: RegionId,
        region_info: &RegionInfo,
        entry_id: EntryId,
    ) -> Result<Option<EntryId>> {
        let route_id = RegionId::new(region_id.table_id(), region_id.region_sequence());
        ensure!(
            region_info
                .region_wal_options
                .contains_key(&route_id.region_number()),
            UnexpectedSnafu {
                violated: format!("the region info has no WAL options of region {region_id}"),
            }
        );
        ensure!(
            region_info.engine != MITO_ENGINE_NAME || region_id == route_id,
            UnexpectedSnafu {
                violated: format!("mito region {region_id} is not in group 0"),
            }
        );
        let request = build_region_open_request(route_id, region_info)?;
        let engine = self
            .inner
            .engines
            .read()
            .unwrap()
            .get(&region_info.engine)
            .cloned()
            .context(RegionEngineNotFoundSnafu {
                name: &region_info.engine,
            })?;
        engine
            .wal_release_bound(region_id, request, entry_id)
            .await
            .context(HandleRegionRequestSnafu { region_id })
    }

    #[tracing::instrument(skip_all)]
    pub async fn handle_batch_open_requests(
        &self,
        parallelism: usize,
        requests: Vec<(RegionId, RegionOpenRequest)>,
        ignore_nonexistent_region: bool,
    ) -> Result<Vec<RegionId>> {
        self.inner
            .handle_batch_open_requests(parallelism, requests, ignore_nonexistent_region)
            .await
    }

    #[tracing::instrument(skip_all)]
    pub async fn handle_batch_catchup_requests(
        &self,
        parallelism: usize,
        requests: Vec<(RegionId, RegionCatchupRequest)>,
    ) -> Result<Vec<(RegionId, std::result::Result<(), BoxedError>)>> {
        self.inner
            .handle_batch_catchup_requests(parallelism, requests)
            .await
    }

    #[tracing::instrument(skip_all, fields(request_type = request.request_type()))]
    pub async fn handle_request(
        &self,
        region_id: RegionId,
        request: RegionRequest,
    ) -> Result<RegionResponse> {
        let fut: futures::future::BoxFuture<'_, Result<RegionResponse>> =
            Box::pin(self.handle_request_dispatch(region_id, request));
        fut.await
    }

    async fn handle_request_dispatch(
        &self,
        region_id: RegionId,
        request: RegionRequest,
    ) -> Result<RegionResponse> {
        if RegionServerInner::is_ingest_request(&request) {
            let inner = self.inner.clone();
            let request_type = request.request_type();
            let task = common_runtime::spawn_ingest(async move {
                inner.handle_request(region_id, request).await
            });
            return join_ingest_task(task, request_type).await?;
        }

        self.inner.handle_request(region_id, request).await
    }

    /// Returns a table provider for the region. Will set snapshot sequence if available in the context.
    async fn table_provider(
        &self,
        region_id: RegionId,
        ctx: Option<QueryContextRef>,
        replica_requirement: ReplicaRequirement,
    ) -> Result<Arc<dyn TableProvider>> {
        let status = self
            .inner
            .region_map
            .get(&region_id)
            .context(RegionNotFoundSnafu { region_id })?
            .clone();
        ensure!(
            matches!(status, RegionEngineWithStatus::Ready(_)),
            RegionNotReadySnafu { region_id }
        );

        let provider = self
            .inner
            .table_provider_factory
            .create(region_id, status.into_engine(), ctx, replica_requirement)
            .await
            .context(ExecuteLogicalPlanSnafu)?;

        Ok(provider)
    }

    /// Handle reads from remote. They're often query requests received by our Arrow Flight service.
    pub async fn handle_remote_read(
        &self,
        request: api::v1::region::QueryRequest,
        query_ctx: QueryContextRef,
    ) -> Result<SendableRecordBatchStream> {
        self.handle_remote_read_inner(request, query_ctx).await
    }

    async fn handle_remote_read_inner(
        &self,
        request: api::v1::region::QueryRequest,
        query_ctx: QueryContextRef,
    ) -> Result<SendableRecordBatchStream> {
        let permit = if let Some(p) = &self.inner.parallelism {
            Some(p.acquire().await?)
        } else {
            None
        };

        let region_id = RegionId::from_u64(request.region_id);
        let engine_ctx = self
            .inner
            .query_engine
            .engine_context(query_ctx)
            .map_err(|error| {
                crate::error::InvalidQueryContextSnafu {
                    reason: error.to_string(),
                }
                .build()
            })?;
        let query_ctx = engine_ctx.query_ctx();
        let catalog_list = Arc::new(NameAwareCatalogList::new(
            self.clone(),
            region_id,
            query_ctx.clone(),
        ));

        if query_ctx.explain_verbose() {
            common_telemetry::info!("Handle remote read for region: {}", region_id);
        }

        let decoder = engine_ctx.new_plan_decoder().context(NewPlanDecoderSnafu)?;

        let plan = decoder
            .decode(Bytes::from(request.plan), catalog_list, false)
            .await
            .context(DecodeLogicalPlanSnafu)?;

        let cleanup = self.register_initial_remote_dyn_filter_cleanup(&query_ctx, region_id);

        let stream = self
            .inner
            .handle_read(
                QueryRequest {
                    header: request.header,
                    region_id,
                    plan,
                    prepared_plan: None,
                },
                query_ctx.clone(),
            )
            .await?;

        let stream = wrap_flow_region_watermark_stream(stream, region_id, &query_ctx);
        let stream = if let Some(cleanup) = cleanup {
            wrap_remote_dyn_filter_guarded_stream(stream, cleanup)
        } else {
            stream
        };
        Ok(maybe_guard_stream(stream, permit))
    }

    #[tracing::instrument(skip_all)]
    pub async fn handle_read(&self, request: QueryRequest) -> Result<SendableRecordBatchStream> {
        self.handle_read_inner(request).await
    }

    async fn handle_read_inner(&self, request: QueryRequest) -> Result<SendableRecordBatchStream> {
        let permit = if let Some(p) = &self.inner.parallelism {
            Some(p.acquire().await?)
        } else {
            None
        };

        let ctx = request
            .header
            .as_ref()
            .map(QueryContext::try_from)
            .transpose()
            .map_err(|err| {
                crate::error::InvalidQueryContextSnafu {
                    reason: err.to_string(),
                }
                .build()
            })?;
        let query_ctx = Arc::new(ctx.unwrap_or_else(|| QueryContextBuilder::default().build()));

        let region_id = request.region_id;
        let injector_builder = NameAwareDataSourceInjectorBuilder::from_plan(&request.plan)
            .context(DataFusionSnafu)?;
        let mut injector = injector_builder
            .build(self, request.region_id, query_ctx.clone())
            .await?;

        let plan = request
            .plan
            .rewrite(&mut injector)
            .context(DataFusionSnafu)?
            .data;

        let cleanup = self.register_initial_remote_dyn_filter_cleanup(&query_ctx, region_id);

        let stream = self
            .inner
            .handle_read(QueryRequest { plan, ..request }, query_ctx.clone())
            .await?;

        let stream = wrap_flow_region_watermark_stream(stream, region_id, &query_ctx);
        let stream = if let Some(cleanup) = cleanup {
            wrap_remote_dyn_filter_guarded_stream(stream, cleanup)
        } else {
            stream
        };
        Ok(maybe_guard_stream(stream, permit))
    }

    /// Tracks all background initialization requests before the opening task starts.
    pub(crate) fn track_region_initialization(
        &self,
        regions: impl IntoIterator<Item = RegionId>,
    ) -> RegionInitializationGuard {
        let mut has_regions = false;
        for region_id in regions {
            if !has_regions {
                self.inner.initializing_regions.begin_guard();
                has_regions = true;
            }
            self.inner.initializing_regions.insert(region_id);
        }
        RegionInitializationGuard(has_regions.then(|| self.inner.initializing_regions.clone()))
    }

    /// Returns whether the start-up open, when it runs in the background and has not ended,
    /// still has a region that is neither registered nor failed to register.
    ///
    /// A region tracked by the start-up open leaves when it registers or fails to register, and
    /// all leave when the opener ends for any reason. The regions are tracked before the
    /// datanode is returned, so a caller holding the datanode sees `false` only after each of
    /// them has registered or failed to register, or the opener has ended.
    pub fn has_initializing_regions(&self) -> bool {
        !self.inner.initializing_regions.is_empty()
    }

    /// Returns initialization requests that are queued or not yet reportable.
    pub(crate) fn opening_regions(&self) -> Vec<RegionId> {
        self.inner
            .initializing_regions
            .regions
            .iter()
            .filter_map(|entry| {
                let region_id = *entry.key();
                let reportable = self
                    .inner
                    .region_map
                    .get(&region_id)
                    .is_some_and(|region| region.role(region_id).is_some());
                (!reportable).then_some(region_id)
            })
            .collect()
    }

    /// Returns all opened and reportable regions.
    ///
    /// Notes: except all metrics regions.
    pub fn reportable_regions(&self) -> Vec<RegionStat> {
        self.inner
            .region_map
            .iter()
            .filter_map(|e| {
                let region_id = *e.key();
                // Filters out any regions whose role equals None.
                e.role(region_id).map(|role| RegionStat {
                    region_id,
                    engine: e.value().name().to_string(),
                    role,
                })
            })
            .collect()
    }

    /// Returns the reportable topics.
    pub fn topic_stats(&self) -> Vec<TopicStat> {
        let mut reporter = self.inner.topic_stats_reporter.write().unwrap();
        let Some(reporter) = reporter.as_mut() else {
            return vec![];
        };
        reporter
            .reportable_topics()
            .into_iter()
            .map(|stat| TopicStat {
                topic_name: stat.topic,
                record_size: stat.record_size,
                record_num: stat.record_num,
                latest_entry_id: stat.latest_entry_id,
            })
            .collect()
    }

    pub fn is_region_leader(&self, region_id: RegionId) -> Option<bool> {
        self.inner.region_map.get(&region_id).and_then(|engine| {
            engine.role(region_id).map(|role| match role {
                RegionRole::Follower => false,
                RegionRole::Leader => true,
                RegionRole::StagingLeader => true,
                RegionRole::DowngradingLeader => true,
            })
        })
    }

    /// See [`RegionEngine::is_confirmed_leader`](store_api::region_engine::RegionEngine::is_confirmed_leader).
    pub fn is_confirmed_leader(&self, region_id: RegionId) -> Option<bool> {
        self.inner
            .region_map
            .get(&region_id)
            .and_then(|engine| engine.is_confirmed_leader(region_id))
    }

    /// See [`RegionEngine::has_skip_wal_writes`](store_api::region_engine::RegionEngine::has_skip_wal_writes).
    pub(crate) fn has_skip_wal_writes(&self, region_id: RegionId) -> bool {
        self.inner
            .region_map
            .get(&region_id)
            .is_some_and(|engine| engine.has_skip_wal_writes(region_id))
    }

    pub fn set_region_role(&self, region_id: RegionId, role: RegionRole) -> Result<()> {
        let engine = self
            .inner
            .region_map
            .get(&region_id)
            .with_context(|| RegionNotFoundSnafu { region_id })?;
        engine
            .set_region_role(region_id, role)
            .with_context(|_| HandleRegionRequestSnafu { region_id })
    }

    /// Sets the role of a region from a lease the metasrv grants until `deadline`, in reply to a
    /// heartbeat sent at `sent_at`. Returns false if the engine ignores a Leader lease because the
    /// region was downgraded or (re)opened after `sent_at`, a catchup runs on it, or it waits for a
    /// reload.
    pub fn set_region_role_with_lease(
        &self,
        region_id: RegionId,
        role: RegionRole,
        sent_at: std::time::Instant,
        deadline: std::time::Instant,
        candidate_lease_id: Option<u64>,
    ) -> Result<bool> {
        let engine = self
            .inner
            .region_map
            .get(&region_id)
            .with_context(|| RegionNotFoundSnafu { region_id })?;
        engine
            .set_region_role_with_lease(region_id, role, sent_at, deadline, candidate_lease_id)
            .with_context(|_| HandleRegionRequestSnafu { region_id })
    }

    /// Set region role state gracefully.
    ///
    /// For [SettableRegionRoleState::Follower]:
    /// After the call returns, the engine ensures that
    /// no **further** write or flush operations will succeed in this region.
    ///
    /// For [SettableRegionRoleState::DowngradingLeader]:
    /// After the call returns, the engine ensures that
    /// no **further** write operations will succeed in this region.
    pub async fn set_region_role_state_gracefully(
        &self,
        region_id: RegionId,
        state: SettableRegionRoleState,
    ) -> Result<SetRegionRoleStateResponse> {
        // Cloning releases the DashMap guard before awaiting the engine operation.
        let engine = self
            .inner
            .region_map
            .get(&region_id)
            .map(|entry| entry.value().clone());

        match engine {
            Some(engine) => Ok(engine
                .set_region_role_state_gracefully(region_id, state)
                .await
                .with_context(|_| HandleRegionRequestSnafu { region_id })?),
            None => Ok(SetRegionRoleStateResponse::NotFound),
        }
    }

    /// Saves the metadata backfilled when the region was opened, see
    /// [`RegionEngine::persist_backfilled_metadata`](store_api::region_engine::RegionEngine::persist_backfilled_metadata).
    pub async fn persist_backfilled_metadata(&self, region_id: RegionId) -> Result<()> {
        // Cloning releases the DashMap guard before awaiting the engine operation.
        let engine = self
            .inner
            .region_map
            .get(&region_id)
            .map(|entry| entry.value().clone());
        if let Some(engine) = engine {
            engine
                .persist_backfilled_metadata(region_id)
                .await
                .with_context(|_| HandleRegionRequestSnafu { region_id })?;
        }
        Ok(())
    }

    pub fn runtime(&self) -> Runtime {
        self.inner.runtime.clone()
    }

    pub fn region_statistic(&self, region_id: RegionId) -> Option<RegionStatistic> {
        match self.inner.region_map.get(&region_id) {
            Some(e) => e.region_statistic(region_id),
            None => None,
        }
    }

    /// Returns the engine statistics reported in a heartbeat for this region.
    pub(crate) fn heartbeat_statistic(&self, region_id: RegionId) -> Option<RegionStatistic> {
        let engine = Arc::clone(self.inner.region_map.get(&region_id)?.value());
        engine.heartbeat_statistic(region_id)
    }

    /// Stop the region server.
    pub async fn stop(&self) -> Result<()> {
        self.inner.stop().await
    }

    #[cfg(test)]
    /// Registers a region for test purpose.
    pub(crate) fn register_test_region(&self, region_id: RegionId, engine: RegionEngineRef) {
        {
            let mut engines = self.inner.engines.write().unwrap();
            if !engines.contains_key(engine.name()) {
                debug!("Registering test engine: {}", engine.name());
                engines.insert(engine.name().to_string(), engine.clone());
            }
        }

        self.inner
            .region_map
            .insert(region_id, RegionEngineWithStatus::Ready(engine));
    }

    async fn handle_batch_ddl_requests(
        &self,
        request: region_request::Body,
    ) -> Result<RegionResponse> {
        // Safety: we have already checked the request type in `RegionServer::handle()`.
        let batch_request = BatchRegionDdlRequest::try_from_request_body(request)
            .context(BuildRegionRequestsSnafu)?
            .unwrap();
        let tracing_context = TracingContext::from_current_span();

        let span = tracing_context.attach(info_span!("RegionServer::handle_batch_ddl_requests"));
        self.inner
            .handle_batch_ddl_requests(batch_request)
            .trace(span)
            .await
    }

    async fn handle_requests_in_parallel(
        &self,
        request: region_request::Body,
    ) -> Result<BatchRegionResponse<error::Error>> {
        let requests = prepare_batch_write_requests(request);
        let requests = match self.try_handle_mito_batch_puts(requests).await? {
            Either::Left(response) => return Ok(response),
            Either::Right(requests) => requests,
        };
        let requests = match self.try_handle_metric_batch_puts(requests).await? {
            Either::Left(response) => return Ok(response),
            Either::Right(requests) => requests,
        };
        let tracing_context = TracingContext::from_current_span();
        let results = futures::future::join_all(requests.into_iter().map(|request| {
            let span = tracing_context.attach(info_span!(
                "RegionServer::handle_region_request",
                region_id = request.region_id.to_string()
            ));
            async move {
                (
                    request.index,
                    self.handle_request(request.region_id, request.request)
                        .trace(span)
                        .await,
                )
            }
        }))
        .await;
        let mut response = BatchRegionResponse {
            affected_rows: 0,
            extensions: HashMap::new(),
            failures: Vec::new(),
        };
        for (index, result) in results {
            match result {
                Ok(result) => {
                    response.affected_rows += result.affected_rows;
                    response.extensions.extend(result.extensions);
                }
                Err(error) => {
                    response.failures.push((index, error));
                }
            }
        }
        Ok(response)
    }

    async fn handle_requests_in_serial(
        &self,
        request: region_request::Body,
    ) -> Result<RegionResponse> {
        let requests =
            RegionRequest::try_from_request_body(request).context(BuildRegionRequestsSnafu)?;
        let tracing_context = TracingContext::from_current_span();

        let mut affected_rows = 0;
        let mut extensions = HashMap::new();
        for (region_id, req) in requests {
            let span = tracing_context.attach(info_span!(
                "RegionServer::handle_region_request",
                region_id = region_id.to_string()
            ));
            let result = self.handle_request(region_id, req).trace(span).await?;

            affected_rows += result.affected_rows;
            extensions.extend(result.extensions);
        }

        Ok(RegionResponse {
            affected_rows,
            extensions,
            metadata: Vec::new(),
            sketch: None,
        })
    }

    /// Attempts metric batch writes, returning the requests when ordinary execution is needed.
    async fn try_handle_metric_batch_puts(
        &self,
        requests: Vec<IndexedRegionRequest>,
    ) -> Result<Either<BatchRegionResponse<error::Error>, Vec<IndexedRegionRequest>>> {
        let Some(first) = requests.first() else {
            return Ok(Either::Right(requests));
        };
        if !matches!(first.request, RegionRequest::Put(_)) {
            return Ok(Either::Right(requests));
        }

        let first_region_id = first.region_id;
        let request_type = first.request.request_type();

        // Ordinary execution handles mixed engines and unavailable regions per entry.
        let Ok(CurrentEngine::Engine(engine)) =
            self.inner.get_engine(first_region_id, &RegionChange::None)
        else {
            return Ok(Either::Right(requests));
        };
        if engine.name() != METRIC_ENGINE_NAME
            || !requests.iter().all(|request| {
                matches!(request.request, RegionRequest::Put(_))
                    && matches!(
                        self.inner.region_map.get(&request.region_id).as_deref(),
                        Some(RegionEngineWithStatus::Ready(engine)) if engine.name() == METRIC_ENGINE_NAME
                    )
            })
        {
            return Ok(Either::Right(requests));
        }
        let metric_engine = engine
            .as_any()
            .downcast_ref::<MetricEngine>()
            .context(UnexpectedSnafu {
                violated: "Failed to downcast to MetricEngine",
            })?
            .clone();

        let indices: Vec<_> = requests
            .iter()
            .map(|request| (request.index, request.region_id))
            .collect();
        let put_requests = requests.into_iter().map(|request| match request.request {
            RegionRequest::Put(put) => (request.region_id, put),
            _ => unreachable!("Already checked all are Put"),
        });
        let tracing_context = TracingContext::from_current_span();
        let batch_size = put_requests.len();
        let span = tracing_context.attach(info_span!(
            "RegionServer::handle_metric_batch_puts",
            batch_size = batch_size
        ));
        let task = common_runtime::spawn_ingest(async move {
            metric_engine
                .put_regions_batch(put_requests)
                .trace(span)
                .await
        });
        let results = join_ingest_task(task, request_type).await?;
        let mut response = BatchRegionResponse {
            affected_rows: 0,
            extensions: HashMap::new(),
            failures: Vec::new(),
        };
        for group in results {
            let region_id = indices[group.request_indices[0]].1;
            let result = group
                .result
                .map_err(BoxedError::new)
                .context(HandleRegionRequestSnafu { region_id })
                .map(RegionResponse::new);
            record_ingest_result(request_type, group.request_indices.len(), &result);
            match result {
                Ok(result) => {
                    response.affected_rows += result.affected_rows;
                }
                Err(error) => {
                    let error = Arc::new(error);
                    response
                        .failures
                        .extend(group.request_indices.into_iter().map(|index| {
                            (
                                indices[index].0,
                                error::BatchWriteSnafu.into_error(Arc::clone(&error)),
                            )
                        }));
                }
            }
        }
        Ok(Either::Left(response))
    }

    /// Batches puts into ready mito regions and retains every entry's outcome.
    async fn try_handle_mito_batch_puts(
        &self,
        requests: Vec<IndexedRegionRequest>,
    ) -> Result<Either<BatchRegionResponse<error::Error>, Vec<IndexedRegionRequest>>> {
        let Some(engine) = self.mito_engine_for_batch_puts(&requests) else {
            return Ok(Either::Right(requests));
        };
        let request_type = requests[0].request.request_type();
        let mut indices: HashMap<RegionId, std::collections::VecDeque<usize>> = HashMap::new();
        let puts = requests
            .into_iter()
            .map(|request| {
                indices
                    .entry(request.region_id)
                    .or_default()
                    .push_back(request.index);
                match request.request {
                    RegionRequest::Put(put) => (request.region_id, put),
                    _ => unreachable!("Already checked all are Put"),
                }
            })
            .collect();
        let started = Instant::now();
        let tracing_context = TracingContext::from_current_span();
        let task = common_runtime::spawn_ingest(async move {
            let mut pending = engine
                .handle_batch_put_requests(puts)
                .into_iter()
                .map(|(region_ids, response)| {
                    let request_indices = region_ids
                        .iter()
                        .filter_map(|region_id| {
                            indices
                                .get_mut(region_id)
                                .and_then(|indices| indices.pop_front())
                        })
                        .collect::<Vec<_>>();
                    let span = tracing_context.attach(info_span!(
                        "RegionServer::handle_region_request",
                        region_id = region_ids[0].to_string()
                    ));
                    async move { (region_ids, request_indices, response.await) }.trace(span)
                })
                .collect::<FuturesUnordered<_>>();
            let histogram =
                crate::metrics::HANDLE_REGION_REQUEST_ELAPSED.with_label_values(&[request_type]);
            let mut response = BatchRegionResponse {
                affected_rows: 0,
                extensions: HashMap::new(),
                failures: Vec::new(),
            };
            while let Some((region_ids, request_indices, result)) = pending.next().await {
                let elapsed = started.elapsed().as_secs_f64();
                for _ in &region_ids {
                    histogram.observe(elapsed);
                }
                let result = result.context(HandleRegionRequestSnafu {
                    region_id: region_ids[0],
                });
                record_ingest_result(request_type, region_ids.len(), &result);
                match result {
                    Ok(result) => {
                        response.affected_rows += result.affected_rows;
                        response.extensions.extend(result.extensions);
                    }
                    Err(error) => {
                        let error = Arc::new(error);
                        response
                            .failures
                            .extend(request_indices.into_iter().map(|index| {
                                (index, error::BatchWriteSnafu.into_error(Arc::clone(&error)))
                            }));
                    }
                }
            }
            response.failures.sort_unstable_by_key(|(index, _)| *index);
            response
        });
        join_ingest_task(task, request_type).await.map(Either::Left)
    }

    /// Returns the mito engine when there are at least two requests, every one a put into a ready
    /// mito region.
    fn mito_engine_for_batch_puts(
        &self,
        requests: &[IndexedRegionRequest],
    ) -> Option<RegionEngineRef> {
        if requests.len() < 2 {
            return None;
        }
        let first_region_id = requests[0].region_id;
        let all_puts_to_ready_mito_regions = requests.iter().all(|request| {
            matches!(request.request, RegionRequest::Put(_))
                && matches!(
                    self.inner.region_map.get(&request.region_id).as_deref(),
                    Some(RegionEngineWithStatus::Ready(engine)) if engine.name() == MITO_ENGINE_NAME
                )
        });
        if !all_puts_to_ready_mito_regions {
            return None;
        }
        match self.inner.region_map.get(&first_region_id).as_deref() {
            Some(RegionEngineWithStatus::Ready(engine)) => Some(engine.clone()),
            _ => None,
        }
    }

    async fn handle_sketch_request(
        &self,
        request: api::v1::region::SketchRequest,
    ) -> Result<RegionResponse> {
        let region_id = RegionId::from_u64(request.region_id);
        let request = store_api::sketch::SketchRequest::try_from(request)
            .context(HandleRegionRequestSnafu { region_id })?;
        let engine = self
            .find_engine(region_id)?
            .context(RegionNotFoundSnafu { region_id })?;
        // A stale route must not supply estimates from an unconfirmed leader.
        match engine.is_confirmed_leader(region_id) {
            Some(true) => {}
            None if engine
                .as_any()
                .downcast_ref::<MetricEngine>()
                .is_some_and(|metric| metric.is_logical_region(region_id)) =>
            {
                return error::SketchReaderUnavailableSnafu { region_id }.fail();
            }
            _ => return RegionNotReadySnafu { region_id }.fail(),
        }
        let reader = engine
            .sketch_reader()
            .context(error::SketchReaderUnavailableSnafu { region_id })?;
        let response = reader
            .query(region_id, request)
            .await
            .context(HandleRegionRequestSnafu { region_id })?;
        let mut result = RegionResponse::new(0);
        result.sketch = Some(
            response
                .try_into()
                .context(HandleRegionRequestSnafu { region_id })?,
        );
        Ok(result)
    }

    async fn handle_sync_region_request(&self, request: &SyncRequest) -> Result<RegionResponse> {
        let region_id = RegionId::from_u64(request.region_id);
        let manifest_info = request
            .manifest_info
            .context(error::MissingRequiredFieldSnafu {
                name: "manifest_info",
            })?;

        let manifest_info = match manifest_info {
            ManifestInfo::MitoManifestInfo(info) => {
                RegionManifestInfo::mito(info.data_manifest_version, 0, 0)
            }
            ManifestInfo::MetricManifestInfo(info) => RegionManifestInfo::metric(
                info.data_manifest_version,
                0,
                info.metadata_manifest_version,
                0,
            ),
        };

        let tracing_context = TracingContext::from_current_span();
        let span = tracing_context.attach(info_span!("RegionServer::handle_sync_region_request"));

        self.sync_region(
            region_id,
            SyncRegionFromRequest::from_manifest(manifest_info),
        )
        .trace(span)
        .await
        .map(|_| RegionResponse::new(AffectedRows::default()))
    }

    /// Handles the ListMetadata request and retrieves metadata for specified regions.
    ///
    /// Returns the results as a JSON-serialized list in the [RegionResponse]. It serializes
    /// non-existing regions as `null`.
    #[tracing::instrument(skip_all)]
    async fn handle_list_metadata_request(
        &self,
        request: &ListMetadataRequest,
    ) -> Result<RegionResponse> {
        let mut region_metadatas = Vec::new();
        // Collect metadata for each region
        for region_id in &request.region_ids {
            let region_id = RegionId::from_u64(*region_id);
            // Get the engine.
            let Some(engine) = self.find_engine(region_id)? else {
                region_metadatas.push(None);
                continue;
            };

            match engine.get_metadata(region_id).await {
                Ok(metadata) => region_metadatas.push(Some(metadata)),
                Err(err) => {
                    if err.status_code() == StatusCode::RegionNotFound {
                        region_metadatas.push(None);
                    } else {
                        Err(err).with_context(|_| GetRegionMetadataSnafu {
                            engine: engine.name(),
                            region_id,
                        })?;
                    }
                }
            }
        }

        // Serialize metadata to JSON
        let json_result = serde_json::to_vec(&region_metadatas).context(SerializeJsonSnafu)?;

        let mut response = RegionResponse::from_metadata(json_result);
        response
            .extensions
            .insert(SYNC_COLUMNS_PRIMARY_KEY_EXTENSION_KEY.to_string(), vec![]);
        response.extensions.insert(
            store_api::metric_engine_consts::METRIC_ASSIGNED_COLUMN_IDS_KEY.to_string(),
            vec![],
        );

        Ok(response)
    }

    /// Sync region manifest and registers new opened logical regions.
    pub async fn sync_region(
        &self,
        region_id: RegionId,
        request: SyncRegionFromRequest,
    ) -> Result<()> {
        let engine = match self.inner.get_engine(region_id, &RegionChange::None)? {
            CurrentEngine::Engine(engine) => engine,
            _ => {
                return UnexpectedSnafu {
                    violated: "unexpected EarlyReturn engine status for a ready region",
                }
                .fail();
            }
        };

        self.inner
            .handle_sync_region(&engine, region_id, request)
            .await
    }

    /// Remaps manifests from old regions to new regions.
    pub async fn remap_manifests(
        &self,
        request: RemapManifestsRequest,
    ) -> Result<RemapManifestsResponse> {
        let region_id = request.region_id;
        let engine = match self.inner.get_engine(region_id, &RegionChange::None)? {
            CurrentEngine::Engine(engine) => engine,
            _ => {
                return UnexpectedSnafu {
                    violated: "unexpected EarlyReturn engine status for a ready region",
                }
                .fail();
            }
        };

        engine
            .remap_manifests(request)
            .await
            .with_context(|_| HandleRegionRequestSnafu { region_id })
    }

    fn is_suspended(&self) -> bool {
        self.suspend.load(Ordering::Relaxed)
    }

    pub(crate) fn suspend_state(&self) -> Arc<AtomicBool> {
        self.suspend.clone()
    }
}

fn wrap_flow_region_watermark_stream(
    stream: SendableRecordBatchStream,
    region_id: RegionId,
    query_ctx: &QueryContextRef,
) -> SendableRecordBatchStream {
    if should_collect_region_watermark_from_extensions(&query_ctx.extensions())
        && let Some(seq) = query_ctx.get_snapshot(region_id.as_u64())
    {
        Box::pin(RegionWatermarkStream::new(stream, region_id, seq)) as SendableRecordBatchStream
    } else {
        stream
    }
}

/// Wraps a region read stream so terminal metrics can carry the scan-open watermark.
struct RegionWatermarkStream {
    stream: SendableRecordBatchStream,
    region_id: u64,
    snapshot_seq: u64,
    finished: bool,
}

impl RegionWatermarkStream {
    fn new(stream: SendableRecordBatchStream, region_id: RegionId, snapshot_seq: u64) -> Self {
        Self {
            stream,
            region_id: region_id.as_u64(),
            snapshot_seq,
            finished: false,
        }
    }

    fn merged_metrics(&self, mut metrics: RecordBatchMetrics) -> RecordBatchMetrics {
        if metrics
            .region_watermarks
            .iter()
            .any(|entry| entry.region_id == self.region_id)
        {
            return metrics;
        }

        metrics
            .region_watermarks
            .push(common_recordbatch::adapter::RegionWatermarkEntry {
                region_id: self.region_id,
                watermark: Some(self.snapshot_seq),
            });
        metrics
    }
}

impl RecordBatchStream for RegionWatermarkStream {
    fn name(&self) -> &str {
        self.stream.name()
    }

    fn schema(&self) -> datatypes::schema::SchemaRef {
        self.stream.schema()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        self.stream.output_ordering()
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        let base = self.stream.metrics();
        if !self.finished {
            return base;
        }

        Some(self.merged_metrics(base.unwrap_or_default()))
    }
}

impl Stream for RegionWatermarkStream {
    type Item = common_recordbatch::error::Result<RecordBatch>;

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.stream).poll_next(cx) {
            Poll::Ready(None) => {
                self.finished = true;
                Poll::Ready(None)
            }
            other => other,
        }
    }
}

#[async_trait]
impl RegionServerHandler for RegionServer {
    async fn handle_region_request(
        &self,
        request: RegionRequestV1,
    ) -> ServerResult<RegionResponseV1> {
        let accept_partial_result = request
            .header
            .as_ref()
            .and_then(|header| header.query_context.as_ref())
            .and_then(|context| context.extensions.get(api::region::ACCEPT_PARTIAL_RESULT))
            .is_some_and(|value| value == "true");
        let body = request.body.context(servers_error::InvalidQuerySnafu {
            reason: "Expecting non-empty region request body.",
        })?;
        self.handle_inner(body, accept_partial_result).await
    }

    async fn handle(&self, request: region_request::Body) -> ServerResult<RegionResponseV1> {
        self.handle_inner(request, false).await
    }
}

impl RegionServer {
    async fn handle_inner(
        &self,
        request: region_request::Body,
        accept_partial_result: bool,
    ) -> ServerResult<RegionResponseV1> {
        let request_count = match &request {
            region_request::Body::Inserts(requests) => Some(requests.requests.len()),
            region_request::Body::Deletes(requests) => Some(requests.requests.len()),
            _ => None,
        };
        if let Some(request_count) = request_count {
            return self
                .handle_write_request(request, request_count, accept_partial_result)
                .await;
        }
        let failed_requests_cnt = crate::metrics::REGION_SERVER_REQUEST_FAILURE_COUNT
            .with_label_values(&[request.as_ref()]);
        let response = match request {
            region_request::Body::SketchQuery(request) => self.handle_sketch_request(request).await,
            region_request::Body::Creates(_)
            | region_request::Body::Drops(_)
            | region_request::Body::Alters(_) => self.handle_batch_ddl_requests(request).await,
            region_request::Body::Sync(sync_request) => {
                self.handle_sync_region_request(&sync_request).await
            }
            region_request::Body::ListMetadata(list_metadata_request) => {
                self.handle_list_metadata_request(&list_metadata_request)
                    .await
            }
            region_request::Body::RemoteDynFilter(remote_dyn_filter_request) => {
                self.handle_remote_dyn_filter_request(&remote_dyn_filter_request)
                    .await
            }
            _ => self.handle_requests_in_serial(request).await,
        }
        .map_err(BoxedError::new)
        .inspect_err(|_| failed_requests_cnt.inc())
        .context(ExecuteGrpcRequestSnafu)?;
        Ok(RegionResponseV1 {
            header: Some(ResponseHeader {
                status: Some(Status {
                    status_code: StatusCode::Success as _,
                    ..Default::default()
                }),
            }),
            affected_rows: response.affected_rows as _,
            extensions: response.extensions,
            metadata: response.metadata,
            sketch: response.sketch,
            failures: Vec::new(),
        })
    }

    async fn handle_write_request(
        &self,
        request: region_request::Body,
        entry_count: usize,
        accept_partial_result: bool,
    ) -> ServerResult<RegionResponseV1> {
        let failed_requests_cnt = crate::metrics::REGION_SERVER_REQUEST_FAILURE_COUNT
            .with_label_values(&[request.as_ref()]);
        let mut result = self
            .handle_requests_in_parallel(request)
            .await
            .map_err(BoxedError::new)
            .inspect_err(|_| failed_requests_cnt.inc())
            .context(ExecuteGrpcRequestSnafu)?;
        if !result.failures.is_empty() {
            failed_requests_cnt.inc();
            // Old clients and single-entry writes retain tonic errors and retry metadata.
            if (!accept_partial_result || entry_count == 1)
                && let Some((index, error)) =
                    result.failures.drain(..).min_by_key(|(index, _)| *index)
            {
                // A detached write can fail after the RPC stops waiting for its result.
                debug!(request_index = index, err = ?error, "Failed to handle batch write");
                return Err(BoxedError::new(error)).context(ExecuteGrpcRequestSnafu);
            }
            // Failures in a partial response do not reach the gRPC boundary as errors.
            log_partial_write_failures(&result.failures);
        }
        Ok(encode_batch_write_response(result))
    }
}

#[async_trait]
impl FlightCraft for RegionServer {
    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> TonicResult<Response<FlightInfo>> {
        self.handle_flight_scan_bounds(request.into_inner()).await
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> TonicResult<Response<TonicStream<FlightData>>> {
        ensure!(!self.is_suspended(), SuspendedSnafu);

        let ticket = request.into_inner().ticket;
        let request = api::v1::region::QueryRequest::decode(ticket.as_ref())
            .context(servers_error::InvalidFlightTicketSnafu)?;
        let tracing_context = request
            .header
            .as_ref()
            .map(|h| TracingContext::from_w3c(&h.tracing_context))
            .unwrap_or_default();
        let query_ctx = request
            .header
            .as_ref()
            .map(QueryContext::try_from)
            .transpose()
            .map_err(|err| {
                servers_error::InvalidParameterSnafu {
                    reason: err.to_string(),
                }
                .build()
            })?
            .map(Arc::new)
            .unwrap_or(QueryContext::arc());

        let region_server = self.clone();
        let initializer_query_ctx = query_ctx.clone();
        let initializer_tracing_context = tracing_context.clone();
        let initializer = async move {
            region_server
                .handle_remote_read(request, initializer_query_ctx)
                .trace(initializer_tracing_context.attach(info_span!("RegionServer::handle_read")))
                .await
                .map_err(Into::into)
        };

        let stream = Box::pin(FlightRecordBatchStream::new(
            FlightRecordBatchStreamInput::initializer(async move {
                initializer
                    .await
                    .map(FlightRecordBatchSource::RecordBatches)
            }),
            tracing_context,
            self.flight_compression,
            query_ctx,
        ));
        Ok(Response::new(stream))
    }
}

/// A decoded write retains its protobuf entry index even when preceding entries are empty.
struct IndexedRegionRequest {
    index: usize,
    region_id: RegionId,
    request: RegionRequest,
}

fn prepare_batch_write_requests(body: region_request::Body) -> Vec<IndexedRegionRequest> {
    match body {
        region_request::Body::Inserts(inserts) => inserts
            .requests
            .into_iter()
            .enumerate()
            .filter_map(|(index, request)| {
                store_region_request::make_region_put(request).map(|(region_id, request)| {
                    IndexedRegionRequest {
                        index,
                        region_id,
                        request: RegionRequest::Put(request),
                    }
                })
            })
            .collect(),
        region_request::Body::Deletes(deletes) => deletes
            .requests
            .into_iter()
            .enumerate()
            .filter_map(|(index, request)| {
                store_region_request::make_region_delete(request).map(|(region_id, request)| {
                    IndexedRegionRequest {
                        index,
                        region_id,
                        request: RegionRequest::Delete(request),
                    }
                })
            })
            .collect(),
        _ => unreachable!("Only inserts/deletes are prepared as batch writes"),
    }
}

fn encode_batch_write_response(result: BatchRegionResponse<error::Error>) -> RegionResponseV1 {
    RegionResponseV1 {
        header: Some(ResponseHeader {
            status: Some(Status {
                status_code: if result.failures.is_empty() {
                    StatusCode::Success
                } else {
                    StatusCode::PartialFailure
                } as u32,
                err_msg: if let Some((index, error)) = result.first_failure() {
                    format!(
                        "{} region requests failed; entry {index}: {}",
                        result.failures.len(),
                        error.output_msg()
                    )
                } else {
                    String::new()
                },
                ..Default::default()
            }),
        }),
        metadata: Vec::new(),
        sketch: None,
        affected_rows: result.affected_rows as _,
        extensions: result.extensions,
        failures: result
            .failures
            .into_iter()
            .map(|(index, error)| RegionRequestFailure {
                request_index: index as u32,
                status: Some(Status {
                    status_code: error.status_code() as u32,
                    err_msg: error.output_msg(),
                    retry_hint: error.retry_hint().as_str().to_string(),
                }),
            })
            .collect(),
    }
}

fn log_partial_write_failures(failures: &[(usize, error::Error)]) {
    let mut groups = HashMap::new();
    for (index, error) in failures {
        if let error::Error::BatchWrite { source } = error {
            // Each entry has its own response status, but a failed group shares one source.
            let (_, indices) = groups
                .entry(Arc::as_ptr(source))
                .or_insert((source.as_ref(), Vec::new()));
            indices.push(*index);
        } else {
            log_batch_write_error(error, std::slice::from_ref(index));
        }
    }
    for (error, indices) in groups.into_values() {
        log_batch_write_error(error, &indices);
    }
}

fn log_batch_write_error(error: &error::Error, request_indices: &[usize]) {
    if error.status_code().should_log_error() {
        error!(error; ?request_indices, "Failed to handle batch entries");
    } else {
        debug!(?request_indices, err = %error, "Failed to handle batch entries");
    }
}

#[derive(Clone)]
enum RegionEngineWithStatus {
    // An opening, or creating region.
    Registering(RegionEngineRef),
    // A closing, or dropping region.
    Deregistering(RegionEngineRef),
    // A ready region.
    Ready(RegionEngineRef),
}

impl RegionEngineWithStatus {
    /// Returns [RegionEngineRef].
    pub fn into_engine(self) -> RegionEngineRef {
        match self {
            RegionEngineWithStatus::Registering(engine) => engine,
            RegionEngineWithStatus::Deregistering(engine) => engine,
            RegionEngineWithStatus::Ready(engine) => engine,
        }
    }
}

impl Deref for RegionEngineWithStatus {
    type Target = RegionEngineRef;

    fn deref(&self) -> &Self::Target {
        match self {
            RegionEngineWithStatus::Registering(engine) => engine,
            RegionEngineWithStatus::Deregistering(engine) => engine,
            RegionEngineWithStatus::Ready(engine) => engine,
        }
    }
}

/// Tracks regions queued or opening during background startup initialization and wakes
/// waiting drop requests once startup initialization completes, fails, or is cancelled.
#[derive(Default)]
struct InitializingRegions {
    regions: DashSet<RegionId>,
    active_guards: AtomicUsize,
    notify: Notify,
}

impl InitializingRegions {
    fn begin_guard(&self) {
        self.active_guards.fetch_add(1, Ordering::AcqRel);
    }

    fn insert(&self, region_id: RegionId) {
        self.regions.insert(region_id);
    }

    fn remove(&self, region_id: &RegionId) {
        if self.regions.remove(region_id).is_some() && !self.is_initializing() {
            self.notify.notify_waiters();
        }
    }

    fn finish_guard(&self) {
        self.regions.clear();
        if self.active_guards.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.notify.notify_waiters();
        }
    }

    fn is_empty(&self) -> bool {
        self.regions.is_empty()
    }

    fn is_initializing(&self) -> bool {
        !self.regions.is_empty() || self.active_guards.load(Ordering::Acquire) != 0
    }

    fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }
}

/// Clears unfinished initialization requests when startup completes, fails, or is cancelled.
#[must_use = "the guard clears tracked initialization on drop"]
pub(crate) struct RegionInitializationGuard(Option<Arc<InitializingRegions>>);

impl Drop for RegionInitializationGuard {
    fn drop(&mut self) {
        if let Some(regions) = self.0.take() {
            regions.finish_guard();
        }
    }
}

struct RegionServerInner {
    engines: RwLock<HashMap<String, RegionEngineRef>>,
    region_map: DashMap<RegionId, RegionEngineWithStatus>,
    /// Regions queued or opening during background initialization only.
    initializing_regions: Arc<InitializingRegions>,
    query_engine: QueryEngineRef,
    runtime: Runtime,
    event_listener: RegionServerEventListenerRef,
    table_provider_factory: TableProviderFactoryRef,
    /// The number of queries allowed to be executed at the same time.
    /// Act as last line of defense on datanode to prevent query overloading.
    parallelism: Option<RegionServerParallelism>,
    /// The topic stats reporter.
    topic_stats_reporter: RwLock<Option<Box<dyn TopicStatsReporter>>>,
    /// HACK(zhongzc): Direct MitoEngine handle for diagnostics. This couples the
    /// server with a concrete engine; acceptable for now to fetch Mito-specific
    /// info (e.g., list SSTs). Consider a diagnostics trait later.
    mito_engine: RwLock<Option<MitoEngine>>,
    /// TODO(remote-dyn-filter): Reap this query-scoped placeholder registry on query finish/cancel
    /// and later fold it into the real remote dyn filter runtime state lifecycle.
    initial_remote_dyn_filter_registrations: RemoteDynFilterRegistry,
}

struct RegionServerParallelism {
    semaphore: Arc<Semaphore>,
    timeout: Duration,
}

impl RegionServerParallelism {
    pub fn from_opts(
        max_concurrent_queries: usize,
        concurrent_query_limiter_timeout: Duration,
    ) -> Option<Self> {
        if max_concurrent_queries == 0 {
            return None;
        }
        Some(RegionServerParallelism {
            semaphore: Arc::new(Semaphore::new(max_concurrent_queries)),
            timeout: concurrent_query_limiter_timeout,
        })
    }

    pub async fn acquire(&self) -> Result<OwnedSemaphorePermit> {
        timeout(self.timeout, self.semaphore.clone().acquire_owned())
            .await
            .context(ConcurrentQueryLimiterTimeoutSnafu)?
            .context(ConcurrentQueryLimiterClosedSnafu)
    }
}

/// Wraps a record batch stream and holds a concurrency permit until the stream is
/// fully consumed (dropped), so `max_concurrent_queries` bounds the number of
/// in-flight read streams, not just query planning.
struct PermitGuardedStream {
    inner: SendableRecordBatchStream,
    _permit: OwnedSemaphorePermit,
}

impl RecordBatchStream for PermitGuardedStream {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        self.inner.output_ordering()
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        self.inner.metrics()
    }
}

impl Stream for PermitGuardedStream {
    type Item = common_recordbatch::error::Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

/// Wraps `stream` so it holds `permit` until fully consumed. Returns `stream`
/// unchanged when no permit was acquired (limiter disabled).
fn maybe_guard_stream(
    stream: SendableRecordBatchStream,
    permit: Option<OwnedSemaphorePermit>,
) -> SendableRecordBatchStream {
    match permit {
        Some(permit) => Box::pin(PermitGuardedStream {
            inner: stream,
            _permit: permit,
        }),
        None => stream,
    }
}

enum CurrentEngine {
    Engine(RegionEngineRef),
    EarlyReturn(AffectedRows),
}

impl Debug for CurrentEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CurrentEngine::Engine(engine) => f
                .debug_struct("CurrentEngine")
                .field("engine", &engine.name())
                .finish(),
            CurrentEngine::EarlyReturn(rows) => f
                .debug_struct("CurrentEngine")
                .field("return", rows)
                .finish(),
        }
    }
}

impl RegionServerInner {
    pub fn new(
        query_engine: QueryEngineRef,
        runtime: Runtime,
        event_listener: RegionServerEventListenerRef,
        table_provider_factory: TableProviderFactoryRef,
        parallelism: Option<RegionServerParallelism>,
    ) -> Self {
        Self {
            engines: RwLock::new(HashMap::new()),
            region_map: DashMap::new(),
            initializing_regions: Arc::new(InitializingRegions::default()),
            query_engine,
            runtime,
            event_listener,
            table_provider_factory,
            parallelism,
            topic_stats_reporter: RwLock::new(None),
            mito_engine: RwLock::new(None),
            initial_remote_dyn_filter_registrations: RemoteDynFilterRegistry::new(),
        }
    }

    pub fn register_engine(&self, engine: RegionEngineRef) {
        let engine_name = engine.name();
        if engine_name == MITO_ENGINE_NAME
            && let Some(mito_engine) = engine.as_any().downcast_ref::<MitoEngine>()
        {
            *self.mito_engine.write().unwrap() = Some(mito_engine.clone());
        }

        info!("Region Engine {engine_name} is registered");
        self.engines
            .write()
            .unwrap()
            .insert(engine_name.to_string(), engine);
    }

    pub fn set_topic_stats_reporter(&self, topic_stats_reporter: Box<dyn TopicStatsReporter>) {
        info!("Set topic stats reporter");
        *self.topic_stats_reporter.write().unwrap() = Some(topic_stats_reporter);
    }

    fn is_ingest_request(request: &RegionRequest) -> bool {
        matches!(
            request,
            RegionRequest::Put(_) | RegionRequest::Delete(_) | RegionRequest::BulkInserts(_)
        )
    }

    fn get_engine(
        &self,
        region_id: RegionId,
        region_change: &RegionChange,
    ) -> Result<CurrentEngine> {
        let current_region_status = self.region_map.get(&region_id);

        let engine = match region_change {
            RegionChange::Register(attribute) => match current_region_status {
                Some(status) => match status.clone() {
                    RegionEngineWithStatus::Registering(engine) => engine,
                    RegionEngineWithStatus::Deregistering(_) => {
                        return error::RegionBusySnafu { region_id }.fail();
                    }
                    RegionEngineWithStatus::Ready(_) => status.clone().into_engine(),
                },
                _ => self
                    .engines
                    .read()
                    .unwrap()
                    .get(attribute.engine())
                    .with_context(|| RegionEngineNotFoundSnafu {
                        name: attribute.engine(),
                    })?
                    .clone(),
            },
            RegionChange::OfflineCleanup(attribute) => match current_region_status {
                Some(status) => match status.clone() {
                    RegionEngineWithStatus::Registering(_)
                    | RegionEngineWithStatus::Deregistering(_)
                    | RegionEngineWithStatus::Ready(_) => {
                        return error::RegionBusySnafu { region_id }.fail();
                    }
                },
                None => self
                    .engines
                    .read()
                    .unwrap()
                    .get(attribute.engine())
                    .with_context(|| RegionEngineNotFoundSnafu {
                        name: attribute.engine(),
                    })?
                    .clone(),
            },
            RegionChange::Close | RegionChange::Drop => match current_region_status {
                Some(status) => match status.clone() {
                    RegionEngineWithStatus::Registering(_) => {
                        return error::RegionBusySnafu { region_id }.fail();
                    }
                    // An earlier drop may still fail, so a later drop must not report success.
                    RegionEngineWithStatus::Deregistering(_)
                        if matches!(region_change, RegionChange::Drop) =>
                    {
                        return error::RegionBusySnafu { region_id }.fail();
                    }
                    RegionEngineWithStatus::Deregistering(_) => {
                        return Ok(CurrentEngine::EarlyReturn(0));
                    }
                    RegionEngineWithStatus::Ready(_) => status.clone().into_engine(),
                },
                None => return Ok(CurrentEngine::EarlyReturn(0)),
            },
            RegionChange::None | RegionChange::Catchup | RegionChange::Ingest => {
                match current_region_status {
                    Some(status) => match status.clone() {
                        RegionEngineWithStatus::Registering(_) => {
                            return error::RegionNotReadySnafu { region_id }.fail();
                        }
                        RegionEngineWithStatus::Deregistering(_) => {
                            return error::RegionNotFoundSnafu { region_id }.fail();
                        }
                        RegionEngineWithStatus::Ready(engine) => engine,
                    },
                    None => return error::RegionNotFoundSnafu { region_id }.fail(),
                }
            }
        };

        Ok(CurrentEngine::Engine(engine))
    }

    async fn get_engine_or_wait_for_init(
        &self,
        region_id: RegionId,
        region_change: &RegionChange,
    ) -> Result<CurrentEngine> {
        if !matches!(region_change, RegionChange::Drop)
            || !self.initializing_regions.is_initializing()
        {
            return self.get_engine(region_id, region_change);
        }

        loop {
            // Register before rechecking initializing_regions so completion cannot notify
            // between the state check and awaiting.
            let mut notified = std::pin::pin!(self.initializing_regions.notified());
            notified.as_mut().enable();
            // Check initializing_regions before region_map so a concurrent background open
            // cannot register logical regions, promote leaders, and drop its guard in between.
            let initializing = self.initializing_regions.is_initializing();
            match self.get_engine(region_id, region_change)? {
                CurrentEngine::EarlyReturn(_) if initializing => {
                    notified.await;
                }
                // Regions opened during startup start as Follower and logical metric regions
                // report role None; wait until open_all_regions finishes promoting leaders and
                // drops its guard before dispatching the drop.
                CurrentEngine::Engine(engine)
                    if initializing && engine.role(region_id) != Some(RegionRole::Leader) =>
                {
                    notified.await;
                }
                engine => return Ok(engine),
            }
        }
    }

    async fn handle_batch_open_requests_inner(
        &self,
        engine: RegionEngineRef,
        parallelism: usize,
        requests: Vec<(RegionId, RegionOpenRequest)>,
        ignore_nonexistent_region: bool,
    ) -> Result<Vec<RegionId>> {
        let request_count = requests.len();
        let region_changes = requests
            .iter()
            .map(|(region_id, open)| {
                let attribute = parse_region_attribute(&open.engine, &open.options)?;
                Ok((*region_id, RegionChange::Register(attribute)))
            })
            .collect::<Result<HashMap<_, _>>>()
            .inspect_err(|err| {
                record_region_open_failures(engine.name(), err.status_code(), request_count);
            })?;

        for (&region_id, region_change) in &region_changes {
            self.set_region_status_not_ready(region_id, &engine, region_change)
        }

        let mut open_regions = Vec::with_capacity(requests.len());
        let mut errors = vec![];
        match engine
            .handle_batch_open_requests(parallelism, requests)
            .await
            .with_context(|_| HandleBatchOpenRequestSnafu)
        {
            Ok(results) => {
                for (region_id, result) in results {
                    let region_change = &region_changes[&region_id];
                    match result {
                        Ok(_) => {
                            if let Err(e) = self
                                .set_region_status_ready(region_id, engine.clone(), *region_change)
                                .await
                            {
                                error!(e; "Failed to set region to ready: {}", region_id);
                                record_region_open_failures(engine.name(), e.status_code(), 1);
                                errors.push(BoxedError::new(e));
                            } else {
                                open_regions.push(region_id)
                            }
                        }
                        Err(e) => {
                            self.unset_region_status(region_id, &engine, *region_change);
                            if e.status_code() == StatusCode::RegionNotFound
                                && ignore_nonexistent_region
                            {
                                warn!("Region {} not found, ignore it, source: {:?}", region_id, e);
                            } else {
                                error!(e; "Failed to open region: {}", region_id);
                                record_region_open_failures(engine.name(), e.status_code(), 1);
                                errors.push(e);
                            }
                        }
                    }
                }
            }
            Err(e) => {
                for (&region_id, region_change) in &region_changes {
                    self.unset_region_status(region_id, &engine, *region_change);
                }
                error!(e; "Failed to open batch regions");
                record_region_open_failures(engine.name(), e.status_code(), request_count);
                errors.push(BoxedError::new(e));
            }
        }

        if !errors.is_empty() {
            // Preserve the first region error so callers can honor its status code and retry hint.
            return Err(errors.swap_remove(0)).context(HandleBatchOpenRequestSnafu);
        }

        Ok(open_regions)
    }

    pub async fn handle_batch_open_requests(
        &self,
        parallelism: usize,
        requests: Vec<(RegionId, RegionOpenRequest)>,
        ignore_nonexistent_region: bool,
    ) -> Result<Vec<RegionId>> {
        let mut engine_grouped_requests: HashMap<String, Vec<_>> =
            HashMap::with_capacity(requests.len());
        for (region_id, request) in requests {
            if let Some(requests) = engine_grouped_requests.get_mut(&request.engine) {
                requests.push((region_id, request));
            } else {
                engine_grouped_requests.insert(request.engine.clone(), vec![(region_id, request)]);
            }
        }

        let mut results = Vec::with_capacity(engine_grouped_requests.keys().len());
        for (engine, requests) in engine_grouped_requests {
            let engine = self
                .engines
                .read()
                .unwrap()
                .get(&engine)
                .with_context(|| RegionEngineNotFoundSnafu { name: &engine })
                .inspect_err(|err| {
                    record_region_open_failures(&engine, err.status_code(), requests.len());
                })?
                .clone();
            results.push(
                self.handle_batch_open_requests_inner(
                    engine,
                    parallelism,
                    requests,
                    ignore_nonexistent_region,
                )
                .await,
            )
        }

        Ok(results
            .into_iter()
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>())
    }

    pub async fn handle_batch_catchup_requests_inner(
        &self,
        engine: RegionEngineRef,
        parallelism: usize,
        requests: Vec<(RegionId, RegionCatchupRequest)>,
    ) -> Result<Vec<(RegionId, std::result::Result<(), BoxedError>)>> {
        for (region_id, _) in &requests {
            self.set_region_status_not_ready(*region_id, &engine, &RegionChange::Catchup);
        }
        let region_ids = requests
            .iter()
            .map(|(region_id, _)| *region_id)
            .collect::<Vec<_>>();
        let mut responses = Vec::with_capacity(requests.len());
        match engine
            .handle_batch_catchup_requests(parallelism, requests)
            .await
        {
            Ok(results) => {
                for (region_id, result) in results {
                    match result {
                        Ok(_) => {
                            if let Err(e) = self
                                .set_region_status_ready(
                                    region_id,
                                    engine.clone(),
                                    RegionChange::Catchup,
                                )
                                .await
                            {
                                error!(e; "Failed to set region to ready: {}", region_id);
                                responses.push((region_id, Err(BoxedError::new(e))));
                            } else {
                                responses.push((region_id, Ok(())));
                            }
                        }
                        Err(e) => {
                            self.unset_region_status(region_id, &engine, RegionChange::Catchup);
                            error!(e; "Failed to catchup region: {}", region_id);
                            responses.push((region_id, Err(e)));
                        }
                    }
                }
            }
            Err(e) => {
                for region_id in region_ids {
                    self.unset_region_status(region_id, &engine, RegionChange::Catchup);
                }
                error!(e; "Failed to catchup batch regions");
                return error::UnexpectedSnafu {
                    violated: format!("Failed to catchup batch regions: {:?}", e),
                }
                .fail();
            }
        }

        Ok(responses)
    }

    pub async fn handle_batch_catchup_requests(
        &self,
        parallelism: usize,
        requests: Vec<(RegionId, RegionCatchupRequest)>,
    ) -> Result<Vec<(RegionId, std::result::Result<(), BoxedError>)>> {
        let mut engine_grouped_requests: HashMap<String, Vec<_>> = HashMap::new();

        let mut responses = Vec::with_capacity(requests.len());
        for (region_id, request) in requests {
            if let Ok(engine) = self.get_engine(region_id, &RegionChange::Catchup) {
                match engine {
                    CurrentEngine::Engine(engine) => {
                        engine_grouped_requests
                            .entry(engine.name().to_string())
                            .or_default()
                            .push((region_id, request));
                    }
                    CurrentEngine::EarlyReturn(_) => {
                        return error::UnexpectedSnafu {
                            violated: format!("Unexpected engine type for region {}", region_id),
                        }
                        .fail();
                    }
                }
            } else {
                responses.push((
                    region_id,
                    Err(BoxedError::new(
                        error::RegionNotFoundSnafu { region_id }.build(),
                    )),
                ));
            }
        }

        for (engine, requests) in engine_grouped_requests {
            let engine = self
                .engines
                .read()
                .unwrap()
                .get(&engine)
                .with_context(|| RegionEngineNotFoundSnafu { name: &engine })?
                .clone();
            responses.extend(
                self.handle_batch_catchup_requests_inner(engine, parallelism, requests)
                    .await?,
            );
        }

        Ok(responses)
    }

    // Handle requests in batch.
    //
    // limitation: all create requests must be in the same engine.
    pub async fn handle_batch_ddl_requests(
        &self,
        batch_request: BatchRegionDdlRequest,
    ) -> Result<RegionResponse> {
        // Drops may remove dependent regions and may partially succeed. Complete each
        // request's registration changes before proceeding to the next request.
        if let BatchRegionDdlRequest::Drop(requests) = batch_request {
            let mut response = RegionResponse::new(0);
            for (region_id, request) in requests {
                let result = self
                    .handle_request(region_id, RegionRequest::Drop(request))
                    .await?;
                response.affected_rows += result.affected_rows;
                response.extensions.extend(result.extensions);
            }
            return Ok(response);
        }

        let region_changes = match &batch_request {
            BatchRegionDdlRequest::Create(requests) => requests
                .iter()
                .map(|(region_id, create)| {
                    let attribute = parse_region_attribute(&create.engine, &create.options)?;
                    Ok((*region_id, RegionChange::Register(attribute)))
                })
                .collect::<Result<Vec<_>>>()?,
            BatchRegionDdlRequest::Drop(requests) => requests
                .iter()
                .map(|(region_id, _)| (*region_id, RegionChange::Drop))
                .collect::<Vec<_>>(),
            BatchRegionDdlRequest::Alter(requests) => requests
                .iter()
                .map(|(region_id, _)| (*region_id, RegionChange::None))
                .collect::<Vec<_>>(),
        };

        // The ddl procedure will ensure all requests are in the same engine.
        // Therefore, we can get the engine from the first request.
        let (first_region_id, first_region_change) = region_changes.first().unwrap();
        let engine = match self.get_engine(*first_region_id, first_region_change)? {
            CurrentEngine::Engine(engine) => engine,
            CurrentEngine::EarlyReturn(rows) => return Ok(RegionResponse::new(rows)),
        };

        for (region_id, region_change) in region_changes.iter() {
            self.set_region_status_not_ready(*region_id, &engine, region_change);
        }

        let ddl_type = batch_request.request_type();
        let result = engine
            .handle_batch_ddl_requests(batch_request)
            .await
            .context(HandleBatchDdlRequestSnafu { ddl_type });

        match result {
            Ok(result) => {
                for (region_id, region_change) in &region_changes {
                    self.set_region_status_ready(*region_id, engine.clone(), *region_change)
                        .await?;
                }

                Ok(RegionResponse {
                    affected_rows: result.affected_rows,
                    extensions: result.extensions,
                    metadata: Vec::new(),
                    sketch: None,
                })
            }
            Err(err) => {
                for (region_id, region_change) in region_changes {
                    self.unset_region_status(region_id, &engine, region_change);
                }

                Err(err)
            }
        }
    }

    pub async fn handle_request(
        &self,
        region_id: RegionId,
        request: RegionRequest,
    ) -> Result<RegionResponse> {
        let open_engine = match &request {
            RegionRequest::Open(open) => Some(open.engine.clone()),
            _ => None,
        };
        self.handle_request_inner(region_id, request)
            .await
            .inspect_err(|err| {
                if let Some(engine) = open_engine {
                    record_region_open_failures(&engine, err.status_code(), 1);
                }
            })
    }

    async fn handle_request_inner(
        &self,
        region_id: RegionId,
        request: RegionRequest,
    ) -> Result<RegionResponse> {
        let request_type = request.request_type();
        let _timer = crate::metrics::HANDLE_REGION_REQUEST_ELAPSED
            .with_label_values(&[request_type])
            .start_timer();

        let region_change = match &request {
            RegionRequest::Create(create) => {
                let attribute = parse_region_attribute(&create.engine, &create.options)?;
                RegionChange::Register(attribute)
            }
            RegionRequest::Open(open) => {
                let attribute = parse_region_attribute(&open.engine, &open.options)?;
                RegionChange::Register(attribute)
            }
            RegionRequest::CleanUp(clean_up) => {
                let attribute = parse_region_attribute(&clean_up.engine, &clean_up.options)?;
                RegionChange::OfflineCleanup(attribute)
            }
            RegionRequest::Close(_) => RegionChange::Close,
            RegionRequest::Drop(_) => RegionChange::Drop,
            RegionRequest::Put(_) | RegionRequest::Delete(_) | RegionRequest::BulkInserts(_) => {
                RegionChange::Ingest
            }
            RegionRequest::Alter(_)
            | RegionRequest::Flush(_)
            | RegionRequest::Compact(_)
            | RegionRequest::CancelCompaction(_)
            | RegionRequest::DiscardPendingTails(_)
            | RegionRequest::Truncate(_)
            | RegionRequest::BuildIndex(_)
            | RegionRequest::EnterStaging(_)
            | RegionRequest::ApplyStagingManifest(_) => RegionChange::None,
            RegionRequest::Catchup(_) => RegionChange::Catchup,
        };

        let engine = match self
            .get_engine_or_wait_for_init(region_id, &region_change)
            .await?
        {
            CurrentEngine::Engine(engine) => engine,
            CurrentEngine::EarlyReturn(rows) => return Ok(RegionResponse::new(rows)),
        };

        let logical_regions = if matches!(region_change, RegionChange::Close | RegionChange::Drop) {
            self.prepare_logical_regions_for_deregistration(&engine, region_id)
        } else {
            Vec::new()
        };

        // Sets corresponding region status to registering/deregistering before the operation.
        self.set_region_status_not_ready(region_id, &engine, &region_change);

        let result = engine
            .handle_request(region_id, request)
            .await
            .with_context(|_| HandleRegionRequestSnafu { region_id });
        if matches!(region_change, RegionChange::Ingest) {
            record_ingest_result(request_type, 1, &result);
        }
        match result {
            Ok(result) => {
                for (logical_region, _) in logical_regions {
                    self.set_region_status_ready(logical_region, engine.clone(), region_change)
                        .await?;
                }
                // Sets corresponding region status to ready.
                self.set_region_status_ready(region_id, engine.clone(), region_change)
                    .await?;

                Ok(RegionResponse {
                    affected_rows: result.affected_rows,
                    extensions: result.extensions,
                    metadata: Vec::new(),
                    sketch: None,
                })
            }
            Err(err) => {
                for (logical_region, claimed) in logical_regions {
                    if let Some(status) = claimed {
                        self.region_map.insert(logical_region, status);
                    }
                }
                // Removes the region status if the operation fails.
                self.unset_region_status(region_id, &engine, region_change);
                Err(err)
            }
        }
    }

    /// Handles the sync region request.
    pub async fn handle_sync_region(
        &self,
        engine: &RegionEngineRef,
        region_id: RegionId,
        request: SyncRegionFromRequest,
    ) -> Result<()> {
        let Some(new_opened_regions) = engine
            .sync_region(region_id, request)
            .await
            .with_context(|_| HandleRegionRequestSnafu { region_id })?
            .new_opened_logical_region_ids()
        else {
            return Ok(());
        };

        for region in &new_opened_regions {
            self.region_map
                .insert(*region, RegionEngineWithStatus::Ready(engine.clone()));
        }
        if !new_opened_regions.is_empty() {
            info!(
                region_id = %region_id,
                logical_region_count = new_opened_regions.len(),
                logical_regions = ?new_opened_regions,
                "Logical regions are registered"
            );
        }

        Ok(())
    }

    fn set_region_status_not_ready(
        &self,
        region_id: RegionId,
        engine: &RegionEngineRef,
        region_change: &RegionChange,
    ) {
        match region_change {
            RegionChange::Register(_) => {
                self.region_map.insert(
                    region_id,
                    RegionEngineWithStatus::Registering(engine.clone()),
                );
            }
            RegionChange::Close | RegionChange::Drop => {
                self.region_map.insert(
                    region_id,
                    RegionEngineWithStatus::Deregistering(engine.clone()),
                );
            }
            _ => {}
        }
    }

    fn unset_region_status(
        &self,
        region_id: RegionId,
        engine: &RegionEngineRef,
        region_change: RegionChange,
    ) {
        match region_change {
            RegionChange::None | RegionChange::Ingest | RegionChange::OfflineCleanup(_) => {}
            RegionChange::Register(_) => {
                self.region_map.remove(&region_id);
                self.initializing_regions.remove(&region_id);
            }
            RegionChange::Close | RegionChange::Drop => {
                self.region_map
                    .insert(region_id, RegionEngineWithStatus::Ready(engine.clone()));
            }
            RegionChange::Catchup => {}
        }
    }

    async fn set_region_status_ready(
        &self,
        region_id: RegionId,
        engine: RegionEngineRef,
        region_change: RegionChange,
    ) -> Result<()> {
        let engine_type = engine.name();
        match region_change {
            RegionChange::None | RegionChange::Ingest | RegionChange::OfflineCleanup(_) => {}
            RegionChange::Register(attribute) => {
                info!(
                    "Region {region_id} is registered to engine {}",
                    attribute.engine()
                );
                self.region_map
                    .insert(region_id, RegionEngineWithStatus::Ready(engine.clone()));

                let register_result =
                    if matches!(attribute, RegionAttribute::Metric { physical: true }) {
                        // Registers the logical regions belong to the physical region (`region_id`).
                        self.register_logical_regions(&engine, region_id).await
                    } else {
                        Ok(())
                    };
                // Remove after logical regions are in region_map so a concurrent Drop cannot
                // observe both an absent region and no initializing regions.
                self.initializing_regions.remove(&region_id);
                register_result?;

                if matches!(
                    attribute,
                    RegionAttribute::Metric { physical: true } | RegionAttribute::Mito
                ) {
                    // We only send the `on_region_registered` event of the physical region.
                    self.event_listener.on_region_registered(region_id);
                }
            }
            RegionChange::Close | RegionChange::Drop => {
                info!("Region {region_id} is deregistered from engine {engine_type}");
                self.region_map
                    .remove(&region_id)
                    .map(|(id, engine)| engine.set_region_role(id, RegionRole::Follower));
                self.event_listener.on_region_deregistered(region_id);
            }
            RegionChange::Catchup => {
                if is_metric_engine(engine.name()) {
                    // Registers the logical regions belong to the physical region (`region_id`).
                    self.register_logical_regions(&engine, region_id).await?;
                }
            }
        }
        Ok(())
    }

    /// Returns the registered logical regions of the physical region. A ready one is marked
    /// deregistering and returned with its saved status, which a failure restores. A registering
    /// or deregistering one belongs to another request, which settles it on failure; a success
    /// deregisters it too, because the engine removes it with the physical region.
    fn prepare_logical_regions_for_deregistration(
        &self,
        engine: &RegionEngineRef,
        physical_region_id: RegionId,
    ) -> Vec<(RegionId, Option<RegionEngineWithStatus>)> {
        let Some(metric_engine) = engine.as_any().downcast_ref::<MetricEngine>() else {
            return Vec::new();
        };
        metric_engine
            .loaded_logical_regions(physical_region_id)
            .into_iter()
            .filter_map(|id| {
                let mut status = self.region_map.get_mut(&id)?;
                let claimed = matches!(*status, RegionEngineWithStatus::Ready(_)).then(|| {
                    std::mem::replace(
                        &mut *status,
                        RegionEngineWithStatus::Deregistering(engine.clone()),
                    )
                });
                Some((id, claimed))
            })
            .collect()
    }

    async fn register_logical_regions(
        &self,
        engine: &RegionEngineRef,
        physical_region_id: RegionId,
    ) -> Result<()> {
        let metric_engine =
            engine
                .as_any()
                .downcast_ref::<MetricEngine>()
                .context(UnexpectedSnafu {
                    violated: format!(
                        "expecting engine type '{}', actual '{}'",
                        METRIC_ENGINE_NAME,
                        engine.name(),
                    ),
                })?;

        let logical_regions = metric_engine
            .logical_regions(physical_region_id)
            .await
            .context(FindLogicalRegionsSnafu { physical_region_id })?;

        for region in &logical_regions {
            self.region_map
                .insert(*region, RegionEngineWithStatus::Ready(engine.clone()));
        }
        if !logical_regions.is_empty() {
            info!(
                physical_region_id = %physical_region_id,
                logical_region_count = logical_regions.len(),
                logical_regions = ?logical_regions,
                "Logical regions are registered"
            );
        }
        Ok(())
    }

    pub async fn handle_read(
        self: &Arc<Self>,
        request: QueryRequest,
        query_ctx: QueryContextRef,
    ) -> Result<SendableRecordBatchStream> {
        let live_analyze_metrics =
            query_ctx.explain_verbose() && query_ctx.live_analyze_metrics_enabled();
        let inner = self.clone();
        let mut stream = common_runtime::spawn_query(async move {
            inner.handle_read_inner(request, query_ctx).await
        })
        .await
        .context(RuntimeJoinSnafu {
            request_type: "read",
        })??;
        let schema = stream.schema();
        let output_ordering = stream.output_ordering().map(|ordering| ordering.to_vec());

        let (sender, receiver) = mpsc::channel(QUERY_RUNTIME_STREAM_BUFFER_SIZE);
        let metrics = QueryRuntimeStream::metrics_store();
        let producer_metrics = metrics.clone();

        let producer_handle = common_runtime::spawn_query(async move {
            if live_analyze_metrics {
                loop {
                    match time::timeout(FLIGHT_METRICS_HEARTBEAT_INTERVAL, stream.next()).await {
                        Ok(Some(batch)) => {
                            let batch_metrics = stream.metrics();
                            let watermark = batch_metrics.as_ref().and_then(|m| m.table_watermark);
                            *producer_metrics.write().unwrap() = batch_metrics;
                            if sender.send((batch, watermark)).await.is_err() {
                                return;
                            }
                        }
                        Ok(None) => break,
                        Err(_) => {
                            *producer_metrics.write().unwrap() = stream.metrics();
                        }
                    }
                }
            } else {
                while let Some(batch) = stream.next().await {
                    let batch_metrics = stream.metrics();
                    let watermark = batch_metrics.as_ref().and_then(|m| m.table_watermark);
                    *producer_metrics.write().unwrap() = batch_metrics;
                    if sender.send((batch, watermark)).await.is_err() {
                        break;
                    }
                }
            }
            *producer_metrics.write().unwrap() = stream.metrics();
        });

        Ok(Box::pin(
            QueryRuntimeStream::new(schema, receiver)
                .with_output_ordering(output_ordering)
                .with_metrics_store(metrics)
                .with_producer_handle(producer_handle),
        ))
    }

    async fn handle_read_inner(
        &self,
        request: QueryRequest,
        query_ctx: QueryContextRef,
    ) -> Result<SendableRecordBatchStream> {
        // TODO(ruihang): add metrics and set trace id

        let result = self
            .query_engine
            .execute(request.plan, query_ctx)
            .await
            .context(ExecuteLogicalPlanSnafu)?;

        match result.data {
            OutputData::AffectedRows(_) | OutputData::RecordBatches(_) => {
                UnsupportedOutputSnafu { expected: "stream" }.fail()
            }
            OutputData::Stream(stream) => Ok(stream),
        }
    }

    async fn stop(&self) -> Result<()> {
        // Calling async functions while iterating inside the Dashmap could easily cause the Rust
        // complains "higher-ranked lifetime error". Rust can't prove some future is legit.
        // Possible related issue: https://github.com/rust-lang/rust/issues/102211
        //
        // The workaround is to put the async functions in the `common_runtime::spawn_global`. Or like
        // it here, collect the values first then use later separately.

        let regions = self
            .region_map
            .iter()
            .map(|x| (*x.key(), x.value().clone()))
            .collect::<Vec<_>>();
        let num_regions = regions.len();

        let mut first_error = None;
        for (region_id, engine) in regions {
            let closed = engine
                .handle_request(
                    region_id,
                    RegionRequest::Close(RegionCloseRequest::default()),
                )
                .await;
            match closed {
                Ok(_) => debug!("Region {region_id} is closed"),
                Err(e) => {
                    // A close that failed may not have flushed writes that
                    // skipped the WAL, which nothing replays.
                    error!(e; "Failed to close region {region_id}; writes that skipped the WAL may be lost");
                    record_shutdown_error(
                        &mut first_error,
                        Err(e).context(HandleRegionRequestSnafu { region_id }),
                    );
                }
            }
        }
        self.region_map.clear();
        info!("closed {num_regions} regions");

        drop(self.mito_engine.write().unwrap().take());
        let engines = self.engines.write().unwrap().drain().collect::<Vec<_>>();
        for (engine_name, engine) in engines {
            let result = engine
                .stop()
                .await
                .context(StopRegionEngineSnafu { name: &engine_name });
            if result.is_ok() {
                info!("Region engine {engine_name} is stopped");
            }
            record_shutdown_error(&mut first_error, result);
        }

        first_error.map_or(Ok(()), Err)
    }
}

#[derive(Debug, Clone, Copy)]
enum RegionChange {
    None,
    Register(RegionAttribute),
    OfflineCleanup(RegionAttribute),
    Close,
    Drop,
    Catchup,
    Ingest,
}

fn is_metric_engine(engine: &str) -> bool {
    engine == METRIC_ENGINE_NAME
}

/// Records failed open attempts without using arbitrary engine names as metric labels.
fn record_region_open_failures(engine: &str, status_code: StatusCode, count: usize) {
    let engine = match engine {
        MITO_ENGINE_NAME | METRIC_ENGINE_NAME | FILE_ENGINE_NAME | RELATIONAL_ENGINE_NAME => engine,
        _ => "unknown",
    };
    crate::metrics::REGION_OPEN_FAILURES_TOTAL
        .with_label_values(&[engine, status_code.as_ref()])
        .inc_by(count as u64);
}

/// Awaits an ingest task without treating a join failure as an entry-level write result.
async fn join_ingest_task<T>(task: JoinHandle<T>, request_type: &'static str) -> Result<T> {
    task.await
        .inspect_err(|error| {
            let reason = if error.is_panic() {
                "panic"
            } else {
                "cancelled"
            };
            crate::metrics::INGEST_TASK_FAILURES_TOTAL
                .with_label_values(&[request_type, reason])
                .inc();
        })
        .context(RuntimeJoinSnafu { request_type })
}

/// Records the result of `count` ingest requests answered by one response: the rows they
/// changed, or their failures.
fn record_ingest_result(request_type: &str, count: usize, result: &Result<RegionResponse>) {
    match result {
        Ok(response) => crate::metrics::REGION_CHANGED_ROW_COUNT
            .with_label_values(&[request_type])
            .inc_by(response.affected_rows as u64),
        Err(err) => crate::metrics::REGION_SERVER_INSERT_FAIL_COUNT
            .with_label_values(&[request_type, err.status_code().as_ref()])
            .inc_by(count as u64),
    }
}

fn parse_region_attribute(
    engine: &str,
    options: &HashMap<String, String>,
) -> Result<RegionAttribute> {
    match engine {
        MITO_ENGINE_NAME => Ok(RegionAttribute::Mito),
        METRIC_ENGINE_NAME => {
            let physical = !options.contains_key(LOGICAL_TABLE_METADATA_KEY);

            Ok(RegionAttribute::Metric { physical })
        }
        FILE_ENGINE_NAME => Ok(RegionAttribute::File),
        RELATIONAL_ENGINE_NAME => Ok(RegionAttribute::Relational),
        _ => error::UnexpectedSnafu {
            violated: format!("Unknown engine: {}", engine),
        }
        .fail(),
    }
}

#[derive(Debug, Clone, Copy)]
enum RegionAttribute {
    Mito,
    Metric { physical: bool },
    File,
    Relational,
}

impl RegionAttribute {
    fn engine(&self) -> &'static str {
        match self {
            RegionAttribute::Mito => MITO_ENGINE_NAME,
            RegionAttribute::Metric { .. } => METRIC_ENGINE_NAME,
            RegionAttribute::File => FILE_ENGINE_NAME,
            RegionAttribute::Relational => RELATIONAL_ENGINE_NAME,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::HashMap;
    use std::sync::Arc;

    use api::v1::region::region_server::Region;
    use api::v1::region::{InsertRequest, InsertRequests};
    use api::v1::{PartitionExprVersion, Rows, SemanticType};
    use common_error::ext::{ErrorExt, RetryHint};
    use common_recordbatch::RecordBatches;
    use common_recordbatch::adapter::{RecordBatchMetrics, RegionWatermarkEntry};
    use common_telemetry::tracing::instrument::WithSubscriber;
    use common_telemetry::tracing_subscriber;
    use common_wal::config::object_store::{FIXED_DIRECTORY_GENERATION, ObjectStoreWalConfig};
    use common_wal::options::{ObjectStoreWalOptions, WAL_OPTIONS_KEY, WalOptions};
    use datatypes::prelude::{ConcreteDataType, VectorRef};
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::Int32Vector;
    use futures_util::StreamExt;
    use log_store::ObjectStoreLogStore;
    use mito2::config::MitoConfig;
    use mito2::manifest::action::{RegionMetaAction, RegionMetaActionList};
    use mito2::sst::location::region_dir_from_table_dir;
    use mito2::test_util::{
        CreateRequestBuilder, TestEnv, build_rows, encode_delta, pending_tails_edit, publish_delta,
        rows_schema, tail,
    };
    use object_store::ObjectStore;
    use object_store::services::Memory;
    use query::options::FLOW_RETURN_REGION_SEQ;
    use servers_api::grpc::region_server::RegionServerRequestHandler;
    use store_api::metadata::{ColumnMetadata, RegionMetadata, RegionMetadataBuilder};
    use store_api::region_engine::RegionEngine;
    use store_api::region_request::{
        EnterStagingRequest, PathType, RegionCleanUpRequest, RegionCompactRequest,
        RegionCreateRequest, RegionDeleteRequest, RegionDropRequest, RegionOpenRequest,
        RegionPutRequest, RegionTruncateRequest, StagingPartitionDirective,
    };
    use store_api::storage::RegionId;
    use tokio::sync::Notify;

    use super::*;
    use crate::tests::{MockRegionEngine, mock_region_server};

    fn capture_write_logs() -> (tracing::Dispatch, mpsc::UnboundedReceiver<String>) {
        struct LogWriter(mpsc::UnboundedSender<String>);

        impl std::io::Write for LogWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                let _ = self.0.send(String::from_utf8_lossy(bytes).into_owned());
                Ok(bytes.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let (tx, rx) = mpsc::unbounded_channel();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(move || LogWriter(tx.clone()))
            .finish();
        (tracing::Dispatch::new(subscriber), rx)
    }

    #[test]
    fn test_is_ingest_request() {
        let rows = || Rows {
            schema: Vec::new(),
            rows: Vec::new(),
        };

        assert!(RegionServerInner::is_ingest_request(&RegionRequest::Put(
            RegionPutRequest {
                skip_wal: false,
                rows: rows(),
                hint: None,
                partition_expr_version: None,
            },
        )));
        assert!(RegionServerInner::is_ingest_request(
            &RegionRequest::Delete(RegionDeleteRequest {
                rows: rows(),
                hint: None,
                partition_expr_version: None,
            },)
        ));
        assert!(!RegionServerInner::is_ingest_request(
            &RegionRequest::Compact(RegionCompactRequest::default()),
        ));
    }

    fn single_value_stream() -> SendableRecordBatchStream {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "v",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let values: VectorRef = Arc::new(Int32Vector::from_slice([1]));
        let batch = RecordBatch::new(schema.clone(), vec![values]).unwrap();
        RecordBatches::try_new(schema, vec![batch])
            .unwrap()
            .as_stream()
    }

    #[tokio::test]
    async fn test_sketch_request_checks_region_leadership_and_capability() {
        use common_time::Timestamp;
        use store_api::sketch::{ColumnSketchQuery, SketchQuery, SketchRequest, SketchTimeRange};

        let server = mock_region_server();
        let region_id = RegionId::new(1, 1);
        let request = SketchRequest {
            time_range: SketchTimeRange {
                start: Timestamp::new_millisecond(0),
                end: Timestamp::new_millisecond(1),
            },
            items: vec![ColumnSketchQuery {
                column_name: "v".into(),
                op: SketchQuery::DistinctCount,
            }],
            sampling: None,
        }
        .into_proto(region_id)
        .unwrap();
        assert!(matches!(
            server.handle_sketch_request(request.clone()).await,
            Err(error::Error::RegionNotFound { .. })
        ));
        let mut env = TestEnv::with_prefix("logical-region-sketch").await;
        let (metric_server, _, inserts) = metric_batch_test_regions(&mut env).await;
        let logical_request = api::v1::region::SketchRequest {
            region_id: inserts[0].region_id,
            ..request.clone()
        };
        let error = metric_server
            .handle_sketch_request(logical_request)
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), StatusCode::Unsupported);
        assert_eq!(
            error.retry_hint(),
            common_error::ext::RetryHint::NonRetryable
        );

        for confirmed in [false, true] {
            let (engine, _receiver) =
                MockRegionEngine::with_custom_apply_fn("no-sketch", |engine| {
                    engine.mock_confirmed_leader = Some(confirmed);
                });
            server.register_test_region(region_id, engine);
            let error = server
                .handle_sketch_request(request.clone())
                .await
                .unwrap_err();
            if confirmed {
                assert!(matches!(
                    error,
                    error::Error::SketchReaderUnavailable { .. }
                ));
            } else {
                assert!(matches!(error, error::Error::RegionNotReady { .. }));
            }
        }
    }

    #[tokio::test]
    async fn test_region_watermark_stream_only_sets_terminal_metrics() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "v",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let values: VectorRef = Arc::new(Int32Vector::from_slice([1, 2]));
        let batch = RecordBatch::new(schema.clone(), vec![values]).unwrap();
        let stream = RecordBatches::try_new(schema, vec![batch])
            .unwrap()
            .as_stream();

        let region_id = RegionId::new(42, 7);
        let wrapped = RegionWatermarkStream::new(stream, region_id, 99);
        let mut pinned = Box::pin(wrapped);

        assert!(pinned.as_ref().get_ref().metrics().is_none());
        while pinned.next().await.is_some() {}

        let metrics = pinned.as_ref().get_ref().metrics().unwrap();
        assert_eq!(
            metrics.region_watermarks,
            vec![RegionWatermarkEntry {
                region_id: region_id.as_u64(),
                watermark: Some(99),
            }]
        );
    }

    #[test]
    fn test_region_watermark_stream_preserves_unproved_watermark() {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "v",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let values: VectorRef = Arc::new(Int32Vector::from_slice([1]));
        let batch = RecordBatch::new(schema.clone(), vec![values]).unwrap();
        let stream = RecordBatches::try_new(schema, vec![batch])
            .unwrap()
            .as_stream();

        let region_id = RegionId::new(42, 7);
        let wrapped = RegionWatermarkStream::new(stream, region_id, 99);
        let metrics = RecordBatchMetrics {
            region_watermarks: vec![RegionWatermarkEntry {
                region_id: region_id.as_u64(),
                watermark: None,
            }],
            ..Default::default()
        };

        let merged = wrapped.merged_metrics(metrics);
        assert_eq!(
            merged.region_watermarks,
            vec![RegionWatermarkEntry {
                region_id: region_id.as_u64(),
                watermark: None,
            }]
        );
    }

    #[tokio::test]
    async fn test_wrap_flow_region_watermark_stream_adds_terminal_metrics() {
        let region_id = RegionId::new(42, 7);
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .extensions(HashMap::from([(
                    FLOW_RETURN_REGION_SEQ.to_string(),
                    "true".to_string(),
                )]))
                .build(),
        );
        query_ctx.set_snapshot(region_id.as_u64(), 99);

        let wrapped =
            wrap_flow_region_watermark_stream(single_value_stream(), region_id, &query_ctx);
        let mut pinned = Box::pin(wrapped);
        while pinned.next().await.is_some() {}

        let metrics = pinned.as_ref().get_ref().metrics().unwrap();
        assert_eq!(
            metrics.region_watermarks,
            vec![RegionWatermarkEntry {
                region_id: region_id.as_u64(),
                watermark: Some(99),
            }]
        );
    }

    #[tokio::test]
    async fn test_wrap_flow_region_watermark_stream_skips_without_extension() {
        let region_id = RegionId::new(42, 7);
        let query_ctx = Arc::new(QueryContextBuilder::default().build());
        query_ctx.set_snapshot(region_id.as_u64(), 99);

        let wrapped =
            wrap_flow_region_watermark_stream(single_value_stream(), region_id, &query_ctx);
        let mut pinned = Box::pin(wrapped);
        while pinned.next().await.is_some() {}

        assert!(pinned.as_ref().get_ref().metrics().is_none());
    }

    #[tokio::test]
    async fn test_wrap_flow_region_watermark_stream_skips_without_snapshot() {
        let region_id = RegionId::new(42, 7);
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .extensions(HashMap::from([(
                    FLOW_RETURN_REGION_SEQ.to_string(),
                    "true".to_string(),
                )]))
                .build(),
        );

        let wrapped =
            wrap_flow_region_watermark_stream(single_value_stream(), region_id, &query_ctx);
        let mut pinned = Box::pin(wrapped);
        while pinned.next().await.is_some() {}

        assert!(pinned.as_ref().get_ref().metrics().is_none());
    }

    #[tokio::test]
    async fn test_offline_cleanup_does_not_register_region() {
        let mut mock_region_server = mock_region_server();
        let (engine, mut receiver) = MockRegionEngine::new(MITO_ENGINE_NAME);
        mock_region_server.register_engine(engine);

        let region_id = RegionId::new(1, 1);
        let response = mock_region_server
            .handle_request(
                region_id,
                RegionRequest::CleanUp(RegionCleanUpRequest {
                    engine: MITO_ENGINE_NAME.to_string(),
                    table_dir: String::new(),
                    path_type: PathType::Bare,
                    options: HashMap::new(),
                }),
            )
            .await
            .unwrap();

        assert_eq!(response.affected_rows, 0);
        let (handled_region_id, handled_request) = receiver.try_recv().unwrap();
        assert_eq!(handled_region_id, region_id);
        assert_matches!(handled_request, RegionRequest::CleanUp(_));
        assert!(
            mock_region_server
                .inner
                .region_map
                .get(&region_id)
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_offline_cleanup_rejects_registered_region() {
        let mut mock_region_server = mock_region_server();
        let (engine, mut receiver) = MockRegionEngine::new(MITO_ENGINE_NAME);
        mock_region_server.register_engine(engine.clone());

        let region_id = RegionId::new(1, 1);
        mock_region_server
            .inner
            .region_map
            .insert(region_id, RegionEngineWithStatus::Ready(engine));

        let err = mock_region_server
            .handle_request(
                region_id,
                RegionRequest::CleanUp(RegionCleanUpRequest {
                    engine: MITO_ENGINE_NAME.to_string(),
                    table_dir: String::new(),
                    path_type: PathType::Bare,
                    options: HashMap::new(),
                }),
            )
            .await
            .unwrap_err();

        assert_eq!(err.status_code(), StatusCode::RegionBusy);
        assert!(receiver.try_recv().is_err());
        assert!(matches!(
            mock_region_server
                .inner
                .region_map
                .get(&region_id)
                .unwrap()
                .clone(),
            RegionEngineWithStatus::Ready(_)
        ));
    }

    #[tokio::test]
    async fn test_background_region_initialization() {
        let server = mock_region_server();
        let queued = RegionId::new(1, 1);
        let opening = RegionId::new(1, 2);
        assert!(!server.has_initializing_regions());
        let guard = server.track_region_initialization([queued, opening]);
        assert!(server.has_initializing_regions());
        let (mut engine, _receiver) = MockRegionEngine::new(MITO_ENGINE_NAME);
        Arc::get_mut(&mut engine).unwrap().mock_role = Some(None);
        let engine: RegionEngineRef = engine;
        server
            .inner
            .region_map
            .insert(opening, RegionEngineWithStatus::Registering(engine.clone()));
        let mut regions = server.opening_regions();
        regions.sort_unstable();
        assert_eq!(regions, vec![queued, opening]);

        server.inner.unset_region_status(
            opening,
            &engine,
            RegionChange::Register(RegionAttribute::Mito),
        );
        assert_eq!(server.opening_regions(), vec![queued]);

        // An engine may report a role before the whole open batch returns.
        let (serving_engine, _receiver) = MockRegionEngine::new(MITO_ENGINE_NAME);
        for status in [
            RegionEngineWithStatus::Registering(serving_engine.clone()),
            RegionEngineWithStatus::Ready(serving_engine.clone()),
        ] {
            server.inner.region_map.insert(queued, status);
            assert!(server.opening_regions().is_empty());
            assert!(server.inner.initializing_regions.regions.contains(&queued));
            assert!(server.has_initializing_regions());
        }
        server
            .inner
            .set_region_status_ready(
                queued,
                serving_engine,
                RegionChange::Register(RegionAttribute::Mito),
            )
            .await
            .unwrap();
        assert!(!server.inner.initializing_regions.regions.contains(&queued));
        assert!(server.opening_regions().is_empty());
        assert!(!server.has_initializing_regions());

        // Keep one unfinished request to verify guard cleanup.
        server.inner.initializing_regions.insert(opening);
        assert_eq!(server.opening_regions(), vec![opening]);
        assert!(server.has_initializing_regions());
        drop(guard);
        assert!(server.opening_regions().is_empty());
        assert!(!server.has_initializing_regions());
    }

    #[tokio::test]
    async fn test_region_registering() {
        common_telemetry::init_default_ut_logging();

        let mut mock_region_server = mock_region_server();
        let (engine, _receiver) = MockRegionEngine::new(MITO_ENGINE_NAME);
        let engine_name = engine.name();
        mock_region_server.register_engine(engine.clone());
        let region_id = RegionId::new(1, 1);
        let builder = CreateRequestBuilder::new();
        let create_req = builder.build();
        // Tries to create/open a registering region.
        mock_region_server.inner.region_map.insert(
            region_id,
            RegionEngineWithStatus::Registering(engine.clone()),
        );
        let response = mock_region_server
            .handle_request(region_id, RegionRequest::Create(create_req))
            .await
            .unwrap();
        assert_eq!(response.affected_rows, 0);
        let status = mock_region_server
            .inner
            .region_map
            .get(&region_id)
            .unwrap()
            .clone();
        assert!(matches!(status, RegionEngineWithStatus::Ready(_)));

        mock_region_server.inner.region_map.insert(
            region_id,
            RegionEngineWithStatus::Registering(engine.clone()),
        );
        let response = mock_region_server
            .handle_request(
                region_id,
                RegionRequest::Open(RegionOpenRequest {
                    engine: engine_name.to_string(),
                    table_dir: String::new(),
                    path_type: PathType::Bare,
                    options: Default::default(),
                    skip_wal_replay: false,
                    checkpoint: None,
                    requirements: Default::default(),
                }),
            )
            .await
            .unwrap();
        assert_eq!(response.affected_rows, 0);
        let status = mock_region_server
            .inner
            .region_map
            .get(&region_id)
            .unwrap()
            .clone();
        assert!(matches!(status, RegionEngineWithStatus::Ready(_)));
    }

    #[tokio::test]
    async fn test_region_deregistering() {
        common_telemetry::init_default_ut_logging();

        let mut mock_region_server = mock_region_server();
        let (engine, _receiver) = MockRegionEngine::new(MITO_ENGINE_NAME);

        mock_region_server.register_engine(engine.clone());

        let region_id = RegionId::new(1, 1);

        mock_region_server.inner.region_map.insert(
            region_id,
            RegionEngineWithStatus::Deregistering(engine.clone()),
        );

        let err = mock_region_server
            .handle_request(
                region_id,
                RegionRequest::Drop(RegionDropRequest {
                    fast_path: false,
                    force: false,
                    partial_drop: false,
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::RegionBusy);

        let status = mock_region_server
            .inner
            .region_map
            .get(&region_id)
            .unwrap()
            .clone();
        assert!(matches!(status, RegionEngineWithStatus::Deregistering(_)));

        mock_region_server.inner.region_map.insert(
            region_id,
            RegionEngineWithStatus::Deregistering(engine.clone()),
        );

        let response = mock_region_server
            .handle_request(
                region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
            .unwrap();
        assert_eq!(response.affected_rows, 0);

        let status = mock_region_server
            .inner
            .region_map
            .get(&region_id)
            .unwrap()
            .clone();
        assert!(matches!(status, RegionEngineWithStatus::Deregistering(_)));
    }

    #[tokio::test]
    async fn test_region_not_ready() {
        common_telemetry::init_default_ut_logging();

        let mut mock_region_server = mock_region_server();
        let (engine, _receiver) = MockRegionEngine::new(MITO_ENGINE_NAME);

        mock_region_server.register_engine(engine.clone());

        let region_id = RegionId::new(1, 1);

        // Tries to drop/close a registering region.
        mock_region_server.inner.region_map.insert(
            region_id,
            RegionEngineWithStatus::Registering(engine.clone()),
        );

        let err = mock_region_server
            .handle_request(
                region_id,
                RegionRequest::Truncate(RegionTruncateRequest::All),
            )
            .await
            .unwrap_err();

        assert_eq!(err.status_code(), StatusCode::RegionNotReady);
    }

    #[test]
    fn test_batch_write_summary_uses_first_input_failure() {
        let first = error::RegionNotFoundSnafu {
            region_id: RegionId::new(1, 0),
        }
        .build();
        let expected = format!("2 region requests failed; entry 0: {}", first.output_msg());
        let later = error::RegionBusySnafu {
            region_id: RegionId::new(1, 1),
        }
        .build();
        let response = encode_batch_write_response(BatchRegionResponse {
            affected_rows: 0,
            extensions: HashMap::new(),
            failures: vec![(1, later), (0, first)],
        });
        let status = response.header.unwrap().status.unwrap();
        assert_eq!(status.status_code, StatusCode::PartialFailure as u32);
        assert_eq!(status.err_msg, expected);
        assert_eq!(response.failures[0].request_index, 1);
        assert_eq!(response.failures[1].request_index, 0);
    }

    #[tokio::test]
    async fn test_write_failure_response_compatibility() {
        let server = mock_region_server();
        let missing = RegionId::new(1, 1);
        let registering = RegionId::new(1, 2);
        let (engine, _receiver) = MockRegionEngine::new(MITO_ENGINE_NAME);
        server
            .inner
            .region_map
            .insert(registering, RegionEngineWithStatus::Registering(engine));
        for (region_id, code) in [
            (missing, StatusCode::RegionNotFound),
            (registering, StatusCode::RegionNotReady),
        ] {
            for delete in [false, true] {
                for accept_partial in [false, true] {
                    // A preceding empty entry must still count toward the original envelope size.
                    for with_empty_entry in [false, true] {
                        let rows = Some(Rows {
                            schema: Vec::new(),
                            rows: Vec::new(),
                        });
                        let body = if delete {
                            let request = api::v1::region::DeleteRequest {
                                region_id: region_id.as_u64(),
                                rows,
                                ..Default::default()
                            };
                            region_request::Body::Deletes(api::v1::region::DeleteRequests {
                                requests: if with_empty_entry {
                                    vec![Default::default(), request]
                                } else {
                                    vec![request]
                                },
                            })
                        } else {
                            let request = InsertRequest {
                                region_id: region_id.as_u64(),
                                rows,
                                ..Default::default()
                            };
                            region_request::Body::Inserts(InsertRequests {
                                requests: if with_empty_entry {
                                    vec![Default::default(), request]
                                } else {
                                    vec![request]
                                },
                            })
                        };
                        let mut header = api::v1::region::RegionRequestHeader::default();
                        if accept_partial {
                            header
                                .query_context
                                .get_or_insert_with(Default::default)
                                .extensions
                                .insert(
                                    api::region::ACCEPT_PARTIAL_RESULT.to_string(),
                                    "true".to_string(),
                                );
                        }
                        let result = server
                            .handle_region_request(RegionRequestV1 {
                                header: Some(header),
                                body: Some(body),
                            })
                            .await;
                        if accept_partial && with_empty_entry {
                            let response = result.unwrap();
                            assert_eq!(
                                StatusCode::PartialFailure as u32,
                                response.header.unwrap().status.unwrap().status_code
                            );
                            assert_eq!(1, response.failures.len());
                            assert_eq!(1, response.failures[0].request_index);
                            let status = response.failures[0].status.as_ref().unwrap();
                            assert_eq!(code as u32, status.status_code);
                            assert_eq!(
                                RetryHint::RetryAfterRouteRefresh.as_str(),
                                status.retry_hint
                            );
                        } else {
                            let status: tonic::Status = result.unwrap_err().into();
                            assert_eq!(
                                common_error::status_code::status_to_tonic_code(code),
                                status.code()
                            );
                            assert_eq!(
                                (code as u32).to_string(),
                                status
                                    .metadata()
                                    .get(common_error::GREPTIME_DB_HEADER_ERROR_CODE)
                                    .unwrap()
                                    .to_str()
                                    .unwrap()
                            );
                            assert_eq!(
                                RetryHint::RetryAfterRouteRefresh.as_str(),
                                status
                                    .metadata()
                                    .get(common_error::GREPTIME_DB_HEADER_ERROR_RETRY_HINT)
                                    .unwrap()
                                    .to_str()
                                    .unwrap()
                            );
                        }
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn test_legacy_batch_returns_first_input_error() {
        let server = mock_region_server();
        let first = RegionId::new(1, 1);
        let second = RegionId::new(1, 2);
        let (engine, _receiver) = MockRegionEngine::with_custom_apply_fn("mock", |engine| {
            engine.handle_request_delay = Some(Duration::from_millis(10));
            engine.handle_request_mock_fn = Some(Box::new(|region_id, _| {
                error::RegionBusySnafu { region_id }.fail()
            }));
        });
        server.register_test_region(first, engine);
        let requests = [first, second]
            .map(|region_id| InsertRequest {
                region_id: region_id.as_u64(),
                rows: Some(Rows::default()),
                ..Default::default()
            })
            .to_vec();
        let error = server
            .handle_region_request(RegionRequestV1 {
                header: Some(Default::default()),
                body: Some(region_request::Body::Inserts(InsertRequests { requests })),
            })
            .await
            .unwrap_err();
        assert_eq!(StatusCode::RegionBusy, error.status_code());
        assert_eq!(RetryHint::Retryable, error.retry_hint());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_whole_write_failure_logs_survive_rpc_cancellation() {
        struct PausedWrite {
            server: RegionServer,
            dispatch: tracing::Dispatch,
            started: Notify,
            resume: Notify,
            finished: Notify,
        }

        #[async_trait]
        impl RegionServerHandler for PausedWrite {
            async fn handle(
                &self,
                request: region_request::Body,
            ) -> ServerResult<RegionResponseV1> {
                self.started.notify_one();
                self.resume.notified().await;
                let response = self
                    .server
                    .handle(request)
                    .with_subscriber(self.dispatch.clone())
                    .await;
                self.finished.notify_one();
                response
            }
        }

        const CAUSE: &str = "injected region write failure";
        let region_id = RegionId::new(1, 1);
        let server = mock_region_server();
        let (engine, _receiver) = MockRegionEngine::with_mock_fn(
            "mock",
            Box::new(|_, _| {
                UnexpectedSnafu {
                    violated: CAUSE.to_string(),
                }
                .fail()
            }),
        );
        server.register_test_region(region_id, engine);
        let request = RegionRequestV1 {
            header: Some(Default::default()),
            body: Some(region_request::Body::Inserts(InsertRequests {
                requests: vec![
                    InsertRequest::default(),
                    InsertRequest {
                        region_id: region_id.as_u64(),
                        rows: Some(Rows::default()),
                        ..Default::default()
                    },
                ],
            })),
        };

        timeout(Duration::from_secs(10), async {
            for cancelled in [false, true] {
                let (dispatch, mut logs) = capture_write_logs();
                let _subscriber = tracing::dispatcher::set_default(&dispatch);
                let write = Arc::new(PausedWrite {
                    server: server.clone(),
                    dispatch: dispatch.clone(),
                    started: Notify::new(),
                    resume: Notify::new(),
                    finished: Notify::new(),
                });
                let bridge = RegionServerRequestHandler::new(
                    write.clone(),
                    common_runtime::global_runtime(),
                );
                let mut rpc = Box::pin(Region::handle(&bridge, Request::new(request.clone())));
                tokio::select! {
                    _ = write.started.notified() => {},
                    response = &mut rpc => panic!("write returned before resuming: {response:?}"),
                }
                if cancelled {
                    drop(rpc);
                    // Wait for the cancellation branch to win before allowing the write to fail.
                    while !logs.recv().await.unwrap().contains("cancelled by client") {}
                    write.resume.notify_one();
                    write.finished.notified().await;
                } else {
                    write.resume.notify_one();
                    assert_eq!(rpc.await.unwrap_err().code(), tonic::Code::Internal);
                }

                let failure_logs = std::iter::from_fn(|| logs.try_recv().ok())
                    .filter(|log| log.contains(CAUSE))
                    .collect::<Vec<_>>();
                let debug_count = failure_logs
                    .iter()
                    .filter(|log| log.contains("DEBUG ") && log.contains("request_index=1"))
                    .count();
                let error_count = failure_logs
                    .iter()
                    .filter(|log| log.contains("ERROR "))
                    .count();
                assert_eq!(
                    (debug_count, error_count),
                    (1, usize::from(!cancelled)),
                    "{failure_logs:?}"
                );
            }
        })
        .await
        .expect("region write or cancellation did not complete");
    }

    #[tokio::test]
    async fn test_region_request_failed() {
        common_telemetry::init_default_ut_logging();

        let mut mock_region_server = mock_region_server();
        let (engine, _receiver) = MockRegionEngine::with_mock_fn(
            MITO_ENGINE_NAME,
            Box::new(|_region_id, _request| {
                error::UnexpectedSnafu {
                    violated: "test".to_string(),
                }
                .fail()
            }),
        );

        mock_region_server.register_engine(engine.clone());

        let region_id = RegionId::new(1, 1);
        let builder = CreateRequestBuilder::new();
        let create_req = builder.build();
        mock_region_server
            .handle_request(region_id, RegionRequest::Create(create_req))
            .await
            .unwrap_err();

        assert!(!mock_region_server.inner.region_map.contains_key(&region_id));

        mock_region_server
            .inner
            .region_map
            .insert(region_id, RegionEngineWithStatus::Ready(engine.clone()));

        mock_region_server
            .handle_request(
                region_id,
                RegionRequest::Drop(RegionDropRequest {
                    fast_path: false,
                    force: false,
                    partial_drop: false,
                }),
            )
            .await
            .unwrap_err();

        assert!(mock_region_server.inner.region_map.contains_key(&region_id));

        let insert = api::v1::region::InsertRequest {
            region_id: region_id.as_u64(),
            rows: Some(Rows {
                schema: Vec::new(),
                rows: Vec::new(),
            }),
            ..Default::default()
        };
        let success_region = RegionId::new(1, 2);
        let (success_engine, _receiver) =
            MockRegionEngine::with_custom_apply_fn("mock", |engine| {
                engine.handle_request_delay = Some(std::time::Duration::from_millis(10));
                engine.handle_request_mock_fn = Some(Box::new(|_, _| Ok(5)));
            });
        mock_region_server.register_test_region(success_region, success_engine);
        let successful_insert = api::v1::region::InsertRequest {
            region_id: success_region.as_u64(),
            ..insert.clone()
        };
        let (dispatch, mut logs) = capture_write_logs();
        let response = mock_region_server
            .handle_region_request(RegionRequestV1 {
                header: Some(api::v1::region::RegionRequestHeader {
                    query_context: Some(api::v1::QueryContext {
                        extensions: HashMap::from([(
                            api::region::ACCEPT_PARTIAL_RESULT.to_string(),
                            "true".to_string(),
                        )]),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                body: Some(region_request::Body::Inserts(InsertRequests {
                    requests: vec![
                        Default::default(),
                        insert.clone(),
                        successful_insert,
                        insert,
                    ],
                })),
            })
            .with_subscriber(dispatch)
            .await
            .unwrap();
        assert_eq!(response.affected_rows, 5);
        assert_eq!(
            response
                .header
                .as_ref()
                .unwrap()
                .status
                .as_ref()
                .unwrap()
                .status_code,
            StatusCode::PartialFailure as u32
        );
        assert_eq!(
            response
                .failures
                .iter()
                .map(|error| error.request_index)
                .collect::<Vec<_>>(),
            vec![1, 3]
        );
        assert!(
            response
                .failures
                .iter()
                .all(|error| error.status.as_ref().is_some_and(|status| {
                    status.status_code == StatusCode::Unexpected as u32
                        && status.retry_hint == RetryHint::NonRetryable.as_str()
                }))
        );
        // These failures came from two independent writes to the same region.
        let error_count = std::iter::from_fn(|| logs.try_recv().ok())
            .filter(|log| log.contains("ERROR ") && log.contains("request_indices="))
            .count();
        assert_eq!(error_count, 2);
    }

    /// A region that fails to close is reported in the result of the stop,
    /// which still closes the other regions.
    #[tokio::test]
    async fn test_stop_reports_a_region_that_failed_to_close() {
        common_telemetry::init_default_ut_logging();

        let mut mock_region_server = mock_region_server();
        let failing = RegionId::new(1, 1);
        let closing = RegionId::new(1, 2);
        let closed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (engine, _receiver) = MockRegionEngine::with_mock_fn(MITO_ENGINE_NAME, {
            let closed = closed.clone();
            Box::new(move |region_id, request| {
                if matches!(request, RegionRequest::Close(_)) {
                    closed.lock().unwrap().push(region_id);
                    if region_id == failing {
                        return error::UnexpectedSnafu {
                            violated: "close failed".to_string(),
                        }
                        .fail();
                    }
                }
                Ok(0)
            })
        });
        mock_region_server.register_engine(engine.clone());
        for region_id in [failing, closing] {
            mock_region_server
                .inner
                .region_map
                .insert(region_id, RegionEngineWithStatus::Ready(engine.clone()));
        }

        let err = mock_region_server.stop().await.unwrap_err();

        assert_matches!(err, error::Error::HandleRegionRequest { region_id, .. } if region_id == failing);
        let mut closed = closed.lock().unwrap().clone();
        closed.sort();
        assert_eq!(vec![failing, closing], closed);
    }

    #[tokio::test]
    async fn test_batch_open_region_ignore_nonexistent_regions() {
        common_telemetry::init_default_ut_logging();
        let mut mock_region_server = mock_region_server();
        let (engine, _receiver) = MockRegionEngine::with_mock_fn(
            MITO_ENGINE_NAME,
            Box::new(|region_id, _request| {
                if region_id == RegionId::new(1, 1) {
                    error::RegionNotFoundSnafu { region_id }.fail()
                } else {
                    Ok(0)
                }
            }),
        );
        mock_region_server.register_engine(engine.clone());

        let region_ids = mock_region_server
            .handle_batch_open_requests(
                8,
                vec![
                    (
                        RegionId::new(1, 1),
                        RegionOpenRequest {
                            engine: MITO_ENGINE_NAME.to_string(),
                            table_dir: String::new(),
                            path_type: PathType::Bare,
                            options: Default::default(),
                            skip_wal_replay: false,
                            checkpoint: None,
                            requirements: Default::default(),
                        },
                    ),
                    (
                        RegionId::new(1, 2),
                        RegionOpenRequest {
                            engine: MITO_ENGINE_NAME.to_string(),
                            table_dir: String::new(),
                            path_type: PathType::Bare,
                            options: Default::default(),
                            skip_wal_replay: false,
                            checkpoint: None,
                            requirements: Default::default(),
                        },
                    ),
                ],
                true,
            )
            .await
            .unwrap();
        assert_eq!(region_ids, vec![RegionId::new(1, 2)]);

        let err = mock_region_server
            .handle_batch_open_requests(
                8,
                vec![
                    (
                        RegionId::new(1, 1),
                        RegionOpenRequest {
                            engine: MITO_ENGINE_NAME.to_string(),
                            table_dir: String::new(),
                            path_type: PathType::Bare,
                            options: Default::default(),
                            skip_wal_replay: false,
                            checkpoint: None,
                            requirements: Default::default(),
                        },
                    ),
                    (
                        RegionId::new(1, 2),
                        RegionOpenRequest {
                            engine: MITO_ENGINE_NAME.to_string(),
                            table_dir: String::new(),
                            path_type: PathType::Bare,
                            options: Default::default(),
                            skip_wal_replay: false,
                            checkpoint: None,
                            requirements: Default::default(),
                        },
                    ),
                ],
                false,
            )
            .await
            .unwrap_err();
        assert_matches!(&err, error::Error::HandleBatchOpenRequest { .. });
        assert_eq!(err.status_code(), StatusCode::RegionNotFound);
        assert_eq!(err.retry_hint(), RetryHint::RetryAfterRouteRefresh);
    }

    struct CurrentEngineTest {
        region_id: RegionId,
        current_region_status: Option<RegionEngineWithStatus>,
        region_change: RegionChange,
        assert: Box<dyn FnOnce(Result<CurrentEngine>)>,
    }

    #[tokio::test]
    async fn test_current_engine() {
        common_telemetry::init_default_ut_logging();

        let mut mock_region_server = mock_region_server();
        let (engine, _) = MockRegionEngine::new(MITO_ENGINE_NAME);
        mock_region_server.register_engine(engine.clone());

        let region_id = RegionId::new(1024, 1);
        let tests = vec![
            // RegionChange::None
            CurrentEngineTest {
                region_id,
                current_region_status: None,
                region_change: RegionChange::None,
                assert: Box::new(|result| {
                    let err = result.unwrap_err();
                    assert_eq!(err.status_code(), StatusCode::RegionNotFound);
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: Some(RegionEngineWithStatus::Ready(engine.clone())),
                region_change: RegionChange::None,
                assert: Box::new(|result| {
                    let current_engine = result.unwrap();
                    assert_matches!(current_engine, CurrentEngine::Engine(_));
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: Some(RegionEngineWithStatus::Registering(engine.clone())),
                region_change: RegionChange::None,
                assert: Box::new(|result| {
                    let err = result.unwrap_err();
                    assert_eq!(err.status_code(), StatusCode::RegionNotReady);
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: Some(RegionEngineWithStatus::Deregistering(engine.clone())),
                region_change: RegionChange::None,
                assert: Box::new(|result| {
                    let err = result.unwrap_err();
                    assert_eq!(err.status_code(), StatusCode::RegionNotFound);
                }),
            },
            // RegionChange::Register
            CurrentEngineTest {
                region_id,
                current_region_status: None,
                region_change: RegionChange::Register(RegionAttribute::Mito),
                assert: Box::new(|result| {
                    let current_engine = result.unwrap();
                    assert_matches!(current_engine, CurrentEngine::Engine(_));
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: Some(RegionEngineWithStatus::Registering(engine.clone())),
                region_change: RegionChange::Register(RegionAttribute::Mito),
                assert: Box::new(|result| {
                    let current_engine = result.unwrap();
                    assert_matches!(current_engine, CurrentEngine::Engine(_));
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: Some(RegionEngineWithStatus::Deregistering(engine.clone())),
                region_change: RegionChange::Register(RegionAttribute::Mito),
                assert: Box::new(|result| {
                    let err = result.unwrap_err();
                    assert_eq!(err.status_code(), StatusCode::RegionBusy);
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: Some(RegionEngineWithStatus::Ready(engine.clone())),
                region_change: RegionChange::Register(RegionAttribute::Mito),
                assert: Box::new(|result| {
                    let current_engine = result.unwrap();
                    assert_matches!(current_engine, CurrentEngine::Engine(_));
                }),
            },
            // RegionChange::Close and RegionChange::Drop
            CurrentEngineTest {
                region_id,
                current_region_status: None,
                region_change: RegionChange::Close,
                assert: Box::new(|result| {
                    let current_engine = result.unwrap();
                    assert_matches!(current_engine, CurrentEngine::EarlyReturn(_));
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: Some(RegionEngineWithStatus::Registering(engine.clone())),
                region_change: RegionChange::Close,
                assert: Box::new(|result| {
                    let err = result.unwrap_err();
                    assert_eq!(err.status_code(), StatusCode::RegionBusy);
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: Some(RegionEngineWithStatus::Deregistering(engine.clone())),
                region_change: RegionChange::Close,
                assert: Box::new(|result| {
                    let current_engine = result.unwrap();
                    assert_matches!(current_engine, CurrentEngine::EarlyReturn(_));
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: None,
                region_change: RegionChange::Drop,
                assert: Box::new(|result| {
                    let current_engine = result.unwrap();
                    assert_matches!(current_engine, CurrentEngine::EarlyReturn(_));
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: Some(RegionEngineWithStatus::Registering(engine.clone())),
                region_change: RegionChange::Drop,
                assert: Box::new(|result| {
                    let err = result.unwrap_err();
                    assert_eq!(err.status_code(), StatusCode::RegionBusy);
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: Some(RegionEngineWithStatus::Ready(engine.clone())),
                region_change: RegionChange::Close,
                assert: Box::new(|result| {
                    let current_engine = result.unwrap();
                    assert_matches!(current_engine, CurrentEngine::Engine(_));
                }),
            },
            // RegionChange::OfflineCleanup
            CurrentEngineTest {
                region_id,
                current_region_status: None,
                region_change: RegionChange::OfflineCleanup(RegionAttribute::Mito),
                assert: Box::new(|result| {
                    let current_engine = result.unwrap();
                    assert_matches!(current_engine, CurrentEngine::Engine(_));
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: Some(RegionEngineWithStatus::Registering(engine.clone())),
                region_change: RegionChange::OfflineCleanup(RegionAttribute::Mito),
                assert: Box::new(|result| {
                    let err = result.unwrap_err();
                    assert_eq!(err.status_code(), StatusCode::RegionBusy);
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: Some(RegionEngineWithStatus::Deregistering(engine.clone())),
                region_change: RegionChange::OfflineCleanup(RegionAttribute::Mito),
                assert: Box::new(|result| {
                    let err = result.unwrap_err();
                    assert_eq!(err.status_code(), StatusCode::RegionBusy);
                }),
            },
            CurrentEngineTest {
                region_id,
                current_region_status: Some(RegionEngineWithStatus::Ready(engine.clone())),
                region_change: RegionChange::OfflineCleanup(RegionAttribute::Mito),
                assert: Box::new(|result| {
                    let err = result.unwrap_err();
                    assert_eq!(err.status_code(), StatusCode::RegionBusy);
                }),
            },
        ];

        for test in tests {
            let CurrentEngineTest {
                region_id,
                current_region_status,
                region_change,
                assert,
            } = test;

            // Sets up
            if let Some(status) = current_region_status {
                mock_region_server
                    .inner
                    .region_map
                    .insert(region_id, status);
            } else {
                mock_region_server.inner.region_map.remove(&region_id);
            }

            let result = mock_region_server
                .inner
                .get_engine(region_id, &region_change);

            assert(result);
        }
    }

    #[tokio::test]
    async fn test_region_server_parallelism() {
        let p = RegionServerParallelism::from_opts(2, Duration::from_millis(1)).unwrap();
        let first_query = p.acquire().await;
        assert!(first_query.is_ok());
        let second_query = p.acquire().await;
        assert!(second_query.is_ok());
        let third_query = p.acquire().await;
        assert!(third_query.is_err());
        let err = third_query.unwrap_err();
        assert_eq!(
            err.output_msg(),
            "Failed to acquire permit under timeouts: deadline has elapsed".to_string()
        );
        drop(first_query);
        let forth_query = p.acquire().await;
        assert!(forth_query.is_ok());
    }

    fn mock_region_metadata(region_id: RegionId) -> RegionMetadata {
        let mut metadata_builder = RegionMetadataBuilder::new(region_id);
        metadata_builder.push_column_metadata(ColumnMetadata {
            column_schema: datatypes::schema::ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_nanosecond_datatype(),
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id: 0,
        });
        metadata_builder.push_column_metadata(ColumnMetadata {
            column_schema: datatypes::schema::ColumnSchema::new(
                "file",
                ConcreteDataType::string_datatype(),
                true,
            ),
            semantic_type: SemanticType::Tag,
            column_id: 1,
        });
        metadata_builder.push_column_metadata(ColumnMetadata {
            column_schema: datatypes::schema::ColumnSchema::new(
                "message",
                ConcreteDataType::string_datatype(),
                true,
            ),
            semantic_type: SemanticType::Field,
            column_id: 2,
        });
        metadata_builder.primary_key(vec![1]);
        metadata_builder.build().unwrap()
    }

    #[tokio::test]
    async fn test_handle_list_metadata_request() {
        common_telemetry::init_default_ut_logging();

        let mut mock_region_server = mock_region_server();
        let region_id_1 = RegionId::new(1, 0);
        let region_id_2 = RegionId::new(2, 0);

        let metadata_1 = mock_region_metadata(region_id_1);
        let metadata_2 = mock_region_metadata(region_id_2);
        let metadatas = vec![Some(metadata_1.clone()), Some(metadata_2.clone())];

        let metadata_1 = Arc::new(metadata_1);
        let metadata_2 = Arc::new(metadata_2);
        let (engine, _) = MockRegionEngine::with_metadata_mock_fn(
            MITO_ENGINE_NAME,
            Box::new(move |region_id| {
                if region_id == region_id_1 {
                    Ok(metadata_1.clone())
                } else if region_id == region_id_2 {
                    Ok(metadata_2.clone())
                } else {
                    error::RegionNotFoundSnafu { region_id }.fail()
                }
            }),
        );

        mock_region_server.register_engine(engine.clone());
        mock_region_server
            .inner
            .region_map
            .insert(region_id_1, RegionEngineWithStatus::Ready(engine.clone()));
        mock_region_server
            .inner
            .region_map
            .insert(region_id_2, RegionEngineWithStatus::Ready(engine.clone()));

        // All regions exist.
        let list_metadata_request = ListMetadataRequest {
            region_ids: vec![region_id_1.as_u64(), region_id_2.as_u64()],
        };
        let response = mock_region_server
            .handle_list_metadata_request(&list_metadata_request)
            .await
            .unwrap();
        let decoded_metadata: Vec<Option<RegionMetadata>> =
            serde_json::from_slice(&response.metadata).unwrap();
        assert!(
            response
                .extensions
                .contains_key(SYNC_COLUMNS_PRIMARY_KEY_EXTENSION_KEY)
        );
        assert_eq!(metadatas, decoded_metadata);
    }

    #[tokio::test]
    async fn test_handle_list_metadata_not_found() {
        common_telemetry::init_default_ut_logging();

        let mut mock_region_server = mock_region_server();
        let region_id_1 = RegionId::new(1, 0);
        let region_id_2 = RegionId::new(2, 0);

        let metadata_1 = mock_region_metadata(region_id_1);
        let metadatas = vec![Some(metadata_1.clone()), None];

        let metadata_1 = Arc::new(metadata_1);
        let (engine, _) = MockRegionEngine::with_metadata_mock_fn(
            MITO_ENGINE_NAME,
            Box::new(move |region_id| {
                if region_id == region_id_1 {
                    Ok(metadata_1.clone())
                } else {
                    error::RegionNotFoundSnafu { region_id }.fail()
                }
            }),
        );

        mock_region_server.register_engine(engine.clone());
        mock_region_server
            .inner
            .region_map
            .insert(region_id_1, RegionEngineWithStatus::Ready(engine.clone()));

        // Not in region map.
        let list_metadata_request = ListMetadataRequest {
            region_ids: vec![region_id_1.as_u64(), region_id_2.as_u64()],
        };
        let response = mock_region_server
            .handle_list_metadata_request(&list_metadata_request)
            .await
            .unwrap();
        let decoded_metadata: Vec<Option<RegionMetadata>> =
            serde_json::from_slice(&response.metadata).unwrap();
        assert_eq!(metadatas, decoded_metadata);

        // Not in region engine.
        mock_region_server
            .inner
            .region_map
            .insert(region_id_2, RegionEngineWithStatus::Ready(engine.clone()));
        let response = mock_region_server
            .handle_list_metadata_request(&list_metadata_request)
            .await
            .unwrap();
        let decoded_metadata: Vec<Option<RegionMetadata>> =
            serde_json::from_slice(&response.metadata).unwrap();
        assert_eq!(metadatas, decoded_metadata);
    }

    #[tokio::test]
    async fn test_handle_list_metadata_failed() {
        common_telemetry::init_default_ut_logging();

        let mut mock_region_server = mock_region_server();
        let region_id_1 = RegionId::new(1, 0);

        let (engine, _) = MockRegionEngine::with_metadata_mock_fn(
            MITO_ENGINE_NAME,
            Box::new(move |region_id| {
                error::UnexpectedSnafu {
                    violated: format!("Failed to get region {region_id}"),
                }
                .fail()
            }),
        );

        mock_region_server.register_engine(engine.clone());
        mock_region_server
            .inner
            .region_map
            .insert(region_id_1, RegionEngineWithStatus::Ready(engine.clone()));

        // Failed to get.
        let list_metadata_request = ListMetadataRequest {
            region_ids: vec![region_id_1.as_u64()],
        };
        mock_region_server
            .handle_list_metadata_request(&list_metadata_request)
            .await
            .unwrap_err();
    }

    /// Returns a region server with a Mito engine on a durable object store WAL, the WAL, and the
    /// WAL options of a region on it.
    async fn region_server_on_object_store_wal(
        env: &mut TestEnv,
        config: MitoConfig,
    ) -> (RegionServer, Arc<ObjectStoreLogStore>, String) {
        let wal_config = ObjectStoreWalConfig::default();
        let log_store = ObjectStoreLogStore::try_new(
            ObjectStore::new(Memory::default()).unwrap(),
            &wal_config,
            0,
            FIXED_DIRECTORY_GENERATION,
        )
        .await
        .unwrap();
        let engine = env
            .create_engine_with_log_store(config, log_store.clone())
            .await;
        let mut region_server = mock_region_server();
        region_server.register_engine(Arc::new(engine));
        let wal_options = serde_json::to_string(&WalOptions::ObjectStore(
            ObjectStoreWalOptions::new(wal_config.node_prefix(0, FIXED_DIRECTORY_GENERATION)),
        ))
        .unwrap();
        (region_server, log_store, wal_options)
    }

    /// Creates a region with `wal_options` and returns an insert of three rows into it.
    async fn create_region(
        region_server: &RegionServer,
        region_id: RegionId,
        wal_options: &str,
    ) -> InsertRequest {
        let request = CreateRequestBuilder::new()
            .insert_option(WAL_OPTIONS_KEY, wal_options)
            .build();
        let rows = Rows {
            schema: rows_schema(&request),
            rows: build_rows(0, 3),
        };
        region_server
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        InsertRequest {
            region_id: region_id.as_u64(),
            rows: Some(rows),
            partition_expr_version: None,
            skip_wal: false,
        }
    }

    /// Returns a request that creates a metric engine physical region in `table_dir`.
    fn metric_physical_create_request(table_dir: String) -> RegionCreateRequest {
        let mut create = CreateRequestBuilder::new().build();
        create.engine = METRIC_ENGINE_NAME.to_string();
        create.column_metadatas = vec![
            ColumnMetadata {
                column_id: 0,
                semantic_type: SemanticType::Timestamp,
                column_schema: ColumnSchema::new(
                    "greptime_timestamp",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                ),
            },
            ColumnMetadata {
                column_id: 1,
                semantic_type: SemanticType::Field,
                column_schema: ColumnSchema::new(
                    "greptime_value",
                    ConcreteDataType::float64_datatype(),
                    false,
                ),
            },
        ];
        create.primary_key.clear();
        create.table_dir = table_dir;
        create.options = HashMap::from([(
            store_api::metric_engine_consts::PHYSICAL_TABLE_METADATA_KEY.to_string(),
            String::new(),
        )]);
        create
    }

    #[tokio::test]
    async fn test_wal_release_bound_dispatches_by_engine() {
        const NODE_ID: u64 = 1;
        let mut env = TestEnv::with_prefix("region-server-wal-release-bound")
            .await
            .with_node_id(NODE_ID);
        let (mut server, _log_store, wal_options) =
            region_server_on_object_store_wal(&mut env, MitoConfig::default()).await;
        let mito = server.mito_engine().unwrap();
        server.register_engine(Arc::new(
            MetricEngine::try_new(mito.clone(), metric_engine::config::EngineConfig::default())
                .unwrap(),
        ));
        server.register_engine(MockRegionEngine::new(FILE_ENGINE_NAME).0);
        let region_info = |engine: &str, region_options, region_id: RegionId| RegionInfo {
            engine: engine.to_string(),
            region_storage_path: "greptime/public".to_string(),
            region_options,
            region_wal_options: HashMap::from([(
                region_id.region_number(),
                serde_json::from_str(&wal_options).unwrap(),
            )]),
        };
        let table_dir = |table_id| store_api::path_utils::table_dir("greptime/public", table_id);
        let mito_region = RegionId::new(9, 2);
        let mito_info = region_info(MITO_ENGINE_NAME, HashMap::new(), mito_region);
        let mut create = CreateRequestBuilder::new().build();
        create.table_dir = table_dir(mito_region.table_id());
        create
            .options
            .insert(WAL_OPTIONS_KEY.to_string(), wal_options.clone());
        server
            .handle_request(mito_region, RegionRequest::Create(create))
            .await
            .unwrap();
        let physical = RegionId::new(10, 3);
        let mut create = metric_physical_create_request(table_dir(physical.table_id()));
        let metric_info = region_info(METRIC_ENGINE_NAME, create.options.clone(), physical);
        create
            .options
            .insert(WAL_OPTIONS_KEY.to_string(), wal_options.clone());
        server
            .handle_request(physical, RegionRequest::Create(create))
            .await
            .unwrap();
        let in_group = |region_id: RegionId, group| {
            RegionId::with_group_and_seq(region_id.table_id(), group, region_id.region_sequence())
        };
        let metadata = in_group(
            physical,
            store_api::metric_engine_consts::METRIC_METADATA_REGION_GROUP,
        );
        // Gives each region a pending tail of this node. The test writes the deltas itself,
        // because `edit_region` refuses pending-tail edits.
        let regions = [
            (mito_region, PathType::Bare, &mito_info, 3),
            (physical, PathType::Data, &metric_info, 5),
            (metadata, PathType::Metadata, &metric_info, 7),
        ];
        for (region_id, path_type, _, after) in regions {
            let Some(RegionManifestInfo::Mito {
                manifest_version, ..
            }) = mito.region_statistic(region_id).map(|stat| stat.manifest)
            else {
                unreachable!()
            };
            let edit = pending_tails_edit(vec![tail(NODE_ID, after, after + 1)]);
            let delta = encode_delta(RegionMetaActionList::with_action(RegionMetaAction::Edit(
                edit,
            )))
            .await;
            let table_dir = table_dir(region_id.table_id());
            publish_delta(
                mito.object_store_manager().default_object_store(),
                &region_dir_from_table_dir(&table_dir, region_id, path_type),
                manifest_version + 1,
                delta,
            )
            .await;
        }
        // This node no longer writes the regions.
        for region_id in [mito_region, physical] {
            server
                .set_region_role(region_id, RegionRole::Follower)
                .unwrap();
        }

        for (region_id, _, region_info, bound) in regions {
            for (entry_id, expected) in [(20, bound), (2, 2)] {
                let actual = server
                    .wal_release_bound(region_id, region_info, entry_id)
                    .await
                    .unwrap();
                assert_eq!(Some(expected), actual);
            }
        }
        let mut without_wal_options = metric_info.clone();
        without_wal_options.region_wal_options.clear();
        let err = server
            .wal_release_bound(physical, &without_wal_options, 20)
            .await
            .unwrap_err();
        assert_matches!(err, error::Error::Unexpected { .. });
        let err = server
            .wal_release_bound(in_group(mito_region, 1), &mito_info, 20)
            .await
            .unwrap_err();
        assert_matches!(err, error::Error::Unexpected { .. });
        let file_info = region_info(FILE_ENGINE_NAME, HashMap::new(), mito_region);
        for (region_id, region_info, status_code) in [
            (mito_region, &file_info, StatusCode::Unsupported),
            (
                in_group(physical, 2),
                &metric_info,
                StatusCode::InvalidArguments,
            ),
        ] {
            let err = server
                .wal_release_bound(region_id, region_info, 20)
                .await
                .unwrap_err();
            assert_eq!(status_code, err.status_code());
        }
    }

    #[tokio::test]
    async fn test_metric_physical_drop_and_close_unregister_logical_regions() {
        for mode in ["drop", "close", "batch_drop"] {
            let mut env = TestEnv::with_prefix("region-server-metric-drop").await;
            let mito = env.create_engine(MitoConfig::default()).await;
            let metric = Arc::new(
                MetricEngine::try_new(mito.clone(), metric_engine::config::EngineConfig::default())
                    .unwrap(),
            );
            let mut server = mock_region_server();
            server.register_engine(metric.clone());
            // Keep a second physical group alive to catch overbroad unregistering.
            for table in [10, 20] {
                let physical = RegionId::new(table, 0);
                let logical = RegionId::new(table + 1, 0);
                let mut create = metric_physical_create_request(format!("metric-drop/{table}/"));
                server
                    .handle_request(physical, RegionRequest::Create(create.clone()))
                    .await
                    .unwrap();
                create.table_dir = format!("metric-drop/{}/", table + 1);
                create.options = HashMap::from([(
                    store_api::metric_engine_consts::LOGICAL_TABLE_METADATA_KEY.to_string(),
                    physical.as_u64().to_string(),
                )]);
                server
                    .handle_request(logical, RegionRequest::Create(create.clone()))
                    .await
                    .unwrap();
                if table == 10 {
                    let closed = RegionId::new(12, 0);
                    server
                        .handle_request(closed, RegionRequest::Create(create.clone()))
                        .await
                        .unwrap();
                    server
                        .handle_request(closed, RegionRequest::Close(RegionCloseRequest::default()))
                        .await
                        .unwrap();
                }
            }
            let physical = RegionId::new(10, 0);
            let logical = RegionId::new(11, 0);
            let mut dependents = metric.loaded_logical_regions(physical);
            dependents.sort_unstable();
            assert_eq!(dependents, vec![logical, RegionId::new(12, 0)]);
            assert!(metric.loaded_logical_regions(logical).is_empty());
            // Rejection must leave both registrations usable for a subsequent forced drop.
            assert!(
                server
                    .handle_request(
                        physical,
                        RegionRequest::Drop(RegionDropRequest {
                            fast_path: false,
                            force: false,
                            partial_drop: false,
                        })
                    )
                    .await
                    .is_err()
            );
            assert!(!server.inner.region_map.contains_key(&RegionId::new(12, 0)));
            for id in [physical, logical] {
                assert!(matches!(
                    server.inner.region_map.get(&id).unwrap().value(),
                    RegionEngineWithStatus::Ready(_)
                ));
            }
            server
                .inner
                .region_map
                .insert(logical, RegionEngineWithStatus::Registering(metric.clone()));
            assert!(
                server
                    .handle_request(
                        physical,
                        RegionRequest::Drop(RegionDropRequest {
                            fast_path: false,
                            force: false,
                            partial_drop: false,
                        })
                    )
                    .await
                    .is_err()
            );
            assert!(matches!(
                server.inner.region_map.get(&logical).unwrap().value(),
                RegionEngineWithStatus::Registering(_)
            ));
            server
                .inner
                .region_map
                .insert(logical, RegionEngineWithStatus::Ready(metric.clone()));
            if mode == "batch_drop" {
                // First group commits, second rejects. Retrying must not resurrect the first.
                for _ in 0..2 {
                    assert!(
                        server
                            .inner
                            .handle_batch_ddl_requests(BatchRegionDdlRequest::Drop(vec![
                                (
                                    physical,
                                    RegionDropRequest {
                                        fast_path: false,
                                        force: true,
                                        partial_drop: false
                                    }
                                ),
                                (
                                    RegionId::new(20, 0),
                                    RegionDropRequest {
                                        fast_path: false,
                                        force: false,
                                        partial_drop: false
                                    }
                                ),
                            ]))
                            .await
                            .is_err()
                    );
                    assert!(!server.inner.region_map.contains_key(&physical));
                    assert!(!server.inner.region_map.contains_key(&logical));
                }
            }
            let request = || {
                if mode == "close" {
                    RegionRequest::Close(RegionCloseRequest::default())
                } else {
                    RegionRequest::Drop(RegionDropRequest {
                        fast_path: false,
                        force: true,
                        partial_drop: false,
                    })
                }
            };
            // A retry of an already completed removal remains harmless.
            for _ in 0..2 {
                if mode == "batch_drop" {
                    server
                        .inner
                        .handle_batch_ddl_requests(BatchRegionDdlRequest::Drop(vec![(
                            physical,
                            RegionDropRequest {
                                fast_path: false,
                                force: true,
                                partial_drop: false,
                            },
                        )]))
                        .await
                        .unwrap();
                } else {
                    server.handle_request(physical, request()).await.unwrap();
                }
            }
            for id in [physical, logical] {
                assert!(!server.inner.region_map.contains_key(&id));
            }
            assert!(metric.loaded_logical_regions(physical).is_empty());
            for id in [RegionId::new(20, 0), RegionId::new(21, 0)] {
                assert!(server.inner.region_map.contains_key(&id));
            }
            assert_eq!(
                metric.loaded_logical_regions(RegionId::new(20, 0)),
                vec![RegionId::new(21, 0)]
            );
            server.stop().await.unwrap();
        }
    }

    async fn metric_batch_test_regions(
        env: &mut TestEnv,
    ) -> (RegionServer, Arc<MetricEngine>, Vec<InsertRequest>) {
        let mito = env.create_engine(MitoConfig::default()).await;
        let metric = Arc::new(
            MetricEngine::try_new(mito.clone(), metric_engine::config::EngineConfig::default())
                .unwrap(),
        );
        let mut server = mock_region_server();
        server.register_engine(Arc::new(mito));
        server.register_engine(metric.clone());
        let mut inserts = Vec::new();
        for table in [10, 20] {
            let physical = RegionId::new(table, 0);
            let logical = RegionId::new(table + 1, 0);
            let mut create = metric_physical_create_request(format!("metric-results/{table}/"));
            server
                .handle_request(physical, RegionRequest::Create(create.clone()))
                .await
                .unwrap();
            create.table_dir = format!("metric-results/{}/", table + 1);
            create.options = HashMap::from([(
                store_api::metric_engine_consts::LOGICAL_TABLE_METADATA_KEY.to_string(),
                physical.as_u64().to_string(),
            )]);
            server
                .handle_request(logical, RegionRequest::Create(create.clone()))
                .await
                .unwrap();
            inserts.push(InsertRequest {
                region_id: logical.as_u64(),
                rows: Some(Rows {
                    schema: rows_schema(&create),
                    rows: vec![api::v1::Row {
                        values: vec![
                            api::v1::Value {
                                value_data: Some(
                                    api::v1::value::ValueData::TimestampMillisecondValue(1),
                                ),
                            },
                            api::v1::Value {
                                value_data: Some(api::v1::value::ValueData::F64Value(1.0)),
                            },
                        ],
                    }],
                }),
                ..Default::default()
            });
        }
        (server, metric, inserts)
    }

    #[tokio::test]
    async fn test_metric_batch_failure_indices() {
        let mut env = TestEnv::with_prefix("region-server-metric-results").await;
        let (server, metric, inserts) = metric_batch_test_regions(&mut env).await;
        // Both entries of the second physical group fail at write_data.
        metric
            .set_region_role(RegionId::new(20, 0), RegionRole::Follower)
            .unwrap();
        let response = server
            .handle_requests_in_parallel(region_request::Body::Inserts(InsertRequests {
                requests: vec![
                    Default::default(),
                    inserts[0].clone(),
                    inserts[1].clone(),
                    inserts[1].clone(),
                ],
            }))
            .await
            .unwrap();
        assert_eq!(1, response.affected_rows);
        let mut failures = response.failures;
        failures.sort_unstable_by_key(|(index, _)| *index);
        assert_eq!(
            vec![2, 3],
            failures.iter().map(|(index, _)| *index).collect::<Vec<_>>()
        );
        assert!(
            failures
                .iter()
                .all(|(_, error)| error.status_code() == StatusCode::RegionNotReady)
        );
        assert!(
            failures
                .iter()
                .all(|(_, error)| error.retry_hint() == RetryHint::RetryAfterRouteRefresh)
        );

        let regular_region = RegionId::new(30, 0);
        let mut create = CreateRequestBuilder::new().build();
        create.table_dir = "metric-results/30/".to_string();
        let regular = InsertRequest {
            region_id: regular_region.as_u64(),
            rows: Some(Rows {
                schema: rows_schema(&create),
                rows: build_rows(0, 3),
            }),
            ..Default::default()
        };
        server
            .handle_request(regular_region, RegionRequest::Create(create))
            .await
            .unwrap();
        // A metric entry must not route its Mito2 sibling through the metric engine.
        for (metric_insert, metric_failed) in inserts.iter().zip([false, true]) {
            for metric_first in [true, false] {
                let requests = if metric_first {
                    vec![metric_insert.clone(), regular.clone()]
                } else {
                    vec![regular.clone(), metric_insert.clone()]
                };
                let response = server
                    .handle_requests_in_parallel(region_request::Body::Inserts(InsertRequests {
                        requests,
                    }))
                    .await
                    .unwrap();
                assert_eq!(
                    response.affected_rows,
                    3 + usize::from(!metric_failed),
                    "{:?}",
                    response.failures
                );
                assert_eq!(response.failures.len(), usize::from(metric_failed));
                if let Some((index, error)) = response.failures.first() {
                    assert_eq!(*index, usize::from(!metric_first));
                    assert_eq!(error.status_code(), StatusCode::RegionNotReady);
                    assert_eq!(error.retry_hint(), RetryHint::RetryAfterRouteRefresh);
                }
            }
        }
    }

    #[tokio::test]
    async fn test_partial_metric_write_logs_once_per_failed_group() {
        let mut env = TestEnv::with_prefix("region-server-metric-failure-logs").await;
        let (server, _, inserts) = metric_batch_test_regions(&mut env).await;
        for table_id in [10, 20] {
            server
                .handle_request(
                    RegionId::new(table_id, 0),
                    RegionRequest::EnterStaging(EnterStagingRequest {
                        partition_directive: StagingPartitionDirective::RejectAllWrites,
                    }),
                )
                .await
                .unwrap();
        }

        for (second_group, expected_indices) in [(0, vec!["[1, 3]"]), (1, vec!["[1]", "[3]"])] {
            let mut header = api::v1::region::RegionRequestHeader::default();
            api::region::set_accept_partial_result(&mut header);
            let (dispatch, mut logs) = capture_write_logs();
            let response = server
                .handle_region_request(RegionRequestV1 {
                    header: Some(header),
                    body: Some(region_request::Body::Inserts(InsertRequests {
                        requests: vec![
                            InsertRequest::default(),
                            inserts[0].clone(),
                            InsertRequest::default(),
                            inserts[second_group].clone(),
                        ],
                    })),
                })
                .with_subscriber(dispatch)
                .await
                .unwrap();
            assert_eq!(
                response.header.unwrap().status.unwrap().status_code,
                StatusCode::PartialFailure as u32
            );
            let mut rejected_indices = Vec::new();
            for failure in response.failures {
                let status = failure.status.unwrap();
                assert_eq!(status.status_code, StatusCode::StorageUnavailable as u32);
                assert_eq!(
                    status.retry_hint,
                    RetryHint::RetryAfterRouteRefresh.as_str()
                );
                rejected_indices.push(failure.request_index);
            }
            rejected_indices.sort_unstable();
            assert_eq!(rejected_indices, [1, 3]);

            let errors = std::iter::from_fn(|| logs.try_recv().ok())
                .filter(|log| log.contains("ERROR "))
                .collect::<Vec<_>>();
            assert_eq!(errors.len(), expected_indices.len(), "{errors:?}");
            for indices in expected_indices {
                assert!(
                    errors
                        .iter()
                        .any(|log| log.contains(&format!("request_indices={indices}"))),
                    "{errors:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_mito_puts_of_one_request_share_a_wal_append() {
        // One worker that takes one message at a time, so that only puts that
        // arrive in one message share a WAL append.
        let mut env = TestEnv::with_prefix("region-server-mito-batch-puts").await;
        let config = MitoConfig {
            num_workers: 1,
            worker_request_batch_size: 1,
            ..Default::default()
        };
        let (region_server, log_store, wal_options) =
            region_server_on_object_store_wal(&mut env, config).await;
        let mut requests = Vec::new();
        for region_number in 1..=2 {
            let region_id = RegionId::new(1, region_number);
            requests.push(create_region(&region_server, region_id, &wal_options).await);
        }

        let response = region_server
            .handle_requests_in_parallel(region_request::Body::Inserts(InsertRequests { requests }))
            .await
            .unwrap();

        assert_eq!(6, response.affected_rows);
        // The worker got both puts at once and appended them together.
        log_store.wait_for_admitted_appends(1).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::ZERO, log_store.wait_for_admitted_appends(2))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_mito_puts_to_one_region_share_a_wal_append() {
        // As above: only puts that arrive in one message share a WAL append.
        let mut env = TestEnv::with_prefix("region-server-mito-batch-puts-one-region").await;
        let config = MitoConfig {
            num_workers: 1,
            worker_request_batch_size: 1,
            ..Default::default()
        };
        let (region_server, log_store, wal_options) =
            region_server_on_object_store_wal(&mut env, config).await;
        let insert = create_region(&region_server, RegionId::new(1, 1), &wal_options).await;
        let requests = vec![insert.clone(), insert];

        let response = region_server
            .handle_requests_in_parallel(region_request::Body::Inserts(InsertRequests { requests }))
            .await
            .unwrap();

        assert_eq!(6, response.affected_rows);
        log_store.wait_for_admitted_appends(1).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::ZERO, log_store.wait_for_admitted_appends(2))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_mito_batch_failure_indices_for_same_region() {
        for failed_index in [0, 1] {
            let mut env = TestEnv::with_prefix("region-server-mito-same-region-failure").await;
            let (server, _log_store, wal_options) =
                region_server_on_object_store_wal(&mut env, MitoConfig::default()).await;
            let region_id = RegionId::new(1, 1);
            let insert = create_region(&server, region_id, &wal_options).await;
            let mut requests = vec![insert.clone(), insert];
            requests[failed_index].partition_expr_version = Some(PartitionExprVersion { value: 1 });
            let response = server
                .handle_requests_in_parallel(region_request::Body::Inserts(InsertRequests {
                    requests,
                }))
                .await
                .unwrap();
            assert_eq!(response.affected_rows, 3);
            assert_eq!(response.failures.len(), 1);
            assert_eq!(response.failures[0].0, failed_index);
            assert_eq!(
                response.failures[0].1.status_code(),
                StatusCode::RequestOutdated
            );
            let engine = server
                .inner
                .region_map
                .get(&region_id)
                .unwrap()
                .clone()
                .into_engine();
            let mito = engine.as_any().downcast_ref::<MitoEngine>().unwrap();
            let stream = mito
                .scan_to_stream(region_id, Default::default())
                .await
                .unwrap();
            let batches = RecordBatches::try_collect(stream).await.unwrap();
            assert_eq!(
                batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                3
            );
        }
    }

    #[tokio::test]
    async fn test_mito_batch_puts_retain_successful_regions() {
        for accept_partial_result in [false, true] {
            let mut env = TestEnv::with_prefix("region-server-mito-batch-puts-error").await;
            let config = MitoConfig {
                num_workers: 2,
                ..Default::default()
            };
            let (region_server, log_store, wal_options) =
                region_server_on_object_store_wal(&mut env, config).await;
            // Regions 1 and 2 of table 1 belong to different workers. The put to region 1 waits for a
            // WAL object whose create is held; Mito does not know region 2, so its put fails at once.
            let held = RegionId::new(1, 1);
            let unknown = RegionId::new(1, 2);
            let held_insert = create_region(&region_server, held, &wal_options).await;
            let unknown_insert = InsertRequest {
                region_id: unknown.as_u64(),
                ..held_insert.clone()
            };
            let mito = region_server
                .inner
                .region_map
                .get(&held)
                .unwrap()
                .clone()
                .into_engine();
            region_server
                .inner
                .region_map
                .insert(unknown, RegionEngineWithStatus::Ready(mito.clone()));
            log_store.hold_creates();

            let requests = vec![Default::default(), held_insert, unknown_insert];
            let mut header = api::v1::region::RegionRequestHeader::default();
            if accept_partial_result {
                api::region::set_accept_partial_result(&mut header);
            }
            let write = region_server.handle_region_request(RegionRequestV1 {
                header: Some(header),
                body: Some(region_request::Body::Inserts(InsertRequests { requests })),
            });
            tokio::pin!(write);
            assert!(
                tokio::time::timeout(Duration::from_millis(100), &mut write)
                    .await
                    .is_err()
            );
            log_store.release_creates();
            let result = tokio::time::timeout(Duration::from_secs(10), write)
                .await
                .unwrap();
            if accept_partial_result {
                let response = result.unwrap();
                assert_eq!(3, response.affected_rows);
                assert_eq!(
                    StatusCode::PartialFailure as u32,
                    response.header.unwrap().status.unwrap().status_code
                );
                assert_eq!(1, response.failures.len());
                assert_eq!(2, response.failures[0].request_index);
                assert_eq!(
                    StatusCode::RegionNotFound as u32,
                    response.failures[0].status.as_ref().unwrap().status_code
                );
            } else {
                assert_eq!(
                    StatusCode::RegionNotFound,
                    result.unwrap_err().status_code()
                );
            }
            let mito = mito.as_any().downcast_ref::<MitoEngine>().unwrap();
            let stream = mito.scan_to_stream(held, Default::default()).await.unwrap();
            let batches = RecordBatches::try_collect(stream).await.unwrap();
            assert_eq!(
                batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                3
            );
        }
    }

    #[tokio::test]
    async fn test_mito_batch_puts_to_a_stopped_worker_fail_as_a_single_put_does() {
        let mut env = TestEnv::with_prefix("region-server-mito-batch-puts-stopped").await;
        let (region_server, _log_store, wal_options) =
            region_server_on_object_store_wal(&mut env, MitoConfig::default()).await;
        let region_id = RegionId::new(1, 1);
        let insert = create_region(&region_server, region_id, &wal_options).await;
        let mito = region_server
            .inner
            .region_map
            .get(&region_id)
            .unwrap()
            .clone()
            .into_engine();
        mito.stop().await.unwrap();

        // One put takes the per-region path and two take the batch path.
        for requests in [vec![insert.clone()], vec![insert.clone(), insert]] {
            let count = requests.len();
            let response = region_server
                .handle_requests_in_parallel(region_request::Body::Inserts(InsertRequests {
                    requests,
                }))
                .await
                .unwrap();
            assert_eq!(0, response.affected_rows);
            assert_eq!(count, response.failures.len());
            for (index, (request_index, error)) in response.failures.iter().enumerate() {
                assert_eq!(index, *request_index);
                assert!(format!("{error:?}").contains("is stopped"), "{error:?}");
            }
        }
    }

    #[tokio::test]
    async fn test_default_batch_puts_handle_each_put_as_a_request() {
        let failing = RegionId::new(1, 2);
        let (engine, _receiver) = MockRegionEngine::with_mock_fn(
            "mock",
            Box::new(move |region_id, request| {
                assert!(matches!(request, RegionRequest::Put(_)));
                if region_id == failing {
                    return error::UnexpectedSnafu {
                        violated: "test".to_string(),
                    }
                    .fail();
                }
                Ok(region_id.region_number() as usize)
            }),
        );
        let region_ids = [1, 2, 3].map(|n| RegionId::new(1, n));
        let puts = region_ids
            .iter()
            .map(|region_id| {
                let request = RegionPutRequest {
                    rows: Rows {
                        schema: Vec::new(),
                        rows: Vec::new(),
                    },
                    hint: None,
                    skip_wal: false,
                    partition_expr_version: None,
                };
                (*region_id, request)
            })
            .collect();

        let (answered, responses): (Vec<_>, Vec<_>) =
            engine.handle_batch_put_requests(puts).into_iter().unzip();
        let responses = futures_util::future::join_all(responses).await;

        let answered_regions = region_ids.map(|region_id| vec![region_id]);
        assert_eq!(answered_regions.to_vec(), answered);
        assert_eq!(1, responses[0].as_ref().unwrap().affected_rows);
        assert!(responses[1].is_err());
        assert_eq!(3, responses[2].as_ref().unwrap().affected_rows);
    }

    #[tokio::test]
    async fn test_only_several_puts_into_ready_mito_regions_are_batched() {
        let mut env = TestEnv::with_prefix("region-server-mito-batch-puts-guard").await;
        let mito: RegionEngineRef = Arc::new(env.create_engine(MitoConfig::default()).await);
        let (other, _receiver) = MockRegionEngine::new("mock");
        let region_server = mock_region_server();
        let [mito_a, mito_b, registering, other_region] = [1, 2, 3, 4].map(|n| RegionId::new(1, n));
        let region_map = &region_server.inner.region_map;
        region_map.insert(mito_a, RegionEngineWithStatus::Ready(mito.clone()));
        region_map.insert(mito_b, RegionEngineWithStatus::Ready(mito.clone()));
        region_map.insert(registering, RegionEngineWithStatus::Registering(mito));
        region_map.insert(other_region, RegionEngineWithStatus::Ready(other));
        let rows = || Rows {
            schema: Vec::new(),
            rows: Vec::new(),
        };
        let put = |region_id| {
            let request = RegionPutRequest {
                rows: rows(),
                hint: None,
                skip_wal: false,
                partition_expr_version: None,
            };
            IndexedRegionRequest {
                index: 0,
                region_id,
                request: RegionRequest::Put(request),
            }
        };
        let delete = |region_id| {
            let request = RegionDeleteRequest {
                rows: rows(),
                hint: None,
                partition_expr_version: None,
            };
            IndexedRegionRequest {
                index: 0,
                region_id,
                request: RegionRequest::Delete(request),
            }
        };

        for requests in [
            vec![put(mito_a), put(mito_b)],
            vec![put(mito_a), put(mito_a)],
        ] {
            assert!(
                region_server
                    .mito_engine_for_batch_puts(&requests)
                    .is_some()
            );
        }
        for requests in [
            vec![put(mito_a)],
            vec![put(mito_a), delete(mito_b)],
            vec![put(mito_a), put(registering)],
            vec![put(mito_a), put(other_region)],
            vec![put(other_region), put(mito_a)],
        ] {
            assert!(
                region_server
                    .mito_engine_for_batch_puts(&requests)
                    .is_none()
            );
        }
    }

    /// A drop retried while the first drop of the same logical region still waits for its
    /// metadata delete to be durable is busy until the first drop finishes, and really drops the
    /// region if the first drop failed.
    #[tokio::test]
    async fn test_retried_logical_drop_waits_for_first_drop() {
        use common_wal::config::object_store::AckMode;
        use store_api::metric_engine_consts::{
            LOGICAL_TABLE_METADATA_KEY, PHYSICAL_TABLE_METADATA_KEY,
        };

        common_telemetry::init_default_ut_logging();
        let timeout = std::time::Duration::from_secs(30);
        let drop_request = || {
            RegionRequest::Drop(RegionDropRequest {
                fast_path: false,
                force: false,
                partial_drop: false,
            })
        };
        let physical = RegionId::new(10, 0);
        let logical = RegionId::new(11, 0);
        let physical_dir = "retried-drop/10/".to_string();
        for ack_mode in [AckMode::Durable, AckMode::Enqueued] {
            let objects = ObjectStore::new(Memory::default()).unwrap();
            let wal_config = ObjectStoreWalConfig {
                ack_mode,
                ..Default::default()
            };
            let wal_options = serde_json::to_string(&WalOptions::ObjectStore(
                ObjectStoreWalOptions::new(wal_config.node_prefix(0, FIXED_DIRECTORY_GENERATION)),
            ))
            .unwrap();
            let mut env = TestEnv::with_prefix("retried-logical-drop").await;
            // Starts a datanode and opens the physical region if it was created before.
            let mut start = async |open: bool| {
                let wal = ObjectStoreLogStore::try_new(
                    objects.clone(),
                    &wal_config,
                    0,
                    FIXED_DIRECTORY_GENERATION,
                )
                .await
                .unwrap();
                let mito = env
                    .create_engine_with_log_store(MitoConfig::default(), wal.clone())
                    .await;
                let metric = Arc::new(
                    MetricEngine::try_new(
                        mito.clone(),
                        metric_engine::config::EngineConfig::default(),
                    )
                    .unwrap(),
                );
                let mut server = mock_region_server();
                server.register_engine(metric.clone());
                let options = HashMap::from([
                    (PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new()),
                    (WAL_OPTIONS_KEY.to_string(), wal_options.clone()),
                ]);
                if open {
                    let open = RegionRequest::Open(RegionOpenRequest {
                        engine: METRIC_ENGINE_NAME.to_string(),
                        table_dir: physical_dir.clone(),
                        path_type: PathType::Bare,
                        options,
                        skip_wal_replay: false,
                        checkpoint: None,
                        requirements: Default::default(),
                    });
                    server.handle_request(physical, open).await.unwrap();
                    server
                        .set_region_role(physical, RegionRole::Leader)
                        .unwrap();
                }
                (wal, mito, metric, server)
            };
            // Holds the first drop at the upload of its metadata delete, checks that a retry is
            // busy, then crashes the WAL or lets the upload run, and returns the first drop.
            let first_drop = async |wal: &ObjectStoreLogStore, server: &RegionServer, crash| {
                wal.hold_creates();
                let first = tokio::spawn({
                    let server = server.clone();
                    async move { server.handle_request(logical, drop_request()).await }
                });
                tokio::time::timeout(timeout, wal.wait_for_parked_creates(1))
                    .await
                    .unwrap()
                    .unwrap();
                let err =
                    tokio::time::timeout(timeout, server.handle_request(logical, drop_request()))
                        .await
                        .unwrap_or_else(|_| panic!("{ack_mode:?}: the retried drop waits"))
                        .unwrap_err();
                assert_eq!(StatusCode::RegionBusy, err.status_code(), "{ack_mode:?}");
                if crash {
                    wal.crash().await;
                } else {
                    wal.release_creates();
                }
                tokio::time::timeout(timeout, first).await.unwrap().unwrap()
            };

            let (wal, mito, _, server) = start(false).await;
            let mut create = metric_physical_create_request(physical_dir.clone());
            create
                .options
                .insert(WAL_OPTIONS_KEY.to_string(), wal_options.clone());
            server
                .handle_request(physical, RegionRequest::Create(create.clone()))
                .await
                .unwrap();
            create.table_dir = "retried-drop/11/".to_string();
            create.options = HashMap::from([(
                LOGICAL_TABLE_METADATA_KEY.to_string(),
                physical.as_u64().to_string(),
            )]);
            server
                .handle_request(logical, RegionRequest::Create(create))
                .await
                .unwrap();
            // The WAL crashes before the delete is written, so the first drop fails.
            let first = first_drop(&wal, &server, true).await;
            assert!(first.is_err(), "{ack_mode:?}: {first:?}");
            mito.stop().await.unwrap();

            // After the restart the logical region is back; its retried drop succeeds.
            let (wal, mito, metric, server) = start(true).await;
            assert_eq!(vec![logical], metric.loaded_logical_regions(physical));
            let first = first_drop(&wal, &server, false).await;
            assert_eq!(0, first.unwrap().affected_rows);
            assert!(metric.loaded_logical_regions(physical).is_empty());
            assert!(!server.inner.region_map.contains_key(&logical));
            let retry = server.handle_request(logical, drop_request()).await;
            assert_eq!(0, retry.unwrap().affected_rows);
            mito.stop().await.unwrap();
            // Mito leaves the WAL running, so end it before the next one opens the same objects.
            wal.crash().await;

            let (_wal, mito, metric, server) = start(true).await;
            assert!(metric.loaded_logical_regions(physical).is_empty());
            assert!(!server.inner.region_map.contains_key(&logical));
            mito.stop().await.unwrap();
        }
    }

    /// A failed physical drop restores only the logical regions it marked, so it cannot put back a
    /// logical region that another request owns. A successful physical close deregisters all of
    /// them, because the engine closes them with the physical region.
    #[tokio::test]
    async fn test_physical_deregistration_settles_logical_regions() {
        let mut env = TestEnv::with_prefix("region-server-metric-deregistration").await;
        let mito = env.create_engine(MitoConfig::default()).await;
        let metric = Arc::new(
            MetricEngine::try_new(mito.clone(), metric_engine::config::EngineConfig::default())
                .unwrap(),
        );
        let mut server = mock_region_server();
        server.register_engine(metric.clone());
        let physical = RegionId::new(10, 0);
        let mut create = metric_physical_create_request("metric-deregistration/10/".to_string());
        server
            .handle_request(physical, RegionRequest::Create(create.clone()))
            .await
            .unwrap();
        create.options = HashMap::from([(
            store_api::metric_engine_consts::LOGICAL_TABLE_METADATA_KEY.to_string(),
            physical.as_u64().to_string(),
        )]);
        let [ready, deregistering, registering] = [11, 12, 13].map(|table| RegionId::new(table, 0));
        for logical in [ready, deregistering, registering] {
            create.table_dir = format!("metric-deregistration/{}/", logical.table_id());
            server
                .handle_request(logical, RegionRequest::Create(create.clone()))
                .await
                .unwrap();
        }
        let region_map = &server.inner.region_map;
        region_map.insert(
            deregistering,
            RegionEngineWithStatus::Deregistering(metric.clone()),
        );
        region_map.insert(
            registering,
            RegionEngineWithStatus::Registering(metric.clone()),
        );

        // Only the ready logical region is claimed, so a failure restores only it.
        let engine: RegionEngineRef = metric.clone();
        let claimed = server
            .inner
            .prepare_logical_regions_for_deregistration(&engine, physical)
            .into_iter()
            .filter_map(|(id, saved)| saved.map(|_| id))
            .collect::<Vec<_>>();
        assert_eq!(vec![ready], claimed);
        assert!(matches!(
            region_map.get(&ready).unwrap().value(),
            RegionEngineWithStatus::Deregistering(_)
        ));
        region_map.insert(ready, RegionEngineWithStatus::Ready(metric.clone()));

        // The engine rejects a physical drop without force while logical regions remain.
        let err = server
            .handle_request(
                physical,
                RegionRequest::Drop(RegionDropRequest {
                    fast_path: false,
                    force: false,
                    partial_drop: false,
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code(), "{err:?}");
        assert!(matches!(
            region_map.get(&ready).unwrap().value(),
            RegionEngineWithStatus::Ready(_)
        ));
        assert!(matches!(
            region_map.get(&deregistering).unwrap().value(),
            RegionEngineWithStatus::Deregistering(_)
        ));
        assert!(matches!(
            region_map.get(&registering).unwrap().value(),
            RegionEngineWithStatus::Registering(_)
        ));

        server
            .handle_request(
                physical,
                RegionRequest::Close(RegionCloseRequest {
                    flush_on_close: false,
                }),
            )
            .await
            .unwrap();
        for region_id in [physical, ready, deregistering, registering] {
            assert!(region_map.get(&region_id).is_none(), "{region_id}");
        }
    }

    #[tokio::test]
    async fn test_drop_logical_region_during_background_initialization() {
        let mut env = TestEnv::with_prefix("region-server-bg-init-logical-drop").await;
        let mito = env.create_engine(MitoConfig::default()).await;
        let metric = Arc::new(
            MetricEngine::try_new(mito.clone(), metric_engine::config::EngineConfig::default())
                .unwrap(),
        );
        let mut server = mock_region_server();
        server.register_engine(metric.clone());
        let physical = RegionId::new(10, 0);
        let logical = RegionId::new(11, 0);
        let logical_late = RegionId::new(13, 0);
        let physical_dir = "bg-init-logical-drop/10/".to_string();
        let mut create = metric_physical_create_request(physical_dir.clone());
        server
            .handle_request(physical, RegionRequest::Create(create.clone()))
            .await
            .unwrap();
        create.table_dir = "bg-init-logical-drop/11/".to_string();
        create.options = HashMap::from([(
            store_api::metric_engine_consts::LOGICAL_TABLE_METADATA_KEY.to_string(),
            physical.as_u64().to_string(),
        )]);
        server
            .handle_request(logical, RegionRequest::Create(create.clone()))
            .await
            .unwrap();
        create.table_dir = "bg-init-logical-drop/13/".to_string();
        server
            .handle_request(logical_late, RegionRequest::Create(create))
            .await
            .unwrap();
        // Close the physical region to simulate a restart before background open registers it.
        server
            .handle_request(
                physical,
                RegionRequest::Close(RegionCloseRequest {
                    flush_on_close: true,
                }),
            )
            .await
            .unwrap();
        assert!(!server.inner.region_map.contains_key(&physical));
        assert!(!server.inner.region_map.contains_key(&logical));
        assert!(!server.inner.region_map.contains_key(&logical_late));

        let other = RegionId::new(12, 0);
        let (other_engine, _other_rx) = MockRegionEngine::new(MITO_ENGINE_NAME);
        let drop_request = || {
            RegionRequest::Drop(RegionDropRequest {
                fast_path: false,
                force: false,
                partial_drop: false,
            })
        };
        let guard = server.track_region_initialization([physical, other]);
        let server_clone = server.clone();
        let drop_task =
            tokio::spawn(async move { server_clone.handle_request(logical, drop_request()).await });
        tokio::task::yield_now().await;
        assert!(!drop_task.is_finished());

        // Close of an absent region remains a no-op during background initialization.
        let close = tokio::time::timeout(
            Duration::from_secs(5),
            server.handle_request(
                logical,
                RegionRequest::Close(RegionCloseRequest {
                    flush_on_close: false,
                }),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(0, close.affected_rows);

        // Once the physical region opens, its logical region is registered, while the drop keeps
        // waiting until the rest of background initialization completes.
        let open = RegionOpenRequest {
            engine: METRIC_ENGINE_NAME.to_string(),
            table_dir: physical_dir,
            path_type: PathType::Bare,
            options: HashMap::from([(
                store_api::metric_engine_consts::PHYSICAL_TABLE_METADATA_KEY.to_string(),
                String::new(),
            )]),
            skip_wal_replay: false,
            checkpoint: None,
            requirements: Default::default(),
        };
        server
            .handle_batch_open_requests(1, vec![(physical, open)], false)
            .await
            .unwrap();
        assert!(server.inner.region_map.contains_key(&logical));
        assert!(server.has_initializing_regions());
        tokio::task::yield_now().await;
        assert!(!drop_task.is_finished());

        // Even after the last tracked region is registered, keep waiting until the guard drops
        // (matching open_all_regions promoting opened regions to Leader before exiting).
        server
            .inner
            .set_region_status_ready(
                other,
                other_engine,
                RegionChange::Register(RegionAttribute::Mito),
            )
            .await
            .unwrap();
        assert!(!server.has_initializing_regions());
        assert!(server.inner.region_map.contains_key(&logical_late));
        tokio::task::yield_now().await;
        assert!(!drop_task.is_finished());

        // A Drop arriving after register_logical_regions inserted logical_late (while physical is
        // still Follower and the guard is held) must also wait until Leader promotion completes.
        let server_late = server.clone();
        let mut late_drop_task = tokio::spawn(async move {
            server_late
                .handle_request(logical_late, drop_request())
                .await
        });
        if let Ok(res) = tokio::time::timeout(Duration::from_millis(200), &mut late_drop_task).await
        {
            panic!("late_drop_task finished before Leader promotion completed: {res:?}");
        }

        server
            .set_region_role(physical, RegionRole::Leader)
            .unwrap();
        drop(guard);

        assert_eq!(
            0,
            tokio::time::timeout(Duration::from_secs(10), drop_task)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .affected_rows
        );
        assert_eq!(
            0,
            tokio::time::timeout(Duration::from_secs(10), late_drop_task)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .affected_rows
        );
        assert!(metric.loaded_logical_regions(physical).is_empty());
        assert_eq!(
            0,
            server
                .handle_request(physical, drop_request())
                .await
                .unwrap()
                .affected_rows
        );

        // After initialization finishes, dropping an absent region succeeds as before.
        assert_eq!(
            0,
            server
                .handle_request(RegionId::new(99, 0), drop_request())
                .await
                .unwrap()
                .affected_rows
        );
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_drop_logical_region_while_registering_logical_regions() {
        use std::sync::atomic::AtomicBool;

        use object_store::layers::mock::{Buffer, BytesRange, MockLayerBuilder, RpRead, oio};
        use tokio::sync::Notify;

        struct GatedReader {
            inner: oio::Reader,
            gate_open: Arc<AtomicBool>,
            entered: Arc<Notify>,
            release: Arc<Notify>,
        }

        impl oio::Read for GatedReader {
            fn check_range(&self, range: BytesRange) -> object_store::Result<()> {
                self.inner.check_range(range)
            }

            async fn open(
                &self,
                range: BytesRange,
            ) -> object_store::Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
                if self.gate_open.swap(false, Ordering::SeqCst) {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                self.inner.open(range).await
            }

            async fn read(&self, range: BytesRange) -> object_store::Result<(RpRead, Buffer)> {
                if self.gate_open.swap(false, Ordering::SeqCst) {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                self.inner.read(range).await
            }
        }

        let gate_open = Arc::new(AtomicBool::new(false));
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mock_layer = MockLayerBuilder::default()
            .reader_factory(Arc::new({
                let gate_open = gate_open.clone();
                let entered = entered.clone();
                let release = release.clone();
                move |path, _args, inner| {
                    if path.ends_with(".parquet") {
                        Box::new(GatedReader {
                            inner,
                            gate_open: gate_open.clone(),
                            entered: entered.clone(),
                            release: release.clone(),
                        })
                    } else {
                        inner
                    }
                }
            }))
            .build()
            .unwrap();

        let mut env = TestEnv::with_prefix("region-server-bg-init-window-b")
            .await
            .with_mock_layer(mock_layer);
        let mito = env
            .create_engine(MitoConfig {
                sst_meta_cache_size: common_base::readable_size::ReadableSize(0),
                vector_cache_size: common_base::readable_size::ReadableSize(0),
                page_cache_size: common_base::readable_size::ReadableSize(0),
                selector_result_cache_size: common_base::readable_size::ReadableSize(0),
                range_result_cache_size: common_base::readable_size::ReadableSize(0),
                prefilter_result_cache_size: common_base::readable_size::ReadableSize(0),
                ..MitoConfig::default()
            })
            .await;
        let metric = Arc::new(
            MetricEngine::try_new(mito.clone(), metric_engine::config::EngineConfig::default())
                .unwrap(),
        );
        let mut server = mock_region_server();
        server.register_engine(metric.clone());
        let physical = RegionId::new(10, 0);
        let logical = RegionId::new(11, 0);
        let mut create = metric_physical_create_request("bg-init-window-b/10/".to_string());
        server
            .handle_request(physical, RegionRequest::Create(create.clone()))
            .await
            .unwrap();
        create.table_dir = "bg-init-window-b/11/".to_string();
        create.options = HashMap::from([(
            store_api::metric_engine_consts::LOGICAL_TABLE_METADATA_KEY.to_string(),
            physical.as_u64().to_string(),
        )]);
        server
            .handle_request(logical, RegionRequest::Create(create))
            .await
            .unwrap();
        // Flush the metadata region to a parquet file via Close(flush_on_close: true) so
        // `register_logical_regions` reads it from object storage.
        server
            .handle_request(
                physical,
                RegionRequest::Close(RegionCloseRequest {
                    flush_on_close: true,
                }),
            )
            .await
            .unwrap();
        metric
            .handle_request(
                physical,
                RegionRequest::Open(RegionOpenRequest {
                    engine: METRIC_ENGINE_NAME.to_string(),
                    table_dir: "bg-init-window-b/10/".to_string(),
                    path_type: PathType::Bare,
                    options: HashMap::from([(
                        store_api::metric_engine_consts::PHYSICAL_TABLE_METADATA_KEY.to_string(),
                        String::new(),
                    )]),
                    skip_wal_replay: false,
                    checkpoint: None,
                    requirements: Default::default(),
                }),
            )
            .await
            .unwrap();

        // Simulate `phy` having just been inserted into `region_map` while `register_logical_regions`
        // is still running during startup background initialization.
        assert!(!server.inner.region_map.contains_key(&logical));
        server.inner.region_map.insert(
            physical,
            RegionEngineWithStatus::Registering(metric.clone()),
        );
        let guard = server.track_region_initialization([physical]);
        gate_open.store(true, Ordering::SeqCst);

        let server_clone = server.clone();
        let metric_clone: RegionEngineRef = metric.clone();
        let set_ready = tokio::spawn(async move {
            server_clone
                .inner
                .set_region_status_ready(
                    physical,
                    metric_clone,
                    RegionChange::Register(RegionAttribute::Metric { physical: true }),
                )
                .await
        });

        tokio::time::timeout(Duration::from_secs(10), entered.notified())
            .await
            .unwrap();
        assert!(matches!(
            server.inner.region_map.get(&physical).as_deref(),
            Some(RegionEngineWithStatus::Ready(_))
        ));
        assert!(!server.inner.region_map.contains_key(&logical));
        assert!(server.has_initializing_regions());
        server
            .set_region_role(physical, RegionRole::Leader)
            .unwrap();

        let server_clone = server.clone();
        let drop_task = tokio::spawn(async move {
            server_clone
                .handle_request(
                    logical,
                    RegionRequest::Drop(RegionDropRequest {
                        fast_path: false,
                        force: false,
                        partial_drop: false,
                    }),
                )
                .await
        });
        tokio::task::yield_now().await;
        assert!(!drop_task.is_finished());

        release.notify_one();
        set_ready.await.unwrap().unwrap();
        assert!(!server.has_initializing_regions());
        drop(guard);

        assert_eq!(
            0,
            tokio::time::timeout(Duration::from_secs(10), drop_task)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .affected_rows
        );
        assert!(metric.loaded_logical_regions(physical).is_empty());
        assert!(!server.inner.region_map.contains_key(&logical));
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_get_engine_drop_during_background_initialization() {
        let mut server = mock_region_server();
        let (engine, mut receiver) = MockRegionEngine::new(MITO_ENGINE_NAME);
        server.register_engine(engine.clone());
        let queued = RegionId::new(1, 1);
        let ready = RegionId::new(1, 2);
        server
            .inner
            .region_map
            .insert(ready, RegionEngineWithStatus::Ready(engine.clone()));

        let guard = server.track_region_initialization([queued]);
        // Already-ready regions remain droppable immediately while other regions initialize.
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            server.handle_request(
                ready,
                RegionRequest::Drop(RegionDropRequest {
                    fast_path: false,
                    force: false,
                    partial_drop: false,
                }),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(0, response.affected_rows);
        let (dropped_region_id, req) = receiver.try_recv().unwrap();
        assert_eq!(ready, dropped_region_id);
        assert!(matches!(req, RegionRequest::Drop(_)));
        assert!(server.has_initializing_regions());
        drop(guard);
    }

    #[tokio::test]
    async fn test_drop_waits_past_retry_window_for_concurrent_waiters() {
        let mut server = mock_region_server();
        let (engine, mut receiver) = MockRegionEngine::new(MITO_ENGINE_NAME);
        server.register_engine(engine.clone());
        let queued = RegionId::new(1, 1);
        let logical_a = RegionId::new(2, 0);
        let logical_b = RegionId::new(3, 0);
        let drop_req = || {
            RegionRequest::Drop(RegionDropRequest {
                fast_path: false,
                force: false,
                partial_drop: false,
            })
        };

        let guard = server.track_region_initialization([queued]);
        let server_a = server.clone();
        let server_b = server.clone();
        let drop_a =
            tokio::spawn(async move { server_a.handle_request(logical_a, drop_req()).await });
        let drop_b =
            tokio::spawn(async move { server_b.handle_request(logical_b, drop_req()).await });

        // Hold initialization open longer than DropTableProcedure's default ~4 s retry window.
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(!drop_a.is_finished());
        assert!(!drop_b.is_finished());

        server
            .inner
            .region_map
            .insert(logical_a, RegionEngineWithStatus::Ready(engine.clone()));
        server
            .inner
            .region_map
            .insert(logical_b, RegionEngineWithStatus::Ready(engine.clone()));
        server
            .inner
            .set_region_status_ready(
                queued,
                engine,
                RegionChange::Register(RegionAttribute::Mito),
            )
            .await
            .unwrap();
        assert!(!server.has_initializing_regions());
        drop(guard);

        assert_eq!(0, drop_a.await.unwrap().unwrap().affected_rows);
        assert_eq!(0, drop_b.await.unwrap().unwrap().affected_rows);
        let mut dropped = Vec::new();
        while let Ok((region_id, req)) = receiver.try_recv() {
            assert!(matches!(req, RegionRequest::Drop(_)));
            dropped.push(region_id);
        }
        dropped.sort_unstable();
        assert_eq!(vec![logical_a, logical_b], dropped);
    }

    #[tokio::test]
    async fn test_drop_replay_for_already_deleted_region_waits_for_init() {
        let mut server = mock_region_server();
        let (engine, mut receiver) = MockRegionEngine::new(MITO_ENGINE_NAME);
        server.register_engine(engine.clone());
        let unrelated = RegionId::new(1, 1);
        let deleted = RegionId::new(2, 0);

        let guard = server.track_region_initialization([unrelated]);
        let server_clone = server.clone();
        let drop_task = tokio::spawn(async move {
            server_clone
                .handle_request(
                    deleted,
                    RegionRequest::Drop(RegionDropRequest {
                        fast_path: false,
                        force: false,
                        partial_drop: false,
                    }),
                )
                .await
        });

        // Stay pending past the default ~4 s retry window instead of returning RegionBusy.
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(!drop_task.is_finished());

        server
            .inner
            .set_region_status_ready(
                unrelated,
                engine,
                RegionChange::Register(RegionAttribute::Mito),
            )
            .await
            .unwrap();
        assert!(!server.has_initializing_regions());
        drop(guard);

        assert_eq!(0, drop_task.await.unwrap().unwrap().affected_rows);
        assert!(receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_drop_waiter_unblocks_when_initialization_fails_or_is_cancelled() {
        let mut server = mock_region_server();
        let (engine, mut receiver) = MockRegionEngine::new(MITO_ENGINE_NAME);
        let engine: RegionEngineRef = engine;
        server.register_engine(engine.clone());
        let drop_req = || {
            RegionRequest::Drop(RegionDropRequest {
                fast_path: false,
                force: false,
                partial_drop: false,
            })
        };

        // Case 1: per-region open failure clears the last entry via unset_region_status.
        let failing = RegionId::new(1, 1);
        let absent = RegionId::new(2, 0);
        let guard = server.track_region_initialization([failing]);
        let server_clone = server.clone();
        let drop_task =
            tokio::spawn(async move { server_clone.handle_request(absent, drop_req()).await });
        tokio::task::yield_now().await;
        assert!(!drop_task.is_finished());

        server.inner.unset_region_status(
            failing,
            &engine,
            RegionChange::Register(RegionAttribute::Mito),
        );
        assert!(!server.has_initializing_regions());
        drop(guard);
        assert_eq!(
            0,
            tokio::time::timeout(Duration::from_secs(5), drop_task)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .affected_rows
        );

        // Case 2: startup failure or cancellation drops the guard with entries still tracked.
        let queued_a = RegionId::new(3, 0);
        let queued_b = RegionId::new(4, 0);
        let absent_a = RegionId::new(5, 0);
        let absent_b = RegionId::new(6, 0);
        let guard = server.track_region_initialization([queued_a, queued_b]);
        let server_a = server.clone();
        let server_b = server.clone();
        let drop_a =
            tokio::spawn(async move { server_a.handle_request(absent_a, drop_req()).await });
        let drop_b =
            tokio::spawn(async move { server_b.handle_request(absent_b, drop_req()).await });
        tokio::task::yield_now().await;
        assert!(!drop_a.is_finished());
        assert!(!drop_b.is_finished());

        drop(guard);
        assert!(!server.has_initializing_regions());
        assert_eq!(
            0,
            tokio::time::timeout(Duration::from_secs(5), drop_a)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .affected_rows
        );
        assert_eq!(
            0,
            tokio::time::timeout(Duration::from_secs(5), drop_b)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .affected_rows
        );
        assert!(receiver.try_recv().is_err());
    }
}
