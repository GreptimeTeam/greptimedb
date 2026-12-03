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

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use api::v1::SemanticType;
use api::v1::region::{RegionRequestHeader, RemoteDynFilterUnregister, RemoteDynFilterUpdate};
use async_trait::async_trait;
use catalog::information_schema::InformationExtensionRef;
use client::region::{
    build_remote_dyn_filter_unregister_request, build_remote_dyn_filter_update_request,
};
use common_error::ext::BoxedError;
use common_meta::distributed_time_constants::default_distributed_time_constants;
use common_meta::node_manager::NodeManagerRef;
use common_meta::peer::Peer;
use common_query::request::{BatchScanEstimateRequest, QueryRequest};
use common_telemetry::tracing_context::TracingContext;
use common_telemetry::warn;
use common_time::util as time_util;
use futures::future::join_all;
use partition::manager::PartitionRuleManagerRef;
use query::dist_plan::{
    RegionStatSnapshotCache, RegionStatSnapshotCacheRef, estimate_heartbeat_uniform_rows,
    merge_all_or_nothing_region_estimates, query_context_has_sequence_or_flow_fences,
    remote_scan_estimate_cap,
};
use query::error::{RegionQuerySnafu, Result as QueryResult};
use query::options::{JoinEstimateMode, JoinEstimateRuntimeOverride};
use query::region_query::{RegionQueryHandler, RegionQueryTarget, RegionScanEstimateContext};
use session::ReadPreference;
use snafu::ResultExt;
use store_api::region_engine::ScanColumnBinding;
use store_api::storage::RegionId;
use table::metadata::TableInfo;
use tokio::time::Instant as TokioInstant;
use tokio_util::task::AbortOnDropHandle;

use crate::error::{FindRegionPeerSnafu, RequestQuerySnafu, Result};

pub(crate) struct RegionStatRefresh {
    source: InformationExtensionRef,
    cache: RegionStatSnapshotCacheRef,
    mode: JoinEstimateMode,
    runtime_override: Option<JoinEstimateRuntimeOverride>,
    interval: Duration,
    task: Mutex<Option<AbortOnDropHandle<()>>>,
}

impl RegionStatRefresh {
    pub(crate) fn new(
        source: InformationExtensionRef,
        cache: RegionStatSnapshotCacheRef,
        mode: JoinEstimateMode,
        runtime_override: Option<JoinEstimateRuntimeOverride>,
    ) -> Self {
        Self {
            source,
            cache,
            mode,
            runtime_override,
            interval: default_distributed_time_constants().heartbeat_interval,
            task: Mutex::new(None),
        }
    }

    pub(crate) fn start(&self) {
        let mut task = self.task.lock().unwrap();
        if task.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        let source = self.source.clone();
        let cache = self.cache.clone();
        let configured_mode = self.mode;
        let runtime_override = self.runtime_override.clone();
        let interval = self.interval;
        *task = Some(AbortOnDropHandle::new(common_runtime::spawn_global(
            async move {
                loop {
                    let mode = runtime_override
                        .as_ref()
                        .and_then(JoinEstimateRuntimeOverride::get)
                        .map_or(configured_mode, |options| options.mode);
                    if mode == JoinEstimateMode::HeartbeatUniform {
                        // The metadata client bounds individual RPCs. Let all pages complete before
                        // publishing the new snapshot and scheduling the next refresh.
                        match source.latest_datanode_stats().await {
                            Ok(stats) => cache.replace_datanode_stats(&stats),
                            Err(err) => {
                                warn!(err; "Failed to refresh join estimate region statistics")
                            }
                        }
                    }
                    tokio::time::sleep(interval).await;
                }
            },
        )));
    }

    pub(crate) async fn stop(&self) {
        let task = self.task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            if let Err(err) = task.await
                && !err.is_cancelled()
            {
                warn!(err; "Failed to stop join estimate region statistics refresh");
            }
        }
    }
}

pub(crate) struct FrontendRegionQueryHandler {
    partition_manager: PartitionRuleManagerRef,
    node_manager: NodeManagerRef,
    region_stat_cache: RegionStatSnapshotCacheRef,
}

impl FrontendRegionQueryHandler {
    #[allow(dead_code)]
    pub fn arc(
        partition_manager: PartitionRuleManagerRef,
        node_manager: NodeManagerRef,
    ) -> Arc<Self> {
        Self::arc_with_stat_cache(
            partition_manager,
            node_manager,
            Arc::new(RegionStatSnapshotCache::new()),
        )
    }

    pub fn arc_with_stat_cache(
        partition_manager: PartitionRuleManagerRef,
        node_manager: NodeManagerRef,
        region_stat_cache: RegionStatSnapshotCacheRef,
    ) -> Arc<Self> {
        Arc::new(Self {
            partition_manager,
            node_manager,
            region_stat_cache,
        })
    }
}

#[async_trait]
impl RegionQueryHandler for FrontendRegionQueryHandler {
    async fn select_target(
        &self,
        read_preference: ReadPreference,
        region_id: store_api::storage::RegionId,
    ) -> QueryResult<RegionQueryTarget> {
        self.select_target_inner(read_preference, region_id)
            .await
            .map_err(BoxedError::new)
            .context(RegionQuerySnafu)
    }

    async fn do_get(
        &self,
        target: &RegionQueryTarget,
        request: QueryRequest,
    ) -> QueryResult<common_recordbatch::SendableRecordBatchStream> {
        self.do_get_inner(target, request)
            .await
            .map_err(BoxedError::new)
            .context(RegionQuerySnafu)
    }

    async fn handle_remote_dyn_filter_update(
        &self,
        target: &RegionQueryTarget,
        query_id: String,
        update: RemoteDynFilterUpdate,
    ) -> QueryResult<()> {
        self.handle_remote_dyn_filter_update_inner(target, query_id, update)
            .await
            .map_err(BoxedError::new)
            .context(RegionQuerySnafu)
    }

    async fn handle_remote_dyn_filter_unregister(
        &self,
        target: &RegionQueryTarget,
        query_id: String,
        unregister: RemoteDynFilterUnregister,
    ) -> QueryResult<()> {
        self.handle_remote_dyn_filter_unregister_inner(target, query_id, unregister)
            .await
            .map_err(BoxedError::new)
            .context(RegionQuerySnafu)
    }

    async fn estimate_region_scan_rows(&self, ctx: RegionScanEstimateContext<'_>) -> Option<usize> {
        self.estimate_region_scan_rows_inner(ctx).await
    }
}

impl FrontendRegionQueryHandler {
    async fn select_target_inner(
        &self,
        read_preference: ReadPreference,
        region_id: store_api::storage::RegionId,
    ) -> Result<RegionQueryTarget> {
        let peer = self
            .partition_manager
            .find_region_leader(region_id)
            .await
            .context(FindRegionPeerSnafu {
                region_id,
                read_preference,
            })?;

        Ok(RegionQueryTarget::new(peer))
    }

    async fn do_get_inner(
        &self,
        target: &RegionQueryTarget,
        request: QueryRequest,
    ) -> Result<common_recordbatch::SendableRecordBatchStream> {
        self.node_manager
            .datanode(target.peer())
            .await
            .handle_query(request)
            .await
            .context(RequestQuerySnafu)
    }

    async fn handle_remote_dyn_filter_update_inner(
        &self,
        target: &RegionQueryTarget,
        query_id: String,
        update: RemoteDynFilterUpdate,
    ) -> Result<()> {
        let client = self.node_manager.datanode(target.peer()).await;
        client
            .handle(build_remote_dyn_filter_update_request(query_id, update))
            .await
            .context(RequestQuerySnafu)?;
        Ok(())
    }

    async fn handle_remote_dyn_filter_unregister_inner(
        &self,
        target: &RegionQueryTarget,
        query_id: String,
        unregister: RemoteDynFilterUnregister,
    ) -> Result<()> {
        let client = self.node_manager.datanode(target.peer()).await;
        client
            .handle(build_remote_dyn_filter_unregister_request(
                query_id, unregister,
            ))
            .await
            .context(RequestQuerySnafu)?;
        Ok(())
    }

    async fn estimate_region_scan_rows_inner(
        &self,
        ctx: RegionScanEstimateContext<'_>,
    ) -> Option<usize> {
        let deadline = ctx.deadline;
        if ctx.options.mode == JoinEstimateMode::Off
            || Instant::now() >= deadline
            || ctx.read_preference != ReadPreference::Leader
            || query_context_has_sequence_or_flow_fences(ctx.query_ctx)
        {
            return None;
        }
        if ctx.regions.is_empty() {
            return Some(0);
        }

        let mut remaining = HashSet::with_capacity(ctx.regions.len());
        for &region_id in ctx.regions {
            if Instant::now() >= deadline || !remaining.insert(region_id) {
                return None;
            }
        }

        // Visit routes until all selected regions have a leader. A miss declines the whole side.
        let mut peer_batches: BTreeMap<u64, (Peer, Vec<RegionId>)> = BTreeMap::new();
        for route in &ctx.physical_table_route.region_routes {
            if Instant::now() >= deadline {
                return None;
            }
            let region_id = route.region.id;
            if !remaining.remove(&region_id) {
                continue;
            }
            let peer = route.leader_peer.as_ref()?;
            peer_batches
                .entry(peer.id)
                .or_insert_with(|| (peer.clone(), Vec::new()))
                .1
                .push(region_id);
            if remaining.is_empty() {
                break;
            }
        }
        if !remaining.is_empty() {
            return None;
        }

        let per_region_cap = remote_scan_estimate_cap(ctx.plan);

        let estimate = match ctx.options.mode {
            JoinEstimateMode::Off => None,
            JoinEstimateMode::HeartbeatUniform => {
                let now_millis = time_util::current_time_millis();
                let mut estimates = Vec::with_capacity(ctx.regions.len());
                for (peer_id, (_peer, peer_regions)) in peer_batches {
                    for region_id in peer_regions {
                        if Instant::now() >= deadline {
                            return None;
                        }
                        let entry = self.region_stat_cache.get(peer_id, region_id)?;
                        let rows = estimate_heartbeat_uniform_rows(
                            &entry,
                            now_millis,
                            ctx.options.max_heartbeat_stat_age,
                            ctx.table_info,
                            ctx.plan,
                        )?;
                        estimates.push((region_id, Some(rows)));
                    }
                }
                merge_all_or_nothing_region_estimates(ctx.regions, estimates, per_region_cap)
            }
            JoinEstimateMode::BatchedRpc => {
                let column_bindings = scan_column_bindings(ctx.table_info, deadline)?;
                let plan_arc = Arc::new(ctx.plan.clone());
                let table_schema = ctx.table_info.meta.schema.arrow_schema().clone();
                let table_id = ctx.table_info.table_id();
                let max_work_units = ctx.options.max_work_units_per_batch;
                let header = Some(RegionRequestHeader {
                    tracing_context: TracingContext::from_current_span().to_w3c(),
                    dbname: ctx.query_ctx.get_db_string(),
                    query_context: Some((ctx.query_ctx.as_ref()).into()),
                });
                let peer_semaphore = ctx.peer_semaphore;

                let tasks = peer_batches
                    .into_values()
                    .map(|(peer, peer_regions)| {
                        let node_manager = self.node_manager.clone();
                        let header = header.clone();
                        let table_schema = table_schema.clone();
                        let column_bindings = column_bindings.clone();
                        let plan_arc = plan_arc.clone();
                        async move {
                            let Ok(_permit) = peer_semaphore.acquire().await else {
                                return Vec::new();
                            };
                            if Instant::now() >= deadline {
                                return Vec::new();
                            }
                            let datanode = node_manager.datanode(&peer).await;
                            if Instant::now() >= deadline {
                                return Vec::new();
                            }
                            datanode
                                .handle_batch_estimate(BatchScanEstimateRequest {
                                    header,
                                    table_id,
                                    table_schema,
                                    column_bindings,
                                    region_ids: peer_regions,
                                    plan: plan_arc,
                                    deadline,
                                    max_work_units: Some(max_work_units),
                                })
                                .await
                                .unwrap_or_default()
                        }
                    })
                    .collect::<Vec<_>>();

                let responses =
                    tokio::time::timeout_at(TokioInstant::from_std(deadline), join_all(tasks))
                        .await
                        .ok()?;
                merge_all_or_nothing_region_estimates(
                    ctx.regions,
                    responses.into_iter().flatten(),
                    per_region_cap,
                )
            }
        };
        estimate.filter(|_| Instant::now() < deadline)
    }
}

fn scan_column_bindings(
    table_info: &TableInfo,
    deadline: Instant,
) -> Option<Arc<[ScanColumnBinding]>> {
    let meta = &table_info.meta;
    let columns = meta.schema.column_schemas();
    // Older table metadata can omit column IDs. The schema index alone cannot identify a column.
    if Instant::now() >= deadline || meta.column_ids.len() != columns.len() {
        return None;
    }
    let mut bindings = Vec::with_capacity(columns.len());
    for (column, &column_id) in columns.iter().zip(&meta.column_ids) {
        if Instant::now() >= deadline {
            return None;
        }
        bindings.push(ScanColumnBinding {
            column_id,
            semantic_type: if column.is_time_index() {
                SemanticType::Timestamp
            } else {
                SemanticType::Field
            },
        });
    }
    for &index in &meta.primary_key_indices {
        if Instant::now() >= deadline {
            return None;
        }
        let binding = bindings.get_mut(index)?;
        if binding.semantic_type == SemanticType::Field {
            binding.semantic_type = SemanticType::Tag;
        }
    }
    (Instant::now() < deadline).then(|| bindings.into())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use api::region::RegionResponse;
    use api::v1::region::RegionRequest;
    use catalog::information_schema::{DatanodeInspectRequest, InformationExtension};
    use common_meta::cluster::NodeInfo;
    use common_meta::datanode::{RegionStat, Stat};
    use common_meta::error::Result as MetaResult;
    use common_meta::key::flow::flow_state::FlowStat;
    use common_meta::key::table_route::PhysicalTableRouteValue;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::node_manager::{
        Datanode, DatanodeManager, DatanodeRef, FlownodeManager, FlownodeRef,
    };
    use common_meta::rpc::router::{Region, RegionRoute};
    use common_procedure::ProcedureInfo;
    use common_recordbatch::SendableRecordBatchStream;
    use datafusion_expr::LogicalPlanBuilder;
    use partition::manager::PartitionRuleManager;
    use query::options::JoinEstimateOptions;
    use session::context::QueryContext;
    use table::metadata::{TableInfoBuilder, TableMeta};
    use tokio::sync::Semaphore;

    use super::*;

    #[derive(Default)]
    struct SlowLookup {
        started: AtomicBool,
        completed: AtomicBool,
    }

    #[async_trait]
    impl DatanodeManager for SlowLookup {
        async fn datanode(&self, _peer: &Peer) -> DatanodeRef {
            self.started.store(true, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(120)).await;
            self.completed.store(true, Ordering::Relaxed);
            Arc::new(EstimateDatanode)
        }
    }

    #[async_trait]
    impl FlownodeManager for SlowLookup {
        async fn flownode(&self, _peer: &Peer) -> FlownodeRef {
            unreachable!()
        }
    }

    struct EstimateDatanode;

    #[async_trait]
    impl Datanode for EstimateDatanode {
        async fn handle_request(&self, _request: Arc<RegionRequest>) -> MetaResult<RegionResponse> {
            unreachable!()
        }

        async fn handle_query(
            &self,
            _request: QueryRequest,
        ) -> MetaResult<SendableRecordBatchStream> {
            unreachable!()
        }

        async fn handle_batch_estimate(
            &self,
            request: BatchScanEstimateRequest,
        ) -> MetaResult<Vec<(RegionId, Option<u64>)>> {
            Ok(request
                .region_ids
                .into_iter()
                .map(|id| (id, Some(1000)))
                .collect())
        }
    }

    #[tokio::test]
    async fn batch_deadline_includes_datanode_lookup() {
        let backend = Arc::new(MemoryKvBackend::new());
        let caches = cache::build_datanode_layered_cache_registry(backend.clone());
        let partition_manager = Arc::new(PartitionRuleManager::new(
            backend,
            caches.get().unwrap(),
            caches.get().unwrap(),
        ));
        let node_manager = Arc::new(SlowLookup::default());
        let handler = FrontendRegionQueryHandler::arc(partition_manager, node_manager.clone());
        let info = TableInfoBuilder::new("events", TableMeta::empty())
            .table_id(1024)
            .build()
            .unwrap();
        let region = RegionId::new(info.table_id(), 0);
        let route = PhysicalTableRouteValue::new(vec![RegionRoute {
            region: Region {
                id: region,
                ..Default::default()
            },
            leader_peer: Some(Peer::empty(1)),
            ..Default::default()
        }]);
        let plan = LogicalPlanBuilder::empty(false).build().unwrap();
        let query_ctx = QueryContext::arc();
        let semaphore = Arc::new(Semaphore::new(1));
        let options = JoinEstimateOptions::with_mode(JoinEstimateMode::BatchedRpc);

        let estimate = handler
            .estimate_region_scan_rows(RegionScanEstimateContext {
                options: &options,
                read_preference: ReadPreference::Leader,
                physical_table_route: &route,
                table_info: &info,
                regions: &[region],
                plan: &plan,
                query_ctx: &query_ctx,
                deadline: Instant::now() + Duration::from_millis(40),
                peer_semaphore: &semaphore,
            })
            .await;
        assert_eq!(estimate, None);
        assert!(node_manager.started.load(Ordering::Relaxed));
        assert!(!node_manager.completed.load(Ordering::Relaxed));
    }

    struct SlowStatSource(Stat);

    #[async_trait]
    impl InformationExtension for SlowStatSource {
        type Error = catalog::error::Error;

        async fn nodes(&self) -> catalog::error::Result<Vec<NodeInfo>> {
            unreachable!()
        }

        async fn procedures(&self) -> catalog::error::Result<Vec<(String, ProcedureInfo)>> {
            unreachable!()
        }

        async fn region_stats(&self) -> catalog::error::Result<Vec<RegionStat>> {
            unreachable!()
        }

        async fn latest_datanode_stats(&self) -> catalog::error::Result<Vec<Stat>> {
            tokio::time::sleep(Duration::from_millis(40)).await;
            Ok(vec![self.0.clone()])
        }

        async fn flow_stats(&self) -> catalog::error::Result<Option<FlowStat>> {
            unreachable!()
        }

        async fn inspect_datanode(
            &self,
            _request: DatanodeInspectRequest,
        ) -> catalog::error::Result<SendableRecordBatchStream> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn heartbeat_refresh_can_exceed_poll_interval() {
        let region = RegionId::new(1024, 0);
        let region_stat = RegionStat::from(&api::v1::meta::RegionStat {
            region_id: region.as_u64(),
            engine: "mito".to_string(),
            role: api::v1::meta::RegionRole::Leader as i32,
            ..Default::default()
        });
        let source = Arc::new(SlowStatSource(Stat {
            id: 1,
            region_stats: vec![region_stat],
            ..Default::default()
        }));
        let cache = Arc::new(RegionStatSnapshotCache::new());
        let mut refresh = RegionStatRefresh::new(
            source,
            cache.clone(),
            JoinEstimateMode::HeartbeatUniform,
            None,
        );
        refresh.interval = Duration::from_millis(10);
        refresh.start();

        let refreshed = tokio::time::timeout(Duration::from_secs(2), async {
            while cache.get(1, region).is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        refresh.stop().await;
        refreshed.expect("heartbeat refresh should publish after the interval elapses");
    }
}
