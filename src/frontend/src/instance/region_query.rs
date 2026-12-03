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
use std::sync::Arc;
use std::time::Instant;

use api::v1::region::{RegionRequestHeader, RemoteDynFilterUnregister, RemoteDynFilterUpdate};
use async_trait::async_trait;
use client::region::{
    build_remote_dyn_filter_unregister_request, build_remote_dyn_filter_update_request,
};
use common_error::ext::BoxedError;
use common_meta::node_manager::NodeManagerRef;
use common_meta::peer::Peer;
use common_meta::rpc::router::convert_to_region_leader_map;
use common_query::request::{BatchScanEstimateRequest, QueryRequest};
use common_telemetry::tracing_context::TracingContext;
use common_time::util as time_util;
use futures::future::join_all;
use partition::manager::PartitionRuleManagerRef;
use query::dist_plan::{
    RegionStatSnapshotCache, RegionStatSnapshotCacheRef, estimate_heartbeat_uniform_rows,
    merge_all_or_nothing_region_estimates, query_context_has_sequence_or_flow_fences,
    remote_plan_row_bound,
};
use query::error::{RegionQuerySnafu, Result as QueryResult};
use query::options::JoinEstimateMode;
use query::region_query::{RegionQueryHandler, RegionQueryTarget, RegionScanEstimateContext};
use session::ReadPreference;
use snafu::ResultExt;
use store_api::storage::RegionId;
use tokio::time::Instant as TokioInstant;

use crate::error::{FindRegionPeerSnafu, RequestQuerySnafu, Result};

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
        if ctx.options.mode == JoinEstimateMode::Off
            || ctx.read_preference != ReadPreference::Leader
            || query_context_has_sequence_or_flow_fences(ctx.query_ctx)
        {
            return None;
        }
        if ctx.regions.is_empty() {
            return Some(0);
        }

        // Reject duplicate region ids up front before sending any request.
        let unique_check: HashSet<RegionId> = ctx.regions.iter().copied().collect();
        if unique_check.len() != ctx.regions.len() {
            return None;
        }

        // Group selected regions by leader Peer in O(R) using the already-resolved table route.
        // If any selected region has no leader peer, abort the entire side without sending RPCs.
        let leader_map = convert_to_region_leader_map(&ctx.physical_table_route.region_routes);
        let mut peer_batches: BTreeMap<u64, (Peer, Vec<RegionId>)> = BTreeMap::new();
        for &region_id in ctx.regions {
            let peer = *leader_map.get(&region_id.region_number())?;
            peer_batches
                .entry(peer.id)
                .or_insert_with(|| (peer.clone(), Vec::new()))
                .1
                .push(region_id);
        }

        let per_region_cap = remote_plan_row_bound(ctx.plan);

        match ctx.options.mode {
            JoinEstimateMode::Off => None,
            JoinEstimateMode::HeartbeatUniform => {
                let now_millis = time_util::current_time_millis();
                let mut estimates = Vec::with_capacity(ctx.regions.len());
                for (peer_id, (_peer, peer_regions)) in peer_batches {
                    for region_id in peer_regions {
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
                if Instant::now() >= ctx.deadline {
                    return None;
                }
                let plan_arc = Arc::new(ctx.plan.clone());
                let table_schema = ctx.table_info.meta.schema.arrow_schema().clone();
                let table_id = ctx.table_info.table_id();
                let max_work_units = ctx.options.max_work_units_per_batch;
                let header = Some(RegionRequestHeader {
                    tracing_context: TracingContext::from_current_span().to_w3c(),
                    dbname: ctx.query_ctx.get_db_string(),
                    query_context: Some((ctx.query_ctx.as_ref()).into()),
                });
                let deadline = ctx.deadline;
                let peer_semaphore = ctx.peer_semaphore;

                let tasks = peer_batches
                    .into_values()
                    .map(|(peer, peer_regions)| {
                        let node_manager = self.node_manager.clone();
                        let header = header.clone();
                        let table_schema = table_schema.clone();
                        let plan_arc = plan_arc.clone();
                        async move {
                            let Ok(Ok(_permit)) = tokio::time::timeout_at(
                                TokioInstant::from_std(deadline),
                                peer_semaphore.acquire(),
                            )
                            .await
                            else {
                                return Vec::new();
                            };
                            let remaining = deadline.saturating_duration_since(Instant::now());
                            if remaining.is_zero() {
                                return Vec::new();
                            }
                            let datanode = node_manager.datanode(&peer).await;
                            datanode
                                .handle_batch_estimate(BatchScanEstimateRequest {
                                    header,
                                    table_id,
                                    table_schema,
                                    region_ids: peer_regions,
                                    plan: plan_arc,
                                    timeout: remaining,
                                    max_work_units: Some(max_work_units),
                                })
                                .await
                                .unwrap_or_default()
                        }
                    })
                    .collect::<Vec<_>>();

                let all_responses = join_all(tasks).await.into_iter().flatten();
                merge_all_or_nothing_region_estimates(ctx.regions, all_responses, per_region_cap)
            }
        }
    }
}
