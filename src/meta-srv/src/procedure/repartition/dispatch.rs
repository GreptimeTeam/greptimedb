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

use std::any::Any;
use std::collections::HashMap;
use std::time::Instant;

use api::v1::region::{OpenRequest, RegionRequest, RegionRequestHeader, region_request};
use common_meta::ddl::utils::add_peer_context_if_needed;
use common_meta::distributed_time_constants::default_distributed_time_constants;
use common_meta::region_keeper::OperatingRegionGuard;
use common_meta::rpc::router::RegionRoute;
use common_meta::wal_provider::serialize_wal_options;
use common_procedure::{Context as ProcedureContext, ProcedureId, ProcedureWithId, Status};
use common_telemetry::info;
use common_telemetry::tracing_context::TracingContext;
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::metric_engine_consts::METRIC_ENGINE_NAME;
use store_api::storage::RegionId;

use crate::error::{self, Result};
use crate::procedure::repartition::collect::{
    Collect, GroupOutcome, ProcedureMeta, wait_for_group,
};
use crate::procedure::repartition::group::sync_region::request_heartbeats;
use crate::procedure::repartition::group::{
    PrivateSplit, RepartitionGroupProcedure, region_routes,
};
use crate::procedure::repartition::plan::{
    RepartitionPlanEntry, SourceRegionDescriptor, TargetRegionDescriptor,
};
use crate::procedure::repartition::repartition_end::RepartitionEnd;
use crate::procedure::repartition::utils::{get_datanode_table_value, is_private_split_committed};
use crate::procedure::repartition::{self, Context, State};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Dispatch;

pub(crate) fn build_region_mapping(
    source_regions: &[SourceRegionDescriptor],
    target_regions: &[TargetRegionDescriptor],
    transition_map: &[Vec<usize>],
) -> HashMap<RegionId, Vec<RegionId>> {
    transition_map
        .iter()
        .enumerate()
        .map(|(source_idx, indices)| {
            let source_region = source_regions[source_idx].region_id();
            let target_regions = indices
                .iter()
                .map(|&target_idx| target_regions[target_idx].region_id)
                .collect::<Vec<_>>();
            (source_region, target_regions)
        })
        .collect::<HashMap<RegionId, _>>()
}

impl Dispatch {
    fn group_context(
        ctx: &Context,
        parent_id: ProcedureId,
        plan: &RepartitionPlanEntry,
        sync_region: bool,
    ) -> repartition::group::PersistentContext {
        let region_mapping = build_region_mapping(
            &plan.source_regions,
            &plan.target_regions,
            &plan.transition_map,
        );
        repartition::group::PersistentContext::new(
            plan.group_id,
            parent_id,
            ctx.persistent_ctx.table_id,
            ctx.persistent_ctx.catalog_name.clone(),
            ctx.persistent_ctx.schema_name.clone(),
            ctx.persistent_ctx.table_name.clone(),
            plan.source_regions.clone(),
            plan.target_regions.clone(),
            region_mapping,
            sync_region,
            plan.allocated_region_ids.clone(),
            plan.pending_deallocate_region_ids.clone(),
            ctx.persistent_ctx.timeout,
        )
    }

    pub(crate) fn private_split(
        ctx: &mut Context,
        procedure_ctx: &ProcedureContext,
        split: PrivateSplit,
    ) -> Result<(Box<dyn State>, Status)> {
        let plan = &ctx.persistent_ctx.plans[0];
        let persistent = Self::group_context(ctx, procedure_ctx.procedure_id, plan, false);
        let guards =
            Context::register_operating_regions(&ctx.memory_region_keeper, &split.target_routes)?;
        let target_routes = split.target_routes.clone();
        let group = RepartitionGroupProcedure::new(persistent, ctx).with_private_split(split);
        let child = ProcedureWithId::with_random_id(Box::new(group));
        ctx.volatile_ctx.dispatch_start_time = Some(Instant::now());
        // The runner must persist the placement before it submits the child
        // that sends CREATE. Failed persistence cannot advance into CREATE.
        Ok((
            Box::new(CollectPrivateSplit {
                target_routes,
                guards,
                child_id: Some(child.id),
            }),
            Status::suspended(vec![child], true),
        ))
    }
}

/// Recovery never replays a base import into partially populated targets.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct CollectPrivateSplit {
    pub(crate) target_routes: Vec<RegionRoute>,
    #[serde(skip)]
    guards: Vec<OperatingRegionGuard>,
    #[serde(skip)]
    child_id: Option<ProcedureId>,
}

impl CollectPrivateSplit {
    /// A datanode that restarted between importing the delta and the CAS did not
    /// see its private target in the startup assignment. OPEN replays its WAL and
    /// is idempotent if the target is still open. Never recreate a published region.
    pub(crate) async fn open_published_targets(
        &self,
        ctx: &Context,
        routes: &[RegionRoute],
    ) -> Result<()> {
        // Use the current assignments, not the pre-CAS addresses persisted by the parent.
        let targets = routes.iter().filter(|route| {
            self.target_routes
                .iter()
                .any(|r| r.region.id == route.region.id)
        });
        let timeout = default_distributed_time_constants().region_lease;
        let results = join_all(targets.map(|route| async move {
            let result = tokio::time::timeout(timeout, Self::open_target(ctx, route)).await;
            // Each peer can receive its leader lease without waiting for the other.
            request_heartbeats(&ctx.mailbox, &ctx.server_addr, std::slice::from_ref(route));
            result.map_err(|_| {
                error::RetryLaterSnafu {
                    reason: format!(
                        "Timed out opening published split target {}",
                        route.region.id
                    ),
                }
                .build()
            })?
        }))
        .await;
        results.into_iter().collect()
    }

    async fn open_target(ctx: &Context, route: &RegionRoute) -> Result<()> {
        let peer = route.leader_peer.as_ref().context(error::NoLeaderSnafu)?;
        let id = route.region.id;
        let assignment =
            get_datanode_table_value(&ctx.table_metadata_manager, id.table_id(), peer.id).await?;
        // The group released its region locks before collection. A migration
        // between reading the route and the assignment requires a fresh lookup.
        ensure!(
            assignment.regions.contains(&id.region_number()),
            error::RetryLaterSnafu {
                reason: format!("Leader assignment changed for published split target {id}"),
            }
        );
        let info = assignment.region_info;
        let mut options = info.region_options;
        serialize_wal_options(&mut options, id, &info.region_wal_options).with_context(|_| {
            error::SerializeToJsonSnafu {
                input: format!("WAL options for split target {id}"),
            }
        })?;
        let request = RegionRequest {
            header: Some(RegionRequestHeader {
                tracing_context: TracingContext::from_current_span().to_w3c(),
                ..Default::default()
            }),
            body: Some(region_request::Body::Open(OpenRequest {
                region_id: id.as_u64(),
                engine: info.engine,
                path: info.region_storage_path,
                options,
            })),
        };
        ctx.node_manager
            .datanode(peer)
            .await
            .handle(request)
            .await
            .map_err(|err| add_peer_context_if_needed(peer.clone())(err))
            .context(error::AllocateRegionsSnafu {
                table_id: id.table_id(),
            })?;
        Ok(())
    }
}

#[async_trait::async_trait]
#[typetag::serde]
impl State for CollectPrivateSplit {
    async fn next(
        &mut self,
        ctx: &mut Context,
        procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        let plan = &ctx.persistent_ctx.plans[0];
        let source = plan.source_regions[0].region_id();
        let outcome = match self.child_id {
            Some(id) => wait_for_group(procedure_ctx, id, plan.group_id).await,
            None => Ok(GroupOutcome::Unknown),
        };
        let succeeded = matches!(outcome, Ok(GroupOutcome::Succeeded));
        if succeeded && let Some(start) = ctx.volatile_ctx.dispatch_start_time.take() {
            ctx.update_finish_groups_elapsed(start.elapsed());
        }
        // Keep the private leases until we read the publication result, but
        // release them on every exit, including a failed read and rollback.
        let guards = std::mem::take(&mut self.guards);
        // A child may have committed but lost its reply, or been discarded
        // on restart. Only the route CAS decides whether to keep the targets.
        let current = ctx.get_table_route_value().await?;
        let routes = region_routes(ctx.persistent_ctx.table_id, &current)?;
        let committed = is_private_split_committed(routes, source, &self.target_routes)?;
        drop(guards);
        if committed {
            if !succeeded {
                ctx.invalidate_table_cache().await?;
            }
            self.open_published_targets(ctx, routes).await?;
            // The source was removed by the CAS. Never run the legacy
            // deallocator, which may drop a source before removing its route.
            return Ok((Box::new(RepartitionEnd), Status::executing(false)));
        }
        if let GroupOutcome::Failed(reason) = outcome? {
            return error::UnexpectedSnafu { violated: reason }.fail();
        }
        error::UnexpectedSnafu {
            violated: "Private split interrupted before cutover",
        }
        .fail()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[async_trait::async_trait]
#[typetag::serde]
impl State for Dispatch {
    async fn next(
        &mut self,
        ctx: &mut Context,
        procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        ctx.volatile_ctx.dispatch_start_time = Some(Instant::now());
        let table_id = ctx.persistent_ctx.table_id;
        let table_info_value = ctx.get_table_info_value().await?;
        let table_engine = table_info_value.table_info.meta.engine;
        let sync_region = table_engine == METRIC_ENGINE_NAME;
        let plan_count = ctx.persistent_ctx.plans.len();
        let mut procedures = Vec::with_capacity(plan_count);
        let mut procedure_metas = Vec::with_capacity(plan_count);
        for (plan_index, plan) in ctx.persistent_ctx.plans.iter().enumerate() {
            let persistent_ctx =
                Self::group_context(ctx, procedure_ctx.procedure_id, plan, sync_region);

            let group_procedure = RepartitionGroupProcedure::new(persistent_ctx, ctx);
            let procedure = ProcedureWithId::with_random_id(Box::new(group_procedure));
            procedure_metas.push(ProcedureMeta {
                plan_index,
                group_id: plan.group_id,
                procedure_id: procedure.id,
            });
            procedures.push(procedure);
        }

        let group_ids: Vec<_> = procedure_metas.iter().map(|m| m.group_id).collect();
        info!(
            "Dispatch repartition groups for table_id: {}, group_count: {}, group_ids: {:?}",
            table_id,
            group_ids.len(),
            group_ids
        );

        Ok((
            Box::new(Collect::new(procedure_metas)),
            // The state is not persisted after sub-procedures are spawned.
            // If metasrv restarts before all sub-procedures complete,
            // it restores from the `Dispatch` state and re-dispatches them.
            // This is safe because the sub-procedures are idempotent.
            Status::suspended(procedures, false),
        ))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
