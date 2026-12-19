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
use std::collections::{HashMap, HashSet};

use common_catalog::consts::{MITO_ENGINE, MITO2_ENGINE};
use common_meta::affinity::{
    AffinityFallback, AffinityReference, AffinityRequirements, AffinityResolver,
};
use common_meta::ddl::create_table::executor::CreateTableExecutor;
use common_meta::ddl::create_table::template::{
    CreateRequestBuilder, build_template_from_raw_table_info_for_physical_table,
};
use common_meta::ddl::utils::get_region_wal_options;
use common_meta::instruction::PRIVATE_SPLIT_OPTION;
use common_meta::key::table_route::TableRouteValue;
use common_meta::lock_key::TableLock;
use common_meta::node_manager::NodeManagerRef;
use common_meta::peer::PeerAllocContext;
use common_meta::rpc::router::RegionRoute;
use common_meta::wal_provider::{
    RegionWalOptions, acquire_remote_wal_read_locks, refresh_initial_pruned_entry_ids,
};
use common_procedure::{Context as ProcedureContext, Status};
use common_telemetry::{debug, info};
use common_wal::options::WalOptions;
use serde::{Deserialize, Deserializer, Serialize};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::mito_engine_options::SST_FORMAT_KEY;
use store_api::region_request::RegionRequirements;
use store_api::storage::{RegionId, RegionNumber, TableId};
use table::metadata::TableInfo;
use table::table_reference::TableReference;
use tokio::time::Instant;

use crate::discovery::utils::accept_ingest_workload;
use crate::error::{self, Result};
use crate::procedure::repartition::dispatch::Dispatch;
use crate::procedure::repartition::group::PrivateSplit;
use crate::procedure::repartition::plan::{
    AllocationPlanEntry, RepartitionPlanEntry, TargetRegionDescriptor,
    convert_allocation_plan_to_repartition_plan,
};
use crate::procedure::repartition::{Context, State};
use crate::selector::common::active_schedulable_datanodes;

#[derive(Debug, Clone, Serialize)]
pub enum AllocateRegion {
    Build(BuildPlan),
    Execute(ExecutePlan),
}

impl<'de> Deserialize<'de> for AllocateRegion {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        enum CurrentAllocateRegion {
            Build(BuildPlan),
            Execute(ExecutePlan),
        }

        #[derive(Deserialize)]
        struct LegacyAllocateRegion {
            plan_entries: Vec<AllocationPlanEntry>,
        }

        #[derive(Deserialize)]
        #[serde(untagged)]
        enum AllocateRegionRepr {
            Current(CurrentAllocateRegion),
            Legacy(LegacyAllocateRegion),
        }

        match AllocateRegionRepr::deserialize(deserializer)? {
            AllocateRegionRepr::Current(CurrentAllocateRegion::Build(build_plan)) => {
                Ok(Self::Build(build_plan))
            }
            AllocateRegionRepr::Current(CurrentAllocateRegion::Execute(execute_plan)) => {
                Ok(Self::Execute(execute_plan))
            }
            AllocateRegionRepr::Legacy(legacy) => Ok(Self::Build(BuildPlan {
                plan_entries: legacy.plan_entries,
            })),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BuildPlan {
    plan_entries: Vec<AllocationPlanEntry>,
}

impl BuildPlan {
    async fn next(
        &mut self,
        ctx: &mut Context,
        procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        let timer = Instant::now();
        let table_id = ctx.persistent_ctx.table_id;
        let table_lock = TableLock::Write(table_id).into();
        let _guard = procedure_ctx.provider.acquire_lock(&table_lock).await;
        let table_route_value = ctx.get_table_route_value().await?;
        let private_split = self.can_use_private_split(ctx, &table_route_value).await?;
        let to_allocate = AllocateRegion::count_regions_to_allocate(&self.plan_entries)
            + usize::from(private_split);
        // A crash before the plan is persisted can leave a gap, but no datanode
        // can create a region until its number has been durably reserved.
        let mut next_region_number = if to_allocate > 0 {
            ctx.reserve_region_numbers(&table_route_value, to_allocate)
                .await?
        } else {
            0
        };

        // Converts allocation plan to repartition plan.
        let repartition_plan_entries = if private_split {
            // Neither side can reuse the writable source. The two fresh ids and
            // retiring source identify this plan even after a configuration change.
            let mut plan = convert_allocation_plan_to_repartition_plan(
                table_id,
                &mut next_region_number,
                &self.plan_entries[0],
            );
            let fresh = RegionId::new(table_id, next_region_number);
            plan.pending_deallocate_region_ids
                .push(plan.source_regions[0].region_id());
            plan.target_regions[0].region_id = fresh;
            plan.allocated_region_ids.push(fresh);
            vec![plan]
        } else {
            AllocateRegion::convert_to_repartition_plans(
                table_id,
                &mut next_region_number,
                &self.plan_entries,
                table_route_value.region_routes().unwrap(),
            )?
        };
        let plan_count = repartition_plan_entries.len();
        info!(
            "Repartition allocate regions start, table_id: {}, groups: {}, regions_to_allocate: {}",
            table_id, plan_count, to_allocate
        );

        // If no region to allocate, directly dispatch the plan.
        if to_allocate == 0 {
            ctx.persistent_ctx.plans = repartition_plan_entries;
            ctx.update_allocate_region_elapsed(timer.elapsed());
            return Ok((Box::new(Dispatch), Status::executing(true)));
        }

        ctx.persistent_ctx.plans = repartition_plan_entries;
        debug!(
            "Repartition allocate regions build plan completed, table_id: {}, elapsed: {:?}",
            table_id,
            timer.elapsed()
        );
        Ok((
            Box::new(AllocateRegion::Execute(ExecutePlan)),
            Status::executing(true),
        ))
    }

    async fn can_use_private_split(&self, ctx: &Context, routes: &TableRouteValue) -> Result<bool> {
        let [plan] = self.plan_entries.as_slice() else {
            return Ok(false);
        };
        if plan.source_regions.len() != 1
            || plan.target_partition_exprs.len() != 2
            || !ctx
                .private_split_options
                .as_ref()
                .is_some_and(|o| o.enabled)
        {
            return Ok(false);
        }
        let source = plan.source_regions[0].region_id();
        if !matches!(routes, TableRouteValue::Physical(route)
            if route.region_routes.iter().any(|r| r.region.id == source
                && r.leader_peer.is_some() && r.leader_state.is_none() && r.follower_peers.is_empty()))
        {
            return Ok(false);
        }
        let meta = ctx.get_table_info_value().await?.table_info.meta;
        if !matches!(meta.engine.as_str(), MITO_ENGINE | MITO2_ENGINE)
            || meta.options.skip_wal
            || !matches!(
                meta.options
                    .extra_options
                    .get(SST_FORMAT_KEY)
                    .map(String::as_str),
                None | Some("primary_key" | "flat")
            )
        {
            return Ok(false);
        }
        let table_id = ctx.persistent_ctx.table_id;
        let wal = get_region_wal_options(&ctx.table_metadata_manager, routes, table_id)
            .await
            .context(error::AllocateWalOptionsSnafu { table_id })?;
        // Legacy regions without a persisted provider use local RaftEngine.
        Ok(wal
            .values()
            .all(|option| matches!(option, WalOptions::RaftEngine)))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutePlan;

impl ExecutePlan {
    /// GC collects a retired source's reader references from the table's current
    /// leaders. Keep its datanode represented even when neither new leader was
    /// placed there. Never override an exclusion, workload or affinity constraint.
    async fn keep_source_reader_refs(
        ctx: &Context,
        source: RegionId,
        routes: &[RegionRoute],
        targets: &mut [RegionRoute],
        affinity: Option<&AllocationAffinity>,
    ) -> Result<()> {
        let leader = routes
            .iter()
            .find(|r| r.region.id == source)
            .and_then(|r| r.leader_peer.as_ref())
            .context(error::NoLeaderSnafu)?;
        if routes
            .iter()
            .filter(|r| r.region.id != source)
            .chain(targets.iter())
            .any(|r| {
                r.leader_peer
                    .as_ref()
                    .is_some_and(|peer| peer.id == leader.id)
            })
        {
            return Ok(());
        }

        let placement = &ctx
            .private_split_options
            .as_ref()
            .context(error::UnexpectedSnafu {
                violated: "Missing private split placement context",
            })?
            .placement;
        let target = &mut targets[0];
        let requirements = affinity.and_then(|a| {
            a.target_sources
                .get(&target.region.id)
                .and_then(|&index| a.requirements[index].as_ref())
        });
        let node = active_schedulable_datanodes(placement, Some(accept_ingest_workload))
            .await?.into_iter().find(|node| node.peer.id == leader.id
                && requirements.is_none_or(|req| placement.affinity.matches(req, node)))
            .context(error::InvalidArgumentsSnafu {
                err_msg: format!("Cannot keep a split target on the source datanode {} to protect active readers", leader.id),
            })?;
        target.leader_peer = Some(node.peer);
        Ok(())
    }

    async fn next(
        &mut self,
        ctx: &mut Context,
        procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        let timer = Instant::now();
        let table_id = ctx.persistent_ctx.table_id;
        let allocate_regions = AllocateRegion::collect_allocate_regions(&ctx.persistent_ctx.plans);
        let region_number_and_partition_exprs =
            AllocateRegion::prepare_region_allocation_data(&allocate_regions)?;
        let table_info_value = ctx.get_table_info_value().await?;
        let affinity = if let Some(resolver) = &ctx.affinity_resolver {
            Some(resolve_allocation_affinity(ctx, resolver.as_ref()).await?)
        } else {
            None
        };
        let groups = if let Some(affinity) = &affinity {
            group_allocations(table_id, &region_number_and_partition_exprs, affinity)
        } else {
            vec![AllocationGroup {
                affinity: None,
                regions: region_number_and_partition_exprs
                    .iter()
                    .map(|(number, partition)| (*number, partition.as_str()))
                    .collect(),
            }]
        };
        let mut new_allocated_region_routes = Vec::with_capacity(allocate_regions.len());
        for AllocationGroup { affinity, regions } in groups {
            let routes = ctx
                .region_routes_allocator
                .allocate(
                    table_id,
                    &regions,
                    &PeerAllocContext {
                        affinity: affinity.cloned(),
                    },
                )
                .await
                .context(error::AllocateRegionRoutesSnafu { table_id })?;
            new_allocated_region_routes.extend(routes);
        }
        // Older Execute checkpoints can contain region numbers that Build did not reserve.
        let table_route_value = ctx.get_table_route_value().await?;
        let current = table_route_value
            .max_region_number()
            .context(error::TableMetadataManagerSnafu)?;
        if let Some(required) = allocate_regions
            .iter()
            .map(|r| r.region_id.region_number())
            .max()
            && required > current
        {
            ctx.reserve_region_numbers(&table_route_value, (required - current) as usize)
                .await?;
        }

        let skip_wal = table_info_value.table_info.meta.options.skip_wal;
        let allocate_noop = if skip_wal {
            let region_wal_options =
                get_region_wal_options(&ctx.table_metadata_manager, &table_route_value, table_id)
                    .await
                    .context(error::AllocateWalOptionsSnafu { table_id })?;
            // New regions follow the providers of the existing ones, which are
            // Noop or real depending on how the table was created.
            !table_route_value
                .region_routes()
                .unwrap()
                .iter()
                .all(|route| {
                    region_wal_options
                        .get(&route.region.id.region_number())
                        .is_none_or(|option| {
                            matches!(
                                option,
                                WalOptions::RaftEngine
                                    | WalOptions::Kafka(_)
                                    | WalOptions::ObjectStore(_)
                            )
                        })
                })
        } else {
            false
        };
        let mut wal_options = ctx
            .wal_options_allocator
            .allocate(
                &allocate_regions
                    .iter()
                    .map(|r| r.region_id.region_number())
                    .collect::<Vec<_>>(),
                allocate_noop,
            )
            .await
            .context(error::AllocateWalOptionsSnafu { table_id })?;
        let _remote_wal_lock_guards =
            acquire_remote_wal_read_locks(procedure_ctx, &wal_options).await;
        refresh_initial_pruned_entry_ids(&ctx.table_metadata_manager, &mut wal_options)
            .await
            .context(error::AllocateWalOptionsSnafu { table_id })?;

        let new_region_count = new_allocated_region_routes.len();
        let new_regions_brief: Vec<_> = new_allocated_region_routes
            .iter()
            .map(|route| {
                let region_id = route.region.id;
                let peer = route.leader_peer.as_ref().map(|p| p.id).unwrap_or_default();
                format!("region_id: {}, peer: {}", region_id, peer)
            })
            .collect();
        info!(
            "Allocated regions for repartition, table_id: {}, new_region_count: {}, new_regions: {:?}",
            table_id, new_region_count, new_regions_brief
        );

        if let [plan] = ctx.persistent_ctx.plans.as_slice()
            && plan.source_regions.len() == 1
            && plan.allocated_region_ids.len() == 2
            && plan.pending_deallocate_region_ids.len() == 1
        {
            ensure!(
                new_region_count == 2
                    && plan.allocated_region_ids.iter().all(|id| {
                        new_allocated_region_routes.iter().any(|r| {
                            r.region.id == *id
                                && r.leader_peer.is_some()
                                && r.follower_peers.is_empty()
                        }) && matches!(
                            wal_options.get(&id.region_number()),
                            Some(WalOptions::RaftEngine)
                        )
                    }),
                error::UnexpectedSnafu {
                    violated: "Private split requires two leaders with local RaftEngine WAL",
                }
            );
            let TableRouteValue::Physical(current) = table_route_value.get_inner_ref() else {
                return error::UnexpectedSnafu {
                    violated: "Private split requires a physical table",
                }
                .fail();
            };
            Self::keep_source_reader_refs(
                ctx,
                plan.source_regions[0].region_id(),
                &current.region_routes,
                &mut new_allocated_region_routes,
                affinity.as_ref(),
            )
            .await?;
            for route in &mut new_allocated_region_routes {
                route.set_leader_staging();
            }
            ctx.update_allocate_region_elapsed(timer.elapsed());
            return Dispatch::private_split(
                ctx,
                procedure_ctx,
                PrivateSplit {
                    original_version: current.version(),
                    table_info: table_info_value.table_info,
                    target_routes: new_allocated_region_routes,
                    wal_options,
                },
            );
        }

        // The table route metadata is not updated yet; register it in memory for region lease renewal.
        let _operating_guards = Context::register_operating_regions(
            &ctx.memory_region_keeper,
            &new_allocated_region_routes,
        )?;
        // Allocates the regions on datanodes.
        AllocateRegion::allocate_regions(
            &ctx.node_manager,
            &table_info_value.table_info,
            &new_allocated_region_routes,
            &wal_options,
            false,
        )
        .await?;

        // Updates the table routes.
        let table_lock = TableLock::Write(table_id).into();
        let _guard = procedure_ctx.provider.acquire_lock(&table_lock).await;
        // MUST refresh the table route value after acquiring the lock to avoid lost update.
        // Otherwise, the new allocated regions might be overridden by concurrent repartition procedures.
        let table_route_value = ctx.get_table_route_value().await?;
        // Safety: it is physical table route value.
        let region_routes = table_route_value.region_routes().unwrap();
        let new_region_routes =
            AllocateRegion::generate_region_routes(region_routes, &new_allocated_region_routes);
        ctx.update_table_route(&table_route_value, new_region_routes, wal_options)
            .await?;
        ctx.invalidate_table_cache().await?;

        ctx.update_allocate_region_elapsed(timer.elapsed());
        Ok((Box::new(Dispatch), Status::executing(true)))
    }
}

#[async_trait::async_trait]
#[typetag::serde]
impl State for AllocateRegion {
    async fn next(
        &mut self,
        ctx: &mut Context,
        procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)> {
        match self {
            AllocateRegion::Build(build_plan) => build_plan.next(ctx, procedure_ctx).await,
            AllocateRegion::Execute(execute_plan) => execute_plan.next(ctx, procedure_ctx).await,
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl AllocateRegion {
    pub fn new(plan_entries: Vec<AllocationPlanEntry>) -> Self {
        AllocateRegion::Build(BuildPlan { plan_entries })
    }

    fn generate_region_routes(
        region_routes: &[RegionRoute],
        new_allocated_region_ids: &[RegionRoute],
    ) -> Vec<RegionRoute> {
        let region_ids = region_routes
            .iter()
            .map(|r| r.region.id)
            .collect::<HashSet<_>>();
        let mut new_region_routes = region_routes.to_vec();
        for new_allocated_region_id in new_allocated_region_ids {
            if !region_ids.contains(&new_allocated_region_id.region.id) {
                new_region_routes.push(new_allocated_region_id.clone());
            }
        }
        new_region_routes
    }

    /// Converts allocation plan entries to repartition plan entries.
    ///
    /// This method converts allocation intents into concrete repartition plans,
    /// updates `next_region_number` for newly allocated regions, and captures
    /// each plan's `original_target_routes` from the current table-route view.
    ///
    /// This also persists each plan's pre-staging target routes for rollback.
    fn convert_to_repartition_plans(
        table_id: TableId,
        next_region_number: &mut RegionNumber,
        plan_entries: &[AllocationPlanEntry],
        current_region_routes: &[RegionRoute],
    ) -> Result<Vec<RepartitionPlanEntry>> {
        let region_routes_map = current_region_routes
            .iter()
            .map(|route| (route.region.id, route))
            .collect::<HashMap<_, _>>();

        plan_entries
            .iter()
            .map(|plan_entry| {
                let mut plan = convert_allocation_plan_to_repartition_plan(
                    table_id,
                    next_region_number,
                    plan_entry,
                );
                Self::capture_plan_original_target_routes(&mut plan, &region_routes_map)?;
                Ok(plan)
            })
            .collect()
    }

    fn capture_plan_original_target_routes(
        plan: &mut RepartitionPlanEntry,
        region_routes_map: &HashMap<RegionId, &RegionRoute>,
    ) -> Result<()> {
        // Persist the pre-staging target-route view on the parent plan.
        // Newly allocated targets are skipped because rollback deletes their
        // route metadata rather than restoring an original target route.
        let mut original_target_routes = Vec::with_capacity(plan.target_regions.len());
        for target in &plan.target_regions {
            if plan.allocated_region_ids.contains(&target.region_id) {
                // This target region is to be allocated, so it doesn't exist in current routes.
                continue;
            }
            let route = region_routes_map.get(&target.region_id).context(
                error::RepartitionTargetRegionMissingSnafu {
                    group_id: plan.group_id,
                    region_id: target.region_id,
                },
            )?;
            {
                original_target_routes.push((*route).clone());
            }
        }

        plan.original_target_routes = original_target_routes;
        Ok(())
    }

    /// Collects all regions that need to be allocated from the repartition plan entries.
    fn collect_allocate_regions(
        repartition_plan_entries: &[RepartitionPlanEntry],
    ) -> Vec<&TargetRegionDescriptor> {
        repartition_plan_entries
            .iter()
            .flat_map(|p| p.allocate_regions())
            .collect()
    }

    /// Prepares region allocation data: region numbers and their partition expressions.
    fn prepare_region_allocation_data(
        allocate_regions: &[&TargetRegionDescriptor],
    ) -> Result<Vec<(RegionNumber, String)>> {
        allocate_regions
            .iter()
            .map(|r| {
                Ok((
                    r.region_id.region_number(),
                    r.partition_expr
                        .as_json_str()
                        .context(error::SerializePartitionExprSnafu)?,
                ))
            })
            .collect()
    }

    /// Calculates the total number of regions that need to be allocated.
    fn count_regions_to_allocate(plan_entries: &[AllocationPlanEntry]) -> usize {
        plan_entries
            .iter()
            .map(|plan| plan.targets_to_allocate().len())
            .sum()
    }

    pub(crate) async fn allocate_regions(
        node_manager: &NodeManagerRef,
        raw_table_info: &TableInfo,
        region_routes: &[RegionRoute],
        wal_options: &RegionWalOptions,
        private: bool,
    ) -> Result<()> {
        let table_ref = TableReference::full(
            &raw_table_info.catalog_name,
            &raw_table_info.schema_name,
            &raw_table_info.name,
        );
        let table_id = raw_table_info.ident.table_id;
        // Repartition allocation targets physical regions, so exclude metric internal columns
        // and derive primary keys from tag semantics.
        let mut request = build_template_from_raw_table_info_for_physical_table(raw_table_info)
            .context(error::BuildCreateRequestSnafu { table_id })?;
        if private {
            request
                .options
                .insert(PRIVATE_SPLIT_OPTION.into(), "true".into());
        }
        common_telemetry::debug!(
            "Allocating regions request, table_id: {}, request: {:?}",
            table_id,
            request
        );
        let builder = CreateRequestBuilder::new(request, None)
            .with_requirements(RegionRequirements::object_storage());
        let region_count = region_routes.len();
        let wal_region_count = wal_options.len();
        info!(
            "Allocating regions on datanodes, table_id: {}, region_count: {}, wal_regions: {}",
            table_id, region_count, wal_region_count
        );
        let executor = CreateTableExecutor::new(table_ref.into(), false, builder);
        executor
            .on_create_regions(node_manager, table_id, region_routes, wal_options)
            .await
            .context(error::AllocateRegionsSnafu { table_id })?;

        Ok(())
    }
}

/// Selects the lowest-ID contributing source for a target spanning multiple sources.
/// Legacy plans without a transition map fall back to the lowest-ID source in the group.
fn collect_allocation_sources(
    plans: &[RepartitionPlanEntry],
    routes: &[RegionRoute],
) -> Vec<(RegionId, Option<u64>)> {
    let leaders: HashMap<_, _> = routes
        .iter()
        .filter_map(|route| {
            route
                .leader_peer
                .as_ref()
                .map(|peer| (route.region.id, peer.id))
        })
        .collect();
    let mut sources = Vec::new();
    for plan in plans {
        let allocated: HashSet<_> = plan.allocated_region_ids.iter().copied().collect();
        let mut target_sources = vec![None; plan.target_regions.len()];
        if plan.transition_map.is_empty() {
            let source = plan
                .source_regions
                .iter()
                .map(|source| source.region_id())
                .min();
            target_sources.fill(source);
        } else {
            for (source, targets) in plan.source_regions.iter().zip(&plan.transition_map) {
                for target_index in targets {
                    if let Some(target_source) = target_sources.get_mut(*target_index) {
                        let source_id = source.region_id();
                        *target_source =
                            Some(target_source.map_or(source_id, |current| current.min(source_id)));
                    }
                }
            }
        }
        for (target, source) in plan.target_regions.iter().zip(target_sources) {
            if allocated.contains(&target.region_id) {
                sources.push((
                    target.region_id,
                    source.and_then(|source| leaders.get(&source)).copied(),
                ));
            }
        }
    }
    sources
}

/// Owns requirements once per source; targets refer to them by index.
#[derive(Debug)]
struct AllocationAffinity {
    requirements: Vec<Option<AffinityRequirements>>,
    target_sources: HashMap<RegionId, usize>,
}

async fn resolve_allocation_affinity(
    ctx: &Context,
    resolver: &dyn AffinityResolver,
) -> Result<AllocationAffinity> {
    let table_id = ctx.persistent_ctx.table_id;
    let routes = ctx.get_table_route_value().await?;
    let sources =
        collect_allocation_sources(&ctx.persistent_ctx.plans, routes.region_routes().unwrap());
    let mut source_indices = HashMap::new();
    let mut references = Vec::new();
    for (_, source_id) in &sources {
        if let Some(source_id) = source_id {
            source_indices.entry(*source_id).or_insert_with(|| {
                let index = references.len();
                references.push(AffinityReference::Datanode(*source_id));
                index
            });
        }
    }
    let resolved = resolver
        .resolve(&references)
        .await
        .context(error::AllocateRegionRoutesSnafu { table_id })?;
    snafu::ensure!(
        resolved.len() == source_indices.len(),
        error::UnexpectedSnafu {
            violated: "affinity resolution must preserve the number and order of references",
        }
    );
    snafu::ensure!(
        ctx.affinity_fallback == AffinityFallback::Unconstrained
            || sources.iter().all(|(_, source)| {
                source.is_some_and(|id| resolved[source_indices[&id]].is_some())
            }),
        error::UnexpectedSnafu {
            violated: "source affinity requirements are unavailable",
        }
    );
    Ok(AllocationAffinity {
        requirements: resolved,
        target_sources: sources
            .into_iter()
            .filter_map(|(region_id, source_id)| {
                source_id.map(|source_id| (region_id, source_indices[&source_id]))
            })
            .collect(),
    })
}

#[derive(Debug, PartialEq, Eq)]
struct AllocationGroup<'a> {
    affinity: Option<&'a AffinityRequirements>,
    regions: Vec<(RegionNumber, &'a str)>,
}

fn group_allocations<'a>(
    table_id: TableId,
    regions: &'a [(RegionNumber, String)],
    affinity: &'a AllocationAffinity,
) -> Vec<AllocationGroup<'a>> {
    let mut groups: Vec<AllocationGroup<'a>> = Vec::new();
    for (number, partition) in regions {
        let requirements = affinity
            .target_sources
            .get(&RegionId::new(table_id, *number))
            .and_then(|index| affinity.requirements[*index].as_ref());
        if let Some(group) = groups
            .iter_mut()
            .find(|group| group.affinity == requirements)
        {
            group.regions.push((*number, partition.as_str()));
        } else {
            groups.push(AllocationGroup {
                affinity: requirements,
                regions: vec![(*number, partition.as_str())],
            });
        }
    }
    groups
}

#[cfg(test)]
mod tests {
    use std::ptr;
    use std::sync::Arc;

    use api::v1::region::region_request::Body;
    use common_meta::ddl::allocator::wal_options::WalOptionsAllocator;
    use common_meta::ddl::test_util::datanode_handler::DatanodeWatcher;
    use common_meta::key::TableMetadataManagerRef;
    use common_meta::key::datanode_table::DatanodeTableKey;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::key::test_utils::new_test_table_info_with_name;
    use common_meta::peer::Peer;
    use common_meta::rpc::router::{Region, RegionRoute};
    use common_meta::test_util::MockDatanodeManager;
    use common_procedure::{ContextProvider, ProcedureId, ProcedureState};
    use common_procedure_test::MockContextProvider;
    use common_wal::options::{
        KafkaWalOptions, ObjectStoreWalOptions, WAL_OPTIONS_KEY, WalOptions,
    };
    use store_api::mito_engine_options::SKIP_WAL_KEY;
    use store_api::storage::RegionId;
    use tokio::sync::{mpsc, watch};
    use uuid::Uuid;

    use super::*;
    use crate::procedure::repartition::plan::SourceRegionDescriptor;
    use crate::procedure::repartition::test_util::{
        TestingEnv, current_parent_region_routes, new_parent_context, range_expr,
        test_region_wal_options,
    };
    use crate::procedure::repartition::{PrivateSplitOptions, State};

    fn create_region_descriptor(
        table_id: TableId,
        region_number: u32,
        col: &str,
        start: i64,
        end: i64,
    ) -> SourceRegionDescriptor {
        SourceRegionDescriptor::partitioned(
            RegionId::new(table_id, region_number),
            range_expr(col, start, end),
        )
    }

    fn create_target_region_descriptor(
        table_id: TableId,
        region_number: u32,
        col: &str,
        start: i64,
        end: i64,
    ) -> TargetRegionDescriptor {
        TargetRegionDescriptor {
            region_id: RegionId::new(table_id, region_number),
            partition_expr: range_expr(col, start, end),
        }
    }

    fn create_allocation_plan_entry(
        table_id: TableId,
        source_region_numbers: &[u32],
        target_ranges: &[(i64, i64)],
    ) -> AllocationPlanEntry {
        let source_regions = source_region_numbers
            .iter()
            .enumerate()
            .map(|(i, &n)| {
                let start = i as i64 * 100;
                let end = (i + 1) as i64 * 100;
                create_region_descriptor(table_id, n, "x", start, end)
            })
            .collect();

        let target_partition_exprs = target_ranges
            .iter()
            .map(|&(start, end)| range_expr("x", start, end))
            .collect();

        AllocationPlanEntry {
            group_id: Uuid::new_v4(),
            source_regions,
            target_partition_exprs,
            transition_map: vec![],
        }
    }

    fn create_current_region_routes(table_id: TableId, region_numbers: &[u32]) -> Vec<RegionRoute> {
        region_numbers
            .iter()
            .map(|region_number| RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, *region_number),
                    ..Default::default()
                },
                leader_peer: Some(Peer::empty(1)),
                ..Default::default()
            })
            .collect()
    }

    struct ConcurrentTableRouteUpdateProvider {
        inner: MockContextProvider,
        table_metadata_manager: TableMetadataManagerRef,
        table_id: TableId,
        concurrent_region_route: RegionRoute,
        region_wal_options: RegionWalOptions,
    }

    struct TestKafkaWalOptionsAllocator;

    #[async_trait::async_trait]
    impl WalOptionsAllocator for TestKafkaWalOptionsAllocator {
        async fn allocate(
            &self,
            region_numbers: &[RegionNumber],
            skip_wal: bool,
        ) -> common_meta::error::Result<RegionWalOptions> {
            Ok(region_numbers
                .iter()
                .map(|&region_number| {
                    let options = if skip_wal {
                        WalOptions::Noop
                    } else {
                        WalOptions::Kafka(KafkaWalOptions::new("new-topic".to_string()))
                    };
                    (region_number, options)
                })
                .collect())
        }
    }

    #[async_trait::async_trait]
    impl ContextProvider for ConcurrentTableRouteUpdateProvider {
        async fn procedure_state(
            &self,
            procedure_id: ProcedureId,
        ) -> common_procedure::Result<Option<ProcedureState>> {
            self.inner.procedure_state(procedure_id).await
        }

        async fn procedure_state_receiver(
            &self,
            procedure_id: ProcedureId,
        ) -> common_procedure::Result<Option<watch::Receiver<ProcedureState>>> {
            self.inner.procedure_state_receiver(procedure_id).await
        }

        async fn try_put_poison(
            &self,
            key: &common_procedure::PoisonKey,
            procedure_id: ProcedureId,
        ) -> common_procedure::Result<()> {
            self.inner.try_put_poison(key, procedure_id).await
        }

        async fn acquire_lock(
            &self,
            key: &common_procedure::StringKey,
        ) -> common_procedure::local::DynamicKeyLockGuard {
            let current_table_route_value = self
                .table_metadata_manager
                .table_route_manager()
                .table_route_storage()
                .get_with_raw_bytes(self.table_id)
                .await
                .unwrap()
                .unwrap();
            let mut region_routes = current_table_route_value.region_routes().unwrap().clone();

            if !region_routes
                .iter()
                .any(|route| route.region.id == self.concurrent_region_route.region.id)
            {
                region_routes.push(self.concurrent_region_route.clone());
                let datanode_id = current_table_route_value.region_routes().unwrap()[0]
                    .leader_peer
                    .as_ref()
                    .unwrap()
                    .id;
                let datanode_table_value = self
                    .table_metadata_manager
                    .datanode_table_manager()
                    .get(&DatanodeTableKey::new(datanode_id, self.table_id))
                    .await
                    .unwrap()
                    .unwrap();
                let region_options = &datanode_table_value.region_info.region_options;

                self.table_metadata_manager
                    .update_table_route(
                        self.table_id,
                        datanode_table_value.region_info.clone(),
                        &current_table_route_value,
                        region_routes,
                        region_options,
                        &self.region_wal_options,
                    )
                    .await
                    .unwrap();
            }

            self.inner.acquire_lock(key).await
        }
    }

    #[test]
    fn test_convert_to_repartition_plans_no_allocation() {
        let table_id = 1024;
        let mut next_region_number = 10;

        // 2 source -> 2 target (no allocation needed)
        let plan_entries = vec![create_allocation_plan_entry(
            table_id,
            &[1, 2],
            &[(0, 50), (50, 200)],
        )];

        let result = AllocateRegion::convert_to_repartition_plans(
            table_id,
            &mut next_region_number,
            &plan_entries,
            &create_current_region_routes(table_id, &[1, 2]),
        )
        .unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].target_regions.len(), 2);
        assert!(result[0].allocated_region_ids.is_empty());
        // next_region_number should not change
        assert_eq!(next_region_number, 10);
    }

    #[test]
    fn test_convert_to_repartition_plans_with_allocation() {
        let table_id = 1024;
        let mut next_region_number = 10;

        // 2 source -> 4 target (need to allocate 2 regions)
        let plan_entries = vec![create_allocation_plan_entry(
            table_id,
            &[1, 2],
            &[(0, 50), (50, 100), (100, 150), (150, 200)],
        )];

        let result = AllocateRegion::convert_to_repartition_plans(
            table_id,
            &mut next_region_number,
            &plan_entries,
            &create_current_region_routes(table_id, &[1, 2]),
        )
        .unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].target_regions.len(), 4);
        assert_eq!(result[0].allocated_region_ids.len(), 2);
        assert_eq!(
            result[0].allocated_region_ids[0],
            RegionId::new(table_id, 10)
        );
        assert_eq!(
            result[0].allocated_region_ids[1],
            RegionId::new(table_id, 11)
        );
        // next_region_number should be incremented by 2
        assert_eq!(next_region_number, 12);
    }

    #[test]
    fn test_convert_to_repartition_plans_multiple_entries() {
        let table_id = 1024;
        let mut next_region_number = 10;

        // Multiple plan entries with different allocation needs
        let plan_entries = vec![
            create_allocation_plan_entry(table_id, &[1], &[(0, 50), (50, 100)]), // need 1 allocation
            create_allocation_plan_entry(table_id, &[2, 3], &[(100, 150), (150, 200)]), // no allocation
            create_allocation_plan_entry(table_id, &[4], &[(200, 250), (250, 300), (300, 400)]), // need 2 allocations
        ];

        let result = AllocateRegion::convert_to_repartition_plans(
            table_id,
            &mut next_region_number,
            &plan_entries,
            &create_current_region_routes(table_id, &[1, 2, 3, 4]),
        )
        .unwrap();

        assert_eq!(result.len(), 3);
        assert_eq!(result[0].allocated_region_ids.len(), 1);
        assert_eq!(result[1].allocated_region_ids.len(), 0);
        assert_eq!(result[2].allocated_region_ids.len(), 2);
        // next_region_number should be incremented by 3 total
        assert_eq!(next_region_number, 13);
    }

    #[test]
    fn test_count_regions_to_allocate() {
        let table_id = 1024;

        let plan_entries = vec![
            create_allocation_plan_entry(table_id, &[1], &[(0, 50), (50, 100)]), // 1 allocation
            create_allocation_plan_entry(table_id, &[2, 3], &[(100, 200)]), // 0 allocation (deallocate)
            create_allocation_plan_entry(table_id, &[4], &[(200, 250), (250, 300)]), // 1 allocation
        ];

        let count = AllocateRegion::count_regions_to_allocate(&plan_entries);
        assert_eq!(count, 2);
    }

    #[test]
    fn test_collect_allocate_regions() {
        let table_id = 1024;
        let mut next_region_number = 10;

        let plan_entries = vec![
            create_allocation_plan_entry(table_id, &[1], &[(0, 50), (50, 100)]), // 1 allocation
            create_allocation_plan_entry(table_id, &[2], &[(100, 150), (150, 200)]), // 1 allocation
        ];

        let repartition_plans = AllocateRegion::convert_to_repartition_plans(
            table_id,
            &mut next_region_number,
            &plan_entries,
            &create_current_region_routes(table_id, &[1, 2]),
        )
        .unwrap();

        let allocate_regions = AllocateRegion::collect_allocate_regions(&repartition_plans);
        assert_eq!(allocate_regions.len(), 2);
        assert_eq!(allocate_regions[0].region_id, RegionId::new(table_id, 10));
        assert_eq!(allocate_regions[1].region_id, RegionId::new(table_id, 11));
    }

    #[test]
    fn test_prepare_region_allocation_data() {
        let table_id = 1024;
        let regions = [
            create_target_region_descriptor(table_id, 10, "x", 0, 50),
            create_target_region_descriptor(table_id, 11, "x", 50, 100),
        ];
        let region_refs: Vec<&TargetRegionDescriptor> = regions.iter().collect();

        let result = AllocateRegion::prepare_region_allocation_data(&region_refs).unwrap();

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].0, 10);
        assert_eq!(result[1].0, 11);
        // Verify partition expressions are serialized
        assert!(!result[0].1.is_empty());
        assert!(!result[1].1.is_empty());
    }

    #[tokio::test]
    async fn test_private_split_preserves_reader_refs_without_bypassing_scheduling() {
        use crate::key::NodeSchedulingRole;
        use crate::metasrv::SelectorContext;
        use crate::test_util::{
            create_meta_peer_client, new_node_scheduling_discovery, put_datanodes,
        };

        let env = TestingEnv::new();
        let mut ctx = new_parent_context(&env, Arc::new(MockDatanodeManager::new(())), 1024);
        let client = create_meta_peer_client();
        put_datanodes(&client, vec![Peer::empty(1)]).await;
        let (manager, discovery) = new_node_scheduling_discovery(&client);
        // Recovery must still honor placement even after the feature is disabled.
        ctx.private_split_options = Some(PrivateSplitOptions {
            enabled: false,
            placement: SelectorContext {
                peer_discovery: Arc::new(discovery),
                affinity: Arc::new(common_meta::affinity::NoopAffinity),
                affinity_fallback: Default::default(),
            },
        });
        let routes = create_current_region_routes(1024, &[1, 4]);
        let source = routes[0].region.id;
        let mut targets = create_current_region_routes(1024, &[2, 3]);
        targets[0].leader_peer = Some(Peer::empty(2));
        targets[1].leader_peer = Some(Peer::empty(3));
        let mut allocated = targets.clone();
        ExecutePlan::keep_source_reader_refs(&ctx, source, &routes[..1], &mut allocated, None)
            .await
            .unwrap();
        assert_eq!(allocated[0].leader_peer.as_ref().unwrap().id, 1);
        assert_eq!(allocated[1], targets[1]);

        manager
            .mark_unschedulable(NodeSchedulingRole::Datanode, 1)
            .await
            .unwrap();
        assert!(
            ExecutePlan::keep_source_reader_refs(&ctx, source, &routes[..1], &mut targets, None)
                .await
                .is_err()
        );
        // Another table region still reports the reader refs, so no replacement is needed.
        ExecutePlan::keep_source_reader_refs(&ctx, source, &routes, &mut targets, None)
            .await
            .unwrap();
        assert_eq!(targets[0].leader_peer.as_ref().unwrap().id, 2);
    }

    #[tokio::test]
    async fn test_private_split_reserves_both_targets_without_publishing_them() {
        for (enabled, wal, private) in [
            (false, WalOptions::RaftEngine, false),
            (
                true,
                WalOptions::Kafka(KafkaWalOptions::new("topic".to_string())),
                false,
            ),
            (true, WalOptions::RaftEngine, true),
        ] {
            let env = TestingEnv::new();
            let table_id = 1024;
            let routes = create_current_region_routes(table_id, &[1]);
            let mut info = new_test_table_info_with_name(table_id, "test_table");
            info.meta.engine = MITO_ENGINE.to_string();
            info.meta.column_ids = vec![0, 1, 2];
            env.table_metadata_manager
                .create_table_metadata(
                    info,
                    TableRouteValue::physical(routes.clone()),
                    HashMap::from([(1, wal)]),
                )
                .await
                .unwrap();
            let mut ctx =
                new_parent_context(&env, Arc::new(MockDatanodeManager::new(())), table_id);
            ctx.private_split_options = Some(PrivateSplitOptions {
                enabled,
                placement: crate::selector::test_utils::new_test_selector_context(),
            });
            let mut entry = create_allocation_plan_entry(table_id, &[1], &[(0, 50), (50, 100)]);
            entry.transition_map = vec![vec![0, 1]];
            let mut build = BuildPlan {
                plan_entries: vec![entry],
            };
            build
                .next(&mut ctx, &TestingEnv::procedure_context())
                .await
                .unwrap();

            let plan = &ctx.persistent_ctx.plans[0];
            let ids: Vec<_> = plan
                .target_regions
                .iter()
                .map(|t| t.region_id.region_number())
                .collect();
            assert_eq!(ids, if private { [3, 2] } else { [1, 2] });
            assert_eq!(
                plan.pending_deallocate_region_ids,
                if private {
                    vec![RegionId::new(table_id, 1)]
                } else {
                    vec![]
                }
            );
            let current = ctx.get_table_route_value().await.unwrap();
            assert_eq!(current.region_routes().unwrap(), &routes);
            assert_eq!(
                current.max_region_number().unwrap(),
                if private { 3 } else { 2 }
            );
        }
    }

    #[tokio::test]
    async fn test_build_plan_reserves_numbers_before_region_creation() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let routes = create_current_region_routes(table_id, &[1]);
        env.create_physical_table_metadata_for_repartition(
            table_id,
            routes.clone(),
            test_region_wal_options(&[1]),
        )
        .await;
        let mut ctx = new_parent_context(&env, Arc::new(MockDatanodeManager::new(())), table_id);
        let mut build = BuildPlan {
            plan_entries: vec![create_allocation_plan_entry(
                table_id,
                &[1],
                &[(0, 50), (50, 100), (100, 150)],
            )],
        };
        // Replaying Build after a crash before the procedure checkpoint only
        // skips numbers. Neither attempt has published routes or created regions.
        for first in [2, 4] {
            build
                .next(&mut ctx, &TestingEnv::procedure_context())
                .await
                .unwrap();
            assert_eq!(
                ctx.persistent_ctx.plans[0].allocated_region_ids,
                [
                    RegionId::new(table_id, first),
                    RegionId::new(table_id, first + 1),
                ]
            );
            let current = ctx.get_table_route_value().await.unwrap();
            assert_eq!(current.region_routes().unwrap(), &routes);
            assert_eq!(current.max_region_number().unwrap(), first + 1);
        }
        let previous = ctx.get_table_route_value().await.unwrap();
        let mut build = BuildPlan {
            plan_entries: vec![create_allocation_plan_entry(table_id, &[1], &[(0, 100)])],
        };
        let (next, _) = build
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(next.as_any().is::<Dispatch>());
        let current = ctx.get_table_route_value().await.unwrap();
        assert_eq!(previous.get_raw_bytes(), current.get_raw_bytes());
    }

    #[tokio::test]
    async fn test_execute_plan_uses_latest_table_route_after_lock() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let original_region_routes = create_current_region_routes(table_id, &[1]);
        env.create_physical_table_metadata_for_repartition(
            table_id,
            original_region_routes,
            test_region_wal_options(&[1]),
        )
        .await;

        let (sender, mut receiver) = mpsc::channel(1);
        let node_manager = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(sender)));
        let mut ctx = new_parent_context(&env, node_manager, table_id);
        ctx.persistent_ctx.plans = vec![RepartitionPlanEntry {
            group_id: Uuid::new_v4(),
            source_regions: vec![],
            target_regions: vec![create_target_region_descriptor(table_id, 3, "x", 0, 100)],
            allocated_region_ids: vec![RegionId::new(table_id, 3)],
            pending_deallocate_region_ids: vec![],
            transition_map: vec![],
            original_target_routes: vec![],
        }];
        let concurrent_region_route = create_current_region_routes(table_id, &[2])
            .into_iter()
            .next()
            .unwrap();
        let procedure_ctx = ProcedureContext {
            procedure_id: ProcedureId::random(),
            provider: Arc::new(ConcurrentTableRouteUpdateProvider {
                inner: MockContextProvider::default(),
                table_metadata_manager: env.table_metadata_manager.clone(),
                table_id,
                concurrent_region_route,
                region_wal_options: test_region_wal_options(&[1, 2]),
            }),
            event_context: None,
        };
        let mut state = ExecutePlan;

        state.next(&mut ctx, &procedure_ctx).await.unwrap();

        let (_, request) = receiver.recv().await.unwrap();
        let Some(Body::Create(create)) = request.body else {
            unreachable!()
        };
        assert!(create.requirements.unwrap().object_storage);

        let region_ids = current_parent_region_routes(&ctx)
            .await
            .into_iter()
            .map(|route| route.region.id)
            .collect::<Vec<_>>();
        assert_eq!(
            region_ids,
            vec![
                RegionId::new(table_id, 1),
                RegionId::new(table_id, 2),
                RegionId::new(table_id, 3),
            ]
        );
    }

    async fn check_execute_plan_skip_wal_provider(existing_wal_options: Option<WalOptions>) {
        let env = TestingEnv::new();
        let table_id = 1024;
        let routes = create_current_region_routes(table_id, &[1]);
        let mut table_info = new_test_table_info_with_name(table_id, "test_table");
        table_info.meta.column_ids = vec![0, 1, 2];
        table_info.meta.options.skip_wal = true;
        let stored_wal_options = existing_wal_options
            .clone()
            .map(|options| HashMap::from([(1, options)]))
            .unwrap_or_default();
        env.table_metadata_manager
            .create_table_metadata(
                table_info,
                TableRouteValue::physical(routes),
                stored_wal_options,
            )
            .await
            .unwrap();

        let (sender, mut receiver) = mpsc::channel(1);
        let node_manager = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(sender)));
        let mut ctx = new_parent_context(&env, node_manager, table_id);
        if matches!(&existing_wal_options, Some(WalOptions::Kafka(_))) {
            ctx.wal_options_allocator = Arc::new(TestKafkaWalOptionsAllocator);
        }
        ctx.persistent_ctx.plans = vec![RepartitionPlanEntry {
            group_id: Uuid::new_v4(),
            source_regions: vec![],
            target_regions: vec![create_target_region_descriptor(table_id, 2, "x", 0, 100)],
            allocated_region_ids: vec![RegionId::new(table_id, 2)],
            pending_deallocate_region_ids: vec![],
            transition_map: vec![],
            original_target_routes: vec![],
        }];
        let mut state = ExecutePlan;
        state
            .next(&mut ctx, &TestingEnv::procedure_context())
            .await
            .unwrap();

        let (_, request) = receiver.recv().await.unwrap();
        let Some(Body::Create(create)) = request.body else {
            unreachable!()
        };
        assert_eq!(
            Some("true"),
            create.options.get(SKIP_WAL_KEY).map(String::as_str)
        );
        let new_wal_options: WalOptions =
            serde_json::from_str(create.options.get(WAL_OPTIONS_KEY).unwrap()).unwrap();
        let expected = match &existing_wal_options {
            Some(WalOptions::Noop) => WalOptions::Noop,
            Some(WalOptions::Kafka(_)) => WalOptions::Kafka(KafkaWalOptions {
                topic: "new-topic".to_string(),
                initial_pruned_entry_id: Some(0),
            }),
            None | Some(WalOptions::RaftEngine) | Some(WalOptions::ObjectStore(_)) => {
                WalOptions::RaftEngine
            }
        };
        assert_eq!(expected, new_wal_options);
        let route = ctx.get_table_route_value().await.unwrap();
        let wal_options = get_region_wal_options(&ctx.table_metadata_manager, &route, table_id)
            .await
            .unwrap();
        assert_eq!(Some(&expected), wal_options.get(&2));
        let legacy_default = WalOptions::RaftEngine;
        assert_eq!(
            Some(existing_wal_options.as_ref().unwrap_or(&legacy_default)),
            wal_options.get(&1)
        );
    }

    #[tokio::test]
    async fn test_execute_plan_keeps_real_wal_provider_for_skipped_table() {
        check_execute_plan_skip_wal_provider(Some(WalOptions::RaftEngine)).await;
    }

    #[tokio::test]
    async fn test_execute_plan_keeps_legacy_raft_provider_for_skipped_table() {
        check_execute_plan_skip_wal_provider(None).await;
    }

    #[tokio::test]
    async fn test_execute_plan_keeps_kafka_wal_provider_for_skipped_table() {
        check_execute_plan_skip_wal_provider(Some(WalOptions::Kafka(KafkaWalOptions::new(
            "existing-topic".to_string(),
        ))))
        .await;
    }

    #[tokio::test]
    async fn test_execute_plan_treats_object_store_as_real_wal_provider_for_skipped_table() {
        check_execute_plan_skip_wal_provider(Some(WalOptions::ObjectStore(
            ObjectStoreWalOptions::new("wal".to_string()),
        )))
        .await;
    }

    #[tokio::test]
    async fn test_execute_plan_keeps_noop_for_table_created_without_wal() {
        check_execute_plan_skip_wal_provider(Some(WalOptions::Noop)).await;
    }

    #[test]
    fn test_allocate_region_state_backward_compatibility() {
        // Arrange
        let serialized = r#"{"repartition_state":"AllocateRegion","plan_entries":[]}"#;

        // Act
        let state: Box<dyn State> = serde_json::from_str(serialized).unwrap();

        // Assert
        let allocate_region = state
            .as_any()
            .downcast_ref::<AllocateRegion>()
            .expect("expected AllocateRegion state");
        match allocate_region {
            AllocateRegion::Build(build_plan) => assert!(build_plan.plan_entries.is_empty()),
            AllocateRegion::Execute(_) => panic!("expected build plan"),
        }
    }

    #[test]
    fn test_allocate_region_state_round_trip() {
        // Arrange
        let state: Box<dyn State> = Box::new(AllocateRegion::new(vec![]));

        // Act
        let serialized = serde_json::to_string(&state).unwrap();
        let deserialized: Box<dyn State> = serde_json::from_str(&serialized).unwrap();

        // Assert
        assert_eq!(
            serialized,
            r#"{"repartition_state":"AllocateRegion","Build":{"plan_entries":[]}}"#
        );
        let allocate_region = deserialized
            .as_any()
            .downcast_ref::<AllocateRegion>()
            .expect("expected AllocateRegion state");
        match allocate_region {
            AllocateRegion::Build(build_plan) => assert!(build_plan.plan_entries.is_empty()),
            AllocateRegion::Execute(_) => panic!("expected build plan"),
        }
    }

    #[test]
    fn test_allocate_region_execute_state_round_trip() {
        // Arrange
        let state: Box<dyn State> = Box::new(AllocateRegion::Execute(ExecutePlan));

        // Act
        let serialized = serde_json::to_string(&state).unwrap();
        let deserialized: Box<dyn State> = serde_json::from_str(&serialized).unwrap();

        // Assert
        assert_eq!(
            serialized,
            r#"{"repartition_state":"AllocateRegion","Execute":null}"#
        );
        let allocate_region = deserialized
            .as_any()
            .downcast_ref::<AllocateRegion>()
            .expect("expected AllocateRegion state");
        match allocate_region {
            AllocateRegion::Execute(_) => {}
            AllocateRegion::Build(_) => panic!("expected execute plan"),
        }
    }
    #[test]
    fn test_collect_allocation_sources_use_target_overlap() {
        let table_id = 1024;
        let mut plan = RepartitionPlanEntry {
            group_id: Uuid::nil(),
            source_regions: vec![
                create_region_descriptor(table_id, 2, "x", 100, 200),
                create_region_descriptor(table_id, 1, "x", 0, 100),
            ],
            target_regions: vec![
                create_target_region_descriptor(table_id, 3, "x", 0, 50),
                create_target_region_descriptor(table_id, 4, "x", 50, 150),
                create_target_region_descriptor(table_id, 5, "x", 150, 200),
            ],
            allocated_region_ids: (3..=5).map(|n| RegionId::new(table_id, n)).collect(),
            pending_deallocate_region_ids: vec![],
            transition_map: vec![vec![1, 2], vec![0, 1]],
            original_target_routes: vec![],
        };
        let mut routes = create_current_region_routes(table_id, &[1, 2]);
        routes[0].leader_peer = Some(Peer::empty(10));
        routes[1].leader_peer = Some(Peer::empty(20));
        assert_eq!(
            collect_allocation_sources(&[plan.clone()], &routes),
            vec![
                (RegionId::new(table_id, 3), Some(10)),
                (RegionId::new(table_id, 4), Some(10)),
                (RegionId::new(table_id, 5), Some(20)),
            ]
        );
        // Source enumeration does not change the tie-break for overlapping targets.
        plan.source_regions.reverse();
        plan.transition_map.reverse();
        assert_eq!(
            collect_allocation_sources(std::slice::from_ref(&plan), &routes)[1],
            (RegionId::new(table_id, 4), Some(10))
        );
        plan.transition_map.clear();
        assert_eq!(
            collect_allocation_sources(std::slice::from_ref(&plan), &routes),
            (3..=5)
                .map(|number| (RegionId::new(table_id, number), Some(10)))
                .collect::<Vec<_>>()
        );
        plan.source_regions.clear();
        assert_eq!(
            collect_allocation_sources(&[plan], &routes),
            (3..=5)
                .map(|number| (RegionId::new(table_id, number), None))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_group_allocations_preserves_region_partition_mapping() {
        use common_meta::affinity::AffinityRequirements;
        let table_id = 1024;
        let requirements = |zone: &str| {
            AffinityRequirements::new(HashMap::from([("ZONE".into(), zone.into())])).unwrap()
        };
        let region_requirements = AllocationAffinity {
            requirements: vec![
                Some(requirements("a")),
                Some(requirements("b")),
                Some(requirements("a")),
            ],
            target_sources: HashMap::from([
                (RegionId::new(table_id, 1), 0),
                (RegionId::new(table_id, 2), 1),
                (RegionId::new(table_id, 3), 2),
            ]),
        };
        let regions = vec![
            (1, "p1".into()),
            (2, "p2".into()),
            (3, "p3".into()),
            (4, "p4".into()),
        ];
        let groups = group_allocations(table_id, &regions, &region_requirements);
        assert!(ptr::eq(
            groups[0].affinity.unwrap(),
            region_requirements.requirements[0].as_ref().unwrap(),
        ));
        assert!(!ptr::eq(
            region_requirements.requirements[0].as_ref().unwrap(),
            region_requirements.requirements[2].as_ref().unwrap(),
        ));
        assert_eq!(
            groups,
            vec![
                AllocationGroup {
                    affinity: region_requirements.requirements[0].as_ref(),
                    regions: vec![(1, "p1"), (3, "p3")],
                },
                AllocationGroup {
                    affinity: region_requirements.requirements[1].as_ref(),
                    regions: vec![(2, "p2")],
                },
                AllocationGroup {
                    affinity: None,
                    regions: vec![(4, "p4")],
                },
            ]
        );
    }

    #[tokio::test]
    async fn test_execute_refreshes_affinity_on_retry() {
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use common_meta::affinity::AffinityResolver;
        use common_meta::error::{self as meta_error, Result as MetaResult};
        use common_meta::key::table_route::TableRouteKey;
        use common_meta::peer::PeerAllocator;

        #[derive(Default)]
        struct ChangingResolver {
            calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl AffinityResolver for ChangingResolver {
            async fn resolve(
                &self,
                references: &[AffinityReference],
            ) -> MetaResult<Vec<Option<AffinityRequirements>>> {
                assert_eq!(
                    references,
                    &[
                        AffinityReference::Datanode(1),
                        AffinityReference::Datanode(2)
                    ]
                );
                let generation = self.calls.fetch_add(1, Ordering::Relaxed);
                Ok(references
                    .iter()
                    .map(|_| {
                        AffinityRequirements::new(HashMap::from([(
                            "ZONE".into(),
                            format!("zone-{generation}"),
                        )]))
                    })
                    .collect())
            }
        }

        #[derive(Default)]
        struct RecordingAllocator(Mutex<Vec<Option<AffinityRequirements>>>);

        #[async_trait::async_trait]
        impl PeerAllocator for RecordingAllocator {
            async fn alloc(&self, _num: usize, ctx: &PeerAllocContext) -> MetaResult<Vec<Peer>> {
                self.0.lock().unwrap().push(ctx.affinity.clone());
                meta_error::UnexpectedSnafu {
                    err_msg: "stop before creating regions",
                }
                .fail()
            }
        }

        let env = TestingEnv::new();
        let table_id = 1024;
        let mut routes = create_current_region_routes(table_id, &[1, 2]);
        routes[1].leader_peer = Some(Peer::empty(2));
        env.create_physical_table_metadata_for_repartition(
            table_id,
            routes,
            test_region_wal_options(&[1, 2]),
        )
        .await;
        let (sender, _receiver) = mpsc::channel(1);
        let mut ctx = new_parent_context(
            &env,
            Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(sender))),
            table_id,
        );
        let resolver = Arc::new(ChangingResolver::default());
        let allocator = Arc::new(RecordingAllocator::default());
        ctx.affinity_resolver = Some(resolver.clone());
        ctx.region_routes_allocator = allocator.clone();
        ctx.persistent_ctx.plans = vec![RepartitionPlanEntry {
            group_id: Uuid::nil(),
            source_regions: vec![
                create_region_descriptor(table_id, 1, "x", 0, 100),
                create_region_descriptor(table_id, 2, "x", 100, 200),
            ],
            target_regions: vec![
                create_target_region_descriptor(table_id, 3, "x", 0, 50),
                create_target_region_descriptor(table_id, 4, "x", 50, 100),
                create_target_region_descriptor(table_id, 5, "x", 100, 200),
            ],
            allocated_region_ids: (3..=5).map(|n| RegionId::new(table_id, n)).collect(),
            pending_deallocate_region_ids: vec![],
            transition_map: vec![vec![0, 1], vec![2]],
            original_target_routes: vec![],
        }];
        let procedure_ctx = ProcedureContext {
            procedure_id: ProcedureId::random(),
            provider: Arc::new(MockContextProvider::default()),
            event_context: None,
        };
        for _ in 0..2 {
            assert!(ExecutePlan.next(&mut ctx, &procedure_ctx).await.is_err());
        }
        assert_eq!(resolver.calls.load(Ordering::Relaxed), 2);
        assert_eq!(
            *allocator.0.lock().unwrap(),
            (0..2)
                .map(|generation| AffinityRequirements::new(HashMap::from([(
                    "ZONE".into(),
                    format!("zone-{generation}")
                ),])))
                .collect::<Vec<_>>()
        );
        // Without a resolver, allocation does not need source route metadata.
        // Removing it makes any accidental lookup fail before the recording allocator.
        ctx.affinity_resolver = None;
        env.kv_backend
            .delete(TableRouteKey::new(table_id).to_string().as_bytes(), false)
            .await
            .unwrap();
        assert!(ExecutePlan.next(&mut ctx, &procedure_ctx).await.is_err());
        assert_eq!(resolver.calls.load(Ordering::Relaxed), 2);
        let allocations = allocator.0.lock().unwrap();
        assert_eq!(allocations.len(), 3);
        assert_eq!(allocations.last(), Some(&None));
    }

    #[tokio::test]
    async fn test_resolved_affinity_preserves_source_associations() {
        use common_meta::affinity::AffinityResolver;
        use common_meta::error::Result as MetaResult;

        struct Resolver(Vec<Option<AffinityRequirements>>);

        #[async_trait::async_trait]
        impl AffinityResolver for Resolver {
            async fn resolve(
                &self,
                references: &[AffinityReference],
            ) -> MetaResult<Vec<Option<AffinityRequirements>>> {
                assert_eq!(
                    references,
                    &[
                        AffinityReference::Datanode(2),
                        AffinityReference::Datanode(1)
                    ]
                );
                Ok(self.0.clone())
            }
        }

        let env = TestingEnv::new();
        let table_id = 1024;
        let mut routes = create_current_region_routes(table_id, &[1, 2]);
        routes[1].leader_peer = Some(Peer::empty(2));
        env.create_physical_table_metadata_for_repartition(
            table_id,
            routes,
            test_region_wal_options(&[1, 2]),
        )
        .await;
        let (sender, _receiver) = mpsc::channel(1);
        let mut ctx = new_parent_context(
            &env,
            Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(sender))),
            table_id,
        );
        ctx.persistent_ctx.plans = vec![RepartitionPlanEntry {
            group_id: Uuid::nil(),
            source_regions: vec![
                create_region_descriptor(table_id, 1, "x", 0, 100),
                create_region_descriptor(table_id, 2, "x", 100, 200),
            ],
            target_regions: vec![
                create_target_region_descriptor(table_id, 3, "x", 100, 200),
                create_target_region_descriptor(table_id, 4, "x", 0, 50),
                create_target_region_descriptor(table_id, 5, "x", 50, 100),
            ],
            allocated_region_ids: (3..=5).map(|n| RegionId::new(table_id, n)).collect(),
            pending_deallocate_region_ids: vec![],
            transition_map: vec![vec![1, 2], vec![0]],
            original_target_routes: vec![],
        }];
        let a = AffinityRequirements::new(HashMap::from([("ZONE".into(), "a".into())])).unwrap();
        let b = AffinityRequirements::new(HashMap::from([("ZONE".into(), "b".into())])).unwrap();
        assert!(matches!(
            resolve_allocation_affinity(&ctx, &Resolver(vec![None, Some(a.clone())])).await,
            Err(error::Error::Unexpected { .. })
        ));
        ctx.affinity_fallback = AffinityFallback::Unconstrained;
        for (resolved, expected) in [
            (
                vec![Some(b.clone()), Some(a.clone())],
                HashMap::from([
                    (RegionId::new(table_id, 3), b.clone()),
                    (RegionId::new(table_id, 4), a.clone()),
                    (RegionId::new(table_id, 5), a.clone()),
                ]),
            ),
            (
                vec![None, Some(a.clone())],
                HashMap::from([
                    (RegionId::new(table_id, 4), a.clone()),
                    (RegionId::new(table_id, 5), a),
                ]),
            ),
            (
                vec![Some(b.clone()), None],
                HashMap::from([(RegionId::new(table_id, 3), b)]),
            ),
        ] {
            let affinity = resolve_allocation_affinity(&ctx, &Resolver(resolved))
                .await
                .unwrap();
            assert_eq!(affinity.requirements.len(), 2);
            assert_eq!(
                affinity.target_sources[&RegionId::new(table_id, 4)],
                affinity.target_sources[&RegionId::new(table_id, 5)]
            );
            let actual = affinity
                .target_sources
                .iter()
                .filter_map(|(target, index)| {
                    affinity.requirements[*index]
                        .as_ref()
                        .map(|requirements| (*target, requirements))
                })
                .collect::<HashMap<_, _>>();
            if let Some(first) = actual.get(&RegionId::new(table_id, 4)) {
                let second = actual[&RegionId::new(table_id, 5)];
                assert!(ptr::eq(*first, second));
            }
            assert_eq!(
                actual,
                expected
                    .iter()
                    .map(|(target, requirements)| (*target, requirements))
                    .collect()
            );
        }
    }

    #[tokio::test]
    async fn test_missing_source_leader_requires_explicit_fallback() {
        use common_meta::error::Result as MetaResult;

        struct Resolver;

        #[async_trait::async_trait]
        impl AffinityResolver for Resolver {
            async fn resolve(
                &self,
                references: &[AffinityReference],
            ) -> MetaResult<Vec<Option<AffinityRequirements>>> {
                assert!(references.is_empty());
                Ok(vec![])
            }
        }

        let env = TestingEnv::new();
        let table_id = 1024;
        let mut routes = create_current_region_routes(table_id, &[1]);
        routes[0].leader_peer = None;
        env.create_physical_table_metadata_for_repartition(
            table_id,
            routes,
            test_region_wal_options(&[1]),
        )
        .await;
        let mut ctx = new_parent_context(&env, Arc::new(MockDatanodeManager::new(())), table_id);
        ctx.persistent_ctx.plans = vec![RepartitionPlanEntry {
            group_id: Uuid::nil(),
            source_regions: vec![create_region_descriptor(table_id, 1, "x", 0, 100)],
            target_regions: vec![create_target_region_descriptor(table_id, 2, "x", 0, 100)],
            allocated_region_ids: vec![RegionId::new(table_id, 2)],
            pending_deallocate_region_ids: vec![],
            transition_map: vec![vec![0]],
            original_target_routes: vec![],
        }];
        assert!(matches!(
            resolve_allocation_affinity(&ctx, &Resolver).await,
            Err(error::Error::Unexpected { .. })
        ));
        ctx.affinity_fallback = AffinityFallback::Unconstrained;
        assert!(
            resolve_allocation_affinity(&ctx, &Resolver)
                .await
                .unwrap()
                .target_sources
                .is_empty()
        );
    }
}
