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

pub mod allocate_region;
pub mod collect;
pub mod deallocate_region;
pub mod dispatch;
pub mod gc_requirement;
pub mod group;
pub mod plan;
pub mod repartition_end;
pub mod repartition_start;
pub mod update_partition_metadata;
pub mod utils;

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::fmt::{Debug, Display};
use std::time::{Duration, Instant};

use common_error::ext::BoxedError;
use common_meta::affinity::{AffinityFallback, AffinityResolverRef};
use common_meta::cache_invalidator::CacheInvalidatorRef;
use common_meta::ddl::DdlContext;
use common_meta::ddl::allocator::region_routes::RegionRoutesAllocatorRef;
use common_meta::ddl::allocator::wal_options::WalOptionsAllocatorRef;
use common_meta::ddl::utils::get_region_wal_options;
use common_meta::ddl_manager::{RepartitionProcedureFactory, RepartitionSource};
use common_meta::instruction::CacheIdent;
use common_meta::key::datanode_table::RegionInfo;
use common_meta::key::table_info::TableInfoValue;
use common_meta::key::table_route::TableRouteValue;
use common_meta::key::{DeserializedValueWithBytes, TableMetadataManagerRef};
use common_meta::kv_backend::KvBackendRef;
use common_meta::lock_key::{CatalogLock, SchemaLock, TableLock, TableNameLock};
use common_meta::node_manager::NodeManagerRef;
use common_meta::region_keeper::{MemoryRegionKeeperRef, OperatingRegionGuard};
use common_meta::region_registry::LeaderRegionRegistryRef;
use common_meta::rpc::router::{RegionRoute, operating_leader_region_roles};
use common_meta::wal_provider::RegionWalOptions;
use common_procedure::error::{FromJsonSnafu, ToJsonSnafu};
use common_procedure::{
    BoxedProcedure, Context as ProcedureContext, Error as ProcedureError, EventContext,
    EventTrigger, LockKey, Procedure, ProcedureManagerRef, Result as ProcedureResult, Status,
    StringKey,
};
use common_telemetry::{error, info, warn};
use partition::expr::PartitionExpr;
use serde::{Deserialize, Serialize};
use snafu::{OptionExt, ResultExt};
use store_api::storage::{RegionNumber, TableId};
use table::table_name::TableName;

use crate::error::{self, Result};
use crate::event::repartition::{REPARTITION_EVENT_TYPE, RepartitionEvent};
use crate::procedure::repartition::collect::ProcedureMeta;
use crate::procedure::repartition::deallocate_region::DeallocateRegion;
use crate::procedure::repartition::gc_requirement::RepartitionGcRequirementManagerRef;
use crate::procedure::repartition::group::{
    Context as RepartitionGroupContext, RepartitionGroupProcedure, region_routes,
};
use crate::procedure::repartition::plan::RepartitionPlanEntry;
use crate::procedure::repartition::repartition_start::{RepartitionFrom, RepartitionStart};
use crate::procedure::repartition::update_partition_metadata::PartitionMetadataUpdate;
use crate::procedure::repartition::utils::{
    get_datanode_table_value, rollback_group_metadata_routes,
};
use crate::service::mailbox::MailboxRef;

#[cfg(test)]
pub mod test_util;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PersistentContext {
    pub catalog_name: String,
    pub schema_name: String,
    pub table_name: String,
    pub table_id: TableId,
    pub plans: Vec<RepartitionPlanEntry>,
    #[serde(default)]
    /// Records failed sub-procedures for parent rollback selection.
    ///
    /// The parent repartition procedure uses these entries to decide which plans
    /// require group-metadata restoration and allocated-region cleanup.
    pub failed_procedures: Vec<ProcedureMeta>,
    #[serde(default)]
    /// Records unknown sub-procedures for parent rollback selection.
    ///
    /// Unknown procedures are treated the same as failed ones when selecting the
    /// plan subset that must be rolled back by the parent procedure.
    pub unknown_procedures: Vec<ProcedureMeta>,
    /// The timeout for repartition operations.
    #[serde(with = "humantime_serde", default = "default_timeout")]
    pub timeout: Duration,
    #[serde(default)]
    /// Records table-level partition metadata updated by this repartition.
    pub partition_metadata_update: Option<PartitionMetadataUpdate>,
}

fn default_timeout() -> Duration {
    Duration::from_secs(2 * 60)
}

impl PersistentContext {
    /// Creates a new [PersistentContext] with the given table name, table id and timeout.
    ///
    /// If the timeout is not provided, the default timeout will be used.
    pub fn new(
        TableName {
            catalog_name,
            schema_name,
            table_name,
        }: TableName,
        table_id: TableId,
        timeout: Option<Duration>,
    ) -> Self {
        Self {
            catalog_name,
            schema_name,
            table_name,
            table_id,
            plans: vec![],
            failed_procedures: vec![],
            unknown_procedures: vec![],
            timeout: timeout.unwrap_or_else(default_timeout),
            partition_metadata_update: None,
        }
    }

    pub fn lock_key(&self) -> Vec<StringKey> {
        vec![
            CatalogLock::Read(&self.catalog_name).into(),
            SchemaLock::read(&self.catalog_name, &self.schema_name).into(),
            TableLock::Write(self.table_id).into(),
            TableNameLock::new(&self.catalog_name, &self.schema_name, &self.table_name).into(),
        ]
    }
}

#[derive(Clone)]
pub struct Context {
    pub affinity_resolver: Option<AffinityResolverRef>,
    pub affinity_fallback: AffinityFallback,
    pub persistent_ctx: PersistentContext,
    pub volatile_ctx: VolatileContext,
    pub table_metadata_manager: TableMetadataManagerRef,
    pub memory_region_keeper: MemoryRegionKeeperRef,
    pub node_manager: NodeManagerRef,
    pub leader_region_registry: LeaderRegionRegistryRef,
    /// Metasrv's in-memory store, which holds datanode leases.
    pub in_memory: KvBackendRef,
    pub mailbox: MailboxRef,
    pub server_addr: String,
    pub cache_invalidator: CacheInvalidatorRef,
    pub region_routes_allocator: RegionRoutesAllocatorRef,
    pub wal_options_allocator: WalOptionsAllocatorRef,
    pub start_time: Instant,
}

#[derive(Debug, Clone, Default)]
pub struct VolatileContext {
    pub metrics: Metrics,
    pub dispatch_start_time: Option<Instant>,
}

/// Metrics of repartition.
#[derive(Debug, Clone, Default)]
pub struct Metrics {
    /// Elapsed time of building plan.
    build_plan_elapsed: Duration,
    /// Elapsed time of allocating region.
    allocate_region_elapsed: Duration,
    /// Elapsed time of finishing groups.
    finish_groups_elapsed: Duration,
    /// Elapsed time of deallocating region.
    deallocate_region_elapsed: Duration,
}

impl Display for Metrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let total = self.build_plan_elapsed
            + self.allocate_region_elapsed
            + self.finish_groups_elapsed
            + self.deallocate_region_elapsed;
        write!(f, "total: {:?}", total)?;
        let mut parts = Vec::with_capacity(4);
        if self.build_plan_elapsed > Duration::ZERO {
            parts.push(format!("build_plan_elapsed: {:?}", self.build_plan_elapsed));
        }
        if self.allocate_region_elapsed > Duration::ZERO {
            parts.push(format!(
                "allocate_region_elapsed: {:?}",
                self.allocate_region_elapsed
            ));
        }
        if self.finish_groups_elapsed > Duration::ZERO {
            parts.push(format!(
                "finish_groups_elapsed: {:?}",
                self.finish_groups_elapsed
            ));
        }
        if self.deallocate_region_elapsed > Duration::ZERO {
            parts.push(format!(
                "deallocate_region_elapsed: {:?}",
                self.deallocate_region_elapsed
            ));
        }

        if !parts.is_empty() {
            write!(f, ", {}", parts.join(", "))?;
        }
        Ok(())
    }
}

impl Metrics {
    /// Updates the elapsed time of building plan.
    pub fn update_build_plan_elapsed(&mut self, elapsed: Duration) {
        self.build_plan_elapsed += elapsed;
    }

    /// Updates the elapsed time of allocating region.
    pub fn update_allocate_region_elapsed(&mut self, elapsed: Duration) {
        self.allocate_region_elapsed += elapsed;
    }

    /// Updates the elapsed time of finishing groups.
    pub fn update_finish_groups_elapsed(&mut self, elapsed: Duration) {
        self.finish_groups_elapsed += elapsed;
    }

    /// Updates the elapsed time of deallocating region.
    pub fn update_deallocate_region_elapsed(&mut self, elapsed: Duration) {
        self.deallocate_region_elapsed += elapsed;
    }
}

impl Context {
    pub fn new(
        ddl_ctx: &DdlContext,
        in_memory: KvBackendRef,
        mailbox: MailboxRef,
        server_addr: String,
        persistent_ctx: PersistentContext,
    ) -> Self {
        Self {
            affinity_resolver: ddl_ctx.affinity_resolver.clone(),
            affinity_fallback: ddl_ctx.affinity_fallback,
            persistent_ctx,
            table_metadata_manager: ddl_ctx.table_metadata_manager.clone(),
            memory_region_keeper: ddl_ctx.memory_region_keeper.clone(),
            node_manager: ddl_ctx.node_manager.clone(),
            leader_region_registry: ddl_ctx.leader_region_registry.clone(),
            in_memory,
            mailbox,
            server_addr,
            cache_invalidator: ddl_ctx.cache_invalidator.clone(),
            region_routes_allocator: ddl_ctx.table_metadata_allocator.region_routes_allocator(),
            wal_options_allocator: ddl_ctx.table_metadata_allocator.wal_options_allocator(),
            start_time: Instant::now(),
            volatile_ctx: VolatileContext::default(),
        }
    }

    /// Returns the next operation's timeout.
    pub fn next_operation_timeout(&self) -> Option<Duration> {
        self.persistent_ctx
            .timeout
            .checked_sub(self.start_time.elapsed())
    }

    /// Updates the elapsed time of building plan.
    pub fn update_build_plan_elapsed(&mut self, elapsed: Duration) {
        self.volatile_ctx.metrics.update_build_plan_elapsed(elapsed);
    }

    /// Updates the elapsed time of allocating region.
    pub fn update_allocate_region_elapsed(&mut self, elapsed: Duration) {
        self.volatile_ctx
            .metrics
            .update_allocate_region_elapsed(elapsed);
    }

    /// Updates the elapsed time of finishing groups.
    pub fn update_finish_groups_elapsed(&mut self, elapsed: Duration) {
        self.volatile_ctx
            .metrics
            .update_finish_groups_elapsed(elapsed);
    }

    /// Updates the elapsed time of deallocating region.
    pub fn update_deallocate_region_elapsed(&mut self, elapsed: Duration) {
        self.volatile_ctx
            .metrics
            .update_deallocate_region_elapsed(elapsed);
    }

    /// Retrieves the table route value for the given table id.
    ///
    /// Retry:
    /// - Failed to retrieve the metadata of table.
    ///
    /// Abort:
    /// - Table route not found.
    pub async fn get_table_route_value(
        &self,
    ) -> Result<DeserializedValueWithBytes<TableRouteValue>> {
        let table_id = self.persistent_ctx.table_id;
        let table_route_value = self
            .table_metadata_manager
            .table_route_manager()
            .table_route_storage()
            .get_with_raw_bytes(table_id)
            .await
            .map_err(BoxedError::new)
            .with_context(|_| error::RetryLaterWithSourceSnafu {
                reason: format!("Failed to get table route for table: {}", table_id),
            })?
            .context(error::TableRouteNotFoundSnafu { table_id })?;

        Ok(table_route_value)
    }

    async fn reserve_region_numbers(
        &self,
        current: &DeserializedValueWithBytes<TableRouteValue>,
        count: usize,
    ) -> Result<RegionNumber> {
        let table_id = self.persistent_ctx.table_id;
        self.table_metadata_manager
            .table_route_manager()
            .try_reserve_region_numbers(table_id, current, count)
            .await
            .context(error::TableMetadataManagerSnafu)?
            .with_context(|| error::RetryLaterSnafu {
                reason: format!(
                    "Table route changed while reserving region numbers for table {table_id}"
                ),
            })
    }

    /// Retrieves the table info value for the given table id.
    ///
    /// Retry:
    /// - Failed to retrieve the metadata of table.
    ///
    /// Abort:
    /// - Table info not found.
    pub async fn get_raw_table_info_value(
        &self,
    ) -> Result<DeserializedValueWithBytes<TableInfoValue>> {
        let table_id = self.persistent_ctx.table_id;
        let table_info_value = self
            .table_metadata_manager
            .table_info_manager()
            .get(table_id)
            .await
            .map_err(BoxedError::new)
            .with_context(|_| error::RetryLaterWithSourceSnafu {
                reason: format!("Failed to get table info for table: {}", table_id),
            })?
            .context(error::TableInfoNotFoundSnafu { table_id })?;

        Ok(table_info_value)
    }

    pub async fn get_table_info_value(&self) -> Result<TableInfoValue> {
        let table_info_value = self.get_raw_table_info_value().await?.into_inner();
        Ok(table_info_value)
    }

    /// Updates the table info.
    pub async fn update_table_info(
        &self,
        current_table_info_value: &DeserializedValueWithBytes<TableInfoValue>,
        new_table_info_value: TableInfoValue,
    ) -> Result<()> {
        let table_id = self.persistent_ctx.table_id;
        self.table_metadata_manager
            .update_table_info(
                current_table_info_value,
                None,
                new_table_info_value.table_info,
            )
            .await
            .map_err(BoxedError::new)
            .with_context(|_| error::RetryLaterWithSourceSnafu {
                reason: format!("Failed to update table info for table: {}", table_id),
            })
    }

    /// Updates the table route.
    ///
    /// Retry:
    /// - Failed to retrieve the metadata of datanode table.
    ///
    /// Abort:
    /// - Table route not found.
    /// - Failed to update the table route.
    pub async fn update_table_route(
        &self,
        current_table_route_value: &DeserializedValueWithBytes<TableRouteValue>,
        new_region_routes: Vec<RegionRoute>,
        new_region_wal_options: RegionWalOptions,
    ) -> Result<()> {
        let table_id = self.persistent_ctx.table_id;
        if new_region_routes.is_empty() {
            return error::UnexpectedSnafu {
                violated: format!("new_region_routes is empty for table: {}", table_id),
            }
            .fail();
        }
        let datanode_id = new_region_routes
            .first()
            .unwrap()
            .leader_peer
            .as_ref()
            .context(error::NoLeaderSnafu)?
            .id;
        let datanode_table_value =
            get_datanode_table_value(&self.table_metadata_manager, table_id, datanode_id).await?;

        let RegionInfo { region_options, .. } = &datanode_table_value.region_info;

        let mut region_wal_options = get_region_wal_options(
            &self.table_metadata_manager,
            current_table_route_value,
            table_id,
        )
        .await
        .context(error::TableMetadataManagerSnafu)?;
        // Legacy regions without a persisted WAL option use RaftEngine. Only
        // existing routes get this default; allocated regions must supply one.
        for route in current_table_route_value.region_routes().unwrap() {
            region_wal_options
                .entry(route.region.id.region_number())
                .or_default();
        }

        // Merge and validate the new region wal options.
        let validated_region_wal_options =
            crate::procedure::repartition::utils::merge_and_validate_region_wal_options(
                &region_wal_options,
                new_region_wal_options,
                &new_region_routes,
                table_id,
            )?;
        info!(
            "Updating table route for table: {}, new region routes: {:?}",
            table_id, new_region_routes
        );
        self.table_metadata_manager
            .update_table_route(
                table_id,
                datanode_table_value.region_info.clone(),
                current_table_route_value,
                new_region_routes,
                region_options,
                &validated_region_wal_options,
            )
            .await
            .context(error::TableMetadataManagerSnafu)
    }

    /// Broadcasts the invalidate table cache message.
    pub async fn invalidate_table_cache(&self) -> Result<()> {
        let table_id = self.persistent_ctx.table_id;
        let subject = format!(
            "Invalidate table cache for repartition table, table: {}",
            table_id,
        );
        let ctx = common_meta::cache_invalidator::Context {
            subject: Some(subject),
        };
        let _ = self
            .cache_invalidator
            .invalidate(
                &ctx,
                &[
                    CacheIdent::TableId(table_id),
                    CacheIdent::TableName(TableName {
                        catalog_name: self.persistent_ctx.catalog_name.clone(),
                        schema_name: self.persistent_ctx.schema_name.clone(),
                        table_name: self.persistent_ctx.table_name.clone(),
                    }),
                ],
            )
            .await;
        Ok(())
    }

    pub fn register_operating_regions(
        memory_region_keeper: &MemoryRegionKeeperRef,
        region_routes: &[RegionRoute],
    ) -> Result<Vec<OperatingRegionGuard>> {
        let mut operating_guards = Vec::with_capacity(region_routes.len());
        for (region_id, datanode_id, role) in operating_leader_region_roles(region_routes) {
            let guard = memory_region_keeper
                .register_with_role(datanode_id, region_id, role)
                .context(error::RegionOperatingRaceSnafu {
                    peer_id: datanode_id,
                    region_id,
                })?;
            operating_guards.push(guard);
        }
        Ok(operating_guards)
    }
}

#[async_trait::async_trait]
#[typetag::serde(tag = "repartition_state")]
pub(crate) trait State: Sync + Send + Debug {
    fn name(&self) -> &'static str {
        let type_name = std::any::type_name::<Self>();
        // short name
        type_name.split("::").last().unwrap_or(type_name)
    }

    /// Yields the next [State] and [Status].
    async fn next(
        &mut self,
        ctx: &mut Context,
        procedure_ctx: &ProcedureContext,
    ) -> Result<(Box<dyn State>, Status)>;

    fn as_any(&self) -> &dyn Any;
}

pub struct RepartitionProcedure {
    state: Box<dyn State>,
    context: Context,
}

#[derive(Debug, Serialize)]
struct RepartitionData<'a> {
    state: &'a dyn State,
    persistent_ctx: &'a PersistentContext,
}

#[derive(Debug, Deserialize)]
struct RepartitionDataOwned {
    state: Box<dyn State>,
    persistent_ctx: PersistentContext,
}

impl RepartitionProcedure {
    const TYPE_NAME: &'static str = "metasrv-procedure::Repartition";

    pub fn new(from: RepartitionFrom, to_exprs: Vec<PartitionExpr>, context: Context) -> Self {
        let state = Box::new(RepartitionStart::new(from, to_exprs));

        Self { state, context }
    }

    pub fn from_json<F>(json: &str, ctx_factory: F) -> ProcedureResult<Self>
    where
        F: FnOnce(PersistentContext) -> Context,
    {
        let RepartitionDataOwned {
            state,
            persistent_ctx,
        } = serde_json::from_str(json).context(FromJsonSnafu)?;
        let context = ctx_factory(persistent_ctx);

        Ok(Self { state, context })
    }

    /// Returns whether parent rollback should run.
    ///
    /// This uses an "after repartition metadata update" semantic: once execution
    /// reaches `UpdatePartitionMetadata` or any later rollback-active state,
    /// rollback must try to clean metadata written by the repartition procedure.
    ///
    /// Notes:
    /// - `RepartitionStart`: no-op, because no metadata has been updated yet.
    /// - `UpdatePartitionMetadata`: rollback table partition metadata.
    /// - `AllocateRegion` / `Dispatch` / `Collect`: rollback table partition metadata
    ///   and allocated region metadata. In `Collect`, also deallocate the sources retired
    ///   by the groups that succeeded.
    /// - `DeallocateRegion`: deallocate the retired sources, nothing is rolled back.
    /// - `RepartitionEnd`: no-op.
    fn should_rollback(&self) -> bool {
        self.state
            .as_any()
            .is::<update_partition_metadata::UpdatePartitionMetadata>()
            || self.state.as_any().is::<allocate_region::AllocateRegion>()
            || self.state.as_any().is::<dispatch::Dispatch>()
            || self.state.as_any().is::<collect::Collect>()
            || self.state.as_any().is::<DeallocateRegion>()
    }

    /// Returns the sources retired by the groups that succeeded.
    ///
    /// Rollback does not restore these groups, so their retired sources stay staging until
    /// they are deallocated.
    fn retired_region_ids(&self) -> HashSet<store_api::storage::RegionId> {
        let plans = &self.context.persistent_ctx.plans;
        if self.state.as_any().is::<DeallocateRegion>() {
            return plans
                .iter()
                .flat_map(|plan| plan.pending_deallocate_region_ids.iter().copied())
                .collect();
        }
        let Some(collect) = self.state.as_any().downcast_ref::<collect::Collect>() else {
            return HashSet::new();
        };
        collect
            .succeeded_procedures
            .iter()
            .flat_map(|procedure_meta| {
                plans[procedure_meta.plan_index]
                    .pending_deallocate_region_ids
                    .iter()
                    .copied()
            })
            .collect()
    }

    fn rollback_plan_indices(&self) -> HashSet<usize> {
        self.context
            .persistent_ctx
            .failed_procedures
            .iter()
            .chain(self.context.persistent_ctx.unknown_procedures.iter())
            .map(|procedure_meta| procedure_meta.plan_index)
            .collect()
    }

    /// Returns allocated region ids that parent rollback should remove.
    ///
    /// Rollback uses an "after region allocation" semantic:
    /// - in `AllocateRegion` and `Dispatch`, all allocated regions belong to the
    ///   current repartition attempt and must be cleaned up.
    /// - in `Collect`, only the plans referenced by failed or unknown
    ///   sub-procedures should be rolled back.
    fn rollback_allocated_region_ids(&self) -> HashSet<store_api::storage::RegionId> {
        if self.state.as_any().is::<allocate_region::AllocateRegion>()
            || self.state.as_any().is::<dispatch::Dispatch>()
        {
            return self
                .context
                .persistent_ctx
                .plans
                .iter()
                .flat_map(|plan| plan.allocated_region_ids.iter().copied())
                .collect();
        }

        self.rollback_plan_indices()
            .into_iter()
            .flat_map(|plan_index| {
                self.context.persistent_ctx.plans[plan_index]
                    .allocated_region_ids
                    .iter()
                    .copied()
            })
            .collect()
    }

    /// Restores group-level staging metadata for failed/unknown plans.
    ///
    /// The helper mutates `region_routes` in memory.
    async fn rollback_group_metadata_for_selected_plans(
        &mut self,
        region_routes: &mut [RegionRoute],
    ) -> Result<()> {
        let rollback_plan_indices = self.rollback_plan_indices();
        if rollback_plan_indices.is_empty() {
            return Ok(());
        }

        let mut region_routes_map = region_routes
            .iter_mut()
            .map(|route| (route.region.id, route))
            .collect::<HashMap<_, _>>();
        for plan_index in rollback_plan_indices {
            let plan = &self.context.persistent_ctx.plans[plan_index];
            rollback_group_metadata_routes(
                plan.group_id,
                &plan.source_regions,
                &plan.original_target_routes,
                &plan.allocated_region_ids,
                &plan.pending_deallocate_region_ids,
                &mut region_routes_map,
            )?;
        }

        Ok(())
    }

    async fn rollback_partition_metadata(&mut self) -> Result<()> {
        let Some(update) = self
            .context
            .persistent_ctx
            .partition_metadata_update
            .as_ref()
        else {
            return Ok(());
        };
        let table_info_value = self.context.get_raw_table_info_value().await?;
        let current_partition_key_indices = &table_info_value.table_info.meta.partition_key_indices;
        let Some(new_partition_key_indices) = update.rollback_partition_key_indices(
            self.context.persistent_ctx.table_id,
            current_partition_key_indices,
        )?
        else {
            return Ok(());
        };

        let mut new_table_info = table_info_value.table_info.clone();
        new_table_info.meta.partition_key_indices = new_partition_key_indices;
        self.context
            .update_table_info(&table_info_value, table_info_value.update(new_table_info))
            .await?;

        // Do not invalidate the table cache here. The table routes may still
        // contain partition expressions until `rollback_inner` rolls them back.
        // Exposing cleared partition columns with partitioned routes can build
        // an inconsistent partition rule. The cache is invalidated once after
        // both partition metadata and routes are rolled back.

        Ok(())
    }

    async fn rollback_inner(&mut self, procedure_ctx: &ProcedureContext) -> Result<()> {
        if !self.should_rollback() {
            return Ok(());
        }

        let table_id = self.context.persistent_ctx.table_id;
        let allocated_region_ids = self.rollback_allocated_region_ids();
        let retired_region_ids = self.retired_region_ids();

        let table_lock = TableLock::Write(table_id).into();
        let _guard = procedure_ctx.provider.acquire_lock(&table_lock).await;

        if self.state.as_any().is::<DeallocateRegion>() {
            if !retired_region_ids.is_empty() {
                DeallocateRegion::deallocate(&self.context, &retired_region_ids).await?;
            }
            return Ok(());
        }

        self.rollback_partition_metadata().await?;
        let table_route_value = self.context.get_table_route_value().await?;
        let original_region_routes = region_routes(table_id, table_route_value.get_inner_ref())?;
        let mut current_region_routes = original_region_routes.clone();
        self.rollback_group_metadata_for_selected_plans(&mut current_region_routes)
            .await?;
        let allocated_region_routes = DeallocateRegion::filter_deallocatable_region_routes(
            table_id,
            &current_region_routes,
            &allocated_region_ids,
        );
        if !allocated_region_routes.is_empty() {
            let table = TableName {
                catalog_name: self.context.persistent_ctx.catalog_name.clone(),
                schema_name: self.context.persistent_ctx.schema_name.clone(),
                table_name: self.context.persistent_ctx.table_name.clone(),
            };
            // Memory guards are not required here,
            // because the table metadata still contains routes for the deallocating regions.
            if let Err(err) = DeallocateRegion::deallocate_regions(
                &self.context.node_manager,
                &self.context.leader_region_registry,
                table,
                table_id,
                &allocated_region_routes,
            )
            .await
            {
                warn!(err; "Failed to drop allocated regions during repartition rollback, table_id: {}, regions: {:?}", table_id, allocated_region_ids);
            }
        }

        let new_region_routes =
            DeallocateRegion::generate_region_routes(&current_region_routes, &allocated_region_ids);

        if new_region_routes != *original_region_routes {
            self.context
                .update_table_route(&table_route_value, new_region_routes, HashMap::new())
                .await
                .map_err(BoxedError::new)
                .with_context(|_| error::RetryLaterWithSourceSnafu {
                    reason: format!(
                        "Failed to rollback allocated region routes for repartition table: {}",
                        table_id
                    ),
                })?;
        }

        if let Err(err) = self.context.invalidate_table_cache().await {
            warn!(err; "Failed to invalidate table cache during repartition rollback, table_id: {}", table_id);
        }

        // Last, so that a drop failing on every retry can't keep the failed groups from being
        // restored. The steps above are idempotent when the rollback is retried.
        if !retired_region_ids.is_empty() {
            DeallocateRegion::deallocate(&self.context, &retired_region_ids).await?;
        }

        Ok(())
    }
}

#[async_trait::async_trait]
impl Procedure for RepartitionProcedure {
    fn type_name(&self) -> &str {
        Self::TYPE_NAME
    }

    #[tracing::instrument(skip_all, fields(
        state = %self.state.name(),
        table_id = %self.context.persistent_ctx.table_id
    ))]
    async fn execute(&mut self, _ctx: &ProcedureContext) -> ProcedureResult<Status> {
        let state = &mut self.state;
        let state_name = state.name();
        // Log state transition
        common_telemetry::info!(
            "Repartition procedure executing state: {}, table_id: {}",
            state_name,
            self.context.persistent_ctx.table_id
        );
        match state.next(&mut self.context, _ctx).await {
            Ok((next, status)) => {
                *state = next;
                Ok(status)
            }
            Err(e) => {
                if e.is_retryable() {
                    Err(ProcedureError::retry_later(e))
                } else {
                    error!(
                        e;
                        "Repartition procedure failed, table id: {}",
                        self.context.persistent_ctx.table_id,
                    );
                    Err(ProcedureError::external(e))
                }
            }
        }
    }

    async fn rollback(&mut self, ctx: &ProcedureContext) -> ProcedureResult<()> {
        self.rollback_inner(ctx)
            .await
            .map_err(ProcedureError::external)
    }

    fn rollback_supported(&self) -> bool {
        true
    }

    fn dump(&self) -> ProcedureResult<String> {
        let data = RepartitionData {
            state: self.state.as_ref(),
            persistent_ctx: &self.context.persistent_ctx,
        };
        serde_json::to_string(&data).context(ToJsonSnafu)
    }

    fn lock_key(&self) -> LockKey {
        LockKey::new(self.context.persistent_ctx.lock_key())
    }

    fn event(&self, ctx: &EventContext<'_>) -> Option<Box<dyn common_event_recorder::Event>> {
        if !ctx.event_type_filter.allows(REPARTITION_EVENT_TYPE) {
            return None;
        }

        let event = if matches!(ctx.trigger, EventTrigger::Submitted) {
            let start = self.state.as_any().downcast_ref::<RepartitionStart>()?;
            RepartitionEvent::submitted(&self.context.persistent_ctx, start)
        } else {
            RepartitionEvent::lifecycle(&self.context.persistent_ctx)
        };
        Some(Box::new(event))
    }
}

pub struct DefaultRepartitionProcedureFactory {
    in_memory: KvBackendRef,
    mailbox: MailboxRef,
    server_addr: String,
    gc_requirement_manager: RepartitionGcRequirementManagerRef,
}

impl DefaultRepartitionProcedureFactory {
    pub fn new(
        in_memory: KvBackendRef,
        mailbox: MailboxRef,
        server_addr: String,
        gc_requirement_manager: RepartitionGcRequirementManagerRef,
    ) -> Self {
        Self {
            in_memory,
            mailbox,
            server_addr,
            gc_requirement_manager,
        }
    }
}

/// Rejects new repartition requests when metasrv GC is disabled.
///
/// Procedure loaders are still delegated to the enabled factory so procedures
/// persisted before a metasrv restart remain recoverable after GC is re-enabled.
pub struct GcDisabledRepartitionProcedureFactory {
    enabled_factory: DefaultRepartitionProcedureFactory,
}

impl GcDisabledRepartitionProcedureFactory {
    pub fn new(
        in_memory: KvBackendRef,
        mailbox: MailboxRef,
        server_addr: String,
        gc_requirement_manager: RepartitionGcRequirementManagerRef,
    ) -> Self {
        Self {
            enabled_factory: DefaultRepartitionProcedureFactory::new(
                in_memory,
                mailbox,
                server_addr,
                gc_requirement_manager,
            ),
        }
    }
}

#[async_trait::async_trait]
impl RepartitionProcedureFactory for GcDisabledRepartitionProcedureFactory {
    fn create(
        &self,
        _ddl_ctx: &DdlContext,
        _table_name: TableName,
        _table_id: TableId,
        _source: RepartitionSource,
        _to_exprs: Vec<String>,
        _timeout: Option<Duration>,
    ) -> std::result::Result<BoxedProcedure, BoxedError> {
        Err(BoxedError::new(
            error::InvalidArgumentsSnafu {
                err_msg: "Repartition requires metasrv GC to be enabled".to_string(),
            }
            .build(),
        ))
    }

    fn register_loaders(
        &self,
        ddl_ctx: &DdlContext,
        procedure_manager: &ProcedureManagerRef,
    ) -> std::result::Result<(), BoxedError> {
        self.enabled_factory
            .register_loaders(ddl_ctx, procedure_manager)
    }

    async fn ensure_gc_requirement(&self) -> std::result::Result<(), BoxedError> {
        Err(BoxedError::new(
            error::InvalidArgumentsSnafu {
                err_msg: "Repartition requires metasrv GC to be enabled".to_string(),
            }
            .build(),
        ))
    }
}

#[async_trait::async_trait]
impl RepartitionProcedureFactory for DefaultRepartitionProcedureFactory {
    fn create(
        &self,
        ddl_ctx: &DdlContext,
        table_name: TableName,
        table_id: TableId,
        source: RepartitionSource,
        to_exprs: Vec<String>,
        timeout: Option<Duration>,
    ) -> std::result::Result<BoxedProcedure, BoxedError> {
        let persistent_ctx = PersistentContext::new(table_name, table_id, timeout);
        let from = match source {
            RepartitionSource::Partitioned {
                exprs,
                target_partition_columns,
            } => {
                let exprs = exprs
                    .iter()
                    .map(|e| {
                        PartitionExpr::from_json_str(e)
                            .context(error::DeserializePartitionExprSnafu)?
                            .context(error::EmptyPartitionExprSnafu)
                    })
                    .collect::<Result<Vec<_>>>()
                    .map_err(BoxedError::new)?;
                RepartitionFrom::Partitioned {
                    exprs,
                    target_partition_columns,
                }
            }
            RepartitionSource::Unpartitioned { partition_columns } => {
                RepartitionFrom::Unpartitioned { partition_columns }
            }
        };
        let to_exprs = to_exprs
            .iter()
            .map(|e| {
                PartitionExpr::from_json_str(e)
                    .context(error::DeserializePartitionExprSnafu)?
                    .context(error::EmptyPartitionExprSnafu)
            })
            .collect::<Result<Vec<_>>>()
            .map_err(BoxedError::new)?;

        let procedure = RepartitionProcedure::new(
            from,
            to_exprs,
            Context::new(
                ddl_ctx,
                self.in_memory.clone(),
                self.mailbox.clone(),
                self.server_addr.clone(),
                persistent_ctx,
            ),
        );

        Ok(Box::new(procedure))
    }

    fn register_loaders(
        &self,
        ddl_ctx: &DdlContext,
        procedure_manager: &ProcedureManagerRef,
    ) -> std::result::Result<(), BoxedError> {
        // Registers the repartition procedure loader.
        let in_memory = self.in_memory.clone();
        let mailbox = self.mailbox.clone();
        let server_addr = self.server_addr.clone();
        let moved_ddl_ctx = ddl_ctx.clone();
        procedure_manager
            .register_loader(
                RepartitionProcedure::TYPE_NAME,
                Box::new(move |json| {
                    let in_memory = in_memory.clone();
                    let mailbox = mailbox.clone();
                    let server_addr = server_addr.clone();
                    let ddl_ctx = moved_ddl_ctx.clone();
                    let factory = move |persistent_ctx| {
                        Context::new(&ddl_ctx, in_memory, mailbox, server_addr, persistent_ctx)
                    };
                    RepartitionProcedure::from_json(json, factory).map(|p| Box::new(p) as _)
                }),
            )
            .map_err(BoxedError::new)?;

        // Registers the repartition group procedure loader.
        let mailbox = self.mailbox.clone();
        let server_addr = self.server_addr.clone();
        let moved_ddl_ctx = ddl_ctx.clone();
        procedure_manager
            .register_loader(
                RepartitionGroupProcedure::TYPE_NAME,
                Box::new(move |json| {
                    let mailbox = mailbox.clone();
                    let server_addr = server_addr.clone();
                    let ddl_ctx = moved_ddl_ctx.clone();
                    let factory = move |persistent_ctx| {
                        RepartitionGroupContext::new(&ddl_ctx, mailbox, server_addr, persistent_ctx)
                    };
                    RepartitionGroupProcedure::from_json(json, factory).map(|p| Box::new(p) as _)
                }),
            )
            .map_err(BoxedError::new)?;

        Ok(())
    }

    async fn ensure_gc_requirement(&self) -> std::result::Result<(), BoxedError> {
        self.gc_requirement_manager
            .require_gc()
            .await
            .map_err(BoxedError::new)
    }
}

#[cfg(test)]
mod tests {
    use crate::procedure::test_util::{procedure_context_with_receivers, procedure_state_receiver};
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use api::v1::region::{RegionRequest, region_request};
    use common_error::ext::{BoxedError, ErrorExt};
    use common_error::mock::MockError;
    use common_error::status_code::StatusCode;
    use common_event_recorder::EventTypeFilter;
    use common_meta::ddl::test_util::datanode_handler::{
        DatanodeWatcher, NaiveDatanodeHandler, UnexpectedErrorDatanodeHandler,
    };
    use common_meta::error;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::peer::Peer;
    use common_meta::region_keeper::MemoryRegionKeeper;
    use common_meta::rpc::router::{LeaderState, Region, RegionRoute};
    use common_meta::state_store::KvStateStore;
    use common_meta::test_util::MockDatanodeManager;
    use common_procedure::local::{LocalManager, ManagerConfig};
    use common_procedure::{Error as ProcedureError, Procedure, ProcedureId, ProcedureState};
    use store_api::region_engine::RegionRole;
    use store_api::storage::RegionId;
    use table::table_name::TableName;
    use tokio::sync::mpsc;
    use uuid::Uuid;

    use super::*;
    use crate::procedure::repartition::allocate_region::AllocateRegion;
    use crate::procedure::repartition::collect::Collect;
    use crate::procedure::repartition::deallocate_region::DeallocateRegion;
    use crate::procedure::repartition::dispatch::Dispatch;
    use crate::procedure::repartition::gc_requirement::RepartitionGcRequirementManager;
    use crate::procedure::repartition::group::update_metadata::UpdateMetadata;
    use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};
    use crate::procedure::repartition::repartition_end::RepartitionEnd;
    use crate::procedure::repartition::test_util::{
        TestingEnv, assert_parent_state, current_parent_region_routes, extract_subprocedure_ids,
        new_parent_context, range_expr, test_region_route, test_region_wal_options,
    };
    use crate::procedure::repartition::update_partition_metadata::{
        PartitionMetadataUpdate, UpdatePartitionMetadata,
    };

    fn test_plan(table_id: TableId) -> RepartitionPlanEntry {
        RepartitionPlanEntry {
            group_id: uuid::Uuid::new_v4(),
            source_regions: vec![SourceRegionDescriptor::partitioned(
                RegionId::new(table_id, 1),
                range_expr("x", 0, 100),
            )],
            target_regions: vec![
                TargetRegionDescriptor {
                    region_id: RegionId::new(table_id, 1),
                    partition_expr: range_expr("x", 0, 50),
                },
                TargetRegionDescriptor {
                    region_id: RegionId::new(table_id, 3),
                    partition_expr: range_expr("x", 50, 100),
                },
            ],
            allocated_region_ids: vec![RegionId::new(table_id, 3)],
            pending_deallocate_region_ids: vec![],
            transition_map: vec![vec![0, 1]],
            original_target_routes: vec![],
        }
    }

    fn with_rollback_metadata(
        mut plan: RepartitionPlanEntry,
        original_target_routes: Vec<RegionRoute>,
    ) -> RepartitionPlanEntry {
        plan.original_target_routes = original_target_routes;
        plan
    }

    fn apply_group_staging(
        plan: &RepartitionPlanEntry,
        current_region_routes: &[RegionRoute],
    ) -> Vec<RegionRoute> {
        UpdateMetadata::apply_staging_region_routes(
            plan.group_id,
            &plan.source_regions,
            &plan.target_regions,
            &plan.pending_deallocate_region_ids,
            current_region_routes,
        )
        .unwrap()
    }

    fn exit_group_staging(
        plan: &RepartitionPlanEntry,
        current_region_routes: &[RegionRoute],
    ) -> Vec<RegionRoute> {
        UpdateMetadata::exit_staging_region_routes(
            plan.group_id,
            &plan.source_regions,
            &plan.target_regions,
            &plan.pending_deallocate_region_ids,
            current_region_routes,
        )
        .unwrap()
    }

    fn region_route_by_id(region_routes: &[RegionRoute], region_id: RegionId) -> &RegionRoute {
        region_routes
            .iter()
            .find(|route| route.region.id == region_id)
            .unwrap()
    }

    async fn table_partition_key_indices(ctx: &Context) -> Vec<usize> {
        ctx.get_table_info_value()
            .await
            .unwrap()
            .table_info
            .meta
            .partition_key_indices
    }

    fn test_procedure(state: Box<dyn State>, context: Context) -> RepartitionProcedure {
        RepartitionProcedure { state, context }
    }

    fn test_context(env: &TestingEnv, table_id: TableId) -> Context {
        let node_manager = Arc::new(MockDatanodeManager::new(UnexpectedErrorDatanodeHandler));
        let ddl_ctx = env.ddl_context(node_manager);
        let persistent_ctx = PersistentContext::new(
            TableName::new("test_catalog", "test_schema", "test_table"),
            table_id,
            None,
        );

        Context::new(
            &ddl_ctx,
            Arc::new(MemoryKvBackend::new()),
            env.mailbox_ctx.mailbox().clone(),
            env.server_addr.clone(),
            persistent_ctx,
        )
    }

    #[test]
    fn test_gc_disabled_factory_rejects_repartition_and_registers_loaders() {
        let env = TestingEnv::new();
        let node_manager = Arc::new(MockDatanodeManager::new(UnexpectedErrorDatanodeHandler));
        let ddl_ctx = env.ddl_context(node_manager);
        let factory = GcDisabledRepartitionProcedureFactory::new(
            Arc::new(MemoryKvBackend::new()),
            env.mailbox_ctx.mailbox().clone(),
            env.server_addr.clone(),
            Arc::new(RepartitionGcRequirementManager::new(env.kv_backend.clone())),
        );

        let err = factory
            .create(
                &ddl_ctx,
                TableName::new("test_catalog", "test_schema", "test_table"),
                1024,
                RepartitionSource::Unpartitioned {
                    partition_columns: vec![],
                },
                vec![],
                None,
            )
            .err()
            .expect("GC-disabled factory must reject repartition");

        assert_eq!(StatusCode::InvalidArguments, err.status_code());
        assert_eq!(
            "Invalid arguments: Repartition requires metasrv GC to be enabled",
            err.to_string()
        );

        let state_store = Arc::new(KvStateStore::new(env.kv_backend));
        let procedure_manager = Arc::new(LocalManager::new(
            ManagerConfig::default(),
            state_store.clone(),
            state_store,
            None,
            None,
        ));
        let procedure_manager_ref: ProcedureManagerRef = procedure_manager.clone();
        factory
            .register_loaders(&ddl_ctx, &procedure_manager_ref)
            .unwrap();
        assert!(procedure_manager.contains_loader(RepartitionProcedure::TYPE_NAME));
        assert!(procedure_manager.contains_loader(RepartitionGroupProcedure::TYPE_NAME));
    }

    #[test]
    fn test_filter_allocated_region_routes() {
        let table_id = 1024;
        let region_routes = vec![
            test_region_route(RegionId::new(table_id, 1), "a"),
            test_region_route(RegionId::new(table_id, 2), "b"),
        ];
        let allocated_region_ids = HashSet::from([RegionId::new(table_id, 2)]);

        let new_region_routes =
            DeallocateRegion::generate_region_routes(&region_routes, &allocated_region_ids);

        assert_eq!(new_region_routes.len(), 1);
        assert_eq!(new_region_routes[0].region.id, RegionId::new(table_id, 1));
    }

    #[test]
    fn test_should_rollback_after_metadata_update() {
        let env = TestingEnv::new();
        let table_id = 1024;

        let procedure = test_procedure(
            Box::new(RepartitionStart::new(
                RepartitionFrom::Partitioned {
                    exprs: vec![],
                    target_partition_columns: None,
                },
                vec![],
            )),
            test_context(&env, table_id),
        );
        assert!(!procedure.should_rollback());

        let procedure = test_procedure(
            Box::new(UpdatePartitionMetadata::new(vec![])),
            test_context(&env, table_id),
        );
        assert!(procedure.should_rollback());

        let procedure = test_procedure(
            Box::new(AllocateRegion::new(vec![])),
            test_context(&env, table_id),
        );
        assert!(procedure.should_rollback());

        let procedure = test_procedure(Box::new(Dispatch), test_context(&env, table_id));
        assert!(procedure.should_rollback());

        let procedure =
            test_procedure(Box::new(Collect::new(vec![])), test_context(&env, table_id));
        assert!(procedure.should_rollback());

        let procedure = test_procedure(Box::new(DeallocateRegion), test_context(&env, table_id));
        assert!(procedure.should_rollback());

        let procedure = test_procedure(Box::new(RepartitionEnd), test_context(&env, table_id));
        assert!(!procedure.should_rollback());
    }

    #[test]
    fn test_event_hook_records_submitted_and_lightweight_lifecycle_events() {
        let env = TestingEnv::new();
        let procedure = test_procedure(
            Box::new(RepartitionStart::new(
                RepartitionFrom::Unpartitioned {
                    partition_columns: vec!["x".to_string()],
                },
                vec![range_expr("x", 0, 100)],
            )),
            test_context(&env, 1024),
        );
        let state = ProcedureState::Running;
        let all = Arc::new(EventTypeFilter::All);

        let submitted = procedure
            .event(&EventContext {
                procedure_id: ProcedureId::random(),
                lifecycle_state: &state,
                trigger: EventTrigger::Submitted,
                event_type_filter: all.clone(),
                event_context: None,
            })
            .unwrap();
        assert_eq!(submitted.event_type(), REPARTITION_EVENT_TYPE);
        assert_ne!(submitted.json_payload().unwrap(), serde_json::Value::Null);

        let allowed = procedure
            .event(&EventContext {
                procedure_id: ProcedureId::random(),
                lifecycle_state: &state,
                trigger: EventTrigger::Submitted,
                event_type_filter: Arc::new(EventTypeFilter::Only(HashSet::from([
                    REPARTITION_EVENT_TYPE.to_string(),
                ]))),
                event_context: None,
            })
            .unwrap();
        assert_eq!(allowed.event_type(), REPARTITION_EVENT_TYPE);

        let succeeded = procedure
            .event(&EventContext {
                procedure_id: ProcedureId::random(),
                lifecycle_state: &state,
                trigger: EventTrigger::Succeeded,
                event_type_filter: all,
                event_context: None,
            })
            .unwrap();
        assert_eq!(succeeded.json_payload().unwrap(), serde_json::Value::Null);

        let filtered = procedure.event(&EventContext {
            procedure_id: ProcedureId::random(),
            lifecycle_state: &state,
            trigger: EventTrigger::Submitted,
            event_type_filter: Arc::new(EventTypeFilter::Only(HashSet::from([
                "another_event".to_string()
            ]))),
            event_context: None,
        });
        assert!(filtered.is_none());

        let empty = procedure.event(&EventContext {
            procedure_id: ProcedureId::random(),
            lifecycle_state: &state,
            trigger: EventTrigger::Submitted,
            event_type_filter: Arc::new(EventTypeFilter::Only(HashSet::new())),
            event_context: None,
        });
        assert!(empty.is_none());
    }

    #[test]
    fn test_register_operating_regions_preserves_route_roles() {
        let keeper = Arc::new(MemoryRegionKeeper::new());
        let region_routes = vec![
            RegionRoute {
                region: Region::new_test(RegionId::new(1024, 1)),
                leader_peer: Some(Peer::empty(1)),
                follower_peers: vec![],
                leader_state: None,
                leader_down_since: None,
                write_route_policy: None,
            },
            RegionRoute {
                region: Region::new_test(RegionId::new(1024, 2)),
                leader_peer: Some(Peer::empty(2)),
                follower_peers: vec![],
                leader_state: Some(LeaderState::Staging),
                leader_down_since: None,
                write_route_policy: None,
            },
            RegionRoute {
                region: Region::new_test(RegionId::new(1024, 3)),
                leader_peer: Some(Peer::empty(3)),
                follower_peers: vec![],
                leader_state: Some(LeaderState::Downgrading),
                leader_down_since: None,
                write_route_policy: None,
            },
        ];

        let _guards = Context::register_operating_regions(&keeper, &region_routes).unwrap();

        let leader_regions =
            keeper.extract_operating_regions(1, &HashSet::from([RegionId::new(1024, 1)]));
        let staging_regions =
            keeper.extract_operating_regions(2, &HashSet::from([RegionId::new(1024, 2)]));
        let downgrading_regions =
            keeper.extract_operating_regions(3, &HashSet::from([RegionId::new(1024, 3)]));

        assert_eq!(
            leader_regions
                .get(&RegionId::new(1024, 1))
                .map(|region| region.role),
            Some(RegionRole::Leader)
        );
        assert_eq!(
            staging_regions
                .get(&RegionId::new(1024, 2))
                .map(|region| region.role),
            Some(RegionRole::StagingLeader)
        );
        assert_eq!(
            downgrading_regions
                .get(&RegionId::new(1024, 3))
                .map(|region| region.role),
            Some(RegionRole::DowngradingLeader)
        );
    }

    #[test]
    fn test_persistent_context_partition_metadata_update_serde_default() {
        let json = r#"{
            "catalog_name":"test_catalog",
            "schema_name":"test_schema",
            "table_name":"test_table",
            "table_id":1024,
            "plans":[],
            "timeout":"120s"
        }"#;

        let persistent_ctx: PersistentContext = serde_json::from_str(json).unwrap();

        assert!(persistent_ctx.partition_metadata_update.is_none());
    }

    #[tokio::test]
    async fn test_repartition_rollback_removes_partition_metadata_indices() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let node_manager = Arc::new(MockDatanodeManager::new(UnexpectedErrorDatanodeHandler));
        env.create_physical_table_metadata_for_repartition(
            table_id,
            vec![test_region_route(RegionId::new(table_id, 1), "")],
            test_region_wal_options(&[1]),
        )
        .await;

        let mut context = new_parent_context(&env, node_manager, table_id);
        let current = context.get_raw_table_info_value().await.unwrap();
        let mut table_info = current.table_info.clone();
        table_info.meta.partition_key_indices = vec![0, 1];
        context
            .update_table_info(&current, current.update(table_info))
            .await
            .unwrap();
        context.persistent_ctx.partition_metadata_update = Some(
            PartitionMetadataUpdate::from_partitioned(vec![1], vec![0, 1]),
        );
        let mut procedure = RepartitionProcedure {
            state: Box::new(UpdatePartitionMetadata::new(vec![])),
            context,
        };

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();

        assert_eq!(
            procedure
                .context
                .get_table_info_value()
                .await
                .unwrap()
                .table_info
                .meta
                .partition_key_indices,
            vec![1]
        );
    }

    #[tokio::test]
    async fn test_repartition_rollback_removes_allocated_routes_from_dispatch() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let node_manager = Arc::new(MockDatanodeManager::new(UnexpectedErrorDatanodeHandler));
        let ddl_ctx = env.ddl_context(node_manager);
        let original_region_routes = vec![
            test_region_route(
                RegionId::new(table_id, 1),
                &range_expr("x", 0, 100).as_json_str().unwrap(),
            ),
            test_region_route(
                RegionId::new(table_id, 2),
                &range_expr("x", 50, 100).as_json_str().unwrap(),
            ),
            test_region_route(RegionId::new(table_id, 3), ""),
        ];
        env.create_physical_table_metadata_with_wal_options(
            table_id,
            original_region_routes,
            test_region_wal_options(&[1, 2]),
        )
        .await;

        let mut persistent_ctx = PersistentContext::new(
            TableName::new("test_catalog", "test_schema", "test_table"),
            table_id,
            None,
        );
        persistent_ctx.plans = vec![with_rollback_metadata(
            test_plan(table_id),
            vec![
                test_region_route(
                    RegionId::new(table_id, 1),
                    &range_expr("x", 0, 100).as_json_str().unwrap(),
                ),
                test_region_route(RegionId::new(table_id, 3), ""),
            ],
        )];
        persistent_ctx.failed_procedures = vec![ProcedureMeta {
            plan_index: 0,
            group_id: Uuid::new_v4(),
            procedure_id: ProcedureId::random(),
        }];
        let context = Context::new(
            &ddl_ctx,
            Arc::new(MemoryKvBackend::new()),
            env.mailbox_ctx.mailbox().clone(),
            env.server_addr.clone(),
            persistent_ctx,
        );
        let mut procedure = RepartitionProcedure {
            state: Box::new(Dispatch),
            context,
        };

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();

        let region_routes = current_parent_region_routes(&procedure.context).await;
        assert_eq!(region_routes.len(), 2);
        assert_eq!(region_routes[0].region.id, RegionId::new(table_id, 1));
        assert_eq!(region_routes[1].region.id, RegionId::new(table_id, 2));
    }

    #[tokio::test]
    async fn test_repartition_rollback_removes_allocated_routes_from_allocate() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let node_manager = Arc::new(MockDatanodeManager::new(UnexpectedErrorDatanodeHandler));
        let ddl_ctx = env.ddl_context(node_manager);
        let original_region_routes = vec![
            test_region_route(
                RegionId::new(table_id, 1),
                &range_expr("x", 0, 100).as_json_str().unwrap(),
            ),
            test_region_route(
                RegionId::new(table_id, 2),
                &range_expr("x", 50, 100).as_json_str().unwrap(),
            ),
            test_region_route(RegionId::new(table_id, 3), ""),
        ];
        env.create_physical_table_metadata_with_wal_options(
            table_id,
            original_region_routes,
            test_region_wal_options(&[1, 2]),
        )
        .await;

        let mut persistent_ctx = PersistentContext::new(
            TableName::new("test_catalog", "test_schema", "test_table"),
            table_id,
            None,
        );
        persistent_ctx.plans = vec![test_plan(table_id)];
        let context = Context::new(
            &ddl_ctx,
            Arc::new(MemoryKvBackend::new()),
            env.mailbox_ctx.mailbox().clone(),
            env.server_addr.clone(),
            persistent_ctx,
        );
        let mut procedure = RepartitionProcedure {
            state: Box::new(AllocateRegion::new(vec![])),
            context,
        };

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();

        let region_routes = current_parent_region_routes(&procedure.context).await;
        assert_eq!(region_routes.len(), 2);
        assert_eq!(region_routes[0].region.id, RegionId::new(table_id, 1));
        assert_eq!(region_routes[1].region.id, RegionId::new(table_id, 2));
    }

    #[tokio::test]
    async fn test_repartition_rollback_from_collect_only_removes_failed_allocated_routes() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let node_manager = Arc::new(MockDatanodeManager::new(UnexpectedErrorDatanodeHandler));
        let ddl_ctx = env.ddl_context(node_manager);
        let original_region_routes = vec![
            test_region_route(
                RegionId::new(table_id, 1),
                &range_expr("x", 0, 100).as_json_str().unwrap(),
            ),
            test_region_route(
                RegionId::new(table_id, 2),
                &range_expr("x", 100, 200).as_json_str().unwrap(),
            ),
            test_region_route(RegionId::new(table_id, 3), ""),
            test_region_route(RegionId::new(table_id, 4), ""),
        ];
        env.create_physical_table_metadata_with_wal_options(
            table_id,
            original_region_routes,
            test_region_wal_options(&[1, 2, 3, 4]),
        )
        .await;

        let mut persistent_ctx = PersistentContext::new(
            TableName::new("test_catalog", "test_schema", "test_table"),
            table_id,
            None,
        );
        let failed_plan = test_plan(table_id);
        let failed_plan = with_rollback_metadata(
            failed_plan,
            vec![
                test_region_route(
                    RegionId::new(table_id, 1),
                    &range_expr("x", 0, 100).as_json_str().unwrap(),
                ),
                test_region_route(RegionId::new(table_id, 3), ""),
            ],
        );
        let succeeded_plan = RepartitionPlanEntry {
            group_id: Uuid::new_v4(),
            source_regions: vec![SourceRegionDescriptor::partitioned(
                RegionId::new(table_id, 2),
                range_expr("x", 100, 200),
            )],
            target_regions: vec![
                TargetRegionDescriptor {
                    region_id: RegionId::new(table_id, 2),
                    partition_expr: range_expr("x", 100, 150),
                },
                TargetRegionDescriptor {
                    region_id: RegionId::new(table_id, 4),
                    partition_expr: range_expr("x", 150, 200),
                },
            ],
            allocated_region_ids: vec![RegionId::new(table_id, 4)],
            pending_deallocate_region_ids: vec![],
            transition_map: vec![vec![0]],
            original_target_routes: vec![
                test_region_route(
                    RegionId::new(table_id, 2),
                    &range_expr("x", 100, 200).as_json_str().unwrap(),
                ),
                test_region_route(RegionId::new(table_id, 4), ""),
            ],
        };
        persistent_ctx.plans = vec![failed_plan, succeeded_plan];
        persistent_ctx.failed_procedures = vec![ProcedureMeta {
            plan_index: 0,
            group_id: persistent_ctx.plans[0].group_id,
            procedure_id: ProcedureId::random(),
        }];

        let context = Context::new(
            &ddl_ctx,
            Arc::new(MemoryKvBackend::new()),
            env.mailbox_ctx.mailbox().clone(),
            env.server_addr.clone(),
            persistent_ctx,
        );
        let mut procedure = RepartitionProcedure {
            state: Box::new(Collect::new(vec![])),
            context,
        };

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();

        let region_routes = current_parent_region_routes(&procedure.context).await;
        assert_eq!(region_routes.len(), 3);
        assert_eq!(region_routes[0].region.id, RegionId::new(table_id, 1));
        assert_eq!(region_routes[1].region.id, RegionId::new(table_id, 2));
        assert_eq!(region_routes[2].region.id, RegionId::new(table_id, 4));
    }

    #[tokio::test]
    async fn test_repartition_rollback_from_collect_restores_failed_group_metadata_only() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let node_manager = Arc::new(MockDatanodeManager::new(UnexpectedErrorDatanodeHandler));
        let ddl_ctx = env.ddl_context(node_manager);
        let original_region_routes = vec![
            test_region_route(
                RegionId::new(table_id, 1),
                &range_expr("x", 0, 100).as_json_str().unwrap(),
            ),
            test_region_route(
                RegionId::new(table_id, 2),
                &range_expr("x", 100, 200).as_json_str().unwrap(),
            ),
            test_region_route(RegionId::new(table_id, 3), ""),
            test_region_route(RegionId::new(table_id, 4), ""),
        ];

        let failed_plan = with_rollback_metadata(
            test_plan(table_id),
            vec![
                original_region_routes[0].clone(),
                original_region_routes[2].clone(),
            ],
        );
        let succeeded_plan = RepartitionPlanEntry {
            group_id: Uuid::new_v4(),
            source_regions: vec![SourceRegionDescriptor::partitioned(
                RegionId::new(table_id, 2),
                range_expr("x", 100, 200),
            )],
            target_regions: vec![
                TargetRegionDescriptor {
                    region_id: RegionId::new(table_id, 2),
                    partition_expr: range_expr("x", 100, 150),
                },
                TargetRegionDescriptor {
                    region_id: RegionId::new(table_id, 4),
                    partition_expr: range_expr("x", 150, 200),
                },
            ],
            allocated_region_ids: vec![RegionId::new(table_id, 4)],
            pending_deallocate_region_ids: vec![],
            transition_map: vec![vec![0, 1]],
            original_target_routes: vec![
                original_region_routes[1].clone(),
                original_region_routes[3].clone(),
            ],
        };
        let current_region_routes = apply_group_staging(&failed_plan, &original_region_routes);
        let current_region_routes = apply_group_staging(&succeeded_plan, &current_region_routes);
        let current_region_routes = exit_group_staging(&succeeded_plan, &current_region_routes);
        env.create_physical_table_metadata_with_wal_options(
            table_id,
            current_region_routes,
            test_region_wal_options(&[1, 2, 3, 4]),
        )
        .await;

        let mut persistent_ctx = PersistentContext::new(
            TableName::new("test_catalog", "test_schema", "test_table"),
            table_id,
            None,
        );
        persistent_ctx.plans = vec![failed_plan, succeeded_plan.clone()];
        persistent_ctx.failed_procedures = vec![ProcedureMeta {
            plan_index: 0,
            group_id: persistent_ctx.plans[0].group_id,
            procedure_id: ProcedureId::random(),
        }];

        let context = Context::new(
            &ddl_ctx,
            Arc::new(MemoryKvBackend::new()),
            env.mailbox_ctx.mailbox().clone(),
            env.server_addr.clone(),
            persistent_ctx,
        );
        let mut procedure = RepartitionProcedure {
            state: Box::new(Collect::new(vec![])),
            context,
        };

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();

        assert_eq!(
            current_parent_region_routes(&procedure.context).await,
            vec![
                test_region_route(
                    RegionId::new(table_id, 1),
                    &range_expr("x", 0, 100).as_json_str().unwrap(),
                ),
                RegionRoute {
                    region: Region {
                        id: RegionId::new(table_id, 2),
                        partition_expr: range_expr("x", 100, 150).as_json_str().unwrap(),
                        ..Default::default()
                    },
                    leader_peer: Some(Peer::empty(1)),
                    ..Default::default()
                },
                RegionRoute {
                    region: Region {
                        id: RegionId::new(table_id, 4),
                        partition_expr: range_expr("x", 150, 200).as_json_str().unwrap(),
                        ..Default::default()
                    },
                    leader_peer: Some(Peer::empty(1)),
                    ..Default::default()
                },
            ]
        );
    }

    #[tokio::test]
    async fn test_repartition_rollback_from_collect_restores_unknown_group_metadata() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let node_manager = Arc::new(MockDatanodeManager::new(UnexpectedErrorDatanodeHandler));
        let ddl_ctx = env.ddl_context(node_manager);
        let original_region_routes = vec![
            test_region_route(
                RegionId::new(table_id, 1),
                &range_expr("x", 0, 100).as_json_str().unwrap(),
            ),
            test_region_route(
                RegionId::new(table_id, 2),
                &range_expr("x", 100, 200).as_json_str().unwrap(),
            ),
            test_region_route(RegionId::new(table_id, 3), ""),
        ];
        let plan = with_rollback_metadata(
            test_plan(table_id),
            vec![
                original_region_routes[0].clone(),
                original_region_routes[2].clone(),
            ],
        );
        let staged_region_routes = apply_group_staging(&plan, &original_region_routes);
        assert_eq!(
            region_route_by_id(&staged_region_routes, RegionId::new(table_id, 1))
                .region
                .partition_expr(),
            range_expr("x", 0, 50).as_json_str().unwrap()
        );
        assert!(
            region_route_by_id(&staged_region_routes, RegionId::new(table_id, 1))
                .is_leader_staging()
        );
        assert_eq!(
            region_route_by_id(&staged_region_routes, RegionId::new(table_id, 3))
                .region
                .partition_expr(),
            range_expr("x", 50, 100).as_json_str().unwrap()
        );
        assert!(
            region_route_by_id(&staged_region_routes, RegionId::new(table_id, 3))
                .is_leader_staging()
        );
        env.create_physical_table_metadata_with_wal_options(
            table_id,
            staged_region_routes,
            test_region_wal_options(&[1, 2, 3]),
        )
        .await;

        let mut persistent_ctx = PersistentContext::new(
            TableName::new("test_catalog", "test_schema", "test_table"),
            table_id,
            None,
        );
        persistent_ctx.plans = vec![plan.clone()];
        persistent_ctx.unknown_procedures = vec![ProcedureMeta {
            plan_index: 0,
            group_id: plan.group_id,
            procedure_id: ProcedureId::random(),
        }];

        let context = Context::new(
            &ddl_ctx,
            Arc::new(MemoryKvBackend::new()),
            env.mailbox_ctx.mailbox().clone(),
            env.server_addr.clone(),
            persistent_ctx,
        );
        let mut procedure = RepartitionProcedure {
            state: Box::new(Collect::new(vec![])),
            context,
        };

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();

        assert_eq!(
            current_parent_region_routes(&procedure.context).await,
            vec![
                original_region_routes[0].clone(),
                original_region_routes[1].clone()
            ]
        );
    }

    #[tokio::test]
    async fn test_repartition_rollback_is_idempotent() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let node_manager = Arc::new(MockDatanodeManager::new(UnexpectedErrorDatanodeHandler));
        let ddl_ctx = env.ddl_context(node_manager);
        let original_region_routes = vec![
            test_region_route(
                RegionId::new(table_id, 1),
                &range_expr("x", 0, 100).as_json_str().unwrap(),
            ),
            test_region_route(
                RegionId::new(table_id, 2),
                &range_expr("x", 50, 100).as_json_str().unwrap(),
            ),
            test_region_route(RegionId::new(table_id, 3), ""),
        ];
        env.create_physical_table_metadata_with_wal_options(
            table_id,
            original_region_routes,
            test_region_wal_options(&[1, 2]),
        )
        .await;

        let mut persistent_ctx = PersistentContext::new(
            TableName::new("test_catalog", "test_schema", "test_table"),
            table_id,
            None,
        );
        persistent_ctx.plans = vec![with_rollback_metadata(
            test_plan(table_id),
            vec![
                test_region_route(
                    RegionId::new(table_id, 1),
                    &range_expr("x", 0, 100).as_json_str().unwrap(),
                ),
                test_region_route(RegionId::new(table_id, 3), ""),
            ],
        )];
        persistent_ctx.failed_procedures = vec![ProcedureMeta {
            plan_index: 0,
            group_id: Uuid::new_v4(),
            procedure_id: ProcedureId::random(),
        }];
        let context = Context::new(
            &ddl_ctx,
            Arc::new(MemoryKvBackend::new()),
            env.mailbox_ctx.mailbox().clone(),
            env.server_addr.clone(),
            persistent_ctx,
        );
        let mut procedure = RepartitionProcedure {
            state: Box::new(Dispatch),
            context,
        };

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();
        let once = current_parent_region_routes(&procedure.context).await;

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();
        let twice = current_parent_region_routes(&procedure.context).await;

        assert_eq!(once, twice);
        assert_eq!(once.len(), 2);
        assert_eq!(once[0].region.id, RegionId::new(table_id, 1));
        assert_eq!(once[1].region.id, RegionId::new(table_id, 2));
    }

    #[tokio::test]
    async fn test_repartition_rollback_from_collect_restores_failed_merge_group_metadata_only() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let node_manager = Arc::new(MockDatanodeManager::new(UnexpectedErrorDatanodeHandler));
        let ddl_ctx = env.ddl_context(node_manager);
        let original_region_routes = vec![
            test_region_route(
                RegionId::new(table_id, 1),
                &range_expr("x", 0, 100).as_json_str().unwrap(),
            ),
            test_region_route(
                RegionId::new(table_id, 2),
                &range_expr("x", 100, 200).as_json_str().unwrap(),
            ),
            test_region_route(
                RegionId::new(table_id, 3),
                &range_expr("x", 200, 300).as_json_str().unwrap(),
            ),
            test_region_route(RegionId::new(table_id, 4), ""),
        ];
        let failed_merge_plan = RepartitionPlanEntry {
            group_id: Uuid::new_v4(),
            source_regions: vec![
                SourceRegionDescriptor::partitioned(
                    RegionId::new(table_id, 1),
                    range_expr("x", 0, 100),
                ),
                SourceRegionDescriptor::partitioned(
                    RegionId::new(table_id, 2),
                    range_expr("x", 100, 200),
                ),
            ],
            target_regions: vec![TargetRegionDescriptor {
                region_id: RegionId::new(table_id, 1),
                partition_expr: range_expr("x", 0, 200),
            }],
            allocated_region_ids: vec![],
            pending_deallocate_region_ids: vec![RegionId::new(table_id, 2)],
            transition_map: vec![vec![0], vec![0]],
            original_target_routes: vec![original_region_routes[0].clone()],
        };
        let succeeded_split_plan = RepartitionPlanEntry {
            group_id: Uuid::new_v4(),
            source_regions: vec![SourceRegionDescriptor::partitioned(
                RegionId::new(table_id, 3),
                range_expr("x", 200, 300),
            )],
            target_regions: vec![
                TargetRegionDescriptor {
                    region_id: RegionId::new(table_id, 3),
                    partition_expr: range_expr("x", 200, 250),
                },
                TargetRegionDescriptor {
                    region_id: RegionId::new(table_id, 4),
                    partition_expr: range_expr("x", 250, 300),
                },
            ],
            allocated_region_ids: vec![RegionId::new(table_id, 4)],
            pending_deallocate_region_ids: vec![],
            transition_map: vec![vec![0, 1]],
            original_target_routes: vec![
                original_region_routes[2].clone(),
                original_region_routes[3].clone(),
            ],
        };
        let current_region_routes =
            apply_group_staging(&failed_merge_plan, &original_region_routes);
        let current_region_routes =
            apply_group_staging(&succeeded_split_plan, &current_region_routes);
        let staged_region_routes =
            exit_group_staging(&succeeded_split_plan, &current_region_routes);
        env.create_physical_table_metadata_with_wal_options(
            table_id,
            staged_region_routes,
            test_region_wal_options(&[1, 2, 3, 4]),
        )
        .await;

        let mut persistent_ctx = PersistentContext::new(
            TableName::new("test_catalog", "test_schema", "test_table"),
            table_id,
            None,
        );
        persistent_ctx.plans = vec![failed_merge_plan, succeeded_split_plan.clone()];
        persistent_ctx.failed_procedures = vec![ProcedureMeta {
            plan_index: 0,
            group_id: persistent_ctx.plans[0].group_id,
            procedure_id: ProcedureId::random(),
        }];

        let context = Context::new(
            &ddl_ctx,
            Arc::new(MemoryKvBackend::new()),
            env.mailbox_ctx.mailbox().clone(),
            env.server_addr.clone(),
            persistent_ctx,
        );
        let mut procedure = RepartitionProcedure {
            state: Box::new(Collect::new(vec![])),
            context,
        };

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();

        let region_routes = current_parent_region_routes(&procedure.context).await;
        assert_eq!(
            region_routes,
            vec![
                test_region_route(
                    RegionId::new(table_id, 1),
                    &range_expr("x", 0, 100).as_json_str().unwrap(),
                ),
                test_region_route(
                    RegionId::new(table_id, 2),
                    &range_expr("x", 100, 200).as_json_str().unwrap(),
                ),
                RegionRoute {
                    region: Region {
                        id: RegionId::new(table_id, 3),
                        partition_expr: range_expr("x", 200, 250).as_json_str().unwrap(),
                        ..Default::default()
                    },
                    leader_peer: Some(Peer::empty(1)),
                    ..Default::default()
                },
                RegionRoute {
                    region: Region {
                        id: RegionId::new(table_id, 4),
                        partition_expr: range_expr("x", 250, 300).as_json_str().unwrap(),
                        ..Default::default()
                    },
                    leader_peer: Some(Peer::empty(1)),
                    ..Default::default()
                },
            ]
        );
    }

    fn merge_plan(table_id: TableId, first: u32, second: u32) -> RepartitionPlanEntry {
        let start = (first as i64 - 1) * 100;
        RepartitionPlanEntry {
            group_id: Uuid::new_v4(),
            source_regions: vec![
                SourceRegionDescriptor::partitioned(
                    RegionId::new(table_id, first),
                    range_expr("x", start, start + 100),
                ),
                SourceRegionDescriptor::partitioned(
                    RegionId::new(table_id, second),
                    range_expr("x", start + 100, start + 200),
                ),
            ],
            target_regions: vec![TargetRegionDescriptor {
                region_id: RegionId::new(table_id, first),
                partition_expr: range_expr("x", start, start + 200),
            }],
            allocated_region_ids: vec![],
            pending_deallocate_region_ids: vec![RegionId::new(table_id, second)],
            transition_map: vec![vec![0], vec![0]],
            original_target_routes: vec![test_region_route(
                RegionId::new(table_id, first),
                &range_expr("x", start, start + 100).as_json_str().unwrap(),
            )],
        }
    }

    fn dropped_region_ids(rx: &mut mpsc::Receiver<(Peer, RegionRequest)>) -> Vec<RegionId> {
        let mut dropped = vec![];
        while let Ok((_, request)) = rx.try_recv() {
            if let Some(region_request::Body::Drop(drop)) = request.body {
                dropped.push(RegionId::from_u64(drop.region_id));
            }
        }
        dropped
    }

    /// Returns a procedure rolling back from `Collect`, where the group merging regions 1 and 2
    /// failed and the group merging regions 3 and 4 succeeded, and the original routes.
    async fn new_rollback_with_succeeded_group(
        env: &TestingEnv,
        table_id: TableId,
        datanode_handler: DatanodeWatcher,
    ) -> (RepartitionProcedure, Vec<RegionRoute>) {
        let original_region_routes = (1..=4)
            .map(|number| {
                let start = (number as i64 - 1) * 100;
                test_region_route(
                    RegionId::new(table_id, number),
                    &range_expr("x", start, start + 100).as_json_str().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let failed_plan = merge_plan(table_id, 1, 2);
        let succeeded_plan = merge_plan(table_id, 3, 4);
        let current_region_routes = apply_group_staging(&failed_plan, &original_region_routes);
        let current_region_routes = apply_group_staging(&succeeded_plan, &current_region_routes);
        let current_region_routes = exit_group_staging(&succeeded_plan, &current_region_routes);
        assert!(
            region_route_by_id(&current_region_routes, RegionId::new(table_id, 4))
                .is_leader_staging()
        );
        env.create_physical_table_metadata_with_wal_options(
            table_id,
            current_region_routes,
            test_region_wal_options(&[1, 2, 3, 4]),
        )
        .await;

        let node_manager = Arc::new(MockDatanodeManager::new(datanode_handler));
        let mut context = new_parent_context(env, node_manager, table_id);
        context.persistent_ctx.plans = vec![failed_plan, succeeded_plan];
        let procedure_meta = |plan_index: usize| ProcedureMeta {
            plan_index,
            group_id: context.persistent_ctx.plans[plan_index].group_id,
            procedure_id: ProcedureId::random(),
        };
        let mut collect = Collect::new(vec![]);
        collect.succeeded_procedures = vec![procedure_meta(1)];
        context.persistent_ctx.failed_procedures = vec![procedure_meta(0)];
        let procedure = RepartitionProcedure {
            state: Box::new(collect),
            context,
        };
        (procedure, original_region_routes)
    }

    #[tokio::test]
    async fn test_repartition_rollback_from_collect_deallocates_sources_retired_by_succeeded_groups()
     {
        let env = TestingEnv::new();
        let table_id = 1024;
        let (tx, mut rx) = mpsc::channel(8);
        let (mut procedure, original_region_routes) =
            new_rollback_with_succeeded_group(&env, table_id, DatanodeWatcher::new(tx)).await;

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();

        assert_eq!(
            dropped_region_ids(&mut rx),
            vec![RegionId::new(table_id, 4)]
        );
        let region_routes = current_parent_region_routes(&procedure.context).await;
        assert_eq!(region_routes[..2], original_region_routes[..2]);
        assert_eq!(
            region_routes
                .iter()
                .map(|route| route.region.id)
                .collect::<Vec<_>>(),
            vec![
                RegionId::new(table_id, 1),
                RegionId::new(table_id, 2),
                RegionId::new(table_id, 3),
            ]
        );
    }

    #[tokio::test]
    async fn test_repartition_rollback_from_collect_restores_failed_groups_when_retired_drop_fails()
    {
        let env = TestingEnv::new();
        let table_id = 1024;
        let (tx, _rx) = mpsc::channel(8);
        let datanode_handler = DatanodeWatcher::new(tx).with_handler(|_, _| {
            error::UnexpectedSnafu {
                err_msg: "drop failed",
            }
            .fail()
        });
        let (mut procedure, original_region_routes) =
            new_rollback_with_succeeded_group(&env, table_id, datanode_handler).await;

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap_err();

        let region_routes = current_parent_region_routes(&procedure.context).await;
        assert_eq!(region_routes[..2], original_region_routes[..2]);
        assert!(region_route_by_id(&region_routes, RegionId::new(table_id, 4)).is_leader_staging());
    }

    #[tokio::test]
    async fn test_repartition_rollback_from_deallocate_region_only_deallocates_retired_sources() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let original_region_routes = vec![
            test_region_route(
                RegionId::new(table_id, 1),
                &range_expr("x", 0, 100).as_json_str().unwrap(),
            ),
            test_region_route(
                RegionId::new(table_id, 2),
                &range_expr("x", 100, 200).as_json_str().unwrap(),
            ),
        ];
        let plan = merge_plan(table_id, 1, 2);
        let current_region_routes = apply_group_staging(&plan, &original_region_routes);
        let current_region_routes = exit_group_staging(&plan, &current_region_routes);
        env.create_physical_table_metadata_for_repartition(
            table_id,
            current_region_routes.clone(),
            test_region_wal_options(&[1, 2]),
        )
        .await;

        let (tx, mut rx) = mpsc::channel(8);
        let node_manager = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(tx)));
        let mut context = new_parent_context(&env, node_manager, table_id);
        let current = context.get_raw_table_info_value().await.unwrap();
        let mut table_info = current.table_info.clone();
        table_info.meta.partition_key_indices = vec![0, 1];
        context
            .update_table_info(&current, current.update(table_info))
            .await
            .unwrap();
        context.persistent_ctx.partition_metadata_update = Some(
            PartitionMetadataUpdate::from_partitioned(vec![1], vec![0, 1]),
        );
        context.persistent_ctx.plans = vec![plan];
        let mut procedure = RepartitionProcedure {
            state: Box::new(DeallocateRegion),
            context,
        };

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();

        assert_eq!(
            dropped_region_ids(&mut rx),
            vec![RegionId::new(table_id, 2)]
        );
        assert_eq!(
            current_parent_region_routes(&procedure.context).await,
            current_region_routes[..1]
        );
        // Every group succeeded, so the partition metadata is kept.
        assert_eq!(
            table_partition_key_indices(&procedure.context).await,
            vec![0, 1]
        );
    }

    #[tokio::test]
    async fn test_repartition_after_partial_create_failure() {
        check_partial_create_failure(false).await;
    }

    #[tokio::test]
    async fn test_repartition_after_pre_upgrade_partial_create_failure() {
        check_partial_create_failure(true).await;
    }

    async fn check_partial_create_failure(pre_upgrade: bool) {
        use api::v1::region::region_request::Body;
        use common_meta::key::MetadataKey;
        use common_meta::key::table_route::TableRouteKey;
        use common_meta::rpc::store::PutRequest;

        let env = TestingEnv::new();
        let table_id = 1024;
        let source = range_expr("x", 0, 90);
        let route = test_region_route(RegionId::new(table_id, 1), &source.as_json_str().unwrap());
        env.create_physical_table_metadata_for_repartition(
            table_id,
            vec![route.clone()],
            test_region_wal_options(&[1]),
        )
        .await;

        let (tx, mut requests) = mpsc::channel(1);
        let fail_once = AtomicBool::new(true);
        let nodes = Arc::new(MockDatanodeManager::new(
            DatanodeWatcher::new(tx).with_handler(move |_, request| {
                if let Some(Body::Create(create)) = request.body
                    && create.region_id == RegionId::new(table_id, 3).as_u64()
                    && fail_once.swap(false, Ordering::SeqCst)
                {
                    return error::UnexpectedSnafu {
                        err_msg: "injected create failure",
                    }
                    .fail();
                }
                Ok(api::region::RegionResponse::new(0))
            }),
        ));
        let new_split = || {
            RepartitionProcedure::new(
                RepartitionFrom::Partitioned {
                    exprs: vec![source.clone()],
                    target_partition_columns: None,
                },
                vec![
                    range_expr("x", 0, 30),
                    range_expr("x", 30, 60),
                    range_expr("x", 60, 90),
                ],
                new_parent_context(&env, nodes.clone(), table_id),
            )
        };

        let ctx = TestingEnv::procedure_context();
        let mut first = new_split();
        first.execute(&ctx).await.unwrap();
        let original = first.context.get_table_route_value().await.unwrap();
        first.execute(&ctx).await.unwrap();
        let reserved = first.context.get_table_route_value().await.unwrap();
        if pre_upgrade {
            // Old BuildPlan persisted the same Execute checkpoint without updating the route.
            env.kv_backend
                .put(
                    PutRequest::new()
                        .with_key(TableRouteKey::new(table_id).to_bytes())
                        .with_value(original.get_raw_bytes()),
                )
                .await
                .unwrap();
            first =
                RepartitionProcedure::from_json(&first.dump().unwrap(), |persistent_ctx| Context {
                    persistent_ctx,
                    ..new_parent_context(&env, nodes.clone(), table_id)
                })
                .unwrap();
        }

        let observe_create = async {
            // The one-slot channel holds the second create until we observe the first.
            let (_, request) = requests.recv().await.unwrap();
            let Some(Body::Create(create)) = request.body else {
                panic!("expected create")
            };
            let current = new_split().context.get_table_route_value().await.unwrap();
            assert_eq!(current.max_region_number().unwrap(), 3);
            assert_eq!(current.version().unwrap(), reserved.version().unwrap());
            RegionId::from_u64(create.region_id).region_number()
        };
        let create_timeout = Duration::from_secs(5);
        let (result, first_number) = tokio::time::timeout(create_timeout, async {
            tokio::join!(first.execute(&ctx), observe_create)
        })
        .await
        .expect("first split timed out waiting for a create request");
        assert!(!result.unwrap_err().is_retry_later());
        let (_, request) = requests.try_recv().unwrap();
        let Some(Body::Create(create)) = request.body else {
            panic!("expected create")
        };
        let mut creates = [
            first_number,
            RegionId::from_u64(create.region_id).region_number(),
        ];
        creates.sort_unstable();
        assert_eq!(creates, [2, 3]);
        first.rollback(&ctx).await.unwrap();
        assert_eq!(
            current_parent_region_routes(&first.context).await,
            vec![route]
        );
        assert_eq!(
            first
                .context
                .get_table_route_value()
                .await
                .unwrap()
                .max_region_number()
                .unwrap(),
            3
        );

        let mut second = new_split();
        second.execute(&ctx).await.unwrap();
        second.execute(&ctx).await.unwrap();
        let (result, _) = tokio::time::timeout(create_timeout, async {
            tokio::join!(second.execute(&ctx), requests.recv())
        })
        .await
        .expect("second split timed out waiting for a create request");
        result.unwrap();
        assert_parent_state::<Dispatch>(&second);
        let numbers: Vec<_> = current_parent_region_routes(&second.context)
            .await
            .iter()
            .map(|route| route.region.id.region_number())
            .collect();
        assert_eq!(numbers, [1, 4, 5]);
    }

    #[tokio::test]
    async fn test_repartition_procedure_flow_split_failed_and_full_rollback() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let node_manager = Arc::new(MockDatanodeManager::new(NaiveDatanodeHandler));

        env.create_physical_table_metadata_for_repartition(
            table_id,
            vec![
                test_region_route(
                    RegionId::new(table_id, 1),
                    &range_expr("x", 0, 100).as_json_str().unwrap(),
                ),
                test_region_route(
                    RegionId::new(table_id, 2),
                    &range_expr("x", 100, 200).as_json_str().unwrap(),
                ),
            ],
            test_region_wal_options(&[1, 2]),
        )
        .await;

        let context = new_parent_context(&env, node_manager, table_id);
        let mut procedure = RepartitionProcedure::new(
            RepartitionFrom::Partitioned {
                exprs: vec![range_expr("x", 0, 100)],
                target_partition_columns: None,
            },
            vec![range_expr("x", 0, 50), range_expr("x", 50, 100)],
            context,
        );

        let start_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(!start_status.need_persist());
        let start_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(start_status.need_persist());
        assert_parent_state::<AllocateRegion>(&procedure);

        let allocate_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(allocate_status.need_persist());
        assert_parent_state::<Dispatch>(&procedure);
        assert_eq!(procedure.context.persistent_ctx.plans.len(), 1);
        let plan = &procedure.context.persistent_ctx.plans[0];
        let expected_plan = test_plan(table_id);
        assert_eq!(plan.source_regions, expected_plan.source_regions);
        assert_eq!(plan.target_regions, expected_plan.target_regions);
        assert_eq!(
            plan.allocated_region_ids,
            expected_plan.allocated_region_ids
        );
        assert_eq!(
            plan.pending_deallocate_region_ids,
            expected_plan.pending_deallocate_region_ids
        );
        assert_eq!(plan.transition_map, expected_plan.transition_map);
        assert_eq!(
            current_parent_region_routes(&procedure.context).await,
            vec![
                test_region_route(
                    RegionId::new(table_id, 1),
                    &range_expr("x", 0, 100).as_json_str().unwrap(),
                ),
                test_region_route(
                    RegionId::new(table_id, 2),
                    &range_expr("x", 100, 200).as_json_str().unwrap(),
                ),
                RegionRoute {
                    region: Region {
                        id: RegionId::new(table_id, 3),
                        partition_expr: range_expr("x", 50, 100).as_json_str().unwrap(),
                        ..Default::default()
                    },
                    leader_peer: Some(Peer::empty(0)),
                    ..Default::default()
                },
            ]
        );

        let dispatch_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(!dispatch_status.need_persist());
        let subprocedure_ids = extract_subprocedure_ids(dispatch_status);
        assert_eq!(subprocedure_ids.len(), 1);
        assert_parent_state::<Collect>(&procedure);

        let failed_state = ProcedureState::failed(Arc::new(ProcedureError::external(
            MockError::new(StatusCode::Internal),
        )));
        let collect_ctx = procedure_context_with_receivers(HashMap::from([(
            subprocedure_ids[0],
            procedure_state_receiver(failed_state),
        )]));

        let err = procedure.execute(&collect_ctx).await.unwrap_err();
        assert!(!err.is_retry_later());
        assert_parent_state::<Collect>(&procedure);

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();

        let region_routes = current_parent_region_routes(&procedure.context).await;
        assert_eq!(
            region_routes,
            vec![
                test_region_route(
                    RegionId::new(table_id, 1),
                    &range_expr("x", 0, 100).as_json_str().unwrap(),
                ),
                test_region_route(
                    RegionId::new(table_id, 2),
                    &range_expr("x", 100, 200).as_json_str().unwrap(),
                ),
            ]
        );
    }

    #[tokio::test]
    async fn test_repartition_procedure_flow_unpartitioned_failed_and_full_rollback() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let node_manager = Arc::new(MockDatanodeManager::new(NaiveDatanodeHandler));

        env.create_physical_table_metadata_for_repartition(
            table_id,
            vec![test_region_route(RegionId::new(table_id, 1), "")],
            test_region_wal_options(&[1]),
        )
        .await;

        let context = new_parent_context(&env, node_manager, table_id);
        let to_exprs = vec![range_expr("col1", 0, 50), range_expr("col1", 50, 100)];
        let mut procedure = RepartitionProcedure::new(
            RepartitionFrom::Unpartitioned {
                partition_columns: vec!["col1".to_string()],
            },
            to_exprs.clone(),
            context,
        );

        let start_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(start_status.need_persist());
        assert_parent_state::<UpdatePartitionMetadata>(&procedure);
        assert_eq!(
            procedure
                .context
                .persistent_ctx
                .partition_metadata_update
                .as_ref()
                .unwrap()
                .target_partition_key_indices,
            vec![0]
        );

        let update_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(update_status.need_persist());
        assert_parent_state::<AllocateRegion>(&procedure);
        assert_eq!(
            table_partition_key_indices(&procedure.context).await,
            vec![0]
        );

        let build_allocate_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(build_allocate_status.need_persist());
        assert_parent_state::<AllocateRegion>(&procedure);
        assert_eq!(procedure.context.persistent_ctx.plans.len(), 1);
        let plan = &procedure.context.persistent_ctx.plans[0];
        assert_eq!(
            plan.source_regions,
            vec![SourceRegionDescriptor::Default {
                region_id: RegionId::new(table_id, 1)
            }]
        );
        assert_eq!(plan.target_regions.len(), 2);
        assert_eq!(plan.target_regions[0].region_id, RegionId::new(table_id, 1));
        assert_eq!(plan.target_regions[0].partition_expr, to_exprs[0]);
        assert_eq!(
            plan.allocated_region_ids,
            vec![plan.target_regions[1].region_id]
        );
        assert!(plan.pending_deallocate_region_ids.is_empty());
        assert_eq!(plan.transition_map, vec![vec![0, 1]]);
        let target_regions = plan.target_regions.clone();

        let execute_allocate_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(execute_allocate_status.need_persist());
        assert_parent_state::<Dispatch>(&procedure);
        let region_routes = current_parent_region_routes(&procedure.context).await;
        assert_eq!(region_routes.len(), 2);
        assert_eq!(
            region_route_by_id(&region_routes, target_regions[0].region_id)
                .region
                .partition_expr(),
            ""
        );
        assert_eq!(
            region_route_by_id(&region_routes, target_regions[1].region_id)
                .region
                .partition_expr(),
            to_exprs[1].as_json_str().unwrap()
        );

        let dispatch_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        let subprocedure_ids = extract_subprocedure_ids(dispatch_status);
        assert_eq!(subprocedure_ids.len(), 1);
        assert_parent_state::<Collect>(&procedure);

        let failed_state = ProcedureState::failed(Arc::new(ProcedureError::external(
            MockError::new(StatusCode::Internal),
        )));
        let collect_ctx = procedure_context_with_receivers(HashMap::from([(
            subprocedure_ids[0],
            procedure_state_receiver(failed_state),
        )]));
        let err = procedure.execute(&collect_ctx).await.unwrap_err();
        assert!(!err.is_retry_later());
        assert_parent_state::<Collect>(&procedure);

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();

        assert!(
            table_partition_key_indices(&procedure.context)
                .await
                .is_empty()
        );
        assert_eq!(
            current_parent_region_routes(&procedure.context).await,
            vec![test_region_route(RegionId::new(table_id, 1), "")]
        );
    }

    #[tokio::test]
    async fn test_repartition_procedure_flow_unpartitioned_rollback_is_idempotent() {
        let env = TestingEnv::new();
        let table_id = 1024;
        let node_manager = Arc::new(MockDatanodeManager::new(NaiveDatanodeHandler));

        env.create_physical_table_metadata_for_repartition(
            table_id,
            vec![test_region_route(RegionId::new(table_id, 1), "")],
            test_region_wal_options(&[1]),
        )
        .await;

        let context = new_parent_context(&env, node_manager, table_id);
        let mut procedure = RepartitionProcedure::new(
            RepartitionFrom::Unpartitioned {
                partition_columns: vec!["col1".to_string()],
            },
            vec![range_expr("col1", 0, 50), range_expr("col1", 50, 100)],
            context,
        );

        procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert_eq!(
            table_partition_key_indices(&procedure.context).await,
            vec![0]
        );
        assert_eq!(
            current_parent_region_routes(&procedure.context).await.len(),
            2
        );

        let dispatch_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        let subprocedure_ids = extract_subprocedure_ids(dispatch_status);
        assert_eq!(subprocedure_ids.len(), 1);
        assert_parent_state::<Collect>(&procedure);

        let failed_state = ProcedureState::failed(Arc::new(ProcedureError::external(
            MockError::new(StatusCode::Internal),
        )));
        let collect_ctx = procedure_context_with_receivers(HashMap::from([(
            subprocedure_ids[0],
            procedure_state_receiver(failed_state),
        )]));
        let err = procedure.execute(&collect_ctx).await.unwrap_err();
        assert!(!err.is_retry_later());

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();
        let once_indices = table_partition_key_indices(&procedure.context).await;
        let once_routes = current_parent_region_routes(&procedure.context).await;

        procedure
            .rollback(&TestingEnv::procedure_context())
            .await
            .unwrap();
        let twice_indices = table_partition_key_indices(&procedure.context).await;
        let twice_routes = current_parent_region_routes(&procedure.context).await;

        assert_eq!(once_indices, twice_indices);
        assert_eq!(once_routes, twice_routes);
        assert!(twice_indices.is_empty());
        assert_eq!(
            twice_routes,
            vec![test_region_route(RegionId::new(table_id, 1), "")]
        );
    }

    #[tokio::test]
    async fn test_repartition_procedure_flow_split_allocate_retryable_then_resume() {
        common_telemetry::init_default_ut_logging();
        let env = TestingEnv::new();
        let table_id = 1024;
        let (tx, _rx) = mpsc::channel(8);
        let should_retry = Arc::new(AtomicBool::new(true));
        let datanode_handler = DatanodeWatcher::new(tx).with_handler(move |_, _| {
            if should_retry.swap(false, Ordering::SeqCst) {
                return Err(error::Error::RetryLater {
                    source: BoxedError::new(
                        error::UnexpectedSnafu {
                            err_msg: "retry later",
                        }
                        .build(),
                    ),
                    clean_poisons: false,
                });
            }

            Ok(api::region::RegionResponse::new(0))
        });
        let node_manager = Arc::new(MockDatanodeManager::new(datanode_handler));

        env.create_physical_table_metadata_for_repartition(
            table_id,
            vec![
                test_region_route(
                    RegionId::new(table_id, 1),
                    &range_expr("x", 0, 100).as_json_str().unwrap(),
                ),
                test_region_route(
                    RegionId::new(table_id, 2),
                    &range_expr("x", 100, 200).as_json_str().unwrap(),
                ),
            ],
            test_region_wal_options(&[1, 2]),
        )
        .await;

        let context = new_parent_context(&env, node_manager, table_id);
        let mut procedure = RepartitionProcedure::new(
            RepartitionFrom::Partitioned {
                exprs: vec![range_expr("x", 0, 100)],
                target_partition_columns: None,
            },
            vec![range_expr("x", 0, 50), range_expr("x", 50, 100)],
            context,
        );

        let start_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(!start_status.need_persist());
        let start_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(start_status.need_persist());
        assert_parent_state::<AllocateRegion>(&procedure);

        let err = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap_err();
        assert!(err.is_retry_later());
        assert_parent_state::<AllocateRegion>(&procedure);
        assert!(!procedure.context.persistent_ctx.plans.is_empty());
        assert_eq!(
            current_parent_region_routes(&procedure.context).await,
            vec![
                test_region_route(
                    RegionId::new(table_id, 1),
                    &range_expr("x", 0, 100).as_json_str().unwrap(),
                ),
                test_region_route(
                    RegionId::new(table_id, 2),
                    &range_expr("x", 100, 200).as_json_str().unwrap(),
                ),
            ]
        );

        let allocate_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(allocate_status.need_persist());
        assert_parent_state::<Dispatch>(&procedure);

        assert_eq!(procedure.context.persistent_ctx.plans.len(), 1);
        let plan = &procedure.context.persistent_ctx.plans[0];
        let expected_plan = test_plan(table_id);
        assert_eq!(plan.source_regions, expected_plan.source_regions);
        assert_eq!(plan.target_regions, expected_plan.target_regions);
        assert_eq!(
            plan.allocated_region_ids,
            expected_plan.allocated_region_ids
        );
        assert_eq!(plan.transition_map, expected_plan.transition_map);
        assert_eq!(
            current_parent_region_routes(&procedure.context).await,
            vec![
                test_region_route(
                    RegionId::new(table_id, 1),
                    &range_expr("x", 0, 100).as_json_str().unwrap(),
                ),
                test_region_route(
                    RegionId::new(table_id, 2),
                    &range_expr("x", 100, 200).as_json_str().unwrap(),
                ),
                RegionRoute {
                    region: Region {
                        id: RegionId::new(table_id, 3),
                        partition_expr: range_expr("x", 50, 100).as_json_str().unwrap(),
                        ..Default::default()
                    },
                    leader_peer: Some(Peer::empty(0)),
                    ..Default::default()
                },
            ]
        );

        let dispatch_status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();
        assert!(!dispatch_status.need_persist());
        let subprocedure_ids = extract_subprocedure_ids(dispatch_status);
        assert_eq!(subprocedure_ids.len(), 1);
        assert_parent_state::<Collect>(&procedure);
    }
}
