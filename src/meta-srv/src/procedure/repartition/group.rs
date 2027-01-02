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

pub(crate) mod apply_staging_manifest;
pub(crate) mod enter_staging_region;
pub(crate) mod remap_manifest;
pub(crate) mod repartition_end;
pub(crate) mod repartition_start;
pub(crate) mod sync_region;
pub(crate) mod update_metadata;
pub(crate) mod utils;

use std::any::Any;
use std::collections::HashMap;
use std::fmt::{Debug, Display};
use std::time::{Duration, Instant};

use common_meta::cache_invalidator::CacheInvalidatorRef;
use common_meta::ddl::DdlContext;
use common_meta::instruction::CacheIdent;
use common_meta::key::datanode_table::DatanodeTableValue;
use common_meta::key::table_route::TableRouteValue;
use common_meta::key::{DeserializedValueWithBytes, TableMetadataManagerRef};
use common_meta::lock_key::{CatalogLock, RegionLock, SchemaLock};
use common_meta::node_manager::NodeManagerRef;
use common_meta::peer::Peer;
use common_meta::region_registry::LeaderRegionRegistryRef;
use common_meta::rpc::router::RegionRoute;
use common_meta::wal_provider::RegionWalOptions;
use common_procedure::error::{FromJsonSnafu, ToJsonSnafu};
use common_procedure::{
    Context as ProcedureContext, Error as ProcedureError, EventContext, EventTrigger, LockKey,
    Procedure, ProcedureId, Result as ProcedureResult, Status, StringKey,
};
use common_telemetry::{error, info};
use itertools::Itertools;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use store_api::storage::{RegionId, TableId};
use table::metadata::TableInfo;
use uuid::Uuid;

use crate::error::{self, Result};
use crate::event::repartition::{REPARTITION_GROUP_EVENT_TYPE, RepartitionGroupEvent};
use crate::procedure::repartition;
use crate::procedure::repartition::group::repartition_start::RepartitionStart;
use crate::procedure::repartition::group::update_metadata::UpdateMetadata;
use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};
use crate::service::mailbox::MailboxRef;

#[derive(Debug, Clone, Default)]
pub struct Metrics {
    /// Elapsed time of flushing pending deallocate regions.
    flush_pending_deallocate_regions_elapsed: Duration,
    /// Elapsed time of entering staging region.
    enter_staging_region_elapsed: Duration,
    /// Elapsed time of applying staging manifest.
    apply_staging_manifest_elapsed: Duration,
    /// Elapsed time of remapping manifest.
    remap_manifest_elapsed: Duration,
    /// Elapsed time of updating metadata.
    update_metadata_elapsed: Duration,
}

impl Display for Metrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let total = self.flush_pending_deallocate_regions_elapsed
            + self.enter_staging_region_elapsed
            + self.apply_staging_manifest_elapsed
            + self.remap_manifest_elapsed
            + self.update_metadata_elapsed;
        write!(f, "total: {:?}", total)?;
        let mut parts = Vec::with_capacity(5);
        if self.flush_pending_deallocate_regions_elapsed > Duration::ZERO {
            parts.push(format!(
                "flush_pending_deallocate_regions_elapsed: {:?}",
                self.flush_pending_deallocate_regions_elapsed
            ));
        }
        if self.enter_staging_region_elapsed > Duration::ZERO {
            parts.push(format!(
                "enter_staging_region_elapsed: {:?}",
                self.enter_staging_region_elapsed
            ));
        }
        if self.apply_staging_manifest_elapsed > Duration::ZERO {
            parts.push(format!(
                "apply_staging_manifest_elapsed: {:?}",
                self.apply_staging_manifest_elapsed
            ));
        }
        if self.remap_manifest_elapsed > Duration::ZERO {
            parts.push(format!(
                "remap_manifest_elapsed: {:?}",
                self.remap_manifest_elapsed
            ));
        }
        if self.update_metadata_elapsed > Duration::ZERO {
            parts.push(format!(
                "update_metadata_elapsed: {:?}",
                self.update_metadata_elapsed
            ));
        }

        if !parts.is_empty() {
            write!(f, ", {}", parts.join(", "))?;
        }
        Ok(())
    }
}

impl Metrics {
    /// Updates the elapsed time of entering staging region.
    pub fn update_enter_staging_region_elapsed(&mut self, elapsed: Duration) {
        self.enter_staging_region_elapsed += elapsed;
    }

    pub fn update_flush_pending_deallocate_regions_elapsed(&mut self, elapsed: Duration) {
        self.flush_pending_deallocate_regions_elapsed += elapsed;
    }

    /// Updates the elapsed time of applying staging manifest.
    pub fn update_apply_staging_manifest_elapsed(&mut self, elapsed: Duration) {
        self.apply_staging_manifest_elapsed += elapsed;
    }

    /// Updates the elapsed time of remapping manifest.
    pub fn update_remap_manifest_elapsed(&mut self, elapsed: Duration) {
        self.remap_manifest_elapsed += elapsed;
    }

    /// Updates the elapsed time of updating metadata.
    pub fn update_update_metadata_elapsed(&mut self, elapsed: Duration) {
        self.update_metadata_elapsed += elapsed;
    }
}

pub type GroupId = Uuid;

pub struct RepartitionGroupProcedure {
    state: Box<dyn State>,
    context: Context,
}

#[derive(Debug, Serialize)]
struct RepartitionGroupData<'a> {
    persistent_ctx: &'a PersistentContext,
    state: &'a dyn State,
}

#[derive(Debug, Deserialize)]
struct RepartitionGroupDataOwned {
    persistent_ctx: PersistentContext,
    state: Box<dyn State>,
}

impl RepartitionGroupProcedure {
    pub(crate) const TYPE_NAME: &'static str = "metasrv-procedure::RepartitionGroup";

    pub fn new(persistent_context: PersistentContext, context: &repartition::Context) -> Self {
        let state = Box::new(RepartitionStart);

        Self {
            state,
            context: Context {
                persistent_ctx: persistent_context,
                cache_invalidator: context.cache_invalidator.clone(),
                table_metadata_manager: context.table_metadata_manager.clone(),
                node_manager: context.node_manager.clone(),
                leader_region_registry: context.leader_region_registry.clone(),
                mailbox: context.mailbox.clone(),
                server_addr: context.server_addr.clone(),
                start_time: Instant::now(),
                volatile_ctx: VolatileContext::default(),
            },
        }
    }

    /// Sets the placement of the new regions, which makes the group switch the routes last.
    #[cfg_attr(not(test), expect(dead_code, reason = "no repartition uses it yet"))]
    pub(crate) fn with_private_split(mut self, split: PrivateSplit) -> Self {
        self.context.volatile_ctx.private_split = Some(Box::new(split));
        self
    }

    pub fn from_json<F>(json: &str, ctx_factory: F) -> ProcedureResult<Self>
    where
        F: FnOnce(PersistentContext) -> Context,
    {
        let RepartitionGroupDataOwned {
            state,
            persistent_ctx,
        } = serde_json::from_str(json).context(FromJsonSnafu)?;
        let context = ctx_factory(persistent_ctx);

        Ok(Self { state, context })
    }
}

#[async_trait::async_trait]
impl Procedure for RepartitionGroupProcedure {
    fn type_name(&self) -> &str {
        Self::TYPE_NAME
    }

    async fn rollback(&mut self, _ctx: &ProcedureContext) -> ProcedureResult<()> {
        // The parent repartition procedure is responsible for rollback and recovery.
        // Subprocedures are not recovered after metasrv restarts, so implementing rollback for them is meaningless.
        Ok(())
    }

    #[tracing::instrument(skip_all, fields(
        state = %self.state.name(),
        table_id = self.context.persistent_ctx.table_id,
        group_id = %self.context.persistent_ctx.group_id,
    ))]
    async fn execute(&mut self, _ctx: &ProcedureContext) -> ProcedureResult<Status> {
        let state = &mut self.state;
        let state_name = state.name();
        // Log state transition
        common_telemetry::info!(
            "Repartition group procedure executing state: {}, group id: {}, table id: {}",
            state_name,
            self.context.persistent_ctx.group_id,
            self.context.persistent_ctx.table_id
        );

        match state.next(&mut self.context, _ctx).await {
            Ok((next, status)) => {
                *state = next;
                Ok(status)
            }
            Err(e) => {
                // A private split retries only its metadata requests. Retrying another step could
                // reuse partly prepared targets, and after the fence it would prolong the time
                // without writes. Once the group ends, the parent reads the routes. Unless the
                // split was committed, it drops the targets and lets the source take writes again.
                let state = state.as_any();
                let single_attempt = self.context.persistent_ctx.is_private_split()
                    && (matches!(e, error::Error::AllocateRegions { .. })
                        || !state.is::<RepartitionStart>() && !state.is::<UpdateMetadata>());
                if e.is_retryable() && !single_attempt {
                    Err(ProcedureError::retry_later(e))
                } else {
                    error!(
                        e;
                        "Repartition group procedure failed, group id: {}, table id: {}",
                        self.context.persistent_ctx.group_id,
                        self.context.persistent_ctx.table_id,
                    );
                    Err(ProcedureError::external(e))
                }
            }
        }
    }

    fn rollback_supported(&self) -> bool {
        // Parent repartition owns rollback and recovery because subprocedures are
        // not relied on as durable rollback units across metasrv restarts.
        false
    }

    fn dump(&self) -> ProcedureResult<String> {
        let data = RepartitionGroupData {
            persistent_ctx: &self.context.persistent_ctx,
            state: self.state.as_ref(),
        };
        serde_json::to_string(&data).context(ToJsonSnafu)
    }

    fn lock_key(&self) -> LockKey {
        LockKey::new(self.context.persistent_ctx.lock_key())
    }

    fn event(&self, ctx: &EventContext<'_>) -> Option<Box<dyn common_event_recorder::Event>> {
        if !ctx.event_type_filter.allows(REPARTITION_GROUP_EVENT_TYPE) {
            return None;
        }

        let event = if matches!(ctx.trigger, EventTrigger::Submitted) {
            RepartitionGroupEvent::submitted(&self.context.persistent_ctx)
        } else {
            RepartitionGroupEvent::lifecycle(&self.context.persistent_ctx)
        };
        Some(Box::new(event))
    }
}

pub struct Context {
    pub persistent_ctx: PersistentContext,

    pub cache_invalidator: CacheInvalidatorRef,

    pub table_metadata_manager: TableMetadataManagerRef,

    pub node_manager: NodeManagerRef,

    pub leader_region_registry: LeaderRegionRegistryRef,

    pub mailbox: MailboxRef,

    pub server_addr: String,

    pub start_time: Instant,

    pub volatile_ctx: VolatileContext,
}

#[derive(Debug, Clone, Default)]
pub struct VolatileContext {
    pub metrics: Metrics,
    /// After recovery, remap falls back to standalone blobs unless staging is negotiated again.
    pub use_remap_staging_blob: bool,
    private_split: Option<Box<PrivateSplit>>,
}

/// The new regions of a split that imports their files before the routes switch to them.
///
/// It is not persisted: after a restart the parent decides by the routes whether the split committed.
#[derive(Debug, Clone)]
pub(crate) struct PrivateSplit {
    /// Version of the table route that the placement was made for.
    pub(crate) original_version: u64,
    pub(crate) table_info: TableInfo,
    pub(crate) target_routes: Vec<RegionRoute>,
    pub(crate) wal_options: RegionWalOptions,
}

impl PrivateSplit {
    fn check_version(&self, value: &TableRouteValue, staged: bool) -> Result<()> {
        let expected = self.original_version + u64::from(staged);
        snafu::ensure!(
            matches!(value, TableRouteValue::Physical(route) if route.version() == expected),
            error::UnexpectedSnafu {
                violated: format!("Split source route changed, expected version {expected}"),
            }
        );
        Ok(())
    }
}

impl Context {
    pub fn new(
        ddl_ctx: &DdlContext,
        mailbox: MailboxRef,
        server_addr: String,
        persistent_ctx: PersistentContext,
    ) -> Self {
        Self {
            persistent_ctx,
            cache_invalidator: ddl_ctx.cache_invalidator.clone(),
            table_metadata_manager: ddl_ctx.table_metadata_manager.clone(),
            node_manager: ddl_ctx.node_manager.clone(),
            leader_region_registry: ddl_ctx.leader_region_registry.clone(),
            mailbox,
            server_addr,
            start_time: Instant::now(),
            volatile_ctx: VolatileContext::default(),
        }
    }
}

/// The result of the group preparation phase, containing validated region routes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GroupPrepareResult {
    /// The validated source region routes.
    pub source_routes: Vec<RegionRoute>,
    /// Validated target region routes used for metadata rollback (logical rollback).
    pub target_routes: Vec<RegionRoute>,
    /// The primary source region id (first source region), used for retrieving region options.
    pub central_region: RegionId,
    /// The peer where the primary source region is located.
    pub central_region_datanode: Peer,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PersistentContext {
    pub group_id: GroupId,
    /// The parent repartition procedure id, when the group was created by a live parent.
    #[serde(default)]
    pub parent_procedure_id: Option<ProcedureId>,
    /// The table id of the repartition group.
    pub table_id: TableId,
    /// The catalog name of the repartition group.
    pub catalog_name: String,
    /// The schema name of the repartition group.
    pub schema_name: String,
    /// The table name of the repartition group.
    #[serde(default)]
    pub table_name: Option<String>,
    /// The source regions of the repartition group.
    pub sources: Vec<SourceRegionDescriptor>,
    /// The target regions of the repartition group.
    pub targets: Vec<TargetRegionDescriptor>,
    /// For each `source region`, the corresponding
    /// `target regions` that overlap with it.
    pub region_mapping: HashMap<RegionId, Vec<RegionId>>,
    /// The result of group prepare.
    /// The value will be set in [RepartitionStart](crate::procedure::repartition::group::repartition_start::RepartitionStart) state.
    pub group_prepare_result: Option<GroupPrepareResult>,
    /// The staging manifest paths of the repartition group.
    /// The value will be set in [RemapManifest](crate::procedure::repartition::group::remap_manifest::RemapManifest) state.
    pub staging_manifest_paths: HashMap<RegionId, String>,
    /// Whether sync region is needed for this group.
    pub sync_region: bool,
    /// The region ids of the newly allocated regions.
    pub allocated_region_ids: Vec<RegionId>,
    /// The region ids of the regions that are pending deallocation.
    pub pending_deallocate_region_ids: Vec<RegionId>,
    /// The timeout for repartition operations.
    #[serde(with = "humantime_serde")]
    pub timeout: Duration,
}

impl PersistentContext {
    /// Returns true if the only source is retired and the targets are the new regions. An ordinary
    /// split reuses its source as a target.
    fn is_private_split(&self) -> bool {
        self.sources.len() == 1
            && self.pending_deallocate_region_ids == [self.sources[0].region_id()]
            && self
                .targets
                .iter()
                .map(|target| target.region_id)
                .sorted()
                .eq(self.allocated_region_ids.iter().copied().sorted())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        group_id: GroupId,
        parent_procedure_id: ProcedureId,
        table_id: TableId,
        catalog_name: String,
        schema_name: String,
        table_name: String,
        sources: Vec<SourceRegionDescriptor>,
        targets: Vec<TargetRegionDescriptor>,
        region_mapping: HashMap<RegionId, Vec<RegionId>>,
        sync_region: bool,
        allocated_region_ids: Vec<RegionId>,
        pending_deallocate_region_ids: Vec<RegionId>,
        timeout: Duration,
    ) -> Self {
        Self {
            group_id,
            parent_procedure_id: Some(parent_procedure_id),
            table_id,
            catalog_name,
            schema_name,
            table_name: Some(table_name),
            sources,
            targets,
            region_mapping,
            group_prepare_result: None,
            staging_manifest_paths: HashMap::new(),
            sync_region,
            allocated_region_ids,
            pending_deallocate_region_ids,
            timeout,
        }
    }

    /// Locks the sources and the targets. A target allocated by this repartition is not a source,
    /// and a region migration could otherwise rewrite its route state while the group stages it.
    pub fn lock_key(&self) -> Vec<StringKey> {
        let mut lock_keys = Vec::with_capacity(2 + self.sources.len() + self.targets.len());
        lock_keys.extend([
            CatalogLock::Read(&self.catalog_name).into(),
            SchemaLock::read(&self.catalog_name, &self.schema_name).into(),
        ]);
        let region_ids = self
            .sources
            .iter()
            .map(|source| source.region_id())
            .chain(self.targets.iter().map(|target| target.region_id));
        for region_id in region_ids {
            lock_keys.push(RegionLock::Write(region_id).into());
        }
        lock_keys
    }
}

impl Context {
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
        repartition::get_table_route_value(
            &self.table_metadata_manager,
            self.persistent_ctx.table_id,
            Some(self.persistent_ctx.group_id),
        )
        .await
    }

    /// Returns the `datanode_table_value`
    ///
    /// Retry:
    /// - Failed to retrieve the metadata of datanode table.
    pub async fn get_datanode_table_value(
        &self,
        table_id: TableId,
        datanode_id: u64,
    ) -> Result<DatanodeTableValue> {
        repartition::utils::get_datanode_table_value(
            &self.table_metadata_manager,
            table_id,
            datanode_id,
        )
        .await
    }

    /// Broadcasts the invalidate table cache message.
    pub async fn invalidate_table_cache(&self) -> Result<()> {
        let table_id = self.persistent_ctx.table_id;
        let group_id = self.persistent_ctx.group_id;
        let subject = format!(
            "Invalidate table cache for repartition table, group: {}, table: {}",
            group_id, table_id,
        );
        let ctx = common_meta::cache_invalidator::Context {
            subject: Some(subject),
        };
        let _ = self
            .cache_invalidator
            .invalidate(&ctx, &[CacheIdent::TableId(table_id)])
            .await;
        Ok(())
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
    ) -> Result<()> {
        let table_id = self.persistent_ctx.table_id;
        let group_id = self.persistent_ctx.group_id;
        // Safety: prepare result is set in [RepartitionStart] state.
        let prepare_result = self.persistent_ctx.group_prepare_result.as_ref().unwrap();
        let central_region_datanode_table_value = self
            .get_datanode_table_value(table_id, prepare_result.central_region_datanode.id)
            .await?;

        info!(
            "Updating table route for table: {}, group_id: {}, new region routes: {:?}",
            table_id, group_id, new_region_routes
        );
        self.table_metadata_manager
            .update_region_routes(
                table_id,
                &central_region_datanode_table_value.region_info,
                current_table_route_value,
                new_region_routes,
            )
            .await
            .context(error::TableMetadataManagerSnafu)
    }

    /// Updates the table repart mapping.
    pub async fn update_table_repart_mapping(&self) -> Result<()> {
        info!(
            "Updating table repart mapping for table: {}, group_id: {}, region mapping: {:?}",
            self.persistent_ctx.table_id,
            self.persistent_ctx.group_id,
            self.persistent_ctx.region_mapping
        );

        self.table_metadata_manager
            .table_repart_manager()
            .update_mappings(
                self.persistent_ctx.table_id,
                &self.persistent_ctx.region_mapping,
            )
            .await
            .context(error::TableMetadataManagerSnafu)
    }

    /// Returns the next operation timeout.
    ///
    /// If the next operation timeout is not set, it will return `None`.
    pub fn next_operation_timeout(&self) -> Option<Duration> {
        repartition::utils::remaining_timeout(self.start_time, self.persistent_ctx.timeout)
    }

    /// Updates the elapsed time of entering staging region.
    pub fn update_enter_staging_region_elapsed(&mut self, elapsed: Duration) {
        self.volatile_ctx
            .metrics
            .update_enter_staging_region_elapsed(elapsed);
    }

    /// Updates the elapsed time of flushing pending deallocate regions.
    pub fn update_flush_pending_deallocate_regions_elapsed(&mut self, elapsed: Duration) {
        self.volatile_ctx
            .metrics
            .update_flush_pending_deallocate_regions_elapsed(elapsed);
    }

    /// Updates the elapsed time of applying staging manifest.
    pub fn update_apply_staging_manifest_elapsed(&mut self, elapsed: Duration) {
        self.volatile_ctx
            .metrics
            .update_apply_staging_manifest_elapsed(elapsed);
    }

    /// Updates the elapsed time of remapping manifest.
    pub fn update_remap_manifest_elapsed(&mut self, elapsed: Duration) {
        self.volatile_ctx
            .metrics
            .update_remap_manifest_elapsed(elapsed);
    }

    /// Updates the elapsed time of updating metadata.
    pub fn update_update_metadata_elapsed(&mut self, elapsed: Duration) {
        self.volatile_ctx
            .metrics
            .update_update_metadata_elapsed(elapsed);
    }
}

/// Returns the region routes of the given table route value.
///
/// Abort:
/// - Table route value is not physical.
pub fn region_routes(
    table_id: TableId,
    table_route_value: &TableRouteValue,
) -> Result<&Vec<RegionRoute>> {
    table_route_value
        .region_routes()
        .with_context(|_| error::UnexpectedLogicalRouteTableSnafu {
            err_msg: format!(
                "TableRoute({:?}) is a non-physical TableRouteValue.",
                table_id
            ),
        })
}

#[async_trait::async_trait]
#[typetag::serde(tag = "repartition_group_state")]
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

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use api::region::RegionResponse;
    use api::v1::meta::mailbox_message::Payload;
    use api::v1::region::RegionRequest;
    use api::v1::region::region_request::Body;
    use common_event_recorder::EventTypeFilter;
    use common_meta::ddl::test_util::datanode_handler::DatanodeWatcher;
    use common_meta::instruction::{
        ApplyStagingManifestReply, ApplyStagingManifestsReply, EnterStagingRegionReply,
        EnterStagingRegionsReply, FlushRegionReply, Instruction, InstructionError,
        InstructionReply, RemapManifest, RemapManifestReply, SPLIT_BASE_PREFIX, SPLIT_DELTA_PREFIX,
        StagingPartitionDirective, split_phase_of_manifest,
    };
    use common_meta::key::TableMetadataManager;
    use common_meta::kv_backend::test_util::MockKvBackendBuilder;
    use common_meta::lock_key::RegionLock;
    use common_meta::node_manager::NodeManagerRef;
    use common_meta::peer::Peer;
    use common_meta::test_util::MockDatanodeManager;
    use common_procedure::{
        EventContext, EventTrigger, LockKey, Procedure, ProcedureId, ProcedureState,
        Result as ProcedureResult,
    };
    use futures::{FutureExt, StreamExt};
    use store_api::region_engine::SplitPhase;
    use store_api::region_request::PRIVATE_SPLIT_OPTION;
    use store_api::storage::RegionId;
    use tokio::sync::mpsc;
    use tokio_stream::wrappers::ReceiverStream;

    use crate::error::Error;
    use crate::event::repartition::REPARTITION_GROUP_EVENT_TYPE;
    use crate::handler::HeartbeatMailbox;
    use crate::procedure::repartition::group::repartition_start::RepartitionStart;
    use crate::procedure::repartition::group::{PersistentContext, RepartitionGroupProcedure};
    use crate::procedure::repartition::plan::{SourceRegionDescriptor, TargetRegionDescriptor};
    use crate::procedure::repartition::test_util::{
        TestingEnv, new_persistent_context, new_private_split, range_expr,
    };
    use crate::service::mailbox::Channel;

    #[test]
    fn test_lock_key_covers_allocated_targets() {
        let source = RegionId::new(1024, 1);
        let allocated = RegionId::new(1024, 2);
        let persistent_context = new_persistent_context(
            1024,
            vec![SourceRegionDescriptor::partitioned(
                source,
                range_expr("x", 0, 100),
            )],
            vec![
                TargetRegionDescriptor {
                    region_id: source,
                    partition_expr: range_expr("x", 0, 50),
                },
                TargetRegionDescriptor {
                    region_id: allocated,
                    partition_expr: range_expr("x", 50, 100),
                },
            ],
        );
        let keys = LockKey::new(persistent_context.lock_key());
        let locked: Vec<_> = keys.keys_to_lock().cloned().collect();
        for region_id in [source, allocated] {
            assert!(locked.contains(&RegionLock::Write(region_id).into()));
        }
    }

    #[tokio::test]
    async fn test_private_split_retires_its_source_and_creates_every_target() {
        let (mut split, _) = new_private_split(&TestingEnv::new(), 1024).await;
        assert!(split.is_private_split());
        split.allocated_region_ids.reverse();
        assert!(split.is_private_split());

        let mut other_retired = split.clone();
        other_retired.pending_deallocate_region_ids = vec![RegionId::new(1024, 5)];
        let mut reused_target = split.clone();
        reused_target.allocated_region_ids.pop();
        let mut other_allocated = split.clone();
        other_allocated.allocated_region_ids[0] = RegionId::new(1024, 5);
        let mut merge = split.clone();
        merge.sources.push(split.sources[0].clone());
        for ordinary in [other_retired, reused_target, other_allocated, merge] {
            assert!(!ordinary.is_private_split());
        }
    }

    #[tokio::test]
    async fn test_get_table_route_value_not_found_error() {
        let env = TestingEnv::new();
        let persistent_context = new_persistent_context(1024, vec![], vec![]);
        let ctx = env.create_context(persistent_context);
        let err = ctx.get_table_route_value().await.unwrap_err();
        assert_matches!(err, Error::TableRouteNotFound { .. });
        assert!(!err.is_retryable());
    }

    #[tokio::test]
    async fn test_get_table_route_value_retry_error() {
        let kv = MockKvBackendBuilder::default()
            .range_fn(Arc::new(|_| {
                common_meta::error::UnexpectedSnafu {
                    err_msg: "mock err",
                }
                .fail()
            }))
            .build()
            .unwrap();
        let mut env = TestingEnv::new();
        env.table_metadata_manager = Arc::new(TableMetadataManager::new(Arc::new(kv)));
        let persistent_context = new_persistent_context(1024, vec![], vec![]);
        let ctx = env.create_context(persistent_context);
        let err = ctx.get_table_route_value().await.unwrap_err();
        assert!(err.is_retryable());
    }

    #[tokio::test]
    async fn test_get_datanode_table_value_retry_error() {
        let kv = MockKvBackendBuilder::default()
            .range_fn(Arc::new(|_| {
                common_meta::error::UnexpectedSnafu {
                    err_msg: "mock err",
                }
                .fail()
            }))
            .build()
            .unwrap();
        let mut env = TestingEnv::new();
        env.table_metadata_manager = Arc::new(TableMetadataManager::new(Arc::new(kv)));
        let persistent_context = new_persistent_context(1024, vec![], vec![]);
        let ctx = env.create_context(persistent_context);
        let err = ctx.get_datanode_table_value(1024, 1).await.unwrap_err();
        assert!(err.is_retryable());
    }

    #[test]
    fn test_persistent_context_is_backward_compatible_without_event_fields() {
        let persistent_context = new_persistent_context(1024, vec![], vec![]);
        let mut serialized = serde_json::to_value(persistent_context).unwrap();
        let object = serialized.as_object_mut().unwrap();
        object.remove("parent_procedure_id");
        object.remove("table_name");

        let deserialized: PersistentContext = serde_json::from_value(serialized).unwrap();
        assert_eq!(deserialized.parent_procedure_id, None);
        assert_eq!(deserialized.table_name, None);
    }

    #[test]
    fn test_repartition_group_event_filter() {
        let env = TestingEnv::new();
        let procedure = RepartitionGroupProcedure {
            state: Box::new(RepartitionStart),
            context: env.create_context(new_persistent_context(1024, vec![], vec![])),
        };
        let state = ProcedureState::Running;
        let event_context = |event_type_filter| EventContext {
            procedure_id: ProcedureId::random(),
            lifecycle_state: &state,
            trigger: EventTrigger::Submitted,
            event_type_filter: Arc::new(event_type_filter),
            event_context: None,
        };

        let allowed = procedure
            .event(&event_context(EventTypeFilter::Only(HashSet::from([
                REPARTITION_GROUP_EVENT_TYPE.to_string(),
            ]))))
            .unwrap();
        assert_eq!(allowed.event_type(), REPARTITION_GROUP_EVENT_TYPE);

        assert!(
            procedure
                .event(&event_context(EventTypeFilter::Only(HashSet::from([
                    "another_event".to_string(),
                ]))))
                .is_none()
        );
        assert!(
            procedure
                .event(&event_context(EventTypeFilter::Only(HashSet::new())))
                .is_none()
        );
    }

    /// Runs a split until it ends or cannot be retried. Returns the steps that the datanodes were
    /// asked for, and the routes at the end as region numbers and staging marks. A step to
    /// import files counts once, however many regions it asks.
    ///
    /// The first read of the metadata and the first request of the step `failing` fail with an
    /// error that can be retried. Every update of the metadata is applied, but its reply is lost.
    async fn run_private_split(
        node_manager: NodeManagerRef,
        failing: Option<&str>,
    ) -> (ProcedureResult<()>, Vec<String>, Vec<(u32, bool)>) {
        let mut env = TestingEnv::new();
        let mut received = vec![];
        for datanode in [1, 12, 14] {
            let (tx, rx) = mpsc::channel(8);
            env.mailbox_ctx
                .insert_heartbeat_response_receiver(Channel::Datanode(datanode), tx)
                .await;
            received.push(ReceiverStream::new(rx).map(move |response| (datanode, response)));
        }
        let mut received = futures::stream::select_all(received);
        let (persistent_ctx, split) = new_private_split(&env, 1024).await;
        let source = persistent_ctx.sources[0].region_id();
        let targets = persistent_ctx.allocated_region_ids.clone();
        let leaders: HashMap<_, _> = split
            .target_routes
            .iter()
            .map(|route| (route.region.id, route.leader_peer.as_ref().unwrap().id))
            .collect();
        let export = |phase| RemapManifest {
            region_id: source,
            input_regions: vec![source],
            region_mapping: HashMap::from([(source, targets.clone())]),
            new_partition_exprs: split
                .target_routes
                .iter()
                .map(|route| (route.region.id, route.region.partition_expr.clone()))
                .collect(),
            split_phase: Some(phase),
            ..Default::default()
        };
        let exports = [SplitPhase::Base, SplitPhase::Delta].map(export);
        let mut context = env.create_context_with_node_manager(persistent_ctx, node_manager);
        let [reads, batch_reads, writes] = [(); 3].map(|_| env.kv_backend.clone());
        let read_failed = AtomicBool::new(false);
        let kv = MockKvBackendBuilder::default()
            .range_fn(Arc::new(move |req| {
                if !read_failed.swap(true, Ordering::Relaxed) {
                    return common_meta::error::UnexpectedSnafu {
                        err_msg: "metadata is not available",
                    }
                    .fail();
                }
                reads.range(req).now_or_never().unwrap()
            }))
            .batch_get_fn(Arc::new(move |req| {
                batch_reads.batch_get(req).now_or_never().unwrap()
            }))
            .txn(Arc::new(move |txn| {
                writes.txn(txn).now_or_never().unwrap()?;
                common_meta::error::UnexpectedSnafu {
                    err_msg: "lost reply",
                }
                .fail()
            }))
            .build()
            .unwrap();
        context.table_metadata_manager = Arc::new(TableMetadataManager::new(Arc::new(kv)));
        let mut group = RepartitionGroupProcedure {
            state: Box::new(RepartitionStart),
            context,
        }
        .with_private_split(split);

        let routes = || async {
            let (_, route) = env
                .table_metadata_manager
                .table_route_manager()
                .get_physical_table_route(1024)
                .await
                .unwrap();
            route.region_routes
        };
        let mut staged = routes().await;
        staged[0].set_leader_staging();
        let path = |phase, region_id: RegionId| {
            let prefix = match phase {
                SplitPhase::Base => SPLIT_BASE_PREFIX,
                SplitPhase::Delta => SPLIT_DELTA_PREFIX,
            };
            format!("{prefix}{}", region_id.region_number())
        };
        let mut steps: Vec<String> = vec![];
        let mut imported = HashMap::new();
        let mut failed = false;
        let mut fails = |step: &str| Some(step) == failing && !std::mem::replace(&mut failed, true);
        let answer = async {
            while let Some((datanode, response)) = received.next().await {
                let mut msg = response.unwrap().mailbox_message.unwrap();
                let instruction = HeartbeatMailbox::json_instruction(&msg).unwrap();
                if matches!(instruction, Instruction::InvalidateCaches(_)) {
                    continue;
                }
                // Clients still see the whole source, whatever the datanodes are asked to do.
                assert_eq!(routes().await, staged);
                let reply = match instruction {
                    Instruction::FlushRegions(flush) => {
                        let region_id = flush.region_ids[0];
                        let step = format!("flush {}", region_id.region_number());
                        let result = if fails(&step) {
                            Err(InstructionError::legacy_internal_retryable(
                                "source is busy",
                            ))
                        } else {
                            Ok(())
                        };
                        steps.push(step);
                        InstructionReply::FlushRegions(FlushRegionReply::from_results(vec![(
                            region_id, result,
                        )]))
                    }
                    Instruction::RemapManifest(remap) => {
                        let phase = remap.split_phase.unwrap();
                        assert!(exports.contains(&remap), "{remap:?}");
                        let step = format!("export {phase:?}");
                        let error = fails(&step).then(|| {
                            InstructionError::legacy_internal_retryable("export is interrupted")
                        });
                        steps.push(step);
                        imported.clear();
                        InstructionReply::RemapManifest(RemapManifestReply {
                            exists: true,
                            manifest_paths: remap
                                .new_partition_exprs
                                .into_keys()
                                .map(|id| (id, path(phase, id)))
                                .collect(),
                            error,
                        })
                    }
                    Instruction::ApplyPrivateSplitManifests(imports) => {
                        let import = &imports[0];
                        let phase = split_phase_of_manifest(&import.manifest_path).unwrap();
                        assert_eq!(import.manifest_path, path(phase, import.region_id));
                        assert_eq!(import.central_region_id, source);
                        assert_eq!(
                            import.partition_expr,
                            exports[0].new_partition_exprs[&import.region_id]
                        );
                        let step = format!("import {phase:?}");
                        let ready = !fails(&step);
                        if steps.last() != Some(&step) {
                            steps.push(step);
                        }
                        if ready {
                            imported.insert(import.region_id, datanode);
                        }
                        InstructionReply::ApplyPrivateSplitManifests(
                            ApplyStagingManifestsReply::new(vec![ApplyStagingManifestReply {
                                region_id: import.region_id,
                                exists: true,
                                ready,
                                error: None,
                            }]),
                        )
                    }
                    Instruction::EnterStagingRegions(regions) => {
                        assert_eq!(imported, leaders);
                        assert_eq!(regions.len(), 1);
                        let region = &regions[0];
                        assert_eq!(
                            region.partition_directive,
                            StagingPartitionDirective::RejectAllWrites
                        );
                        let step = format!("fence {}", region.region_id.region_number());
                        let ready = !fails(&step);
                        steps.push(step);
                        InstructionReply::EnterStagingRegions(EnterStagingRegionsReply::new(vec![
                            EnterStagingRegionReply {
                                region_id: region.region_id,
                                ready,
                                exists: true,
                                error: None,
                            },
                        ]))
                    }
                    other => panic!("unexpected instruction: {other}"),
                };
                msg.payload = Some(Payload::Json(serde_json::to_string(&reply).unwrap()));
                let mailbox = env.mailbox_ctx.mailbox();
                mailbox.on_recv(msg.id, Ok(msg)).await.unwrap();
            }
            unreachable!()
        };
        let execute = async {
            for _ in 0..16 {
                match group.execute(&TestingEnv::procedure_context()).await {
                    Ok(status) if status.is_done() => return Ok(()),
                    Err(err) if !err.is_retry_later() => return Err(err),
                    _ => {}
                }
            }
            panic!("the split does not end");
        };
        let result = tokio::select! {
            result = execute => result,
            () = answer => unreachable!(),
        };
        if result.is_ok() {
            assert_eq!(imported, leaders);
        }
        assert_eq!(failed, failing.is_some());
        let marks = routes()
            .await
            .iter()
            .map(|r| (r.region.id.region_number(), r.is_leader_staging()))
            .collect();
        (result, steps, marks)
    }

    #[tokio::test]
    async fn test_private_split_imports_the_files_before_the_routes_switch() {
        let (tx, mut requests) = mpsc::channel(64);
        let node_manager = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(tx)));
        let (result, steps, routes) = run_private_split(node_manager, None).await;
        result.unwrap();
        assert_eq!(
            steps,
            [
                "flush 1",
                "export Base",
                "import Base",
                "fence 1",
                "export Delta",
                "import Delta",
            ]
        );
        assert_eq!(routes, [(7, false), (2, false), (3, false), (4, false)]);

        let mut created = BTreeMap::new();
        for _ in 0..3 {
            let (peer, request) = requests.recv().await.unwrap();
            let Some(Body::Create(create)) = request.body else {
                panic!("expected a create request");
            };
            assert_eq!(create.options[PRIVATE_SPLIT_OPTION], "true");
            let region_id = RegionId::from_u64(create.region_id);
            created.insert(region_id.region_number(), peer.id);
        }
        assert_eq!(created, BTreeMap::from([(2, 1), (3, 12), (4, 14)]));
        let (peer, request) = requests.recv().await.unwrap();
        assert_eq!(peer.id, 1);
        assert_matches!(request.body, Some(Body::Drop(drop)) if drop.region_id == RegionId::new(1024, 1).as_u64());
    }

    #[tokio::test]
    async fn test_private_split_leaves_its_regions_to_the_parent_after_a_failure() {
        // Waits until the group and its background tasks are gone.
        async fn assert_only_creates(mut requests: mpsc::Receiver<(Peer, RegionRequest)>) {
            let mut creates = 0;
            while let Some((_, request)) = requests.recv().await {
                assert_matches!(request.body, Some(Body::Create(_)));
                creates += 1;
            }
            assert_eq!(creates, 3);
        }

        let (tx, requests) = mpsc::channel(64);
        let watcher = DatanodeWatcher::new(tx).with_handler(|peer, _| {
            if peer.id == 14 {
                let busy = common_meta::error::UnexpectedSnafu {
                    err_msg: "datanode is busy",
                };
                return Err(common_meta::error::Error::retry_later(busy.build()));
            }
            Ok(RegionResponse::new(0))
        });
        let node_manager = Arc::new(MockDatanodeManager::new(watcher));
        let (result, steps, routes) = run_private_split(node_manager, None).await;
        let err = format!("{:?}", result.unwrap_err());
        assert!(err.contains("datanode is busy"), "{err}");
        assert!(steps.is_empty());
        assert_eq!(routes, [(1, false), (7, false)]);
        assert_only_creates(requests).await;

        let steps_and_reasons = [
            ("flush 1", "source is busy"),
            ("export Base", "export is interrupted"),
            ("import Base", "is still applying staging manifest"),
            ("fence 1", "is still entering staging state"),
            ("export Delta", "export is interrupted"),
            ("import Delta", "is still applying staging manifest"),
        ];
        let all_steps = steps_and_reasons.map(|(step, _)| step);
        for (index, (failing, reason)) in steps_and_reasons.into_iter().enumerate() {
            let (tx, requests) = mpsc::channel(64);
            let node_manager = Arc::new(MockDatanodeManager::new(DatanodeWatcher::new(tx)));
            let (result, steps, routes) = run_private_split(node_manager, Some(failing)).await;
            let err = format!("{:?}", result.unwrap_err());
            assert!(err.contains(reason), "{err}");
            assert_eq!(steps, all_steps[..=index]);
            assert_eq!(routes, [(1, true), (7, false)]);
            assert_only_creates(requests).await;
        }
    }
}
