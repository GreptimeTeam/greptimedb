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

pub(crate) mod close_downgraded_region;
pub(crate) mod downgrade_leader_region;
pub(crate) mod flush_leader_region;
pub(crate) mod manager;
pub(crate) mod migration_abort;
pub(crate) mod migration_end;
pub(crate) mod migration_start;
pub(crate) mod open_candidate_region;
#[cfg(test)]
pub mod test_util;
pub(crate) mod update_metadata;
pub(crate) mod upgrade_candidate_region;
pub(crate) mod utils;

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::fmt::{Debug, Display};
use std::time::Duration;

use common_error::ext::BoxedError;
use common_event_recorder::{Event, PersistentEventContext};
use common_meta::cache_invalidator::CacheInvalidatorRef;
use common_meta::ddl::RegionFailureDetectorControllerRef;
use common_meta::instruction::CacheIdent;
use common_meta::key::datanode_table::{DatanodeTableKey, DatanodeTableValue};
use common_meta::key::table_route::TableRouteValue;
use common_meta::key::topic_name::TopicNameKey;
use common_meta::key::topic_region::{ReplayCheckpoint, TopicRegionKey};
use common_meta::key::{DeserializedValueWithBytes, TableMetadataManagerRef};
use common_meta::kv_backend::{KvBackendRef, ResettableKvBackendRef};
use common_meta::lock_key::{CatalogLock, RegionLock, SchemaLock, TableLock};
use common_meta::peer::Peer;
use common_meta::region_keeper::{MemoryRegionKeeperRef, OperatingRegionGuard};
use common_meta::rpc::ddl::TriggerReason;
use common_procedure::error::{
    Error as ProcedureError, FromJsonSnafu, Result as ProcedureResult, ToJsonSnafu,
};
use common_procedure::{
    Context as ProcedureContext, EventContext, LockKey, Procedure, Status, StringKey,
};
use common_telemetry::{debug, error, info};
pub use manager::{
    RegionFollowerMigrationProcedureFactory, RegionFollowerMigrationProcedureFactoryRef,
    RegionMigrationManager, RegionMigrationManagerRef, RegionMigrationProcedureGuard,
    RegionMigrationProcedureTask, RegionMigrationProcedureTracker, RegionMigrationTriggerReason,
};
use serde::{Deserialize, Deserializer, Serialize};
use snafu::ResultExt;
use store_api::storage::{RegionId, TableId};
use tokio::time::Instant;
pub use utils::RegionMigrationTaskBatch;

use self::migration_start::RegionMigrationStart;
use crate::error::{self, Result};
use crate::event::region_migration::{REGION_MIGRATION_EVENT_TYPE, RegionMigrationEvent};
use crate::metrics::{
    METRIC_META_REGION_MIGRATION_ERROR, METRIC_META_REGION_MIGRATION_EXECUTE,
    METRIC_META_REGION_MIGRATION_STAGE_ELAPSED,
};
use crate::service::mailbox::MailboxRef;

/// The default timeout for region migration.
pub const DEFAULT_REGION_MIGRATION_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum SingleOrMultiple<T> {
    Single(T),
    Multiple(Vec<T>),
}

fn single_or_multiple_from<'de, D, T>(deserializer: D) -> std::result::Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    let helper = SingleOrMultiple::<T>::deserialize(deserializer)?;
    Ok(match helper {
        SingleOrMultiple::Single(x) => vec![x],
        SingleOrMultiple::Multiple(xs) => xs,
    })
}

/// It's shared in each step and available even after recovering.
///
/// It will only be updated/stored after the Red node has succeeded.
///
/// **Notes: Stores with too large data in the context might incur replication overhead.**
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PersistentContext {
    /// The table catalog.
    #[deprecated(note = "use `catalog_and_schema` instead")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) catalog: Option<String>,
    /// The table schema.
    #[deprecated(note = "use `catalog_and_schema` instead")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) schema: Option<String>,
    /// The catalog and schema of the regions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) catalog_and_schema: Vec<(String, String)>,
    /// The [Peer] of migration source.
    pub(crate) from_peer: Peer,
    /// The [Peer] of migration destination.
    pub(crate) to_peer: Peer,
    /// The [RegionId] of migration region.
    #[serde(deserialize_with = "single_or_multiple_from", alias = "region_id")]
    pub(crate) region_ids: Vec<RegionId>,
    /// Shared timeout for candidate open, leader downgrade and candidate upgrade.
    #[serde(with = "humantime_serde", default = "default_timeout")]
    pub(crate) timeout: Duration,
    /// The trigger reason persisted for compatibility with versions without procedure context.
    #[serde(default)]
    trigger_reason: RegionMigrationTriggerReason,
}

impl PersistentContext {
    pub fn new(
        catalog_and_schema: Vec<(String, String)>,
        from_peer: Peer,
        to_peer: Peer,
        region_ids: Vec<RegionId>,
        timeout: Duration,
        trigger_reason: RegionMigrationTriggerReason,
    ) -> Self {
        #[allow(deprecated)]
        Self {
            catalog: None,
            schema: None,
            catalog_and_schema,
            from_peer,
            to_peer,
            region_ids,
            timeout,
            trigger_reason,
        }
    }
}

impl RegionMigrationTriggerReason {
    fn to_trigger_reason(self) -> TriggerReason {
        match self {
            Self::Manual => TriggerReason::Manual,
            Self::AutoRebalance => TriggerReason::AutoRebalance,
            Self::Failover => TriggerReason::RegionFailover,
            Self::Unknown => TriggerReason::Unknown,
        }
    }

    pub(crate) fn from_trigger_reason(reason: TriggerReason) -> Self {
        match reason {
            TriggerReason::Manual => Self::Manual,
            TriggerReason::AutoRebalance => Self::AutoRebalance,
            TriggerReason::RegionFailover => Self::Failover,
            _ => Self::Unknown,
        }
    }
}

fn default_timeout() -> Duration {
    Duration::from_secs(10)
}

impl PersistentContext {
    pub fn lock_key(&self) -> Vec<StringKey> {
        let mut lock_keys =
            Vec::with_capacity(self.region_ids.len() + 2 + self.catalog_and_schema.len() * 2);
        #[allow(deprecated)]
        if let (Some(catalog), Some(schema)) = (&self.catalog, &self.schema) {
            lock_keys.push(CatalogLock::Read(catalog).into());
            lock_keys.push(SchemaLock::read(catalog, schema).into());
        }
        for (catalog, schema) in self.catalog_and_schema.iter() {
            lock_keys.push(CatalogLock::Read(catalog).into());
            lock_keys.push(SchemaLock::read(catalog, schema).into());
        }

        // Sort the region ids to ensure the same order of region ids.
        let mut region_ids = self.region_ids.clone();
        region_ids.sort_unstable();
        for region_id in region_ids {
            lock_keys.push(RegionLock::Write(region_id).into());
        }
        lock_keys
    }

    /// Returns the table ids of the regions.
    ///
    /// The return value is a set of table ids.
    pub fn region_table_ids(&self) -> Vec<TableId> {
        self.region_ids
            .iter()
            .map(|region_id| region_id.table_id())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect()
    }

    /// Returns the table regions map.
    ///
    /// The key is the table id, the value is the region ids of the table.
    pub fn table_regions(&self) -> HashMap<TableId, Vec<RegionId>> {
        let mut table_regions = HashMap::new();
        for region_id in &self.region_ids {
            table_regions
                .entry(region_id.table_id())
                .or_insert_with(Vec::new)
                .push(*region_id);
        }
        table_regions
    }
}

/// Metrics of region migration.
#[derive(Debug, Clone, Default)]
pub struct Metrics {
    /// Elapsed time of candidate open, leader downgrade and candidate upgrade.
    operations_elapsed: Duration,
    /// Elapsed time of flushing leader region.
    flush_leader_region_elapsed: Duration,
    /// Elapsed time of downgrading leader region.
    downgrade_leader_region_elapsed: Duration,
    /// Elapsed time of open candidate region.
    open_candidate_region_elapsed: Duration,
    /// Elapsed time of upgrade candidate region.
    upgrade_candidate_region_elapsed: Duration,
}

impl Display for Metrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let total = self.flush_leader_region_elapsed
            + self.downgrade_leader_region_elapsed
            + self.open_candidate_region_elapsed
            + self.upgrade_candidate_region_elapsed;
        write!(
            f,
            "total: {:?}, flush_leader_region_elapsed: {:?}, downgrade_leader_region_elapsed: {:?}, open_candidate_region_elapsed: {:?}, upgrade_candidate_region_elapsed: {:?}",
            total,
            self.flush_leader_region_elapsed,
            self.downgrade_leader_region_elapsed,
            self.open_candidate_region_elapsed,
            self.upgrade_candidate_region_elapsed
        )
    }
}

impl Metrics {
    /// Updates the elapsed time of candidate open, leader downgrade and candidate upgrade.
    pub fn update_operations_elapsed(&mut self, elapsed: Duration) {
        self.operations_elapsed += elapsed;
    }

    /// Updates the elapsed time of flushing leader region.
    pub fn update_flush_leader_region_elapsed(&mut self, elapsed: Duration) {
        self.flush_leader_region_elapsed += elapsed;
    }

    /// Updates the elapsed time of downgrading leader region.
    pub fn update_downgrade_leader_region_elapsed(&mut self, elapsed: Duration) {
        self.downgrade_leader_region_elapsed += elapsed;
    }

    /// Updates the elapsed time of open candidate region.
    pub fn update_open_candidate_region_elapsed(&mut self, elapsed: Duration) {
        self.open_candidate_region_elapsed += elapsed;
    }

    /// Updates the elapsed time of upgrade candidate region.
    pub fn update_upgrade_candidate_region_elapsed(&mut self, elapsed: Duration) {
        self.upgrade_candidate_region_elapsed += elapsed;
    }
}

impl Drop for Metrics {
    fn drop(&mut self) {
        let total = self.flush_leader_region_elapsed
            + self.downgrade_leader_region_elapsed
            + self.open_candidate_region_elapsed
            + self.upgrade_candidate_region_elapsed;
        METRIC_META_REGION_MIGRATION_STAGE_ELAPSED
            .with_label_values(&["total"])
            .observe(total.as_secs_f64());

        if !self.flush_leader_region_elapsed.is_zero() {
            METRIC_META_REGION_MIGRATION_STAGE_ELAPSED
                .with_label_values(&["flush_leader_region"])
                .observe(self.flush_leader_region_elapsed.as_secs_f64());
        }

        if !self.downgrade_leader_region_elapsed.is_zero() {
            METRIC_META_REGION_MIGRATION_STAGE_ELAPSED
                .with_label_values(&["downgrade_leader_region"])
                .observe(self.downgrade_leader_region_elapsed.as_secs_f64());
        }

        if !self.open_candidate_region_elapsed.is_zero() {
            METRIC_META_REGION_MIGRATION_STAGE_ELAPSED
                .with_label_values(&["open_candidate_region"])
                .observe(self.open_candidate_region_elapsed.as_secs_f64());
        }

        if !self.upgrade_candidate_region_elapsed.is_zero() {
            METRIC_META_REGION_MIGRATION_STAGE_ELAPSED
                .with_label_values(&["upgrade_candidate_region"])
                .observe(self.upgrade_candidate_region_elapsed.as_secs_f64());
        }
    }
}

/// It's shared in each step and available in executing (including retrying).
///
/// It will be dropped if the procedure runner crashes.
///
/// The additional remote fetches are only required in the worst cases.
#[derive(Debug, Clone, Default)]
pub struct VolatileContext {
    /// An earlier open attempt may still be scanning metadata, including after recovery.
    open_attempted: bool,
    /// `opening_region_guard` will be set after the
    /// [OpenCandidateRegion](crate::procedure::region_migration::open_candidate_region::OpenCandidateRegion) step.
    ///
    /// On success, `opening_region_guards` is consumed after the
    /// [RegionRoute](common_meta::rpc::router::RegionRoute) of the opening region is written into
    /// the [TableRouteValue](common_meta::key::table_route::TableRouteValue). On a rollback it is
    /// consumed before the route is restored, so the target leaves the candidate registration
    /// before the source can lead again.
    opening_region_guards: Vec<OperatingRegionGuard>,
    /// The deadline of leader region lease.
    leader_region_lease_deadline: Option<Instant>,
    /// The datanode table values.
    from_peer_datanode_table_values: Option<HashMap<TableId, DatanodeTableValue>>,
    /// The last_entry_ids of leader regions.
    leader_region_last_entry_ids: HashMap<RegionId, u64>,
    /// The last_entry_ids of leader metadata regions (Only used for metric engine).
    leader_region_metadata_last_entry_ids: HashMap<RegionId, u64>,
    /// The terms in the routes after the migration marked them as downgrading, which issued a new
    /// term for each region. The route switch keeps them, and no other procedure issues a term
    /// for a region that the migration has locked. A region without a term is absent.
    owner_terms: HashMap<RegionId, u64>,
    /// The regions whose upgrade reply from the candidate has been accepted. A retry of the
    /// upgrade does not send them again.
    upgraded_regions: HashSet<RegionId>,
    /// Why a step rolls the migration back, if it is not a failed upgrade of the candidate.
    rollback_reason: Option<String>,
    /// Metrics of region migration.
    metrics: Metrics,
}

impl VolatileContext {
    /// Sets the `leader_region_lease_deadline` if it does not exist.
    pub fn set_leader_region_lease_deadline(&mut self, lease_timeout: Duration) {
        if self.leader_region_lease_deadline.is_none() {
            self.leader_region_lease_deadline = Some(Instant::now() + lease_timeout);
        }
    }

    /// Resets the `leader_region_lease_deadline`.
    pub fn reset_leader_region_lease_deadline(&mut self) {
        self.leader_region_lease_deadline = None;
    }

    /// Sets the `leader_region_last_entry_id`.
    pub fn set_last_entry_id(&mut self, region_id: RegionId, last_entry_id: u64) {
        self.leader_region_last_entry_ids
            .insert(region_id, last_entry_id);
    }

    /// Sets the `leader_region_metadata_last_entry_id`.
    pub fn set_metadata_last_entry_id(&mut self, region_id: RegionId, last_entry_id: u64) {
        self.leader_region_metadata_last_entry_ids
            .insert(region_id, last_entry_id);
    }
}

/// Used to generate new [Context].
pub trait ContextFactory {
    fn new_context(self, persistent_ctx: PersistentContext) -> Context;
}

/// Default implementation.
#[derive(Clone)]
pub struct DefaultContextFactory {
    volatile_ctx: VolatileContext,
    in_memory_key: ResettableKvBackendRef,
    table_metadata_manager: TableMetadataManagerRef,
    opening_region_keeper: MemoryRegionKeeperRef,
    region_failure_detector_controller: RegionFailureDetectorControllerRef,
    mailbox: MailboxRef,
    server_addr: String,
    cache_invalidator: CacheInvalidatorRef,
}

impl DefaultContextFactory {
    /// Returns an [`DefaultContextFactory`].
    pub fn new(
        in_memory_key: ResettableKvBackendRef,
        table_metadata_manager: TableMetadataManagerRef,
        opening_region_keeper: MemoryRegionKeeperRef,
        region_failure_detector_controller: RegionFailureDetectorControllerRef,
        mailbox: MailboxRef,
        server_addr: String,
        cache_invalidator: CacheInvalidatorRef,
    ) -> Self {
        Self {
            volatile_ctx: VolatileContext::default(),
            in_memory_key,
            table_metadata_manager,
            opening_region_keeper,
            region_failure_detector_controller,
            mailbox,
            server_addr,
            cache_invalidator,
        }
    }
}

impl ContextFactory for DefaultContextFactory {
    fn new_context(self, persistent_ctx: PersistentContext) -> Context {
        Context {
            persistent_ctx,
            volatile_ctx: self.volatile_ctx,
            in_memory: self.in_memory_key,
            table_metadata_manager: self.table_metadata_manager,
            opening_region_keeper: self.opening_region_keeper,
            region_failure_detector_controller: self.region_failure_detector_controller,
            mailbox: self.mailbox,
            server_addr: self.server_addr,
            cache_invalidator: self.cache_invalidator,
        }
    }
}

/// The context of procedure execution.
pub struct Context {
    persistent_ctx: PersistentContext,
    volatile_ctx: VolatileContext,
    in_memory: KvBackendRef,
    table_metadata_manager: TableMetadataManagerRef,
    opening_region_keeper: MemoryRegionKeeperRef,
    region_failure_detector_controller: RegionFailureDetectorControllerRef,
    mailbox: MailboxRef,
    server_addr: String,
    cache_invalidator: CacheInvalidatorRef,
}

impl Context {
    pub(crate) fn trigger_reason(
        &self,
        event_context: Option<&PersistentEventContext>,
    ) -> RegionMigrationTriggerReason {
        event_context
            .map(|ctx| RegionMigrationTriggerReason::from_trigger_reason(ctx.reason))
            .unwrap_or(self.persistent_ctx.trigger_reason)
    }
    /// Returns the next operation's timeout.
    pub fn next_operation_timeout(&self) -> Option<Duration> {
        self.persistent_ctx
            .timeout
            .checked_sub(self.volatile_ctx.metrics.operations_elapsed)
            .filter(|remaining| !remaining.is_zero())
    }

    /// Updates operations elapsed.
    pub fn update_operations_elapsed(&mut self, instant: Instant) {
        self.volatile_ctx
            .metrics
            .update_operations_elapsed(instant.elapsed());
    }

    /// Updates the elapsed time of flushing leader region.
    pub fn update_flush_leader_region_elapsed(&mut self, instant: Instant) {
        self.volatile_ctx
            .metrics
            .update_flush_leader_region_elapsed(instant.elapsed());
    }

    /// Updates the elapsed time of downgrading leader region.
    pub fn update_downgrade_leader_region_elapsed(&mut self, instant: Instant) {
        self.volatile_ctx
            .metrics
            .update_downgrade_leader_region_elapsed(instant.elapsed());
    }

    /// Updates the elapsed time of open candidate region.
    pub fn update_open_candidate_region_elapsed(&mut self, instant: Instant) {
        self.volatile_ctx
            .metrics
            .update_open_candidate_region_elapsed(instant.elapsed());
    }

    /// Updates the elapsed time of upgrade candidate region.
    pub fn update_upgrade_candidate_region_elapsed(&mut self, instant: Instant) {
        self.volatile_ctx
            .metrics
            .update_upgrade_candidate_region_elapsed(instant.elapsed());
    }

    /// Returns address of meta server.
    pub fn server_addr(&self) -> &str {
        &self.server_addr
    }

    /// Returns the table ids of the regions.
    pub fn region_table_ids(&self) -> Vec<TableId> {
        self.persistent_ctx
            .region_ids
            .iter()
            .map(|region_id| region_id.table_id())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect()
    }

    /// Returns the `table_routes` of [VolatileContext] if any.
    /// Otherwise, returns the value retrieved from remote.
    ///
    /// Retry:
    /// - Failed to retrieve the metadata of table.
    pub async fn get_table_route_values(
        &self,
    ) -> Result<HashMap<TableId, DeserializedValueWithBytes<TableRouteValue>>> {
        let table_ids = self.persistent_ctx.region_table_ids();
        let table_routes = self
            .table_metadata_manager
            .table_route_manager()
            .table_route_storage()
            .batch_get_with_raw_bytes(&table_ids)
            .await
            .context(error::TableMetadataManagerSnafu)
            .map_err(BoxedError::new)
            .with_context(|_| error::RetryLaterWithSourceSnafu {
                reason: format!("Failed to get table routes: {table_ids:?}"),
            })?;
        let table_routes = table_ids
            .into_iter()
            .zip(table_routes)
            .filter_map(|(table_id, table_route)| {
                table_route.map(|table_route| (table_id, table_route))
            })
            .collect::<HashMap<_, _>>();
        Ok(table_routes)
    }

    /// Returns the `table_route` of [VolatileContext] if any.
    /// Otherwise, returns the value retrieved from remote.
    ///
    /// Retry:
    /// - Failed to retrieve the metadata of table.
    pub async fn get_table_route_value(
        &self,
        table_id: TableId,
    ) -> Result<DeserializedValueWithBytes<TableRouteValue>> {
        crate::procedure::utils::get_table_route_value(&self.table_metadata_manager, table_id).await
    }

    /// Returns the `from_peer_datanode_table_values` of [VolatileContext] if any.
    /// Otherwise, returns the value retrieved from remote.
    ///
    /// Retry:
    /// - Failed to retrieve the metadata of datanode table.
    pub async fn get_from_peer_datanode_table_values(
        &mut self,
    ) -> Result<&HashMap<TableId, DatanodeTableValue>> {
        let from_peer_datanode_table_values =
            &mut self.volatile_ctx.from_peer_datanode_table_values;
        if from_peer_datanode_table_values.is_none() {
            let table_ids = self.persistent_ctx.region_table_ids();
            let datanode_table_keys = table_ids
                .iter()
                .map(|table_id| DatanodeTableKey {
                    datanode_id: self.persistent_ctx.from_peer.id,
                    table_id: *table_id,
                })
                .collect::<Vec<_>>();
            let datanode_table_values = self
                .table_metadata_manager
                .datanode_table_manager()
                .batch_get(&datanode_table_keys)
                .await
                .context(error::TableMetadataManagerSnafu)
                .map_err(BoxedError::new)
                .with_context(|_| error::RetryLaterWithSourceSnafu {
                    reason: format!("Failed to get DatanodeTable: {table_ids:?}"),
                })?
                .into_iter()
                .map(|(k, v)| (k.table_id, v))
                .collect();
            *from_peer_datanode_table_values = Some(datanode_table_values);
        }
        Ok(from_peer_datanode_table_values.as_ref().unwrap())
    }

    /// Returns the `from_peer_datanode_table_value` of [VolatileContext] if any.
    /// Otherwise, returns the value retrieved from remote.
    ///
    /// Retry:
    /// - Failed to retrieve the metadata of datanode table.
    pub async fn get_from_peer_datanode_table_value(
        &self,
        table_id: TableId,
    ) -> Result<DatanodeTableValue> {
        crate::procedure::utils::get_datanode_table_value(
            &self.table_metadata_manager,
            table_id,
            self.persistent_ctx.from_peer.id,
        )
        .await
    }

    /// Notifies the RegionSupervisor to register failure detectors of the given regions on the
    /// source peer.
    ///
    /// The original failure detector was removed once the procedure was triggered.
    /// Now, we need to register the failure detector for the failed region again.
    pub async fn register_failure_detectors(&self, region_ids: &[RegionId]) {
        let datanode_id = self.persistent_ctx.from_peer.id;
        let detecting_regions = region_ids
            .iter()
            .map(|region_id| (datanode_id, *region_id))
            .collect::<Vec<_>>();
        self.region_failure_detector_controller
            .register_failure_detectors(detecting_regions)
            .await;
        info!(
            "Registered failure detectors after migration failures for datanode {}, regions {:?}",
            datanode_id, region_ids
        );
    }

    /// Notifies the RegionSupervisor to reset failure detectors of the given regions on the target
    /// peer.
    pub async fn reset_failure_detectors(&self, region_ids: &[RegionId]) {
        let datanode_id = self.persistent_ctx.to_peer.id;
        let detecting_regions = region_ids
            .iter()
            .map(|region_id| (datanode_id, *region_id))
            .collect::<Vec<_>>();
        self.region_failure_detector_controller
            .reset_failure_detectors(detecting_regions)
            .await;
        info!(
            "Reset failure detectors of regions for datanode {}, regions {:?}",
            datanode_id, region_ids
        );
    }

    /// Notifies the RegionSupervisor to deregister failure detectors.
    ///
    /// The original failure detectors won't be removed once the procedure was triggered.
    /// We need to deregister the failure detectors for the original region if the procedure is finished.
    pub async fn deregister_failure_detectors(&self) {
        let datanode_id = self.persistent_ctx.from_peer.id;
        let region_ids = &self.persistent_ctx.region_ids;
        let detecting_regions = region_ids
            .iter()
            .map(|region_id| (datanode_id, *region_id))
            .collect::<Vec<_>>();

        self.region_failure_detector_controller
            .deregister_failure_detectors(detecting_regions)
            .await;
    }

    /// Notifies the RegionSupervisor to deregister failure detectors for the candidate regions on the destination peer.
    ///
    /// The candidate regions may be created on the destination peer,
    /// so we need to deregister the failure detectors for the candidate regions if the procedure is aborted.
    pub async fn deregister_failure_detectors_for_candidate_regions(&self) {
        let to_peer_id = self.persistent_ctx.to_peer.id;
        let region_ids = &self.persistent_ctx.region_ids;
        let detecting_regions = region_ids
            .iter()
            .map(|region_id| (to_peer_id, *region_id))
            .collect::<Vec<_>>();

        self.region_failure_detector_controller
            .deregister_failure_detectors(detecting_regions)
            .await;
    }

    /// Fetches replay checkpoints and merges them with topic pruned entry ids.
    pub async fn get_replay_checkpoints_with_topic_pruned_entry_ids(
        &self,
        region_topics: &[(RegionId, String, bool)],
    ) -> Result<HashMap<RegionId, ReplayCheckpoint>> {
        let topic_region_keys = region_topics
            .iter()
            .map(|(region_id, topic, _)| TopicRegionKey::new(*region_id, topic))
            .collect::<Vec<_>>();
        let topic_region_values = self
            .table_metadata_manager
            .topic_region_manager()
            .batch_get(topic_region_keys)
            .await
            .context(error::TableMetadataManagerSnafu)?;

        let topic_name_keys = region_topics
            .iter()
            .map(|(_, topic, _)| topic.as_str())
            .collect::<HashSet<_>>()
            .into_iter()
            .map(TopicNameKey::new)
            .collect::<Vec<_>>();
        let topic_name_values = self
            .table_metadata_manager
            .topic_name_manager()
            .batch_get(topic_name_keys)
            .await
            .context(error::TableMetadataManagerSnafu)?;
        debug!(
            "Fetched topic region values: {:?}, topic name values: {:?}",
            topic_region_values, topic_name_values
        );

        let replay_checkpoints = region_topics
            .iter()
            .filter_map(|(region_id, topic, is_metric_engine)| {
                let checkpoint = topic_region_values
                    .get(region_id)
                    .and_then(|value| value.checkpoint);
                let pruned_entry_id = topic_name_values
                    .get(topic)
                    .map(|value| value.pruned_entry_id);

                ReplayCheckpoint::merge_with_topic_pruned_entry_id(
                    checkpoint,
                    pruned_entry_id,
                    *is_metric_engine,
                )
                .map(|checkpoint| (*region_id, checkpoint))
            })
            .collect::<HashMap<_, _>>();

        Ok(replay_checkpoints)
    }

    /// Broadcasts the invalidate table cache message.
    pub async fn invalidate_table_cache(&self) -> Result<()> {
        let table_ids = self.region_table_ids();
        let mut cache_idents = Vec::with_capacity(table_ids.len());
        for table_id in &table_ids {
            cache_idents.push(CacheIdent::TableId(*table_id));
        }
        // ignore the result
        let ctx = common_meta::cache_invalidator::Context::default();
        let _ = self.cache_invalidator.invalidate(&ctx, &cache_idents).await;
        Ok(())
    }

    /// Returns the [PersistentContext] of the procedure.
    pub fn persistent_ctx(&self) -> PersistentContext {
        self.persistent_ctx.clone()
    }
}

#[async_trait::async_trait]
#[typetag::serde(tag = "region_migration_state")]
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

    /// Returns as [Any](std::any::Any).
    fn as_any(&self) -> &dyn Any;
}

/// Persistent data of a recovered [RegionMigrationProcedure]. The persisted state is not read:
/// the procedure starts from the route check again.
#[derive(Debug, Deserialize)]
pub struct RegionMigrationDataOwned {
    persistent_ctx: PersistentContext,
}

/// Persistent data of [RegionMigrationProcedure].
#[derive(Debug, Serialize)]
pub struct RegionMigrationData<'a> {
    persistent_ctx: &'a PersistentContext,
    state: &'a dyn State,
}

pub(crate) struct RegionMigrationProcedure {
    state: Box<dyn State>,
    /// Declared before `_guards`: a procedure that ends without a rollback (e.g. it fails to
    /// record the rollback, or the manager stops) drops the candidate registration in `context`
    /// before the region leaves the tracker, so another migration cannot start meanwhile.
    context: Context,
    _guards: Vec<RegionMigrationProcedureGuard>,
}

impl RegionMigrationProcedure {
    const TYPE_NAME: &'static str = "metasrv-procedure::RegionMigration";

    pub fn new(
        persistent_context: PersistentContext,
        context_factory: impl ContextFactory,
        guards: Vec<RegionMigrationProcedureGuard>,
    ) -> Self {
        let state = Box::new(RegionMigrationStart {});
        Self::new_inner(state, persistent_context, context_factory, guards)
    }

    fn new_inner(
        state: Box<dyn State>,
        persistent_context: PersistentContext,
        context_factory: impl ContextFactory,
        guards: Vec<RegionMigrationProcedureGuard>,
    ) -> Self {
        Self {
            state,
            context: context_factory.new_context(persistent_context),
            _guards: guards,
        }
    }

    fn from_json(
        json: &str,
        context_factory: impl ContextFactory,
        tracker: RegionMigrationProcedureTracker,
    ) -> ProcedureResult<Self> {
        // The routes may have changed since the state was persisted, so the procedure checks
        // them again from the start.
        let RegionMigrationDataOwned { persistent_ctx } =
            serde_json::from_str(json).context(FromJsonSnafu)?;
        let guards = persistent_ctx
            .region_ids
            .iter()
            .flat_map(|region_id| {
                tracker.insert_running_procedure(&RegionMigrationProcedureTask {
                    region_id: *region_id,
                    from_peer: persistent_ctx.from_peer.clone(),
                    to_peer: persistent_ctx.to_peer.clone(),
                    timeout: persistent_ctx.timeout,
                    trigger_reason: persistent_ctx.trigger_reason,
                })
            })
            .collect::<Vec<_>>();

        let mut context = context_factory.new_context(persistent_ctx);
        context.volatile_ctx.open_attempted = true;

        Ok(Self {
            state: Box::new(RegionMigrationStart),
            context,
            _guards: guards,
        })
    }

    async fn rollback_inner(&mut self, procedure_ctx: &ProcedureContext) -> Result<()> {
        let _timer = METRIC_META_REGION_MIGRATION_EXECUTE
            .with_label_values(&["rollback"])
            .start_timer();
        // Before the source can lead again, the target leaves the candidate registration.
        self.context.volatile_ctx.opening_region_guards.clear();
        let ctx = &self.context;
        let to_peer_id = ctx.persistent_ctx.to_peer.id;
        let table_regions = ctx.persistent_ctx.table_regions();
        // Regions whose route was switched to the target before the procedure aborted.
        let mut switched_regions = Vec::new();
        let mut cleared_downgrading = false;
        let mut failure = None;
        for (table_id, regions) in table_regions {
            let table_lock = TableLock::Write(table_id).into();
            let _guard = procedure_ctx.provider.acquire_lock(&table_lock).await;
            let table_route = match ctx.get_table_route_value(table_id).await {
                Ok(table_route) => table_route,
                // The table has been dropped meanwhile.
                Err(error::Error::TableRouteNotFound { .. }) => continue,
                Err(err) => {
                    failure = Some(err);
                    break;
                }
            };
            let region_routes = match table_route
                .region_routes()
                .context(error::TableMetadataManagerSnafu)
            {
                Ok(region_routes) => region_routes,
                Err(err) => {
                    failure = Some(err);
                    break;
                }
            };
            switched_regions.extend(
                region_routes
                    .iter()
                    .filter(|route| regions.contains(&route.region.id))
                    .filter(|route| {
                        route.leader_peer.as_ref().map(|peer| peer.id) == Some(to_peer_id)
                    })
                    .map(|route| route.region.id),
            );
            let downgraded = region_routes
                .iter()
                .filter(|route| regions.contains(&route.region.id))
                .any(|route| route.is_leader_downgrading());
            if downgraded {
                info!(
                    "Rollbacking downgraded region leader table route, table: {table_id}, regions: {regions:?}"
                );
                let table_metadata_manager = &ctx.table_metadata_manager;
                let cleared = table_metadata_manager
                    .update_leader_region_status(table_id, &table_route, |route| {
                        if regions.contains(&route.region.id) && route.is_leader_downgrading() {
                            Some(None)
                        } else {
                            None
                        }
                    })
                    .await
                    .context(error::TableMetadataManagerSnafu)
                    .map_err(BoxedError::new)
                    .with_context(|_| error::RetryLaterWithSourceSnafu {
                        reason: format!("Failed to update the table route during the rollback downgraded leader region: {regions:?}"),
                    });
                if let Err(err) = cleared {
                    failure = Some(err);
                    break;
                }
                cleared_downgrading = true;
            }
        }
        // Clients may have cached the routes that carried the cleared marks, also when a later
        // table failed: a retry finds those marks gone and clears nothing.
        if cleared_downgrading {
            ctx.invalidate_table_cache().await?;
        }
        if let Some(err) = failure {
            return Err(err);
        }
        self.context
            .deregister_failure_detectors_for_candidate_regions()
            .await;
        // The switched regions are served by the target, so they are monitored there instead.
        let unswitched_regions = ctx
            .persistent_ctx
            .region_ids
            .iter()
            .filter(|region_id| !switched_regions.contains(region_id))
            .copied()
            .collect::<Vec<_>>();
        self.context
            .register_failure_detectors(&unswitched_regions)
            .await;
        // The target's next heartbeat would register these detectors again, but nothing would if
        // the target stopped before sending one.
        if !switched_regions.is_empty() {
            self.context
                .reset_failure_detectors(&switched_regions)
                .await;
        }

        Ok(())
    }
}

#[async_trait::async_trait]
impl Procedure for RegionMigrationProcedure {
    fn type_name(&self) -> &str {
        Self::TYPE_NAME
    }

    async fn rollback(&mut self, ctx: &ProcedureContext) -> ProcedureResult<()> {
        self.rollback_inner(ctx)
            .await
            .map_err(ProcedureError::external)
    }

    fn rollback_supported(&self) -> bool {
        true
    }

    #[tracing::instrument(skip_all, fields(
        state = %self.state.name(),
        region_count = self.context.persistent_ctx.region_ids.len(),
        from_peer = self.context.persistent_ctx.from_peer.id,
        to_peer = self.context.persistent_ctx.to_peer.id,
    ))]
    async fn execute(&mut self, ctx: &ProcedureContext) -> ProcedureResult<Status> {
        let state = &mut self.state;

        let name = state.name();
        let _timer = METRIC_META_REGION_MIGRATION_EXECUTE
            .with_label_values(&[name])
            .start_timer();
        match state.next(&mut self.context, ctx).await {
            Ok((next, status)) => {
                *state = next;
                Ok(status)
            }
            Err(e) => {
                if e.is_retryable() {
                    METRIC_META_REGION_MIGRATION_ERROR
                        .with_label_values(&[name, "retryable"])
                        .inc();
                    Err(ProcedureError::retry_later(e))
                } else {
                    // Consumes the opening region guard before deregistering the failure detectors.
                    self.context.volatile_ctx.opening_region_guards.clear();
                    self.context
                        .deregister_failure_detectors_for_candidate_regions()
                        .await;
                    error!(
                        e;
                        "Region migration procedure failed, regions: {:?}, from_peer: {}, to_peer: {}, {}",
                        self.context.persistent_ctx.region_ids,
                        self.context.persistent_ctx.from_peer,
                        self.context.persistent_ctx.to_peer,
                        self.context.volatile_ctx.metrics,
                    );
                    METRIC_META_REGION_MIGRATION_ERROR
                        .with_label_values(&[name, "external"])
                        .inc();
                    Err(ProcedureError::external(e))
                }
            }
        }
    }

    fn dump(&self) -> ProcedureResult<String> {
        let data = RegionMigrationData {
            state: self.state.as_ref(),
            persistent_ctx: &self.context.persistent_ctx,
        };
        serde_json::to_string(&data).context(ToJsonSnafu)
    }

    fn lock_key(&self) -> LockKey {
        LockKey::new(self.context.persistent_ctx.lock_key())
    }

    fn event(&self, ctx: &EventContext<'_>) -> Option<Box<dyn Event>> {
        if !ctx.event_type_filter.allows(REGION_MIGRATION_EVENT_TYPE) {
            return None;
        }

        Some(Box::new(RegionMigrationEvent::from_persistent_ctx(
            &self.context.persistent_ctx,
            self.context
                .trigger_reason(ctx.event_context)
                .to_trigger_reason(),
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use common_meta::distributed_time_constants::default_distributed_time_constants;
    use common_meta::instruction::Instruction;
    use common_meta::key::table_route::{TableRouteKey, TableRouteValue};
    use common_meta::key::test_utils::{new_test_table_info, new_test_table_info_with_name};
    use common_meta::key::{MetadataKey, MetadataValue};
    use common_meta::rpc::router::{LeaderState, Region, RegionOwnership, RegionRoute};
    use common_meta::rpc::store::PutRequest;

    use super::*;
    use crate::handler::HeartbeatMailbox;
    use crate::procedure::drain_datanode::mock_instruction_reply;
    use crate::procedure::region_migration::open_candidate_region::OpenCandidateRegion;
    use crate::procedure::region_migration::test_util::*;
    use crate::procedure::region_migration::upgrade_candidate_region::UpgradeCandidateRegion;
    use crate::procedure::test_util::{
        new_downgrade_region_reply, new_flush_region_reply_for_region, new_open_region_reply,
        new_upgrade_region_reply,
    };
    use crate::region::supervisor::{Event, RegionFailureDetectorControl};
    use crate::service::mailbox::Channel;

    fn new_persistent_context() -> PersistentContext {
        test_util::new_persistent_context(1, 2, RegionId::new(1024, 1))
    }

    #[tokio::test]
    async fn test_rollback_broadcasts_cleared_marks_before_a_later_table_fails() {
        // The route of the later table cannot be read, or is not physical.
        rollback_with_failing_route(b"x".to_vec()).await;
        let logical_route = TableRouteValue::logical(1024).try_as_raw_value().unwrap();
        let err = rollback_with_failing_route(logical_route).await;
        assert_matches!(
            err,
            error::Error::TableMetadataManager {
                source: common_meta::error::Error::UnexpectedLogicalRouteTable { .. },
                ..
            }
        );
    }

    /// Rolls back a batch in which `failing_route` is the route of the later table, and returns
    /// the error after checking the broadcast.
    async fn rollback_with_failing_route(failing_route: Vec<u8>) -> error::Error {
        // The rollback visits the tables of a batch in the order of a `HashMap` with a random
        // hasher, so the attempt is repeated until the table that fails comes after the one
        // whose mark is cleared; all 64 attempts miss with probability 2^-64.
        let cleared = RegionId::new(1024, 1);
        let failing = RegionId::new(1025, 1);
        for _ in 0..64 {
            let mut env = TestingEnv::new();
            for region_id in [cleared, failing] {
                let table_id = region_id.table_id();
                let table_info =
                    new_test_table_info_with_name(table_id, &format!("table_{table_id}"));
                let region_routes = vec![RegionRoute {
                    region: Region::new_test(region_id),
                    leader_peer: Some(Peer::empty(1)),
                    leader_state: (region_id == cleared).then_some(LeaderState::Downgrading),
                    ..Default::default()
                }];
                env.create_physical_table_metadata(table_info, region_routes)
                    .await;
            }
            let route_key = TableRouteKey::new(failing.table_id()).to_bytes();
            let kv_backend = env.table_metadata_manager().kv_backend().clone();
            kv_backend
                .put(
                    PutRequest::new()
                        .with_key(route_key.clone())
                        .with_value(failing_route.clone()),
                )
                .await
                .unwrap();
            let mut persistent_ctx = new_persistent_context();
            persistent_ctx.region_ids = vec![cleared, failing];
            let mut procedure =
                RegionMigrationProcedure::new(persistent_ctx, env.context_factory(), vec![]);
            let mut rx = env.frontend_receiver().await;

            let err = procedure
                .rollback_inner(&new_procedure_context())
                .await
                .unwrap_err();

            let table_route = env
                .table_metadata_manager()
                .table_route_manager()
                .table_route_storage()
                .get(cleared.table_id())
                .await
                .unwrap()
                .unwrap();
            if table_route.region_routes().unwrap()[0]
                .leader_state
                .is_some()
            {
                // The failing table came first and nothing was cleared.
                assert!(rx.try_recv().is_err());
                continue;
            }
            assert_table_cache_invalidated(&mut rx, &[1024, 1025]);
            // The retry clears nothing and broadcasts nothing.
            kv_backend.delete(&route_key, false).await.unwrap();
            procedure
                .rollback_inner(&new_procedure_context())
                .await
                .unwrap();
            assert!(rx.try_recv().is_err());
            return err;
        }
        panic!("In 64 attempts the failing table never came after the cleared one");
    }

    #[tokio::test]
    async fn test_rollback_registers_detectors_for_switched_regions() {
        let env = TestingEnv::new();
        // The route switch aborted after the table of `switched` was switched to the target and
        // before the table of `unswitched`, whose leader is still downgrading; the table of
        // `dropped` has been dropped. `staging` is in the table of `unswitched`.
        let switched = RegionId::new(1024, 1);
        let unswitched = RegionId::new(1025, 1);
        let staging = RegionId::new(1025, 2);
        let dropped = RegionId::new(1026, 1);
        let ownership = RegionOwnership {
            owner_term: 1 << 60,
            leader_start_term: 5,
        };
        for (region_id, leader) in [(switched, 2), (unswitched, 1)] {
            let table_id = region_id.table_id();
            let table_info = new_test_table_info_with_name(table_id, &format!("table_{table_id}"));
            let mut region_routes = vec![RegionRoute {
                region: Region::new_test(region_id),
                leader_peer: Some(Peer::empty(leader)),
                leader_state: (region_id == unswitched).then_some(LeaderState::Downgrading),
                ownership: Some(ownership),
                ..Default::default()
            }];
            if region_id == unswitched {
                region_routes.push(RegionRoute {
                    region: Region::new_test(staging),
                    leader_peer: Some(Peer::empty(leader)),
                    leader_state: Some(LeaderState::Staging),
                    ownership: Some(ownership),
                    ..Default::default()
                });
            }
            env.create_physical_table_metadata(table_info, region_routes)
                .await;
        }
        let mut persistent_ctx = new_persistent_context();
        persistent_ctx.region_ids = vec![switched, unswitched, staging, dropped];
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let mut context_factory = env.context_factory();
        context_factory.region_failure_detector_controller =
            Arc::new(RegionFailureDetectorControl::new(tx));
        let mut procedure = RegionMigrationProcedure::new(persistent_ctx, context_factory, vec![]);

        procedure
            .rollback_inner(&new_procedure_context())
            .await
            .unwrap();

        // The target's detectors are replaced by the source's, except for `switched`, which stays
        // monitored on the target.
        let target = [switched, unswitched, staging, dropped].map(|region_id| (2, region_id));
        let source = [unswitched, staging, dropped].map(|region_id| (1, region_id));
        assert_matches!(rx.try_recv(), Ok(Event::DeregisterFailureDetectors(r)) if r == target);
        assert_matches!(rx.try_recv(), Ok(Event::RegisterFailureDetectors(r)) if r == source);
        assert_matches!(rx.try_recv(), Ok(Event::ResetFailureDetectors(r)) if r == [(2, switched)]);
        assert!(rx.try_recv().is_err());
        let storage = env
            .table_metadata_manager()
            .table_route_manager()
            .table_route_storage();
        let table_route = storage.get(unswitched.table_id()).await.unwrap().unwrap();
        let region_routes = table_route.region_routes().unwrap();
        let region_route = &region_routes[0];
        assert_eq!(region_routes[1].leader_state, Some(LeaderState::Staging));
        assert_eq!(region_routes[1].ownership, Some(ownership));
        assert_eq!(region_route.leader_state, None);
        assert_eq!(
            region_route.ownership,
            Some(RegionOwnership {
                owner_term: ownership.owner_term + 1,
                ..ownership
            })
        );
        let switched_route = storage.get(switched.table_id()).await.unwrap().unwrap();
        assert_eq!(
            switched_route.region_routes().unwrap()[0].ownership,
            Some(ownership)
        );

        // The rollback finds no mark.
        procedure
            .rollback_inner(&new_procedure_context())
            .await
            .unwrap();
        assert_eq!(
            storage.get(unswitched.table_id()).await.unwrap().unwrap(),
            table_route
        );
    }

    #[tokio::test]
    async fn test_rollback_drops_candidate_registration_before_route_write() {
        let env = TestingEnv::new();
        let persistent_ctx = new_persistent_context();
        let rollback = CandidateRollback::new(&env, &persistent_ctx).await;
        let mut procedure =
            RegionMigrationProcedure::new(persistent_ctx, rollback.context_factory, vec![]);
        procedure
            .context
            .volatile_ctx
            .opening_region_guards
            .push(rollback.guard);

        procedure
            .rollback_inner(&new_procedure_context())
            .await
            .unwrap();

        assert_registration_dropped_before_route_write(&rollback.keeper_empty_at_txn);
    }

    #[test]
    fn test_lock_key() {
        let persistent_context = new_persistent_context();
        let expected_keys = persistent_context.lock_key();

        let env = TestingEnv::new();
        let context = env.context_factory();

        let procedure = RegionMigrationProcedure::new(persistent_context, context, vec![]);

        let key = procedure.lock_key();
        let keys = key.keys_to_lock().cloned().collect::<Vec<_>>();

        for key in expected_keys {
            assert!(keys.contains(&key));
        }
    }

    #[test]
    fn test_data_serialization() {
        let persistent_context = new_persistent_context();

        let env = TestingEnv::new();
        let context = env.context_factory();

        let procedure = RegionMigrationProcedure::new(persistent_context, context, vec![]);

        let serialized = procedure.dump().unwrap();
        let expected = r#"{"persistent_ctx":{"catalog_and_schema":[["greptime","public"]],"from_peer":{"id":1,"addr":""},"to_peer":{"id":2,"addr":""},"region_ids":[4398046511105],"timeout":"10s","trigger_reason":"Unknown"},"state":{"region_migration_state":"RegionMigrationStart"}}"#;
        assert_eq!(expected, serialized);
    }

    #[test]
    fn test_event_hook_uses_current_persistent_context() {
        let env = TestingEnv::new();
        let procedure =
            RegionMigrationProcedure::new(new_persistent_context(), env.context_factory(), vec![]);
        let state = common_procedure::ProcedureState::Running;
        let triggers = [
            common_procedure::EventTrigger::Recovered,
            common_procedure::EventTrigger::Retrying {
                phase: common_procedure::RetryPhase::Execute,
                attempt: 1,
            },
            common_procedure::EventTrigger::RollingBack,
            common_procedure::EventTrigger::Succeeded,
            common_procedure::EventTrigger::Failed,
            common_procedure::EventTrigger::Poisoned,
        ];

        for trigger in triggers {
            let event = procedure
                .event(&EventContext {
                    procedure_id: common_procedure::ProcedureId::random(),
                    lifecycle_state: &state,
                    trigger,
                    event_type_filter: Arc::new(common_event_recorder::EventTypeFilter::All),
                    event_context: None,
                })
                .unwrap();
            assert_eq!(event.event_type(), "region_migration");
            assert_eq!(event.extra_rows().unwrap().len(), 1);
        }
    }

    #[test]
    fn test_backward_compatibility() {
        let persistent_ctx = PersistentContext {
            #[allow(deprecated)]
            catalog: Some("greptime".into()),
            #[allow(deprecated)]
            schema: Some("public".into()),
            catalog_and_schema: vec![],
            from_peer: Peer::empty(1),
            to_peer: Peer::empty(2),
            region_ids: vec![RegionId::new(1024, 1)],
            timeout: Duration::from_secs(10),
            trigger_reason: RegionMigrationTriggerReason::Unknown,
        };
        // NOTES: Changes it will break backward compatibility.
        let serialized = r#"{"catalog":"greptime","schema":"public","from_peer":{"id":1,"addr":""},"to_peer":{"id":2,"addr":""},"region_id":4398046511105}"#;
        let deserialized: PersistentContext = serde_json::from_str(serialized).unwrap();

        assert_eq!(persistent_ctx, deserialized);
    }

    #[test]
    fn test_legacy_trigger_reason_survives_recovery_and_repersistence() {
        let serialized = r#"{"persistent_ctx":{"catalog":"greptime","schema":"public","from_peer":{"id":1,"addr":""},"to_peer":{"id":2,"addr":""},"region_id":4398046511105,"trigger_reason":"Failover"},"state":{"region_migration_state":"RegionMigrationStart"}}"#;
        let env = TestingEnv::new();
        let procedure = RegionMigrationProcedure::from_json(
            serialized,
            env.context_factory(),
            RegionMigrationProcedureTracker::default(),
        )
        .unwrap();
        assert_eq!(
            procedure.context.persistent_ctx.trigger_reason,
            RegionMigrationTriggerReason::Failover
        );
        let repersisted = procedure.dump().unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&repersisted).unwrap()["persistent_ctx"]["trigger_reason"],
            "Failover"
        );

        let recovered = RegionMigrationProcedure::from_json(
            &repersisted,
            env.context_factory(),
            RegionMigrationProcedureTracker::default(),
        )
        .unwrap();
        assert_eq!(
            recovered.context.trigger_reason(None),
            RegionMigrationTriggerReason::Failover
        );
        let event_context = PersistentEventContext::new(TriggerReason::AutoRebalance);
        assert_eq!(
            recovered.context.trigger_reason(Some(&event_context)),
            RegionMigrationTriggerReason::AutoRebalance
        );

        let state = common_procedure::ProcedureState::Running;
        let event = recovered
            .event(&EventContext {
                procedure_id: common_procedure::ProcedureId::random(),
                lifecycle_state: &state,
                trigger: common_procedure::EventTrigger::Recovered,
                event_type_filter: Arc::new(common_event_recorder::EventTypeFilter::All),
                event_context: None,
            })
            .unwrap();
        assert_eq!(
            event.extra_rows().unwrap()[0].values[3].value_data,
            Some(api::v1::value::ValueData::StringValue(
                "Failover".to_string()
            ))
        );
    }

    #[test]
    fn test_migration_reason_uses_event_context() {
        let env = TestingEnv::new();
        let context = env.context_factory().new_context(new_persistent_context());
        let event_context = PersistentEventContext::new(TriggerReason::RegionFailover);

        assert_eq!(
            context.trigger_reason(Some(&event_context)),
            RegionMigrationTriggerReason::Failover
        );

        let procedure =
            RegionMigrationProcedure::new(new_persistent_context(), env.context_factory(), vec![]);
        let state = common_procedure::ProcedureState::Running;
        let event = procedure
            .event(&EventContext {
                procedure_id: common_procedure::ProcedureId::random(),
                lifecycle_state: &state,
                trigger: common_procedure::EventTrigger::Submitted,
                event_type_filter: Arc::new(common_event_recorder::EventTypeFilter::All),
                event_context: Some(&event_context),
            })
            .unwrap();
        assert_eq!(
            event.extra_rows().unwrap()[0].values[3].value_data,
            Some(api::v1::value::ValueData::StringValue(
                "Failover".to_string()
            ))
        );
    }

    /// Returns the procedure recovered from the dump of a migration that was persisted at
    /// [OpenCandidateRegion].
    pub(crate) fn recover_procedure(
        env: &TestingEnv,
        persistent_ctx: PersistentContext,
    ) -> RegionMigrationProcedure {
        let persisted = RegionMigrationProcedure::new_inner(
            Box::new(OpenCandidateRegion),
            persistent_ctx,
            env.context_factory(),
            vec![],
        )
        .dump()
        .unwrap();
        RegionMigrationProcedure::from_json(&persisted, env.context_factory(), env.tracker())
            .unwrap()
    }

    #[tokio::test]
    async fn test_recovered_procedure_ends_if_regions_migrated() {
        let mut env = TestingEnv::new();
        let persistent_ctx = new_persistent_context();
        let region_id = persistent_ctx.region_ids[0];
        // The procedure stopped after it switched the route to the target.
        let region_routes = vec![RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(persistent_ctx.to_peer.clone()),
            ..Default::default()
        }];
        env.create_physical_table_metadata(new_test_table_info(1024), region_routes)
            .await;
        let mut frontend_rx = env.frontend_receiver().await;
        let (datanode_tx, mut datanode_rx) = tokio::sync::mpsc::channel(1);
        env.mailbox_context()
            .insert_heartbeat_response_receiver(Channel::Datanode(2), datanode_tx)
            .await;

        let mut procedure = recover_procedure(&env, persistent_ctx);
        assert!(env.tracker().contains(region_id));
        let status = procedure
            .execute(&TestingEnv::procedure_context())
            .await
            .unwrap();

        assert!(status.is_done());
        assert_table_cache_invalidated(&mut frontend_rx, &[1024]);
        // The target receives the broadcast and is not instructed again.
        assert_table_cache_invalidated(&mut datanode_rx, &[1024]);
        assert!(datanode_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_recovered_procedure_rolls_back_if_leader_moved() {
        // The procedure stopped after it downgraded the leaders, then the leader of `moved`
        // changed to neither the source nor the target. The other region keeps the downgrading
        // mark, on the source or, in a state the route switch does not produce, on the target.
        for downgraded_leader in [1, 2] {
            let mut env = TestingEnv::new();
            let mut persistent_ctx = new_persistent_context();
            persistent_ctx.region_ids = env.create_batch_with_moved_leader(downgraded_leader).await;
            let mut rx = env.frontend_receiver().await;

            let mut procedure = recover_procedure(&env, persistent_ctx);
            let ctx = TestingEnv::procedure_context();
            let status = procedure.execute(&ctx).await.unwrap();
            assert!(!status.is_done());
            let err = procedure.execute(&ctx).await.unwrap_err();
            assert!(!err.is_retry_later());
            while rx.try_recv().is_ok() {}
            procedure.rollback(&ctx).await.unwrap();
            // The routes no longer carry the marks that clients may have cached.
            assert_table_cache_invalidated(&mut rx, &[1024]);

            let table_route = env
                .table_metadata_manager()
                .table_route_manager()
                .table_route_storage()
                .get(1024)
                .await
                .unwrap()
                .unwrap();
            for region_route in table_route.region_routes().unwrap() {
                assert_eq!(region_route.leader_state, None);
            }
        }
    }

    #[tokio::test]
    async fn test_recovered_procedure_ignores_persisted_state() {
        let env = TestingEnv::new();
        let persisted = RegionMigrationProcedure::new_inner(
            Box::new(OpenCandidateRegion),
            new_persistent_context(),
            env.context_factory(),
            vec![],
        )
        .dump()
        .unwrap();
        // A state this version cannot parse.
        let unknown_state = persisted.replace("OpenCandidateRegion", "UnknownState");
        assert_ne!(unknown_state, persisted);

        let procedure = RegionMigrationProcedure::from_json(
            &unknown_state,
            env.context_factory(),
            env.tracker(),
        )
        .unwrap();

        assert!(procedure.state.as_any().is::<RegionMigrationStart>());
    }

    /// The kind of an instruction and the owner terms it carries.
    type SentOwnerTerms = (&'static str, BTreeMap<RegionId, Option<u64>>);

    /// Returns the owner terms of `instruction` if a migration sends them in its kind.
    fn sent_owner_terms(instruction: Instruction) -> Option<SentOwnerTerms> {
        let (kind, owner_terms) = match instruction {
            Instruction::OpenRegions(regions) => (
                "open",
                regions
                    .iter()
                    .map(|region| (region.region_ident.get_region_id(), region.owner_term))
                    .collect(),
            ),
            Instruction::DowngradeRegions(regions) => (
                "downgrade",
                regions
                    .iter()
                    .map(|region| (region.region_id, region.owner_term))
                    .collect(),
            ),
            Instruction::UpgradeRegions(regions) => (
                "upgrade",
                regions
                    .iter()
                    .map(|region| (region.region_id, region.owner_term))
                    .collect(),
            ),
            Instruction::CloseRegions(regions) => (
                "close",
                regions
                    .iter()
                    .map(|region| (region.region_ident.get_region_id(), region.owner_term))
                    .collect(),
            ),
            _ => return None,
        };
        Some((kind, owner_terms))
    }

    /// Migrates a batch of two regions with different terms from peer 1 to peer 2, and stops after
    /// the downgrade instruction. Then `retry` creates the next procedure, which finds the routes
    /// downgrading and runs to the end.
    async fn migrate_twice_and_check_owner_terms(
        retry: impl FnOnce(&TestingEnv, RegionMigrationProcedure) -> RegionMigrationProcedure,
    ) {
        let mut env = TestingEnv::new();
        let region_ids = [RegionId::new(1024, 1), RegionId::new(1025, 1)];
        // The clock is behind both terms, so each new term exceeds the last one by 1.
        let first_terms = [1 << 60, 1 << 61];
        for (region_id, owner_term) in region_ids.into_iter().zip(first_terms) {
            let table_id = region_id.table_id();
            env.create_physical_table_metadata(
                new_test_table_info_with_name(table_id, &format!("table_{table_id}")),
                vec![RegionRoute {
                    region: Region::new_test(region_id),
                    leader_peer: Some(Peer::empty(1)),
                    ownership: Some(RegionOwnership {
                        owner_term,
                        leader_start_term: 5,
                    }),
                    ..Default::default()
                }],
            )
            .await;
        }
        let expected = |kind, issued| {
            let terms = first_terms.map(|term| Some(term + issued));
            (kind, region_ids.into_iter().zip(terms).collect())
        };

        let sent = Arc::new(Mutex::new(Vec::new()));
        for datanode_id in [1, 2, 3] {
            let (tx, mut rx) = tokio::sync::mpsc::channel(8);
            let mailbox_ctx = env.mailbox_context();
            mailbox_ctx
                .insert_heartbeat_response_receiver(Channel::Datanode(datanode_id), tx)
                .await;
            let mailbox = mailbox_ctx.mailbox().clone();
            let sent = sent.clone();
            common_runtime::spawn_global(async move {
                while let Some(Ok(response)) = rx.recv().await {
                    let message = response.mailbox_message.unwrap();
                    let instruction = HeartbeatMailbox::json_instruction(&message).unwrap();
                    sent.lock().unwrap().extend(sent_owner_terms(instruction));
                    if let Some(reply) = mock_instruction_reply(&message) {
                        mailbox.on_recv(message.id, Ok(reply)).await.unwrap();
                    }
                }
            });
        }

        let mut persistent_ctx = new_persistent_context();
        persistent_ctx.region_ids = region_ids.to_vec();
        let mut procedure =
            RegionMigrationProcedure::new(persistent_ctx, env.context_factory(), vec![]);
        let procedure_ctx = new_procedure_context();
        while !procedure.state.as_any().is::<UpgradeCandidateRegion>() {
            procedure.execute(&procedure_ctx).await.unwrap();
        }
        assert_eq!(
            std::mem::take(&mut *sent.lock().unwrap()),
            vec![expected("open", 0), expected("downgrade", 1)]
        );

        let mut procedure = retry(&env, procedure);
        let to_peer = procedure.context.persistent_ctx.to_peer.clone();
        while !procedure.execute(&procedure_ctx).await.unwrap().is_done() {}
        assert_eq!(
            *sent.lock().unwrap(),
            vec![
                expected("open", 1),
                expected("downgrade", 2),
                expected("upgrade", 2),
                expected("close", 2),
            ]
        );
        for (region_id, first_term) in region_ids.into_iter().zip(first_terms) {
            let table_route = env
                .table_metadata_manager()
                .table_route_manager()
                .table_route_storage()
                .get(region_id.table_id())
                .await
                .unwrap()
                .unwrap();
            let region_route = &table_route.region_routes().unwrap()[0];
            assert_eq!(region_route.leader_peer, Some(to_peer.clone()));
            assert_eq!(
                region_route.ownership,
                Some(RegionOwnership {
                    owner_term: first_term + 2,
                    leader_start_term: first_term + 2,
                })
            );
        }
    }

    #[tokio::test]
    async fn test_recovered_procedure_sends_owner_terms_it_issues_again() {
        migrate_twice_and_check_owner_terms(|env, procedure| {
            let persisted = procedure.dump().unwrap();
            drop(procedure);
            RegionMigrationProcedure::from_json(&persisted, env.context_factory(), env.tracker())
                .unwrap()
        })
        .await;
    }

    #[tokio::test]
    async fn test_migration_of_downgrading_leader_sends_its_own_owner_terms() {
        migrate_twice_and_check_owner_terms(|env, procedure| {
            let mut persistent_ctx = procedure.context.persistent_ctx();
            persistent_ctx.to_peer = Peer::empty(3);
            RegionMigrationProcedure::new(persistent_ctx, env.context_factory(), vec![])
        })
        .await;
    }

    #[tokio::test]
    async fn test_broadcast_invalidate_table_cache() {
        let mut env = TestingEnv::new();
        let persistent_context = test_util::new_persistent_context(1, 2, RegionId::new(1024, 1));
        let ctx = env.context_factory().new_context(persistent_context);
        let mailbox_ctx = env.mailbox_context();

        // No receivers.
        ctx.invalidate_table_cache().await.unwrap();

        let (tx, mut rx) = tokio::sync::mpsc::channel(1);

        mailbox_ctx
            .insert_heartbeat_response_receiver(Channel::Frontend(1), tx)
            .await;

        ctx.invalidate_table_cache().await.unwrap();

        let resp = rx.recv().await.unwrap().unwrap();
        let msg = resp.mailbox_message.unwrap();

        let instruction = HeartbeatMailbox::json_instruction(&msg).unwrap();
        assert_eq!(
            instruction,
            Instruction::InvalidateCaches(vec![CacheIdent::TableId(1024)])
        );
    }

    fn procedure_flow_steps(from_peer_id: u64, to_peer_id: u64) -> Vec<Step> {
        vec![
            // MigrationStart
            Step::next(
                "Should be the open candidate region",
                None,
                Assertion::simple(assert_open_candidate_region, assert_need_persist),
            ),
            // OpenCandidateRegion
            Step::next(
                "Should be the flush leader region",
                Some(mock_datanode_reply(
                    to_peer_id,
                    Arc::new(|id| Ok(new_open_region_reply(id, true, None))),
                )),
                Assertion::simple(assert_flush_leader_region, assert_no_persist),
            ),
            // Flush Leader Region
            Step::next(
                "Should be the flush leader region",
                Some(mock_datanode_reply(
                    from_peer_id,
                    Arc::new(move |id| {
                        Ok(new_flush_region_reply_for_region(
                            id,
                            RegionId::new(1024, 1),
                            true,
                            None,
                        ))
                    }),
                )),
                Assertion::simple(assert_update_metadata_downgrade, assert_no_persist),
            ),
            // UpdateMetadata::Downgrade
            Step::next(
                "Should be the downgrade leader region",
                None,
                Assertion::simple(assert_downgrade_leader_region, assert_no_persist),
            ),
            // Downgrade Candidate
            Step::next(
                "Should be the upgrade candidate region",
                Some(mock_datanode_reply(
                    from_peer_id,
                    Arc::new(|id| Ok(new_downgrade_region_reply(id, None, true, None))),
                )),
                Assertion::simple(assert_upgrade_candidate_region, assert_no_persist),
            ),
            // Upgrade Candidate
            Step::next(
                "Should be the update metadata for upgrading",
                Some(mock_datanode_reply(
                    to_peer_id,
                    Arc::new(|id| Ok(new_upgrade_region_reply(id, true, true, None))),
                )),
                Assertion::simple(assert_update_metadata_upgrade, assert_no_persist),
            ),
            // UpdateMetadata::Upgrade
            Step::next(
                "Should be the close downgraded region",
                None,
                Assertion::simple(assert_close_downgraded_region, assert_no_persist),
            ),
            // CloseDowngradedRegion
            Step::next(
                "Should be the region migration end",
                None,
                Assertion::simple(assert_region_migration_end, assert_done),
            ),
            // RegionMigrationEnd
            Step::next(
                "Should be the region migration end again",
                None,
                Assertion::simple(assert_region_migration_end, assert_done),
            ),
        ]
    }

    #[tokio::test]
    async fn test_procedure_flow() {
        common_telemetry::init_default_ut_logging();

        let persistent_context = test_util::new_persistent_context(1, 2, RegionId::new(1024, 1));
        let state = Box::new(RegionMigrationStart);

        // The table metadata.
        let from_peer_id = persistent_context.from_peer.id;
        let to_peer_id = persistent_context.to_peer.id;
        let from_peer = persistent_context.from_peer.clone();
        let region_id = persistent_context.region_ids[0];
        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(from_peer),
            follower_peers: vec![],
            ..Default::default()
        }];

        let suite = ProcedureMigrationTestSuite::new(persistent_context, state);
        suite.init_table_metadata(table_info, region_routes).await;

        let steps = procedure_flow_steps(from_peer_id, to_peer_id);
        let timer = Instant::now();

        // Run the table tests.
        let runner = ProcedureMigrationSuiteRunner::new(suite)
            .steps(steps)
            .run_once()
            .await;

        let region_lease = default_distributed_time_constants().region_lease.as_secs();

        // Ensure it didn't run into the slow path.
        assert!(timer.elapsed().as_secs() < region_lease / 2);

        runner.suite.verify_table_metadata().await;
    }

    #[tokio::test]
    async fn test_procedure_flow_open_candidate_region_retryable_error() {
        common_telemetry::init_default_ut_logging();

        let persistent_context = test_util::new_persistent_context(1, 2, RegionId::new(1024, 1));
        let state = Box::new(RegionMigrationStart);

        // The table metadata.
        let to_peer_id = persistent_context.to_peer.id;
        let from_peer = persistent_context.from_peer.clone();
        let region_id = persistent_context.region_ids[0];
        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(from_peer),
            follower_peers: vec![],
            ..Default::default()
        }];

        let suite = ProcedureMigrationTestSuite::new(persistent_context, state);
        suite.init_table_metadata(table_info, region_routes).await;

        let steps = vec![
            // Migration Start
            Step::next(
                "Should be the open candidate region",
                None,
                Assertion::simple(assert_open_candidate_region, assert_need_persist),
            ),
            // OpenCandidateRegion
            Step::next(
                "Should be throwing a non-retry error",
                Some(mock_datanode_reply(
                    to_peer_id,
                    Arc::new(|id| error::MailboxTimeoutSnafu { id }.fail()),
                )),
                Assertion::error(|error| assert!(error.is_retryable())),
            ),
            // OpenCandidateRegion
            Step::next(
                "Should be throwing a non-retry error again",
                Some(mock_datanode_reply(
                    to_peer_id,
                    Arc::new(|id| error::MailboxTimeoutSnafu { id }.fail()),
                )),
                Assertion::error(|error| assert!(error.is_retryable())),
            ),
        ];

        let setup_to_latest_persisted_state = Step::setup(
            "Sets state to UpdateMetadata::Downgrade",
            merge_before_test_fn(vec![
                setup_state(Arc::new(|| Box::new(OpenCandidateRegion))),
                Arc::new(reset_volatile_ctx),
            ]),
        );

        let steps = [
            steps.clone(),
            // Mocks the volatile ctx lost(i.g., Meta leader restarts).
            vec![setup_to_latest_persisted_state.clone()],
            steps.clone()[1..].to_vec(),
            vec![setup_to_latest_persisted_state],
            steps.clone()[1..].to_vec(),
        ]
        .concat();

        // Run the table tests.
        let runner = ProcedureMigrationSuiteRunner::new(suite)
            .steps(steps.clone())
            .run_once()
            .await;

        let table_routes_version = runner
            .env()
            .table_metadata_manager()
            .table_route_manager()
            .table_route_storage()
            .get(region_id.table_id())
            .await
            .unwrap()
            .unwrap()
            .version();
        // Should be unchanged.
        assert_eq!(table_routes_version.unwrap(), 0);
    }

    #[tokio::test]
    async fn test_procedure_flow_upgrade_candidate_with_retry_and_failed() {
        common_telemetry::init_default_ut_logging();

        let persistent_context = test_util::new_persistent_context(1, 2, RegionId::new(1024, 1));
        let state = Box::new(RegionMigrationStart);

        // The table metadata.
        let from_peer_id = persistent_context.from_peer.id;
        let to_peer_id = persistent_context.to_peer.id;
        let from_peer = persistent_context.from_peer.clone();
        let region_id = persistent_context.region_ids[0];
        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(from_peer),
            follower_peers: vec![],
            ..Default::default()
        }];

        let suite = ProcedureMigrationTestSuite::new(persistent_context, state);
        suite.init_table_metadata(table_info, region_routes).await;

        let steps = vec![
            // MigrationStart
            Step::next(
                "Should be the open candidate region",
                None,
                Assertion::simple(assert_open_candidate_region, assert_need_persist),
            ),
            // OpenCandidateRegion
            Step::next(
                "Should be the flush leader region",
                Some(mock_datanode_reply(
                    to_peer_id,
                    Arc::new(|id| Ok(new_open_region_reply(id, true, None))),
                )),
                Assertion::simple(assert_flush_leader_region, assert_no_persist),
            ),
            // Flush Leader Region
            Step::next(
                "Should be the flush leader region",
                Some(mock_datanode_reply(
                    from_peer_id,
                    Arc::new(move |id| {
                        Ok(new_flush_region_reply_for_region(
                            id,
                            RegionId::new(1024, 1),
                            true,
                            None,
                        ))
                    }),
                )),
                Assertion::simple(assert_update_metadata_downgrade, assert_no_persist),
            ),
            // UpdateMetadata::Downgrade
            Step::next(
                "Should be the downgrade leader region",
                None,
                Assertion::simple(assert_downgrade_leader_region, assert_no_persist),
            ),
            // Downgrade Candidate
            Step::next(
                "Should be the upgrade candidate region",
                Some(mock_datanode_reply(
                    from_peer_id,
                    Arc::new(|id| Ok(new_downgrade_region_reply(id, None, true, None))),
                )),
                Assertion::simple(assert_upgrade_candidate_region, assert_no_persist),
            ),
            // Upgrade Candidate
            Step::next(
                "Should be the rollback metadata",
                Some(mock_datanode_reply(
                    to_peer_id,
                    Arc::new(|id| error::MailboxTimeoutSnafu { id }.fail()),
                )),
                Assertion::simple(assert_update_metadata_rollback, assert_no_persist),
            ),
            // UpdateMetadata::Rollback
            Step::next(
                "Should be the region migration abort",
                None,
                Assertion::simple(assert_region_migration_abort, assert_no_persist),
            ),
            // RegionMigrationAbort
            Step::next(
                "Should throw an error",
                None,
                Assertion::error(|error| {
                    assert!(!error.is_retryable());
                    assert_matches!(error, error::Error::MigrationAbort { .. });
                }),
            ),
        ];

        let setup_to_latest_persisted_state = Step::setup(
            "Sets state to OpenCandidateRegion",
            merge_before_test_fn(vec![
                setup_state(Arc::new(|| Box::new(OpenCandidateRegion))),
                Arc::new(reset_volatile_ctx),
            ]),
        );

        let steps = [
            steps.clone(),
            vec![setup_to_latest_persisted_state.clone()],
            steps.clone()[1..].to_vec(),
            vec![setup_to_latest_persisted_state],
            steps.clone()[1..].to_vec(),
        ]
        .concat();

        // Run the table tests.
        ProcedureMigrationSuiteRunner::new(suite)
            .steps(steps.clone())
            .run_once()
            .await;
    }

    #[tokio::test]
    async fn test_procedure_flow_upgrade_candidate_with_retry() {
        common_telemetry::init_default_ut_logging();

        let persistent_context = test_util::new_persistent_context(1, 2, RegionId::new(1024, 1));
        let state = Box::new(RegionMigrationStart);

        // The table metadata.
        let to_peer_id = persistent_context.to_peer.id;
        let from_peer_id = persistent_context.from_peer.id;
        let from_peer = persistent_context.from_peer.clone();
        let region_id = persistent_context.region_ids[0];
        let table_info = new_test_table_info(1024);
        let region_routes = vec![RegionRoute {
            region: Region::new_test(region_id),
            leader_peer: Some(from_peer),
            follower_peers: vec![],
            ..Default::default()
        }];

        let suite = ProcedureMigrationTestSuite::new(persistent_context, state);
        suite.init_table_metadata(table_info, region_routes).await;

        let steps = vec![
            // Migration Start
            Step::next(
                "Should be the open candidate region",
                None,
                Assertion::simple(assert_open_candidate_region, assert_need_persist),
            ),
            // OpenCandidateRegion
            Step::next(
                "Should be throwing a retryable error",
                Some(mock_datanode_reply(
                    to_peer_id,
                    Arc::new(|id| {
                        Ok(new_open_region_reply(
                            id,
                            false,
                            Some("mock retryable open region error".to_string()),
                        ))
                    }),
                )),
                Assertion::error(|error| assert!(error.is_retryable(), "err: {error:?}")),
            ),
            // OpenCandidateRegion
            Step::next(
                "Should be the update metadata for downgrading",
                Some(mock_datanode_reply(
                    to_peer_id,
                    Arc::new(|id| Ok(new_open_region_reply(id, true, None))),
                )),
                Assertion::simple(assert_flush_leader_region, assert_no_persist),
            ),
            // Flush Leader Region
            Step::next(
                "Should be the flush leader region",
                Some(mock_datanode_reply(
                    from_peer_id,
                    Arc::new(move |id| {
                        Ok(new_flush_region_reply_for_region(id, region_id, true, None))
                    }),
                )),
                Assertion::simple(assert_update_metadata_downgrade, assert_no_persist),
            ),
            // UpdateMetadata::Downgrade
            Step::next(
                "Should be the downgrade leader region",
                None,
                Assertion::simple(assert_downgrade_leader_region, assert_no_persist),
            ),
            // Downgrade Leader
            Step::next(
                "Should be the upgrade candidate region",
                Some(mock_datanode_reply(
                    from_peer_id,
                    merge_mailbox_messages(vec![
                        Arc::new(|id| error::MailboxTimeoutSnafu { id }.fail()),
                        Arc::new(|id| Ok(new_downgrade_region_reply(id, None, true, None))),
                    ]),
                )),
                Assertion::simple(assert_upgrade_candidate_region, assert_no_persist),
            ),
            // Upgrade Candidate
            Step::next(
                "Should be the update metadata for upgrading",
                Some(mock_datanode_reply(
                    to_peer_id,
                    merge_mailbox_messages(vec![
                        Arc::new(|id| error::MailboxTimeoutSnafu { id }.fail()),
                        Arc::new(|id| Ok(new_upgrade_region_reply(id, true, true, None))),
                    ]),
                )),
                Assertion::simple(assert_update_metadata_upgrade, assert_no_persist),
            ),
            // UpdateMetadata::Upgrade
            Step::next(
                "Should be the close downgraded region",
                None,
                Assertion::simple(assert_close_downgraded_region, assert_no_persist),
            ),
            // CloseDowngradedRegion
            Step::next(
                "Should be the region migration end",
                None,
                Assertion::simple(assert_region_migration_end, assert_done),
            ),
            // RegionMigrationEnd
            Step::next(
                "Should be the region migration end again",
                None,
                Assertion::simple(assert_region_migration_end, assert_done),
            ),
            // RegionMigrationStart
            Step::setup(
                "Sets state to RegionMigrationStart",
                merge_before_test_fn(vec![
                    setup_state(Arc::new(|| Box::new(RegionMigrationStart))),
                    Arc::new(reset_volatile_ctx),
                ]),
            ),
            // RegionMigrationEnd
            // Note: We can't run this test multiple times;
            // the `peer_id`'s `DatanodeTable` will be removed after first-time migration success.
            Step::next(
                "Should be the region migration end(has been migrated)",
                None,
                Assertion::simple(assert_region_migration_end, assert_done),
            ),
        ];

        let steps = [steps.clone()].concat();
        let timer = Instant::now();

        // Run the table tests.
        let runner = ProcedureMigrationSuiteRunner::new(suite)
            .steps(steps.clone())
            .run_once()
            .await;

        let region_lease = default_distributed_time_constants().region_lease.as_secs();
        // Ensure it didn't run into the slow path.
        assert!(timer.elapsed().as_secs() < region_lease);
        runner.suite.verify_table_metadata().await;
    }
}
