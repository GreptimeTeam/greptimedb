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

//! Mito region.

pub mod catchup;
pub mod opener;
pub mod options;
pub mod utils;
pub(crate) mod version;

use std::cell::OnceCell;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use common_base::hash::partition_expr_version;
use common_meta::key::SchemaMetadataManagerRef;
use common_recordbatch::adapter::RegionQueryStatCounters;
use common_recordbatch::filter::MetadataFilter;
use common_telemetry::{error, info, warn};
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use crossbeam_utils::atomic::AtomicCell;
use datafusion_common::ScalarValue;
use futures::stream::{BoxStream, StreamExt};
use partition::expr::PartitionExpr;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::ManifestVersion;
use store_api::codec::PrimaryKeyEncoding;
use store_api::compaction_progress::CompactionProgressEntry;
use store_api::logstore::provider::Provider;
use store_api::metadata::RegionMetadataRef;
use store_api::metrics::{REGION_QUERY_CPU_TIME, REGION_QUERY_SCANNED_BYTES};
use store_api::region_engine::{
    RegionManifestInfo, RegionRole, RegionStatistic, SettableRegionRoleState,
};
use store_api::region_info::RegionInfoEntry;
use store_api::region_request::{PathType, StagingPartitionDirective};
use store_api::sst_entry::{self, ManifestSstEntry};
use store_api::storage::{FileId, RegionId, SequenceNumber};
use tokio::sync::RwLockWriteGuard;
use tokio_util::sync::CancellationToken;
pub use utils::*;

use crate::access_layer::AccessLayerRef;
use crate::compaction::CompactionStateRef;
use crate::compaction::progress::{self, ProgressPolicy, ProgressSummary};
use crate::engine::region_hook::{PendingManifestHook, RegionHookRef};
use crate::error::{
    CatchupAbandonedSnafu, CompactionCancelledSnafu, EndStagingSnafu, Error,
    FlushableRegionStateSnafu, InvalidPartitionExprSnafu, InvalidRequestSnafu, JoinSnafu,
    PartitionExprVersionMismatchSnafu, RegionBusySnafu, RegionLeaseExpiredSnafu,
    RegionLeaseNotReceivedSnafu, RegionNotFoundSnafu, RegionStateSnafu, RegionStoppedSnafu,
    RegionTruncatedSnafu, Result, SeriesIndexMergeExpiredSnafu,
    SeriesIndexPublicationRejectedSnafu, UnexpectedSnafu, UpdateManifestSnafu,
};
use crate::lease::{Deadline, NodeLease, lease_nanos};
use crate::manifest::action::{
    PendingTail, RegionChange, RegionEdit, RegionManifest, RegionMetaAction, RegionMetaActionList,
    RegionTruncate, TruncateKind,
};
use crate::manifest::manager::RegionManifestManager;
use crate::memtable::MemtableId;
use crate::memtable::version::MemtableVersion;
use crate::metrics::compaction_progress::RegionCompactionProgressMetric;
use crate::metrics::manifest_size::RegionManifestSizeMetric;
use crate::region::options::RegionOptions;
use crate::region::version::{ProgressChange, VersionControlRef, VersionRef};
use crate::request::{OnFailure, OptionOutputTx};
use crate::sst::file::{FileHandle, FileMeta, FileMetaRef, FileTimeRange, RegionFileId, overlaps};
use crate::sst::file_metadata::FileMetadataInternerRef;
use crate::sst::file_purger::FilePurgerRef;
use crate::sst::location::index_file_path;
use crate::sst::version::{SstStatistics, SstVersion};
use crate::time_provider::TimeProviderRef;

/// This is the approximate factor to estimate the size of wal.
const ESTIMATED_WAL_FACTOR: f32 = 0.42825;

/// Region status include region id, memtable usage, sst usage, wal usage and manifest usage.
#[derive(Debug)]
pub struct RegionUsage {
    pub region_id: RegionId,
    pub wal_usage: u64,
    pub sst_usage: u64,
    pub manifest_usage: u64,
}

impl RegionUsage {
    pub fn disk_usage(&self) -> u64 {
        self.wal_usage + self.sst_usage + self.manifest_usage
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegionLeaderState {
    /// The region is opened and is writable.
    Writable,
    /// The region is in staging mode - writable but no checkpoint/compaction/flush.
    Staging,
    /// The region is entering staging mode. - write requests will be stalled.
    EnteringStaging,
    /// The region is committing its staged edits in `end_staging`. Writes stall until
    /// `StagingEnded` has the worker handle them, after the region leaves this state. `set_role`
    /// ignores role changes, since `leave_ending_staging` works out the next state from the
    /// commit result, a downgrade begun meanwhile and the Leader lease. Graceful role changes
    /// wait for the manifest lock, which `end_staging` holds until the region leaves.
    EndingStaging,
    /// The region is altering.
    Altering,
    /// The region is dropping.
    Dropping,
    /// The region is truncating.
    Truncating,
    /// The region is handling a region edit.
    Editing,
    /// The region is stepping down.
    Downgrading,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegionRoleState {
    Leader(RegionLeaderState),
    Follower,
}

impl RegionRoleState {
    /// Returns whether local compaction can publish a manifest edit.
    fn can_publish_compaction(self) -> bool {
        matches!(
            self,
            Self::Leader(
                RegionLeaderState::Writable
                    | RegionLeaderState::Editing
                    | RegionLeaderState::Downgrading
            )
        )
    }

    /// Remote publication revalidates the captured schema and inputs under the manifest lock.
    fn can_publish_remote_compaction(self) -> bool {
        self.can_publish_compaction() || self == Self::Leader(RegionLeaderState::Altering)
    }

    /// Returns whether a region in this state can replay pending tails: a leader that is
    /// Writable, Altering or Editing. A region with pending tails cannot enter staging; a
    /// downgrading one is leaving.
    pub(crate) fn can_replay_tails(self) -> bool {
        matches!(
            self,
            RegionRoleState::Leader(
                RegionLeaderState::Writable
                    | RegionLeaderState::Altering
                    | RegionLeaderState::Editing
            )
        )
    }

    /// Converts the region role state to leader state if it is a leader state.
    pub fn into_leader_state(self) -> Option<RegionLeaderState> {
        match self {
            RegionRoleState::Leader(leader_state) => Some(leader_state),
            RegionRoleState::Follower => None,
        }
    }

    /// Returns whether a region in this state is admitted to flush.
    pub(crate) fn is_flushable(self) -> bool {
        matches!(
            self,
            Self::Leader(RegionLeaderState::Writable)
                | Self::Leader(RegionLeaderState::Staging)
                | Self::Leader(RegionLeaderState::Downgrading)
        )
    }

    /// Returns whether the region is staging or ending staging. A staged edit belongs to the
    /// session too, which only [MitoRegion::in_staging_session] can tell.
    pub(crate) fn in_staging_session(self) -> bool {
        self == Self::Leader(RegionLeaderState::Staging)
            || self == Self::Leader(RegionLeaderState::EndingStaging)
    }

    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            RegionRoleState::Follower => "Follower",
            RegionRoleState::Leader(RegionLeaderState::Writable) => "Leader(Writable)",
            RegionRoleState::Leader(RegionLeaderState::Staging) => "Leader(Staging)",
            RegionRoleState::Leader(RegionLeaderState::EnteringStaging) => {
                "Leader(EnteringStaging)"
            }
            RegionRoleState::Leader(RegionLeaderState::EndingStaging) => "Leader(EndingStaging)",
            RegionRoleState::Leader(RegionLeaderState::Altering) => "Leader(Altering)",
            RegionRoleState::Leader(RegionLeaderState::Dropping) => "Leader(Dropping)",
            RegionRoleState::Leader(RegionLeaderState::Truncating) => "Leader(Truncating)",
            RegionRoleState::Leader(RegionLeaderState::Editing) => "Leader(Editing)",
            RegionRoleState::Leader(RegionLeaderState::Downgrading) => "Leader(Downgrading)",
        }
    }
}

/// The atomic runtime state of a region, including the kind of edit in progress.
///
/// The kind is stored with the role state so checks cannot observe an `Editing`
/// transition while missing whether its edit targets staging. Keeping this a
/// `#[repr(u8)]` enum lets `AtomicCell` update it with a lock-free atomic operation.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ManifestState {
    Follower,
    Writable,
    Staging,
    EnteringStaging,
    EndingStaging,
    Altering,
    Dropping,
    Truncating,
    Downgrading,
    EditingOrdinary,
    EditingStaged,
}

impl ManifestState {
    fn new(role: RegionRoleState) -> Self {
        match role {
            RegionRoleState::Follower => Self::Follower,
            RegionRoleState::Leader(RegionLeaderState::Writable) => Self::Writable,
            RegionRoleState::Leader(RegionLeaderState::Staging) => Self::Staging,
            RegionRoleState::Leader(RegionLeaderState::EnteringStaging) => Self::EnteringStaging,
            RegionRoleState::Leader(RegionLeaderState::EndingStaging) => Self::EndingStaging,
            RegionRoleState::Leader(RegionLeaderState::Altering) => Self::Altering,
            RegionRoleState::Leader(RegionLeaderState::Dropping) => Self::Dropping,
            RegionRoleState::Leader(RegionLeaderState::Truncating) => Self::Truncating,
            RegionRoleState::Leader(RegionLeaderState::Downgrading) => Self::Downgrading,
            RegionRoleState::Leader(RegionLeaderState::Editing) => Self::EditingOrdinary,
        }
    }

    fn role(self) -> RegionRoleState {
        match self {
            Self::Follower => RegionRoleState::Follower,
            Self::Writable => RegionRoleState::Leader(RegionLeaderState::Writable),
            Self::Staging => RegionRoleState::Leader(RegionLeaderState::Staging),
            Self::EnteringStaging => RegionRoleState::Leader(RegionLeaderState::EnteringStaging),
            Self::EndingStaging => RegionRoleState::Leader(RegionLeaderState::EndingStaging),
            Self::Altering => RegionRoleState::Leader(RegionLeaderState::Altering),
            Self::Dropping => RegionRoleState::Leader(RegionLeaderState::Dropping),
            Self::Truncating => RegionRoleState::Leader(RegionLeaderState::Truncating),
            Self::Downgrading => RegionRoleState::Leader(RegionLeaderState::Downgrading),
            Self::EditingOrdinary | Self::EditingStaged => {
                RegionRoleState::Leader(RegionLeaderState::Editing)
            }
        }
    }

    /// Returns whether the region is staging or ending staging. A staged edit belongs to the
    /// session too.
    fn in_staging_session(self) -> bool {
        self.role().in_staging_session() || self == Self::EditingStaged
    }

    /// Series-index work changes only index files, so it may run while a normal edit is in
    /// progress. Staged edits publish to another manifest and must reject it.
    fn can_run_series_index_maintenance(self) -> bool {
        matches!(self, Self::Writable | Self::EditingOrdinary)
    }
}

/// What [ManifestContext::set_role] does to a region in a given state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RoleTransition {
    To(RegionRoleState),
    /// The region already has the role, or the operation in progress keeps it.
    Keep,
    /// The state cannot take the role; logged as a warning.
    Refuse,
}

/// The role transition table of [ManifestContext::set_role].
fn next_state(current: RegionRoleState, role: RegionRole) -> RoleTransition {
    match role {
        RegionRole::Follower => match current {
            RegionRoleState::Follower => RoleTransition::Keep,
            // `leave_ending_staging` picks the next state from the commit result, the Leader
            // lease and a downgrade begun meanwhile.
            RegionRoleState::Leader(RegionLeaderState::EndingStaging) => RoleTransition::Refuse,
            RegionRoleState::Leader(
                RegionLeaderState::Writable
                | RegionLeaderState::Staging
                | RegionLeaderState::EnteringStaging
                | RegionLeaderState::Altering
                | RegionLeaderState::Dropping
                | RegionLeaderState::Truncating
                | RegionLeaderState::Editing
                | RegionLeaderState::Downgrading,
            ) => RoleTransition::To(RegionRoleState::Follower),
        },
        RegionRole::Leader => match current {
            RegionRoleState::Follower
            | RegionRoleState::Leader(
                RegionLeaderState::Staging | RegionLeaderState::Downgrading,
            ) => RoleTransition::To(RegionRoleState::Leader(RegionLeaderState::Writable)),
            RegionRoleState::Leader(
                RegionLeaderState::Writable
                | RegionLeaderState::EnteringStaging
                | RegionLeaderState::EndingStaging
                | RegionLeaderState::Altering
                | RegionLeaderState::Dropping
                | RegionLeaderState::Truncating
                | RegionLeaderState::Editing,
            ) => RoleTransition::Keep,
        },
        RegionRole::DowngradingLeader => match current {
            RegionRoleState::Leader(RegionLeaderState::Writable | RegionLeaderState::Staging) => {
                RoleTransition::To(RegionRoleState::Leader(RegionLeaderState::Downgrading))
            }
            RegionRoleState::Leader(RegionLeaderState::Downgrading) => RoleTransition::Keep,
            RegionRoleState::Follower
            | RegionRoleState::Leader(
                RegionLeaderState::EnteringStaging
                | RegionLeaderState::EndingStaging
                | RegionLeaderState::Altering
                | RegionLeaderState::Dropping
                | RegionLeaderState::Truncating
                | RegionLeaderState::Editing,
            ) => RoleTransition::Refuse,
        },
        // Staging is entered only through its own workflow.
        RegionRole::StagingLeader => RoleTransition::Keep,
    }
}

/// Metadata and runtime status of a region.
///
/// Writing and reading a region follow a single-writer-multi-reader rule:
/// - Only the region worker thread this region belongs to can modify the metadata.
/// - Multiple reader threads are allowed to read a specific `version` of a region.
#[derive(Debug)]
pub struct MitoRegion {
    /// Id of this region.
    ///
    /// Accessing region id from the version control is inconvenient so
    /// we also store it here.
    pub(crate) region_id: RegionId,
    /// Live compaction state shared with readers without routing through the worker.
    pub(crate) compaction_state: CompactionStateRef,

    /// Version controller for this region.
    ///
    /// We MUST update the version control inside the write lock of the region manifest manager.
    pub(crate) version_control: VersionControlRef,
    /// SSTs accessor for this region.
    pub(crate) access_layer: AccessLayerRef,
    /// Context to maintain manifest for this region.
    pub(crate) manifest_ctx: ManifestContextRef,
    /// SST file purger.
    pub(crate) file_purger: FilePurgerRef,
    /// Resolves options the region inherits from its database.
    schema_resolver: SchemaOptionsResolver,
    /// The provider of log store.
    pub(crate) provider: Provider,
    /// Last flush time in millis.
    last_flush_millis: AtomicI64,
    /// Last schedule compaction time in millis.
    last_schedule_compaction_millis: AtomicI64,
    /// Provider to get current time.
    time_provider: TimeProviderRef,
    /// The topic's latest entry id since the region's last flushing.
    /// **Only used for remote WAL pruning.**
    ///
    /// The value will be updated to the latest offset of the topic
    /// if region receives a flush request or schedules a periodic flush task,
    /// no write is in flight and the region's memtables are empty or all its WAL entries are flushed.
    ///
    /// A replay of current region needs no WAL entries in range (flushed_entry_id, topic_latest_entry_id],
    /// which means these WAL entries maybe able to be pruned up to `topic_latest_entry_id`.
    pub(crate) topic_latest_entry_id: AtomicU64,
    /// Latest sampled storage usage for heartbeat reports.
    storage_stats: Mutex<StorageStatsSnapshot>,
    /// Latest sampled compaction progress of the SST layout.
    compaction_progress: Mutex<CompactionProgressCache>,
    /// Serializes layout computations of this region, across instance
    /// replacements and between the background refresh and inspection scans.
    progress_gate: Arc<tokio::sync::Mutex<()>>,
    /// Region stats.
    pub(crate) region_stats: RegionStats,
    /// manifest stats
    stats: ManifestStats,
}

/// Storage statistics from one region version. A concurrent flush cannot move
/// rows between the two halves of this sample.
#[derive(Debug, Default, Clone, Copy)]
struct RegionStorageStats {
    num_rows: u64,
    memtable_size: u64,
    wal_size: u64,
    sst_size: u64,
    sst_num: u64,
    index_size: u64,
    time_range: Option<FileTimeRange>,
}

impl RegionStorageStats {
    fn from_memtables(memtables: &MemtableVersion) -> Self {
        Self {
            num_rows: memtables.num_rows(),
            memtable_size: (memtables.mutable_usage() + memtables.immutables_usage()) as u64,
            wal_size: (memtables.decoded_bytes() as f32 * ESTIMATED_WAL_FACTOR) as u64,
            time_range: memtables.time_range(),
            ..Default::default()
        }
    }

    fn with_sst_stats(mut self, sst_stats: SstStatistics) -> Self {
        self.num_rows += sst_stats.num_rows;
        self.sst_size = sst_stats.sst_size;
        self.sst_num = sst_stats.num_files;
        self.index_size = sst_stats.index_size;
        self.time_range = match (self.time_range, sst_stats.time_range) {
            (Some((mem_min, mem_max)), Some((sst_min, sst_max))) => {
                Some((mem_min.min(sst_min), mem_max.max(sst_max)))
            }
            (range, None) | (None, range) => range,
        };
        self
    }
}

/// Latest heartbeat sample and the SST totals reusable by the next refresh.
#[derive(Debug, Default)]
struct StorageStatsSnapshot {
    /// Identifies the sampled files without retaining an obsolete file set.
    sst_version: Weak<SstVersion>,
    /// Statistics of the SST version above, excluding memtables.
    sst_stats: SstStatistics,
    /// Combined storage statistics reported by heartbeats.
    storage_stats: RegionStorageStats,
    /// A catchup can publish a newer memtable sample while a periodic scan is running.
    generation: u64,
}

impl StorageStatsSnapshot {
    fn new(version: &VersionRef, sst_stats: SstStatistics) -> Self {
        Self {
            sst_version: Arc::downgrade(&version.ssts),
            sst_stats,
            storage_stats: RegionStorageStats::from_memtables(&version.memtables)
                .with_sst_stats(sst_stats),
            generation: 0,
        }
    }

    fn cached_sst_stats(&self, version: &Arc<SstVersion>) -> Option<SstStatistics> {
        self.sst_version
            .ptr_eq(&Arc::downgrade(version))
            .then_some(self.sst_stats)
    }
}

/// Published layout progress and the state of its background refresh.
#[derive(Debug, Default)]
struct CompactionProgressCache {
    /// Latest published summary. Only aggregate counters are retained.
    snapshot: Option<ProgressSummary>,
    /// Latest requested layout generation.
    generation: u64,
    /// Generation of the published summary.
    published_generation: u64,
    /// Bumped when the rules that judge the layout change. A computation that
    /// started under an older epoch is discarded instead of published.
    epoch: u64,
    /// Whether a refresh is queued or running for this instance.
    scheduled: bool,
    /// Compaction plan deferring refreshes, with the instant the deferral began.
    deferred: Option<(u64, Instant)>,
    /// Whether this instance may publish the gauge.
    active: bool,
    /// Gauge guard of this instance, created on the first publish.
    metric: Option<RegionCompactionProgressMetric>,
}

impl CompactionProgressCache {
    /// Whether a compaction batch still defers refreshes.
    ///
    /// The bound guarantees that a missed batch-end notification cannot suppress
    /// progress forever.
    fn deferring(&self) -> bool {
        self.deferred
            .is_some_and(|(_, since)| since.elapsed() < MAX_PROGRESS_DEFERRAL)
    }

    /// Records one layout or policy change and reports whether a task must start.
    fn mark_changed(&mut self) -> bool {
        self.generation = self.generation.wrapping_add(1);
        if self.deferring() {
            return false;
        }
        self.deferred = None;
        if self.scheduled {
            false
        } else {
            self.scheduled = true;
            true
        }
    }

    /// Starts deferring refreshes for one compaction plan.
    fn start_deferral(&mut self, plan_id: u64) {
        if self.deferred.is_none() {
            self.deferred = Some((plan_id, Instant::now()));
        }
    }

    /// Ends the deferral of `plan_id`, and reports whether a merged refresh must start.
    fn finish_deferral(&mut self, plan_id: u64) -> bool {
        match self.deferred {
            Some((deferred_plan, _)) if deferred_plan != plan_id => false,
            _ => self.end_deferral(),
        }
    }

    /// Invalidates results computed under older rules.
    fn invalidate_policy(&mut self) {
        self.epoch = self.epoch.wrapping_add(1);
    }

    /// Publishes a converged summary and invalidates every older computation.
    fn reset(&mut self) -> ProgressSummary {
        self.generation = self.generation.wrapping_add(1);
        self.published_generation = self.generation;
        self.epoch = self.epoch.wrapping_add(1);
        let summary = ProgressSummary::converged();
        self.snapshot = Some(summary);
        summary
    }

    /// Ends a deferral and reports whether a merged refresh must start.
    fn end_deferral(&mut self) -> bool {
        self.deferred = None;
        if !self.scheduled && self.generation > self.published_generation {
            self.scheduled = true;
            true
        } else {
            false
        }
    }

    /// Applies one computed summary and reports whether more work waits.
    ///
    /// A summary computed under superseded rules is dropped. Otherwise a
    /// monotonic sample is published even while a newer layout waits, so
    /// continuous writes cannot starve the summary.
    fn install(
        &mut self,
        generation: u64,
        epoch: u64,
        computed: Option<ProgressSummary>,
    ) -> Option<ProgressSummary> {
        let epoch_current = self.epoch == epoch;
        let mut published = None;
        if let (Some(summary), true) = (computed, epoch_current) {
            if generation > self.published_generation {
                self.published_generation = generation;
                self.snapshot = Some(summary);
                published = Some(summary);
            }
        }
        // A failed round without a newer event must stop: retrying the same
        // generation would spin on a persistent error.
        let pending = self.generation > generation || !epoch_current;
        if !(pending && self.active) {
            self.scheduled = false;
        }
        published
    }
}

/// Runtime statistics of a region.
#[derive(Debug)]
pub(crate) struct RegionStats {
    /// The total bytes written to the region.
    pub(crate) written_bytes: Arc<AtomicU64>,
    /// Parquet bytes committed by flushes and direct ingestion since this region instance was opened.
    pub(crate) ingested_parquet_bytes: AtomicU64,
    /// The total query CPU time of the region in nanoseconds.
    pub(crate) query_cpu_time: Arc<AtomicU64>,
    /// The total scanned bytes of the region.
    pub(crate) query_scanned_bytes: Arc<AtomicU64>,
    /// Estimated size of the region's writes in flight. Only the region's worker writes it.
    pub(crate) inflight_write_bytes: AtomicUsize,
}

impl RegionStats {
    pub(crate) fn new() -> Self {
        Self {
            written_bytes: Arc::new(AtomicU64::new(0)),
            ingested_parquet_bytes: AtomicU64::new(0),
            query_cpu_time: Arc::new(AtomicU64::new(0)),
            query_scanned_bytes: Arc::new(AtomicU64::new(0)),
            inflight_write_bytes: AtomicUsize::new(0),
        }
    }

    pub(crate) fn inflight_write_bytes(&self) -> usize {
        self.inflight_write_bytes.load(Ordering::Acquire)
    }

    pub(crate) fn query_stat_counters(&self) -> RegionQueryStatCounters {
        RegionQueryStatCounters {
            query_cpu_time: self.query_cpu_time.clone(),
            query_scanned_bytes: self.query_scanned_bytes.clone(),
        }
    }
}

pub type MitoRegionRef = Arc<MitoRegion>;

/// Resolves the options a region inherits from its database.
///
/// The manager keeps no `Debug` representation that belongs in a region dump.
#[derive(Clone, Default)]
struct SchemaOptionsResolver(Option<SchemaMetadataManagerRef>);

impl std::fmt::Debug for SchemaOptionsResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SchemaOptionsResolver")
    }
}

impl SchemaOptionsResolver {
    fn new(manager: SchemaMetadataManagerRef) -> Self {
        Self(Some(manager))
    }
}

/// Longest a compaction plan may defer progress refreshes. A missed batch-end
/// notification falls back to the ordinary event-driven refresh.
const MAX_PROGRESS_DEFERRAL: Duration = Duration::from_secs(10);

/// Limits concurrent layout computations across all regions so a burst of
/// installs cannot occupy every compaction worker. A permit covers one round,
/// so a hot region cannot monopolize it.
static PROGRESS_REFRESH_LIMIT: LazyLock<tokio::sync::Semaphore> = LazyLock::new(|| {
    let permits = std::thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(1)
        .clamp(1, 4);
    tokio::sync::Semaphore::new(permits)
});

fn progress_refresh_limit() -> &'static tokio::sync::Semaphore {
    &PROGRESS_REFRESH_LIMIT
}

/// Computation gates of live regions, shared across instance replacements so a
/// reopened region never computes its layout concurrently with the old one.
static PROGRESS_GATES: LazyLock<Mutex<HashMap<RegionId, Weak<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn progress_gate(region_id: RegionId) -> Arc<tokio::sync::Mutex<()>> {
    let mut gates = PROGRESS_GATES
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    gates.retain(|_, gate| gate.strong_count() > 0);
    if let Some(gate) = gates.get(&region_id).and_then(Weak::upgrade) {
        return gate;
    }
    let gate = Arc::new(tokio::sync::Mutex::new(()));
    gates.insert(region_id, Arc::downgrade(&gate));
    gate
}

#[derive(Debug, Clone)]
pub(crate) struct StagingPartitionInfo {
    pub(crate) partition_directive: StagingPartitionDirective,
    pub(crate) partition_rule_version: u64,
}

impl StagingPartitionInfo {
    /// Returns the partition expression carried by the staging directive, if any.
    pub(crate) fn partition_expr(&self) -> Option<&str> {
        self.partition_directive.partition_expr()
    }

    /// Builds staging partition info from a directive and derives its version marker.
    pub(crate) fn from_partition_directive(partition_directive: StagingPartitionDirective) -> Self {
        let partition_rule_version = match &partition_directive {
            StagingPartitionDirective::UpdatePartitionExpr(expr) => {
                partition_expr_version(Some(expr))
            }
            StagingPartitionDirective::RejectAllWrites => 0,
        };
        Self {
            partition_directive,
            partition_rule_version,
        }
    }
}

/// Outcome of [MitoRegion::reenter_staging].
pub(crate) enum StagingReentry {
    /// The region stays staging with the same directive and a raised fence.
    Refreshed,
    /// The region stages another directive.
    Conflicts(Option<StagingPartitionInfo>),
    /// The region is not staging.
    NotStaging,
}

impl MitoRegion {
    /// Publishes the current size when this instance enters the live map.
    pub(crate) fn activate_region_manifest_size_metric(&self) {
        if let Some(metric) = self.stats.metric() {
            metric.activate(&self.stats.total_manifest_size);
        }
    }

    /// Injects a metric threshold for lifecycle tests without changing process env.
    #[cfg(test)]
    pub(crate) fn set_manifest_size_metric_threshold(&self, threshold: u64) {
        let metric = self.stats.metric().unwrap();
        metric.set_test_threshold(threshold);
        metric.publish(self.stats.total_manifest_size());
    }

    /// Revokes publication before removal or replacement of this instance.
    pub(crate) fn deactivate_region_manifest_size_metric(&self) {
        if let Some(metric) = self.stats.metric() {
            metric.deactivate();
        }
    }

    /// Grants gauge publication when this instance enters the live map.
    pub(crate) fn activate_region_compaction_progress_metric(&self) {
        let mut cache = self.lock_compaction_progress();
        cache.active = true;
        if let Some(metric) = &cache.metric {
            metric.activate();
        }
    }

    /// Revokes gauge publication before removal or replacement of this instance.
    pub(crate) fn deactivate_region_compaction_progress_metric(&self) {
        let mut cache = self.lock_compaction_progress();
        cache.active = false;
        cache.scheduled = false;
        cache.deferred = None;
        if let Some(metric) = cache.metric.take() {
            metric.deactivate();
        }
    }

    fn lock_compaction_progress(&self) -> std::sync::MutexGuard<'_, CompactionProgressCache> {
        self.compaction_progress
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    /// Whether this region takes part in the progress views.
    ///
    /// Metric engine metadata regions store region bookkeeping rows rather than
    /// samples, and inherit different options from their data region, so they
    /// stay out of every observation path.
    fn compaction_progress_enabled(&self) -> bool {
        self.path_type() != PathType::Metadata
    }

    /// Installs the hook that reacts to layout-changing version installs.
    ///
    /// A region is created before this hook exists, so the caller installs it
    /// once the shared instance is available.
    pub(crate) fn install_compaction_progress_hook(self: &Arc<Self>) {
        let region = Arc::downgrade(self);
        let _ = self
            .version_control
            .set_install_hook(Arc::new(move |change| {
                if let Some(region) = region.upgrade() {
                    region.on_compaction_progress_change(change);
                }
            }));
    }

    /// Reacts to one version install.
    fn on_compaction_progress_change(self: &Arc<Self>, change: ProgressChange) {
        match change {
            ProgressChange::Reset => self.reset_compaction_progress(),
            ProgressChange::Layout => self.schedule_compaction_progress_refresh(),
            // The removed files already left the layout, so an older sample
            // must not be published; the next one is computed from scratch.
            ProgressChange::Invalidate => {
                self.lock_compaction_progress().invalidate_policy();
                self.schedule_compaction_progress_refresh()
            }
            ProgressChange::Policy => {
                self.lock_compaction_progress().invalidate_policy();
                self.schedule_compaction_progress_refresh()
            }
        }
    }

    /// Publishes a converged summary without computing anything.
    ///
    /// Used when the layout is known to be empty, so a truncate or a drop does
    /// not need a background scan.
    fn reset_compaction_progress(self: &Arc<Self>) {
        if !self.compaction_progress_enabled() {
            return;
        }
        let mut cache = self.lock_compaction_progress();
        let summary = cache.reset();
        Self::publish_summary_locked(&mut cache, self.region_id, summary);
    }

    /// Marks the layout stale and schedules one background refresh.
    ///
    /// Only this call may schedule work: a change that lands while a task runs
    /// bumps the generation, and the running task computes once more before it
    /// exits. Nothing here blocks, so it is safe under a version or manifest
    /// lock.
    pub(crate) fn schedule_compaction_progress_refresh(self: &Arc<Self>) {
        if !self.compaction_progress_enabled() {
            return;
        }
        if self.lock_compaction_progress().mark_changed() {
            self.spawn_compaction_progress_task();
        }
    }

    /// Publishes a converged summary when the region holds no file.
    ///
    /// A freshly created region needs no background scan.
    pub(crate) fn resolve_empty_compaction_progress(self: &Arc<Self>) {
        if !self.compaction_progress_enabled() {
            return;
        }
        let version = self.version();
        let empty = version
            .ssts
            .levels()
            .iter()
            .all(|level| level.files().next().is_none())
            && version.ssts.series_indexes().is_empty();
        drop(version);
        if empty {
            self.reset_compaction_progress();
        } else {
            self.schedule_compaction_progress_refresh();
        }
    }

    /// Defers refreshes while one compaction plan installs its units.
    pub(crate) fn defer_compaction_progress(&self, plan_id: u64) {
        if self.compaction_progress_enabled() {
            self.lock_compaction_progress().start_deferral(plan_id);
        }
    }

    /// Ends the deferral of one compaction plan and schedules the merged
    /// refresh, if any is pending.
    pub(crate) fn finish_compaction_progress_batch(self: &Arc<Self>, plan_id: u64) {
        if !self.compaction_progress_enabled() {
            return;
        }
        if self.lock_compaction_progress().finish_deferral(plan_id) {
            self.spawn_compaction_progress_task();
        }
    }

    fn spawn_compaction_progress_task(self: &Arc<Self>) {
        if tokio::runtime::Handle::try_current().is_err() {
            // Without a runtime nothing can run in the background; the next
            // event retries.
            self.lock_compaction_progress().scheduled = false;
            return;
        }
        let region = Arc::downgrade(self);
        common_runtime::spawn_global(async move {
            loop {
                // Wait for a global permit while holding only a weak reference,
                // so a queued region can be dropped without waiting here.
                let permit = progress_refresh_limit().acquire().await.ok();
                let Some(region) = region.upgrade() else {
                    break;
                };
                let again = region.run_compaction_progress_round().await;
                drop(permit);
                if !again {
                    break;
                }
            }
        });
    }

    /// Runs one layout computation round and reports whether another waits.
    ///
    /// The gate guard moves into the blocking computation, so a cancelled
    /// inspection query cannot release it while the work still runs. The region
    /// version is dropped before the metadata lookup so no memtable is pinned
    /// across I/O.
    async fn run_compaction_progress_round(self: &Arc<Self>) -> bool {
        let (generation, epoch) = {
            let cache = self.lock_compaction_progress();
            (cache.generation, cache.epoch)
        };
        let gate = self.progress_gate.clone();
        let guard = gate.lock_owned().await;
        let version = self.version();
        let ssts = version.ssts.clone();
        let metadata = version.metadata.clone();
        let options = version.options.clone();
        let persisted_window = version.compaction_time_window;
        drop(version);

        let computed = match self
            .resolve_progress_policy(&options, persisted_window)
            .await
        {
            Ok(policy) => {
                let region_id = self.region_id;
                match common_runtime::spawn_blocking_compact(move || {
                    let _guard = guard;
                    progress::compute_summary(
                        &ssts,
                        &metadata,
                        &policy,
                        Timestamp::current_millis(),
                    )
                })
                .await
                {
                    Ok(Ok(summary)) => Some(summary),
                    Ok(Err(error)) => {
                        warn!(error; "Failed to compute compaction progress for region {}", region_id);
                        None
                    }
                    Err(error) => {
                        warn!(error; "Compaction progress task failed for region {}", region_id);
                        None
                    }
                }
            }
            Err(error) => {
                warn!(error; "Failed to resolve compaction options for region {}", self.region_id);
                None
            }
        };

        let mut cache = self.lock_compaction_progress();
        if let Some(summary) = cache.install(generation, epoch, computed) {
            Self::publish_summary_locked(&mut cache, self.region_id, summary);
        }
        // `install` clears the flag when nothing waits.
        cache.scheduled
    }

    /// Resolves the effective options, including the database they belong to.
    ///
    /// A failure is reported instead of silently substituting local defaults,
    /// so an unknown policy never looks like a converged region.
    async fn resolve_progress_policy(
        &self,
        raw_options: &RegionOptions,
        persisted_window: Option<Duration>,
    ) -> crate::error::Result<ProgressPolicy> {
        let raw_options = raw_options.clone();
        let Some(manager) = self.schema_resolver.0.as_ref() else {
            return Ok(ProgressPolicy::from_options(&raw_options, persisted_window));
        };
        let resolved =
            crate::compaction::find_dynamic_options(self.region_id, &raw_options, manager).await;
        let (compaction, ttl) = match resolved {
            Ok(resolved) => resolved,
            // A table outside the metadata cache has no database level options
            // to inherit, which is not an unknown policy. Any other failure is
            // reported so a wrong policy never looks converged.
            Err(crate::error::Error::GetSchemaMetadata { source, .. })
                if matches!(source, common_meta::error::Error::TableInfoNotFound { .. }) =>
            {
                return Ok(ProgressPolicy::from_options(&raw_options, persisted_window));
            }
            Err(error) => return Err(error),
        };
        Ok(ProgressPolicy {
            options: RegionOptions {
                compaction,
                ..raw_options
            },
            ttl,
            persisted_window,
        })
    }

    /// Returns the layout progress of every window for inspection.
    ///
    /// The scan shares the instance gate with the background refresh, so one
    /// region never computes its layout twice at the same time. The result is
    /// not written back to the published summary.
    pub(crate) async fn compaction_progress_entries(
        self: &Arc<Self>,
        node_id: Option<u64>,
    ) -> crate::error::Result<Vec<CompactionProgressEntry>> {
        if !self.compaction_progress_enabled() {
            return Ok(Vec::new());
        }
        let gate = self.progress_gate.clone();
        let guard = gate.lock_owned().await;
        let version = self.version();
        let ssts = version.ssts.clone();
        let metadata = version.metadata.clone();
        let options = version.options.clone();
        let persisted_window = version.compaction_time_window;
        drop(version);
        let policy = self
            .resolve_progress_policy(&options, persisted_window)
            .await?;
        let region_role = self.region_role().to_string();
        let region_id = self.region_id;
        common_runtime::spawn_blocking_compact(move || {
            let _guard = guard;
            progress::compute_entries(
                region_id,
                &ssts,
                &metadata,
                &policy,
                node_id,
                &region_role,
                Timestamp::current_millis(),
            )
        })
        .await
        .context(JoinSnafu)?
    }

    fn publish_summary_locked(
        cache: &mut CompactionProgressCache,
        region_id: RegionId,
        summary: ProgressSummary,
    ) {
        if !cache.active {
            return;
        }
        let metric = cache.metric.get_or_insert_with(|| {
            let metric = RegionCompactionProgressMetric::new(region_id);
            metric.activate();
            metric
        });
        metric.publish(
            summary.overall,
            summary.sample.progress(),
            summary.series_index(),
        );
    }

    /// Share of the region's bytes already in the converged layout.
    ///
    /// Reads the last published summary so a heartbeat never computes, and
    /// reports nothing until the first summary exists.
    fn compaction_progress_value(&self) -> Option<f64> {
        if !self.compaction_progress_enabled() {
            return None;
        }
        self.lock_compaction_progress()
            .snapshot
            .as_ref()
            .map(|summary| summary.overall)
    }

    fn remove_region_metrics(&self) {
        let region_id = self.region_id.as_u64().to_string();
        let labels = &[region_id.as_str()];
        let _ = REGION_QUERY_CPU_TIME.remove_label_values(labels);
        let _ = REGION_QUERY_SCANNED_BYTES.remove_label_values(labels);
    }

    /// Stops background managers for this region, fences off further promotions and cancels an
    /// in-flight metadata-path catchup replay (see [Self::replays_source_before_writable]).
    pub(crate) async fn stop(&self) {
        self.manifest_ctx.promotion_fence.lock().unwrap().stopped = true;
        self.manifest_ctx.stopped.cancel();
        self.manifest_ctx
            .manifest_manager
            .write()
            .await
            .stop()
            .await;

        info!(
            "Stopped region manifest manager, region_id: {}",
            self.region_id
        );
    }

    /// Returns current metadata of the region.
    pub fn metadata(&self) -> RegionMetadataRef {
        let version_data = self.version_control.current();
        version_data.version.metadata.clone()
    }

    /// Returns primary key encoding of the region.
    pub(crate) fn primary_key_encoding(&self) -> PrimaryKeyEncoding {
        let version_data = self.version_control.current();
        version_data.version.metadata.primary_key_encoding
    }

    /// Returns current version of the region.
    pub(crate) fn version(&self) -> VersionRef {
        let version_data = self.version_control.current();
        version_data.version
    }

    /// Installs an edit reported by a completed manifest publication. Callers
    /// must be outside the manifest lock.
    pub(crate) async fn apply_published_edit(
        &self,
        mut edit: RegionEdit,
        memtables_to_remove: &[MemtableId],
    ) {
        let ssts = self.version().ssts.clone();
        // A slot is keyed by bare `FileId`, but a handle names one physical object, so a
        // different creator under the same `FileId` is not a newer view of the current handle.
        let disagrees_with_visible = |file: &FileMetaRef| {
            ssts.levels()
                .iter()
                .filter_map(|level| level.files.get(&file.file_id))
                .any(|visible| {
                    visible.file_id() != file.file_id()
                        || visible.dedup_marker_trusted() != file.dedup_marker_trusted
                })
        };
        // An edit can publish while an earlier writer, or a notification of another object, is
        // still firing its manifest hook. Install what the manifest commits for the file ID
        // instead, under the manifest lock.
        let edits_series =
            !edit.series_indexes_to_add.is_empty() || !edit.series_indexes_to_remove.is_empty();
        let manifest_guard =
            if edits_series || edit.files_to_add.iter().any(&disagrees_with_visible) {
                Some(self.manifest_ctx.manifest_manager.read().await)
            } else {
                None
            };
        if let Some(manager) = &manifest_guard {
            let manifest = manager.manifest();
            edit.files_to_add.retain_mut(|file| {
                if !disagrees_with_visible(file) {
                    return true;
                }
                let Some(current) = manifest.files.get(&file.file_id) else {
                    return false;
                };
                if current.level != file.level {
                    return false;
                }
                *file = current.clone();
                true
            });
            // A delayed notification must not reinstall an index already retired
            // by a newer manifest edit.
            edit.series_indexes_to_add
                .retain(|index| manifest.series_indexes.get(&index.file_id) == Some(index));
            edit.series_indexes_to_remove
                .retain(|id| !manifest.series_indexes.contains_key(&id.file_id()));
        }
        self.version_control
            .apply_edit(Some(edit), memtables_to_remove, self.file_purger.clone());
    }

    /// Returns whether writes to this region should skip WAL.
    pub fn skip_wal(&self) -> bool {
        self.provider == Provider::Noop || self.version().options.skip_wal
    }

    /// Returns last flush timestamp in millis.
    pub(crate) fn last_flush_millis(&self) -> i64 {
        self.last_flush_millis.load(Ordering::Relaxed)
    }

    /// Update flush time to current time.
    pub(crate) fn update_flush_millis(&self) {
        let now = self.time_provider.current_time_millis();
        self.last_flush_millis.store(now, Ordering::Relaxed);
    }

    /// Returns last schedule compaction timestamp in millis.
    pub(crate) fn last_schedule_compaction_millis(&self) -> i64 {
        self.last_schedule_compaction_millis.load(Ordering::Relaxed)
    }

    /// Update schedule compaction time to current time.
    pub(crate) fn update_schedule_compaction_millis(&self) {
        let now = self.time_provider.current_time_millis();
        self.last_schedule_compaction_millis
            .store(now, Ordering::Relaxed);
    }

    /// Returns the table dir.
    pub(crate) fn table_dir(&self) -> &str {
        self.access_layer.table_dir()
    }

    /// Returns the path type of the region.
    pub(crate) fn path_type(&self) -> PathType {
        self.access_layer.path_type()
    }

    /// Returns whether a handover or takeover of the region replays the entries its source left
    /// unflushed before it makes the region writable, instead of recording them as a pending tail:
    /// the region is the metadata region of a metric engine table ([PathType::Metadata]), whose
    /// rows the metric engine loads once the catchup ends. A range of the source's WAL that cannot
    /// be read therefore blocks the catchup, which is retried, and `DiscardPendingTails` does not
    /// apply to it, as no tail is recorded.
    pub(crate) fn replays_source_before_writable(&self) -> bool {
        self.path_type() == PathType::Metadata
    }

    /// Returns whether the region is writable.
    pub(crate) fn is_writable(&self) -> bool {
        matches!(
            self.state(),
            RegionRoleState::Leader(RegionLeaderState::Writable)
                | RegionRoleState::Leader(RegionLeaderState::Staging)
        )
    }

    /// Returns whether the region is flushable.
    pub(crate) fn is_flushable(&self) -> bool {
        self.state().is_flushable()
    }

    /// Returns whether the region should abort index building.
    pub(crate) fn should_abort_index(&self) -> bool {
        let stored = self.manifest_ctx.state.load();
        let state = stored.role();
        stored.in_staging_session()
            || matches!(
                state,
                RegionRoleState::Follower
                    | RegionRoleState::Leader(RegionLeaderState::Dropping)
                    | RegionRoleState::Leader(RegionLeaderState::Truncating)
                    | RegionRoleState::Leader(RegionLeaderState::Downgrading)
            )
    }

    /// Returns whether the region is downgrading.
    pub(crate) fn is_downgrading(&self) -> bool {
        matches!(
            self.state(),
            RegionRoleState::Leader(RegionLeaderState::Downgrading)
        )
    }

    /// Returns whether the region is in staging mode.
    pub(crate) fn is_staging(&self) -> bool {
        self.state() == RegionRoleState::Leader(RegionLeaderState::Staging)
    }

    /// Identifies the staging session on this instance, even without a partition directive.
    pub(crate) fn staging_session(&self) -> Option<u64> {
        let fence = self.manifest_ctx.promotion_fence.lock().unwrap();
        (self.is_staging() && !fence.stopped).then_some(fence.staging_session)
    }

    /// Returns whether background flush triggers must skip the region: a staging region keeps
    /// its rows in the WAL until staging ends, and a region that awaits its Leader lease cannot
    /// commit a flush yet.
    pub(crate) fn defers_background_flush(&self) -> bool {
        self.is_staging() || self.manifest_ctx.awaits_leader_lease()
    }

    /// Returns whether a downgrade's flush has to write the region's memtable. It may skip the
    /// rows logged in this node's WAL only where the next leader's handover or takeover recovers
    /// them from this node's WAL, as the catchup of a conditionally published region that names
    /// its source does; a caller that wants the region flushed regardless, such as the metric
    /// engine for its metadata region, asks for a full flush instead.
    pub(crate) fn downgrade_needs_flush(&self) -> bool {
        !self.manifest_ctx.is_conditional_publication()
            || self.version().memtables.has_skip_wal_writes()
    }

    /// Returns whether the region is in a staging session: staging, ending staging, or in a
    /// staged edit.
    pub(crate) fn in_staging_session(&self) -> bool {
        self.manifest_ctx.state.load().in_staging_session()
    }

    /// Returns whether series-index maintenance may run or publish while the region is
    /// Writable or processing an ordinary (non-staging) edit.
    pub(crate) fn can_run_series_index_maintenance(&self) -> bool {
        self.manifest_ctx
            .state
            .load()
            .can_run_series_index_maintenance()
    }

    /// Returns whether the region is entering staging mode.
    pub(crate) fn is_enter_staging(&self) -> bool {
        self.state() == RegionRoleState::Leader(RegionLeaderState::EnteringStaging)
    }

    /// Returns whether the region is truncating.
    pub(crate) fn is_truncating(&self) -> bool {
        self.state() == RegionRoleState::Leader(RegionLeaderState::Truncating)
    }

    /// Returns whether the region can replay pending tails (see
    /// [RegionRoleState::can_replay_tails]).
    pub(crate) fn can_replay_tails(&self) -> bool {
        self.state().can_replay_tails()
    }

    pub fn region_id(&self) -> RegionId {
        self.region_id
    }

    pub fn find_committed_sequence(&self) -> SequenceNumber {
        self.version_control.committed_sequence()
    }

    /// Returns the latest sequence that has already been persisted into SSTs.
    ///
    /// Incremental memtable-only reads must use a cursor greater than or equal to
    /// this boundary; older cursors are stale because the corresponding updates may
    /// already have been flushed out of memtables.
    pub fn flushed_sequence(&self) -> SequenceNumber {
        self.version_control.current().version.flushed_sequence
    }

    /// Returns whether the region is readonly.
    pub fn is_follower(&self) -> bool {
        self.manifest_ctx.current_state() == RegionRoleState::Follower
    }

    /// Returns the state of the region.
    pub(crate) fn state(&self) -> RegionRoleState {
        self.manifest_ctx.current_state()
    }

    /// Sets the region role state. Returns the state this call replaced, None if it left the
    /// state unchanged.
    pub(crate) fn set_role(&self, next_role: RegionRole) -> Option<RegionRoleState> {
        self.manifest_ctx.set_role(next_role, self.region_id)
    }

    pub(crate) fn region_role(&self) -> RegionRole {
        match self.state() {
            RegionRoleState::Follower => RegionRole::Follower,
            state if state.in_staging_session() => RegionRole::StagingLeader,
            RegionRoleState::Leader(RegionLeaderState::Downgrading) => {
                RegionRole::DowngradingLeader
            }
            RegionRoleState::Leader(_) => RegionRole::Leader,
        }
    }

    /// Returns whether the region is a leader that no longer awaits its Leader lease, see
    /// [ManifestContext::is_confirmed_leader].
    pub(crate) fn is_confirmed_leader(&self) -> bool {
        self.manifest_ctx.is_confirmed_leader()
    }

    /// Sets the altering state.
    /// You should call this method in the worker loop.
    pub(crate) fn set_altering(&self) -> Result<()> {
        self.compare_exchange_state(
            RegionLeaderState::Writable,
            RegionRoleState::Leader(RegionLeaderState::Altering),
        )
    }

    /// Sets the dropping state.
    /// You should call this method in the worker loop.
    pub(crate) fn set_dropping(&self, expect: RegionLeaderState) -> Result<()> {
        self.compare_exchange_state(expect, RegionRoleState::Leader(RegionLeaderState::Dropping))
    }

    /// Sets the truncating state.
    /// You should call this method in the worker loop.
    pub(crate) fn set_truncating(&self) -> Result<()> {
        self.compare_exchange_state(
            RegionLeaderState::Writable,
            RegionRoleState::Leader(RegionLeaderState::Truncating),
        )
    }

    /// Sets the editing state. An edit expected from [RegionLeaderState::Staging]
    /// publishes into staging; all other edits publish into the normal manifest.
    /// You should call this method in the worker loop.
    pub(crate) fn set_editing(&self, expect: RegionLeaderState) -> Result<()> {
        self.manifest_ctx.set_editing(expect, self.region_id)
    }

    /// Sets the staging state.
    ///
    /// You should call this method in the worker loop.
    /// Transitions from Writable to Staging state.
    /// Cleans any existing staging manifests before entering staging mode.
    pub(crate) async fn set_staging(
        &self,
        manager: &mut RwLockWriteGuard<'_, RegionManifestManager>,
    ) -> Result<()> {
        manager.clear_staging_manifest_and_dir().await?;

        let mut fence = self.manifest_ctx.promotion_fence.lock().unwrap();
        self.compare_exchange_state(
            RegionLeaderState::Writable,
            RegionRoleState::Leader(RegionLeaderState::Staging),
        )?;
        fence.staging_session += 1;
        Ok(())
    }

    /// Sets the entering staging state. A Leader lease from a heartbeat sent before this point
    /// may have been granted before the route marked the region staging, so it no longer ends
    /// staging, see [ManifestContext::promote_unless_downgrade_started_after].
    pub(crate) fn set_entering_staging(&self) -> Result<()> {
        self.compare_exchange_state(
            RegionLeaderState::Writable,
            RegionRoleState::Leader(RegionLeaderState::EnteringStaging),
        )?;
        // A Leader lease keeps EnteringStaging, so raising the fence after the switch still
        // precedes the Staging state.
        let mut fence = self.manifest_ctx.promotion_fence.lock().unwrap();
        fence.staging_started_at = Instant::now();
        fence.staging_session += 1;
        Ok(())
    }

    /// Raises the fence of [Self::set_entering_staging] again for an EnterStaging repeated on a
    /// staging region with the same directive: a Leader lease granted before the repeated request
    /// marked the route staging must not end the session.
    pub(crate) fn reenter_staging(
        &self,
        partition_directive: &StagingPartitionDirective,
    ) -> StagingReentry {
        // A Leader lease ends staging and clears the staging info under this lock.
        let mut fence = self.manifest_ctx.promotion_fence.lock().unwrap();
        if !self.is_staging() {
            return StagingReentry::NotStaging;
        }
        let info = self.manifest_ctx.staging_partition_info();
        if info.as_ref().map(|info| &info.partition_directive) != Some(partition_directive) {
            return StagingReentry::Conflicts(info);
        }
        fence.staging_started_at = Instant::now();
        fence.staging_session += 1;
        StagingReentry::Refreshed
    }

    /// Exits the staging state back to writable.
    ///
    /// You should call this method in the worker loop.
    /// Transitions from Staging to Writable state.
    pub fn exit_staging(&self) -> Result<()> {
        self.manifest_ctx.exit_staging(
            self.region_id,
            RegionRoleState::Leader(RegionLeaderState::Writable),
        )
    }

    /// Leaves staging without committing it, abandoning a staged edit in progress.
    ///
    /// You should call this method in the worker loop, which is what restores the state of an
    /// edit, and only when [Self::in_staging_session] holds.
    pub(crate) fn abort_staging(&self) {
        let aborted = self
            .manifest_ctx
            .state
            .fetch_update(|state| {
                matches!(
                    state.role(),
                    RegionRoleState::Leader(
                        RegionLeaderState::Staging | RegionLeaderState::Editing
                    )
                )
                .then_some(ManifestState::new(RegionRoleState::Leader(
                    RegionLeaderState::Writable,
                )))
            })
            .is_ok();
        if aborted {
            self.manifest_ctx.clear_staging_partition_info();
        }
    }

    /// Sets the region role state gracefully. This acquires the manifest write lock, and releases
    /// it while a change to follower or downgrading leader waits for the pending checkpoint.
    /// Returns false, having changed nothing, for a change to follower or downgrading leader that
    /// `abandoned` reports under the lock, because nobody waits for its reply any more.
    ///
    /// Ending staging awaits `drain_stalled_writes` (see [Self::end_staging]); other changes
    /// drop it.
    pub(crate) async fn set_role_state_gracefully(
        &self,
        state: SettableRegionRoleState,
        drain_stalled_writes: impl Future<Output = ()>,
        abandoned: impl FnOnce() -> bool,
    ) -> Result<bool> {
        let mut manager: RwLockWriteGuard<'_, RegionManifestManager> =
            self.manifest_ctx.manifest_manager.write().await;
        let downgrade = state.is_downgrade();
        // Another writer advanced the manifest of a region waiting for a reload, so a migration
        // from its last entry id could skip the rows still in its memtable.
        if downgrade && self.manifest_ctx.is_reload_pending() {
            return RegionBusySnafu {
                region_id: self.region_id,
            }
            .fail();
        }
        // A rollback may have made the region writable again since its caller gave up.
        if downgrade && abandoned() {
            return Ok(false);
        }
        let current_state = self.state();
        let mut wait_for_checkpoint = false;

        let hook_payload: Option<PendingManifestHook> = match state {
            SettableRegionRoleState::Leader => {
                // Exit staging mode and return to normal writable leader
                // Only allowed from staging state
                match current_state {
                    RegionRoleState::Leader(RegionLeaderState::Staging) => {
                        info!("Exiting staging mode for region {}", self.region_id);
                        let pending = self.end_staging(manager, drain_stalled_writes).await?;
                        manager = self.manifest_ctx.manifest_manager.write().await;
                        pending
                    }
                    RegionRoleState::Leader(RegionLeaderState::Writable) => {
                        // Already in desired state - no-op
                        info!("Region {} already in normal leader mode", self.region_id);
                        None
                    }
                    _ => {
                        // Only staging -> leader transition is allowed
                        return Err(RegionStateSnafu {
                            region_id: self.region_id,
                            state: current_state,
                            expect: RegionRoleState::Leader(RegionLeaderState::Staging),
                        }
                        .build());
                    }
                }
            }

            SettableRegionRoleState::StagingLeader => {
                // Enter staging mode from normal writable leader
                // Only allowed from writable leader state
                match current_state {
                    RegionRoleState::Leader(RegionLeaderState::Writable) => {
                        self.version().ensure_no_pending_tails()?;
                        info!("Entering staging mode for region {}", self.region_id);
                        self.set_staging(&mut manager).await?;
                    }
                    RegionRoleState::Leader(RegionLeaderState::Staging) => {
                        // Already in desired state - no-op
                        info!("Region {} already in staging mode", self.region_id);
                    }
                    _ => {
                        return Err(RegionStateSnafu {
                            region_id: self.region_id,
                            state: current_state,
                            expect: RegionRoleState::Leader(RegionLeaderState::Writable),
                        }
                        .build());
                    }
                }
                None
            }

            SettableRegionRoleState::Follower => {
                // Make this region a follower
                match current_state {
                    RegionRoleState::Leader(RegionLeaderState::Staging) => {
                        info!(
                            "Exiting staging and demoting region {} to follower",
                            self.region_id
                        );
                        self.exit_staging()?;
                        self.set_role(RegionRole::Follower);
                        wait_for_checkpoint = true;
                    }
                    RegionRoleState::Leader(_) => {
                        info!("Demoting region {} from leader to follower", self.region_id);
                        self.set_role(RegionRole::Follower);
                        wait_for_checkpoint = true;
                    }
                    RegionRoleState::Follower => {
                        // Already in desired state. The change that made it a follower may
                        // still wait for the checkpoint.
                        info!("Region {} already in follower mode", self.region_id);
                        wait_for_checkpoint = true;
                    }
                }
                None
            }

            SettableRegionRoleState::DowngradingLeader => {
                // downgrade this region to downgrading leader
                match current_state {
                    RegionRoleState::Leader(RegionLeaderState::Staging) => {
                        info!(
                            "Exiting staging and entering downgrade for region {}",
                            self.region_id
                        );
                        self.exit_staging()?;
                        self.set_role(RegionRole::DowngradingLeader);
                        wait_for_checkpoint = true;
                    }
                    RegionRoleState::Leader(RegionLeaderState::Writable) => {
                        info!("Starting downgrade for region {}", self.region_id);
                        self.set_role(RegionRole::DowngradingLeader);
                        wait_for_checkpoint = true;
                    }
                    RegionRoleState::Leader(RegionLeaderState::Downgrading) => {
                        // Already in desired state - no-op
                        info!("Region {} already in downgrading mode", self.region_id);
                        wait_for_checkpoint = true;
                    }
                    RegionRoleState::Follower => {
                        warn!(
                            "Cannot start downgrade for region {} from state {:?}",
                            self.region_id, current_state
                        );
                        wait_for_checkpoint = true;
                    }
                    RegionRoleState::Leader(_) => {
                        // The region may become writable again when the
                        // current operation, such as an ALTER, finishes. Fail
                        // with a retryable error instead of reporting a
                        // downgrade that does not fence writes.
                        return Err(RegionStateSnafu {
                            region_id: self.region_id,
                            state: current_state,
                            expect: RegionRoleState::Leader(RegionLeaderState::Writable),
                        }
                        .build());
                    }
                }
                None
            }
        };

        // The checkpoint task is taken under the lock after the state change, so every commit
        // that could start a checkpoint has registered it: a follower's commit starts none, and a
        // commit of a downgrading leader starts no checkpoint. The wait holds no lock, so the
        // worker and other users of the manifest are not blocked while the checkpoint finishes.
        if wait_for_checkpoint {
            let checkpoint_done = manager.pending_checkpoint_completion();
            drop(manager);
            checkpoint_done.await;
            manager = self.manifest_ctx.manifest_manager.write().await;
        }

        // Hack(zhongzc): If we have just become leader (writable), persist any backfilled metadata.
        let backfill_hook_payload = self.persist_backfilled_metadata_locked(&mut manager).await;

        drop(manager);

        // Merge both payloads so consumers see the complete set of actions in
        // one notification. The lock is released, so it's safe to fire.
        let merged = match (hook_payload, backfill_hook_payload) {
            (Some(staging), Some(backfill)) => Some(staging.merge(backfill)),
            (Some(payload), None) => Some(payload),
            (None, Some(payload)) => Some(payload),
            (None, None) => None,
        };

        if let Some(pending) = merged {
            pending.fire().await;
        }

        Ok(true)
    }

    /// Persists the metadata backfilled when the region was opened if the manifest lacks it.
    /// A catchup cannot do it for a region that [awaits its Leader
    /// lease](ManifestContext::awaits_leader_lease), so the worker does once the region is a
    /// writable leader with its lease. Returns false if it found the region not a writable
    /// leader with its Leader lease, so it could not tell whether the metadata needs persisting.
    pub(crate) async fn persist_backfilled_metadata(&self) -> bool {
        let mut manager = self.manifest_ctx.manifest_manager.write().await;
        if !self.may_finish_deferred_lease_work() {
            return false;
        }
        // Checked once: a change the worker starts now cannot commit before the lock is dropped.
        let pending = self.commit_backfilled_metadata_locked(&mut manager).await;
        // The hook may read the manifest.
        drop(manager);
        if let Some(pending) = pending {
            pending.fire().await;
        }
        true
    }

    /// Returns whether the region is a writable leader with its Leader lease, which may run the
    /// work due once it is one.
    pub(crate) fn may_finish_deferred_lease_work(&self) -> bool {
        self.state() == RegionRoleState::Leader(RegionLeaderState::Writable)
            && !self.manifest_ctx.awaits_leader_lease()
    }

    /// Persists the backfilled metadata of a writable leader that may commit, under the
    /// caller's manifest lock. Returns the hook to fire after the lock is dropped.
    async fn persist_backfilled_metadata_locked(
        &self,
        manager: &mut RwLockWriteGuard<'_, RegionManifestManager>,
    ) -> Option<PendingManifestHook> {
        if !self.may_finish_deferred_lease_work() {
            return None;
        }
        self.commit_backfilled_metadata_locked(manager).await
    }

    /// Commits the backfilled metadata if the manifest lacks it, under the caller's manifest lock,
    /// without checking the state. Returns the hook to fire after the lock is dropped.
    async fn commit_backfilled_metadata_locked(
        &self,
        manager: &mut RwLockWriteGuard<'_, RegionManifestManager>,
    ) -> Option<PendingManifestHook> {
        // Persist backfilled metadata if manifest is missing fields (e.g., partition_expr).
        // Only the metadata and the format are kept, so the memtables of the version are not
        // pinned across the write below.
        let (current_meta, sst_format) = {
            let current_version = self.version();
            (
                current_version.metadata.clone(),
                current_version.options.sst_format.unwrap_or_default(),
            )
        };
        if manager.manifest().metadata.partition_expr.is_some()
            || current_meta.partition_expr.is_none()
        {
            return None;
        }
        let action = RegionMetaAction::Change(RegionChange {
            metadata: current_meta,
            sst_format,
            append_mode: None,
        });
        let action_list = RegionMetaActionList::with_action(action);
        match self
            .manifest_ctx
            .update_locked(manager, action_list, false)
            .await
        {
            Ok(pending) => {
                info!(
                    "Successfully persisted backfilled metadata for region {}, version: {}",
                    self.region_id,
                    pending.version()
                );
                Some(pending)
            }
            Err(e) => {
                warn!(e; "Failed to persist backfilled metadata for region {}", self.region_id);
                None
            }
        }
    }

    /// Switches the region state to `RegionRoleState::Leader(RegionLeaderState::Writable)` if the current state is `expect`.
    /// Otherwise, logs an error.
    pub(crate) fn switch_state_to_writable(&self, expect: RegionLeaderState) {
        if let Err(e) = self
            .compare_exchange_state(expect, RegionRoleState::Leader(RegionLeaderState::Writable))
        {
            error!(e; "failed to switch region state to writable, expect state is {:?}", expect);
        }
    }

    /// Switches the region state to `RegionRoleState::Leader(RegionLeaderState::Staging)` if the current state is `expect`.
    /// Otherwise, logs an error.
    pub(crate) fn switch_state_to_staging(&self, expect: RegionLeaderState) {
        if let Err(e) =
            self.compare_exchange_state(expect, RegionRoleState::Leader(RegionLeaderState::Staging))
        {
            error!(e; "failed to switch region state to staging, expect state is {:?}", expect);
        }
    }

    /// Publishes the partition info of a staging entry and switches the region from
    /// EnteringStaging to Staging. The info goes first, so a staging region always has it.
    /// A role change may have left EnteringStaging after it cleared the info; the info is then
    /// cleared again, so it does not outlive the staging entry.
    pub(crate) fn finish_entering_staging(&self, info: StagingPartitionInfo) -> Result<()> {
        self.manifest_ctx.set_staging_partition_info(info);
        self.compare_exchange_state(
            RegionLeaderState::EnteringStaging,
            RegionRoleState::Leader(RegionLeaderState::Staging),
        )
        .inspect_err(|_| self.manifest_ctx.clear_staging_partition_info())
    }

    /// Returns the current manifest byte count without computing other region statistics.
    pub(crate) fn manifest_size(&self) -> u64 {
        self.stats.total_manifest_size()
    }

    /// Returns the region statistic.
    pub(crate) fn region_statistic(&self) -> RegionStatistic {
        let version = self.version();
        let stats = RegionStorageStats::from_memtables(&version.memtables)
            .with_sst_stats(version.ssts.statistics(self.region_id));
        self.statistic_with_storage_stats(&version, stats)
    }

    /// Refreshes heartbeat storage usage without holding the region or its memtables
    /// through the SST scan. A region closed while waiting is skipped.
    pub(crate) fn refresh_storage_stats(region: &Weak<Self>) {
        Self::refresh_storage_stats_with(region, |region_id, ssts| ssts.statistics(region_id))
    }

    fn refresh_storage_stats_with(
        region: &Weak<Self>,
        scan: impl FnOnce(RegionId, &SstVersion) -> SstStatistics,
    ) {
        let (region_id, ssts, memtable_stats, cached, generation) = {
            let Some(current) = region.upgrade() else {
                return;
            };
            let (version, cached, generation) = {
                let mut snapshot = current.storage_stats.lock().unwrap();
                let version = current.version();
                snapshot.generation += 1;
                let cached = snapshot.cached_sst_stats(&version.ssts);
                (version, cached, snapshot.generation)
            };
            (
                current.region_id,
                Arc::clone(&version.ssts),
                RegionStorageStats::from_memtables(&version.memtables),
                cached,
                generation,
            )
        };
        let sst_stats = cached.unwrap_or_else(|| scan(region_id, &ssts));
        if let Some(current) = region.upgrade() {
            let mut snapshot = current.storage_stats.lock().unwrap();
            if snapshot.generation == generation {
                snapshot.sst_version = Arc::downgrade(&ssts);
                snapshot.sst_stats = sst_stats;
                snapshot.storage_stats = memtable_stats.with_sst_stats(sst_stats);
            }
        }
    }

    /// Publishes replayed memtable statistics if the region already has current SST
    /// totals. A cache miss is left to the background scanner.
    pub(crate) fn refresh_memtable_stats_after_replay(&self) {
        let version = self.version();
        let memtable_stats = RegionStorageStats::from_memtables(&version.memtables);
        let mut snapshot = self.storage_stats.lock().unwrap();
        if let Some(sst_stats) = snapshot.cached_sst_stats(&version.ssts) {
            snapshot.generation += 1;
            snapshot.storage_stats = memtable_stats.with_sst_stats(sst_stats);
        }
    }

    /// Combines the last published storage sample with current WAL and manifest progress.
    pub(crate) fn heartbeat_statistic(&self) -> RegionStatistic {
        let stats = self.storage_stats.lock().unwrap().storage_stats;
        self.statistic_with_storage_stats(&self.version(), stats)
    }

    fn statistic_with_storage_stats(
        &self,
        version: &VersionRef,
        stats: RegionStorageStats,
    ) -> RegionStatistic {
        let flushed_entry_id = version.flushed_entry_id;
        let manifest_usage = self.manifest_size();
        let manifest_version = self.stats.manifest_version();
        let file_removed_cnt = self.stats.file_removed_cnt();
        let topic_latest_entry_id = self.topic_latest_entry_id.load(Ordering::Relaxed);
        let written_bytes = self.region_stats.written_bytes.load(Ordering::Relaxed);
        let query_cpu_time = self.region_stats.query_cpu_time.load(Ordering::Relaxed);
        let query_scanned_bytes = self
            .region_stats
            .query_scanned_bytes
            .load(Ordering::Relaxed);

        RegionStatistic {
            num_rows: stats.num_rows,
            memtable_size: stats.memtable_size,
            wal_size: stats.wal_size,
            manifest_size: manifest_usage,
            sst_size: stats.sst_size,
            sst_num: stats.sst_num,
            index_size: stats.index_size,
            manifest: RegionManifestInfo::Mito {
                manifest_version,
                flushed_entry_id,
                file_removed_cnt,
            },
            data_topic_latest_entry_id: topic_latest_entry_id,
            metadata_topic_latest_entry_id: topic_latest_entry_id,
            written_bytes,
            ingested_parquet_bytes: self
                .region_stats
                .ingested_parquet_bytes
                .load(Ordering::Relaxed),
            query_cpu_time,
            query_scanned_bytes,
            min_timestamp: stats.time_range.map(|(min, _)| min),
            max_timestamp: stats.time_range.map(|(_, max)| max),
            has_pending_tails: version.has_pending_tails(),
            compaction_progress: self.compaction_progress_value(),
        }
    }

    /// Sets the state of the region to given state if the current state equals to
    /// the expected.
    fn compare_exchange_state(
        &self,
        expect: RegionLeaderState,
        state: RegionRoleState,
    ) -> Result<()> {
        debug_assert_ne!(state, RegionRoleState::Leader(RegionLeaderState::Editing));
        let expected = RegionRoleState::Leader(expect);
        self.manifest_ctx
            .state
            .fetch_update(|current| {
                (current.role() == expected).then_some(ManifestState::new(state))
            })
            .map_err(|actual| {
                RegionStateSnafu {
                    region_id: self.region_id,
                    state: actual.role(),
                    expect: expected,
                }
                .build()
            })?;
        Ok(())
    }

    pub fn access_layer(&self) -> AccessLayerRef {
        self.access_layer.clone()
    }

    /// Returns the region info entry of the region.
    pub(crate) fn region_info_entry(&self, node_id: Option<u64>) -> RegionInfoEntry {
        let region_id = self.region_id;
        let version = self.version();
        let state = self.state();
        let role = self.region_role();
        let region_options = serde_json::to_string(&version.options)
            .unwrap_or_else(|err| serde_json::json!({ "error": err.to_string() }).to_string());
        let sst_format = version
            .options
            .sst_format
            .unwrap_or_default()
            .as_str()
            .to_string();

        RegionInfoEntry {
            region_id,
            table_id: region_id.table_id(),
            region_number: region_id.region_number(),
            region_group: region_id.region_group(),
            region_sequence: region_id.region_sequence(),
            state: state.as_str().to_string(),
            role: role.to_string(),
            writable: self.is_writable(),
            committed_sequence: self.find_committed_sequence(),
            flushed_sequence: Some(self.flushed_sequence()).filter(|sequence| *sequence > 0),
            manifest_version: self.stats.manifest_version(),
            compaction_time_window: version
                .compaction_time_window
                .map(|duration| humantime::format_duration(duration).to_string()),
            region_options,
            sst_format,
            node_id,
        }
    }

    /// Returns the SST entries of the region.
    pub(crate) async fn manifest_sst_entries(&self) -> Vec<ManifestSstEntry> {
        self.manifest_sst_stream(MetadataFilter::default(), ManifestSstProjection::new(None))
            .collect()
            .await
    }

    /// Traverses manifest snapshots without copying the file maps. Staging metadata
    /// overrides the normal manifest for the same file.
    pub(crate) fn manifest_sst_stream(
        &self,
        filters: MetadataFilter,
        projection: ManifestSstProjection,
    ) -> BoxStream<'_, ManifestSstEntry> {
        Box::pin(async_stream::stream! {
            let table_dir = self.table_dir();
            let path_type = self.access_layer.path_type();
            let visible_files = self.manifest_visible_file_ids(projection);
            let (manifest, staging) = {
                let manager = self.manifest_ctx.manifest_manager.read().await;
                (manager.manifest(), manager.staging_manifest())
            };
            // A region that left staging without a commit may still hold its staged files.
            let staging = staging.filter(|_| self.in_staging_session());
            let normal_files = manifest.files.values().map(|meta| (false, meta));
            let staging_files = staging.iter().flat_map(|s| s.files.values()).map(|meta| (true, meta));
            for (index, (is_staging, meta)) in normal_files.chain(staging_files).enumerate() {
                // A selective filter may otherwise traverse millions of files in
                // a single poll without yielding any rows.
                if index > 0 && index % 1024 == 0 {
                    tokio::task::yield_now().await;
                }
                if !is_staging && staging.as_ref().is_some_and(|s| s.files.contains_key(&meta.file_id)) {
                    continue;
                }
                if !manifest_file_matches(meta, &filters) {
                    continue;
                }
                // Paths describe the creating region, not the referring region.
                // Construct them only when a path predicate or projection needs them.
                let file_path = OnceCell::new();
                if !filters.matches(|column| match column {
                    sst_entry::FILE_PATH => Some(file_path.get_or_init(|| {
                        ScalarValue::Utf8(Some(meta.file_path(table_dir, path_type)))
                    })),
                    _ => None,
                }) {
                    continue;
                }
                let region_id = self.region_id;
                let origin_region_id = meta.region_id;
                let (index_version, index_file_path, index_file_size) = if meta.index_file_size > 0
                {
                    let index_file_path = projection.index_file_path.then(|| index_file_path(table_dir, meta.index_id(), path_type));
                    (
                        meta.index_version,
                        index_file_path,
                        Some(meta.index_file_size),
                    )
                } else {
                    (0, None, None)
                };
                let visible = visible_files.as_ref().is_some_and(|files| files.contains(&meta.file_id));
                let file_path = if projection.file_path {
                    match file_path.into_inner() {
                        Some(ScalarValue::Utf8(Some(path))) => path,
                        _ => meta.file_path(table_dir, path_type),
                    }
                } else {
                    String::new()
                };
                yield ManifestSstEntry {
                    table_dir: if projection.table_dir { table_dir.to_string() } else { String::new() },
                    region_id,
                    table_id: region_id.table_id(),
                    region_number: region_id.region_number(),
                    region_group: region_id.region_group(),
                    region_sequence: region_id.region_sequence(),
                    file_id: if projection.file_id { meta.file_id.to_string() } else { String::new() },
                    index_version,
                    level: meta.level,
                    file_path,
                    file_size: meta.file_size,
                    max_row_group_uncompressed_size: meta.max_row_group_uncompressed_size,
                    index_file_path,
                    index_file_size,
                    num_rows: meta.num_rows,
                    num_row_groups: meta.num_row_groups,
                    num_series: Some(meta.num_series),
                    min_ts: meta.time_range.0,
                    max_ts: meta.time_range.1,
                    sequence: meta.sequence.map(|s| s.get()),
                    partition_expr: if projection.partition_expr { meta.partition_expr.as_ref().map(ToString::to_string) } else { None },
                    origin_region_id,
                    node_id: None,
                    visible,
                    primary_key_min: if projection.primary_key_min { meta.primary_key_min.clone() } else { None },
                    primary_key_max: if projection.primary_key_max { meta.primary_key_max.clone() } else { None },
                };
            }
        })
    }

    /// Copies only file IDs so a paused inspection cannot delay SST purging.
    /// Hidden residual columns are included in the query's projection.
    fn manifest_visible_file_ids(
        &self,
        projection: ManifestSstProjection,
    ) -> Option<HashSet<FileId>> {
        projection.visible.then(|| {
            self.version()
                .ssts
                .levels()
                .iter()
                .flat_map(|level| level.files().map(|file| file.file_id().file_id()))
                .collect()
        })
    }

    /// Returns whether the current read version contains any SSTs.
    pub fn has_ssts(&self) -> bool {
        self.version()
            .ssts
            .levels()
            .iter()
            .any(|level| !level.files.is_empty())
    }

    /// Returns the file metas of the region by file ids.
    pub async fn file_metas(&self, file_ids: &[FileId]) -> Vec<Option<FileMeta>> {
        let manifest_files = self.manifest_ctx.manifest().await.files.clone();

        file_ids
            .iter()
            .map(|file_id| {
                manifest_files
                    .get(file_id)
                    .map(|meta| meta.as_ref().clone())
            })
            .collect::<Vec<_>>()
    }

    /// Returns all live SST file metas and the normal manifest version, merging in the staging
    /// manifest while the region is in a staging session.
    ///
    /// In a staging session (e.g. during region copy/migration), the authoritative live file set
    /// lives in the staging manifest, so this method merges both — matching the semantics of
    /// [`manifest_sst_entries`]. Outside a session it ignores staged files, since a region that
    /// left staging may still hold them.
    pub async fn all_manifest_files(&self) -> (Vec<FileMeta>, ManifestVersion) {
        let manifest = self.manifest_ctx.manifest().await;
        let staging = self
            .manifest_ctx
            .staging_manifest()
            .await
            .filter(|_| self.in_staging_session())
            .map(|m| m.files.clone());

        let files = match staging {
            Some(staging_files) => {
                let merged = manifest
                    .files
                    .clone()
                    .into_iter()
                    .chain(staging_files)
                    .collect::<std::collections::HashMap<_, _>>();
                merged
                    .into_values()
                    .map(|meta| meta.as_ref().clone())
                    .collect()
            }
            None => manifest
                .files
                .values()
                .map(|meta| meta.as_ref().clone())
                .collect(),
        };

        (files, manifest.manifest_version)
    }

    /// Commits the staged edits as one manifest version and ends staging (see
    /// [Self::end_staging_locked]) under the manifest write lock `manager`, then drops the lock,
    /// awaits `drain_stalled_writes` and clears the staging directory. The drain waits for the
    /// worker to handle the writes it stalled, and the worker may be waiting for the lock, so the
    /// drain is never awaited under the lock.
    /// Returns the receipt of the commit, as [Self::end_staging_locked] does.
    pub(crate) async fn end_staging(
        &self,
        mut manager: RwLockWriteGuard<'_, RegionManifestManager>,
        drain_stalled_writes: impl Future<Output = ()>,
    ) -> Result<Option<PendingManifestHook>> {
        let result = self.end_staging_locked(&mut manager).await;
        drop(manager);

        // The worker cannot be awaited under the lock, and its writes need not wait for the
        // slower clear of the staging directory.
        drain_stalled_writes.await;
        let pending = result?;
        self.clear_ended_staging().await;
        Ok(pending)
    }

    /// Clears the staging directory after staging ended, unless the region was closed (it may be
    /// open again by now) or a new staging has begun.
    async fn clear_ended_staging(&self) {
        let mut manager = self.manifest_ctx.manifest_manager.write().await;
        if manager.is_stopped() || self.is_enter_staging() || self.in_staging_session() {
            return;
        }
        if let Err(e) = manager.clear_staging_manifest_and_dir().await {
            error!(e; "Failed to clear staging manifest dir for region {}", self.region_id);
        }
    }

    /// Commits the staged edits as one manifest version and ends staging.
    ///
    /// The caller must hold the manifest write lock and pass it via `manager`. The commit runs in
    /// [RegionLeaderState::EndingStaging], which stalls writes and holds role changes back (see
    /// [ManifestContext::leave_ending_staging] for the state it leaves for). If the region stays
    /// staging, its staged edits are kept for a retry and the error is retryable; otherwise they
    /// are dropped.
    ///
    /// Returns `Ok(None)` when there was nothing to commit.
    ///
    /// **Important:** [`fire`](PendingManifestHook::fire) the receipt only after
    /// dropping the lock — the hook may read the manifest and deadlock otherwise.
    pub(crate) async fn end_staging_locked(
        &self,
        manager: &mut RwLockWriteGuard<'_, RegionManifestManager>,
    ) -> Result<Option<PendingManifestHook>> {
        let current_state = self.manifest_ctx.current_state();
        ensure!(
            current_state == RegionRoleState::Leader(RegionLeaderState::Staging),
            RegionStateSnafu {
                region_id: self.region_id,
                state: current_state,
                expect: RegionRoleState::Leader(RegionLeaderState::Staging),
            }
        );

        let Some(staged_actions) = manager.staged_actions() else {
            info!(
                "No staged actions for region {}, exiting staging mode without changes",
                self.region_id
            );
            self.exit_staging()?;
            return Ok(None);
        };
        let expect_change = staged_actions.actions.iter().any(|a| a.is_change());
        let expect_partition_expr_change = staged_actions
            .actions
            .iter()
            .any(|a| a.is_partition_expr_change());
        let expect_edit = staged_actions.actions.iter().any(|a| a.is_edit());
        ensure!(
            !(expect_change && expect_partition_expr_change),
            UnexpectedSnafu {
                reason: "unexpected both change and partition expr change actions in staged actions"
            }
        );
        ensure!(
            expect_change || expect_partition_expr_change,
            UnexpectedSnafu {
                reason: "expect a change or partition expr change action in staged actions"
            }
        );
        ensure!(
            expect_edit,
            UnexpectedSnafu {
                reason: "expect an edit action in staged actions"
            }
        );

        if let Some(RegionMetaAction::Change(change)) =
            staged_actions.actions.iter().find(|a| a.is_change())
        {
            // In staging exit we only allow metadata-only updates. A `Change`
            // action is accepted only when column definitions are unchanged;
            // otherwise it is treated as a schema change and rejected.
            let current_column_metadatas = &self.version().metadata.column_metadatas;
            ensure!(
                change.metadata.column_metadatas == *current_column_metadatas,
                UnexpectedSnafu {
                    reason: "change action alters column metadata in staging exit"
                }
            );
        }

        self.manifest_ctx
            .ensure_leader_lease_or_downgrading(self.region_id)?;
        let ending_started_at = self.manifest_ctx.begin_ending_staging(self.region_id)?;
        let mut result = self.manifest_ctx.commit_staged_locked(manager).await;
        if let Ok((pending, committed)) = &mut result {
            info!(
                "Successfully committed staged manifests for region {}, new version: {}",
                self.region_id,
                pending.version()
            );
            // Apply the committed changes to in-memory version control
            let (staged_partition_expr_change, staged_change, staged_edit) =
                std::mem::take(committed).split_region_change_and_edit();
            if let Some(change) = staged_partition_expr_change {
                let mut new_metadata = self.version().metadata.as_ref().clone();
                new_metadata.set_partition_expr(change.partition_expr);
                self.version_control.alter_metadata(new_metadata.into());
            }
            if let Some(change) = staged_change {
                self.version_control.alter_metadata(change.metadata);
            }
            self.version_control
                .apply_edit(Some(staged_edit), &[], self.file_purger.clone());
        }
        let result = result.map(|(pending, _)| pending);
        let next_state =
            self.manifest_ctx
                .leave_ending_staging(self.region_id, ending_started_at, &result);
        if next_state != RegionRoleState::Leader(RegionLeaderState::Staging) {
            // Only a retry commits the staged actions. The listings gate on the state and do not
            // rely on this.
            manager.unset_staging_manifest();
        }

        match result {
            // A retry of the request commits the kept edits.
            Err(e) if next_state == RegionRoleState::Leader(RegionLeaderState::Staging) => {
                Err(Arc::new(e)).context(EndStagingSnafu {
                    region_id: self.region_id,
                })
            }
            result => result.map(Some),
        }
    }

    /// Checks the partition version used by the writer against this region's active routing rule.
    pub(crate) fn check_partition_expr_version(&self, request_version: Option<u64>) -> Result<()> {
        if let Some(request_version) = request_version {
            let expected_version = self.expected_partition_expr_version();
            ensure!(
                request_version == expected_version,
                PartitionExprVersionMismatchSnafu {
                    region_id: self.region_id,
                    request_version,
                    expected_version,
                }
            );
        }
        Ok(())
    }

    pub fn expected_partition_expr_version(&self) -> u64 {
        if self.is_staging() {
            self.manifest_ctx
                .staging_partition_info()
                .as_ref()
                .map(|info| info.partition_rule_version)
                .unwrap_or_default()
        } else {
            self.version().metadata.partition_expr_version
        }
    }

    /// Returns whether writes should be rejected for this region in staging mode.
    pub(crate) fn reject_all_writes_in_staging(&self) -> bool {
        if !self.is_staging() {
            return false;
        }
        self.manifest_ctx
            .staging_partition_info()
            .as_ref()
            .map(|info| {
                matches!(
                    info.partition_directive,
                    StagingPartitionDirective::RejectAllWrites
                )
            })
            .unwrap_or(false)
    }
}

impl Drop for MitoRegion {
    fn drop(&mut self) {
        self.remove_region_metrics();
    }
}

/// Result of publishing rebuilt index metadata to the manifest.
#[derive(Debug)]
pub(crate) enum IndexPublication {
    /// The index metadata was committed.
    Committed {
        manifest_version: ManifestVersion,
        file_meta: FileMeta,
    },
    /// The build no longer matches the current manifest.
    Stale(IndexPublicationStale),
}

/// Result of publishing an edit of the pending tails, a replay's result or a discard, to the
/// manifest.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TailPublication {
    /// The edit was committed.
    Committed(ManifestVersion),
    /// The region is altering or applying an edit, or, without conditional publication, a
    /// replay's earlier update may be saved without being applied.
    Busy,
    /// The region is no longer a writable leader, or its manifest no longer records the
    /// expected tails.
    Stale,
}

/// Who publishes an edit of the pending tails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TailsEditor {
    /// A tail replay, which commits its own uncertain update again.
    Replay,
    /// A discard of one node's tails.
    Discard,
}

/// Why an index publication became stale.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum IndexPublicationStale {
    /// The source SST or region incarnation is no longer publishable.
    SourceChanged,
    /// The SST still matches, but the schema generation changed.
    SchemaChanged,
}

/// Manifest state an index build is based on.
///
/// Both fields must still match when the rebuilt index is published. The file
/// metadata identifies the exact SST generation, while the schema version
/// identifies the exact index definition used by the builder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IndexBuildSource {
    pub(crate) file_meta: FileMeta,
    pub(crate) schema_version: u64,
}

impl IndexBuildSource {
    pub(crate) fn new(file_meta: FileMeta, schema_version: u64) -> Self {
        Self {
            file_meta,
            schema_version,
        }
    }
}

/// What [ManifestContext::promote_unless_downgrade_started_after] did with a Leader lease.
pub(crate) struct LeaderLeasePromotion {
    /// Whether the promotion applied; see the function.
    pub(crate) promoted: bool,
    /// How long the region awaited its Leader lease, if this lease ended the wait, as
    /// [ManifestContext::record_leader_lease] returns it.
    pub(crate) ended_wait: Option<Duration>,
    /// The state the promotion replaced, None if it left the state unchanged.
    pub(crate) replaced: Option<RegionRoleState>,
}

/// What [ManifestContext::promote_unless_reload_pending] did.
struct Promotion {
    /// Whether it promoted the region; see the function.
    promoted: bool,
    /// The state the promotion replaced, as [ManifestContext::set_role] returns it.
    replaced: Option<RegionRoleState>,
}

/// Context to update the region manifest.
#[derive(Debug)]
pub(crate) struct ManifestContext {
    /// Manager to maintain manifest for this region. Logical writes go through
    /// [`update_locked`](Self::update_locked) (or an [`update_manifest`](Self::update_manifest)
    /// variant; a replay of pending tails makes the same write unchecked, and the end of staging
    /// commits through [`commit_staged_locked`](Self::commit_staged_locked)) so they produce a
    /// [`PendingManifestHook`].
    pub(crate) manifest_manager: tokio::sync::RwLock<RegionManifestManager>,
    /// Edit producers share the manager's interner without locking the manifest.
    /// The manager and its interner are fixed at open for the region's lifetime.
    file_metadata_interner: FileMetadataInternerRef,
    /// Whether [`Self::manifest_manager`] publishes the manifest by conditional create, which is
    /// fixed when the manager is opened.
    conditional_publication: bool,
    /// The state of the region. The region checks the state before updating
    /// manifest.
    state: AtomicCell<ManifestState>,
    /// Decides whether a promotion to Leader applies. The lock covers checking or changing it and
    /// the role change.
    promotion_fence: Mutex<PromotionFence>,
    /// When a catchup last made the region writable, in the unit of [Deadline], until a Leader
    /// lease of a heartbeat sent after it applies (or a StagingLeader lease, on a node whose
    /// writes need a lease); 0 otherwise. While it is set, the region keeps
    /// the unread part of another node's listed tails.
    catchup_promoted_at: AtomicU64,
    /// Whether a tail replay's manifest update has an uncertain result: it may be saved in
    /// storage without being applied to this instance's manifest. Tracked only without
    /// conditional publication, where a later update takes a new version instead of
    /// conflicting with a saved one. A value left by an ended replay task keeps discards busy
    /// until a replay of this instance publishes or the region is reopened.
    replay_publication_uncertain: AtomicBool,
    /// Deadline of the region's latest Leader or StagingLeader lease from the metasrv, which is how
    /// long the Leader role stays valid. The engine extends it from those leases, and writes check
    /// it.
    pub(crate) leader_deadline: Deadline,
    /// The clock of [`Self::leader_deadline`].
    node_lease: Arc<NodeLease>,
    /// Partition info of the region in staging mode.
    ///
    /// During the staging mode, the region metadata in [`VersionControlRef`] is not updated,
    /// so we need to store the partition info separately.
    staging_partition_info: Mutex<Option<StagingPartitionInfo>>,
    /// Optional region hook for observing manifest mutations.
    hook: Option<RegionHookRef>,
    /// Cancelled once the region is stopped, see [MitoRegion::stop].
    pub(crate) stopped: CancellationToken,
    /// Notifications that the region became writable sent to its worker.
    #[cfg(test)]
    pub(crate) writable_notifications: std::sync::atomic::AtomicUsize,
}

/// Distinguishes a validation refusal before the manifest update from a failed
/// manifest update attempt. Only the latter requires the worker to run recovery
/// or installation handling.
#[derive(Debug)]
pub(crate) enum SeriesIndexPublishFailure {
    Rejected(Error),
    CommitAttemptFailed(Error),
}

impl ManifestContext {
    pub(crate) fn new(
        manager: RegionManifestManager,
        state: RegionRoleState,
        hook: Option<RegionHookRef>,
        node_lease: Arc<NodeLease>,
    ) -> Self {
        ManifestContext {
            conditional_publication: manager.is_conditional_publication(),
            file_metadata_interner: manager.file_metadata_interner().clone(),
            manifest_manager: tokio::sync::RwLock::new(manager),
            state: AtomicCell::new(ManifestState::new(state)),
            promotion_fence: Mutex::new(PromotionFence {
                downgrade_started_at: Instant::now(),
                staging_started_at: Instant::now(),
                staging_session: 0,
                reload_pending: false,
                catching_up: false,
                stopped: false,
                promoted_by: None,
            }),
            catchup_promoted_at: AtomicU64::new(0),
            replay_publication_uncertain: AtomicBool::new(false),
            leader_deadline: Deadline::default(),
            node_lease,
            staging_partition_info: Mutex::new(None),
            hook,
            stopped: CancellationToken::new(),
            #[cfg(test)]
            writable_notifications: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// The worker retains the original edit for version control. Share partition expressions
    /// before cloning, while freshly written or decoded files can still be normalized in place.
    pub(crate) fn intern_edit_partition_exprs(&self, edit: &mut RegionEdit) {
        for file in edit
            .files_to_add
            .iter_mut()
            .chain(&mut edit.series_indexes_to_add)
        {
            self.file_metadata_interner
                .intern_partition_expr_in_place(file);
        }
    }

    /// Returns the region hook if one is registered.
    pub(crate) fn hook(&self) -> Option<RegionHookRef> {
        self.hook.clone()
    }

    pub(crate) fn staging_partition_info(&self) -> Option<StagingPartitionInfo> {
        self.staging_partition_info.lock().unwrap().clone()
    }

    pub(crate) fn set_staging_partition_info(&self, staging_partition_info: StagingPartitionInfo) {
        let mut current = self.staging_partition_info.lock().unwrap();
        debug_assert!(current.is_none());
        *current = Some(staging_partition_info);
    }

    fn clear_staging_partition_info(&self) {
        *self.staging_partition_info.lock().unwrap() = None;
    }

    pub(crate) fn exit_staging(
        &self,
        region_id: RegionId,
        next_state: RegionRoleState,
    ) -> Result<()> {
        self.state
            .compare_exchange(
                ManifestState::new(RegionRoleState::Leader(RegionLeaderState::Staging)),
                ManifestState::new(next_state),
            )
            .map_err(|actual| {
                RegionStateSnafu {
                    region_id,
                    state: actual.role(),
                    expect: RegionRoleState::Leader(RegionLeaderState::Staging),
                }
                .build()
            })?;
        self.clear_staging_partition_info();
        Ok(())
    }

    /// Switches a staging region to [RegionLeaderState::EndingStaging] and returns the instant
    /// it switched.
    ///
    /// It holds the lock of [Self::begin_downgrade], so a downgrade either has left staging
    /// already, or begins after the returned instant.
    pub(crate) fn begin_ending_staging(&self, region_id: RegionId) -> Result<Instant> {
        let _fence = self.promotion_fence.lock().unwrap();
        self.state
            .compare_exchange(
                ManifestState::new(RegionRoleState::Leader(RegionLeaderState::Staging)),
                ManifestState::new(RegionRoleState::Leader(RegionLeaderState::EndingStaging)),
            )
            .map_err(|actual| {
                RegionStateSnafu {
                    region_id,
                    state: actual.role(),
                    expect: RegionRoleState::Leader(RegionLeaderState::Staging),
                }
                .build()
            })?;
        Ok(Instant::now())
    }

    /// Leaves [RegionLeaderState::EndingStaging], entered at `ending_started_at`, after the end
    /// commit returned `result`. Returns the state the region leaves it for, which is in order:
    /// - Follower if the commit conflicted with another writer or failed on an expired lease;
    /// - Downgrading if a downgrade began meanwhile;
    /// - Follower if the Leader lease has expired;
    /// - Writable if the commit succeeded;
    /// - Staging otherwise, keeping the staging partition info for a retry.
    pub(crate) fn leave_ending_staging<T>(
        &self,
        region_id: RegionId,
        ending_started_at: Instant,
        result: &Result<T>,
    ) -> RegionRoleState {
        let fence = self.promotion_fence.lock().unwrap();
        let lease_expired = self.node_lease.is_enabled() && self.is_leader_lease_expired();
        let next_state = match result {
            Err(Error::ManifestVersionConflict { .. } | Error::RegionLeaseExpired { .. }) => {
                RegionRoleState::Follower
            }
            _ if fence.downgrade_started_at > ending_started_at => {
                RegionRoleState::Leader(RegionLeaderState::Downgrading)
            }
            _ if lease_expired => RegionRoleState::Follower,
            Ok(_) => RegionRoleState::Leader(RegionLeaderState::Writable),
            Err(_) => RegionRoleState::Leader(RegionLeaderState::Staging),
        };
        // Role changes leave a region that is ending staging alone.
        self.state.store(ManifestState::new(next_state));
        if next_state != RegionRoleState::Leader(RegionLeaderState::Staging) {
            self.clear_staging_partition_info();
        }
        info!(
            "Region {} ended staging, next state: {:?}",
            region_id, next_state
        );
        next_state
    }

    pub(crate) async fn manifest_version(&self) -> ManifestVersion {
        self.manifest_manager
            .read()
            .await
            .manifest()
            .manifest_version
    }

    pub(crate) async fn has_update(&self) -> Result<bool> {
        self.manifest_manager.read().await.has_update().await
    }

    /// Returns the latest manifest version in storage, at least the installed one. The listing
    /// runs without the manifest lock, so it does not hold up commits or a stop.
    pub(crate) async fn latest_stored_version(&self) -> Result<ManifestVersion> {
        let (store, installed) = {
            let manager = self.manifest_manager.read().await;
            (manager.store(), manager.last_version())
        };
        store.latest_version(installed).await
    }

    /// Waits for the in-flight checkpoint of a stopped manager. A stopped manager starts no
    /// checkpoint, so this instance no longer writes the manifest directory afterwards.
    ///
    /// Callers must not hold the manifest lock: this takes its read lock, and the lock is not
    /// reentrant. Under the lock, use [RegionManifestManager::wait_for_pending_checkpoint]
    /// instead. The wait itself holds no lock.
    pub(crate) async fn wait_for_checkpoint_after_stop(&self) {
        let done = {
            let manager = self.manifest_manager.read().await;
            debug_assert!(manager.is_stopped());
            manager.pending_checkpoint_completion()
        };
        done.await;
    }

    /// Returns the installed manifest version if the storage holds a newer one. The version is
    /// read under the manifest read lock, which is not held across the listing, so a caller
    /// rechecks it under the write lock before acting on it. It is the installed version, not
    /// `last_version`, which a failed commit leaves ahead of it.
    pub(crate) async fn installed_version_if_updated(&self) -> Result<Option<ManifestVersion>> {
        let (store, installed) = {
            let manager = self.manifest_manager.read().await;
            (manager.store(), manager.manifest().manifest_version)
        };
        // Lists without the read lock: held across the listing, it would let a queued writer
        // block every later reader.
        Ok(store
            .has_version_after(installed)
            .await?
            .then_some(installed))
    }

    /// Fences the region for a reload, see [Self::fence_for_reload], if it is still a Writable
    /// leader at `expected_version`. Returns whether it fenced the region.
    pub(crate) async fn fence_for_reload_if_unchanged(
        &self,
        manager: &mut RegionManifestManager,
        region_id: RegionId,
        expected_version: ManifestVersion,
    ) -> bool {
        let state = self.current_state();
        let version = manager.manifest().manifest_version;
        if state != RegionRoleState::Leader(RegionLeaderState::Writable)
            || version != expected_version
        {
            info!(
                "Region {region_id} is {state:?} at manifest version {version}, not a writable leader at version {expected_version}, not fencing it"
            );
            return false;
        }
        self.fence_for_reload(manager, region_id).await;
        true
    }

    /// Returns the current region role state.
    pub(crate) fn current_state(&self) -> RegionRoleState {
        self.state.load().role()
    }

    /// Enters [RegionLeaderState::Editing]. The source state records whether the edit
    /// publishes into staging or the normal manifest; the two change atomically.
    fn set_editing(&self, expect: RegionLeaderState, region_id: RegionId) -> Result<()> {
        let editing = if expect == RegionLeaderState::Staging {
            ManifestState::EditingStaged
        } else {
            ManifestState::EditingOrdinary
        };
        self.state
            .compare_exchange(ManifestState::new(RegionRoleState::Leader(expect)), editing)
            .map_err(|actual| {
                RegionStateSnafu {
                    region_id,
                    state: actual.role(),
                    expect: RegionRoleState::Leader(expect),
                }
                .build()
            })?;
        Ok(())
    }

    /// Writes a role state directly for tests, bypassing the CAS transition table.
    ///
    /// [RegionLeaderState::Editing] is stored as [ManifestState::EditingOrdinary].
    #[cfg(test)]
    fn store_state_for_test(&self, state: RegionRoleState) {
        self.state.store(ManifestState::new(state));
    }

    /// Installs the manifest changes from the current version to the target version (inclusive).
    ///
    /// Returns installed [RegionManifest].
    /// **Note**: This function is not guaranteed to install the target version strictly.
    /// The installed version may be greater than the target version.
    pub(crate) async fn install_manifest_to(
        &self,
        version: ManifestVersion,
    ) -> Result<Arc<RegionManifest>> {
        let mut manager = self.manifest_manager.write().await;
        manager.install_manifest_to(version).await?;

        Ok(manager.manifest())
    }

    /// Updates the manifest if current state is `expect_state`.
    pub(crate) async fn update_manifest(
        &self,
        expect_state: RegionLeaderState,
        action_list: RegionMetaActionList,
        is_staging: bool,
    ) -> Result<ManifestVersion> {
        self.update_manifest_with_state_check(action_list, is_staging, |current_state, region_id| {
            // If expect_state is not downgrading, the current state must be either `expect_state` or downgrading.
            //
            // A downgrading leader rejects user writes but still allows
            // flushing the memtable and updating the manifest.
            if expect_state != RegionLeaderState::Downgrading {
                if current_state == RegionRoleState::Leader(RegionLeaderState::Downgrading) {
                    info!(
                        "Region {} is in downgrading leader state, updating manifest. Expect state is {:?}",
                        region_id, expect_state
                    );
                }
                ensure!(
                    current_state == RegionRoleState::Leader(expect_state)
                        || current_state == RegionRoleState::Leader(RegionLeaderState::Downgrading),
                    UpdateManifestSnafu {
                        region_id,
                        state: current_state,
                    }
                );
            } else {
                ensure!(
                    current_state == RegionRoleState::Leader(expect_state),
                    RegionStateSnafu {
                        region_id,
                        state: current_state,
                        expect: RegionRoleState::Leader(expect_state),
                    }
                );
            }

            Ok(())
        })
        .await
    }

    /// Retires unused indexes in the same manifest version as the sample range truncate.
    pub(crate) async fn update_manifest_for_partial_truncate(
        &self,
        truncate: RegionTruncate,
        ranges: &[FileTimeRange],
    ) -> Result<Vec<RegionFileId>> {
        let manager = self.manifest_manager.write().await;
        let manifest = manager.manifest();
        let region_id = truncate.region_id;
        let state = self.current_state();
        ensure!(
            matches!(
                state,
                RegionRoleState::Leader(
                    RegionLeaderState::Truncating | RegionLeaderState::Downgrading
                )
            ),
            UpdateManifestSnafu { region_id, state }
        );
        let TruncateKind::Partial { files_to_remove } = &truncate.kind else {
            return UnexpectedSnafu {
                reason: "expected a partial truncate",
            }
            .fail();
        };
        let removed: HashSet<_> = files_to_remove.iter().map(|file| file.file_id).collect();
        let surviving_ranges: Vec<_> = manifest
            .files
            .values()
            .filter(|sample| !removed.contains(&sample.file_id))
            .map(|sample| sample.time_range)
            .collect();
        let indexes: Vec<_> = manifest
            .series_indexes
            .values()
            .filter(|index| {
                ranges
                    .iter()
                    .any(|range| overlaps(&index.time_range, range))
                    && !surviving_ranges
                        .iter()
                        .any(|range| overlaps(&index.time_range, range))
            })
            .map(|index| index.file_id())
            .collect();
        if removed.is_empty() && indexes.is_empty() {
            return Ok(indexes);
        }
        let timestamp_ms = truncate.timestamp_ms;
        let mut actions = RegionMetaActionList::with_action(RegionMetaAction::Truncate(truncate));
        if !indexes.is_empty() {
            actions.actions.push(RegionMetaAction::Edit(RegionEdit {
                series_indexes_to_remove: indexes.clone(),
                timestamp_ms,
                ..Default::default()
            }));
        }
        self.update_and_fire(manager, actions, false).await?;
        Ok(indexes)
    }

    /// Updates the manifest for compaction.
    ///
    /// Compaction may finish while a direct external region edit is in the transient
    /// `Editing` state. Direct external edits can remove files both when followers
    /// apply sync-region metadata and when a writable leader performs a direct edit
    /// such as `edit_region()`. Allowing compaction to publish in `Editing` is still
    /// safe because publication happens under the manifest write lock and compaction
    /// rechecks that its input files are still valid before committing.
    ///
    /// This intentionally writes to the normal manifest path (`is_staging = false`).
    /// Entering staging cancels or waits for active compactions before switching the
    /// region to `Staging`, so a compaction that started before staging still finishes
    /// against the normal manifest. Even if a manual compaction is requested while the
    /// region is already staging, compaction only sees SSTs in the normal visible
    /// region version; SSTs from staging manifests are not applied to region version
    /// control until staging exits successfully.
    pub(crate) async fn update_manifest_for_compaction(
        &self,
        action_list: RegionMetaActionList,
    ) -> Result<ManifestVersion> {
        self.update_manifest_with_state_check(action_list, false, Self::check_compaction_state)
            .await
    }

    /// Checks the proposal against the current manifest under the same write lock as
    /// the ordinary edit checks and commit. Disjoint edits need not share a version.
    ///
    /// `check` may replace the edit's file metadata with the current manifest
    /// entries, so a publication can record the inputs it removes without trusting
    /// pick-time metadata (for example, index metadata updated since the pick).
    pub(crate) async fn update_manifest_for_remote_compaction(
        &self,
        mut edit: RegionEdit,
        check: impl FnOnce(&RegionManifest, &mut RegionEdit) -> Result<()>,
    ) -> Result<(RegionEdit, ManifestVersion)> {
        let mut manager = self.manifest_manager.write().await;
        let manifest = self.remote_compaction_manifest(&manager)?;
        check(&manifest, &mut edit)?;
        self.intern_edit_partition_exprs(&mut edit);
        let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone()));
        Self::validate_edit_actions(&manifest, &action_list)?;
        let pending = match self.update_locked(&mut manager, action_list, false).await {
            Ok(pending) => pending,
            Err(err) => {
                // Legacy storage allocates a version before saving the delta. If it
                // landed but its reply was lost, the next writer could checkpoint a
                // view missing this edit. A conditional conflict already fenced us.
                if !manager.is_stopped() && err.may_have_persisted_manifest_update() {
                    self.fence_for_reload(&mut manager, manifest.metadata.region_id)
                        .await;
                }
                return Err(err);
            }
        };
        let version = self.unlock_and_fire(manager, pending).await;
        Ok((edit, version))
    }

    /// Returns the manifest for a guarded remote publication. Also used to preflight
    /// the SST hook: do not report files if publication is already known to be invalid.
    pub(crate) fn remote_compaction_manifest(
        &self,
        manager: &RegionManifestManager,
    ) -> Result<Arc<RegionManifest>> {
        let manifest = manager.manifest();
        let region_id = manifest.metadata.region_id;
        let state = self.current_state();
        ensure!(
            state.can_publish_remote_compaction(),
            UpdateManifestSnafu { region_id, state }
        );
        ensure!(
            !manager.is_stopped() && !self.is_stopped(),
            RegionStoppedSnafu { region_id }
        );
        self.ensure_leader_lease_or_downgrading(region_id)?;
        self.ensure_commit_deadline(manager)?;
        Ok(manifest)
    }

    fn check_compaction_state(state: RegionRoleState, region_id: RegionId) -> Result<()> {
        ensure!(
            state.can_publish_compaction(),
            UpdateManifestSnafu { region_id, state }
        );
        Ok(())
    }

    /// Validates the pinned inputs and publishes a maintenance edit under one lock.
    ///
    /// Publishes merged or expired series indexes. Normal edits may run concurrently:
    /// the checks below and the commit share the manifest write lock, so a publication
    /// whose inputs are still current commits regardless of an `Editing` state left by
    /// an unrelated edit. Staged edits publish to a different manifest and are rejected.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn publish_series_indexes(
        &self,
        edit: &RegionEdit,
        truncated: Option<crate::wal::EntryId>,
        metadata: &RegionMetadataRef,
        inputs: &[FileHandle],
        enforce_output_validation: bool,
        active_region: Option<(&RegionMapRef, &MitoRegionRef)>,
        deadline: Option<tokio::time::Instant>,
        task: Option<&crate::schedule::CancellableTaskState>,
    ) -> std::result::Result<(), SeriesIndexPublishFailure> {
        let region_id = metadata.region_id;
        let mut manager = if let Some(task) = task {
            let cancel = task.cancel_token();
            if let Some(deadline) = deadline {
                let cancelled = cancel.cancelled();
                tokio::select! {
                    biased;
                    _ = cancelled => return Err(crate::region::SeriesIndexPublishFailure::Rejected(CompactionCancelledSnafu.build())),
                    _ = tokio::time::sleep_until(deadline) => {
                        return Err(crate::region::SeriesIndexPublishFailure::Rejected(
                            SeriesIndexMergeExpiredSnafu { region_id }.build(),
                        ));
                    }
                    guard = self.manifest_manager.write() => guard,
                }
            } else {
                let cancelled = cancel.cancelled();
                tokio::select! {
                    biased;
                    _ = cancelled => return Err(crate::region::SeriesIndexPublishFailure::Rejected(CompactionCancelledSnafu.build())),
                    guard = self.manifest_manager.write() => guard,
                }
            }
        } else if let Some(deadline) = deadline {
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => {
                    return Err(crate::region::SeriesIndexPublishFailure::Rejected(
                        SeriesIndexMergeExpiredSnafu { region_id }.build(),
                    ));
                }
                guard = self.manifest_manager.write() => guard,
            }
        } else {
            self.manifest_manager.write().await
        };
        let manifest = manager.manifest();
        let validation = (|| -> Result<()> {
            ensure!(
                !manager.is_stopped(),
                SeriesIndexPublicationRejectedSnafu {
                    region_id,
                    reason: "manifest manager stopped"
                }
            );
            ensure!(
                self.state.load().can_run_series_index_maintenance(),
                SeriesIndexPublicationRejectedSnafu {
                    region_id,
                    reason: "region state blocks maintenance"
                }
            );
            ensure!(
                manifest.truncated_entry_id == truncated,
                SeriesIndexPublicationRejectedSnafu {
                    region_id,
                    reason: "region truncation changed"
                }
            );
            ensure!(
                manifest.pending_tails.is_empty(),
                SeriesIndexPublicationRejectedSnafu {
                    region_id,
                    reason: "pending WAL tails"
                }
            );
            ensure!(
                manifest.metadata == *metadata,
                SeriesIndexPublicationRejectedSnafu {
                    region_id,
                    reason: "region metadata changed"
                }
            );
            for input in inputs {
                ensure!(
                    manifest
                        .series_indexes
                        .get(&input.file_id().file_id())
                        .map(AsRef::as_ref)
                        == Some(input.meta_ref()),
                    SeriesIndexPublicationRejectedSnafu {
                        region_id,
                        reason: format!("input index {:?} is missing or changed", input.file_id())
                    }
                );
            }
            let input_ids: HashSet<_> = inputs.iter().map(FileHandle::file_id).collect();
            ensure!(
                input_ids.len() == inputs.len(),
                InvalidRequestSnafu {
                    region_id,
                    reason: "Duplicate series-index publication input",
                }
            );
            let mut removed_ids = HashSet::new();
            ensure!(
                edit.series_indexes_to_remove.len() == inputs.len()
                    && edit
                        .series_indexes_to_remove
                        .iter()
                        .all(|id| removed_ids.insert(*id))
                    && removed_ids == input_ids,
                InvalidRequestSnafu {
                    region_id,
                    reason: "Series-index publication must remove exactly its pinned inputs",
                }
            );
            if !edit.series_indexes_to_add.is_empty() {
                let input_metas = enforce_output_validation
                    .then(|| inputs.iter().map(FileHandle::meta_ref).collect::<Vec<_>>());
                let mut added_ids = HashSet::new();
                for file in &edit.series_indexes_to_add {
                    ensure!(
                        added_ids.insert(file.file_id)
                            && !manifest.files.contains_key(&file.file_id)
                            && !manifest.series_indexes.contains_key(&file.file_id),
                        InvalidRequestSnafu {
                            region_id,
                            reason: "Series-index merge output file id conflicts with the manifest",
                        }
                    );
                    if let Some(input_metas) = &input_metas {
                        crate::series_index::validate_merged_series_index(
                            &manifest,
                            file,
                            None,
                            input_metas,
                        )?;
                    }
                }
            }
            if let Some((regions, expected)) = active_region {
                ensure!(
                    regions
                        .get_region(region_id)
                        .is_some_and(|current| Arc::ptr_eq(&current, expected)),
                    RegionBusySnafu { region_id }
                );
            }
            if let Some(deadline) = deadline {
                ensure!(
                    tokio::time::Instant::now() < deadline,
                    SeriesIndexMergeExpiredSnafu { region_id }
                );
            }
            if let Some(task) = task {
                ensure!(task.mark_commit_started(), CompactionCancelledSnafu);
            }
            Ok(())
        })();
        if let Err(error) = validation {
            return Err(crate::region::SeriesIndexPublishFailure::Rejected(error));
        }
        let actions = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone()));
        match self.update_locked(&mut manager, actions, false).await {
            Ok(pending) => {
                self.unlock_and_fire(manager, pending).await;
            }
            Err(error) => {
                if error.may_have_persisted_manifest_update() {
                    manager.stop().await;
                }
                return Err(SeriesIndexPublishFailure::CommitAttemptFailed(error));
            }
        }
        Ok(())
    }

    /// Conditionally publishes rebuilt index metadata for `source`.
    ///
    /// The source SST and schema-generation checks share the manifest write lock
    /// with the update, so a concurrent compaction, schema change, or another
    /// index build cannot commit between them.
    pub(crate) async fn update_manifest_for_index(
        &self,
        source: &IndexBuildSource,
        updated: FileMeta,
    ) -> Result<IndexPublication> {
        let manager = self.manifest_manager.write().await;
        let manifest = manager.manifest();
        let current_state = self.current_state();
        if !matches!(
            current_state,
            RegionRoleState::Leader(RegionLeaderState::Writable)
                | RegionRoleState::Leader(RegionLeaderState::Downgrading)
        ) || manager.is_stopped()
        {
            return Ok(IndexPublication::Stale(
                IndexPublicationStale::SourceChanged,
            ));
        }

        if manifest
            .files
            .get(&source.file_meta.file_id)
            .map(AsRef::as_ref)
            != Some(&source.file_meta)
        {
            return Ok(IndexPublication::Stale(
                IndexPublicationStale::SourceChanged,
            ));
        }

        if manifest.metadata.schema_version != source.schema_version {
            return Ok(IndexPublication::Stale(
                IndexPublicationStale::SchemaChanged,
            ));
        }

        // Only index metadata is allowed to change in this publication.
        let mut committed = source.file_meta.clone();
        committed.available_indexes = updated.available_indexes;
        committed.indexes = updated.indexes;
        committed.json_path_index_skips = updated.json_path_index_skips;
        committed.index_file_size = updated.index_file_size;
        committed.index_version = updated.index_version;

        let edit = crate::manifest::action::RegionEdit {
            files_to_add: vec![committed.clone().into()],
            files_to_remove: Vec::new(),
            timestamp_ms: Some(chrono::Utc::now().timestamp_millis()),
            flushed_sequence: None,
            flushed_entry_id: None,
            committed_sequence: None,
            compaction_time_window: None,
            ..Default::default()
        };
        let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit));
        let manifest_version = self.update_and_fire(manager, action_list, false).await?;

        Ok(IndexPublication::Committed {
            manifest_version,
            file_meta: committed,
        })
    }

    /// Publishes an edit of the pending tails `expected` by `editor`, if the region is still a
    /// writable leader whose manifest records exactly those tails.
    ///
    /// Without conditional publication, a discard is busy while a replay's earlier update has an
    /// uncertain result, since it may be in storage and the discard would record the replayed
    /// tails again. A replay's update is uncertain from before its write until it commits; an
    /// attempt that fails without saving anything keeps the uncertainty of the attempts before
    /// it. With conditional publication the next update reuses the version of an uncertain
    /// one, so a discard over a saved update conflicts and the region reloads instead.
    pub(crate) async fn update_manifest_for_tails(
        &self,
        expected: &[PendingTail],
        action_list: RegionMetaActionList,
        editor: TailsEditor,
    ) -> Result<TailPublication> {
        let mut manager = self.manifest_manager.write().await;
        match self.current_state() {
            RegionRoleState::Leader(RegionLeaderState::Writable) => {}
            RegionRoleState::Leader(RegionLeaderState::Altering | RegionLeaderState::Editing) => {
                return Ok(TailPublication::Busy);
            }
            _ => return Ok(TailPublication::Stale),
        }
        if manager.manifest().pending_tails != expected {
            return Ok(TailPublication::Stale);
        }
        let tracks_uncertainty = !manager.is_conditional_publication();
        let was_uncertain = match editor {
            // Set under the lock before the write, so no discard commits between a saved write
            // and its error.
            TailsEditor::Replay if tracks_uncertainty => self
                .replay_publication_uncertain
                .swap(true, Ordering::Relaxed),
            TailsEditor::Discard
                if tracks_uncertainty
                    && self.replay_publication_uncertain.load(Ordering::Relaxed) =>
            {
                return Ok(TailPublication::Busy);
            }
            _ => false,
        };
        // A region that awaits its Leader lease commits a replay of its tails, not a discard.
        let result = match editor {
            TailsEditor::Replay => {
                match self.write_locked(&mut manager, action_list, false).await {
                    Ok(pending) => Ok(self.unlock_and_fire(manager, pending).await),
                    Err(e) => Err(e),
                }
            }
            TailsEditor::Discard => self.update_and_fire(manager, action_list, false).await,
        };
        if editor == TailsEditor::Replay && tracks_uncertainty {
            match &result {
                Ok(_) => self
                    .replay_publication_uncertain
                    .store(false, Ordering::Relaxed),
                // This attempt saved nothing, but an earlier one may have.
                Err(e) if !e.may_have_persisted_manifest_update() => self
                    .replay_publication_uncertain
                    .store(was_uncertain, Ordering::Relaxed),
                Err(_) => {}
            }
        }
        Ok(TailPublication::Committed(result?))
    }

    /// Commits the empty edit a catchup makes before the region becomes writable, as the version
    /// after the manifest the region holds when it commits. A writer that committed other content
    /// at that version conflicts with it. Two catchups that start from the same manifest version
    /// commit the same content, so they are not told apart. Only a manifest published
    /// conditionally detects a conflict, so without conditional publication it commits nothing.
    ///
    /// The region commits as a Follower, which needs no valid Leader deadline, so the commit
    /// skips the deadline check. Like a commit of a region that awaits its Leader lease, it
    /// starts no checkpoint and applies only if no checkpoint covers its version. A conflict
    /// leaves the region and its manifest manager as they are: the next catchup reopens the
    /// region from the newer manifest. A stopped region commits nothing.
    ///
    /// Fails if `abandoned` reports that nobody waits for the catchup any more; the caller must
    /// then not make the region writable. The check runs once, under the manifest lock: right
    /// before the commit or, without conditional publication, before this returns. In the latter
    /// case the caller's steps up to the promotion (for a catchup again, registering the
    /// replacement) follow the check.
    ///
    /// Returns the receipt of the manifest hook, which the caller fires once it holds no manifest
    /// lock, or None if it committed nothing.
    pub(crate) async fn commit_catchup(
        &self,
        abandoned: impl FnOnce() -> bool,
    ) -> Result<Option<PendingManifestHook>> {
        let mut manager = self.manifest_manager.write().await;
        if !manager.is_conditional_publication() {
            let region_id = manager.manifest().metadata.region_id;
            ensure!(!abandoned(), CatchupAbandonedSnafu { region_id });
            return Ok(None);
        }
        self.commit_catchup_locked(&mut manager, RegionEdit::default(), abandoned)
            .await
            .map(Some)
    }

    /// Commits the catchup of a region whose manifest is published conditionally as
    /// [Self::commit_catchup] does, with `edit` and under the caller's manifest write lock. The
    /// caller decides whether the region's worker applies `edit` to the region's version.
    pub(crate) async fn commit_catchup_locked(
        &self,
        manager: &mut RegionManifestManager,
        edit: RegionEdit,
        abandoned: impl FnOnce() -> bool,
    ) -> Result<PendingManifestHook> {
        let region_id = manager.manifest().metadata.region_id;
        let state = self.current_state();
        ensure!(
            state == RegionRoleState::Follower,
            RegionStateSnafu {
                region_id,
                state,
                expect: RegionRoleState::Follower,
            }
        );
        ensure!(!self.is_reload_pending(), RegionBusySnafu { region_id });
        // A stop marks the region before it waits for this lock to stop the manager.
        ensure!(!self.is_stopped(), RegionStoppedSnafu { region_id });
        // The migration may have rolled back since the caller of the catchup gave up.
        ensure!(!abandoned(), CatchupAbandonedSnafu { region_id });
        let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit));
        let action_list_for_hook = self.hook.as_ref().map(|_| action_list.clone());
        let version = manager
            .update_with_verification(action_list, false, false, || true)
            .await?;
        let pending = PendingManifestHook::new(
            region_id,
            action_list_for_hook,
            version,
            self.hook.clone(),
            false,
        );
        Ok(pending)
    }

    /// Performs a manifest write under a caller-held write lock and returns a
    /// [`PendingManifestHook`] to [`fire`](PendingManifestHook::fire) after
    /// dropping the lock. It is the checked entry of the shared write
    /// `write_locked`, which a replay of pending tails calls without the check;
    /// the end of staging commits through [`Self::commit_staged_locked`] instead.
    ///
    /// Fails an update that is not staged while the region [awaits its Leader
    /// lease](Self::awaits_leader_lease) and is not downgrading. Does not
    /// validate state or edit applicability — the caller must do so while still
    /// holding the lock (see `update_manifest_with_state_check` and
    /// `MitoRegion::persist_backfilled_metadata_locked`).
    pub(crate) async fn update_locked(
        &self,
        manager: &mut RegionManifestManager,
        action_list: RegionMetaActionList,
        is_staging: bool,
    ) -> Result<PendingManifestHook> {
        if !is_staging {
            self.ensure_leader_lease_or_downgrading(manager.manifest().metadata.region_id)?;
        }
        self.write_locked(manager, action_list, is_staging).await
    }

    /// Performs the manifest write of [Self::update_locked] without its Leader lease check.
    async fn write_locked(
        &self,
        manager: &mut RegionManifestManager,
        action_list: RegionMetaActionList,
        is_staging: bool,
    ) -> Result<PendingManifestHook> {
        let region_id = manager.manifest().metadata.region_id;
        // Clone before `action_list` is moved into `update_with_verification`
        // so the hook still sees what was written.
        let action_list_for_hook = self.hook.as_ref().map(|_| action_list.clone());
        // A lease that ends the wait during the write does not lift the checks below.
        let awaited_leader_lease = self.awaits_leader_lease();
        // The final flush of a downgrading leader must not start cleanup after the downgrade
        // checkpoint barrier, nor may a region that awaits its Leader lease and may not own the
        // region yet.
        let allow_checkpoint = !is_staging
            && self.current_state() != RegionRoleState::Leader(RegionLeaderState::Downgrading)
            && !awaited_leader_lease;
        let version = self
            .commit_locked(manager, async |manager| {
                manager
                    .update_with_verification(action_list, is_staging, allow_checkpoint, || {
                        awaited_leader_lease || self.must_verify_commit()
                    })
                    .await
            })
            .await?;

        Ok(PendingManifestHook::new(
            region_id,
            action_list_for_hook,
            version,
            self.hook.clone(),
            is_staging,
        ))
    }

    /// Commits the staged actions of `manager` as one version under a caller-held write lock.
    /// Returns a [`PendingManifestHook`] to [`fire`](PendingManifestHook::fire) after dropping
    /// the lock, and the committed actions.
    pub(crate) async fn commit_staged_locked(
        &self,
        manager: &mut RegionManifestManager,
    ) -> Result<(PendingManifestHook, RegionMetaActionList)> {
        let region_id = manager.manifest().metadata.region_id;
        let (version, committed) = self
            .commit_locked(manager, async |manager| {
                manager.commit_staged(|| self.must_verify_commit()).await
            })
            .await?;
        let actions_for_hook = self.hook.as_ref().map(|_| committed.clone());

        let pending = PendingManifestHook::new(
            region_id,
            actions_for_hook,
            version,
            self.hook.clone(),
            false,
        );
        Ok((pending, committed))
    }

    /// Runs the manifest commit `commit` under a caller-held write lock. A writer past its
    /// Leader deadline may no longer hold the region, so in conditional publication it sends
    /// nothing; a commit that finds a newer manifest fences the region (see
    /// [Self::fence_for_reload]).
    async fn commit_locked<T>(
        &self,
        manager: &mut RegionManifestManager,
        commit: impl AsyncFnOnce(&mut RegionManifestManager) -> Result<T>,
    ) -> Result<T> {
        let region_id = manager.manifest().metadata.region_id;
        let result = match self.ensure_commit_deadline(manager) {
            Ok(()) => commit(manager).await,
            Err(error) => Err(error),
        };
        if let Err(e) = &result {
            error!(e; "Failed to update manifest, region_id: {}", region_id);
            if matches!(e, Error::ManifestVersionConflict { .. }) {
                self.fence_for_reload(manager, region_id).await;
            }
        }
        result
    }

    /// Checks the leader deadline for a conditionally published manifest.
    pub(crate) fn ensure_commit_deadline(&self, manager: &RegionManifestManager) -> Result<()> {
        ensure!(
            !manager.is_conditional_publication() || !self.is_leader_lease_expired(),
            RegionLeaseExpiredSnafu {
                region_id: manager.manifest().metadata.region_id
            }
        );
        Ok(())
    }

    /// Returns whether the region holds a current Leader lease or does not require one.
    pub(crate) fn has_valid_leader_lease(&self) -> bool {
        !self.node_lease.is_enabled() || !self.must_verify_commit()
    }

    /// Returns whether a commit, once written, checks that no checkpoint covers its version: a
    /// region past its Leader deadline may no longer hold the region, and one that [awaits its
    /// Leader lease](Self::awaits_leader_lease) may not hold it yet, so either may have written a
    /// version name that checkpoint cleanup freed.
    fn must_verify_commit(&self) -> bool {
        self.is_leader_lease_expired() || self.awaits_leader_lease()
    }

    /// Returns whether the region's Leader deadline has passed. No deadline counts as passed.
    fn is_leader_lease_expired(&self) -> bool {
        self.node_lease.now() >= self.leader_deadline.get()
    }

    /// Fences a region whose manifest another writer has advanced, under the caller's manifest
    /// lock: later commits fail, and the region stays a Follower that no promotion changes until
    /// the worker replaces it with an instance reloaded from the new manifest.
    pub(crate) async fn fence_for_reload(
        &self,
        manager: &mut RegionManifestManager,
        region_id: RegionId,
    ) {
        manager.stop().await;
        // Marked before the role change, so a promotion in between cannot make it writable again.
        self.promotion_fence.lock().unwrap().reload_pending = true;
        self.set_role(RegionRole::Follower, region_id);
        warn!("Region {region_id} is fenced until it is reloaded");
    }

    /// Returns whether the region waits for a reload, see [Self::fence_for_reload].
    pub(crate) fn is_reload_pending(&self) -> bool {
        self.promotion_fence.lock().unwrap().reload_pending
    }

    /// Marks the reload pending without the role change that follows it in
    /// [Self::fence_for_reload].
    #[cfg(test)]
    pub(crate) fn set_reload_pending(&self) {
        self.promotion_fence.lock().unwrap().reload_pending = true;
    }

    /// Returns whether a catchup runs on this instance, see [Self::begin_catchup]. An instance a
    /// catchup replaced keeps the flag set, so it is read on the registered instance.
    pub(crate) fn is_catching_up(&self) -> bool {
        self.promotion_fence.lock().unwrap().catching_up
    }

    /// Ignores the promotions issued before now. The worker calls it on a reloaded instance, and
    /// on the replacement of a catchup again, when it replaces the old one, whose time a downgrade
    /// meanwhile raised instead.
    pub(crate) fn ignore_earlier_promotions(&self) {
        self.promotion_fence.lock().unwrap().downgrade_started_at = Instant::now();
    }

    /// Updates the manifest using a caller-held write lock, releases the lock,
    /// and then fires the manifest hook.
    ///
    /// Callers must perform state and applicability checks before calling this
    /// method so the checks and update remain in the same lock critical section.
    async fn update_and_fire(
        &self,
        mut manager: RwLockWriteGuard<'_, RegionManifestManager>,
        action_list: RegionMetaActionList,
        is_staging: bool,
    ) -> Result<ManifestVersion> {
        let pending = self
            .update_locked(&mut manager, action_list, is_staging)
            .await?;
        Ok(self.unlock_and_fire(manager, pending).await)
    }

    /// Releases the lock of the write that returned `pending`, then fires its hook.
    async fn unlock_and_fire(
        &self,
        manager: RwLockWriteGuard<'_, RegionManifestManager>,
        pending: PendingManifestHook,
    ) -> ManifestVersion {
        let region_id = manager.manifest().metadata.region_id;
        let version = pending.version();

        // Hook implementations may read the manifest or send region requests
        // that acquire this lock.
        drop(manager);

        if self.current_state() == RegionRoleState::Follower {
            warn!(
                "Region {} becomes follower while updating manifest which may cause inconsistency, manifest version: {version}",
                region_id
            );
        }

        pending.fire().await;
        version
    }

    async fn update_manifest_with_state_check(
        &self,
        action_list: RegionMetaActionList,
        is_staging: bool,
        check_state: impl FnOnce(RegionRoleState, RegionId) -> Result<()>,
    ) -> Result<ManifestVersion> {
        let manager = self.manifest_manager.write().await;
        let manifest = manager.manifest();
        // Checks state inside the lock. This is to ensure that we won't update the manifest
        // after `set_readonly_gracefully()` is called.
        check_state(self.current_state(), manifest.metadata.region_id)?;
        Self::validate_edit_actions(&manifest, &action_list)?;
        self.update_and_fire(manager, action_list, is_staging).await
    }

    fn validate_edit_actions(
        manifest: &RegionManifest,
        action_list: &RegionMetaActionList,
    ) -> Result<()> {
        for action in &action_list.actions {
            // Checks whether the edit is still applicable.
            let RegionMetaAction::Edit(edit) = &action else {
                continue;
            };

            // Checks whether the region is truncated.
            let Some(truncated_entry_id) = manifest.truncated_entry_id else {
                continue;
            };

            // This is an edit from flush.
            if let Some(flushed_entry_id) = edit.flushed_entry_id {
                // A flush edit is valid after truncate in two cases:
                // 1. `flushed_entry_id` moves past `truncated_entry_id`, meaning it definitely
                //    flushed data newer than the truncate point.
                // 2. `flushed_entry_id` equals `truncated_entry_id`, but `flushed_sequence`
                //    increases. This happens in skip-WAL tables where entry id can stay at 0,
                //    while sequence still advances for post-truncate writes.
                //
                // We still reject stale flushes from before truncate:
                // if entry id is equal and sequence does not advance, the flush is outdated.
                let is_newer_entry = truncated_entry_id < flushed_entry_id;
                let is_same_entry_with_newer_sequence = truncated_entry_id == flushed_entry_id
                    && edit.flushed_sequence.is_some_and(|flushed_sequence| {
                        manifest.flushed_sequence < flushed_sequence
                    });

                ensure!(
                    is_newer_entry || is_same_entry_with_newer_sequence,
                    RegionTruncatedSnafu {
                        region_id: manifest.metadata.region_id,
                    }
                );
            }

            // This is an edit from compaction.
            if !edit.files_to_remove.is_empty() {
                // Input files of the compaction task has been truncated.
                for file in &edit.files_to_remove {
                    ensure!(
                        manifest.files.contains_key(&file.file_id),
                        RegionTruncatedSnafu {
                            region_id: manifest.metadata.region_id,
                        }
                    );
                }
            }
        }

        Ok(())
    }

    /// Raises the downgrade start time to now, then marks the region downgrading.
    pub(crate) fn begin_downgrade(&self, region_id: RegionId) {
        let mut fence = self.promotion_fence.lock().unwrap();
        fence.downgrade_started_at = Instant::now();
        self.set_role(RegionRole::DowngradingLeader, region_id);
    }

    /// Promotes the region to a writable leader unless a downgrade or a staging entry started
    /// after `issued_at`, a catchup runs on it, it waits for a reload or it was stopped.
    /// `promoted` is false if the promotion is ignored for one of these reasons; otherwise the
    /// role changes as [`Self::set_role`] allows.
    /// `ended_wait` tells whether this lease ended the region's wait for its Leader lease. A lease
    /// ignored for a downgrade, a staging entry or a catchup ends no wait.
    pub(crate) fn promote_unless_downgrade_started_after(
        &self,
        issued_at: Instant,
        region_id: RegionId,
    ) -> LeaderLeasePromotion {
        // A writable leader that received its Leader lease needs no change and takes no lock. One
        // that awaits it takes the lock, so a catchup either demotes it first or finds the wait
        // ended, see `begin_catchup`; a staging leader is promoted below.
        if self.current_state() == RegionRoleState::Leader(RegionLeaderState::Writable)
            && self.leader_lease_received()
        {
            return LeaderLeasePromotion {
                promoted: true,
                ended_wait: None,
                replaced: None,
            };
        }
        let fence = self.promotion_fence.lock().unwrap();
        if issued_at < fence.downgrade_started_at
            || issued_at < fence.staging_started_at
            || fence.catching_up
        {
            return LeaderLeasePromotion {
                promoted: false,
                ended_wait: None,
                replaced: None,
            };
        }
        let ended_wait = self.record_leader_lease(issued_at);
        let promotion = self.promote_unless_reload_pending(&fence, region_id, false);
        LeaderLeasePromotion {
            promoted: promotion.promoted,
            ended_wait,
            replaced: promotion.replaced,
        }
    }

    /// Promotes a region that caught up to a writable leader and ends its catchup, recording the
    /// catchup's `candidate_lease_id`. Returns false if the region waits for a reload or was
    /// stopped.
    pub(crate) fn promote_after_catchup(
        &self,
        region_id: RegionId,
        candidate_lease_id: Option<u64>,
    ) -> bool {
        let mut fence = self.promotion_fence.lock().unwrap();
        fence.catching_up = false;
        let promoted = self
            .promote_unless_reload_pending(&fence, region_id, true)
            .promoted;
        if promoted {
            fence.promoted_by = candidate_lease_id;
        }
        promoted
    }

    /// Returns whether the region was stopped, so no catchup promotes it.
    pub(crate) fn is_stopped(&self) -> bool {
        self.promotion_fence.lock().unwrap().stopped
    }

    /// Begins a catchup with `candidate_lease_id` unless the region is writable (a writable or
    /// staging leader, as [MitoRegion::is_writable]) and does not
    /// [await its Leader lease](Self::awaits_leader_lease), and returns whether the region awaits
    /// its Leader lease and, if so, whether the catchup repeats the catchup that promoted it
    /// ([AwaitedPromotion]), None if it begins none. Until the catchup ends, Leader leases do not
    /// promote the region and end no wait, see [Self::promote_after_catchup] and
    /// [Self::end_catchup]; the caller ends it on every path. A writable region is demoted to
    /// Follower and ignores the Leader leases sent before. A lease that ends the wait of a writable
    /// region holds the same lock.
    pub(crate) fn begin_catchup(
        &self,
        region_id: RegionId,
        candidate_lease_id: Option<u64>,
    ) -> Option<AwaitedPromotion> {
        let mut fence = self.promotion_fence.lock().unwrap();
        let writable = matches!(
            self.current_state(),
            RegionRoleState::Leader(RegionLeaderState::Writable | RegionLeaderState::Staging)
        );
        let awaits_leader_lease = self.awaits_leader_lease();
        if writable && !awaits_leader_lease {
            return None;
        }
        fence.catching_up = true;
        if writable {
            fence.downgrade_started_at = Instant::now();
            self.set_role(RegionRole::Follower, region_id);
        }
        // Registration generates a random nonzero candidate lease id. A matching id signals a
        // retry of the migration whose catchup promoted the region.
        Some(if !awaits_leader_lease {
            AwaitedPromotion::NoPendingPromotion
        } else if candidate_lease_id.is_some() && candidate_lease_id == fence.promoted_by {
            AwaitedPromotion::SameMigration
        } else {
            AwaitedPromotion::OtherOrUnknownMigration
        })
    }

    /// Records a StagingLeader lease as [Self::record_leader_lease] does, unless a catchup runs on
    /// the region.
    pub(crate) fn record_staging_leader_lease(&self, issued_at: Instant) -> Option<Duration> {
        let fence = self.promotion_fence.lock().unwrap();
        if fence.catching_up {
            return None;
        }
        self.record_leader_lease(issued_at)
    }

    /// Demotes the region to a follower for a lease the metasrv granted to it as the candidate of
    /// a migration, unless the region [awaits its Leader lease](Self::awaits_leader_lease) (a
    /// catchup of the migration promoted it, and the route switch that follows grants that lease;
    /// after a rollback, the lease may belong to the next migration, whose catchup carries its
    /// own candidate lease id, see [Self::begin_catchup]). Returns the state this call replaced,
    /// None if it left the state unchanged.
    ///
    /// It holds the lock of [Self::promote_after_catchup], so a promotion is either seen or
    /// happens after the demotion.
    pub(crate) fn demote_candidate(&self, region_id: RegionId) -> Option<RegionRoleState> {
        let _fence = self.promotion_fence.lock().unwrap();
        if self.awaits_leader_lease() {
            return None;
        }
        self.set_role(RegionRole::Follower, region_id)
    }

    /// Ends a catchup that does not promote the region, so the next Leader lease promotes it.
    pub(crate) fn end_catchup(&self) {
        self.promotion_fence.lock().unwrap().catching_up = false;
    }

    /// Makes the region wait for its Leader lease as a catchup on a node whose writes need a lease
    /// does, without a catchup: it keeps the memtable and enables the node lease the engine
    /// shares.
    #[cfg(test)]
    pub(crate) fn start_leader_lease_wait_for_test(
        &self,
        region_id: RegionId,
        candidate_lease_id: Option<u64>,
    ) {
        self.node_lease.enable();
        self.leader_deadline
            .extend(Instant::now() + Duration::from_secs(60));
        assert!(self.promote_after_catchup(region_id, candidate_lease_id));
        assert!(self.awaits_leader_lease());
    }

    /// Marks the region stopped as [MitoRegion::stop] does before it stops the manifest manager.
    #[cfg(test)]
    pub(crate) fn mark_stopped_for_test(&self) {
        self.promotion_fence.lock().unwrap().stopped = true;
        self.stopped.cancel();
    }

    /// Promotes the region unless it waits for a reload or was stopped. The caller holds the fence
    /// lock.
    fn promote_unless_reload_pending(
        &self,
        fence: &PromotionFence,
        region_id: RegionId,
        by_catchup: bool,
    ) -> Promotion {
        if fence.reload_pending || fence.stopped {
            return Promotion {
                promoted: false,
                replaced: None,
            };
        }
        if by_catchup {
            // Before the role, so a lease that finds the region writable compares with it.
            self.catchup_promoted_at
                .store(lease_nanos(Instant::now()).max(1), Ordering::Relaxed);
        }
        Promotion {
            promoted: true,
            replaced: self.set_role(RegionRole::Leader, region_id),
        }
    }

    /// Counts an applied Leader lease (or StagingLeader lease, on a node whose writes need a lease)
    /// of a heartbeat sent at `issued_at` as received since the
    /// last catchup promotion. A heartbeat sent before the promotion does not count: its lease
    /// may have been granted before an earlier downgrade of this node, which
    /// [Self::record_staging_leader_lease] does not check, and the lease of the next heartbeat
    /// counts instead. On a node whose writes need a lease, returns how long the region
    /// [awaited](Self::awaits_leader_lease) its Leader lease if this lease ended the wait: of the
    /// leases that apply together, only the one that ends it returns it.
    pub(crate) fn record_leader_lease(&self, issued_at: Instant) -> Option<Duration> {
        let promoted_at = self.catchup_promoted_at.load(Ordering::Relaxed);
        if promoted_at == 0 || lease_nanos(issued_at) < promoted_at {
            return None;
        }
        self.end_leader_lease_wait(promoted_at)
    }

    /// Ends the wait of the catchup promotion at `promoted_at` if no other lease ended it since
    /// it was read, and returns what [Self::record_leader_lease] returns for the lease that ends it.
    fn end_leader_lease_wait(&self, promoted_at: u64) -> Option<Duration> {
        self.catchup_promoted_at
            .compare_exchange(promoted_at, 0, Ordering::Relaxed, Ordering::Relaxed)
            .ok()?;
        self.node_lease
            .is_enabled()
            .then(|| Duration::from_nanos(lease_nanos(Instant::now()).saturating_sub(promoted_at)))
    }

    /// Returns whether the region is a leader that no longer awaits its Leader lease. It reads both
    /// under the fence lock, under which a catchup demotes and promotes the region and a lease ends
    /// its wait. The changes made without the lock only demote the region, move it between leader
    /// states, skip a leader whose lease came, or promote it directly before ending its wait, so no
    /// read sees an instance a catchup touched as confirmed before a lease confirms it.
    pub(crate) fn is_confirmed_leader(&self) -> bool {
        let _fence = self.promotion_fence.lock().unwrap();
        self.current_state() != RegionRoleState::Follower && !self.awaits_leader_lease()
    }

    /// Returns whether a Leader lease (or a StagingLeader lease, on a node whose writes need a
    /// lease) of a heartbeat sent after the last catchup promotion applied, or no catchup promoted
    /// the region.
    pub(crate) fn leader_lease_received(&self) -> bool {
        self.catchup_promoted_at.load(Ordering::Relaxed) == 0
    }

    /// Returns whether the region, on a node whose writes need a lease, still waits for the
    /// Leader or StagingLeader lease that follows its catchup promotion, whatever its role is
    /// now. Until that lease nothing confirms that it owns the region, even if the route already
    /// points to it, so it commits nothing but replayed tails and what it commits while
    /// downgrading, and starts no work that only such a commit could finish.
    pub(crate) fn awaits_leader_lease(&self) -> bool {
        self.node_lease.is_enabled() && !self.leader_lease_received()
    }

    /// Fails a manifest commit of a region that [awaits its Leader lease](Self::awaits_leader_lease),
    /// unless the region is downgrading: a downgrade is asked only of the leader in the route.
    /// A commit calls it under the manifest lock before it sends anything; a request that would
    /// flush first calls it before it schedules the flush, and an index build before it starts.
    /// It reads atomics only.
    pub(crate) fn ensure_leader_lease_or_downgrading(&self, region_id: RegionId) -> Result<()> {
        ensure!(
            !self.refuses_commits_awaiting_leader_lease(),
            RegionLeaseNotReceivedSnafu { region_id }
        );
        Ok(())
    }

    /// Returns whether [Self::ensure_leader_lease_or_downgrading] fails.
    pub(crate) fn refuses_commits_awaiting_leader_lease(&self) -> bool {
        self.awaits_leader_lease()
            && self.current_state() != RegionRoleState::Leader(RegionLeaderState::Downgrading)
    }

    /// Sets the [`RegionRole`] following [next_state]. Leaving staging or becoming a follower
    /// clears the staging partition info.
    ///
    /// Returns the state this call replaced, None if it left the state unchanged. It comes from
    /// the atomic operation that replaced it.
    pub(crate) fn set_role(
        &self,
        next_role: RegionRole,
        region_id: RegionId,
    ) -> Option<RegionRoleState> {
        let updated =
            self.state
                .fetch_update(|current| match next_state(current.role(), next_role) {
                    RoleTransition::To(next) => Some(ManifestState::new(next)),
                    RoleTransition::Keep | RoleTransition::Refuse => None,
                });
        match updated {
            Ok(previous) => {
                let previous = previous.role();
                // A follower is in no staging session, including a staged edit or a staging
                // entry that has already recorded its partition info.
                if previous == RegionRoleState::Leader(RegionLeaderState::Staging)
                    || next_role == RegionRole::Follower
                {
                    self.clear_staging_partition_info();
                }
                info!(
                    "Convert region {} to {}, previous role state: {:?}",
                    region_id, next_role, previous
                );
                Some(previous)
            }
            Err(current) => {
                match next_state(current.role(), next_role) {
                    RoleTransition::Refuse => warn!(
                        "Failed to convert region {} to {}, current role state: {:?}",
                        region_id,
                        next_role,
                        current.role()
                    ),
                    RoleTransition::Keep if next_role == RegionRole::StagingLeader => info!(
                        "Ignore direct conversion of region {} to staging leader; staging requires the dedicated workflow",
                        region_id
                    ),
                    _ => {}
                }
                None
            }
        }
    }

    /// Returns whether the region publishes its manifest by conditional create.
    pub(crate) fn is_conditional_publication(&self) -> bool {
        self.conditional_publication
    }

    /// Returns the normal manifest of the region.
    pub(crate) async fn manifest(&self) -> Arc<crate::manifest::action::RegionManifest> {
        self.manifest_manager.read().await.manifest()
    }

    /// Returns the staging manifest of the region.
    pub(crate) async fn staging_manifest(
        &self,
    ) -> Option<Arc<crate::manifest::action::RegionManifest>> {
        self.manifest_manager.read().await.staging_manifest()
    }
}

pub(crate) type ManifestContextRef = Arc<ManifestContext>;

/// The state that decides whether a promotion to Leader applies.
#[derive(Debug)]
struct PromotionFence {
    /// When the region last began a downgrade. A promotion issued before it does not apply.
    ///
    /// It starts at creation time, so promotions issued before the region was opened or reopened
    /// do not apply. A context that replaces this one after a close or reopen is created after
    /// its last downgrade began. A reloaded one is created while this one is still registered, so
    /// it raises the time when it replaces this one.
    downgrade_started_at: Instant,
    /// When the region last began entering staging. A promotion issued before it does not apply:
    /// metasrv marks the route staging before it asks the region to enter staging, so a Leader
    /// lease from an earlier heartbeat may predate the staging route and would end staging.
    staging_started_at: Instant,
    /// Identifies each staging entry even if the clock has not advanced. A direct promotion to
    /// StagingLeader starts a new session without changing the heartbeat fence above.
    staging_session: u64,
    /// Whether another writer advanced the manifest, so this instance stays a Follower until a
    /// reload replaces it.
    reload_pending: bool,
    /// Whether a catchup runs on this instance. Until it ends, a Leader lease does not promote
    /// the region: only the catchup's own promotion does.
    catching_up: bool,
    /// Whether the region was stopped (closed, dropped or its worker cleaned up), so no promotion
    /// applies. The manifest manager also knows it, but a promotion decides under this lock only.
    stopped: bool,
    /// The candidate lease id of the catchup that last promoted the region;
    /// [ManifestContext::begin_catchup] reads it only while the region awaits that promotion's
    /// Leader lease.
    promoted_by: Option<u64>,
}

/// Whether a catchup that began on a region repeats the catchup whose promotion's Leader lease
/// the region awaits, see [ManifestContext::begin_catchup].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AwaitedPromotion {
    /// The region awaits no Leader lease.
    NoPendingPromotion,
    /// The catchup carries the candidate lease id recorded by the pending promotion.
    SameMigration,
    /// The catchup carries another id or none: one of a migration after a rolled-back one, or of
    /// a migration recovered after a metasrv leader change, which registers a new id.
    OtherOrUnknownMigration,
}

/// Regions indexed by ids.
#[derive(Debug, Default)]
pub(crate) struct RegionMap {
    regions: RwLock<HashMap<RegionId, MitoRegionRef>>,
}

impl RegionMap {
    /// Returns true if the region exists.
    pub(crate) fn is_region_exists(&self, region_id: RegionId) -> bool {
        let regions = self.regions.read().unwrap();
        regions.contains_key(&region_id)
    }

    /// Inserts a new region into the map.
    pub(crate) fn insert_region(&self, region: MitoRegionRef) {
        let mut regions = self.regions.write().unwrap();
        regions.insert(region.region_id, region);
    }

    /// Gets region by region id.
    pub(crate) fn get_region(&self, region_id: RegionId) -> Option<MitoRegionRef> {
        let regions = self.regions.read().unwrap();
        regions.get(&region_id).cloned()
    }

    /// Gets writable region by region id.
    ///
    /// Returns error if the region does not exist or is readonly.
    pub(crate) fn writable_region(&self, region_id: RegionId) -> Result<MitoRegionRef> {
        let region = self
            .get_region(region_id)
            .context(RegionNotFoundSnafu { region_id })?;
        ensure!(
            region.is_writable(),
            RegionStateSnafu {
                region_id,
                state: region.state(),
                expect: RegionRoleState::Leader(RegionLeaderState::Writable),
            }
        );
        Ok(region)
    }

    /// Gets readonly region by region id.
    ///
    /// Returns error if the region does not exist or is writable.
    pub(crate) fn follower_region(&self, region_id: RegionId) -> Result<MitoRegionRef> {
        let region = self
            .get_region(region_id)
            .context(RegionNotFoundSnafu { region_id })?;
        ensure!(
            region.is_follower(),
            RegionStateSnafu {
                region_id,
                state: region.state(),
                expect: RegionRoleState::Follower,
            }
        );

        Ok(region)
    }

    /// Gets region by region id.
    ///
    /// Calls the callback if the region does not exist.
    pub(crate) fn get_region_or<F: OnFailure>(
        &self,
        region_id: RegionId,
        cb: &mut F,
    ) -> Option<MitoRegionRef> {
        match self
            .get_region(region_id)
            .context(RegionNotFoundSnafu { region_id })
        {
            Ok(region) => Some(region),
            Err(e) => {
                cb.on_failure(e);
                None
            }
        }
    }

    /// Gets writable region by region id.
    ///
    /// Calls the callback if the region does not exist or is readonly.
    pub(crate) fn writable_region_or<F: OnFailure>(
        &self,
        region_id: RegionId,
        cb: &mut F,
    ) -> Option<MitoRegionRef> {
        match self.writable_region(region_id) {
            Ok(region) => Some(region),
            Err(e) => {
                cb.on_failure(e);
                None
            }
        }
    }

    /// Gets writable non-staging region by region id.
    ///
    /// Returns error if the region does not exist, is readonly, or is in staging mode.
    pub(crate) fn writable_non_staging_region(&self, region_id: RegionId) -> Result<MitoRegionRef> {
        let region = self.writable_region(region_id)?;
        if region.is_staging() {
            return Err(crate::error::RegionStateSnafu {
                region_id,
                state: region.state(),
                expect: RegionRoleState::Leader(RegionLeaderState::Writable),
            }
            .build());
        }
        Ok(region)
    }

    /// Gets staging region by region id.
    ///
    /// Returns error if the region does not exist or is not in staging state.
    pub(crate) fn staging_region(&self, region_id: RegionId) -> Result<MitoRegionRef> {
        let region = self
            .get_region(region_id)
            .context(RegionNotFoundSnafu { region_id })?;
        ensure!(
            region.is_staging(),
            RegionStateSnafu {
                region_id,
                state: region.state(),
                expect: RegionRoleState::Leader(RegionLeaderState::Staging),
            }
        );
        Ok(region)
    }

    /// Gets flushable region by region id.
    ///
    /// Returns error if the region does not exist or not flushable.
    pub(crate) fn flushable_region(&self, region_id: RegionId) -> Result<MitoRegionRef> {
        let region = self
            .get_region(region_id)
            .context(RegionNotFoundSnafu { region_id })?;
        ensure!(
            region.is_flushable(),
            FlushableRegionStateSnafu {
                region_id,
                state: region.state(),
            }
        );
        Ok(region)
    }

    /// Remove region by id.
    pub(crate) fn remove_region(&self, region_id: RegionId) -> Option<MitoRegionRef> {
        let mut regions = self.regions.write().unwrap();
        regions.remove(&region_id)
    }

    /// List all regions.
    pub(crate) fn list_regions(&self) -> Vec<MitoRegionRef> {
        let regions = self.regions.read().unwrap();
        regions.values().cloned().collect()
    }

    /// Returns identities for work that must not pin queued regions.
    pub(crate) fn region_weak_refs(&self) -> Vec<Weak<MitoRegion>> {
        self.regions
            .read()
            .unwrap()
            .values()
            .map(Arc::downgrade)
            .collect()
    }

    /// Clear the map.
    pub(crate) fn clear(&self) {
        self.regions.write().unwrap().clear();
    }
}

pub(crate) type RegionMapRef = Arc<RegionMap>;

/// Opening regions
#[derive(Debug, Default)]
pub(crate) struct OpeningRegions {
    regions: RwLock<HashMap<RegionId, Vec<OptionOutputTx>>>,
}

impl OpeningRegions {
    /// Registers `sender` for an opening region; Otherwise, it returns `None`.
    pub(crate) fn wait_for_opening_region(
        &self,
        region_id: RegionId,
        sender: OptionOutputTx,
    ) -> Option<OptionOutputTx> {
        let mut regions = self.regions.write().unwrap();
        match regions.entry(region_id) {
            Entry::Occupied(mut senders) => {
                senders.get_mut().push(sender);
                None
            }
            Entry::Vacant(_) => Some(sender),
        }
    }

    /// Returns true if the region exists.
    pub(crate) fn is_region_exists(&self, region_id: RegionId) -> bool {
        let regions = self.regions.read().unwrap();
        regions.contains_key(&region_id)
    }

    /// Inserts a new region into the map.
    pub(crate) fn insert_sender(&self, region: RegionId, sender: OptionOutputTx) {
        let mut regions = self.regions.write().unwrap();
        regions.insert(region, vec![sender]);
    }

    /// Remove region by id.
    pub(crate) fn remove_sender(&self, region_id: RegionId) -> Vec<OptionOutputTx> {
        let mut regions = self.regions.write().unwrap();
        regions.remove(&region_id).unwrap_or_default()
    }

    #[cfg(test)]
    pub(crate) fn sender_len(&self, region_id: RegionId) -> usize {
        let regions = self.regions.read().unwrap();
        if let Some(senders) = regions.get(&region_id) {
            senders.len()
        } else {
            0
        }
    }
}

pub(crate) type OpeningRegionsRef = Arc<OpeningRegions>;

/// The regions that are catching up.
#[derive(Debug, Default)]
pub(crate) struct CatchupRegions {
    regions: RwLock<HashSet<RegionId>>,
}

impl CatchupRegions {
    /// Returns true if the region exists.
    pub(crate) fn is_region_exists(&self, region_id: RegionId) -> bool {
        let regions = self.regions.read().unwrap();
        regions.contains(&region_id)
    }

    /// Inserts a new region into the set.
    pub(crate) fn insert_region(&self, region_id: RegionId) {
        let mut regions = self.regions.write().unwrap();
        regions.insert(region_id);
    }

    /// Remove region by id.
    pub(crate) fn remove_region(&self, region_id: RegionId) {
        let mut regions = self.regions.write().unwrap();
        regions.remove(&region_id);
    }
}

pub(crate) type CatchupRegionsRef = Arc<CatchupRegions>;

/// Manifest stats.
#[derive(Default, Debug, Clone)]
pub struct ManifestStats {
    metric: Option<RegionManifestSizeMetric>,
    pub(crate) total_manifest_size: Arc<AtomicU64>,
    pub(crate) manifest_version: Arc<AtomicU64>,
    pub(crate) file_removed_cnt: Arc<AtomicU64>,
}

impl ManifestStats {
    /// Creates an inactive descriptor; opening a region does not publish a series.
    pub(crate) fn with_region_metrics(region_id: RegionId) -> Self {
        Self {
            metric: Some(RegionManifestSizeMetric::new(region_id)),
            ..Default::default()
        }
    }

    pub(crate) fn metric(&self) -> Option<&RegionManifestSizeMetric> {
        self.metric.as_ref()
    }

    fn total_manifest_size(&self) -> u64 {
        self.total_manifest_size.load(Ordering::Relaxed)
    }

    fn manifest_version(&self) -> u64 {
        self.manifest_version.load(Ordering::Relaxed)
    }

    fn file_removed_cnt(&self) -> u64 {
        self.file_removed_cnt.load(Ordering::Relaxed)
    }
}

/// Parses the partition expression from a JSON string.
pub fn parse_partition_expr(partition_expr_str: Option<&str>) -> Result<Option<PartitionExpr>> {
    match partition_expr_str {
        None => Ok(None),
        Some("") => Ok(None),
        Some(json_str) => {
            let expr = partition::expr::PartitionExpr::from_json_str(json_str)
                .with_context(|_| InvalidPartitionExprSnafu { expr: json_str })?;
            Ok(expr)
        }
    }
}

/// Columns requiring allocations or snapshots during an inspection scan.
#[derive(Clone, Copy)]
pub(crate) struct ManifestSstProjection {
    visible: bool,
    table_dir: bool,
    file_id: bool,
    file_path: bool,
    index_file_path: bool,
    partition_expr: bool,
    primary_key_min: bool,
    primary_key_max: bool,
}

impl ManifestSstProjection {
    /// Selects columns by index in [`ManifestSstEntry::schema`]; `None` selects all columns.
    pub(crate) fn new(projection: Option<&[usize]>) -> Self {
        let schema = ManifestSstEntry::schema();
        let included = |name: &str| {
            projection.is_none_or(|indices| {
                indices.iter().any(|index| {
                    schema
                        .column_schemas()
                        .get(*index)
                        .is_some_and(|column| column.name == name)
                })
            })
        };
        Self {
            visible: included(sst_entry::VISIBLE),
            table_dir: included(sst_entry::TABLE_DIR),
            file_id: included(sst_entry::FILE_ID),
            file_path: included(sst_entry::FILE_PATH),
            index_file_path: included(sst_entry::INDEX_FILE_PATH),
            partition_expr: included(sst_entry::PARTITION_EXPR),
            primary_key_min: included(sst_entry::PRIMARY_KEY_MIN),
            primary_key_max: included(sst_entry::PRIMARY_KEY_MAX),
        }
    }
}

/// Applies supported file predicates before allocating an inspection row. Unknown
/// predicates and evaluation failures are left to the query's residual filter.
fn manifest_file_matches(meta: &FileMeta, filters: &MetadataFilter) -> bool {
    filters.matches(|column| {
        Some(match column {
            sst_entry::FILE_SIZE => ScalarValue::UInt64(Some(meta.file_size)),
            sst_entry::LEVEL => ScalarValue::UInt8(Some(meta.level)),
            sst_entry::NUM_ROWS => ScalarValue::UInt64(Some(meta.num_rows)),
            sst_entry::NUM_ROW_GROUPS => ScalarValue::UInt64(Some(meta.num_row_groups)),
            sst_entry::ORIGIN_REGION_ID => ScalarValue::UInt64(Some(meta.region_id.as_u64())),
            sst_entry::MIN_TS => ScalarValue::TimestampNanosecond(
                meta.time_range
                    .0
                    .convert_to(TimeUnit::Nanosecond)
                    .map(|ts| ts.value()),
                None,
            ),
            sst_entry::MAX_TS => ScalarValue::TimestampNanosecond(
                meta.time_range
                    .1
                    .convert_to(TimeUnit::Nanosecond)
                    .map(|ts| ts.value()),
                None,
            ),
            _ => return None,
        })
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use common_datasource::compression::CompressionType;
    use common_test_util::temp_dir::create_temp_dir;
    use crossbeam_utils::atomic::AtomicCell;
    use object_store::ObjectStore;
    use object_store::services::Fs;
    use store_api::logstore::provider::Provider;
    use store_api::metadata::RegionMetadataRef;
    use store_api::region_engine::RegionRole;
    use store_api::region_request::{PathType, StagingPartitionDirective};
    use store_api::storage::{FileId, RegionId};

    use crate::access_layer::AccessLayer;
    use crate::error::{Error, ManifestVersionConflictSnafu, Result, UnexpectedSnafu};
    use crate::manifest::action::{
        RegionChange, RegionEdit, RegionMetaAction, RegionMetaActionList, RegionPartitionExprChange,
    };
    use crate::manifest::manager::{RegionManifestManager, RegionManifestOptions};
    use crate::manifest::storage::delta_file;
    use crate::manifest::storage::staging::staging_manifest_path;

    use crate::compaction::progress::{ProgressSummary, TrackProgress};
    use crate::region::{
        CompactionProgressCache, IndexBuildSource, IndexPublication, IndexPublicationStale,
        ManifestContext, ManifestState, ManifestStats, MitoRegion, PromotionFence,
        RegionLeaderState, RegionRoleState, RegionStats, RoleTransition, StagingPartitionInfo,
        TailPublication, TailsEditor, next_state, progress_gate,
    };
    use crate::sst::FormatType;
    use crate::sst::file::{FileHandle, FileMeta};
    use crate::sst::index::intermediate::IntermediateManager;
    use crate::sst::index::puffin_manager::PuffinManagerFactory;
    use crate::test_util::scheduler_util::SchedulerEnv;
    use crate::test_util::version_util::VersionControlBuilder;
    use crate::time_provider::StdTimeProvider;

    #[test]
    fn test_manifest_file_predicates() {
        use common_recordbatch::filter::MetadataFilter;
        use common_time::Timestamp;
        use datafusion_common::ScalarValue;
        use datafusion_expr::{col, lit};
        let meta = super::FileMeta {
            file_size: 100,
            time_range: (
                Timestamp::new_millisecond(10),
                Timestamp::new_millisecond(20),
            ),
            ..Default::default()
        };
        for (expr, expected) in [
            (col("file_size").lt(lit(101u64)), true),
            (col("file_size").lt(lit(100u64)), false),
            (
                col("min_ts").eq(lit(ScalarValue::TimestampNanosecond(
                    Some(10_000_000),
                    None,
                ))),
                true,
            ),
            (
                col("max_ts").lt(lit(ScalarValue::TimestampNanosecond(
                    Some(20_000_000),
                    None,
                ))),
                false,
            ),
            (col("file_id").eq(lit("unknown")), true),
        ] {
            let filter = MetadataFilter::new(std::slice::from_ref(&expr));
            assert_eq!(
                super::manifest_file_matches(&meta, &filter),
                expected,
                "{expr}"
            );
        }
    }

    #[test]
    fn test_manifest_timestamp_overflow_is_null() {
        use common_recordbatch::filter::MetadataFilter;
        use common_time::Timestamp;
        use datafusion_expr::col;
        let meta = super::FileMeta {
            time_range: (
                Timestamp::new_second(i64::MAX),
                Timestamp::new_second(i64::MAX),
            ),
            ..Default::default()
        };
        let filter = MetadataFilter::new(&[col("min_ts").is_null()]);
        assert!(super::manifest_file_matches(&meta, &filter));
        let filter = MetadataFilter::new(&[col("max_ts").is_not_null()]);
        assert!(!super::manifest_file_matches(&meta, &filter));
    }

    #[test]
    fn test_region_state_lock_free() {
        assert!(AtomicCell::<ManifestState>::is_lock_free());
    }

    #[test]
    fn test_region_role_state_as_str() {
        assert_eq!("Follower", RegionRoleState::Follower.as_str());
        assert_eq!(
            "Leader(Writable)",
            RegionRoleState::Leader(RegionLeaderState::Writable).as_str()
        );
        assert_eq!(
            "Leader(Staging)",
            RegionRoleState::Leader(RegionLeaderState::Staging).as_str()
        );
        assert_eq!(
            "Leader(Downgrading)",
            RegionRoleState::Leader(RegionLeaderState::Downgrading).as_str()
        );
    }

    async fn build_test_region(env: &SchedulerEnv) -> MitoRegion {
        build_test_region_with_checkpoint_distance(env, 10).await
    }

    #[tokio::test]
    async fn test_storage_scan_releases_region_and_memtables() {
        let env = SchedulerEnv::new().await;
        let region = Arc::new(build_test_region(&env).await);
        let weak_region = Arc::downgrade(&region);
        let weak_memtables = Arc::downgrade(&region.version().memtables);
        MitoRegion::refresh_storage_stats_with(&weak_region, |id, ssts| {
            drop(region);
            assert!(weak_region.upgrade().is_none());
            assert!(weak_memtables.upgrade().is_none());
            ssts.statistics(id)
        });
    }

    #[tokio::test]
    async fn test_replayed_storage_stats_survive_older_scan() {
        let env = SchedulerEnv::new().await;
        let region = Arc::new(build_test_region(&env).await);
        let weak = Arc::downgrade(&region);
        MitoRegion::refresh_storage_stats_with(&weak, |id, ssts| {
            // A second refresh completes while the first one is scanning.
            MitoRegion::refresh_storage_stats(&weak);
            region.refresh_memtable_stats_after_replay();
            let mut stale = ssts.statistics(id);
            stale.num_rows += 1;
            stale
        });
        assert_eq!(
            region.heartbeat_statistic().num_rows,
            region.region_statistic().num_rows
        );
    }

    async fn build_test_region_with_checkpoint_distance(
        env: &SchedulerEnv,
        checkpoint_distance: u64,
    ) -> MitoRegion {
        let builder = VersionControlBuilder::new();
        let version_control = Arc::new(builder.build());
        let metadata = version_control.current().version.metadata.clone();

        let manager = RegionManifestManager::new(
            metadata.clone(),
            0,
            RegionManifestOptions {
                file_metadata_interner: Default::default(),
                manifest_dir: "".to_string(),
                object_store: env.access_layer.object_store().clone(),
                compress_type: CompressionType::Uncompressed,
                checkpoint_distance,
                remove_file_options: Default::default(),
                manifest_cache: None,
                conditional_publication: false,
            },
            FormatType::PrimaryKey,
            false,
            &Default::default(),
        )
        .await
        .unwrap();

        let manifest_ctx = Arc::new(ManifestContext::new(
            manager,
            RegionRoleState::Leader(RegionLeaderState::Writable),
            None,
            Default::default(),
        ));

        MitoRegion {
            region_id: metadata.region_id,
            compaction_state: Default::default(),
            version_control,
            access_layer: env.access_layer.clone(),
            manifest_ctx,
            file_purger: crate::test_util::new_noop_file_purger(),
            provider: Provider::noop_provider(),
            last_flush_millis: Default::default(),
            last_schedule_compaction_millis: Default::default(),
            time_provider: Arc::new(StdTimeProvider),
            topic_latest_entry_id: Default::default(),
            storage_stats: Default::default(),
            region_stats: RegionStats::new(),
            compaction_progress: Default::default(),
            progress_gate: crate::region::progress_gate(metadata.region_id),
            schema_resolver: Default::default(),
            stats: ManifestStats::default(),
        }
    }

    #[test]
    fn test_progress_cache_coalesces_changes() {
        // Ten layout changes while one task is queued start exactly one task.
        let mut cache = CompactionProgressCache {
            active: true,
            ..Default::default()
        };
        assert!(cache.mark_changed());
        for _ in 0..9 {
            assert!(!cache.mark_changed());
        }
        assert_eq!(10, cache.generation);
        assert!(cache.scheduled);
    }

    #[test]
    fn test_progress_cache_defers_during_a_compaction_batch() {
        let mut cache = CompactionProgressCache {
            active: true,
            ..Default::default()
        };
        cache.start_deferral(7);
        for _ in 0..5 {
            assert!(!cache.mark_changed());
        }
        assert!(!cache.scheduled);
        // A batch ends with exactly one merged refresh.
        assert!(cache.finish_deferral(7));
        assert!(cache.scheduled);
        // The summary the batch produced is published before the merge runs.
        let summary = ProgressSummary::converged();
        assert_eq!(
            Some(summary),
            cache.install(cache.generation, cache.epoch, Some(summary))
        );
        assert_eq!(Some(summary), cache.snapshot);
    }

    #[test]
    fn test_progress_cache_publishes_monotonically() {
        let mut cache = CompactionProgressCache {
            active: true,
            ..Default::default()
        };
        // The first change starts the task.
        assert!(cache.mark_changed());
        let generation = cache.generation;
        // A second change lands while the computation runs.
        assert!(!cache.mark_changed());
        let older = ProgressSummary {
            sample: TrackProgress {
                total_bytes: 100,
                pending_bytes: 100,
            },
            ..ProgressSummary::converged()
        };
        // The finished sample is still published, and the newer layout waits.
        assert_eq!(
            Some(older),
            cache.install(generation, cache.epoch, Some(older))
        );
        assert!(cache.scheduled);
        assert_eq!(Some(older), cache.snapshot);

        // Once the newest layout is installed the task stops.
        let newest = ProgressSummary::converged();
        assert_eq!(
            Some(newest),
            cache.install(cache.generation, cache.epoch, Some(newest))
        );
        assert!(!cache.scheduled);
        assert_eq!(Some(newest), cache.snapshot);
    }

    #[test]
    fn test_progress_cache_drops_a_superseded_policy() {
        let mut cache = CompactionProgressCache {
            active: true,
            ..Default::default()
        };
        assert!(cache.mark_changed());
        let (generation, epoch) = (cache.generation, cache.epoch);
        cache.invalidate_policy();
        // A summary computed under the old rules is dropped.
        assert_eq!(
            None,
            cache.install(generation, epoch, Some(ProgressSummary::converged()))
        );
        assert!(cache.scheduled);
        assert!(cache.snapshot.is_none());
    }

    #[tokio::test]
    async fn test_progress_gate_outlives_a_cancelled_waiter() {
        // Cancelling a query must not release the gate while its blocking
        // computation still runs, otherwise the next computation overlaps it.
        let region_id = RegionId::new(1, 1);
        let gate = progress_gate(region_id);
        let worker_gate = gate.clone();
        let (started_tx, started) = tokio::sync::oneshot::channel();
        let (release_tx, release) = std::sync::mpsc::channel::<()>();
        let task = tokio::spawn(async move {
            let guard = worker_gate.lock_owned().await;
            let _ = tokio::task::spawn_blocking(move || {
                let _guard = guard;
                let _ = started_tx.send(());
                let _ = release.recv();
            })
            .await;
        });
        started.await.unwrap();
        // Simulate a cancelled request: the outer future is dropped.
        task.abort();
        let mut second = tokio::spawn(async move {
            let _guard = gate.lock_owned().await;
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut second)
                .await
                .is_err(),
            "the gate was released while the computation still ran"
        );
        let _ = release_tx.send(());
        tokio::time::timeout(Duration::from_secs(5), second)
            .await
            .expect("the gate is released once the computation ends")
            .unwrap();
    }

    #[test]
    fn test_progress_gate_is_shared_per_region() {
        // A reopened instance must use the same gate as the replaced one.
        let region_id = RegionId::new(2, 3);
        let first = progress_gate(region_id);
        let second = progress_gate(region_id);
        assert!(Arc::ptr_eq(&first, &second));
        // A released gate is replaced instead of reused.
        drop(first);
        drop(second);
        let third = progress_gate(region_id);
        assert_eq!(1, Arc::strong_count(&third));
    }

    #[test]
    fn test_progress_cache_stops_after_a_failed_round() {
        // A failed computation must not retry the same generation: a persistent
        // metadata error would otherwise spin forever.
        let mut cache = CompactionProgressCache {
            active: true,
            ..Default::default()
        };
        assert!(cache.mark_changed());
        let (generation, epoch) = (cache.generation, cache.epoch);
        assert_eq!(None, cache.install(generation, epoch, None));
        assert!(!cache.scheduled);
        assert!(cache.snapshot.is_none());

        // The next layout event schedules one more attempt.
        assert!(cache.mark_changed());
        assert!(cache.scheduled);
    }

    #[test]
    fn test_progress_cache_deferral_is_plan_scoped() {
        let mut cache = CompactionProgressCache {
            active: true,
            ..Default::default()
        };
        cache.start_deferral(7);
        assert!(!cache.mark_changed());
        // Another plan's release must not end this plan's deferral.
        assert!(!cache.finish_deferral(8));
        assert!(!cache.scheduled);
        assert!(cache.finish_deferral(7));
        assert!(cache.scheduled);
    }

    #[test]
    fn test_progress_cache_reset_converges() {
        let mut cache = CompactionProgressCache {
            active: true,
            ..Default::default()
        };
        assert!(cache.mark_changed());
        let (generation, epoch) = (cache.generation, cache.epoch);
        let summary = cache.reset();
        assert_eq!(1.0, summary.overall);
        // A computation that started before the reset cannot overwrite it.
        assert_eq!(
            None,
            cache.install(generation, epoch, Some(ProgressSummary::converged()))
        );
        assert_eq!(Some(summary), cache.snapshot);
        assert_eq!(cache.generation, cache.published_generation);
    }

    #[tokio::test]
    async fn test_manifest_stream_does_not_pin_sst_handles() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use common_recordbatch::filter::MetadataFilter;
        use datafusion_expr::{col, lit};
        use futures::StreamExt;

        use super::ManifestSstProjection;
        use crate::sst::file::FileMeta;
        use crate::sst::file_purger::FilePurger;

        #[derive(Debug, Default)]
        struct CountingPurger(AtomicUsize);

        impl FilePurger for CountingPurger {
            fn purge_file(&self, _: FileMeta) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        for include_visible in [false, true] {
            let env = SchedulerEnv::new().await;
            let region = build_test_region(&env).await;
            let purger = Arc::new(CountingPurger::default());
            let files = (0..2)
                .map(|_| FileMeta {
                    region_id: region.region_id,
                    file_id: FileId::random(),
                    ..Default::default()
                })
                .collect::<Vec<_>>();
            let mut edit = empty_edit();
            edit.files_to_add = files.iter().cloned().map(Into::into).collect();
            region
                .manifest_ctx
                .manifest_manager
                .write()
                .await
                .update(
                    RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone())),
                    false,
                )
                .await
                .unwrap();
            region
                .version_control
                .apply_edit(Some(edit), &[], purger.clone());

            let schema = store_api::sst_entry::ManifestSstEntry::schema();
            let columns = if include_visible {
                vec!["file_id", "visible"]
            } else {
                vec!["file_id"]
            };
            let projection = columns
                .iter()
                .map(|name| {
                    schema
                        .column_schemas()
                        .iter()
                        .position(|column| column.name == *name)
                        .unwrap()
                })
                .collect::<Vec<_>>();
            let projection = ManifestSstProjection::new(Some(&projection));
            let snapshot = region.manifest_visible_file_ids(projection);
            assert_eq!(snapshot.is_some(), include_visible);
            if let Some(snapshot) = snapshot {
                assert_eq!(snapshot, files.iter().map(|file| file.file_id).collect());
            }
            // A direct caller may omit a residual column. The source must not
            // interpret an unmaterialized visible value as grounds for pruning.
            let filters = MetadataFilter::new(&[col("visible").eq(lit(true))]);
            let mut stream = region.manifest_sst_stream(filters, projection);
            let first = stream.next().await.unwrap();
            if include_visible {
                assert!(first.visible);
            }
            let mut removal = empty_edit();
            removal.files_to_remove = files;
            region
                .version_control
                .apply_edit(Some(removal), &[], purger.clone());
            // Both final FileHandles must reach the purger while the stream is
            // suspended at its first yield, rather than waiting for cancellation.
            assert_eq!(purger.0.load(Ordering::SeqCst), 2);
            let second = stream.next().await.unwrap();
            if include_visible {
                assert!(
                    second.visible,
                    "visibility must retain the original snapshot"
                );
            }
            assert!(stream.next().await.is_none());
        }
    }

    #[tokio::test]
    async fn test_manifest_narthex_file_path_filter() {
        use common_recordbatch::filter::MetadataFilter;
        use datafusion_expr::{col, lit};
        use futures::StreamExt;

        use super::ManifestSstProjection;
        use crate::sst::file::{FileFormat, FileMeta, NarthexSamplePartMeta, NarthexSamplesMeta};

        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;
        let id = FileId::random();
        let dir = crate::sst::location::narthex_samples_dir(
            &region.access_layer.build_region_dir(region.region_id),
            id,
        );
        let path = crate::sst::location::narthex_part_path(&dir, 0, "samples");
        let mut edit = empty_edit();
        edit.files_to_add.push(
            FileMeta {
                file_id: id,
                region_id: region.region_id,
                file_size: 2,
                format: FileFormat::NarthexSamples(Box::new(NarthexSamplesMeta {
                    parts: smallvec::smallvec![NarthexSamplePartMeta {
                        file_size: 2,
                        tail_size: 1
                    }],
                })),
                ..Default::default()
            }
            .into(),
        );
        region
            .manifest_ctx
            .manifest_manager
            .write()
            .await
            .update(
                RegionMetaActionList::with_action(RegionMetaAction::Edit(edit)),
                false,
            )
            .await
            .unwrap();

        for filters in [
            MetadataFilter::new(&[]),
            MetadataFilter::new(&[col("file_path").eq(lit(path.as_str()))]),
        ] {
            let mut stream = region.manifest_sst_stream(filters, ManifestSstProjection::new(None));
            assert_eq!(stream.next().await.unwrap().file_path, path);
            assert!(stream.next().await.is_none());
        }
    }

    fn empty_edit() -> RegionEdit {
        RegionEdit {
            series_indexes_to_add: Vec::new(),
            series_indexes_to_remove: Vec::new(),
            files_to_add: Vec::new(),
            files_to_remove: Vec::new(),
            timestamp_ms: None,
            compaction_time_window: None,
            flushed_entry_id: None,
            flushed_sequence: None,
            committed_sequence: None,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_promoting_writable_leader_takes_no_lock() {
        let env = SchedulerEnv::new().await;
        let region = Arc::new(build_test_region(&env).await);
        let _promotion_fence = region.manifest_ctx.promotion_fence.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let promoted = region.clone();
        std::thread::spawn(move || {
            let manifest_ctx = &promoted.manifest_ctx;
            let issued_at = std::time::Instant::now();
            tx.send(
                manifest_ctx
                    .promote_unless_downgrade_started_after(issued_at, promoted.region_id)
                    .promoted,
            )
            .unwrap();
        });
        assert!(rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap());
    }

    /// Makes the test region a writable leader that awaits its Leader lease.
    fn await_leader_lease(region: &MitoRegion) {
        let manifest_ctx = &region.manifest_ctx;
        manifest_ctx.node_lease.enable();
        manifest_ctx
            .leader_deadline
            .extend(std::time::Instant::now() + std::time::Duration::from_secs(60));
        region.set_role(RegionRole::Follower);
        assert!(manifest_ctx.promote_after_catchup(region.region_id, None));
        assert!(region.is_writable());
        assert!(manifest_ctx.awaits_leader_lease());
    }

    /// Runs `f` on another thread while this thread holds the fence lock, checks that `f` waits
    /// for the lock, then runs `under_lock` before it releases the lock and returns what `f` returns.
    fn run_blocked_on_fence<T: Send + 'static>(
        region: &Arc<MitoRegion>,
        f: impl FnOnce(&MitoRegion) -> T + Send + 'static,
        under_lock: impl FnOnce(&mut PromotionFence),
    ) -> T {
        let mut fence = region.manifest_ctx.promotion_fence.lock().unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (tx, rx) = std::sync::mpsc::channel();
        let blocked = region.clone();
        std::thread::spawn(move || {
            ready_tx.send(()).unwrap();
            tx.send(f(&blocked)).unwrap();
        });
        ready_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
        assert!(
            rx.recv_timeout(std::time::Duration::from_millis(200))
                .is_err()
        );
        under_lock(&mut fence);
        drop(fence);
        rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap()
    }

    /// A Leader lease of a writable leader that awaits it takes the fence lock, so it cannot end
    /// the wait between a catchup's flag and its demotion.
    #[tokio::test]
    async fn test_lease_awaited_by_writable_leader_waits_for_catchup_demotion() {
        let env = SchedulerEnv::new().await;
        let region = Arc::new(build_test_region(&env).await);
        await_leader_lease(&region);
        let issued_at = std::time::Instant::now();
        let promotion = run_blocked_on_fence(
            &region,
            move |r| {
                r.manifest_ctx
                    .promote_unless_downgrade_started_after(issued_at, r.region_id)
            },
            // What a catchup does under the lock.
            |fence| {
                fence.catching_up = true;
                region
                    .manifest_ctx
                    .set_role(RegionRole::Follower, region.region_id);
            },
        );
        assert!(!promotion.promoted);
        assert!(promotion.ended_wait.is_none());
        assert!(region.manifest_ctx.awaits_leader_lease());
    }

    /// A candidate lease reads the wait for a Leader lease under the fence lock, so it does not
    /// demote a region that a catchup promotes meanwhile.
    #[tokio::test]
    async fn test_candidate_demotion_sees_catchup_promotion_under_fence() {
        let env = SchedulerEnv::new().await;
        let region = Arc::new(build_test_region(&env).await);
        region.manifest_ctx.node_lease.enable();
        // A writable leader, so a demotion that misses the fence returns Some and fails below.
        assert!(region.is_writable());
        assert!(!region.manifest_ctx.awaits_leader_lease());
        let demoted = run_blocked_on_fence(
            &region,
            |r| r.manifest_ctx.demote_candidate(r.region_id),
            // What a catchup's promotion does under the lock.
            |fence| {
                assert!(
                    region
                        .manifest_ctx
                        .promote_unless_reload_pending(fence, region.region_id, true)
                        .promoted
                )
            },
        );
        assert_eq!(demoted, None);
        assert!(region.manifest_ctx.awaits_leader_lease());
        assert_eq!(
            region.state(),
            RegionRoleState::Leader(RegionLeaderState::Writable)
        );
    }

    /// The readiness of an upgrade reads the role and the wait for a Leader lease under the fence
    /// lock, so it sees a change of both made under that lock as a whole.
    #[tokio::test]
    async fn test_confirmed_leader_read_waits_for_fence_lock() {
        let env = SchedulerEnv::new().await;
        let region = Arc::new(build_test_region(&env).await);
        await_leader_lease(&region);
        // A lease ends the wait under the lock; a read made before it would answer false.
        let confirmed = run_blocked_on_fence(
            &region,
            |r| r.is_confirmed_leader(),
            |_| {
                region
                    .manifest_ctx
                    .catchup_promoted_at
                    .store(0, Ordering::Relaxed)
            },
        );
        assert!(confirmed);
    }

    /// A catchup begins on no writable leader whose wait for a Leader lease ended, and promotes no
    /// stopped region.
    #[tokio::test]
    async fn test_catchup_skips_confirmed_leader_and_promotes_no_stopped_region() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;
        await_leader_lease(&region);
        let promotion = region
            .manifest_ctx
            .promote_unless_downgrade_started_after(std::time::Instant::now(), region.region_id);
        assert!(promotion.ended_wait.is_some());
        assert!(!region.manifest_ctx.awaits_leader_lease());
        assert_eq!(
            region.manifest_ctx.begin_catchup(region.region_id, None),
            None
        );
        assert!(region.is_writable());
        region.set_role(RegionRole::Follower);
        region.stop().await;
        assert!(region.manifest_ctx.is_stopped());
        assert!(
            !region
                .manifest_ctx
                .promote_after_catchup(region.region_id, None)
        );
        assert!(region.is_follower());
    }

    #[tokio::test]
    async fn test_awaiting_leader_lease_requires_verification() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;
        let manifest_ctx = &region.manifest_ctx;
        manifest_ctx.node_lease.enable();
        manifest_ctx
            .leader_deadline
            .extend(std::time::Instant::now() + std::time::Duration::from_secs(60));
        assert!(!manifest_ctx.must_verify_commit());

        region.set_role(RegionRole::Follower);
        assert!(manifest_ctx.promote_after_catchup(region.region_id, None));
        assert!(manifest_ctx.must_verify_commit());

        std::thread::sleep(std::time::Duration::from_millis(1));
        manifest_ctx.record_leader_lease(std::time::Instant::now());
        assert!(!manifest_ctx.must_verify_commit());
    }

    #[tokio::test]
    async fn test_lease_sent_before_catchup_promotion_does_not_count() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;
        let manifest_ctx = &region.manifest_ctx;
        let sent_before = std::time::Instant::now();
        region.set_role(RegionRole::Follower);
        std::thread::sleep(std::time::Duration::from_millis(1));
        assert!(manifest_ctx.promote_after_catchup(region.region_id, None));

        assert!(
            manifest_ctx
                .promote_unless_downgrade_started_after(sent_before, region.region_id)
                .promoted
        );
        assert!(!manifest_ctx.leader_lease_received());
        let sent_after = std::time::Instant::now();
        assert!(
            manifest_ctx
                .promote_unless_downgrade_started_after(sent_after, region.region_id)
                .promoted
        );
        assert!(manifest_ctx.leader_lease_received());
    }

    /// A replay of pending tails that commits while the region awaits its Leader lease starts no
    /// checkpoint without conditional publication too, where no verification of the commit
    /// turns it off.
    #[tokio::test]
    async fn test_tail_commit_awaiting_leader_lease_starts_no_checkpoint_without_conditional_publication()
     {
        let env = SchedulerEnv::new().await;
        let region = build_test_region_with_checkpoint_distance(&env, 1).await;
        let manifest_ctx = &region.manifest_ctx;
        manifest_ctx.start_leader_lease_wait_for_test(region.region_id, None);
        let action_list =
            RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit::default()));

        let publication = manifest_ctx
            .update_manifest_for_tails(&[], action_list, TailsEditor::Replay)
            .await
            .unwrap();

        assert!(matches!(publication, TailPublication::Committed(_)));
        let manager = manifest_ctx.manifest_manager.read().await;
        assert_eq!(0, manager.checkpointer().last_checkpoint_version());
        assert!(!manager.checkpointer().is_doing_checkpoint());
    }

    /// Of the leases that apply together, only the one that ends the wait reports it.
    #[tokio::test]
    async fn test_only_the_lease_that_ends_the_wait_reports_it() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;
        let manifest_ctx = &region.manifest_ctx;
        manifest_ctx.start_leader_lease_wait_for_test(region.region_id, None);
        // Two leases that read the same wait before either ends it.
        let promoted_at = manifest_ctx.catchup_promoted_at.load(Ordering::Relaxed);

        assert!(manifest_ctx.end_leader_lease_wait(promoted_at).is_some());
        assert!(manifest_ctx.end_leader_lease_wait(promoted_at).is_none());
        assert!(!manifest_ctx.awaits_leader_lease());
        // A lease that reads the wait after it ended.
        assert!(
            manifest_ctx
                .record_leader_lease(std::time::Instant::now())
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_compaction_update_manifest_allows_editing_state() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;
        region.set_editing(RegionLeaderState::Writable).unwrap();

        let file_id = FileId::random();
        let edit = RegionEdit {
            files_to_add: vec![
                crate::sst::file::FileMeta {
                    region_id: region.region_id,
                    file_id,
                    level: 1,
                    ..Default::default()
                }
                .into(),
            ],
            files_to_remove: Vec::new(),
            timestamp_ms: None,
            compaction_time_window: None,
            flushed_entry_id: None,
            flushed_sequence: None,
            committed_sequence: None,
            ..Default::default()
        };

        region
            .manifest_ctx
            .update_manifest_for_compaction(RegionMetaActionList::with_action(
                RegionMetaAction::Edit(edit),
            ))
            .await
            .unwrap();

        assert!(
            region
                .manifest_ctx
                .manifest()
                .await
                .files
                .contains_key(&file_id)
        );
    }

    async fn seed_series_index_input(region: &MitoRegion) -> (FileMeta, RegionMetadataRef) {
        let metadata = region.metadata();
        let input = FileMeta {
            region_id: region.region_id,
            file_id: FileId::random(),
            file_size: 128,
            num_rows: 10,
            num_series: 2,
            ..Default::default()
        };
        region
            .manifest_ctx
            .update_manifest(
                RegionLeaderState::Writable,
                RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
                    series_indexes_to_add: vec![input.clone().into()],
                    ..Default::default()
                })),
                false,
            )
            .await
            .unwrap();
        (input, metadata)
    }

    #[tokio::test]
    async fn test_series_index_publication_allows_ordinary_editing_state() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;
        let (input_meta, metadata) = seed_series_index_input(&region).await;
        let input = FileHandle::new(input_meta.clone(), crate::test_util::new_noop_file_purger());
        let input_id = input.file_id();
        region.set_editing(RegionLeaderState::Writable).unwrap();
        assert_eq!(
            region.state(),
            RegionRoleState::Leader(RegionLeaderState::Editing)
        );
        assert!(region.can_run_series_index_maintenance());
        assert!(!region.in_staging_session());

        // A normal edit publishes while the region is Editing, before maintenance commits.
        let ingested = FileMeta {
            region_id: region.region_id,
            file_id: FileId::random(),
            ..Default::default()
        };
        region
            .manifest_ctx
            .update_manifest(
                RegionLeaderState::Editing,
                RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
                    series_indexes_to_add: vec![ingested.clone().into()],
                    ..Default::default()
                })),
                false,
            )
            .await
            .unwrap();

        let output = FileMeta {
            region_id: region.region_id,
            file_id: FileId::random(),
            file_size: 256,
            num_rows: 10,
            num_series: 2,
            ..Default::default()
        };
        region
            .manifest_ctx
            .publish_series_indexes(
                &RegionEdit {
                    series_indexes_to_add: vec![output.clone().into()],
                    series_indexes_to_remove: vec![input_id],
                    ..Default::default()
                },
                None,
                &metadata,
                &[input],
                false,
                None,
                None,
                None,
            )
            .await
            .unwrap();

        let manifest = region.manifest_ctx.manifest().await;
        assert!(!manifest.series_indexes.contains_key(&input_meta.file_id));
        assert!(manifest.series_indexes.contains_key(&ingested.file_id));
        assert!(manifest.series_indexes.contains_key(&output.file_id));
    }

    #[tokio::test]
    async fn test_series_index_publication_rejects_staged_editing_state() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;
        let (input_meta, metadata) = seed_series_index_input(&region).await;
        let input = FileHandle::new(input_meta.clone(), crate::test_util::new_noop_file_purger());
        let input_id = input.file_id();
        region
            .manifest_ctx
            .store_state_for_test(RegionRoleState::Leader(RegionLeaderState::Staging));
        region.set_editing(RegionLeaderState::Staging).unwrap();
        assert_eq!(
            region.state(),
            RegionRoleState::Leader(RegionLeaderState::Editing)
        );
        // The edit kind is recorded with the state, even without staging partition info.
        assert!(region.in_staging_session());
        assert!(region.should_abort_index());
        assert!(!region.can_run_series_index_maintenance());

        let output = FileMeta {
            region_id: region.region_id,
            file_id: FileId::random(),
            ..Default::default()
        };
        let error = region
            .manifest_ctx
            .publish_series_indexes(
                &RegionEdit {
                    series_indexes_to_add: vec![output.clone().into()],
                    series_indexes_to_remove: vec![input_id],
                    ..Default::default()
                },
                None,
                &metadata,
                &[input],
                false,
                None,
                None,
                None,
            )
            .await
            .unwrap_err();

        let crate::region::SeriesIndexPublishFailure::Rejected(error) = error else {
            panic!("expected a rejected series-index publication");
        };
        assert!(!error.may_have_persisted_manifest_update());
        assert!(
            matches!(error, Error::SeriesIndexPublicationRejected { reason, .. } if reason.contains("region state blocks maintenance"))
        );
        let manifest = region.manifest_ctx.manifest().await;
        assert!(manifest.series_indexes.contains_key(&input_meta.file_id));
        assert!(!manifest.series_indexes.contains_key(&output.file_id));
        assert!(
            !region
                .manifest_ctx
                .manifest_manager
                .read()
                .await
                .is_stopped()
        );
    }

    #[tokio::test]
    async fn test_series_index_publication_rejects_changed_input_in_editing_state() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;
        let (input_meta, metadata) = seed_series_index_input(&region).await;
        let mut stale_meta = input_meta.clone();
        stale_meta.file_size += 1;
        let stale_input = FileHandle::new(stale_meta, crate::test_util::new_noop_file_purger());
        let input_id = stale_input.file_id();
        region.set_editing(RegionLeaderState::Writable).unwrap();

        let output = FileMeta {
            region_id: region.region_id,
            file_id: FileId::random(),
            ..Default::default()
        };
        let error = region
            .manifest_ctx
            .publish_series_indexes(
                &RegionEdit {
                    series_indexes_to_add: vec![output.clone().into()],
                    series_indexes_to_remove: vec![input_id],
                    ..Default::default()
                },
                None,
                &metadata,
                &[stale_input],
                false,
                None,
                None,
                None,
            )
            .await
            .unwrap_err();

        let crate::region::SeriesIndexPublishFailure::Rejected(error) = error else {
            panic!("expected a rejected series-index publication");
        };
        assert!(!error.may_have_persisted_manifest_update());
        assert!(
            matches!(error, Error::SeriesIndexPublicationRejected { reason, .. } if reason.contains("input index"))
        );
        let manifest = region.manifest_ctx.manifest().await;
        assert!(manifest.series_indexes.contains_key(&input_meta.file_id));
        assert!(!manifest.series_indexes.contains_key(&output.file_id));
    }

    #[rstest::rstest]
    #[case::writable(false)]
    #[case::downgrading(true)]
    #[tokio::test]
    async fn test_index_publication_refused_awaiting_leader_lease_unless_downgrading(
        #[case] downgrading: bool,
    ) {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;
        let source = crate::sst::file::FileMeta {
            region_id: region.region_id,
            file_id: FileId::random(),
            level: 1,
            file_size: 1024,
            ..Default::default()
        };
        region
            .manifest_ctx
            .update_manifest(
                RegionLeaderState::Writable,
                RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
                    files_to_add: vec![source.clone().into()],
                    ..empty_edit()
                })),
                false,
            )
            .await
            .unwrap();
        let manifest_ctx = &region.manifest_ctx;
        manifest_ctx.start_leader_lease_wait_for_test(region.region_id, None);
        let index_source =
            IndexBuildSource::new(source.clone(), region.version().metadata.schema_version);
        let mut updated = source.clone();
        updated.index_version = 1;
        updated.index_file_size = 128;
        let publish = || manifest_ctx.update_manifest_for_index(&index_source, updated.clone());

        if downgrading {
            // A downgrade is asked only of the leader in the route.
            manifest_ctx.begin_downgrade(region.region_id);
        } else {
            let err = publish().await.unwrap_err();
            assert!(
                matches!(err, Error::RegionLeaseNotReceived { .. }),
                "{err:?}"
            );
            assert_eq!(
                manifest_ctx
                    .manifest()
                    .await
                    .files
                    .get(&source.file_id)
                    .map(AsRef::as_ref),
                Some(&source)
            );
            manifest_ctx.record_leader_lease(std::time::Instant::now());
        }
        assert!(matches!(
            publish().await.unwrap(),
            IndexPublication::Committed { .. }
        ));
    }

    #[tokio::test]
    async fn test_index_publication_rejects_older_source_generation() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;
        let source = crate::sst::file::FileMeta {
            region_id: region.region_id,
            file_id: FileId::random(),
            level: 1,
            file_size: 1024,
            ..Default::default()
        };
        region
            .manifest_ctx
            .update_manifest(
                RegionLeaderState::Writable,
                RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
                    files_to_add: vec![source.clone().into()],
                    ..empty_edit()
                })),
                false,
            )
            .await
            .unwrap();

        let mut first_update = source.clone();
        first_update.index_version = 1;
        first_update.index_file_size = 128;
        let schema_version = region.version().metadata.schema_version;
        let initial_source = IndexBuildSource::new(source.clone(), schema_version);
        let first_committed = match region
            .manifest_ctx
            .update_manifest_for_index(&initial_source, first_update)
            .await
            .unwrap()
        {
            IndexPublication::Committed { file_meta, .. } => file_meta,
            IndexPublication::Stale(_) => panic!("first index publication should commit"),
        };

        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let delayed_manifest_ctx = region.manifest_ctx.clone();
        let delayed_source = IndexBuildSource::new(first_committed.clone(), schema_version);
        let delayed_publication = tokio::spawn(async move {
            let mut delayed_update = delayed_source.file_meta.clone();
            delayed_update.index_version = 2;
            delayed_update.index_file_size = 128;
            ready_tx.send(()).unwrap();
            release_rx.await.unwrap();
            delayed_manifest_ctx
                .update_manifest_for_index(&delayed_source, delayed_update)
                .await
        });
        ready_rx.await.unwrap();

        let mut newer_update = first_committed.clone();
        newer_update.index_version = 3;
        newer_update.index_file_size = 256;
        let newer_source = IndexBuildSource::new(first_committed, schema_version);
        let newer_committed = match region
            .manifest_ctx
            .update_manifest_for_index(&newer_source, newer_update)
            .await
            .unwrap()
        {
            IndexPublication::Committed { file_meta, .. } => file_meta,
            IndexPublication::Stale(_) => panic!("newer index publication should commit"),
        };

        release_tx.send(()).unwrap();
        assert!(matches!(
            delayed_publication.await.unwrap().unwrap(),
            IndexPublication::Stale(IndexPublicationStale::SourceChanged)
        ));
        assert_eq!(
            region
                .manifest_ctx
                .manifest()
                .await
                .files
                .get(&source.file_id)
                .map(AsRef::as_ref),
            Some(&newer_committed)
        );
    }

    #[tokio::test]
    async fn test_index_publication_rejects_older_schema_generation() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;
        let source_meta = crate::sst::file::FileMeta {
            region_id: region.region_id,
            file_id: FileId::random(),
            level: 1,
            file_size: 1024,
            ..Default::default()
        };
        region
            .manifest_ctx
            .update_manifest(
                RegionLeaderState::Writable,
                RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
                    files_to_add: vec![source_meta.clone().into()],
                    ..empty_edit()
                })),
                false,
            )
            .await
            .unwrap();

        let old_schema_version = region.version().metadata.schema_version;
        let source = IndexBuildSource::new(source_meta.clone(), old_schema_version);
        let mut new_metadata = region.version().metadata.as_ref().clone();
        new_metadata.schema_version += 1;
        region
            .manifest_ctx
            .update_manifest(
                RegionLeaderState::Writable,
                RegionMetaActionList::with_action(RegionMetaAction::Change(RegionChange {
                    metadata: Arc::new(new_metadata),
                    sst_format: FormatType::PrimaryKey,
                    append_mode: None,
                })),
                false,
            )
            .await
            .unwrap();

        let mut updated = source_meta.clone();
        updated.index_version = 1;
        updated.index_file_size = 128;
        assert!(matches!(
            region
                .manifest_ctx
                .update_manifest_for_index(&source, updated)
                .await
                .unwrap(),
            IndexPublication::Stale(IndexPublicationStale::SchemaChanged)
        ));

        let manifest = region.manifest_ctx.manifest().await;
        assert_eq!(manifest.metadata.schema_version, old_schema_version + 1);
        assert_eq!(
            manifest.files.get(&source_meta.file_id).map(AsRef::as_ref),
            Some(&source_meta)
        );
    }

    #[tokio::test]
    async fn test_end_staging_partition_expr_change_and_edit_success() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;

        let mut manager = region.manifest_ctx.manifest_manager.write().await;
        region.set_staging(&mut manager).await.unwrap();
        let version = manager.last_version();
        for action in [
            RegionMetaAction::PartitionExprChange(RegionPartitionExprChange {
                partition_expr: Some("expr_a".to_string()),
            }),
            RegionMetaAction::Edit(empty_edit()),
        ] {
            manager
                .update(RegionMetaActionList::with_action(action), true)
                .await
                .unwrap();
        }
        // Staged actions take no version.
        assert_eq!(manager.last_version(), version);

        let pending = region.end_staging_locked(&mut manager).await.unwrap();
        assert_eq!(pending.unwrap().version(), version + 1);
        assert_eq!(manager.last_version(), version + 1);
        assert!(manager.staged_actions().is_none());
        drop(manager);

        assert_eq!(
            region.version().metadata.partition_expr.as_deref(),
            Some("expr_a")
        );
        assert_eq!(
            region.state(),
            RegionRoleState::Leader(RegionLeaderState::Writable)
        );
    }

    #[tokio::test]
    async fn test_end_staging_change_with_same_columns_success() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;

        let mut manager = region.manifest_ctx.manifest_manager.write().await;
        region.set_staging(&mut manager).await.unwrap();

        let mut changed_metadata = region.version().metadata.as_ref().clone();
        changed_metadata.set_partition_expr(Some("expr_b".to_string()));

        manager
            .update(
                RegionMetaActionList::new(vec![
                    RegionMetaAction::Change(RegionChange {
                        metadata: Arc::new(changed_metadata),
                        sst_format: FormatType::PrimaryKey,
                        append_mode: None,
                    }),
                    RegionMetaAction::Edit(empty_edit()),
                ]),
                true,
            )
            .await
            .unwrap();

        let _hook_payload = region.end_staging_locked(&mut manager).await.unwrap();
        drop(manager);

        assert_eq!(
            region.version().metadata.partition_expr.as_deref(),
            Some("expr_b")
        );
        assert_eq!(
            region.state(),
            RegionRoleState::Leader(RegionLeaderState::Writable)
        );
    }

    #[tokio::test]
    async fn test_end_staging_change_with_different_columns_fails() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;

        let mut manager = region.manifest_ctx.manifest_manager.write().await;
        region.set_staging(&mut manager).await.unwrap();

        let mut changed_metadata = region.version().metadata.as_ref().clone();
        changed_metadata.column_metadatas.rotate_left(1);

        manager
            .update(
                RegionMetaActionList::new(vec![
                    RegionMetaAction::Change(RegionChange {
                        metadata: Arc::new(changed_metadata),
                        sst_format: FormatType::PrimaryKey,
                        append_mode: None,
                    }),
                    RegionMetaAction::Edit(empty_edit()),
                ]),
                true,
            )
            .await
            .unwrap();

        let result = region.end_staging_locked(&mut manager).await;
        assert!(matches!(result, Err(Error::Unexpected { .. })));
    }

    #[tokio::test]
    async fn test_end_staging_partition_expr_change_and_change_conflict_fails() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;

        let mut manager = region.manifest_ctx.manifest_manager.write().await;
        region.set_staging(&mut manager).await.unwrap();

        let mut changed_metadata = region.version().metadata.as_ref().clone();
        changed_metadata.set_partition_expr(Some("expr_c".to_string()));

        manager
            .update(
                RegionMetaActionList::new(vec![
                    RegionMetaAction::PartitionExprChange(RegionPartitionExprChange {
                        partition_expr: Some("expr_c".to_string()),
                    }),
                    RegionMetaAction::Change(RegionChange {
                        metadata: Arc::new(changed_metadata),
                        sst_format: FormatType::PrimaryKey,
                        append_mode: None,
                    }),
                    RegionMetaAction::Edit(empty_edit()),
                ]),
                true,
            )
            .await
            .unwrap();

        let result = region.end_staging_locked(&mut manager).await;
        assert!(matches!(result, Err(Error::Unexpected { .. })));
    }

    #[tokio::test]
    async fn test_end_staging_ignores_files_in_staging_dir() {
        let env = SchedulerEnv::new().await;
        let region = build_test_region(&env).await;

        let mut manager = region.manifest_ctx.manifest_manager.write().await;
        region.set_staging(&mut manager).await.unwrap();
        // A late writer leaves a delta in the staging directory.
        let late_file = crate::sst::file::FileMeta {
            file_id: FileId::random(),
            ..Default::default()
        };
        let late_edit = RegionEdit {
            files_to_add: vec![late_file.clone().into()],
            ..Default::default()
        };
        region
            .access_layer
            .object_store()
            .write(
                &format!(
                    "{}{}",
                    staging_manifest_path(manager.store().manifest_dir()),
                    delta_file(1)
                ),
                RegionMetaActionList::with_action(RegionMetaAction::Edit(late_edit))
                    .encode()
                    .unwrap(),
            )
            .await
            .unwrap();
        manager
            .update(
                RegionMetaActionList::new(vec![
                    RegionMetaAction::PartitionExprChange(RegionPartitionExprChange {
                        partition_expr: Some("expr_a".to_string()),
                    }),
                    RegionMetaAction::Edit(empty_edit()),
                ]),
                true,
            )
            .await
            .unwrap();

        let _hook_payload = region.end_staging_locked(&mut manager).await.unwrap();

        assert!(!manager.manifest().files.contains_key(&late_file.file_id));
    }

    #[tokio::test]
    async fn test_follower_clears_staging_partition_info() {
        let env = SchedulerEnv::new().await;
        let version_control = VersionControlBuilder::new().build();
        let ctx = env
            .mock_manifest_context(version_control.current().version.metadata.clone())
            .await;
        let region_id = RegionId::new(1024, 0);
        ctx.store_state_for_test(RegionRoleState::Leader(RegionLeaderState::Staging));
        ctx.set_editing(RegionLeaderState::Staging, region_id)
            .unwrap();
        assert!(ctx.state.load().in_staging_session());
        ctx.set_staging_partition_info(StagingPartitionInfo::from_partition_directive(
            StagingPartitionDirective::RejectAllWrites,
        ));
        ctx.set_role(RegionRole::Follower, region_id);
        assert_eq!(
            ctx.current_state(),
            RegionRoleState::Follower,
            "staged edit"
        );
        assert!(ctx.staging_partition_info().is_none(), "staged edit");

        ctx.store_state_for_test(RegionRoleState::Leader(RegionLeaderState::EnteringStaging));
        ctx.set_staging_partition_info(StagingPartitionInfo::from_partition_directive(
            StagingPartitionDirective::RejectAllWrites,
        ));
        ctx.set_role(RegionRole::Follower, region_id);
        assert_eq!(
            ctx.current_state(),
            RegionRoleState::Follower,
            "entering staging"
        );
        assert!(ctx.staging_partition_info().is_none(), "entering staging");
    }

    #[tokio::test]
    async fn test_ending_staging_holds_role_changes() {
        let env = SchedulerEnv::new().await;
        let version_control = VersionControlBuilder::new().build();
        let ctx = env
            .mock_manifest_context(version_control.current().version.metadata.clone())
            .await;
        let region_id = RegionId::new(1024, 0);
        let staging = RegionRoleState::Leader(RegionLeaderState::Staging);
        let committed: Result<()> = Ok(());
        let unknown: Result<()> = UnexpectedSnafu { reason: "mock" }.fail();
        let conflict: Result<()> = ManifestVersionConflictSnafu {
            version: 1u64,
            manifest_dir: "manifest/",
            reason: "mock",
        }
        .fail();
        // Ends staging with `result`, running `during` while the commit runs.
        let end = |result: &Result<()>, during: &dyn Fn()| {
            ctx.store_state_for_test(staging);
            if ctx.staging_partition_info().is_none() {
                ctx.set_staging_partition_info(StagingPartitionInfo::from_partition_directive(
                    StagingPartitionDirective::RejectAllWrites,
                ));
            }
            let started = ctx.begin_ending_staging(region_id).unwrap();
            during();
            assert_eq!(
                ctx.current_state(),
                RegionRoleState::Leader(RegionLeaderState::EndingStaging)
            );
            let state = ctx.leave_ending_staging(region_id, started, result);
            // Only a return to staging keeps the partition info for the retry.
            assert_eq!(ctx.staging_partition_info().is_some(), state == staging);
            state
        };
        let set_roles = || {
            for role in [
                RegionRole::Follower,
                RegionRole::Leader,
                RegionRole::StagingLeader,
                RegionRole::DowngradingLeader,
            ] {
                ctx.set_role(role, region_id);
            }
        };

        assert_eq!(end(&unknown, &set_roles), staging);
        assert_eq!(
            end(&committed, &|| ctx.begin_downgrade(region_id)),
            RegionRoleState::Leader(RegionLeaderState::Downgrading)
        );
        assert_eq!(
            end(&committed, &|| {}),
            RegionRoleState::Leader(RegionLeaderState::Writable)
        );
        assert_eq!(end(&conflict, &|| {}), RegionRoleState::Follower);
        // The Leader lease expired while the commit ran; no deadline counts as expired.
        ctx.node_lease.enable();
        assert_eq!(end(&committed, &|| {}), RegionRoleState::Follower);
        assert_eq!(end(&unknown, &|| {}), RegionRoleState::Follower);
    }

    #[test]
    fn test_role_transition_table() {
        use RoleTransition::{Keep, Refuse, To};

        let leader = RegionRoleState::Leader;
        let follower = To(RegionRoleState::Follower);
        let writable = To(leader(RegionLeaderState::Writable));
        let downgrading = To(leader(RegionLeaderState::Downgrading));
        let roles = [
            RegionRole::Follower,
            RegionRole::Leader,
            RegionRole::StagingLeader,
            RegionRole::DowngradingLeader,
        ];
        // Expected transitions per state, in the order of `roles`.
        let table = [
            (RegionRoleState::Follower, [Keep, writable, Keep, Refuse]),
            (
                leader(RegionLeaderState::Writable),
                [follower, Keep, Keep, downgrading],
            ),
            (
                leader(RegionLeaderState::Staging),
                [follower, writable, Keep, downgrading],
            ),
            (
                leader(RegionLeaderState::EnteringStaging),
                [follower, Keep, Keep, Refuse],
            ),
            (
                leader(RegionLeaderState::EndingStaging),
                [Refuse, Keep, Keep, Refuse],
            ),
            (
                leader(RegionLeaderState::Altering),
                [follower, Keep, Keep, Refuse],
            ),
            (
                leader(RegionLeaderState::Dropping),
                [follower, Keep, Keep, Refuse],
            ),
            (
                leader(RegionLeaderState::Truncating),
                [follower, Keep, Keep, Refuse],
            ),
            (
                leader(RegionLeaderState::Editing),
                [follower, Keep, Keep, Refuse],
            ),
            (
                leader(RegionLeaderState::Downgrading),
                [follower, writable, Keep, Keep],
            ),
        ];
        for (current, expected) in table {
            for (role, expected) in roles.into_iter().zip(expected) {
                assert_eq!(next_state(current, role), expected, "{current:?} -> {role}");
            }
        }
    }

    #[tokio::test]
    async fn test_set_region_state() {
        let env = SchedulerEnv::new().await;
        let builder = VersionControlBuilder::new();
        let version_control = Arc::new(builder.build());
        let manifest_ctx = env
            .mock_manifest_context(version_control.current().version.metadata.clone())
            .await;

        let region_id = RegionId::new(1024, 0);
        // Each call returns the state it replaced, None if it left the state unchanged.
        // Leader -> Follower
        assert_eq!(
            manifest_ctx.set_role(RegionRole::Follower, region_id),
            Some(RegionRoleState::Leader(RegionLeaderState::Writable))
        );
        assert_eq!(manifest_ctx.current_state(), RegionRoleState::Follower);

        // Follower -> Follower
        assert_eq!(manifest_ctx.set_role(RegionRole::Follower, region_id), None);

        // Follower -> Leader
        assert_eq!(
            manifest_ctx.set_role(RegionRole::Leader, region_id),
            Some(RegionRoleState::Follower)
        );
        assert_eq!(
            manifest_ctx.current_state(),
            RegionRoleState::Leader(RegionLeaderState::Writable)
        );

        // Direct Leader -> StagingLeader should be ignored.
        assert_eq!(
            manifest_ctx.set_role(RegionRole::StagingLeader, region_id),
            None
        );
        assert_eq!(
            manifest_ctx.current_state(),
            RegionRoleState::Leader(RegionLeaderState::Writable)
        );

        // Leader -> Downgrading Leader
        assert_eq!(
            manifest_ctx.set_role(RegionRole::DowngradingLeader, region_id),
            Some(RegionRoleState::Leader(RegionLeaderState::Writable))
        );
        assert_eq!(
            manifest_ctx.current_state(),
            RegionRoleState::Leader(RegionLeaderState::Downgrading)
        );

        // Downgrading Leader -> Follower
        assert_eq!(
            manifest_ctx.set_role(RegionRole::Follower, region_id),
            Some(RegionRoleState::Leader(RegionLeaderState::Downgrading))
        );
        assert_eq!(manifest_ctx.current_state(), RegionRoleState::Follower);

        // Can't downgrade from follower (Follower -> Downgrading Leader)
        assert_eq!(
            manifest_ctx.set_role(RegionRole::DowngradingLeader, region_id),
            None
        );
        assert_eq!(manifest_ctx.current_state(), RegionRoleState::Follower);

        // Set region role too Downgrading Leader
        assert_eq!(
            manifest_ctx.set_role(RegionRole::Leader, region_id),
            Some(RegionRoleState::Follower)
        );
        assert_eq!(
            manifest_ctx.set_role(RegionRole::DowngradingLeader, region_id),
            Some(RegionRoleState::Leader(RegionLeaderState::Writable))
        );
        assert_eq!(
            manifest_ctx.current_state(),
            RegionRoleState::Leader(RegionLeaderState::Downgrading)
        );

        assert_eq!(
            manifest_ctx.set_role(RegionRole::DowngradingLeader, region_id),
            None
        );

        // Downgrading Leader -> Leader
        assert_eq!(
            manifest_ctx.set_role(RegionRole::Leader, region_id),
            Some(RegionRoleState::Leader(RegionLeaderState::Downgrading))
        );
        assert_eq!(
            manifest_ctx.current_state(),
            RegionRoleState::Leader(RegionLeaderState::Writable)
        );

        assert_eq!(manifest_ctx.set_role(RegionRole::Leader, region_id), None);

        // Altering Leader -> Follower
        let altering = RegionRoleState::Leader(RegionLeaderState::Altering);
        manifest_ctx.store_state_for_test(altering);
        assert_eq!(
            manifest_ctx.set_role(RegionRole::Follower, region_id),
            Some(altering)
        );
        assert_eq!(manifest_ctx.current_state(), RegionRoleState::Follower);

        // Staging Leader -> Follower
        let staging = RegionRoleState::Leader(RegionLeaderState::Staging);
        manifest_ctx.store_state_for_test(staging);
        assert_eq!(
            manifest_ctx.set_role(RegionRole::Follower, region_id),
            Some(staging)
        );
        assert_eq!(manifest_ctx.current_state(), RegionRoleState::Follower);

        manifest_ctx.store_state_for_test(staging);
        assert_eq!(
            manifest_ctx.set_role(RegionRole::Leader, region_id),
            Some(staging)
        );
        assert_eq!(
            manifest_ctx.current_state(),
            RegionRoleState::Leader(RegionLeaderState::Writable)
        );
    }

    #[tokio::test]
    async fn test_staging_state_validation() {
        let env = SchedulerEnv::new().await;
        let builder = VersionControlBuilder::new();
        let version_control = Arc::new(builder.build());

        // Create context with staging state using the correct pattern from SchedulerEnv
        let staging_ctx = {
            let manager = RegionManifestManager::new(
                version_control.current().version.metadata.clone(),
                0,
                RegionManifestOptions {
                    file_metadata_interner: Default::default(),
                    manifest_dir: "".to_string(),
                    object_store: env.access_layer.object_store().clone(),
                    compress_type: CompressionType::Uncompressed,
                    checkpoint_distance: 10,
                    remove_file_options: Default::default(),
                    manifest_cache: None,
                    conditional_publication: false,
                },
                FormatType::PrimaryKey,
                false,
                &Default::default(),
            )
            .await
            .unwrap();
            Arc::new(ManifestContext::new(
                manager,
                RegionRoleState::Leader(RegionLeaderState::Staging),
                None,
                Default::default(),
            ))
        };

        // Test staging state behavior
        assert_eq!(
            staging_ctx.current_state(),
            RegionRoleState::Leader(RegionLeaderState::Staging)
        );

        // Test writable context for comparison
        let writable_ctx = env
            .mock_manifest_context(version_control.current().version.metadata.clone())
            .await;

        assert_eq!(
            writable_ctx.current_state(),
            RegionRoleState::Leader(RegionLeaderState::Writable)
        );
    }

    #[tokio::test]
    async fn test_staging_state_transitions() {
        let builder = VersionControlBuilder::new();
        let version_control = Arc::new(builder.build());
        let metadata = version_control.current().version.metadata.clone();

        // Create MitoRegion for testing state transitions
        let temp_dir = create_temp_dir("");
        let path_str = temp_dir.path().display().to_string();
        let fs_builder = Fs::default().root(&path_str);
        let object_store = ObjectStore::new(fs_builder).unwrap();

        let index_aux_path = temp_dir.path().join("index_aux");
        let puffin_mgr = PuffinManagerFactory::new(&index_aux_path, 4096, None, None)
            .await
            .unwrap();
        let intm_mgr = IntermediateManager::init_fs(index_aux_path.to_str().unwrap())
            .await
            .unwrap();

        let access_layer = Arc::new(AccessLayer::new(
            "",
            PathType::Bare,
            object_store,
            puffin_mgr,
            intm_mgr,
        ));

        let manager = RegionManifestManager::new(
            metadata.clone(),
            0,
            RegionManifestOptions {
                file_metadata_interner: Default::default(),
                manifest_dir: "".to_string(),
                object_store: access_layer.object_store().clone(),
                compress_type: CompressionType::Uncompressed,
                checkpoint_distance: 10,
                remove_file_options: Default::default(),
                manifest_cache: None,
                conditional_publication: false,
            },
            FormatType::PrimaryKey,
            false,
            &Default::default(),
        )
        .await
        .unwrap();

        let manifest_ctx = Arc::new(ManifestContext::new(
            manager,
            RegionRoleState::Leader(RegionLeaderState::Writable),
            None,
            Default::default(),
        ));

        let region = MitoRegion {
            region_id: metadata.region_id,
            compaction_state: Default::default(),
            version_control,
            access_layer,
            manifest_ctx: manifest_ctx.clone(),
            file_purger: crate::test_util::new_noop_file_purger(),
            provider: Provider::noop_provider(),
            last_flush_millis: Default::default(),
            last_schedule_compaction_millis: Default::default(),
            time_provider: Arc::new(StdTimeProvider),
            topic_latest_entry_id: Default::default(),
            storage_stats: Default::default(),
            region_stats: RegionStats::new(),
            compaction_progress: Default::default(),
            progress_gate: crate::region::progress_gate(metadata.region_id),
            schema_resolver: Default::default(),
            stats: ManifestStats::default(),
        };

        // Test initial state
        assert_eq!(
            region.state(),
            RegionRoleState::Leader(RegionLeaderState::Writable)
        );
        assert!(!region.is_staging());

        // Test transition to staging
        let mut manager = manifest_ctx.manifest_manager.write().await;
        region.set_staging(&mut manager).await.unwrap();
        drop(manager);
        assert_eq!(
            region.state(),
            RegionRoleState::Leader(RegionLeaderState::Staging)
        );
        assert!(region.is_staging());

        // Test transition back to writable
        region.exit_staging().unwrap();
        assert_eq!(
            region.state(),
            RegionRoleState::Leader(RegionLeaderState::Writable)
        );
        assert!(!region.is_staging());

        // Entering staging clears the staging directory and the staged actions.
        {
            let mut manager = manifest_ctx.manifest_manager.write().await;
            let object_store = region.access_layer.object_store().clone();
            // A delta that an older version staged.
            let stale_delta = format!(
                "{}{}",
                staging_manifest_path(manager.store().manifest_dir()),
                delta_file(100)
            );
            object_store
                .write(
                    &stale_delta,
                    RegionMetaActionList::new(vec![]).encode().unwrap(),
                )
                .await
                .unwrap();
            region.set_staging(&mut manager).await.unwrap();
            assert!(!object_store.exists(&stale_delta).await.unwrap());

            manager
                .update(
                    RegionMetaActionList::with_action(RegionMetaAction::Edit(empty_edit())),
                    true,
                )
                .await
                .unwrap();
            assert!(manager.staged_actions().is_some());
            region.exit_staging().unwrap();
            region.set_staging(&mut manager).await.unwrap();
            assert!(manager.staged_actions().is_none());
            assert!(manager.staging_manifest().is_none());

            // Exit staging to restore normal state for remaining tests
            region.exit_staging().unwrap();
        }

        // Test invalid transitions
        let mut manager = manifest_ctx.manifest_manager.write().await;
        assert!(region.set_staging(&mut manager).await.is_ok()); // Writable -> Staging should work
        drop(manager);
        let mut manager = manifest_ctx.manifest_manager.write().await;
        assert!(region.set_staging(&mut manager).await.is_err()); // Staging -> Staging should fail
        drop(manager);
        assert!(region.exit_staging().is_ok()); // Staging -> Writable should work
        assert!(region.exit_staging().is_err()); // Writable -> Writable should fail
    }
}
