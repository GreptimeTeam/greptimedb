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

//! Worker-owned background maintenance for series indexes.

use std::any::Any;
use std::collections::{HashMap, HashSet, VecDeque};
use std::panic::AssertUnwindSafe;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use common_base::Plugins;
use common_error::ext::{BoxedError, ErrorExt, RetryHint, StackError};
use common_error::status_code::StatusCode;
use common_meta::key::SchemaMetadataManagerRef;
use common_telemetry::{debug, info, warn};
use common_time::util::current_time_millis;
use common_time::{TimeToLive, Timestamp};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use smallvec::SmallVec;
use snafu::{IntoError, ensure};
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{FileId, RegionId};
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::oneshot;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::Instant;

use crate::cache::write_cache::WriteCacheRef;
use crate::compaction::find_dynamic_options;
use crate::compaction::format_panic_reason;
use crate::error::{
    CompactionCancelledSnafu, Error, InvalidRequestSnafu, RegionBusySnafu, RegionNotFoundSnafu,
    RegionStateSnafu, Result, SeriesIndexMergeExpiredSnafu, UnexpectedSnafu, WorkerStoppedSnafu,
};
use crate::manifest::action::RegionEdit;
use crate::metrics::SERIES_INDEX_FAILURES_TOTAL;
use crate::region::options::RegionOptions;
use crate::region::{
    MitoRegion, MitoRegionRef, RegionLeaderState, RegionMapRef, RegionRoleState,
    SeriesIndexPublishFailure,
};
use crate::request::{
    BackgroundNotify, RegionEditOutcome, RegionEditResult, Waiters, WorkerRequest,
    WorkerRequestWithTime,
};
use crate::schedule::remote_job_scheduler::{
    RemoteJobSchedulerRef, SeriesIndexMergeError, SubmissionFailure,
};
use crate::schedule::{CancellableTaskState, RequestCancelResult};
use crate::series_index::coverage::MERGE_BUCKET_SECONDS;
use crate::series_index::{
    DEFAULT_MERGE_FAN_IN, MERGE_FAN_IN_RANGE, SeriesIndexMergeInput, SeriesIndexMergeOutput,
    is_sparse_metric_metadata, validate_remote_removed,
};
use crate::sst::FormatType;
use crate::sst::file::{FileHandle, FileMeta, PartitionExprRef, RegionFileId};
use crate::sst::file_map::FileMap;
use crate::sst::narthex;
use crate::time_provider::TimeProviderRef;
use crate::wal::EntryId;

// Higher-priority wakes replace lower ones in the ready queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum MaintenanceTrigger {
    // Look for another disjoint group, without signalling new work to active attempts.
    Refill,
    Flush,
    Periodic,
    Manual,
}

/// Commands serialized with periodic series-index maintenance.
#[derive(Debug)]
pub(crate) enum SeriesIndexCommand {
    Reconcile {
        region: MitoRegionRef,
        sender: oneshot::Sender<Result<()>>,
    },
    Wake,
    Stop,
}

struct TrackedAttempt {
    region_id: RegionId,
    origin: Weak<MitoRegion>,
    state: CancellableTaskState,
}

/// Shared lifecycle state and command sender for a worker's series-index task.
pub(crate) struct SeriesIndexTaskState {
    worker_id: u32,
    running: AtomicBool,
    sender: Sender<SeriesIndexCommand>,
    pending: Mutex<HashSet<RegionId>>,
    attempts: Mutex<HashMap<u64, TrackedAttempt>>,
    pub(crate) worker: Option<Sender<WorkerRequestWithTime>>,
}

impl SeriesIndexTaskState {
    pub(crate) fn new(worker_id: u32, channel_size: usize) -> (Self, Receiver<SeriesIndexCommand>) {
        let (sender, receiver) = mpsc::channel(channel_size);
        (
            Self {
                worker_id,
                running: AtomicBool::new(true),
                sender,
                pending: Mutex::new(HashSet::new()),
                attempts: Mutex::new(HashMap::new()),
                worker: None,
            },
            receiver,
        )
    }

    pub(crate) fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// Requests immediate maintenance for this region.
    pub(crate) fn wake(&self, region_id: RegionId) {
        let mut pending = self.pending.lock().unwrap();
        if !self.is_running() {
            return;
        }
        pending.insert(region_id);
        // After handling any queued command, the receiver checks pending regions.
        if self.sender.capacity() == self.sender.max_capacity() {
            let _ = self.sender.try_send(SeriesIndexCommand::Wake);
        }
    }

    /// Forgets a wake when the worker unregisters the region.
    pub(crate) fn forget_wake(&self, region_id: RegionId) {
        self.pending.lock().unwrap().remove(&region_id);
    }

    fn take_pending(&self) -> HashSet<RegionId> {
        std::mem::take(&mut *self.pending.lock().unwrap())
    }

    fn register_attempt(
        &self,
        attempt_id: u64,
        region_id: RegionId,
        origin: &MitoRegionRef,
        state: CancellableTaskState,
    ) {
        self.attempts.lock().unwrap().insert(
            attempt_id,
            TrackedAttempt {
                region_id,
                origin: Arc::downgrade(origin),
                state,
            },
        );
    }

    fn finish_attempt(&self, attempt_id: u64) {
        self.attempts.lock().unwrap().remove(&attempt_id);
    }

    /// Cancels only attempts belonging to the replaced region instance.
    pub(crate) fn cancel_instance(&self, region: &MitoRegionRef) {
        let origin = Arc::downgrade(region);
        let states: Vec<_> = self
            .attempts
            .lock()
            .unwrap()
            .values()
            .filter(|attempt| {
                attempt.region_id == region.region_id && Weak::ptr_eq(&attempt.origin, &origin)
            })
            .map(|attempt| attempt.state.clone())
            .collect();
        for state in states {
            let _ = state.request_cancel();
        }
    }

    /// Returns a receiver for build completion, or RegionBusy if the queue is full.
    pub(crate) fn try_reconcile(
        &self,
        region: MitoRegionRef,
    ) -> Result<oneshot::Receiver<Result<()>>> {
        ensure!(self.is_running(), WorkerStoppedSnafu { id: self.worker_id });
        let region_id = region.region_id;
        let (sender, receiver) = oneshot::channel();
        self.sender
            .try_send(SeriesIndexCommand::Reconcile { region, sender })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => RegionBusySnafu { region_id }.build(),
                mpsc::error::TrySendError::Closed(_) => {
                    WorkerStoppedSnafu { id: self.worker_id }.build()
                }
            })?;
        Ok(receiver)
    }

    pub(crate) fn stop(&self) {
        if self.running.swap(false, Ordering::AcqRel) {
            self.pending.lock().unwrap().clear();
            let states: Vec<_> = self
                .attempts
                .lock()
                .unwrap()
                .values()
                .map(|attempt| attempt.state.clone())
                .collect();
            for state in states {
                let _ = state.request_cancel();
            }
            // A full queue already wakes the task, which checks the running flag.
            let _ = self.sender.try_send(SeriesIndexCommand::Stop);
        }
    }
}

struct SeriesTaskResources {
    worker_id: u32,
    write_cache: Option<WriteCacheRef>,
    regions: RegionMapRef,
    schema_metadata_manager: SchemaMetadataManagerRef,
    state: Arc<SeriesIndexTaskState>,
    plugins: Plugins,
    unknown_file_lingering_time: Duration,
    local_semaphore: Arc<Semaphore>,
    /// Cache the flush path fills; an expired window can no longer admit a skip.
    series_index_cache: Option<Arc<crate::series_index::cache::SeriesIndexCache>>,
    #[cfg(test)]
    periodic_maintenance_runs: AtomicUsize,
    #[cfg(test)]
    selection_calls: AtomicUsize,
}

/// Starts Narthex series maintenance on the compaction runtime.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_series_index_tasks(
    worker_id: u32,
    write_cache: Option<WriteCacheRef>,
    regions: RegionMapRef,
    schema_metadata_manager: SchemaMetadataManagerRef,
    state: Arc<SeriesIndexTaskState>,
    receiver: Receiver<SeriesIndexCommand>,
    interval: Duration,
    time_provider: TimeProviderRef,
    plugins: Plugins,
    unknown_file_lingering_time: Duration,
    dispatch_semaphore: Arc<Semaphore>,
    series_index_cache: Option<Arc<crate::series_index::cache::SeriesIndexCache>>,
) -> JoinHandle<()> {
    let resources = Arc::new(SeriesTaskResources {
        worker_id,
        write_cache,
        regions,
        schema_metadata_manager,
        state,
        plugins,
        unknown_file_lingering_time,
        local_semaphore: Arc::new(Semaphore::new(1)),
        series_index_cache,
        #[cfg(test)]
        periodic_maintenance_runs: AtomicUsize::new(0),
        #[cfg(test)]
        selection_calls: AtomicUsize::new(0),
    });
    common_runtime::spawn_compact(async move {
        // Unit tests exercise the defaults independently of the host environment.
        let setting = |name: &str| {
            if cfg!(test) {
                None
            } else {
                std::env::var(name).ok()
            }
        };
        let max_remote_merges = remote_merges_per_region(
            setting("GREPTIMEDB_SERIES_INDEX_MAX_REMOTE_MERGES_PER_REGION").as_deref(),
        );
        let merge_fan_in =
            parse_merge_fan_in(setting("GREPTIMEDB_SERIES_INDEX_MERGE_FAN_IN").as_deref());
        info!(
            "Series index merge fan-in: {merge_fan_in}, remote merges per region: {max_remote_merges}"
        );
        SeriesIndexTask {
            merge_fan_in,
            max_remote_merges,
            resources,
            failed_merge: HashMap::new(),
            planned: HashMap::new(),
            suppressed: HashMap::new(),
            ready: VecDeque::new(),
            ready_wakes: HashMap::new(),
            attempts: HashMap::new(),
            active_by_region: HashMap::new(),
            pending_manual: HashMap::new(),
            deferred_wakes: HashMap::new(),
            drivers: FuturesUnordered::new(),
            dispatch_semaphore,
            waits_for_local_slot: false,
            next_attempt_id: 1,
            receiver,
            interval,
            time_provider,
        }
        .run()
        .await;
    })
}

fn parse_merge_fan_in(value: Option<&str>) -> usize {
    value
        .and_then(|s| s.parse().ok())
        .filter(|v| MERGE_FAN_IN_RANGE.contains(v))
        .unwrap_or(DEFAULT_MERGE_FAN_IN)
}

// Automatic remote merges can overlap only on disjoint inputs. Manual passes,
// local maintenance and stale index repair stay exclusive.
fn remote_merges_per_region(value: Option<&str>) -> usize {
    value
        .and_then(|s| s.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(8)
}

struct AttemptRecord {
    parallel_inputs: Option<Vec<FileId>>,
    rank: Option<MergeRank>,
    state: CancellableTaskState,
    manual: Option<oneshot::Sender<Result<()>>>,
    origin: Weak<MitoRegion>,
    woken_during: Option<MaintenanceTrigger>,
}

struct FailedMerge {
    origin: Weak<MitoRegion>,
    rank: MergeRank,
}

struct PendingManual {
    origin: Weak<MitoRegion>,
    sender: oneshot::Sender<Result<()>>,
}

/// A wake held while an attempt of a replaced instance runs.
struct DeferredWake {
    origin: Weak<MitoRegion>,
    wake: ReadyWake,
}

/// Maintenance work queued for one region.
///
/// A manual request and a background trigger are tracked apart, so removing a request
/// that belongs to a replaced region cannot drop a wake for the current one.
#[derive(Clone, Copy, Default)]
struct ReadyWake {
    background: Option<MaintenanceTrigger>,
    manual: bool,
}

impl ReadyWake {
    fn add(&mut self, trigger: MaintenanceTrigger) {
        if trigger == MaintenanceTrigger::Manual {
            self.manual = true;
        } else if self.background.is_none_or(|current| trigger > current) {
            self.background = Some(trigger);
        }
    }

    /// Folds another wake into this one, keeping both parts at their highest priority.
    fn merge(&mut self, other: ReadyWake) {
        if other.manual {
            self.add(MaintenanceTrigger::Manual);
        }
        if let Some(background) = other.background {
            self.add(background);
        }
    }

    fn from_trigger(trigger: MaintenanceTrigger) -> Self {
        let mut wake = Self::default();
        wake.add(trigger);
        wake
    }
}

/// Wake state a scheduling pass carries into the attempt it starts.
struct AttemptWake {
    /// The manual request this attempt answers.
    manual: Option<oneshot::Sender<Result<()>>>,
    /// Background wake no running attempt recorded; a manual pass owes it when it ends.
    woken_during: Option<MaintenanceTrigger>,
}

struct SeriesIndexTask {
    merge_fan_in: usize,
    max_remote_merges: usize,
    resources: Arc<SeriesTaskResources>,
    failed_merge: HashMap<RegionId, FailedMerge>,
    planned: HashMap<RegionId, PlannedMerges>,
    suppressed: HashMap<RegionId, Weak<MitoRegion>>,
    ready: VecDeque<RegionId>,
    ready_wakes: HashMap<RegionId, ReadyWake>,
    attempts: HashMap<u64, AttemptRecord>,
    active_by_region: HashMap<RegionId, Vec<u64>>,
    /// Manual requests waiting for this region's in-flight attempt, in arrival order.
    /// Each entry gets its own pass, as the inline maintenance loop gave each one.
    pending_manual: HashMap<RegionId, VecDeque<PendingManual>>,
    /// Wakes for a region instance whose attempt belongs to an older instance that
    /// cannot be cancelled yet. Released when that older attempt completes.
    deferred_wakes: HashMap<RegionId, DeferredWake>,
    drivers: FuturesUnordered<JoinHandle<DriverCompletion>>,
    dispatch_semaphore: Arc<Semaphore>,
    /// Whether the ready queue waits for this worker's only local execution slot.
    ///
    /// A driver frees that slot and reports its completion, so the event loop gains
    /// nothing from awaiting a dispatch permit while this is set.
    waits_for_local_slot: bool,
    next_attempt_id: u64,
    receiver: Receiver<SeriesIndexCommand>,
    interval: Duration,
    time_provider: TimeProviderRef,
}

const REMOTE_MERGE_BUDGET_MARGIN: Duration = Duration::from_secs(60);
const REMOTE_MERGE_BUDGET_MAX: Duration = Duration::from_secs(60 * 60);

/// Returns the bucket containing the whole inclusive file range.
fn index_bucket(file: &FileHandle) -> Option<i64> {
    let (first, last) = file.time_range();
    let first = first.split().0.div_euclid(MERGE_BUCKET_SECONDS);
    let last = last.split().0.div_euclid(MERGE_BUCKET_SECONDS);
    (first == last).then_some(first)
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct MergeRank {
    total_bytes: u128,
    file_ids: SmallVec<[FileId; DEFAULT_MERGE_FAN_IN]>,
}

/// Sample and index compactions run independently. Expired samples still
/// need their labels until their removal is visible in the manifest.
fn pick_expired_indexes<'a>(
    samples: impl Iterator<Item = &'a FileHandle>,
    indexes: impl Iterator<Item = &'a FileHandle>,
    now: Timestamp,
    ttl: TimeToLive,
) -> Vec<FileHandle> {
    let oldest = samples.map(|file| file.time_range().0).min();
    indexes
        .filter(|file| {
            oldest.is_none_or(|start| file.time_range().1 < start) && file.is_expired(&now, &ttl)
        })
        .cloned()
        .collect()
}

/// A plan must not hold a reader reference. Region sync can replace a file's
/// lifetime even when the old and new handles share interned metadata.
#[derive(Clone)]
struct PlannedGroup {
    rank: MergeRank,
    // Inherited files can belong to a different Region.
    owners: SmallVec<[RegionId; DEFAULT_MERGE_FAN_IN]>,
}

#[derive(Default)]
struct PlannedMerges {
    metadata: Weak<store_api::metadata::RegionMetadata>,
    groups: VecDeque<PlannedGroup>,
}

impl PlannedMerges {
    fn pop_current(
        &mut self,
        files: &FileMap<FileHandle>,
        reserved: &HashSet<FileId>,
    ) -> Option<(MergeRank, Vec<FileHandle>)> {
        let group = self.groups.pop_front()?;
        let mut inputs = Vec::with_capacity(group.rank.file_ids.len());
        for (&id, owner) in group.rank.file_ids.iter().zip(group.owners) {
            let Some(live) = files.get(&id).filter(|file| {
                !reserved.contains(&id)
                    && file.file_id() == RegionFileId::new(owner, id)
                    && !file.is_deleted()
            }) else {
                self.groups.clear();
                return None;
            };
            inputs.push(live.clone());
        }
        Some((group.rank, inputs))
    }
}

#[cfg(test)]
fn pick_index_merge<'a>(
    files: impl Iterator<Item = &'a FileHandle>,
    after: Option<&MergeRank>,
    fan_in: usize,
) -> Option<MergeRank> {
    pick_index_merges(files, after, fan_in, 1)
        .pop_front()
        .map(|group| group.rank)
}

/// Pick disjoint groups in the same order as repeated single picks. Series
/// merges can mix index coverage and partition scopes (see #11504).
fn pick_index_merges<'a>(
    files: impl Iterator<Item = &'a FileHandle>,
    after: Option<&MergeRank>,
    fan_in: usize,
    limit: usize,
) -> VecDeque<PlannedGroup> {
    let mut files = files
        .filter(|file| !file.is_deleted())
        .filter_map(|file| index_bucket(file).map(|bucket| (bucket, file)))
        .collect::<Vec<_>>();
    files.sort_unstable_by_key(|(bucket, file)| (*bucket, file.size(), file.meta_ref().file_id));
    let mut groups = VecDeque::new();
    let mut start = 0;
    while groups.len() < limit {
        let Some((offset, group)) = pick_group(&files[start..], after, fan_in) else {
            break;
        };
        groups.push_back(group);
        if after.is_some() || groups.len() == limit {
            break;
        }
        if offset == 0 {
            start += fan_in;
        } else {
            // Keep smaller files or earlier buckets skipped by the selected window.
            let first = start + offset;
            files.drain(first..first + fan_in);
        }
    }
    groups
}

fn pick_group(
    files: &[(i64, &FileHandle)],
    after: Option<&MergeRank>,
    fan_in: usize,
) -> Option<(usize, PlannedGroup)> {
    // Compare borrowed windows in MergeRank order. Only the winner needs to own its IDs.
    fn file_ids(inputs: &[(i64, &FileHandle)]) -> impl Iterator<Item = FileId> {
        inputs.iter().map(|(_, file)| file.meta_ref().file_id)
    }

    let mut candidates = files
        .windows(fan_in)
        .enumerate()
        .filter_map(|(offset, inputs)| {
            let (bucket, largest) = inputs.last()?;
            if inputs[0].0 != *bucket {
                return None;
            }
            let total_bytes = inputs.iter().map(|(_, file)| u128::from(file.size())).sum();
            if !crate::compaction::bytes_balanced(u128::from(largest.size()), total_bytes) {
                return None;
            }
            let wraps = after.is_some_and(|last| {
                total_bytes
                    .cmp(&last.total_bytes)
                    .then_with(|| file_ids(inputs).cmp(last.file_ids.iter().copied()))
                    .is_le()
            });
            Some(((wraps, total_bytes), offset, inputs))
        });
    // Within one bucket the sorted sizes make each window sum nondecreasing.
    // With equal sums every file in the slide has the same size, so IDs break ties.
    let ((_, total_bytes), offset, inputs) =
        if after.is_none() && files.first().map(|f| f.0) == files.last().map(|f| f.0) {
            candidates.next()
        } else {
            candidates.min_by(|(a, _, left), (b, _, right)| {
                a.cmp(b).then_with(|| file_ids(left).cmp(file_ids(right)))
            })
        }?;
    let group = PlannedGroup {
        rank: MergeRank {
            total_bytes,
            file_ids: file_ids(inputs).collect(),
        },
        owners: inputs.iter().map(|(_, file)| file.region_id()).collect(),
    };
    Some((offset, group))
}

/// What a scheduling pass may do with a region that already has attempts.
enum Reservation {
    /// New work may start; these inputs are already taken by running attempts.
    Ready(HashSet<FileId>),
    /// Attempts of the current instance hold the region; the wake is recorded on them.
    Busy,
    /// An attempt of a replaced instance cannot be cancelled yet; the wake waits for it.
    Replaced,
}

struct SelectedMerge {
    rank: Option<MergeRank>,
    inputs: Vec<FileHandle>,
    metadata: RegionMetadataRef,
    truncated: Option<EntryId>,
    options: RegionOptions,
    scope: Option<PartitionExprRef>,
    remote_eligible: bool,
}

struct MergeAttempt {
    attempt_id: u64,
    region: MitoRegionRef,
    metadata: RegionMetadataRef,
    truncated: Option<EntryId>,
    inputs: Vec<FileHandle>,
    options: RegionOptions,
    scope: Option<PartitionExprRef>,
    remote_eligible: bool,
    /// Local execution slot reserved at scheduling time for a definitely-local attempt.
    local_permit: Option<OwnedSemaphorePermit>,
    state: CancellableTaskState,
}

struct DriverCompletion {
    attempt_id: u64,
    region_id: RegionId,
    outcome: AttemptOutcome,
}

enum AttemptOutcome {
    Published,
    Failed(Error),
    Skipped(Error),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OutcomeKind {
    Published,
    Failed,
    Skipped,
}

impl AttemptOutcome {
    fn kind(&self) -> OutcomeKind {
        match self {
            Self::Published => OutcomeKind::Published,
            Self::Failed(_) => OutcomeKind::Failed,
            Self::Skipped(_) => OutcomeKind::Skipped,
        }
    }

    fn into_result(self) -> Result<()> {
        match self {
            Self::Published => Ok(()),
            Self::Failed(error) | Self::Skipped(error) => Err(error),
        }
    }
}

struct AttemptGuard {
    state: Arc<SeriesIndexTaskState>,
    attempt_id: u64,
}

impl Drop for AttemptGuard {
    fn drop(&mut self) {
        self.state.finish_attempt(self.attempt_id);
    }
}

enum PublicationSource {
    Local,
    Remote {
        output_file_id: FileId,
        deadline: Instant,
        removed_file_ids: Vec<crate::sst::file::RegionFileId>,
    },
}

fn series_index_file_current(scope: &Option<PartitionExprRef>, file: &FileMeta) -> bool {
    file.partition_expr == *scope
}

/// Whether this attempt must run in this worker's single local merge slot.
fn is_local_execution(resources: &SeriesTaskResources, selected: &SelectedMerge) -> bool {
    if !selected.remote_eligible {
        return true;
    }
    // Without a series merger every attempt runs locally, so it reserves this worker's
    // only execution slot before it is dispatched. An attempt that may run remotely
    // keeps its node-wide dispatch permit and waits for that slot only on the fallback
    // path.
    let remote_capable = resources
        .plugins
        .get::<RemoteJobSchedulerRef>()
        .is_some_and(|scheduler| scheduler.series_index_merger().is_some());
    // A region whose own options decide the compaction strategy never asks the table,
    // so a remote merge disabled there is final for this attempt.
    let options_decide_local =
        selected.options.compaction_override && !selected.options.compaction.remote_compaction();
    !remote_capable || options_decide_local
}

fn select_merge(
    region: &MitoRegionRef,
    trigger: MaintenanceTrigger,
    after: Option<&MergeRank>,
    reserved: &HashSet<FileId>,
    planned: &mut PlannedMerges,
    fan_in: usize,
    limit: usize,
) -> Result<Option<SelectedMerge>> {
    let version = region.version();
    let ssts = version.ssts.clone();
    let metadata = version.metadata.clone();
    let truncated = version.truncated_entry_id;
    let options = version.options.clone();
    drop(version);
    let files = ssts.series_indexes();
    let single = trigger == MaintenanceTrigger::Manual
        || after.is_some()
        || !options.compaction_override
        || !options.compaction.remote_compaction();
    if single || planned.metadata.as_ptr() != Arc::as_ptr(&metadata) {
        planned.groups.clear();
    }
    let picked = if let Some(group) = planned.pop_current(files, reserved) {
        Some(group)
    } else if files.len() >= fan_in {
        planned.metadata = Arc::downgrade(&metadata);
        planned.groups = pick_index_merges(
            files
                .values()
                .filter(|file| !reserved.contains(&file.meta_ref().file_id)),
            after,
            fan_in,
            if single { 1 } else { limit },
        );
        planned.pop_current(files, reserved)
    } else {
        None
    };
    if picked.is_none()
        && (trigger <= MaintenanceTrigger::Flush || !reserved.is_empty() || files.is_empty())
    {
        return Ok(None);
    }
    let scope: Option<PartitionExprRef> =
        crate::region::parse_partition_expr(metadata.partition_expr.as_deref())?.map(Into::into);
    let current = |file: &FileMeta| series_index_file_current(&scope, file);
    let (inputs, rank) = if let Some((rank, group)) = picked {
        (group, Some(rank))
    } else if let Some(stale) = files
        .values()
        .find(|file| !file.is_deleted() && !current(file.meta_ref()))
    {
        (vec![stale.clone()], None)
    } else {
        return Ok(None);
    };
    // Series files carry labels only, so no index provider is required to merge them.
    drop(ssts);
    let remote_eligible = inputs.len() == fan_in
        && inputs
            .iter()
            .all(|file| file.meta_ref().partition_expr == scope);
    Ok(Some(SelectedMerge {
        rank,
        inputs,
        metadata,
        truncated,
        options,
        scope,
        remote_eligible,
    }))
}

impl SeriesIndexTask {
    /// Runs periodic maintenance until the worker stops.
    async fn run(mut self) {
        let worker_id = self.resources.worker_id;
        info!("Start series-index background task, worker: {worker_id}");
        let interval = self.time_provider.wait_duration(self.interval);
        let mut fallback = Instant::now() + interval;
        while self.resources.state.is_running() {
            if Instant::now() >= fallback {
                self.maintain_all().await;
                fallback = Instant::now() + interval;
            }
            self.drain_completed();
            self.collect_pending();
            self.try_schedule_ready(None);
            if !self.resources.state.is_running() {
                break;
            }
            let drivers_branch = !self.drivers.is_empty();
            let permit_branch = self.awaits_dispatch_permit();
            enum Event {
                Command(Option<SeriesIndexCommand>),
                Driver(Option<std::result::Result<DriverCompletion, JoinError>>),
                Periodic,
                Permit(std::result::Result<OwnedSemaphorePermit, tokio::sync::AcquireError>),
            }
            let event = tokio::select! {
                biased;
                command = self.receiver.recv() => Event::Command(command),
                joined = self.drivers.next(), if drivers_branch => Event::Driver(joined),
                _ = tokio::time::sleep_until(fallback) => Event::Periodic,
                permit = self.dispatch_semaphore.clone().acquire_owned(), if permit_branch => Event::Permit(permit),
            };
            match event {
                Event::Command(None) | Event::Command(Some(SeriesIndexCommand::Stop)) => break,
                Event::Command(Some(SeriesIndexCommand::Wake)) => {}
                Event::Command(Some(SeriesIndexCommand::Reconcile { region, sender })) => {
                    self.handle_manual(region, sender);
                }
                Event::Driver(Some(Ok(completion))) => self.handle_completion(completion),
                Event::Driver(Some(Err(error))) => {
                    warn!(error; "Series-index merge driver task failed");
                }
                Event::Driver(None) => {}
                Event::Periodic => {
                    self.maintain_all().await;
                    fallback = Instant::now() + interval;
                }
                Event::Permit(Ok(permit)) => self.try_schedule_ready(Some(permit)),
                Event::Permit(Err(_)) => {}
            }
        }
        self.shutdown().await;
    }

    fn drain_completed(&mut self) {
        loop {
            match self.drivers.next().now_or_never() {
                Some(Some(Ok(completion))) => self.handle_completion(completion),
                Some(Some(Err(error))) => {
                    warn!(error; "Series-index merge driver task failed");
                }
                Some(None) | None => break,
            }
        }
    }

    fn collect_pending(&mut self) {
        for region_id in self.resources.state.take_pending() {
            self.enqueue_ready(region_id, MaintenanceTrigger::Flush);
        }
    }

    // Retire an old instance only after every outstanding publisher has either
    // accepted cancellation or finished committing. Its late callbacks carry
    // distinct attempt IDs and cannot release the new instance's reservations.
    fn reserved_inputs(
        &mut self,
        region: &MitoRegionRef,
        trigger: MaintenanceTrigger,
    ) -> Reservation {
        let id = region.region_id;
        let Some(active) = self.active_by_region.get(&id).cloned() else {
            // A refill can outlive the last attempt while waiting for a node permit.
            return if trigger == MaintenanceTrigger::Refill {
                Reservation::Busy
            } else {
                Reservation::Ready(HashSet::new())
            };
        };
        let origin = Arc::downgrade(region);
        // A missing record leaves its reservations unknown. Treat the Region as busy.
        let Some(first) = active
            .first()
            .and_then(|attempt_id| self.attempts.get(attempt_id))
        else {
            return Reservation::Busy;
        };
        let same = first.origin.ptr_eq(&origin);
        let mut blocked = trigger == MaintenanceTrigger::Manual
            || self.pending_manual.contains_key(&id)
            || active.len() >= self.max_remote_merges;
        let mut reserved = HashSet::new();
        let mut replaceable = true;
        for attempt_id in &active {
            let Some(record) = self.attempts.get_mut(attempt_id) else {
                return Reservation::Busy;
            };
            // A manual request is carried by `pending_manual`. Recording it here would
            // hide the background wake that arrived in the same queue entry, because a
            // manual trigger outranks it.
            if !matches!(
                trigger,
                MaintenanceTrigger::Refill | MaintenanceTrigger::Manual
            ) {
                record.woken_during = record.woken_during.max(Some(trigger));
            }
            if !same {
                replaceable &= matches!(
                    record.state.request_cancel(),
                    RequestCancelResult::CancelIssued | RequestCancelResult::AlreadyCancelling
                );
            } else if let Some(inputs) = &record.parallel_inputs {
                if !blocked {
                    reserved.extend(inputs.iter().copied());
                }
            } else {
                blocked = true;
            }
        }
        if !same {
            if replaceable {
                // Every attempt of the replaced instance accepted the cancellation, so the
                // current instance may start.
                self.planned.remove(&id);
                self.active_by_region.remove(&id);
                return Reservation::Ready(HashSet::new());
            }
            // An attempt that already started committing keeps the wake until it finishes.
            return Reservation::Replaced;
        }
        if blocked {
            Reservation::Busy
        } else {
            Reservation::Ready(reserved)
        }
    }

    fn enqueue_ready(&mut self, region_id: RegionId, trigger: MaintenanceTrigger) {
        use std::collections::hash_map::Entry;

        match self.ready_wakes.entry(region_id) {
            Entry::Occupied(mut entry) => entry.get_mut().add(trigger),
            Entry::Vacant(entry) => {
                entry.insert(ReadyWake::from_trigger(trigger));
                self.ready.push_back(region_id);
            }
        }
    }

    /// Queues both parts of a wake that was held while an older attempt ran.
    fn enqueue_wake(&mut self, region_id: RegionId, wake: ReadyWake) {
        if wake.manual {
            self.enqueue_ready(region_id, MaintenanceTrigger::Manual);
        }
        if let Some(background) = wake.background {
            self.enqueue_ready(region_id, background);
        }
    }

    /// Puts a region back at the front of the ready queue with the wakes it had.
    fn requeue(&mut self, region_id: RegionId, wake: ReadyWake) {
        self.ready.push_front(region_id);
        self.ready_wakes.insert(region_id, wake);
    }

    /// Records a background wake on every attempt currently running for the region.
    ///
    /// Returns the wake when no running attempt records it, so a manual pass can carry it
    /// into the attempt it starts instead of losing it while the slot is busy.
    fn record_background_wake(
        &mut self,
        region_id: RegionId,
        background: MaintenanceTrigger,
    ) -> Option<MaintenanceTrigger> {
        // `Refill` only asks for another disjoint group and a manual request is carried by
        // `pending_manual`; neither describes a wake the region still owes itself.
        let background = match background {
            MaintenanceTrigger::Refill | MaintenanceTrigger::Manual => return None,
            background => background,
        };
        let Some(active) = self.active_by_region.get(&region_id) else {
            return Some(background);
        };
        let mut recorded = false;
        for attempt_id in active.clone() {
            if let Some(record) = self.attempts.get_mut(&attempt_id) {
                record.woken_during = record.woken_during.max(Some(background));
                recorded = true;
            }
        }
        (!recorded).then_some(background)
    }

    /// Whether the event loop can await a node-wide dispatch permit for the ready queue.
    ///
    /// A region parked on this worker's local execution slot is released by a driver
    /// completion. Awaiting the dispatch permit for it would only re-acquire and drop
    /// that permit in a loop without making progress.
    fn awaits_dispatch_permit(&self) -> bool {
        !self.ready.is_empty() && !self.waits_for_local_slot
    }

    /// Whether a remote executor can run a series-index merge outside this worker.
    fn remote_merger(&self) -> bool {
        self.resources
            .plugins
            .get::<RemoteJobSchedulerRef>()
            .is_some_and(|scheduler| scheduler.series_index_merger().is_some())
    }

    /// Whether every attempt this region can start must use this worker's only slot.
    fn runs_only_locally(&self, region: &MitoRegionRef) -> bool {
        let options = &region.version().options;
        // A region whose own options decide the compaction strategy never asks the table.
        (options.compaction_override && !options.compaction.remote_compaction())
            || !self.remote_merger()
    }

    fn try_schedule_ready(&mut self, mut permit: Option<OwnedSemaphorePermit>) {
        self.waits_for_local_slot = false;
        // Regions whose attempt must run locally while this worker's only slot is busy.
        // They are set aside so remote work queued behind them still starts, and go back
        // in front of the queue when the pass ends.
        let mut parked = Vec::new();
        // One pass looks at the regions queued when it started. Anything it requeues waits
        // for the next pass, so a busy slot cannot spin here.
        let mut budget = self.ready.len();
        while self.resources.state.is_running() && budget > 0 {
            budget -= 1;
            let Some(region_id) = self.ready.pop_front() else {
                break;
            };
            let Some(wake) = self.ready_wakes.remove(&region_id) else {
                continue;
            };
            let Some(region) = self.resources.regions.get_region(region_id) else {
                self.failed_merge.remove(&region_id);
                self.planned.remove(&region_id);
                self.deferred_wakes.remove(&region_id);
                self.prune_stale_pending_manual(region_id, None);
                continue;
            };
            self.prune_stale_pending_manual(region_id, Some(&region));
            // Manual work comes from the queue, so a request pruned above leaves the
            // background trigger that arrived alongside it intact.
            let trigger = if wake.manual && self.pending_manual.contains_key(&region_id) {
                MaintenanceTrigger::Manual
            } else if let Some(background) = wake.background {
                background
            } else {
                continue;
            };
            // A manual request is explicit, so it runs even after a failed attempt.
            if trigger != MaintenanceTrigger::Manual && self.is_suppressed(&region) {
                continue;
            }
            // The background part must not be lost when a manual request wins the queue
            // entry: the running attempts owe it, or the attempt this pass starts does.
            let unowed = wake
                .background
                .and_then(|background| self.record_background_wake(region_id, background));
            let reserved = match self.reserved_inputs(&region, trigger) {
                Reservation::Ready(reserved) => reserved,
                // Attempts of this instance hold the region; the wake rides on them.
                Reservation::Busy => continue,
                // An attempt of the replaced instance cannot be cancelled any more. Its
                // completion queues the whole wake again.
                Reservation::Replaced => {
                    self.defer_wake(region_id, &region, wake);
                    continue;
                }
            };
            let eligible = {
                let version = region.version();
                version.options.sst_format == Some(FormatType::Narthex)
                    && !version.has_pending_tails()
                    && region.can_run_series_index_maintenance()
                    && !region.manifest_ctx.awaits_leader_lease()
            };
            if !eligible {
                self.planned.remove(&region_id);
                // A queued manual request cannot wait for a region that may never become
                // eligible again, so report why it cannot start.
                let blocked = match self.validate_manual_region(&region) {
                    Ok(()) => match region.version().ensure_no_pending_tails() {
                        Ok(()) => RegionStateSnafu {
                            region_id,
                            state: region.state(),
                            expect: RegionRoleState::Leader(RegionLeaderState::Writable),
                        }
                        .build(),
                        Err(error) => error,
                    },
                    Err(error) => error,
                };
                self.fail_pending_manual(region_id, blocked);
                continue;
            }
            // A region that can only run here gains nothing from selecting a group while
            // the slot is busy: the pass would discard the selection and repeat it for
            // every queued region. Manual work still selects, because a pass with nothing
            // to merge answers its request without the slot.
            if trigger != MaintenanceTrigger::Manual
                && self.resources.local_semaphore.available_permits() == 0
                && self.runs_only_locally(&region)
            {
                parked.push((region_id, wake));
                continue;
            }
            let dispatch_permit = match permit.take() {
                Some(permit) => permit,
                None => match self.dispatch_semaphore.clone().try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => {
                        self.requeue(region_id, wake);
                        break;
                    }
                },
            };
            #[cfg(test)]
            self.resources
                .selection_calls
                .fetch_add(1, Ordering::Relaxed);
            let after = self.failed_merge_rank(&region);
            let active = self.active_by_region.get(&region_id).map_or(0, Vec::len);
            let selected = match select_merge(
                &region,
                trigger,
                after.as_ref(),
                &reserved,
                self.planned.entry(region_id).or_default(),
                self.merge_fan_in,
                self.max_remote_merges.saturating_sub(active).max(1),
            ) {
                Ok(Some(selected)) => selected,
                Ok(None) => {
                    drop(dispatch_permit);
                    self.planned.remove(&region_id);
                    // A pass with nothing to merge succeeds, as it did inline.
                    self.complete_pending_manual(region_id);
                    continue;
                }
                Err(error) => {
                    drop(dispatch_permit);
                    self.planned.remove(&region_id);
                    warn!(error; "Failed to compact series indexes in region {region_id}");
                    self.fail_pending_manual(region_id, error);
                    continue;
                }
            };
            let parallel = trigger != MaintenanceTrigger::Manual
                && selected.remote_eligible
                && selected.options.compaction_override
                && selected.options.compaction.remote_compaction()
                && self.remote_merger();
            if !parallel {
                self.planned.remove(&region_id);
            }
            if !reserved.is_empty() && !parallel {
                continue;
            }
            let local_execution = !parallel && is_local_execution(&self.resources, &selected);
            let local_permit = if local_execution {
                match self.resources.local_semaphore.clone().try_acquire_owned() {
                    Ok(local_permit) => Some(local_permit),
                    Err(_) => {
                        // This worker's only slot is busy. Keep the region queued instead of
                        // parking a driver that holds neither permit, so the node-wide
                        // dispatch permit still bounds the attempts in flight. The driver
                        // holding the slot reports its completion, which resumes the queue.
                        // The permit stays in hand for the next candidate of this pass,
                        // instead of being handed to another worker that already waits.
                        permit = Some(dispatch_permit);
                        // The selection consumed a planned group; re-plan on the next pass.
                        self.planned.remove(&region_id);
                        parked.push((region_id, wake));
                        continue;
                    }
                }
            } else {
                None
            };
            let manual = self.next_pending_manual(region_id);
            // A background pass is its own wake; only a manual pass owes the wake that no
            // running attempt recorded.
            let woken_during = match trigger {
                MaintenanceTrigger::Manual => unowed,
                _ => None,
            };
            self.spawn_attempt(
                region,
                selected,
                dispatch_permit,
                local_permit,
                AttemptWake {
                    manual,
                    woken_during,
                },
                parallel,
            );
            if parallel {
                let count = active + 1;
                crate::metrics::SERIES_INDEX_REMOTE_DISPATCHES
                    .with_label_values(&[&count.to_string()])
                    .inc();
                if count < self.max_remote_merges {
                    // Go to the back of the queue so other regions also get permits.
                    self.enqueue_ready(region_id, MaintenanceTrigger::Refill);
                }
            }
        }
        // A parked region is resumed by the local driver, so a queue that holds nothing
        // else must not await a dispatch permit. Work that is still queued, such as a
        // remote region waiting for a node-wide permit, keeps the permit branch armed.
        let parked_local_work = !parked.is_empty() && self.ready.is_empty();
        for (region_id, wake) in parked.into_iter().rev() {
            self.requeue(region_id, wake);
        }
        self.waits_for_local_slot = parked_local_work;
    }

    fn spawn_attempt(
        &mut self,
        region: MitoRegionRef,
        selected: SelectedMerge,
        dispatch_permit: OwnedSemaphorePermit,
        local_permit: Option<OwnedSemaphorePermit>,
        wake: AttemptWake,
        parallel: bool,
    ) {
        let SelectedMerge {
            rank,
            inputs,
            metadata,
            truncated,
            options,
            scope,
            remote_eligible,
        } = selected;
        let attempt_id = self.next_attempt_id;
        self.next_attempt_id = self.next_attempt_id.wrapping_add(1).max(1);
        let region_id = region.region_id;
        let task_state = CancellableTaskState::new();
        self.resources
            .state
            .register_attempt(attempt_id, region_id, &region, task_state.clone());
        let attempt = MergeAttempt {
            attempt_id,
            region: region.clone(),
            metadata,
            truncated,
            inputs,
            options,
            scope,
            remote_eligible,
            local_permit,
            state: task_state.clone(),
        };
        self.attempts.insert(
            attempt_id,
            AttemptRecord {
                parallel_inputs: parallel.then(|| {
                    attempt
                        .inputs
                        .iter()
                        .map(|file| file.meta_ref().file_id)
                        .collect()
                }),
                rank,
                state: task_state,
                manual: wake.manual,
                origin: Arc::downgrade(&region),
                woken_during: wake.woken_during,
            },
        );
        self.active_by_region
            .entry(region_id)
            .or_default()
            .push(attempt_id);
        // Selection may have been blocked by an exclusive candidate. Only
        // consume the rotation cursor once its replacement actually starts.
        self.failed_merge.remove(&region_id);
        self.suppressed.remove(&region_id);
        let resources = self.resources.clone();
        let handle = common_runtime::spawn_compact(async move {
            run_attempt_with_panic_guard(resources, attempt, dispatch_permit).await
        });
        self.drivers.push(handle);
    }

    fn handle_manual(&mut self, region: MitoRegionRef, sender: oneshot::Sender<Result<()>>) {
        if let Err(error) = self.validate_manual_region(&region) {
            let _ = sender.send(Err(error));
            return;
        }
        if let Err(error) = region.version().ensure_no_pending_tails() {
            let _ = sender.send(Err(error));
            return;
        }
        let region_id = region.region_id;
        if region.version().options.sst_format != Some(FormatType::Narthex) {
            let _ = sender.send(
                InvalidRequestSnafu {
                    region_id,
                    reason: "series indexes require Narthex storage",
                }
                .fail(),
            );
            return;
        }
        // A manual request waits for the region's in-flight attempt and then runs its
        // own pass. Maintenance used to run inline, so a caller never saw a busy region.
        self.prune_stale_pending_manual(region_id, Some(&region));
        self.pending_manual
            .entry(region_id)
            .or_default()
            .push_back(PendingManual {
                origin: Arc::downgrade(&region),
                sender,
            });
        self.enqueue_ready(region_id, MaintenanceTrigger::Manual);
        self.try_schedule_ready(None);
    }

    /// Removes and answers every manual request queued for `region_id`.
    fn fail_pending_manual(&mut self, region_id: RegionId, error: Error) {
        let Some(requests) = self.pending_manual.remove(&region_id) else {
            return;
        };
        let mut requests = requests.into_iter();
        let Some(first) = requests.next() else {
            return;
        };
        if requests.len() == 0 {
            let _ = first.sender.send(Err(error));
            return;
        }
        // Several requests waited for the same failure. Report it to each of them
        // instead of rebuilding the rest from its message, which would turn a retryable
        // region state into an argument error. The single-waiter path above keeps
        // returning the original error; this wrapper is only paid when the failure is
        // actually shared.
        let shared = std::sync::Arc::new(error);
        let _ = first.sender.send(Err(shared_manual_failure(&shared)));
        for request in requests {
            let _ = request.sender.send(Err(shared_manual_failure(&shared)));
        }
    }

    /// Answers every manual request queued for `region_id` with success.
    fn complete_pending_manual(&mut self, region_id: RegionId) {
        if let Some(requests) = self.pending_manual.remove(&region_id) {
            for request in requests {
                let _ = request.sender.send(Ok(()));
            }
        }
    }

    /// Fails queued requests that do not belong to `current` and keeps the rest.
    fn prune_stale_pending_manual(&mut self, region_id: RegionId, current: Option<&MitoRegionRef>) {
        let Some(requests) = self.pending_manual.remove(&region_id) else {
            return;
        };
        let mut retained = VecDeque::new();
        let mut stale = Vec::new();
        for request in requests {
            let same = request
                .origin
                .upgrade()
                .is_some_and(|origin| current.is_some_and(|current| Arc::ptr_eq(&origin, current)));
            if same {
                retained.push_back(request);
            } else {
                stale.push(request);
            }
        }
        if !retained.is_empty() {
            self.pending_manual.insert(region_id, retained);
        }
        for request in stale {
            let error = match current {
                Some(_) => InvalidRequestSnafu {
                    region_id,
                    reason: "region was replaced during series-index maintenance",
                }
                .build(),
                None => RegionNotFoundSnafu { region_id }.build(),
            };
            let _ = request.sender.send(Err(error));
        }
    }

    fn defer_wake(&mut self, region_id: RegionId, region: &MitoRegionRef, wake: ReadyWake) {
        use std::collections::hash_map::Entry;

        let origin = Arc::downgrade(region);
        match self.deferred_wakes.entry(region_id) {
            Entry::Occupied(mut entry) => {
                if Weak::ptr_eq(&entry.get().origin, &origin) {
                    entry.get_mut().wake.merge(wake);
                } else {
                    entry.insert(DeferredWake { origin, wake });
                }
            }
            Entry::Vacant(entry) => {
                entry.insert(DeferredWake { origin, wake });
            }
        }
    }

    fn take_deferred_wake(
        &mut self,
        region_id: RegionId,
        current: &MitoRegionRef,
    ) -> Option<ReadyWake> {
        let deferred = self.deferred_wakes.remove(&region_id)?;
        deferred
            .origin
            .upgrade()
            .filter(|origin| Arc::ptr_eq(origin, current))
            .map(|_| deferred.wake)
    }

    /// Takes the oldest queued manual request for the attempt about to start.
    fn next_pending_manual(&mut self, region_id: RegionId) -> Option<oneshot::Sender<Result<()>>> {
        let queue = self.pending_manual.get_mut(&region_id)?;
        let sender = queue.pop_front().map(|request| request.sender);
        if queue.is_empty() {
            self.pending_manual.remove(&region_id);
        }
        sender
    }

    fn handle_completion(&mut self, completion: DriverCompletion) {
        let DriverCompletion {
            attempt_id,
            region_id,
            outcome,
        } = completion;
        let Some(record) = self.attempts.remove(&attempt_id) else {
            return;
        };
        let is_active = self
            .active_by_region
            .get_mut(&region_id)
            .is_some_and(|active| {
                let before = active.len();
                active.retain(|id| *id != attempt_id);
                before != active.len()
            });
        if self
            .active_by_region
            .get(&region_id)
            .is_some_and(Vec::is_empty)
        {
            self.active_by_region.remove(&region_id);
        }
        let kind = outcome.kind();
        let current_region = self.resources.regions.get_region(region_id);
        let current_same = {
            let origin = record.origin.upgrade();
            current_region
                .as_ref()
                .zip(origin)
                .is_some_and(|(current, origin)| Arc::ptr_eq(current, &origin))
        };
        if is_active && !current_same {
            self.planned.remove(&region_id);
        }
        let mut result = outcome.into_result();
        if self.resources.state.is_running() {
            self.prune_stale_pending_manual(region_id, current_region.as_ref());
            if let Some(current) = current_region.as_ref() {
                if let Some(wake) = self.take_deferred_wake(region_id, current) {
                    self.enqueue_wake(region_id, wake);
                }
            } else {
                self.deferred_wakes.remove(&region_id);
            }
        }
        if result.is_ok() && record.manual.is_some() && current_same {
            let origin = record.origin.upgrade();
            let validation = match origin {
                Some(origin) => self.validate_manual_region(&origin),
                None => InvalidRequestSnafu {
                    region_id,
                    reason: "region was replaced during series-index maintenance",
                }
                .fail(),
            };
            if let Err(error) = validation {
                result = Err(error);
            }
        }
        let stale_publish = matches!(kind, OutcomeKind::Published) && !current_same;
        if stale_publish && result.is_ok() {
            result = Err(InvalidRequestSnafu {
                region_id,
                reason: "region was replaced before the published result was notified",
            }
            .build());
        }
        if let Some(sender) = record.manual {
            let _ = sender.send(result);
        } else if let Err(error) = &result {
            match kind {
                OutcomeKind::Failed => {
                    warn!(error; "Series-index merge failed in region {region_id}");
                }
                OutcomeKind::Skipped => {
                    debug!("Series-index merge skipped in region {region_id}: {error}");
                }
                OutcomeKind::Published => {
                    debug!("Series-index merge finished for replaced region {region_id}: {error}");
                }
            }
        }
        if is_active
            && !current_same
            && record.woken_during.is_some()
            && self.resources.state.is_running()
        {
            self.resources.state.wake(region_id);
        }
        if !is_active || stale_publish {
            // A newer attempt owns the region; its completion carries these requests.
            if self.pending_manual.contains_key(&region_id) && self.resources.state.is_running() {
                self.enqueue_ready(region_id, MaintenanceTrigger::Manual);
            }
            return;
        }
        match kind {
            OutcomeKind::Published => {
                // A sibling's publication permits progress but does not repair
                // the failed group or cancel a periodic repair request.
                if self.failed_merge.get(&region_id).is_some_and(|failed| {
                    failed.origin.ptr_eq(&record.origin)
                        && Some(&failed.rank) == record.rank.as_ref()
                }) {
                    self.failed_merge.remove(&region_id);
                }
                self.suppressed.remove(&region_id);
                self.enqueue_ready(
                    region_id,
                    record.woken_during.unwrap_or(MaintenanceTrigger::Flush),
                );
            }
            OutcomeKind::Failed => {
                self.planned.remove(&region_id);
                if current_same {
                    let origin = record.origin.clone();
                    // Parallel failures may arrive in reverse picker order.
                    if let Some(rank) = record.rank
                        && self.failed_merge.get(&region_id).is_none_or(|failed| {
                            !failed.origin.ptr_eq(&origin) || rank > failed.rank
                        })
                    {
                        self.failed_merge.insert(
                            region_id,
                            FailedMerge {
                                origin: origin.clone(),
                                rank,
                            },
                        );
                    }
                    self.suppressed.insert(region_id, origin);
                }
            }
            OutcomeKind::Skipped => {
                let suppressed = current_same
                    && self
                        .resources
                        .regions
                        .get_region(region_id)
                        .is_some_and(|region| self.is_suppressed(&region));
                if current_same
                    && !suppressed
                    && self.resources.state.is_running()
                    && let Some(wake) = record.woken_during
                {
                    self.enqueue_ready(region_id, wake);
                }
            }
        }
        if self.pending_manual.contains_key(&region_id) && self.resources.state.is_running() {
            self.enqueue_ready(region_id, MaintenanceTrigger::Manual);
        }
    }

    fn is_suppressed(&mut self, region: &MitoRegionRef) -> bool {
        let region_id = region.region_id;
        let suppressed = self.suppressed.get(&region_id).is_some_and(|origin| {
            origin
                .upgrade()
                .is_some_and(|origin| Arc::ptr_eq(&origin, region))
        });
        if !suppressed {
            self.suppressed.remove(&region_id);
        }
        suppressed
    }

    fn failed_merge_rank(&self, region: &MitoRegionRef) -> Option<MergeRank> {
        self.failed_merge
            .get(&region.region_id)
            .filter(|failed| failed.origin.as_ptr() == Arc::as_ptr(region))
            .map(|failed| failed.rank.clone())
    }

    /// A manual request must still refer to the same writable region instance.
    fn validate_manual_region(&self, region: &MitoRegionRef) -> Result<()> {
        let resources = &self.resources;
        ensure!(
            resources.state.is_running(),
            WorkerStoppedSnafu {
                id: resources.worker_id
            }
        );
        let current = resources
            .regions
            .writable_non_staging_region(region.region_id)?;
        ensure!(
            Arc::ptr_eq(&current, region),
            InvalidRequestSnafu {
                region_id: region.region_id,
                reason: "region was replaced during series-index maintenance",
            }
        );
        ensure!(
            is_sparse_metric_metadata(&region.version().metadata),
            InvalidRequestSnafu {
                region_id: region.region_id,
                reason: "series indexes require sparse metric metadata",
            }
        );
        Ok(())
    }

    async fn region_ttl(&self, region: &MitoRegion) -> TimeToLive {
        let options = region.version().options.clone();
        match find_dynamic_options(
            region.region_id,
            &options,
            &self.resources.schema_metadata_manager,
        )
        .await
        {
            Ok((_, ttl)) => ttl,
            Err(error) => {
                warn!(
                    error;
                    "Failed to get TTL for series indexes in region {}",
                    region.region_id
                );
                options.ttl.unwrap_or_default()
            }
        }
    }

    /// Publishes expiration as an ordinary edit. Old versions keep their file handles.
    async fn expire_indexes(&self, region: &MitoRegionRef, ttl: TimeToLive) -> Result<()> {
        if ttl == TimeToLive::Forever {
            return Ok(());
        }
        let now = Timestamp::new_millisecond(self.time_provider.current_time_millis());
        let version = region.version();
        let expired = pick_expired_indexes(
            version.ssts.levels().iter().flat_map(|level| level.files()),
            version.ssts.series_indexes().values(),
            now,
            ttl,
        );
        if expired.is_empty() {
            return Ok(());
        }
        let metadata = version.metadata.clone();
        let truncated = version.truncated_entry_id;
        drop(version);
        let edit = RegionEdit {
            series_indexes_to_remove: expired.iter().map(FileHandle::file_id).collect(),
            ..Default::default()
        };
        publish_series_index_edit(
            &self.resources,
            region,
            truncated,
            &metadata,
            &expired,
            edit,
            false,
            None,
            None,
        )
        .await?;
        // The evidence of a skip is the index file itself, so the windows it covered can no
        // longer admit one.
        if let Some(cache) = &self.resources.series_index_cache {
            let end = expired
                .iter()
                .map(|file| file.time_range().1)
                .max()
                .unwrap_or(now);
            cache.invalidate_buckets(
                crate::series_index::cache::region_owner(region.region_id),
                |bucket| {
                    cache
                        .bucket()
                        .bounds(bucket, common_time::timestamp::TimeUnit::Second)
                        .is_none_or(|bounds| bounds.end_inclusive <= end)
                },
            );
        }
        Ok(())
    }

    async fn maintain_all(&mut self) {
        #[cfg(test)]
        self.resources
            .periodic_maintenance_runs
            .fetch_add(1, Ordering::Relaxed);
        let regions = &self.resources.regions;
        self.failed_merge.retain(|id, failed| {
            failed
                .origin
                .upgrade()
                .zip(regions.get_region(*id))
                .is_some_and(|(origin, current)| Arc::ptr_eq(&origin, &current))
        });
        self.suppressed.clear();
        self.planned.clear();
        for region in self.resources.regions.list_regions() {
            if !self.resources.state.is_running() {
                break;
            }
            let eligible = {
                let version = region.version();
                version.options.sst_format == Some(FormatType::Narthex)
                    && !version.has_pending_tails()
                    && region.can_run_series_index_maintenance()
                    && !region.manifest_ctx.awaits_leader_lease()
            };
            if !eligible {
                continue;
            }
            let region_id = region.region_id;
            let ttl = self.region_ttl(&region).await;
            if let Err(error) = self.expire_indexes(&region, ttl).await {
                warn!(error; "Failed to expire series indexes in region {region_id}");
            }
            self.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        }
    }

    async fn shutdown(mut self) {
        let worker_id = self.resources.worker_id;
        self.resources.state.stop();
        self.receiver.close();
        while let Some(command) = self.receiver.recv().await {
            if let SeriesIndexCommand::Reconcile { sender, .. } = command {
                let _ = sender.send(WorkerStoppedSnafu { id: worker_id }.fail());
            }
        }
        for (_, record) in self.attempts.drain() {
            if let Some(sender) = record.manual {
                let _ = sender.send(WorkerStoppedSnafu { id: worker_id }.fail());
            }
        }
        for (_, requests) in self.pending_manual.drain() {
            for request in requests {
                let _ = request
                    .sender
                    .send(WorkerStoppedSnafu { id: worker_id }.fail());
            }
        }
        while let Some(joined) = self.drivers.next().await {
            if let Err(error) = joined {
                warn!(error; "Series-index merge driver failed during shutdown");
            }
        }
        info!("Stop series-index background task, worker: {worker_id}");
    }
}

async fn run_attempt_with_panic_guard(
    resources: Arc<SeriesTaskResources>,
    attempt: MergeAttempt,
    dispatch_permit: OwnedSemaphorePermit,
) -> DriverCompletion {
    let attempt_id = attempt.attempt_id;
    let region_id = attempt.region.region_id;
    let panic_state = attempt.state.clone();
    let panic_region = attempt.region.clone();
    let worker = resources.state.worker.clone();
    let guard = AttemptGuard {
        state: resources.state.clone(),
        attempt_id,
    };
    let outcome = match AssertUnwindSafe(run_attempt(resources, attempt, dispatch_permit))
        .catch_unwind()
        .await
    {
        Ok(outcome) => outcome,
        Err(panic) => {
            let reason = format!(
                "Series-index merge driver panicked for region {region_id}: {}",
                format_panic_reason(panic.as_ref())
            );
            warn!("{reason}");
            if panic_state.commit_started() {
                fence_after_commit_panic(&panic_region, worker).await;
            }
            AttemptOutcome::Failed(UnexpectedSnafu { reason }.build())
        }
    };
    drop(guard);
    DriverCompletion {
        attempt_id,
        region_id,
        outcome,
    }
}

async fn fence_after_commit_panic(
    region: &MitoRegionRef,
    worker: Option<Sender<WorkerRequestWithTime>>,
) {
    let mut manager = region.manifest_ctx.manifest_manager.write().await;
    region
        .manifest_ctx
        .fence_for_reload(&mut manager, region.region_id)
        .await;
    drop(manager);
    if let Some(worker) = worker {
        let _ = worker
            .send(WorkerRequestWithTime::new(WorkerRequest::Background {
                region_id: region.region_id,
                notify: BackgroundNotify::RegionFenced,
            }))
            .await;
    }
}

async fn run_attempt(
    resources: Arc<SeriesTaskResources>,
    attempt: MergeAttempt,
    dispatch_permit: OwnedSemaphorePermit,
) -> AttemptOutcome {
    attempt.state.mark_started();
    if let Err(error) = ensure_live_attempt(&resources, &attempt) {
        return classify_live_error(error);
    }
    let region_id = attempt.region.region_id;
    let scheduler = resources.plugins.get::<RemoteJobSchedulerRef>();
    let supports_series = scheduler
        .as_ref()
        .and_then(|scheduler| scheduler.series_index_merger())
        .is_some();
    let remote_started_std = std::time::Instant::now();
    let cancellation = attempt.state.cancel_token();
    let (fallback_to_local, resolved_options) = if supports_series && attempt.remote_eligible {
        let compaction = if attempt.options.compaction_override {
            attempt.options.compaction.clone()
        } else {
            let fetch = find_dynamic_options(
                region_id,
                &attempt.options,
                &resources.schema_metadata_manager,
            );
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return AttemptOutcome::Skipped(CompactionCancelledSnafu.build()),
                result = fetch => match result {
                    Ok((compaction, _)) => compaction,
                    Err(error) => {
                        warn!(error; "Failed to find dynamic options for series indexes in region {region_id}");
                        attempt.options.compaction.clone()
                    }
                }
            }
        };
        if let Err(error) = ensure_live_attempt(&resources, &attempt) {
            return classify_live_error(error);
        }
        if !compaction.remote_compaction() {
            return run_local(resources, attempt, dispatch_permit).await;
        }
        let mut options = attempt.options.clone();
        options.compaction = compaction;
        (options.compaction.fallback_to_local(), options)
    } else {
        return run_local(resources, attempt, dispatch_permit).await;
    };

    let window = resources.unknown_file_lingering_time;
    if window <= REMOTE_MERGE_BUDGET_MARGIN {
        let error = InvalidRequestSnafu {
            region_id,
            reason: "GC unknown-file lingering window is too short for remote series-index merge",
        }
        .build();
        if fallback_to_local {
            return run_local(resources, attempt, dispatch_permit).await;
        }
        return AttemptOutcome::Failed(error);
    }
    let budget = REMOTE_MERGE_BUDGET_MAX.min(window - REMOTE_MERGE_BUDGET_MARGIN);
    let deadline_std = remote_started_std + budget;
    let deadline = Instant::from_std(deadline_std);
    if Instant::now() >= deadline {
        if fallback_to_local {
            return run_local(resources, attempt, dispatch_permit).await;
        }
        return AttemptOutcome::Skipped(SeriesIndexMergeExpiredSnafu { region_id }.build());
    }
    let output_file_id = FileId::random();
    let remaining = deadline.saturating_duration_since(Instant::now());
    let expires_at_millis = current_time_millis()
        .saturating_add(i64::try_from(remaining.as_millis()).unwrap_or(i64::MAX));
    let input = SeriesIndexMergeInput {
        inputs: attempt
            .inputs
            .iter()
            .map(|input| input.meta_ref().clone())
            .collect(),
        expected_schema_version: attempt.metadata.schema_version,
        expected_partition_expr_version: attempt.metadata.partition_expr_version,
        output_file_id,
        expires_at_millis,
    };
    let job = crate::series_index::SeriesIndexMergeJob {
        region_id,
        table_dir: attempt.region.access_layer.table_dir().to_string(),
        path_type: attempt.region.access_layer.path_type(),
        region_options: resolved_options,
        merge_input: input,
        start_time: std::time::Instant::now(),
        deadline: deadline_std,
    };
    let Some(merger) = scheduler
        .as_ref()
        .and_then(|scheduler| scheduler.series_index_merger())
    else {
        return run_local(resources, attempt, dispatch_permit).await;
    };
    let result = tokio::select! {
        biased;
        _ = cancellation.cancelled() => return AttemptOutcome::Skipped(CompactionCancelledSnafu.build()),
        _ = tokio::time::sleep_until(deadline) => {
            return AttemptOutcome::Failed(SeriesIndexMergeExpiredSnafu { region_id }.build());
        }
        result = merger.merge_series_indexes(job) => result,
    };
    match result {
        Ok(output) => {
            if Instant::now() >= deadline {
                return AttemptOutcome::Skipped(SeriesIndexMergeExpiredSnafu { region_id }.build());
            }
            let SeriesIndexMergeOutput {
                new_index,
                removed_file_ids,
            } = output;
            publish_attempt(
                resources,
                attempt,
                vec![new_index],
                PublicationSource::Remote {
                    output_file_id,
                    deadline,
                    removed_file_ids,
                },
            )
            .await
        }
        Err(SeriesIndexMergeError::Submission {
            kind: SubmissionFailure::Rejected,
            reason,
        }) => {
            if fallback_to_local {
                warn!(
                    "Remote series-index submission rejected for region {region_id}: {reason}; retrying locally"
                );
                run_local(resources, attempt, dispatch_permit).await
            } else {
                AttemptOutcome::Failed(
                    crate::error::RemoteCompactionSnafu {
                        region_id,
                        job_id: None,
                        reason,
                    }
                    .build(),
                )
            }
        }
        Err(SeriesIndexMergeError::Submission {
            kind: SubmissionFailure::Unknown,
            reason,
        }) => AttemptOutcome::Failed(
            crate::error::RemoteCompactionSnafu {
                region_id,
                job_id: None,
                reason,
            }
            .build(),
        ),
        Err(SeriesIndexMergeError::Failed { job_id, reason }) => AttemptOutcome::Failed(
            crate::error::RemoteCompactionSnafu {
                region_id,
                job_id: Some(job_id),
                reason,
            }
            .build(),
        ),
    }
}

async fn run_local(
    resources: Arc<SeriesTaskResources>,
    mut attempt: MergeAttempt,
    dispatch_permit: OwnedSemaphorePermit,
) -> AttemptOutcome {
    let cancellation = attempt.state.cancel_token();
    // A definitely-local attempt arrives with this worker's only execution slot already
    // reserved. An attempt that fell back from remote waits for it here while it still
    // holds its node-wide dispatch permit, which bounds how many attempts a busy slot can
    // park.
    let local_permit = match attempt.local_permit.take() {
        Some(local_permit) => local_permit,
        None => tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                return AttemptOutcome::Skipped(CompactionCancelledSnafu.build());
            }
            permit = resources.local_semaphore.clone().acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => {
                    return AttemptOutcome::Skipped(WorkerStoppedSnafu { id: resources.worker_id }.build());
                }
            }
        },
    };
    if let Err(error) = ensure_live_attempt(&resources, &attempt) {
        drop(local_permit);
        drop(dispatch_permit);
        return classify_live_error(error);
    }
    let result = tokio::select! {
        biased;
        _ = cancellation.cancelled() => {
            drop(local_permit);
            drop(dispatch_permit);
            return AttemptOutcome::Skipped(CompactionCancelledSnafu.build());
        }
        result = merge_local_series(&resources, &attempt) => result,
    };
    drop(local_permit);
    let additions = match result {
        Ok(additions) => additions,
        Err(error) => {
            drop(dispatch_permit);
            return AttemptOutcome::Failed(error);
        }
    };
    let outcome = publish_attempt(resources, attempt, additions, PublicationSource::Local).await;
    drop(dispatch_permit);
    outcome
}

async fn merge_local_series(
    resources: &SeriesTaskResources,
    attempt: &MergeAttempt,
) -> Result<Vec<FileMeta>> {
    let region_id = attempt.region.region_id;
    let layer = &attempt.region.access_layer;
    let id = RegionFileId::new(region_id, FileId::random());
    let result = narthex::merge_series(
        layer,
        resources.write_cache.as_ref(),
        attempt.metadata.clone(),
        &attempt.inputs,
        id.file_id(),
        attempt.scope.as_ref(),
    )
    .await;
    let mut additions = Vec::new();
    match result {
        Ok(Some(mut file)) => {
            file.partition_expr = attempt.scope.clone();
            additions.push(file);
        }
        Ok(None) => {}
        Err(error) => {
            SERIES_INDEX_FAILURES_TOTAL
                .with_label_values(&["merge", "write"])
                .inc();
            return Err(error);
        }
    }
    Ok(additions)
}

async fn publish_attempt(
    resources: Arc<SeriesTaskResources>,
    attempt: MergeAttempt,
    additions: Vec<crate::sst::file::FileMeta>,
    source: PublicationSource,
) -> AttemptOutcome {
    let region_id = attempt.region.region_id;
    let (cleanup_local, deadline) = match &source {
        PublicationSource::Local => (true, None),
        PublicationSource::Remote {
            output_file_id,
            deadline,
            removed_file_ids,
        } => {
            if let Err(error) =
                validate_remote_removed(region_id, removed_file_ids, &attempt.inputs)
            {
                return AttemptOutcome::Failed(error);
            }
            if additions.len() != 1
                || additions[0].file_id != *output_file_id
                || additions[0].region_id != region_id
            {
                return AttemptOutcome::Failed(
                    InvalidRequestSnafu {
                        region_id,
                        reason: "Remote series-index result did not use its reserved output file",
                    }
                    .build(),
                );
            }
            (false, Some(*deadline))
        }
    };
    if let Some(deadline) = deadline
        && Instant::now() >= deadline
    {
        return AttemptOutcome::Skipped(SeriesIndexMergeExpiredSnafu { region_id }.build());
    }
    let edit = RegionEdit {
        series_indexes_to_add: additions.into_iter().map(Into::into).collect(),
        series_indexes_to_remove: attempt.inputs.iter().map(FileHandle::file_id).collect(),
        ..Default::default()
    };
    match publish_series_index_edit(
        &resources,
        &attempt.region,
        attempt.truncated,
        &attempt.metadata,
        &attempt.inputs,
        edit,
        cleanup_local,
        deadline,
        Some(&attempt.state),
    )
    .await
    {
        Ok(()) => AttemptOutcome::Published,
        Err(error) => classify_publish_error(error),
    }
}

#[allow(clippy::too_many_arguments)]
async fn publish_series_index_edit(
    resources: &SeriesTaskResources,
    region: &MitoRegionRef,
    truncated: Option<EntryId>,
    metadata: &RegionMetadataRef,
    inputs: &[FileHandle],
    mut edit: RegionEdit,
    cleanup_local: bool,
    deadline: Option<Instant>,
    task_state: Option<&CancellableTaskState>,
) -> Result<()> {
    region.manifest_ctx.intern_edit_partition_exprs(&mut edit);
    let cleanup_handles: Vec<FileHandle> = if cleanup_local {
        edit.series_indexes_to_add
            .iter()
            .map(|file| FileHandle::new(file.clone(), region.file_purger.clone()))
            .collect()
    } else {
        Vec::new()
    };
    let Some(worker) = resources
        .state
        .worker
        .as_ref()
        .filter(|_| resources.state.is_running())
    else {
        for handle in cleanup_handles {
            handle.mark_deleted();
        }
        return WorkerStoppedSnafu {
            id: resources.worker_id,
        }
        .fail();
    };
    let region_id = region.region_id;
    let result = region
        .manifest_ctx
        .publish_series_indexes(
            &edit,
            truncated,
            metadata,
            inputs,
            !cleanup_local,
            Some((&resources.regions, region)),
            deadline,
            task_state,
        )
        .await;
    let result = match result {
        Ok(()) => Ok(()),
        Err(SeriesIndexPublishFailure::Rejected(error)) => {
            // Nothing entered the manifest. Release local outputs directly and
            // never ask the worker to acquire the manifest lock for this failure.
            for handle in cleanup_handles {
                handle.mark_deleted();
            }
            return Err(error);
        }
        Err(SeriesIndexPublishFailure::CommitAttemptFailed(error)) => Err(error),
    };
    let (tx, rx) = oneshot::channel();
    let notify = BackgroundNotify::RegionEdit(RegionEditResult {
        region_id,
        origin: region.clone(),
        edit,
        result: result
            .map(|()| RegionEditOutcome::Written)
            .map_err(Arc::new),
        waiters: Waiters::one(tx),
        is_staging: false,
        preload_sst_cache: false,
        published_at: None,
        update_region_state: false,
    });
    worker
        .send(WorkerRequestWithTime::new(WorkerRequest::Background {
            region_id,
            notify,
        }))
        .await
        .map_err(|_| {
            WorkerStoppedSnafu {
                id: resources.worker_id,
            }
            .build()
        })?;
    rx.await.map_err(|_| {
        WorkerStoppedSnafu {
            id: resources.worker_id,
        }
        .build()
    })??;
    Ok(())
}

/// Repeats one maintenance failure for the requests queued behind the first.
///
/// The failure is shared rather than rebuilt, so every waiter keeps the status code,
/// retry hint and source chain of the original error. The original error cannot be
/// cloned, so a single waiter still receives it directly while several waiters all
/// receive this wrapper; handing the original to the first waiter would leave the
/// others rebuilding an argument error from its message.
#[derive(Debug)]
struct SharedManualFailure(Arc<Error>);

impl std::fmt::Display for SharedManualFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for SharedManualFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

impl StackError for SharedManualFailure {
    fn debug_fmt(&self, layer: usize, buf: &mut Vec<String>) {
        self.0.debug_fmt(layer, buf);
    }

    fn next(&self) -> Option<&dyn StackError> {
        // The original error is this wrapper's source, so it belongs to the chain.
        // Skipping it to `self.0.next()` drops one layer of the reported failure.
        Some(self.0.as_ref())
    }
}

impl ErrorExt for SharedManualFailure {
    fn status_code(&self) -> StatusCode {
        self.0.status_code()
    }

    fn retry_hint(&self) -> RetryHint {
        self.0.retry_hint()
    }

    fn as_any(&self) -> &dyn Any {
        self.0.as_any()
    }
}

fn shared_manual_failure(error: &Arc<Error>) -> Error {
    crate::error::ExternalSnafu {
        context: "series index maintenance",
    }
    .into_error(BoxedError::new(SharedManualFailure(error.clone())))
}

fn ensure_live_attempt(resources: &SeriesTaskResources, attempt: &MergeAttempt) -> Result<()> {
    let region_id = attempt.region.region_id;
    ensure!(
        resources.state.is_running(),
        WorkerStoppedSnafu {
            id: resources.worker_id
        }
    );
    ensure!(!attempt.state.is_cancelled(), CompactionCancelledSnafu);
    let current = resources
        .regions
        .get_region(region_id)
        .ok_or_else(|| RegionNotFoundSnafu { region_id }.build())?;
    ensure!(
        Arc::ptr_eq(&current, &attempt.region),
        InvalidRequestSnafu {
            region_id,
            reason: "region instance was replaced during series-index merge",
        }
    );
    ensure!(
        current.can_run_series_index_maintenance(),
        RegionStateSnafu {
            region_id,
            state: current.state(),
            expect: RegionRoleState::Leader(RegionLeaderState::Writable),
        }
    );
    let version = current.version();
    ensure!(
        version.metadata == attempt.metadata,
        RegionBusySnafu { region_id }
    );
    ensure!(
        version.truncated_entry_id == attempt.truncated,
        RegionBusySnafu { region_id }
    );
    version.ensure_no_pending_tails()?;
    for input in &attempt.inputs {
        ensure!(
            version
                .ssts
                .series_indexes()
                .get(&input.file_id().file_id())
                .map(|handle| handle.meta_ref())
                == Some(input.meta_ref()),
            RegionBusySnafu { region_id }
        );
    }
    Ok(())
}

fn classify_live_error(error: Error) -> AttemptOutcome {
    match error {
        Error::WorkerStopped { .. }
        | Error::CompactionCancelled { .. }
        | Error::RegionNotFound { .. }
        | Error::RegionBusy { .. }
        | Error::RegionState { .. }
        | Error::RegionPendingTails { .. } => AttemptOutcome::Skipped(error),
        Error::InvalidRequest { .. } => AttemptOutcome::Skipped(error),
        error => AttemptOutcome::Failed(error),
    }
}

fn is_skippable_publish_error(error: &Error) -> bool {
    match error {
        Error::EditRegion { source, .. } => is_skippable_publish_error(source),
        Error::CompactionCancelled { .. }
        | Error::SeriesIndexMergeExpired { .. }
        | Error::RegionBusy { .. }
        | Error::RegionState { .. }
        | Error::RegionNotFound { .. }
        | Error::WorkerStopped { .. }
        | Error::RegionClosed { .. }
        | Error::RegionDropped { .. }
        | Error::RegionTruncated { .. }
        | Error::RegionStopped { .. }
        | Error::StaleCompactionExecution { .. } => true,
        _ => false,
    }
}

fn classify_publish_error(error: Error) -> AttemptOutcome {
    if is_skippable_publish_error(&error) {
        AttemptOutcome::Skipped(error)
    } else {
        AttemptOutcome::Failed(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MitoConfig;
    use crate::engine::MitoEngine;
    use crate::manifest::action::{RegionMetaAction, RegionMetaActionList};
    use crate::region::{RegionLeaderState, RegionMap};
    use crate::sst::file::FileMeta;
    use crate::test_util::sst_util::new_sparse_primary_key;
    use crate::test_util::{
        TestEnv, build_series_index_request, flush_region, sparse_metric_create_request,
        sparse_metric_put,
    };
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    use common_base::Plugins;
    use common_error::ext::BoxedError;
    use object_store::manager::ObjectStoreManagerRef;

    use crate::time_provider::StdTimeProvider;
    use store_api::region_engine::RegionEngine;
    use store_api::region_request::RegionRequest;

    use crate::compaction::compactor::{CompactionRegionOpener, OpenCompactionRegionRequest};
    use crate::schedule::remote_job_scheduler::{
        JobId, Notifier, RemoteJob, RemoteJobScheduler, RemoteJobSchedulerError,
        RemoteSeriesIndexMerger,
    };

    fn test_series_index_task(
        resources: Arc<SeriesTaskResources>,
        receiver: Receiver<SeriesIndexCommand>,
        interval: Duration,
    ) -> SeriesIndexTask {
        SeriesIndexTask {
            merge_fan_in: DEFAULT_MERGE_FAN_IN,
            max_remote_merges: 8,
            resources,
            failed_merge: HashMap::new(),
            planned: HashMap::new(),
            suppressed: HashMap::new(),
            ready: VecDeque::new(),
            ready_wakes: HashMap::new(),
            attempts: HashMap::new(),
            active_by_region: HashMap::new(),
            pending_manual: HashMap::new(),
            deferred_wakes: HashMap::new(),
            drivers: FuturesUnordered::new(),
            dispatch_semaphore: Arc::new(Semaphore::new(1)),
            waits_for_local_slot: false,
            next_attempt_id: 1,
            receiver,
            interval,
            time_provider: Arc::new(StdTimeProvider),
        }
    }

    async fn flush_sample(
        engine: &MitoEngine,
        region: &MitoRegionRef,
        tag: &str,
        tsid: u64,
        timestamp: i64,
    ) {
        let key = new_sparse_primary_key(&[tag], &region.metadata(), 42, tsid);
        engine
            .handle_request(
                region.region_id,
                sparse_metric_put(key, timestamp, Some(1.0)),
            )
            .await
            .unwrap();
        flush_region(engine, region.region_id, None).await;
    }

    /// A merged series file carries labels only, so differing extension index coverage
    /// or a stale partition scope must not keep otherwise mergeable files apart.
    #[test]
    fn test_pick_index_merge_ignores_extension_index_coverage() {
        use datatypes::value::Value;
        use partition::expr::col;

        use crate::sst::file::{ColumnIndexMetadata, FileMeta, IndexType};

        let scope = col("shard").lt(Value::UInt32(1));
        let file = |id, current: bool, columns: &[u32]| {
            let meta = FileMeta {
                file_id: FileId::from_bytes([id; 16]),
                file_size: 1024,
                partition_expr: current.then(|| scope.clone().into()),
                indexes: columns
                    .iter()
                    .map(|&column_id| ColumnIndexMetadata {
                        column_id,
                        created_indexes: smallvec::smallvec![IndexType::KllIndex],
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            };
            FileHandle::new(meta, crate::test_util::new_noop_file_purger())
        };
        // Three files, one inherited scope, three different sketch coverages.
        let mixed = [
            file(1, true, &[0]),
            file(2, false, &[0, 1]),
            file(3, true, &[]),
        ];
        assert!(
            pick_index_merge(mixed.iter(), None, DEFAULT_MERGE_FAN_IN).is_none(),
            "a group below the fan-in must not merge"
        );
        let with_peer = file(4, true, &[2]);
        let rank =
            pick_index_merge(mixed.iter().chain([&with_peer]), None, DEFAULT_MERGE_FAN_IN).unwrap();
        assert_eq!(
            rank.file_ids.as_slice(),
            [1, 2, 3, 4].map(|id| FileId::from_bytes([id; 16]))
        );
    }

    fn timed_file(id: u8, first: i64, last: i64) -> FileHandle {
        let meta = FileMeta {
            file_id: FileId::from_bytes([id; 16]),
            file_size: 1024,
            time_range: (Timestamp::new_second(first), Timestamp::new_second(last)),
            ..Default::default()
        };
        FileHandle::new(meta, crate::test_util::new_noop_file_purger())
    }

    #[rstest::rstest]
    #[case(3)]
    #[case(DEFAULT_MERGE_FAN_IN)]
    #[case(8)]
    fn test_many_series_groups_match_repeated_picks(#[case] fan_in: usize) {
        for mixed in [false, true] {
            let files: Vec<_> = (1..=117u8)
                .rev()
                .map(|id| {
                    let start = if mixed && id % 3 == 0 { 864000 } else { 0 };
                    let mut meta = timed_file(id, start, start + 1).meta_ref().clone();
                    meta.file_size = 1024 * (1 + u64::from(id % 7));
                    FileHandle::new(meta, crate::test_util::new_noop_file_purger())
                })
                .collect();
            let mut reserved = HashSet::from([files[0].meta_ref().file_id]);
            let groups = pick_index_merges(
                files
                    .iter()
                    .filter(|f| !reserved.contains(&f.meta_ref().file_id)),
                None,
                fan_in,
                5,
            );
            assert_eq!(groups.len(), 5);
            for group in groups {
                let expected = pick_index_merge(
                    files
                        .iter()
                        .filter(|f| !reserved.contains(&f.meta_ref().file_id)),
                    None,
                    fan_in,
                )
                .unwrap();
                assert_eq!(group.rank.file_ids.len(), fan_in);
                assert_eq!(group.rank, expected);
                for id in group.rank.file_ids {
                    assert!(reserved.insert(id));
                }
            }
        }
    }

    /// The smallest fan-in still merges a bucket whose files never repeat a size, which a
    /// pair cannot do under the balance rule.
    #[test]
    fn test_smallest_fan_in_merges_distinct_sizes() {
        let files = [1024u64, 1025, 1026].map(|size| {
            let mut meta = timed_file(1, 0, 0).meta_ref().clone();
            meta.file_id = FileId::from_bytes([size as u8; 16]);
            meta.file_size = size;
            FileHandle::new(meta, crate::test_util::new_noop_file_purger())
        });
        let rank = pick_index_merge(files.iter(), None, 3).expect("a group of three");
        assert_eq!(rank.file_ids.len(), 3);
        assert_eq!(rank.total_bytes, 1024 + 1025 + 1026);
    }

    #[test]
    fn test_planned_series_group_rechecks_files() {
        let mut files: FileMap<_> = (1..=64)
            .map(|id| timed_file(id, 1, 2))
            .map(|f| (f.meta_ref().file_id, f))
            .collect();
        let groups = pick_index_merges(files.values(), None, DEFAULT_MERGE_FAN_IN, 4);
        assert_eq!(groups.len(), 4);
        let id = groups[0].rank.file_ids[0];
        let mut planned = PlannedMerges {
            groups: groups.clone(),
            ..Default::default()
        };
        assert!(planned.pop_current(&files, &HashSet::from([id])).is_none());
        assert!(planned.groups.is_empty());
        planned.groups = groups.clone();
        assert!(planned.pop_current(&files, &HashSet::new()).is_some());
        files.remove(&id);
        planned.groups = groups.clone();
        assert!(planned.pop_current(&files, &HashSet::new()).is_none());
        let mut other = timed_file(1, 1, 2).meta_ref().clone();
        other.region_id = RegionId::new(9, 7);
        files.insert(
            id,
            FileHandle::new(other, crate::test_util::new_noop_file_purger()),
        );
        planned.groups = groups.clone();
        assert!(planned.pop_current(&files, &HashSet::new()).is_none());
        let deleted = timed_file(1, 1, 2);
        deleted.mark_deleted();
        files.insert(id, deleted);
        planned.groups = groups;
        assert!(planned.pop_current(&files, &HashSet::new()).is_none());
    }

    #[test]
    fn planned_merge_uses_live_lifetime_after_region_sync() {
        use crate::sst::file_purger::FilePurger;
        use crate::sst::file_ref::{FileReferenceManager, FileReferenceManagerRef};

        #[derive(Debug)]
        struct Purger {
            manager: FileReferenceManagerRef,
            purges: AtomicUsize,
        }

        impl FilePurger for Purger {
            fn file_ref_manager(&self) -> Option<FileReferenceManagerRef> {
                Some(self.manager.clone())
            }

            fn purge_file(&self, _: FileMeta) {
                self.purges.fetch_add(1, AtomicOrdering::Relaxed);
            }
        }

        let purger = Arc::new(Purger {
            manager: Arc::new(FileReferenceManager::new(None)),
            purges: AtomicUsize::new(0),
        });
        let mut files: FileMap<_> = (1..=4)
            .map(|id| timed_file(id, 1, 2).meta_ref().clone())
            .map(|meta| (meta.file_id, FileHandle::new(meta, purger.clone())))
            .collect();
        let mut plan = PlannedMerges {
            groups: pick_index_merges(files.values(), None, DEFAULT_MERGE_FAN_IN, 1),
            ..Default::default()
        };
        let id = plan.groups[0].rank.file_ids[0];
        let old = files.remove(&id).unwrap();
        let live = FileHandle::new(old.meta_ref().clone(), purger.clone());
        assert!(std::ptr::eq(old.meta_ref(), live.meta_ref()));
        files.insert(id, live);
        // Planning must not pin the old lifetime, even with interned metadata.
        old.mark_deleted();
        drop(old);
        assert_eq!(purger.purges.load(AtomicOrdering::Relaxed), 1);

        let (_, inputs) = plan.pop_current(&files, &HashSet::new()).unwrap();
        assert!(!inputs[0].is_deleted());
        files.remove(&id).unwrap().mark_deleted();
        assert!(inputs[0].is_deleted());
        assert_eq!(purger.purges.load(AtomicOrdering::Relaxed), 1);
        drop(inputs);
        assert_eq!(purger.purges.load(AtomicOrdering::Relaxed), 2);
    }

    #[test]
    fn index_expiration_respects_compacted_sample_range() {
        let indexes = [
            timed_file(1, 1, 2),
            timed_file(2, 3, 4),
            timed_file(3, 8, 9),
        ];
        let expired = |samples: &[FileHandle]| {
            pick_expired_indexes(
                samples.iter(),
                indexes.iter(),
                Timestamp::new_second(10),
                Duration::from_secs(5).into(),
            )
            .into_iter()
            .map(|file| file.file_id())
            .collect::<Vec<_>>()
        };
        // Compaction spans expired and live points. An equal endpoint overlaps.
        assert_eq!(
            expired(&[timed_file(4, 8, 9), timed_file(5, 4, 8)]),
            vec![indexes[0].file_id()]
        );
        assert_eq!(
            expired(&[]),
            vec![indexes[0].file_id(), indexes[1].file_id()]
        );
    }

    #[test]
    fn test_pick_index_merge_rotates_between_buckets() {
        let file = timed_file;
        let bucket = MERGE_BUCKET_SECONDS;
        let mixed = [
            file(1, -1, -1),
            file(2, -2, -2),
            file(3, 0, 0),
            file(4, -1, 0),
        ];
        assert!(pick_index_merge(mixed.iter(), None, DEFAULT_MERGE_FAN_IN).is_none());
        let mut files = (1..=4).map(|id| file(id, -1, -1)).collect::<Vec<_>>();
        files.extend((5..=8).map(|id| file(id, bucket, bucket + 1)));
        files.push(file(0, -1, bucket));
        let first = pick_index_merge(files.iter(), None, DEFAULT_MERGE_FAN_IN).unwrap();
        assert_eq!(
            first.file_ids.as_slice(),
            [1, 2, 3, 4].map(|id| FileId::from_bytes([id; 16]))
        );
        let second = pick_index_merge(files.iter(), Some(&first), DEFAULT_MERGE_FAN_IN).unwrap();
        assert_eq!(
            second.file_ids.as_slice(),
            [5, 6, 7, 8].map(|id| FileId::from_bytes([id; 16]))
        );
        assert_eq!(
            pick_index_merge(files.iter(), Some(&second), DEFAULT_MERGE_FAN_IN).unwrap(),
            first
        );
    }

    #[tokio::test]
    async fn test_awaiting_leader_lease_rejects_manual_and_skips_periodic_maintenance() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let region = create_mergeable_series_region(&engine, region_id).await;

        let (state, receiver) = SeriesIndexTaskState::new(0, 1);
        let state = Arc::new(state);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: state.clone(),
            plugins: Plugins::new(),
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            series_index_cache: None,
            periodic_maintenance_runs: AtomicUsize::new(0),
            selection_calls: AtomicUsize::new(0),
        });
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(60));

        region
            .manifest_ctx
            .start_leader_lease_wait_for_test(region_id, None);
        assert!(region.manifest_ctx.awaits_leader_lease());
        task.planned.entry(region_id).or_default();
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        assert!(task.failed_merge.is_empty());
        assert!(task.planned.is_empty());
        assert!(task.drivers.is_empty());

        region
            .manifest_ctx
            .record_leader_lease(std::time::Instant::now());
        assert!(!region.manifest_ctx.awaits_leader_lease());
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        let completion = tokio::time::timeout(Duration::from_secs(10), task.drivers.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        task.handle_completion(completion);
        assert!(task.failed_merge.contains_key(&region_id));

        engine.stop().await.unwrap();
    }

    async fn remote_task_with_one_group(
        env: &mut TestEnv,
        plugins: Plugins,
    ) -> (MitoEngine, SeriesIndexTask, HashMap<String, String>) {
        let engine = env
            .create_engine_with_plugins(
                MitoConfig {
                    schedule_compaction_after_edit: false,
                    experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                    ..Default::default()
                },
                plugins.clone(),
            )
            .await;
        let region_id = RegionId::new(1024, 0);
        let mut create = sparse_metric_create_request("narthex");
        create
            .options
            .insert("compaction.type".to_string(), "twcs".to_string());
        create.options.insert(
            "compaction.twcs.remote_compaction".to_string(),
            "true".to_string(),
        );
        create.options.insert(
            "compaction.twcs.fallback_to_local".to_string(),
            "false".to_string(),
        );
        let options = create.options.clone();
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        let old_region = engine.get_region(region_id).unwrap();
        seed_merge_group(&old_region).await;

        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let state = Arc::new(state);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(old_region);
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state,
            plugins,
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            series_index_cache: None,
            periodic_maintenance_runs: AtomicUsize::new(0),
            selection_calls: AtomicUsize::new(0),
        });
        let task = test_series_index_task(resources, receiver, Duration::from_secs(3600));
        (engine, task, options)
    }

    // Drive completion order explicitly, independent of the remote executor.
    fn track_parallel_attempt(
        task: &mut SeriesIndexTask,
        region: &MitoRegionRef,
        id: u64,
    ) -> MergeRank {
        let rank = MergeRank {
            total_bytes: id as u128,
            file_ids: (0..task.merge_fan_in).map(|_| FileId::random()).collect(),
        };
        task.active_by_region
            .entry(region.region_id)
            .or_default()
            .push(id);
        task.attempts.insert(
            id,
            AttemptRecord {
                parallel_inputs: Some(rank.file_ids.to_vec()),
                rank: Some(rank.clone()),
                state: CancellableTaskState::new(),
                manual: None,
                origin: Arc::downgrade(region),
                woken_during: None,
            },
        );
        rank
    }

    #[tokio::test]
    async fn missing_attempt_blocks_reservation() {
        let mut env = TestEnv::new().await;
        let (engine, mut task, _) = remote_task_with_one_group(&mut env, Plugins::new()).await;
        let id = RegionId::new(1024, 0);
        let region = engine.get_region(id).unwrap();
        track_parallel_attempt(&mut task, &region, 1);
        for active in [vec![], vec![2], vec![1, 2]] {
            task.active_by_region.insert(id, active);
            assert!(matches!(
                task.reserved_inputs(&region, MaintenanceTrigger::Flush),
                Reservation::Busy
            ));
        }
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn failed_rotation_survives_siblings_and_blocked_dispatch() {
        let mut env = TestEnv::new().await;
        let (engine, mut task, _) = remote_task_with_one_group(&mut env, Plugins::new()).await;
        let region_id = RegionId::new(1024, 0);
        let region = engine.get_region(region_id).unwrap();
        track_parallel_attempt(&mut task, &region, 1);
        let later = track_parallel_attempt(&mut task, &region, 2);
        track_parallel_attempt(&mut task, &region, 3);
        track_parallel_attempt(&mut task, &region, 4);
        for attempt_id in [2, 1] {
            task.handle_completion(DriverCompletion {
                attempt_id,
                region_id,
                outcome: AttemptOutcome::Failed(RegionBusySnafu { region_id }.build()),
            });
        }
        assert_eq!(task.failed_merge_rank(&region).as_ref(), Some(&later));
        task.handle_completion(DriverCompletion {
            attempt_id: 3,
            region_id,
            outcome: AttemptOutcome::Published,
        });
        assert!(!task.is_suppressed(&region));
        // No scheduler plugin: selection is exclusive while #4 is in flight.
        task.collect_pending();
        task.try_schedule_ready(None);
        assert!(task.drivers.is_empty());
        assert!(task.failed_merge_rank(&region) == Some(later));

        task.handle_completion(DriverCompletion {
            attempt_id: 4,
            region_id,
            outcome: AttemptOutcome::Published,
        });
        task.collect_pending();
        task.try_schedule_ready(None);
        assert_eq!(task.drivers.len(), 1);
        assert!(task.failed_merge_rank(&region).is_none());
        task.drivers.next().await.unwrap().unwrap();
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn publication_preserves_periodic_repair_wake() {
        let mut env = TestEnv::new().await;
        let (engine, mut task, _) = remote_task_with_one_group(&mut env, Plugins::new()).await;
        let region_id = RegionId::new(1024, 0);
        let region = engine.get_region(region_id).unwrap();
        let rank = track_parallel_attempt(&mut task, &region, 1);
        task.failed_merge.insert(
            region_id,
            FailedMerge {
                origin: Arc::downgrade(&region),
                rank,
            },
        );
        task.max_remote_merges = 1;
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        assert!(task.ready.is_empty());
        task.handle_completion(DriverCompletion {
            attempt_id: 1,
            region_id,
            outcome: AttemptOutcome::Published,
        });
        task.collect_pending();
        assert!(task.failed_merge_rank(&region).is_none());
        assert!(matches!(
            task.ready_wakes
                .get(&region_id)
                .and_then(|wake| wake.background),
            Some(MaintenanceTrigger::Periodic)
        ));
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn skipped_group_waits_for_a_real_wake() {
        for slots in [1, 2] {
            let mut env = TestEnv::new().await;
            let calls = Arc::new(AtomicUsize::new(0));
            let plugins = remote_plugins(Arc::new(RejectingMerger {
                kind: SubmissionFailure::Rejected,
                calls: calls.clone(),
            }));
            let (engine, mut task, _) = remote_task_with_one_group(&mut env, plugins).await;
            let id = RegionId::new(1024, 0);
            task.dispatch_semaphore = Arc::new(Semaphore::new(slots));
            task.enqueue_ready(id, MaintenanceTrigger::Flush);
            task.try_schedule_ready(None);
            // Inject a busy publication after dispatch, without relying on a race with staging.
            let mut completion = task.drivers.next().await.unwrap().unwrap();
            completion.outcome = AttemptOutcome::Skipped(RegionBusySnafu { region_id: id }.build());
            task.handle_completion(completion);
            task.try_schedule_ready(None);
            assert!(task.drivers.is_empty());
            assert!(task.ready.is_empty());
            assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);

            task.resources.state.wake(id);
            task.collect_pending();
            task.try_schedule_ready(None);
            assert_eq!(task.drivers.len(), 1);
            // An external wake that arrives during the attempt must survive a skip.
            task.enqueue_ready(id, MaintenanceTrigger::Periodic);
            task.try_schedule_ready(None);
            let mut completion = task.drivers.next().await.unwrap().unwrap();
            completion.outcome = AttemptOutcome::Skipped(RegionBusySnafu { region_id: id }.build());
            task.handle_completion(completion);
            assert!(matches!(
                task.ready_wakes.get(&id).and_then(|wake| wake.background),
                Some(MaintenanceTrigger::Periodic)
            ));
            assert_eq!(calls.load(AtomicOrdering::SeqCst), 2);
            engine.stop().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_failed_merge_suppression_is_scoped_to_region_instance() {
        let calls = Arc::new(AtomicUsize::new(0));
        let plugins = remote_plugins(Arc::new(RejectingMerger {
            kind: SubmissionFailure::Rejected,
            calls: calls.clone(),
        }));
        let mut env = TestEnv::new().await;
        let (engine, mut task, options) = remote_task_with_one_group(&mut env, plugins).await;
        let region_id = RegionId::new(1024, 0);
        let old_region = engine.get_region(region_id).unwrap();
        let table_dir = old_region.access_layer.table_dir().to_string();
        let regions = task.resources.regions.clone();
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        let completion = tokio::time::timeout(Duration::from_secs(10), task.drivers.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        task.handle_completion(completion);
        assert!(task.failed_merge.contains_key(&region_id));
        assert!(task.suppressed.contains_key(&region_id));
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);

        crate::test_util::reopen_region(&engine, region_id, table_dir, true, options).await;
        let new_region = engine.get_region(region_id).unwrap();
        assert!(!Arc::ptr_eq(&old_region, &new_region));
        regions.remove_region(region_id);
        regions.insert_region(new_region);

        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        assert!(!task.suppressed.contains_key(&region_id));
        assert!(!task.failed_merge.contains_key(&region_id));
        let completion = tokio::time::timeout(Duration::from_secs(10), task.drivers.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        task.handle_completion(completion);
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 2);
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_local_only_attempt_skips_dynamic_option_fetch() {
        use common_meta::cache::{new_schema_cache, new_table_schema_cache};
        use common_meta::key::SchemaMetadataManager;
        use common_meta::kv_backend::KvBackendRef;
        use common_meta::kv_backend::test_util::MockKvBackendBuilder;
        use moka::future::CacheBuilder;

        let calls = Arc::new(AtomicUsize::new(0));
        let plugins = remote_plugins(Arc::new(RejectingMerger {
            kind: SubmissionFailure::Rejected,
            calls: calls.clone(),
        }));
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine_with_plugins(
                MitoConfig {
                    schedule_compaction_after_edit: false,
                    experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                    ..Default::default()
                },
                plugins.clone(),
            )
            .await;
        let region_id = RegionId::new(1024, 0);
        let mut create = sparse_metric_create_request("narthex");
        create.options.insert("ttl".to_string(), "1h".to_string());
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        let region = engine.get_region(region_id).unwrap();
        let stale_scope = {
            use datatypes::value::Value;
            use partition::expr::col;
            let expr = col("shard").lt(Value::UInt32(1));
            crate::region::parse_partition_expr(Some(&expr.as_json_str().unwrap()))
                .unwrap()
                .unwrap()
        };
        let edit = RegionEdit {
            series_indexes_to_add: vec![
                FileMeta {
                    region_id,
                    file_id: FileId::random(),
                    file_size: 1024,
                    partition_expr: Some(stale_scope.into()),
                    time_range: (
                        common_time::Timestamp::new_second(0),
                        common_time::Timestamp::new_second(0),
                    ),
                    ..Default::default()
                }
                .into(),
            ],
            ..Default::default()
        };
        region
            .manifest_ctx
            .update_manifest(
                RegionLeaderState::Writable,
                RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone())),
                false,
            )
            .await
            .unwrap();
        region.apply_published_edit(edit, &[]).await;

        let kv_backend: KvBackendRef = Arc::new(MockKvBackendBuilder::default().build().unwrap());
        let schema_metadata_manager = Arc::new(SchemaMetadataManager::new(
            Arc::new(new_table_schema_cache(
                "series-index-local-table-schema-cache".to_string(),
                CacheBuilder::default().build(),
                kv_backend.clone(),
            )),
            Arc::new(new_schema_cache(
                "series-index-local-schema-cache".to_string(),
                CacheBuilder::default().build(),
                kv_backend,
            )),
        ));
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region);

        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager,
            state: Arc::new(state),
            plugins,
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            series_index_cache: None,
            periodic_maintenance_runs: AtomicUsize::new(0),
            selection_calls: AtomicUsize::new(0),
        });
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        let completion = tokio::time::timeout(Duration::from_secs(10), task.drivers.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(completion.outcome, AttemptOutcome::Failed(_)));
        task.handle_completion(completion);
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 0);
        engine.stop().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn test_periodic_maintenance_runs_with_backlogged_commands() {
        let (schema_metadata_manager, _kv) = crate::test_util::mock_schema_metadata_manager();
        let (state, receiver) = SeriesIndexTaskState::new(0, 32_768);
        let sender = state.sender.clone();
        for _ in 0..32_768 {
            sender.try_send(SeriesIndexCommand::Wake).unwrap();
        }
        let state = Arc::new(state);
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions: Arc::new(RegionMap::default()),
            schema_metadata_manager,
            state: state.clone(),
            plugins: Plugins::new(),
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            series_index_cache: None,
            periodic_maintenance_runs: AtomicUsize::new(0),
            selection_calls: AtomicUsize::new(0),
        });
        let task = test_series_index_task(resources.clone(), receiver, Duration::from_secs(30));
        let handle = tokio::spawn(task.run());
        for _ in 0..200 {
            if sender.capacity() > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(sender.capacity() > 0, "series-index task did not start");
        tokio::time::advance(Duration::from_secs(30)).await;
        for _ in 0..200 {
            if resources.periodic_maintenance_runs.load(Ordering::Relaxed) > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            resources.periodic_maintenance_runs.load(Ordering::Relaxed) > 0,
            "backlogged commands starved periodic maintenance"
        );
        state.stop();
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn test_periodic_ttl_retires_index_and_purges_after_last_handle() {
        use crate::time_provider::mock::MockTimeProvider;

        let now = common_time::util::current_time_millis();
        let clock = Arc::new(MockTimeProvider::new(now));
        let hour_ms = 3_600_000;
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine_with_time(
                MitoConfig {
                    schedule_compaction_after_edit: false,
                    ..Default::default()
                },
                None,
                None,
                clock.clone(),
            )
            .await;
        let id = RegionId::new(1024, 0);
        let mut create = sparse_metric_create_request("narthex");
        create.options.insert("ttl".into(), "1h".into());
        engine
            .handle_request(id, RegionRequest::Create(create))
            .await
            .unwrap();
        let region = engine.get_region(id).unwrap();
        flush_sample(&engine, &region, "old", 7, now).await;
        let old = region
            .version()
            .ssts
            .series_indexes()
            .values()
            .next()
            .unwrap()
            .clone();
        flush_sample(&engine, &region, "new", 8, now + 3 * hour_ms).await;
        let path = old
            .meta_ref()
            .file_path(region.access_layer.table_dir(), region.path_type());
        clock.set_now(now + 2 * hour_ms);
        {
            let scanner = engine.scanner(id, Default::default()).await.unwrap();
            let rows =
                common_recordbatch::RecordBatches::try_collect(scanner.scan().await.unwrap())
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|batch| batch.num_rows())
                    .sum::<usize>();
            assert_eq!(rows, 2);
        }
        // An expired index whose endpoint equals the oldest sample is still needed.
        let sample = region
            .version()
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files())
            .find(|file| file.time_range() == old.time_range())
            .unwrap()
            .meta_ref()
            .clone();
        engine
            .edit_region(
                id,
                RegionEdit {
                    files_to_remove: vec![sample],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        crate::engine::object_store_wal_test::wait_until(|| {
            !region
                .version()
                .ssts
                .series_indexes()
                .contains_key(&old.meta_ref().file_id)
        })
        .await;
        let store = region.access_layer.object_store();
        assert!(store.exists(&path).await.unwrap());
        assert_eq!(region.version().ssts.series_indexes().len(), 1);
        engine
            .handle_request(id, build_series_index_request())
            .await
            .unwrap();
        assert_eq!(region.version().ssts.series_indexes().len(), 1);
        drop(old);
        tokio::time::timeout(Duration::from_secs(10), async {
            while store.exists(&path).await.unwrap() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        engine.stop().await.unwrap();
    }

    fn merge_failed(reason: impl Into<String>) -> SeriesIndexMergeError {
        SeriesIndexMergeError::Failed {
            job_id: JobId::parse_str("00000000-0000-0000-0000-000000000000").unwrap(),
            reason: reason.into(),
        }
    }

    struct MockScheduler {
        merger: Arc<dyn RemoteSeriesIndexMerger>,
    }

    #[async_trait::async_trait]
    impl RemoteJobScheduler for MockScheduler {
        async fn schedule(
            &self,
            _job: RemoteJob,
            _notifier: Box<dyn Notifier>,
        ) -> std::result::Result<JobId, RemoteJobSchedulerError> {
            Err(RemoteJobSchedulerError {
                location: Default::default(),
                reason: "sample compaction is unused in this test".to_string(),
                waiters: Vec::new(),
            })
        }

        fn series_index_merger(&self) -> Option<&dyn RemoteSeriesIndexMerger> {
            Some(self.merger.as_ref())
        }
    }

    struct ExecutingMerger {
        config: MitoConfig,
        object_store_manager: Arc<std::sync::Mutex<Option<ObjectStoreManagerRef>>>,
    }

    #[async_trait::async_trait]
    impl RemoteSeriesIndexMerger for ExecutingMerger {
        async fn merge_series_indexes(
            &self,
            job: crate::series_index::SeriesIndexMergeJob,
        ) -> std::result::Result<SeriesIndexMergeOutput, SeriesIndexMergeError> {
            let object_store_manager = self
                .object_store_manager
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(|| merge_failed("object store manager is unavailable"))?;
            let opener = CompactionRegionOpener::new(self.config.clone(), object_store_manager)
                .await
                .map_err(|error| merge_failed(error.to_string()))?;
            let region = opener
                .open_series_index_merge(&OpenCompactionRegionRequest {
                    region_id: job.region_id,
                    table_dir: job.table_dir,
                    path_type: job.path_type,
                    region_options: job.region_options,
                    max_parallelism: 1,
                    plugins: Plugins::new(),
                })
                .await
                .map_err(|error| merge_failed(error.to_string()))?;
            region
                .merge_series_indexes(&job.merge_input)
                .await
                .map_err(|error| merge_failed(error.to_string()))
        }
    }

    struct GatedMerger {
        inner: ExecutingMerger,
        jobs: tokio::sync::mpsc::UnboundedSender<(Vec<FileId>, oneshot::Sender<bool>)>,
    }

    #[async_trait::async_trait]
    impl RemoteSeriesIndexMerger for GatedMerger {
        async fn merge_series_indexes(
            &self,
            job: crate::series_index::SeriesIndexMergeJob,
        ) -> std::result::Result<SeriesIndexMergeOutput, SeriesIndexMergeError> {
            let ids = job
                .merge_input
                .inputs
                .iter()
                .map(|file| file.file_id)
                .collect();
            let (tx, rx) = oneshot::channel();
            self.jobs.send((ids, tx)).unwrap();
            if !rx.await.unwrap_or(false) {
                return Err(merge_failed("injected failure"));
            }
            self.inner.merge_series_indexes(job).await
        }
    }

    #[test]
    fn test_merge_fan_in_setting() {
        for invalid in [
            None,
            Some(""),
            Some("invalid"),
            Some("0"),
            Some("1"),
            Some("2"),
            Some("65"),
        ] {
            assert_eq!(parse_merge_fan_in(invalid), 4);
        }
        for fan_in in [3, 4, 8, 64] {
            assert_eq!(parse_merge_fan_in(Some(&fan_in.to_string())), fan_in);
        }
    }

    #[test]
    fn test_remote_series_limit() {
        for invalid in [None, Some("0"), Some("invalid")] {
            assert_eq!(8, remote_merges_per_region(invalid));
        }
        assert_eq!(1, remote_merges_per_region(Some("1")));
        assert_eq!(32, remote_merges_per_region(Some("32")));
    }

    #[tokio::test]
    async fn test_remote_series_parallel_refill() {
        let mut env = TestEnv::new().await;
        let mut config = MitoConfig {
            max_background_compactions: 32,
            schedule_compaction_after_edit: false,
            experimental_series_index_maintenance_interval: Duration::from_secs(3600),
            ..Default::default()
        };
        let (jobs, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let osm = Arc::new(std::sync::Mutex::new(None));
        let mut opener = config.clone();
        opener.index.aux_path = env
            .data_home()
            .join("parallel-index-opener")
            .display()
            .to_string();
        let plugins = remote_plugins(Arc::new(GatedMerger {
            inner: ExecutingMerger {
                config: opener,
                object_store_manager: osm.clone(),
            },
            jobs,
        }));
        config.num_workers = 1;
        let engine = env.create_engine_with_plugins(config, plugins).await;
        *osm.lock().unwrap() = env.get_object_store_manager();
        let id = RegionId::new(1024, 0);
        create_series_region(&engine, id, Some(false)).await;
        let region = engine.get_region(id).unwrap();
        let mut held = Vec::new();
        let mut reserved = HashSet::new();
        let limit = 8;
        let fan_in = DEFAULT_MERGE_FAN_IN;
        let total = (limit + 1) * fan_in;
        for group in 0..=limit {
            for row in 0..fan_in {
                let timestamp = (group * fan_in + row + 1) as i64 * 1000;
                flush_sample(&engine, &region, "x", 7, timestamp).await;
            }
            if group < limit {
                let (inputs, release) = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(inputs.len(), fan_in);
                assert!(inputs.iter().all(|input| reserved.insert(*input)));
                held.push((inputs, release));
            }
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err()
        );
        // Let a middle attempt publish. The other attempts stay pinned.
        let (published, release) = held.swap_remove(limit / 2);
        release.send(true).unwrap();
        let (next, _next_release) = tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(next.iter().all(|input| reserved.insert(*input)));
        wait_for_index_count(&region, total - (fan_in - 1)).await;
        let version = region.version();
        assert!(
            published
                .iter()
                .all(|id| !version.ssts.series_indexes().contains_key(id))
        );
        drop(version);
        // A failed attempt must not release its siblings' files. Another
        // publication wakes the worker even without new flushes.
        assert_eq!(held.len(), limit - 1);
        let (failed, reject) = held.pop().unwrap();
        reject.send(false).unwrap();
        let (_, publish) = held.pop().unwrap();
        publish.send(true).unwrap();
        wait_for_index_count(&region, total - 2 * (fan_in - 1)).await;
        assert!(
            failed
                .iter()
                .all(|id| region.version().ssts.series_indexes().contains_key(id))
        );
        for (inputs, _) in &held {
            assert!(
                inputs
                    .iter()
                    .all(|id| region.version().ssts.series_indexes().contains_key(id))
            );
        }
        tokio::time::timeout(Duration::from_secs(10), engine.stop())
            .await
            .unwrap()
            .unwrap();
        for (_, release) in held {
            assert!(release.is_closed());
        }
    }

    struct HoldingMerger {
        jobs: tokio::sync::mpsc::UnboundedSender<crate::series_index::SeriesIndexMergeJob>,
        result: std::sync::Mutex<
            Option<
                tokio::sync::oneshot::Receiver<
                    std::result::Result<SeriesIndexMergeOutput, SeriesIndexMergeError>,
                >,
            >,
        >,
    }

    #[async_trait::async_trait]
    impl RemoteSeriesIndexMerger for HoldingMerger {
        async fn merge_series_indexes(
            &self,
            job: crate::series_index::SeriesIndexMergeJob,
        ) -> std::result::Result<SeriesIndexMergeOutput, SeriesIndexMergeError> {
            let result = self
                .result
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| merge_failed("missing held result receiver"))?;
            self.jobs
                .send(job)
                .map_err(|_| merge_failed("job receiver is closed"))?;
            result
                .await
                .unwrap_or_else(|_| Err(merge_failed("held result sender was dropped")))
        }
    }

    /// Sends every submitted job and then blocks until the test releases it.
    struct BlockingMerger {
        jobs: tokio::sync::mpsc::UnboundedSender<crate::series_index::SeriesIndexMergeJob>,
        release: Arc<tokio::sync::Semaphore>,
    }

    #[async_trait::async_trait]
    impl RemoteSeriesIndexMerger for BlockingMerger {
        async fn merge_series_indexes(
            &self,
            job: crate::series_index::SeriesIndexMergeJob,
        ) -> std::result::Result<SeriesIndexMergeOutput, SeriesIndexMergeError> {
            let _ = self.jobs.send(job);
            match self.release.acquire().await {
                Ok(permit) => {
                    permit.forget();
                    Err(merge_failed("released by the test"))
                }
                Err(_) => Err(merge_failed("test released the merger")),
            }
        }
    }

    struct RejectingMerger {
        kind: SubmissionFailure,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl RemoteSeriesIndexMerger for RejectingMerger {
        async fn merge_series_indexes(
            &self,
            _job: crate::series_index::SeriesIndexMergeJob,
        ) -> std::result::Result<SeriesIndexMergeOutput, SeriesIndexMergeError> {
            self.calls.fetch_add(1, AtomicOrdering::SeqCst);
            Err(SeriesIndexMergeError::Submission {
                kind: self.kind,
                reason: "test submission failure".to_string(),
            })
        }
    }

    fn remote_plugins(merger: Arc<dyn RemoteSeriesIndexMerger>) -> Plugins {
        let plugins = Plugins::new();
        plugins.insert::<RemoteJobSchedulerRef>(Arc::new(MockScheduler { merger }));
        plugins
    }

    async fn create_series_region(engine: &MitoEngine, region_id: RegionId, remote: Option<bool>) {
        let mut create = sparse_metric_create_request("narthex");
        if let Some(fallback) = remote {
            create
                .options
                .insert("compaction.type".to_string(), "twcs".to_string());
            create.options.insert(
                "compaction.twcs.remote_compaction".to_string(),
                "true".to_string(),
            );
            create.options.insert(
                "compaction.twcs.fallback_to_local".to_string(),
                fallback.to_string(),
            );
        }
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
    }

    enum TestErrorKind {
        RemoteCompaction,
        InvalidRequest,
        Other(String),
    }

    fn classify_error(error: BoxedError) -> TestErrorKind {
        let inner = error.into_inner();
        match inner.as_any().downcast_ref::<Error>() {
            Some(Error::RemoteCompaction { .. }) => TestErrorKind::RemoteCompaction,
            Some(Error::InvalidRequest { .. }) => TestErrorKind::InvalidRequest,
            other => TestErrorKind::Other(format!("{other:?}")),
        }
    }

    async fn wait_for_index_count(region: &MitoRegionRef, expected: usize) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if region.version().ssts.series_indexes().len() == expected {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_remote_merge_executes_with_foreign_owner_inputs() {
        let mut env = TestEnv::new().await;
        let mut opener_config = MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        };
        opener_config.index.aux_path = env
            .data_home()
            .join("remote-opener-aux")
            .display()
            .to_string();
        let osm_slot = Arc::new(std::sync::Mutex::new(None));
        let plugins = remote_plugins(Arc::new(ExecutingMerger {
            config: opener_config,
            object_store_manager: osm_slot.clone(),
        }));
        let engine = env
            .create_engine_with_plugins(
                MitoConfig {
                    schedule_compaction_after_edit: false,
                    experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                    ..Default::default()
                },
                plugins,
            )
            .await;
        *osm_slot.lock().unwrap() = env.get_object_store_manager();

        let source_id = RegionId::new(1024, 0);
        let target_id = RegionId::new(1024, 1);
        create_series_region(&engine, source_id, None).await;
        create_series_region(&engine, target_id, Some(false)).await;
        let source = engine.get_region(source_id).unwrap();
        let target = engine.get_region(target_id).unwrap();
        for timestamp in [1_000, 2_000] {
            flush_sample(&engine, &source, "x", 7, timestamp).await;
        }
        for timestamp in [3_000, 4_000] {
            flush_sample(&engine, &target, "x", 7, timestamp).await;
        }
        assert_eq!(source.version().ssts.series_indexes().len(), 2);
        assert_eq!(target.version().ssts.series_indexes().len(), 2);
        let foreign: Vec<_> = source
            .version()
            .ssts
            .series_indexes()
            .values()
            .map(|handle| handle.meta_ref().clone())
            .collect();
        assert!(foreign.iter().all(|meta| meta.region_id == source_id));
        engine
            .edit_region(
                target_id,
                RegionEdit {
                    series_indexes_to_add: foreign.iter().cloned().map(Into::into).collect(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        wait_for_index_count(&target, 1).await;

        let merged = target
            .version()
            .ssts
            .series_indexes()
            .values()
            .next()
            .unwrap()
            .meta_ref()
            .clone();
        assert_eq!(merged.region_id, target_id);
        assert!(foreign.iter().all(|meta| meta.file_id != merged.file_id));
        assert_eq!(source.version().ssts.series_indexes().len(), 2);
        let store = target.access_layer.object_store();
        for meta in &foreign {
            let path = meta.file_path(
                target.access_layer.table_dir(),
                target.access_layer.path_type(),
            );
            assert!(store.exists(&path).await.unwrap());
        }
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_manual_request_waits_for_in_flight_remote_merge() {
        let (job_tx, mut job_rx) = tokio::sync::mpsc::unbounded_channel();
        let (result_tx, result_rx) = tokio::sync::oneshot::channel();
        let plugins = remote_plugins(Arc::new(HoldingMerger {
            jobs: job_tx,
            result: std::sync::Mutex::new(Some(result_rx)),
        }));
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine_with_plugins(
                MitoConfig {
                    schedule_compaction_after_edit: false,
                    experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                    ..Default::default()
                },
                plugins,
            )
            .await;
        let region_id = RegionId::new(1024, 0);
        create_series_region(&engine, region_id, Some(true)).await;
        let region = engine.get_region(region_id).unwrap();
        for timestamp in [1_000, 2_000, 3_000, 4_000] {
            flush_sample(&engine, &region, "x", 7, timestamp).await;
        }
        let job = tokio::time::timeout(Duration::from_secs(10), job_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(job.merge_input.inputs.len(), DEFAULT_MERGE_FAN_IN);
        // The manual request waits for the pinned attempt instead of failing while
        // maintenance runs, as it did when maintenance ran inline.
        let manual = engine.handle_request(region_id, build_series_index_request());
        tokio::pin!(manual);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut manual)
                .await
                .is_err(),
            "manual request must wait for the in-flight merge"
        );

        result_tx
            .send(Err(SeriesIndexMergeError::Submission {
                kind: SubmissionFailure::Rejected,
                reason: "rejected by test".to_string(),
            }))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), manual)
            .await
            .expect("manual request must finish after the merge")
            .unwrap();
        wait_for_index_count(&region, 1).await;
        let merged = region
            .version()
            .ssts
            .series_indexes()
            .values()
            .next()
            .unwrap()
            .meta_ref()
            .clone();
        assert_eq!(merged.region_id, region_id);
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_only_confirmed_rejection_with_fallback_runs_locally() {
        for (kind, fallback) in [
            (SubmissionFailure::Unknown, true),
            (SubmissionFailure::Rejected, false),
        ] {
            let calls = Arc::new(AtomicUsize::new(0));
            let plugins = remote_plugins(Arc::new(RejectingMerger {
                kind,
                calls: calls.clone(),
            }));
            let mut env = TestEnv::new().await;
            let engine = env
                .create_engine_with_plugins(
                    MitoConfig {
                        schedule_compaction_after_edit: false,
                        experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                        ..Default::default()
                    },
                    plugins,
                )
                .await;
            let region_id = RegionId::new(1024, 0);
            create_series_region(&engine, region_id, Some(fallback)).await;
            let region = engine.get_region(region_id).unwrap();
            for timestamp in [1_000, 2_000, 3_000, 4_000] {
                flush_sample(&engine, &region, "x", 7, timestamp).await;
            }
            match engine
                .handle_request(region_id, build_series_index_request())
                .await
                .map_err(classify_error)
            {
                Err(TestErrorKind::RemoteCompaction) => {}
                Ok(_) => panic!("manual maintenance must report the remote failure"),
                Err(TestErrorKind::InvalidRequest) => {
                    panic!("manual maintenance must report a remote failure")
                }
                Err(TestErrorKind::Other(reason)) => panic!("unexpected manual result: {reason}"),
            }
            assert_eq!(region.version().ssts.series_indexes().len(), 4);
            assert!(calls.load(AtomicOrdering::SeqCst) >= 2);
            engine.stop().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_short_gc_window_rejects_before_remote_submission() {
        let calls = Arc::new(AtomicUsize::new(0));
        let plugins = remote_plugins(Arc::new(RejectingMerger {
            kind: SubmissionFailure::Rejected,
            calls: calls.clone(),
        }));
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine_with_plugins(
                MitoConfig {
                    schedule_compaction_after_edit: false,
                    experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                    gc: crate::gc::GcConfig {
                        unknown_file_lingering_time: Duration::from_secs(30),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                plugins,
            )
            .await;
        let region_id = RegionId::new(1024, 0);
        create_series_region(&engine, region_id, Some(false)).await;
        let region = engine.get_region(region_id).unwrap();
        for timestamp in [1_000, 2_000, 3_000, 4_000] {
            flush_sample(&engine, &region, "x", 7, timestamp).await;
        }
        match engine
            .handle_request(region_id, build_series_index_request())
            .await
            .map_err(classify_error)
        {
            Err(TestErrorKind::InvalidRequest) => {}
            Ok(_) => panic!("a short GC window must reject the merge"),
            Err(TestErrorKind::RemoteCompaction) => {
                panic!("a short GC window must reject before submission")
            }
            Err(TestErrorKind::Other(reason)) => panic!("unexpected manual result: {reason}"),
        }
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(region.version().ssts.series_indexes().len(), 4);
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_publish_checks_deadline_while_waiting_for_manifest_lock() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        create_series_region(&engine, region_id, None).await;
        let region = engine.get_region(region_id).unwrap();
        flush_sample(&engine, &region, "x", 7, 1_000).await;
        flush_sample(&engine, &region, "x", 7, 2_000).await;
        let version = region.version();
        let inputs: Vec<_> = version.ssts.series_indexes().values().cloned().collect();
        let metadata = version.metadata.clone();
        let truncated = version.truncated_entry_id;
        drop(version);
        let edit = RegionEdit {
            series_indexes_to_remove: inputs.iter().map(FileHandle::file_id).collect(),
            ..Default::default()
        };
        let guard = region.manifest_ctx.manifest_manager.write().await;
        let result = region
            .manifest_ctx
            .publish_series_indexes(
                &edit,
                truncated,
                &metadata,
                &inputs,
                false,
                None,
                Some(Instant::now() + Duration::from_millis(20)),
                None,
            )
            .await;
        drop(guard);
        assert!(matches!(
            result,
            Err(SeriesIndexPublishFailure::Rejected(
                Error::SeriesIndexMergeExpired { .. }
            ))
        ));
        assert_eq!(region.version().ssts.series_indexes().len(), 2);
        let manifest = region.manifest_ctx.manifest().await;
        assert_eq!(manifest.series_indexes.len(), 2);
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_rejected_publish_does_not_block_worker_on_manifest_lock() {
        let (job_tx, mut job_rx) = tokio::sync::mpsc::unbounded_channel();
        let (result_tx, result_rx) = tokio::sync::oneshot::channel();
        let plugins = remote_plugins(Arc::new(HoldingMerger {
            jobs: job_tx,
            result: std::sync::Mutex::new(Some(result_rx)),
        }));
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine_with_plugins(
                MitoConfig {
                    num_workers: 1,
                    schedule_compaction_after_edit: false,
                    experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                    gc: crate::gc::GcConfig {
                        unknown_file_lingering_time: Duration::from_secs(61),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                plugins,
            )
            .await;
        let region_id = RegionId::new(1024, 0);
        let other_region_id = RegionId::new(1024, 1);
        create_series_region(&engine, region_id, Some(false)).await;
        create_series_region(&engine, other_region_id, None).await;
        let region = engine.get_region(region_id).unwrap();
        for timestamp in [1_000, 2_000, 3_000, 4_000] {
            flush_sample(&engine, &region, "x", 7, timestamp).await;
        }
        let job = tokio::time::timeout(Duration::from_secs(10), job_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let old_inputs: Vec<_> = region
            .version()
            .ssts
            .series_indexes()
            .values()
            .cloned()
            .collect();
        assert_eq!(old_inputs.len(), 4);

        let guard = region.manifest_ctx.manifest_manager.write().await;
        let output = SeriesIndexMergeOutput {
            new_index: crate::sst::file::FileMeta {
                region_id,
                file_id: job.merge_input.output_file_id,
                ..Default::default()
            },
            removed_file_ids: job
                .merge_input
                .inputs
                .iter()
                .map(|input| input.file_id())
                .collect(),
        };
        result_tx.send(Ok(output)).unwrap();
        // Wait until the one-second publish budget expires while the manifest lock is held.
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        let response = tokio::time::timeout(
            Duration::from_millis(500),
            engine.handle_request(other_region_id, build_series_index_request()),
        )
        .await;
        assert!(
            response.is_ok(),
            "rejected publication blocked the shared region worker on the manifest lock"
        );
        response.unwrap().unwrap();
        assert_eq!(region.version().ssts.series_indexes().len(), 4);
        drop(guard);

        match engine
            .handle_request(region_id, build_series_index_request())
            .await
            .map_err(classify_error)
        {
            Err(TestErrorKind::RemoteCompaction) => {}
            Ok(_) => panic!("manual maintenance must report the remote failure"),
            Err(TestErrorKind::InvalidRequest) => {
                panic!("manual maintenance must report a remote failure")
            }
            Err(TestErrorKind::Other(reason)) => panic!("unexpected manual result: {reason}"),
        }
        assert_eq!(region.version().ssts.series_indexes().len(), 4);
        engine.stop().await.unwrap();
    }

    /// Builds a task with an explicit node-wide dispatch semaphore, so a test can
    /// model the production capacity instead of this worker's single local slot.
    fn test_series_index_task_with_dispatch(
        resources: Arc<SeriesTaskResources>,
        receiver: Receiver<SeriesIndexCommand>,
        interval: Duration,
        dispatch_semaphore: Arc<Semaphore>,
    ) -> SeriesIndexTask {
        let mut task = test_series_index_task(resources, receiver, interval);
        task.dispatch_semaphore = dispatch_semaphore;
        task
    }

    async fn create_empty_series_region(engine: &MitoEngine, region_id: RegionId) -> MitoRegionRef {
        engine
            .handle_request(
                region_id,
                RegionRequest::Create(sparse_metric_create_request("narthex")),
            )
            .await
            .unwrap();
        engine.get_region(region_id).unwrap()
    }

    /// Creates a region whose own compaction options are authoritative and leave remote
    /// merging disabled, so its attempts always run in the worker's local slot.
    async fn create_local_only_series_region(
        engine: &MitoEngine,
        region_id: RegionId,
    ) -> MitoRegionRef {
        let mut create = sparse_metric_create_request("narthex");
        create
            .options
            .insert("compaction.type".to_string(), "twcs".to_string());
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        engine.get_region(region_id).unwrap()
    }

    /// Publishes one series-index entry per `(start, end, size)` in seconds and bytes.
    ///
    /// The edit goes through the manifest context directly, so the worker never wakes
    /// its own maintenance task and the seeded indexes stay untouched.
    async fn seed_series_indexes(
        region: &MitoRegionRef,
        region_id: RegionId,
        indexes: impl IntoIterator<Item = (i64, i64, u64)>,
    ) {
        let edit = RegionEdit {
            series_indexes_to_add: indexes
                .into_iter()
                .map(|(start, end, file_size)| {
                    FileMeta {
                        region_id,
                        file_id: FileId::random(),
                        file_size,
                        time_range: (
                            common_time::Timestamp::new_second(start),
                            common_time::Timestamp::new_second(end),
                        ),
                        ..Default::default()
                    }
                    .into()
                })
                .collect(),
            ..Default::default()
        };
        region
            .manifest_ctx
            .update_manifest(
                RegionLeaderState::Writable,
                RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone())),
                false,
            )
            .await
            .unwrap();
        region.apply_published_edit(edit, &[]).await;
    }

    async fn seed_merge_group(region: &MitoRegionRef) {
        seed_series_indexes(
            region,
            region.region_id,
            std::iter::repeat_n((0, 0, 1024), DEFAULT_MERGE_FAN_IN),
        )
        .await;
    }

    /// Creates a Narthex region with one mergeable group at the default fan-in.
    async fn create_mergeable_series_region(
        engine: &MitoEngine,
        region_id: RegionId,
    ) -> MitoRegionRef {
        let region = create_empty_series_region(engine, region_id).await;
        seed_merge_group(&region).await;
        region
    }

    fn series_task_resources(
        env: &TestEnv,
        regions: Arc<RegionMap>,
        plugins: Plugins,
    ) -> Arc<SeriesTaskResources> {
        let (state, _receiver) = SeriesIndexTaskState::new(0, 8);
        Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(state),
            plugins,
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            series_index_cache: None,
            periodic_maintenance_runs: AtomicUsize::new(0),
            selection_calls: AtomicUsize::new(0),
        })
    }

    /// A busy local slot leaves every queued local region in the queue instead of
    /// materializing one driver per region.
    #[tokio::test]
    async fn test_busy_local_slot_keeps_every_queued_region_unmaterialized() {
        const QUEUED_REGIONS: u32 = 5;
        const NODE_PERMITS: usize = 4;

        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let regions = Arc::new(RegionMap::default());
        let mut region_ids = Vec::new();
        for index in 0..QUEUED_REGIONS {
            let region_id = RegionId::new(1024, index);
            let region = create_mergeable_series_region(&engine, region_id).await;
            regions.insert_region(region);
            region_ids.push(region_id);
        }
        let resources = series_task_resources(&env, regions, Plugins::new());
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let dispatch = Arc::new(Semaphore::new(NODE_PERMITS));
        let mut task = test_series_index_task_with_dispatch(
            resources.clone(),
            receiver,
            Duration::from_secs(3600),
            dispatch.clone(),
        );

        let busy = resources
            .local_semaphore
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        for region_id in &region_ids {
            task.enqueue_ready(*region_id, MaintenanceTrigger::Periodic);
        }
        task.try_schedule_ready(None);
        assert!(
            task.drivers.is_empty(),
            "a busy local slot must not materialize a driver per queued region"
        );
        assert_eq!(
            task.ready.len(),
            QUEUED_REGIONS as usize,
            "every ready region stays queued"
        );
        assert_eq!(
            dispatch.available_permits(),
            NODE_PERMITS,
            "no queued region holds a node-wide dispatch permit"
        );
        assert!(task.waits_for_local_slot);
        assert!(!task.awaits_dispatch_permit());
        assert_eq!(
            resources.selection_calls.load(AtomicOrdering::Relaxed),
            0,
            "a busy local slot must not select a group per queued region"
        );

        drop(busy);
        task.try_schedule_ready(None);
        assert!(
            !task.drivers.is_empty(),
            "a free local slot must dispatch a queued region"
        );
        assert_eq!(
            resources.selection_calls.load(AtomicOrdering::Relaxed),
            1,
            "the pass that finds the free slot selects once"
        );
        assert_eq!(
            task.drivers.len() + task.ready.len(),
            QUEUED_REGIONS as usize,
            "every ready region is still either dispatched or queued"
        );
        let _ = tokio::time::timeout(Duration::from_secs(10), task.drivers.next()).await;
        engine.stop().await.unwrap();
    }

    /// A local-only region parked on the busy local slot must not hold back a
    /// remote-capable region queued behind it.
    #[tokio::test]
    async fn test_mixed_queue_dispatches_remote_work_past_a_busy_local_slot() {
        let (job_tx, mut job_rx) = tokio::sync::mpsc::unbounded_channel();
        let (result_tx, result_rx) = oneshot::channel();
        let plugins = remote_plugins(Arc::new(HoldingMerger {
            jobs: job_tx,
            result: std::sync::Mutex::new(Some(result_rx)),
        }));
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine_with_plugins(
                MitoConfig {
                    experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                    schedule_compaction_after_edit: false,
                    ..Default::default()
                },
                plugins.clone(),
            )
            .await;
        let local_id = RegionId::new(1024, 0);
        let local_region = create_local_only_series_region(&engine, local_id).await;
        seed_merge_group(&local_region).await;
        let remote_id = RegionId::new(1024, 1);
        create_series_region(&engine, remote_id, Some(false)).await;
        let remote_region = engine.get_region(remote_id).unwrap();
        seed_merge_group(&remote_region).await;

        let regions = Arc::new(RegionMap::default());
        regions.insert_region(local_region);
        regions.insert_region(remote_region);
        let resources = series_task_resources(&env, regions, plugins);
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let mut task =
            test_series_index_task(resources.clone(), receiver, Duration::from_secs(3600));

        let busy = resources
            .local_semaphore
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        task.enqueue_ready(local_id, MaintenanceTrigger::Periodic);
        task.enqueue_ready(remote_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);

        let job = tokio::time::timeout(Duration::from_secs(10), job_rx.recv())
            .await
            .expect("the remote-capable region must not wait for the busy local slot")
            .expect("the remote merge job");
        assert_eq!(job.merge_input.inputs.len(), task.merge_fan_in);
        assert_eq!(task.drivers.len(), 1);
        assert!(
            task.ready_wakes
                .get(&local_id)
                .is_some_and(|wake| wake.background == Some(MaintenanceTrigger::Periodic)),
            "the local-only region stays queued for the local slot"
        );
        assert!(
            task.ready_wakes.get(&remote_id).is_none_or(|wake| {
                !wake.manual && wake.background == Some(MaintenanceTrigger::Refill)
            }),
            "the remote region only keeps its refill wake"
        );
        assert_eq!(
            task.dispatch_semaphore.available_permits(),
            0,
            "only the dispatched remote attempt holds a node-wide permit"
        );
        assert!(
            !task.waits_for_local_slot,
            "a queue that still holds remote work keeps watching the dispatch permit"
        );
        assert!(task.awaits_dispatch_permit());

        drop(busy);
        drop(result_tx);
        let _ = tokio::time::timeout(Duration::from_secs(10), task.drivers.next()).await;
        engine.stop().await.unwrap();
    }

    /// A remote-capable attempt must not reserve the worker's only local slot, even
    /// while that slot is busy.
    #[tokio::test]
    async fn test_remote_capable_attempt_does_not_reserve_the_local_slot() {
        let calls = Arc::new(AtomicUsize::new(0));
        let plugins = remote_plugins(Arc::new(RejectingMerger {
            kind: SubmissionFailure::Unknown,
            calls: calls.clone(),
        }));
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine_with_plugins(
                MitoConfig {
                    experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                    schedule_compaction_after_edit: false,
                    ..Default::default()
                },
                plugins.clone(),
            )
            .await;
        let region_id = RegionId::new(1024, 0);
        create_series_region(&engine, region_id, Some(false)).await;
        let region = engine.get_region(region_id).unwrap();
        seed_merge_group(&region).await;
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = series_task_resources(&env, regions, plugins);

        let selected = select_merge(
            &region,
            MaintenanceTrigger::Periodic,
            None,
            &HashSet::new(),
            &mut PlannedMerges::default(),
            DEFAULT_MERGE_FAN_IN,
            1,
        )
        .unwrap()
        .unwrap();
        assert!(
            selected.remote_eligible,
            "the seeded region is remote eligible"
        );
        let busy = resources
            .local_semaphore
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        assert!(
            !is_local_execution(&resources, &selected),
            "a remote-capable attempt must not wait for the busy local slot"
        );
        drop(busy);
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 0);
        engine.stop().await.unwrap();
    }

    /// A region whose own options forbid remote merging reserves the local slot.
    #[tokio::test]
    async fn test_region_options_that_forbid_remote_merge_reserve_the_local_slot() {
        let calls = Arc::new(AtomicUsize::new(0));
        let plugins = remote_plugins(Arc::new(RejectingMerger {
            kind: SubmissionFailure::Rejected,
            calls: calls.clone(),
        }));
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine_with_plugins(
                MitoConfig {
                    experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                    schedule_compaction_after_edit: false,
                    ..Default::default()
                },
                plugins.clone(),
            )
            .await;
        let region_id = RegionId::new(1024, 0);
        let region = create_local_only_series_region(&engine, region_id).await;
        let version = region.version();
        assert!(version.options.compaction_override);
        assert!(!version.options.compaction.remote_compaction());
        drop(version);
        seed_merge_group(&region).await;
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = series_task_resources(&env, regions, plugins);

        let selected = select_merge(
            &region,
            MaintenanceTrigger::Periodic,
            None,
            &HashSet::new(),
            &mut PlannedMerges::default(),
            DEFAULT_MERGE_FAN_IN,
            1,
        )
        .unwrap()
        .unwrap();
        assert!(selected.remote_eligible);
        assert!(
            is_local_execution(&resources, &selected),
            "a region whose own options forbid remote merging must reserve the local slot"
        );
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 0);
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_merge_input_validation_allows_foreign_owner_only_for_same_table() {
        use datatypes::value::Value;
        use partition::expr::col;

        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        create_series_region(&engine, region_id, None).await;
        let region = engine.get_region(region_id).unwrap();
        flush_sample(&engine, &region, "x", 7, 1_000).await;
        let manifest = (*region.manifest_ctx.manifest().await).clone();
        let base: crate::sst::file::FileMeta = manifest
            .series_indexes
            .values()
            .next()
            .unwrap()
            .as_ref()
            .clone();
        let mut manifest = manifest;
        let owner_a = RegionId::new(1024, 99);
        let mut inputs = Vec::new();
        // The dispatching datanode uses a different fan-in from the executor's default.
        for index in 0..6 {
            let mut meta = base.clone();
            meta.region_id = if index < 2 { owner_a } else { region_id };
            meta.file_id = FileId::random();
            meta.time_range = (
                common_time::Timestamp::new_millisecond(1_000 + index as i64),
                common_time::Timestamp::new_millisecond(2_000 + index as i64),
            );
            manifest
                .series_indexes
                .insert(meta.file_id, meta.clone().into());
            inputs.push(meta);
        }
        let input = SeriesIndexMergeInput {
            inputs: inputs.clone(),
            expected_schema_version: manifest.metadata.schema_version,
            expected_partition_expr_version: manifest.metadata.partition_expr_version,
            output_file_id: FileId::random(),
            expires_at_millis: common_time::util::current_time_millis() + 60_000,
        };
        let handles =
            crate::series_index::remote::validate_merge_input(&manifest, region_id, &input)
                .unwrap();
        assert_eq!(handles.len(), 6);
        assert_eq!(handles[0].region_id(), owner_a);
        assert_eq!(handles[2].region_id(), region_id);

        let mut sized = input.clone();
        sized.inputs.truncate(1);
        assert!(
            crate::series_index::remote::validate_merge_input(&manifest, region_id, &sized)
                .is_err()
        );
        // Keep all entries live and distinct so only the input count can reject the job.
        for _ in 1..=64 {
            let mut meta = base.clone();
            meta.file_id = FileId::random();
            manifest
                .series_indexes
                .insert(meta.file_id, meta.clone().into());
            sized.inputs.push(meta);
        }
        assert!(
            crate::series_index::remote::validate_merge_input(&manifest, region_id, &sized)
                .is_err()
        );

        let mut duplicate = input.clone();
        duplicate.inputs[1] = duplicate.inputs[0].clone();
        assert!(
            crate::series_index::remote::validate_merge_input(&manifest, region_id, &duplicate)
                .is_err()
        );
        let mut other_table = input.clone();
        other_table.inputs[0].region_id = RegionId::new(1025, 99);
        manifest.series_indexes.insert(
            other_table.inputs[0].file_id,
            other_table.inputs[0].clone().into(),
        );
        assert!(
            crate::series_index::remote::validate_merge_input(&manifest, region_id, &other_table)
                .is_err()
        );
        let mut stale_schema = input.clone();
        stale_schema.expected_schema_version += 1;
        assert!(
            crate::series_index::remote::validate_merge_input(&manifest, region_id, &stale_schema)
                .is_err()
        );
        let mut collision = input.clone();
        collision.output_file_id = inputs[0].file_id;
        assert!(
            crate::series_index::remote::validate_merge_input(&manifest, region_id, &collision)
                .is_err()
        );

        // A partitioned manifest has to accept the scope it declares on both inputs and
        // output, otherwise valid merges of partitioned regions would be rejected.
        let scope: crate::sst::file::PartitionExprRef = crate::region::parse_partition_expr(Some(
            &col("shard").lt(Value::UInt32(1)).as_json_str().unwrap(),
        ))
        .unwrap()
        .unwrap()
        .into();
        let mut partitioned = manifest.clone();
        let mut partitioned_metadata = (*manifest.metadata).clone();
        partitioned_metadata.partition_expr =
            Some(col("shard").lt(Value::UInt32(1)).as_json_str().unwrap());
        partitioned.metadata = partitioned_metadata.into();
        let mut partitioned_inputs = inputs.clone();
        for meta in &mut partitioned_inputs {
            meta.partition_expr = Some(scope.clone());
            partitioned
                .series_indexes
                .insert(meta.file_id, meta.clone().into());
        }
        let mut partitioned_input = input.clone();
        partitioned_input.inputs = partitioned_inputs.clone();
        assert!(
            crate::series_index::remote::validate_merge_input(
                &partitioned,
                region_id,
                &partitioned_input
            )
            .is_ok(),
            "inputs that carry the manifest's partition scope must validate"
        );
        let mut partitioned_output = base.clone();
        partitioned_output.region_id = region_id;
        partitioned_output.time_range = (
            partitioned_inputs
                .iter()
                .map(|meta| meta.time_range.0)
                .min()
                .unwrap(),
            partitioned_inputs
                .iter()
                .map(|meta| meta.time_range.1)
                .max()
                .unwrap(),
        );
        partitioned_output.num_rows = partitioned_output.num_series;
        partitioned_output.available_indexes.clear();
        partitioned_output.indexes.clear();
        partitioned_output.json_path_index_skips.clear();
        partitioned_output.index_file_size = 0;
        partitioned_output.partition_expr = Some(scope.clone());
        assert!(
            crate::series_index::validate_merged_series_index(
                &partitioned,
                &partitioned_output,
                None,
                &partitioned_inputs,
            )
            .is_ok(),
            "an output that carries the manifest's partition scope must validate"
        );
        engine.stop().await.unwrap();
    }

    /// A manual request that lands on a running attempt must not swallow the
    /// background wake queued with it.
    #[tokio::test]
    async fn test_active_attempt_records_the_background_wake_of_a_manual_request() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let region = create_mergeable_series_region(&engine, region_id).await;
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = series_task_resources(&env, regions, Plugins::new());
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));

        let attempt_id = 11;
        task.active_by_region
            .entry(region_id)
            .or_default()
            .push(attempt_id);
        task.attempts.insert(
            attempt_id,
            AttemptRecord {
                parallel_inputs: Some(Vec::new()),
                rank: None,
                state: CancellableTaskState::new(),
                manual: None,
                origin: Arc::downgrade(&region),
                woken_during: None,
            },
        );
        let (sender, _receiver) = oneshot::channel();
        task.pending_manual
            .entry(region_id)
            .or_default()
            .push_back(PendingManual {
                origin: Arc::downgrade(&region),
                sender,
            });

        task.enqueue_ready(region_id, MaintenanceTrigger::Manual);
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);

        assert_eq!(
            task.attempts.get(&attempt_id).unwrap().woken_during,
            Some(MaintenanceTrigger::Periodic),
            "the background wake must survive the manual request it arrived with"
        );
        assert!(
            task.pending_manual.contains_key(&region_id),
            "the manual request stays queued for its own pass"
        );
        assert!(task.drivers.is_empty());
        assert!(task.deferred_wakes.is_empty());
        engine.stop().await.unwrap();
    }

    /// A wake held while an older region instance still runs keeps both parts and
    /// releases both once that attempt finishes.
    #[tokio::test]
    async fn test_deferred_wake_keeps_the_background_trigger() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let create = sparse_metric_create_request("narthex");
        let options = create.options.clone();
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        let old_region = engine.get_region(region_id).unwrap();
        let table_dir = old_region.access_layer.table_dir().to_string();
        crate::test_util::reopen_region(&engine, region_id, table_dir, true, options).await;
        let region = engine.get_region(region_id).unwrap();
        assert!(!Arc::ptr_eq(&old_region, &region));
        seed_merge_group(&region).await;

        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = series_task_resources(&env, regions, Plugins::new());
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));

        let attempt_id = 21;
        task.active_by_region
            .entry(region_id)
            .or_default()
            .push(attempt_id);
        let attempt_state = CancellableTaskState::new();
        assert!(attempt_state.mark_commit_started());
        task.attempts.insert(
            attempt_id,
            AttemptRecord {
                parallel_inputs: None,
                rank: None,
                state: attempt_state,
                manual: None,
                origin: Arc::downgrade(&old_region),
                woken_during: None,
            },
        );
        let (sender, _receiver) = oneshot::channel();
        task.pending_manual
            .entry(region_id)
            .or_default()
            .push_back(PendingManual {
                origin: Arc::downgrade(&region),
                sender,
            });

        task.enqueue_ready(region_id, MaintenanceTrigger::Manual);
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);

        let deferred = task
            .deferred_wakes
            .get(&region_id)
            .expect("the wake waits for the older attempt");
        assert!(deferred.wake.manual);
        assert_eq!(
            deferred.wake.background,
            Some(MaintenanceTrigger::Periodic),
            "the deferred wake keeps the background trigger"
        );

        task.handle_completion(DriverCompletion {
            attempt_id,
            region_id,
            outcome: AttemptOutcome::Skipped(RegionBusySnafu { region_id }.build()),
        });
        let wake = task
            .ready_wakes
            .get(&region_id)
            .expect("both parts are queued again");
        assert!(wake.manual);
        assert_eq!(wake.background, Some(MaintenanceTrigger::Periodic));
        assert!(task.deferred_wakes.is_empty());

        // The manual pass that starts now must carry the periodic wake, or a skipped
        // attempt would drop the stale-scope repair the wake was parked for.
        task.try_schedule_ready(None);
        let attempt_id = *task
            .active_by_region
            .get(&region_id)
            .and_then(|active| active.first())
            .expect("the manual pass starts");
        let record = task.attempts.get(&attempt_id).unwrap();
        assert!(
            record.manual.is_some(),
            "the queued request owns this attempt"
        );
        assert_eq!(record.woken_during, Some(MaintenanceTrigger::Periodic));
        task.handle_completion(DriverCompletion {
            attempt_id,
            region_id,
            outcome: AttemptOutcome::Skipped(RegionBusySnafu { region_id }.build()),
        });
        assert_eq!(
            task.ready_wakes
                .get(&region_id)
                .and_then(|wake| wake.background),
            Some(MaintenanceTrigger::Periodic),
            "a skipped manual pass still owes the periodic repair"
        );
        engine.stop().await.unwrap();
    }

    /// A parked refill is internal scheduling state, so the manual attempt it rides with
    /// must not owe it a background pass.
    #[tokio::test]
    async fn test_manual_attempt_ignores_a_parked_refill() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let region = create_mergeable_series_region(&engine, region_id).await;
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = series_task_resources(&env, regions, Plugins::new());
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));

        let (sender, _receiver) = oneshot::channel();
        task.pending_manual
            .entry(region_id)
            .or_default()
            .push_back(PendingManual {
                origin: Arc::downgrade(&region),
                sender,
            });
        task.enqueue_ready(region_id, MaintenanceTrigger::Refill);
        task.enqueue_ready(region_id, MaintenanceTrigger::Manual);
        task.try_schedule_ready(None);

        let record = task
            .attempts
            .values()
            .next()
            .expect("the manual pass starts");
        assert!(record.manual.is_some());
        assert_eq!(record.woken_during, None, "a refill is not an owed wake");
        engine.stop().await.unwrap();
    }

    /// Pruning a manual request that belongs to a replaced instance keeps the
    /// background pass queued with it.
    #[tokio::test]
    async fn test_manual_wake_keeps_background_trigger() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let create = sparse_metric_create_request("narthex");
        let options = create.options.clone();
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        let old_region = engine.get_region(region_id).unwrap();
        let table_dir = old_region.access_layer.table_dir().to_string();
        crate::test_util::reopen_region(&engine, region_id, table_dir, true, options).await;
        let region = engine.get_region(region_id).unwrap();
        seed_merge_group(&region).await;

        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = series_task_resources(&env, regions, Plugins::new());
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));

        let (stale_tx, stale_rx) = oneshot::channel();
        task.pending_manual
            .entry(region_id)
            .or_default()
            .push_back(PendingManual {
                origin: Arc::downgrade(&old_region),
                sender: stale_tx,
            });
        task.enqueue_ready(region_id, MaintenanceTrigger::Manual);
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);

        assert!(matches!(
            stale_rx.await.unwrap(),
            Err(Error::InvalidRequest { .. })
        ));
        assert!(
            !task.pending_manual.contains_key(&region_id),
            "the stale request is removed from the queue"
        );
        assert_eq!(
            task.drivers.len(),
            1,
            "the background trigger still runs a pass for the current instance"
        );
        assert!(!task.ready.contains(&region_id));
        assert!(
            task.attempts.values().next().unwrap().manual.is_none(),
            "the dispatched attempt is the background pass, not the pruned request"
        );
        let _ = tokio::time::timeout(Duration::from_secs(10), task.drivers.next()).await;
        engine.stop().await.unwrap();
    }

    /// A pending manual request for a region that no longer exists fails with
    /// `RegionNotFound` and leaves no dispatch behind.
    #[tokio::test]
    async fn test_pending_manual_reports_missing_region() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let region = create_mergeable_series_region(&engine, region_id).await;

        let map = RegionMap::default();
        map.insert_region(region.clone());
        assert!(map.remove_region(region_id).is_some());
        let resources = series_task_resources(&env, Arc::new(map), Plugins::new());
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));

        let (sender, waiter) = oneshot::channel();
        task.pending_manual
            .entry(region_id)
            .or_default()
            .push_back(PendingManual {
                origin: Arc::downgrade(&region),
                sender,
            });
        task.enqueue_ready(region_id, MaintenanceTrigger::Manual);
        task.try_schedule_ready(None);

        assert!(matches!(
            waiter.await.unwrap(),
            Err(Error::RegionNotFound { .. })
        ));
        assert!(
            !task.pending_manual.contains_key(&region_id),
            "the request for the missing region is removed"
        );
        assert!(task.drivers.is_empty());
        assert!(task.ready.is_empty());
        assert!(task.ready_wakes.is_empty());
        engine.stop().await.unwrap();
    }

    /// Every waiter behind one shared failure keeps the original status code, retry
    /// hint and source chain instead of an argument error rebuilt from its message.
    #[tokio::test]
    async fn test_shared_manual_failure_keeps_status_retry_and_source() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let region = create_mergeable_series_region(&engine, region_id).await;
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = series_task_resources(&env, regions, Plugins::new());
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));

        let original = RegionBusySnafu { region_id }.build();
        let status = original.status_code();
        let hint = original.retry_hint();
        assert_eq!(hint, RetryHint::Retryable);
        let mut waiters = Vec::new();
        for _ in 0..2 {
            let (sender, waiter) = oneshot::channel();
            task.pending_manual
                .entry(region_id)
                .or_default()
                .push_back(PendingManual {
                    origin: Arc::downgrade(&region),
                    sender,
                });
            waiters.push(waiter);
        }
        task.fail_pending_manual(region_id, original);

        for waiter in waiters {
            let error = waiter.await.unwrap().unwrap_err();
            assert_eq!(error.status_code(), status);
            assert_eq!(error.retry_hint(), hint);
            // `BoxedError` forwards `source()` to its inner error, so the chain is
            // External -> SharedManualFailure -> the original error.
            let mut source = std::error::Error::source(&error);
            let mut original = None;
            while let Some(current) = source {
                if let Some(found) = current.downcast_ref::<Error>() {
                    original = Some(found);
                }
                source = current.source();
            }
            let original =
                original.expect("the shared failure keeps the original error as a source");
            assert_eq!(original.status_code(), status);
            assert_eq!(original.retry_hint(), hint);
        }
        engine.stop().await.unwrap();
    }

    /// A remote attempt that expires while it runs is an execution failure: the manual
    /// request sees the expiry, the failed rank is recorded and the region is suppressed
    /// instead of rescheduling the same inputs.
    #[tokio::test]
    async fn test_expired_remote_attempt_fails_and_suppresses_the_region() {
        let (job_tx, mut job_rx) = tokio::sync::mpsc::unbounded_channel();
        let (result_tx, result_rx) = oneshot::channel();
        let plugins = remote_plugins(Arc::new(HoldingMerger {
            jobs: job_tx,
            result: std::sync::Mutex::new(Some(result_rx)),
        }));
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine_with_plugins(
                MitoConfig {
                    experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                    schedule_compaction_after_edit: false,
                    ..Default::default()
                },
                plugins.clone(),
            )
            .await;
        let region_id = RegionId::new(1024, 0);
        create_series_region(&engine, region_id, Some(true)).await;
        let region = engine.get_region(region_id).unwrap();
        seed_merge_group(&region).await;

        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(SeriesIndexTaskState::new(0, 8).0),
            plugins,
            // One second of remote budget, so the held merger outlives the deadline.
            unknown_file_lingering_time: REMOTE_MERGE_BUDGET_MARGIN + Duration::from_secs(1),
            local_semaphore: Arc::new(Semaphore::new(1)),
            series_index_cache: None,
            periodic_maintenance_runs: AtomicUsize::new(0),
            selection_calls: AtomicUsize::new(0),
        });
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let mut task =
            test_series_index_task(resources.clone(), receiver, Duration::from_secs(3600));

        let (manual_tx, manual_rx) = oneshot::channel();
        task.handle_manual(region.clone(), manual_tx);
        let job = tokio::time::timeout(Duration::from_secs(10), job_rx.recv())
            .await
            .expect("the attempt is submitted")
            .expect("the remote merge job");
        assert_eq!(job.merge_input.inputs.len(), task.merge_fan_in);
        let attempt_rank = task.attempts.values().next().unwrap().rank.clone();
        assert!(attempt_rank.is_some());

        // A flush that arrives during the attempt must not reschedule the same inputs.
        resources.state.wake(region_id);
        task.collect_pending();
        task.try_schedule_ready(None);
        assert_eq!(
            task.attempts.values().next().unwrap().woken_during,
            Some(MaintenanceTrigger::Flush)
        );

        let completion = tokio::time::timeout(Duration::from_secs(60), task.drivers.next())
            .await
            .expect("the expired attempt finishes on its own deadline")
            .unwrap()
            .unwrap();
        task.handle_completion(completion);

        assert!(
            matches!(
                manual_rx.await.unwrap(),
                Err(Error::SeriesIndexMergeExpired { .. })
            ),
            "the manual request sees the expiry"
        );
        assert_eq!(
            task.failed_merge_rank(&region),
            attempt_rank,
            "the expired merge records the rank it rotated past"
        );
        assert!(
            task.suppressed.contains_key(&region_id),
            "an execution failure suppresses the region"
        );
        assert!(
            task.ready.is_empty(),
            "the wake recorded during the attempt must not re-dispatch it immediately"
        );
        assert_eq!(
            region.version().ssts.series_indexes().len(),
            task.merge_fan_in,
            "the expired attempt published nothing"
        );
        drop(result_tx);
        engine.stop().await.unwrap();
    }

    /// A `Refill` is internal scheduling state: it must not be recorded as the wake an
    /// attempt owes once it publishes, and a publication without an external wake has to
    /// fall back to `Flush`.
    #[tokio::test]
    async fn test_refill_does_not_become_an_attempt_wake() {
        let (job_tx, mut job_rx) = tokio::sync::mpsc::unbounded_channel();
        let (result_tx, result_rx) = oneshot::channel();
        let plugins = remote_plugins(Arc::new(HoldingMerger {
            jobs: job_tx,
            result: std::sync::Mutex::new(Some(result_rx)),
        }));
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine_with_plugins(
                MitoConfig {
                    experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                    schedule_compaction_after_edit: false,
                    ..Default::default()
                },
                plugins.clone(),
            )
            .await;
        let region_id = RegionId::new(1024, 0);
        create_series_region(&engine, region_id, Some(false)).await;
        let region = engine.get_region(region_id).unwrap();
        // One six-file group and one file short of a second disjoint group.
        seed_series_indexes(&region, region_id, (0..11).map(|_| (0, 0, 1024))).await;
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = series_task_resources(&env, regions, plugins);
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        // A second permit ensures the refill is limited by disjoint inputs, not capacity.
        let mut task = test_series_index_task_with_dispatch(
            resources,
            receiver,
            Duration::from_secs(3600),
            Arc::new(Semaphore::new(2)),
        );
        task.merge_fan_in = parse_merge_fan_in(Some("6"));
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        let job = tokio::time::timeout(Duration::from_secs(10), job_rx.recv())
            .await
            .expect("the first group is dispatched")
            .expect("the remote merge job");
        assert_eq!(job.merge_input.inputs.len(), 6);
        assert_eq!(task.drivers.len(), 1);
        let attempt_id = *task
            .active_by_region
            .get(&region_id)
            .unwrap()
            .first()
            .unwrap();

        // The refill finds no second disjoint group and must leave the attempt alone.
        task.try_schedule_ready(None);
        assert_eq!(task.drivers.len(), 1, "no second group is mergeable");
        assert_eq!(
            task.attempts.get(&attempt_id).unwrap().woken_during,
            None,
            "a refill is not an external wake"
        );

        // Publication without an external wake reschedules the default flush pass.
        task.handle_completion(DriverCompletion {
            attempt_id,
            region_id,
            outcome: AttemptOutcome::Published,
        });
        assert_eq!(
            task.ready_wakes
                .get(&region_id)
                .and_then(|wake| wake.background),
            Some(MaintenanceTrigger::Flush),
            "publishing without a wake falls back to a flush pass"
        );

        drop(result_tx);
        let _ = tokio::time::timeout(Duration::from_secs(10), task.drivers.next()).await;
        engine.stop().await.unwrap();
    }

    /// A queue that still holds remote work must keep watching the node-wide dispatch
    /// permit: releasing a permit elsewhere has to start the waiting remote region, even
    /// while this worker's local slot stays busy.
    #[tokio::test]
    async fn test_mixed_queue_keeps_watching_the_dispatch_permit() {
        let (job_tx, mut job_rx) = tokio::sync::mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let plugins = remote_plugins(Arc::new(BlockingMerger {
            jobs: job_tx,
            release: release.clone(),
        }));
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine_with_plugins(
                MitoConfig {
                    experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                    schedule_compaction_after_edit: false,
                    ..Default::default()
                },
                plugins.clone(),
            )
            .await;
        let local_id = RegionId::new(1024, 0);
        let local_region = create_local_only_series_region(&engine, local_id).await;
        seed_merge_group(&local_region).await;
        let mut remote_ids = Vec::new();
        for index in 1..=2 {
            let region_id = RegionId::new(1024, index);
            create_series_region(&engine, region_id, Some(false)).await;
            let region = engine.get_region(region_id).unwrap();
            seed_merge_group(&region).await;
            remote_ids.push(region_id);
        }

        let regions = Arc::new(RegionMap::default());
        regions.insert_region(local_region.clone());
        for region_id in &remote_ids {
            regions.insert_region(engine.get_region(*region_id).unwrap());
        }
        let resources = series_task_resources(&env, regions, plugins);
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let dispatch = Arc::new(Semaphore::new(2));
        let mut task = test_series_index_task_with_dispatch(
            resources.clone(),
            receiver,
            Duration::from_secs(3600),
            dispatch.clone(),
        );

        // Another worker already holds one of the two node-wide permits.
        let held_elsewhere = dispatch.clone().try_acquire_owned().unwrap();
        let busy = resources
            .local_semaphore
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        task.enqueue_ready(local_id, MaintenanceTrigger::Periodic);
        for region_id in &remote_ids {
            task.enqueue_ready(*region_id, MaintenanceTrigger::Periodic);
        }
        task.try_schedule_ready(None);

        let _first = tokio::time::timeout(Duration::from_secs(10), job_rx.recv())
            .await
            .expect("the first remote region is dispatched")
            .expect("the remote merge job");
        assert_eq!(task.drivers.len(), 1);
        assert_eq!(
            dispatch.available_permits(),
            0,
            "the local slot holder is parked and both permits are in use"
        );
        assert!(
            !task.waits_for_local_slot,
            "the second remote region still waits for a permit, so the queue keeps watching it"
        );
        assert!(task.awaits_dispatch_permit());

        // The other worker returns its permit; the waiting remote region starts.
        drop(held_elsewhere);
        let permit =
            tokio::time::timeout(Duration::from_secs(10), dispatch.clone().acquire_owned())
                .await
                .expect("the released permit is available")
                .unwrap();
        task.try_schedule_ready(Some(permit));
        let _second = tokio::time::timeout(Duration::from_secs(10), job_rx.recv())
            .await
            .expect("the waiting remote region is dispatched once a permit is free")
            .expect("the second remote merge job");
        assert_eq!(task.drivers.len(), 2);

        drop(busy);
        release.add_permits(8);
        while !task.drivers.is_empty() {
            let _ = tokio::time::timeout(Duration::from_secs(10), task.drivers.next()).await;
        }
        engine.stop().await.unwrap();
    }

    /// A replaced instance whose attempts can still be cancelled gives way to the current
    /// instance instead of postponing its wake.
    #[tokio::test]
    async fn test_cancellable_replaced_instance_runs_the_current_instance() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let create = sparse_metric_create_request("narthex");
        let options = create.options.clone();
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        let old_region = engine.get_region(region_id).unwrap();
        let table_dir = old_region.access_layer.table_dir().to_string();
        crate::test_util::reopen_region(&engine, region_id, table_dir, true, options).await;
        let region = engine.get_region(region_id).unwrap();
        assert!(!Arc::ptr_eq(&old_region, &region));
        seed_merge_group(&region).await;

        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = series_task_resources(&env, regions, Plugins::new());
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));

        let attempt_id = 31;
        let old_state = CancellableTaskState::new();
        task.active_by_region
            .entry(region_id)
            .or_default()
            .push(attempt_id);
        task.attempts.insert(
            attempt_id,
            AttemptRecord {
                parallel_inputs: None,
                rank: None,
                state: old_state.clone(),
                manual: None,
                origin: Arc::downgrade(&old_region),
                woken_during: None,
            },
        );

        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);

        assert!(
            old_state.is_cancelled(),
            "an attempt of the replaced instance that can still be cancelled is cancelled"
        );
        assert!(
            task.deferred_wakes.is_empty(),
            "the current instance does not wait for a cancellable attempt"
        );
        assert_eq!(
            task.drivers.len(),
            1,
            "the current instance starts its own pass"
        );
        let _ = tokio::time::timeout(Duration::from_secs(10), task.drivers.next()).await;
        engine.stop().await.unwrap();
    }

    /// One replaced attempt that already started committing keeps the whole wake, and the
    /// cancellable siblings are still cancelled.
    #[tokio::test]
    async fn test_uncancellable_replaced_instance_defers_the_whole_wake() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let create = sparse_metric_create_request("narthex");
        let options = create.options.clone();
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        let old_region = engine.get_region(region_id).unwrap();
        let table_dir = old_region.access_layer.table_dir().to_string();
        crate::test_util::reopen_region(&engine, region_id, table_dir, true, options).await;
        let region = engine.get_region(region_id).unwrap();
        assert!(!Arc::ptr_eq(&old_region, &region));

        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = series_task_resources(&env, regions, Plugins::new());
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));

        let cancellable_id = 41;
        let committing_id = 42;
        let cancellable_state = CancellableTaskState::new();
        let committing_state = CancellableTaskState::new();
        assert!(committing_state.mark_commit_started());
        for (attempt_id, attempt_state) in [
            (cancellable_id, cancellable_state.clone()),
            (committing_id, committing_state.clone()),
        ] {
            task.active_by_region
                .entry(region_id)
                .or_default()
                .push(attempt_id);
            task.attempts.insert(
                attempt_id,
                AttemptRecord {
                    parallel_inputs: None,
                    rank: None,
                    state: attempt_state,
                    manual: None,
                    origin: Arc::downgrade(&old_region),
                    woken_during: None,
                },
            );
        }
        let (sender, _receiver) = oneshot::channel();
        task.pending_manual
            .entry(region_id)
            .or_default()
            .push_back(PendingManual {
                origin: Arc::downgrade(&region),
                sender,
            });

        task.enqueue_ready(region_id, MaintenanceTrigger::Manual);
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);

        assert!(
            cancellable_state.is_cancelled(),
            "the cancellable sibling is cancelled"
        );
        assert!(
            !committing_state.is_cancelled(),
            "an attempt that started committing is not cancelled"
        );
        let deferred = task
            .deferred_wakes
            .get(&region_id)
            .expect("the wake waits for the committing attempt");
        assert!(deferred.wake.manual);
        assert_eq!(deferred.wake.background, Some(MaintenanceTrigger::Periodic));
        assert!(
            task.drivers.is_empty(),
            "the current instance waits for the committing attempt"
        );
        engine.stop().await.unwrap();
    }
}
