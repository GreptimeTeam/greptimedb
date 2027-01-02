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
use std::collections::hash_map::Entry;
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

use crate::cache::columnar::NarthexCache;
use crate::compaction::find_dynamic_options;
use crate::compaction::format_panic_reason;
#[cfg(feature = "enterprise")]
use crate::compaction::progress::window_seconds;
use crate::error::{
    CompactionCancelledSnafu, Error, InvalidRequestSnafu, RegionBusySnafu, RegionNotFoundSnafu,
    Result, SeriesIndexMergeExpiredSnafu, SeriesIndexPublicationRejectedSnafu, UnexpectedSnafu,
    WorkerStoppedSnafu,
};
use crate::manifest::action::{RegionEdit, RegionManifest};
use crate::metrics::SERIES_INDEX_FAILURES_TOTAL;
use crate::region::options::RegionOptions;
use crate::region::version::Version;
use crate::region::{
    MitoRegion, MitoRegionRef, RegionAction, RegionMapRef, SeriesIndexPublishFailure,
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
#[cfg(feature = "enterprise")]
use crate::series_index::remote::{merge_read_cache, merge_write_context};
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
    ///
    /// The task may hold node-wide admission for a region parked on the local slot, so it
    /// revalidates its queue instead of waiting for an unrelated event.
    pub(crate) fn forget_wake(&self, region_id: RegionId) {
        self.pending.lock().unwrap().remove(&region_id);
        self.request_pass();
    }

    /// Asks the event loop to run another scheduling pass.
    ///
    /// A full channel already wakes the task, which drains every command before it schedules.
    pub(crate) fn request_pass(&self) {
        if self.is_running() && self.sender.capacity() == self.sender.max_capacity() {
            let _ = self.sender.try_send(SeriesIndexCommand::Wake);
        }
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
    merge_cache: Option<NarthexCache>,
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
    merge_cache: Option<NarthexCache>,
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
        merge_cache,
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
            drivers: FuturesUnordered::new(),
            dispatch_semaphore,
            waits_for_local_slot: false,
            parked_on_local_slot: false,
            reserved_dispatch: None,
            local_waiter: None,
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
    /// A real background pass still owed after a publication or a skip.
    woken_during: Option<MaintenanceTrigger>,
}

struct FailedMerge {
    origin: Weak<MitoRegion>,
    rank: MergeRank,
}

/// All waiters in a queue belong to the same region instance.
struct ManualQueue {
    origin: Weak<MitoRegion>,
    senders: VecDeque<oneshot::Sender<Result<()>>>,
}

/// Manual requests one region may have waiting for the same running work.
///
/// The command channel bounds what has not been drained yet, but every accepted request
/// adds a waiter and a task that answers it. A client that retries a slow build must be
/// refused at some point instead of growing that set for as long as the region is busy.
const MAX_PENDING_MANUAL_PER_REGION: usize = 8;

/// Active input reservations belong to one instance. A cancelled driver keeps its
/// own AttemptRecord until it replies, but no longer owns a reservation or a wake.
struct ActiveAttempts {
    origin: Weak<MitoRegion>,
    ids: Vec<u64>,
    /// A replacement waits only for publishers already past the cancellation point.
    deferred: Option<DeferredWake>,
}

impl ActiveAttempts {
    fn belongs_to(&self, region: &MitoRegionRef) -> bool {
        self.origin.as_ptr() == Arc::as_ptr(region)
    }

    fn retain_committing(&mut self, attempts: &HashMap<u64, AttemptRecord>) {
        // Ask every sibling, even if the first one is committing. A missing record
        // leaves its input reservation unknown, so keep it blocking dispatch.
        self.ids.retain(|id| {
            attempts.get(id).is_none_or(|record| {
                record.state.request_cancel() == RequestCancelResult::TooLateToCancel
            })
        });
    }

    fn defer(&mut self, region: &MitoRegionRef, wake: ReadyWake) {
        if let Some(deferred) = &mut self.deferred
            && deferred.origin.as_ptr() == Arc::as_ptr(region)
        {
            deferred.wake.merge(wake);
        } else {
            self.deferred = Some(DeferredWake {
                origin: Arc::downgrade(region),
                wake,
            });
        }
    }
}

struct DeferredWake {
    origin: Weak<MitoRegion>,
    wake: ReadyWake,
}

/// A task that waits for this worker's only local execution slot on behalf of the scheduler.
///
/// The event loop cannot wait for it directly: every unrelated event would recreate the
/// acquire future and lose the position in the semaphore's queue, and Tokio documents that
/// a cancelled `acquire_owned` does not keep its place.
struct LocalSlotWaiter {
    permits: mpsc::Receiver<OwnedSemaphorePermit>,
    task: JoinHandle<()>,
}

impl Drop for LocalSlotWaiter {
    fn drop(&mut self) {
        // Waiting for a slot that no parked work needs any more.
        self.task.abort();
    }
}

/// Receives the slot the pinned waiter obtained, if one is armed.
async fn recv_local_slot(waiter: &mut Option<LocalSlotWaiter>) -> Option<OwnedSemaphorePermit> {
    waiter.as_mut()?.permits.recv().await
}

/// A manual request has priority, but does not consume a concurrent background wake.
#[derive(Clone, Copy)]
struct ReadyWake {
    background: Option<MaintenanceTrigger>,
    manual: bool,
    /// This wake is the single retry of a wake whose attempt did not finish it.
    replayed: bool,
}

impl ReadyWake {
    fn from_trigger(trigger: MaintenanceTrigger) -> Self {
        let manual = trigger == MaintenanceTrigger::Manual;
        Self {
            manual,
            background: (!manual).then_some(trigger),
            // A refill is internal scheduling state, never a fresh external wake, so it
            // must not renew the retry a skipped attempt already spent.
            replayed: trigger == MaintenanceTrigger::Refill,
        }
    }

    /// The single retry an attempt may start after it failed to finish its own wake.
    fn replay(trigger: MaintenanceTrigger) -> Self {
        Self {
            manual: false,
            background: Some(trigger),
            replayed: true,
        }
    }

    fn merge(&mut self, other: Self) {
        self.manual |= other.manual;
        self.background = self.background.max(other.background);
        // A fresh external wake replaces a retry, so it is owed again.
        self.replayed &= other.replayed;
    }

    fn trigger(self) -> Option<MaintenanceTrigger> {
        if self.manual {
            Some(MaintenanceTrigger::Manual)
        } else {
            self.background
        }
    }

    /// The background pass this wake asks for, whether it is fresh or a retry.
    fn batch_trigger(self) -> Option<MaintenanceTrigger> {
        self.background.filter(|trigger| {
            matches!(
                trigger,
                MaintenanceTrigger::Flush | MaintenanceTrigger::Periodic
            )
        })
    }

    /// The wake a started attempt still owes when it ends.
    ///
    /// A refill only looks for disjoint inputs alongside a running attempt, and a retry is
    /// already the second chance of an earlier wake, so neither is owed again. Without that
    /// second rule one skipped attempt would hand the wake to its siblings and let a single
    /// external flush keep starting remote merges for as long as publication keeps failing.
    fn follow_up(self) -> Option<MaintenanceTrigger> {
        (!self.replayed).then(|| self.batch_trigger()).flatten()
    }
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
    active_by_region: HashMap<RegionId, ActiveAttempts>,
    /// Manual callers get their own passes in arrival order.
    pending_manual: HashMap<RegionId, ManualQueue>,
    drivers: FuturesUnordered<JoinHandle<DriverCompletion>>,
    dispatch_semaphore: Arc<Semaphore>,
    /// Whether the ready queue waits for this worker's only local execution slot.
    ///
    /// While this is set the event loop does not await a dispatch permit: the parked
    /// regions hold none yet.
    waits_for_local_slot: bool,
    /// Whether any region is parked on this worker's local execution slot.
    parked_on_local_slot: bool,
    /// A node-wide permit reserved for work parked on this worker's local execution slot.
    ///
    /// Dispatch admission is secured before the slot is awaited, so the local slot is never
    /// held while waiting for a permit that a waiting fallback driver already occupies.
    reserved_dispatch: Option<OwnedSemaphorePermit>,
    /// The pinned wait for this worker's local execution slot, armed for parked work.
    local_waiter: Option<LocalSlotWaiter>,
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
    started_at: Instant,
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

/// The edit and the inputs pinned until the manifest accepts or rejects it.
pub(crate) struct SeriesIndexPublication<'a> {
    edit: RegionEdit,
    truncated: Option<EntryId>,
    metadata: &'a RegionMetadataRef,
    inputs: &'a [FileHandle],
    source: PublicationSource,
    task: Option<&'a CancellableTaskState>,
}

impl<'a> SeriesIndexPublication<'a> {
    /// Builds a local publication without a running merge task.
    #[cfg(test)]
    pub(crate) fn local_for_test(
        edit: RegionEdit,
        metadata: &'a RegionMetadataRef,
        inputs: &'a [FileHandle],
    ) -> Self {
        Self {
            edit,
            truncated: None,
            metadata,
            inputs,
            source: PublicationSource::Local,
            task: None,
        }
    }

    /// Returns the target region captured when the inputs were selected.
    pub(crate) fn region_id(&self) -> RegionId {
        self.metadata.region_id
    }

    /// Returns the proposed replacements for the pinned inputs.
    pub(crate) fn edit(&self) -> &RegionEdit {
        &self.edit
    }

    /// Cancellation wins over an expired deadline while waiting for the manifest.
    pub(crate) async fn cancelled_or_expired(&self) -> Error {
        let cancelled = async {
            match self.task {
                Some(task) => task.cancel_token().cancelled_owned().await,
                None => std::future::pending().await,
            }
        };
        if let PublicationSource::Remote { deadline } = self.source {
            tokio::select! {
                biased;
                _ = cancelled => CompactionCancelledSnafu.build(),
                _ = tokio::time::sleep_until(deadline) => SeriesIndexMergeExpiredSnafu { region_id: self.region_id() }.build(),
            }
        } else {
            cancelled.await;
            CompactionCancelledSnafu.build()
        }
    }

    /// Rechecks the proposal and reserves the commit under the manifest write lock.
    pub(crate) fn begin_commit(
        &self,
        manifest: &RegionManifest,
        is_registered: impl FnOnce() -> bool,
    ) -> Result<()> {
        self.validate(manifest)?;
        let region_id = self.region_id();
        ensure!(is_registered(), RegionBusySnafu { region_id });
        if let PublicationSource::Remote { deadline } = self.source {
            ensure!(
                Instant::now() < deadline,
                SeriesIndexMergeExpiredSnafu { region_id }
            );
        }
        if let Some(task) = self.task {
            ensure!(task.mark_commit_started(), CompactionCancelledSnafu);
        }
        Ok(())
    }

    fn validate(&self, manifest: &RegionManifest) -> Result<()> {
        let region_id = self.region_id();
        let Self {
            ref edit,
            truncated,
            metadata,
            inputs,
            ..
        } = *self;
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
            let input_metas = matches!(self.source, PublicationSource::Remote { .. })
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
                        manifest,
                        file,
                        None,
                        input_metas,
                    )?;
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum PublicationSource {
    Local,
    Remote { deadline: Instant },
    Expiration,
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
            let local_branch = self.local_waiter.is_some();
            enum Event {
                Command(Option<SeriesIndexCommand>),
                Driver(Option<std::result::Result<DriverCompletion, JoinError>>),
                Periodic,
                Permit(std::result::Result<OwnedSemaphorePermit, tokio::sync::AcquireError>),
                LocalSlot(Option<OwnedSemaphorePermit>),
            }
            let event = tokio::select! {
                biased;
                // A slot the pinned waiter already obtained must be used before another
                // command consumes the loop, or a steady command backlog could hold it.
                granted = recv_local_slot(&mut self.local_waiter), if local_branch => Event::LocalSlot(granted),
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
                Event::LocalSlot(Some(slot)) => {
                    // The slot is released by whichever driver held it, including one that
                    // already started publishing and no longer needs it, so parked work no
                    // longer waits for that driver's completion.
                    self.local_waiter = None;
                    let permit = self.reserved_dispatch.take();
                    self.schedule_ready(permit, Some(slot));
                }
                Event::LocalSlot(None) => self.local_waiter = None,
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

    /// Resolve instance ownership before handing off the wake. Return the inputs to
    /// exclude if selection may proceed, or None if the wake has been handled.
    fn route_wake(&mut self, region: &MitoRegionRef, wake: ReadyWake) -> Option<HashSet<FileId>> {
        let id = region.region_id;
        let follow_up = wake.follow_up();
        let can_start_batch = wake.manual || wake.batch_trigger().is_some();
        let Some(active) = self.active_by_region.get_mut(&id) else {
            return can_start_batch.then(HashSet::new);
        };
        if active.ids.is_empty() {
            return None;
        }
        if !active.belongs_to(region) {
            if !can_start_batch {
                return None;
            }
            self.planned.remove(&id);
            active.retain_committing(&self.attempts);
            if !active.ids.is_empty() {
                active.defer(region, wake);
                return None;
            }
            self.active_by_region.remove(&id);
            return Some(HashSet::new());
        }

        // Every current sibling must remember the wake, even if an exclusive pass
        // or a queued manual request prevents another parallel dispatch.
        let parallel =
            !self.pending_manual.contains_key(&id) && active.ids.len() < self.max_remote_merges;
        let mut reserved = parallel.then(HashSet::new);
        for attempt_id in &active.ids {
            let record = self.attempts.get_mut(attempt_id)?;
            record.woken_during = record.woken_during.max(follow_up);
            match (&mut reserved, &record.parallel_inputs) {
                (Some(files), Some(inputs)) => files.extend(inputs.iter().copied()),
                _ => reserved = None,
            }
        }
        reserved
    }

    fn enqueue_ready(&mut self, region_id: RegionId, trigger: MaintenanceTrigger) {
        self.enqueue_wake(region_id, ReadyWake::from_trigger(trigger));
    }

    fn enqueue_wake(&mut self, region_id: RegionId, wake: ReadyWake) {
        match self.ready_wakes.entry(region_id) {
            Entry::Occupied(mut entry) => entry.get_mut().merge(wake),
            Entry::Vacant(entry) => {
                entry.insert(wake);
                self.ready.push_back(region_id);
            }
        }
    }

    /// Puts a region back at the front of the ready queue with the wakes it had.
    fn requeue(&mut self, region_id: RegionId, wake: ReadyWake) {
        self.ready.push_front(region_id);
        self.ready_wakes.insert(region_id, wake);
    }

    /// Whether the event loop can await a node-wide dispatch permit for the ready queue.
    ///
    /// A queue that holds only work parked on this worker's busy slot cannot use a permit:
    /// the pass would take one, park the same region again and drop it, without an event in
    /// between. The slot wait and the release notification resume that work instead.
    fn awaits_dispatch_permit(&self) -> bool {
        !self.ready.is_empty() && !self.waits_for_local_slot
    }

    /// Secures node-wide admission for a region that selected a group but found the local
    /// slot busy.
    ///
    /// It is called only after selection, so the reservation always has a usable job behind
    /// it, and dispatch admission is secured before the slot is awaited.
    fn reserve_dispatch(&mut self, permit: &mut Option<OwnedSemaphorePermit>) {
        if self.reserved_dispatch.is_some() {
            return;
        }
        self.reserved_dispatch = permit
            .take()
            .or_else(|| self.dispatch_semaphore.clone().try_acquire_owned().ok());
    }

    /// Whether a background wake provably has nothing to select.
    ///
    /// A flush that leads to fewer than one group returns no selection and would reserve
    /// node-wide admission for nothing while it waits for the slot. A periodic pass also
    /// repairs a stale partition scope, so only an empty inventory is a guaranteed no-op.
    fn wake_selects_nothing(&self, region: &MitoRegionRef, trigger: MaintenanceTrigger) -> bool {
        let files = region.version().ssts.series_indexes().len();
        match trigger {
            MaintenanceTrigger::Flush => files < self.merge_fan_in,
            MaintenanceTrigger::Periodic => files == 0,
            _ => false,
        }
    }

    /// Whether a pinned wait for this worker's only local execution slot is armed.
    #[cfg(test)]
    fn awaits_local_slot(&self) -> bool {
        self.local_waiter.is_some()
    }

    /// Arms the pinned wait for this worker's local execution slot.
    ///
    /// One waiter serves every parked region: it joins the same semaphore queue as the
    /// drivers that fell back to local execution, so a released slot is both an event and a
    /// fair turn, and unrelated events cannot cost parked work its place.
    fn arm_local_waiter(&mut self) {
        if self.local_waiter.is_some() || self.reserved_dispatch.is_none() {
            return;
        }
        let (sender, permits) = mpsc::channel(1);
        let semaphore = self.resources.local_semaphore.clone();
        let task = common_runtime::spawn_compact(async move {
            if let Ok(permit) = semaphore.acquire_owned().await {
                let _ = sender.send(permit).await;
            }
        });
        self.local_waiter = Some(LocalSlotWaiter { permits, task });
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

    fn check_maintenance_inputs(version: &Version) -> Result<()> {
        version.ensure_no_pending_tails()?;
        ensure!(
            version.options.sst_format == Some(FormatType::Narthex),
            InvalidRequestSnafu {
                region_id: version.metadata.region_id,
                reason: "series indexes require Narthex storage",
            }
        );
        Ok(())
    }

    fn check_maintenance(region: &MitoRegion, version: &Version) -> Result<()> {
        region.check_action(RegionAction::SeriesIndex)?;
        Self::check_maintenance_inputs(version)?;
        region.state_control().ensure_leader_lease()
    }

    fn try_schedule_ready(&mut self, permit: Option<OwnedSemaphorePermit>) {
        // The reservation is not spare admission: it belongs to the region parked on the
        // local slot, so only the grant that slot produces may spend it.
        self.schedule_ready(permit, None);
    }

    /// Schedules the ready queue with the local execution slot the event loop already holds.
    fn schedule_ready(
        &mut self,
        mut permit: Option<OwnedSemaphorePermit>,
        mut local: Option<OwnedSemaphorePermit>,
    ) {
        self.waits_for_local_slot = false;
        self.parked_on_local_slot = false;
        // Regions whose attempt must run locally while this worker's only slot is busy.
        // They are set aside so remote work queued behind them still starts, and go back
        // in front of the queue when the pass ends.
        let mut parked = Vec::new();
        // One parked candidate per pass is examined closely enough to know whether it has a
        // group, so node-wide admission is never taken for work that cannot use it.
        let mut examined_parked_candidate = false;
        // One pass looks at the regions queued when it started. Anything it requeues waits
        // for the next pass, so a busy slot cannot spin here.
        let mut budget = self.ready.len();
        while self.resources.state.is_running() && budget > 0 {
            budget -= 1;
            let Some(region_id) = self.ready.pop_front() else {
                break;
            };
            let Some(mut wake) = self.ready_wakes.remove(&region_id) else {
                continue;
            };
            let Some(region) = self.resources.regions.get_region(region_id) else {
                self.failed_merge.remove(&region_id);
                self.planned.remove(&region_id);
                if let Some(active) = self.active_by_region.get_mut(&region_id) {
                    active.deferred = None;
                }
                self.prune_stale_pending_manual(region_id, None);
                continue;
            };
            self.prune_stale_pending_manual(region_id, Some(&region));
            // Pruning the last caller leaves any coalesced background wake intact.
            wake.manual &= self.pending_manual.contains_key(&region_id);
            let Some(trigger) = wake.trigger() else {
                continue;
            };
            // A manual request is explicit, so it runs even after a failed attempt.
            if !wake.manual && self.is_suppressed(&region) {
                continue;
            }
            let Some(reserved) = self.route_wake(&region, wake) else {
                continue;
            };
            if let Err(error) = Self::check_maintenance(&region, &region.version()) {
                self.planned.remove(&region_id);
                // A queued manual request cannot wait for a region that may never become
                // eligible again. Report the rejection from this scheduling attempt.
                if self.pending_manual.contains_key(&region_id) {
                    let rejection = self.manual_rejection(&region, error);
                    self.fail_pending_manual(region_id, rejection);
                }
                continue;
            }
            // A flush with nothing to select is a no-op pass, so it must not reserve
            // node-wide admission while it waits for the slot.
            if self.wake_selects_nothing(&region, trigger) {
                continue;
            }
            // A region that can only run here gains nothing from selecting a group while
            // the slot is busy: the pass would discard the selection and repeat it for
            // every queued region. Manual work still selects, because a pass with nothing
            // to merge answers its request without the slot.
            if local.is_none()
                && trigger != MaintenanceTrigger::Manual
                && self.resources.local_semaphore.available_permits() == 0
                && self.runs_only_locally(&region)
                && (self.reserved_dispatch.is_some() || examined_parked_candidate)
            {
                parked.push((region_id, wake));
                continue;
            }
            if local.is_none()
                && trigger != MaintenanceTrigger::Manual
                && self.resources.local_semaphore.available_permits() == 0
                && self.runs_only_locally(&region)
            {
                // First parked candidate of this pass: select for it so a reservation and a
                // pinned slot wait are only taken when a group really exists. Selecting here
                // also drops the wake of a region with nothing to merge.
                examined_parked_candidate = true;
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
            let active = self
                .active_by_region
                .get(&region_id)
                .map_or(0, |active| active.ids.len());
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
                // A retry has no other owner, so it waits with the active group: the last
                // completion requeues it and it does not spin on dispatch permits. A fresh
                // wake was already recorded on those siblings, and their completion brings
                // it back, so keeping a second copy here would replay it twice.
                if wake.replayed {
                    if let Some(active) = self.active_by_region.get_mut(&region_id) {
                        active.defer(&region, wake);
                    } else {
                        self.enqueue_wake(region_id, wake);
                    }
                }
                continue;
            }
            let local_execution = !parallel && is_local_execution(&self.resources, &selected);
            let local_permit = if local_execution {
                match local.take() {
                    Some(local_permit) => Some(local_permit),
                    None => match self.resources.local_semaphore.clone().try_acquire_owned() {
                        Ok(local_permit) => Some(local_permit),
                        Err(_) => {
                            // This worker's only slot is busy. Keep the region queued instead of
                            // parking a driver that holds neither permit, so the node-wide
                            // dispatch permit still bounds the attempts in flight. The driver
                            // holding the slot reports its completion, which resumes the queue.
                            permit = Some(dispatch_permit);
                            // Keep the node's last permit for work that can run now: this
                            // region cannot start until the slot frees, and the release
                            // notification resumes it.
                            let free = self.dispatch_semaphore.available_permits()
                                + usize::from(permit.is_some());
                            if self.ready.is_empty() || free > 1 {
                                self.reserve_dispatch(&mut permit);
                            }
                            // The selection consumed a planned group; re-plan on the next pass.
                            self.planned.remove(&region_id);
                            parked.push((region_id, wake));
                            continue;
                        }
                    },
                }
            } else {
                None
            };
            self.spawn_attempt(
                region.clone(),
                selected,
                dispatch_permit,
                local_permit,
                wake,
                parallel,
            );
            // A retry kept for this instance has now had its turn, so it must not start
            // another batch after this group's own retries finish.
            if let Some(active) = self.active_by_region.get_mut(&region_id)
                && active.deferred.as_ref().is_some_and(|deferred| {
                    deferred.origin.as_ptr() == Arc::as_ptr(&region) && deferred.wake.replayed
                })
            {
                active.deferred = None;
            }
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
        // A parked region is resumed by the event loop waiting on this worker's local
        // slot, so a queue that holds nothing else must not await a dispatch permit. Work
        // that is still queued, such as a remote region waiting for a node-wide permit,
        // keeps the permit branch armed.
        self.parked_on_local_slot = !parked.is_empty();
        let parked_local_work = !parked.is_empty() && self.ready.is_empty();
        for (region_id, wake) in parked.into_iter().rev() {
            self.requeue(region_id, wake);
        }
        self.waits_for_local_slot = parked_local_work;
        // The waiter exists to hand a slot to admitted work, so it must not outlive the
        // admission: an unreserved waiter would take the slot ahead of an admitted fallback
        // and hold it until the next pass.
        if self.parked_on_local_slot && self.reserved_dispatch.is_some() {
            self.arm_local_waiter();
        } else {
            self.local_waiter = None;
            if !self.parked_on_local_slot {
                // Nothing is waiting for the slot, so its admission goes back.
                self.reserved_dispatch = None;
            }
        }
    }

    fn spawn_attempt(
        &mut self,
        region: MitoRegionRef,
        selected: SelectedMerge,
        dispatch_permit: OwnedSemaphorePermit,
        local_permit: Option<OwnedSemaphorePermit>,
        wake: ReadyWake,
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
            started_at: Instant::now(),
        };
        // Manual passes are exclusive: the new attempt owns the entire follow-up.
        // A background pass consumes its own trigger instead.
        let (manual, woken_during) = if wake.manual {
            (self.next_pending_manual(region_id), wake.follow_up())
        } else {
            (None, None)
        };
        self.track_attempt(
            &region,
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
                manual,
                woken_during,
            },
        );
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
        if let Err(error) = Self::check_maintenance_inputs(&region.version()) {
            let _ = sender.send(Err(error));
            return;
        }
        self.queue_manual(&region, sender);
        self.try_schedule_ready(None);
    }

    fn queue_manual(&mut self, region: &MitoRegionRef, sender: oneshot::Sender<Result<()>>) {
        let region_id = region.region_id;
        self.prune_stale_pending_manual(region_id, Some(region));
        let queue = self
            .pending_manual
            .entry(region_id)
            .or_insert_with(|| ManualQueue {
                origin: Arc::downgrade(region),
                senders: VecDeque::new(),
            });
        if queue.senders.len() >= MAX_PENDING_MANUAL_PER_REGION {
            let _ = sender.send(Err(RegionBusySnafu { region_id }.build()));
            return;
        }
        queue.senders.push_back(sender);
        self.enqueue_ready(region_id, MaintenanceTrigger::Manual);
    }

    /// Removes and answers every manual request queued for `region_id`.
    fn fail_pending_manual(&mut self, region_id: RegionId, error: Error) {
        let Some(requests) = self.pending_manual.remove(&region_id) else {
            return;
        };
        let mut requests = requests.senders.into_iter();
        let Some(first) = requests.next() else {
            return;
        };
        if requests.len() == 0 {
            let _ = first.send(Err(error));
            return;
        }
        // Several requests waited for the same failure. Report it to each of them
        // instead of rebuilding the rest from its message, which would turn a retryable
        // region state into an argument error. The single-waiter path above keeps
        // returning the original error; this wrapper is only paid when the failure is
        // actually shared.
        let shared = std::sync::Arc::new(error);
        let _ = first.send(Err(shared_manual_failure(&shared)));
        for sender in requests {
            let _ = sender.send(Err(shared_manual_failure(&shared)));
        }
    }

    /// Answers every manual request queued for `region_id` with success.
    fn complete_pending_manual(&mut self, region_id: RegionId) {
        if let Some(requests) = self.pending_manual.remove(&region_id) {
            for sender in requests.senders {
                let _ = sender.send(Ok(()));
            }
        }
    }

    /// Only an instance change needs to visit every waiter.
    fn prune_stale_pending_manual(&mut self, region_id: RegionId, current: Option<&MitoRegionRef>) {
        let Entry::Occupied(queue) = self.pending_manual.entry(region_id) else {
            return;
        };
        if current.is_some_and(|region| queue.get().origin.as_ptr() == Arc::as_ptr(region)) {
            return;
        }
        for sender in queue.remove().senders {
            let error = match current {
                Some(_) => InvalidRequestSnafu {
                    region_id,
                    reason: "region was replaced during series-index maintenance",
                }
                .build(),
                None => RegionNotFoundSnafu { region_id }.build(),
            };
            let _ = sender.send(Err(error));
        }
    }

    /// Takes the oldest queued manual request for the attempt about to start.
    fn next_pending_manual(&mut self, region_id: RegionId) -> Option<oneshot::Sender<Result<()>>> {
        let queue = self.pending_manual.get_mut(&region_id)?;
        let sender = queue.senders.pop_front();
        if queue.senders.is_empty() {
            self.pending_manual.remove(&region_id);
        }
        sender
    }

    fn track_attempt(&mut self, region: &MitoRegionRef, attempt_id: u64, record: AttemptRecord) {
        let active = self
            .active_by_region
            .entry(region.region_id)
            .or_insert_with(|| ActiveAttempts {
                origin: Arc::downgrade(region),
                ids: Vec::new(),
                deferred: None,
            });
        debug_assert!(active.belongs_to(region));
        active.ids.push(attempt_id);
        self.attempts.insert(attempt_id, record);
    }

    /// Only the last blocking commit can resume a replacement's wake. A detached
    /// driver's late reply must not touch the new group's reservations or waiters.
    fn release_attempt(&mut self, region_id: RegionId, attempt_id: u64) -> Option<MitoRegionRef> {
        let Entry::Occupied(mut entry) = self.active_by_region.entry(region_id) else {
            return None;
        };
        let active = entry.get_mut();
        let index = active.ids.iter().position(|id| *id == attempt_id)?;
        active.ids.swap_remove(index);
        let current = self.resources.regions.get_region(region_id);
        let same_instance = current
            .as_ref()
            .is_some_and(|region| active.belongs_to(region));
        let deferred = if active.ids.is_empty() {
            entry.remove().deferred
        } else {
            None
        };
        if self.resources.state.is_running() {
            self.prune_stale_pending_manual(region_id, current.as_ref());
            if let (Some(deferred), Some(region)) = (deferred, current.as_ref())
                && deferred.origin.as_ptr() == Arc::as_ptr(region)
            {
                self.enqueue_wake(region_id, deferred.wake);
            }
        }
        if !same_instance {
            self.planned.remove(&region_id);
            return None;
        }
        current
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
        let current = self.release_attempt(region_id, attempt_id);
        let kind = outcome.kind();
        let result = match (outcome.into_result(), current.as_ref()) {
            (Ok(()), None) => InvalidRequestSnafu {
                region_id,
                reason: "region was replaced before the published result was notified",
            }
            .fail(),
            (Ok(()), Some(region)) if record.manual.is_some() => {
                self.validate_manual_region(region)
            }
            (result, _) => result,
        };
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
        let Some(region) = current else {
            return;
        };
        match kind {
            OutcomeKind::Published => {
                // A sibling's publication permits progress but does not repair
                // the failed group or cancel a periodic repair request.
                if self.failed_merge.get(&region_id).is_some_and(|failed| {
                    failed.origin.as_ptr() == Arc::as_ptr(&region)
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
                let origin = Arc::downgrade(&region);
                // Parallel failures may arrive in reverse picker order.
                if let Some(rank) = record.rank
                    && self
                        .failed_merge
                        .get(&region_id)
                        .is_none_or(|failed| !failed.origin.ptr_eq(&origin) || rank > failed.rank)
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
            OutcomeKind::Skipped => {
                if let Some(wake) = record.woken_during
                    && self.resources.state.is_running()
                    && !self.is_suppressed(&region)
                {
                    // The wake gets one retry. That retry is not a new wake for the
                    // siblings still running, so it cannot be handed on again.
                    self.enqueue_wake(region_id, ReadyWake::replay(wake));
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
        let current = self.current_manual_region(region.region_id)?;
        current.check_action(RegionAction::SeriesIndex)?;
        Self::validate_manual_source(&current, region)
    }

    /// Preserves the scheduling error unless the worker stopped or the source region
    /// is no longer valid for this request.
    fn manual_rejection(&self, region: &MitoRegionRef, rejection: Error) -> Error {
        self.current_manual_region(region.region_id)
            .and_then(|current| Self::validate_manual_source(&current, region))
            .err()
            .unwrap_or(rejection)
    }

    fn current_manual_region(&self, region_id: RegionId) -> Result<MitoRegionRef> {
        let resources = &self.resources;
        ensure!(
            resources.state.is_running(),
            WorkerStoppedSnafu {
                id: resources.worker_id
            }
        );
        resources.regions.get_region_or_not_found(region_id)
    }

    fn validate_manual_source(current: &MitoRegionRef, region: &MitoRegionRef) -> Result<()> {
        ensure!(
            Arc::ptr_eq(current, region),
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
            SeriesIndexPublication {
                edit,
                truncated,
                metadata: &metadata,
                inputs: &expired,
                source: PublicationSource::Expiration,
                task: None,
            },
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
            if Self::check_maintenance(&region, &region.version()).is_err() {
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
        for (_, queue) in self.pending_manual.drain() {
            for sender in queue.senders {
                let _ = sender.send(WorkerStoppedSnafu { id: worker_id }.fail());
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
    region.region_ctx.fence_for_reload().await;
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
    info!(
        "Series index merge started, region: {region_id}, attempt: {}, input files: {}, input bytes: {}",
        attempt.attempt_id,
        attempt.inputs.len(),
        attempt.inputs.iter().map(FileHandle::size).sum::<u64>(),
    );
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
            if let Err(error) =
                validate_remote_removed(region_id, &removed_file_ids, &attempt.inputs)
            {
                return AttemptOutcome::Failed(error);
            }
            if new_index.file_id != output_file_id || new_index.region_id != region_id {
                return AttemptOutcome::Failed(
                    InvalidRequestSnafu {
                        region_id,
                        reason: "Remote series-index result did not use its reserved output file",
                    }
                    .build(),
                );
            }
            publish_attempt(
                resources,
                attempt,
                vec![new_index],
                PublicationSource::Remote { deadline },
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
    let id = RegionFileId::new(attempt.region.region_id, FileId::random());
    let _write_guard = attempt
        .region
        .region_ctx
        .write_guard_registry
        .guard(id.file_id());
    let result = tokio::select! {
        biased;
        _ = cancellation.cancelled() => {
            drop(local_permit);
            drop(dispatch_permit);
            return AttemptOutcome::Skipped(CompactionCancelledSnafu.build());
        }
        result = merge_local_series(
            &resources,
            &attempt,
            id,
            #[cfg(feature = "enterprise")]
            cancellation.clone(),
        ) => result,
    };
    drop(local_permit);
    // The slot is free from here on, but this driver still has to publish. Parked work must
    // not wait for that unrelated publication.
    resources.state.request_pass();
    let additions = match result {
        Ok(additions) => additions,
        Err(error) => {
            drop(dispatch_permit);
            return AttemptOutcome::Failed(error);
        }
    };
    #[cfg(test)]
    if let Some(gate) = resources.plugins.get::<Arc<LocalMergeOutputGate>>()
        && let [file] = additions.as_slice()
    {
        let sender = gate.output.lock().unwrap().take();
        if let Some(sender) = sender
            && sender.send(file.file_id).is_ok()
        {
            gate.release.acquire().await.unwrap().forget();
        }
    }
    let outcome = publish_attempt(resources, attempt, additions, PublicationSource::Local).await;
    drop(dispatch_permit);
    outcome
}

/// Test-only observation between writing a real merged index and publishing it.
#[cfg(test)]
#[derive(Debug)]
struct LocalMergeOutputGate {
    output: Mutex<Option<oneshot::Sender<FileId>>>,
    release: Semaphore,
}

#[cfg(test)]
impl Default for LocalMergeOutputGate {
    fn default() -> Self {
        Self {
            output: Mutex::new(None),
            release: Semaphore::new(0),
        }
    }
}

async fn merge_local_series(
    resources: &SeriesTaskResources,
    attempt: &MergeAttempt,
    id: RegionFileId,
    #[cfg(feature = "enterprise")] cancellation: tokio_util::sync::CancellationToken,
) -> Result<Vec<FileMeta>> {
    let layer = &attempt.region.access_layer;
    // A shared local cache belongs to the worker, not to a region, so this merge adds the
    // storage alias, window width and owner its own inputs and output route by. The width
    // is the one the installed version uses, as for its memtable partitioning.
    #[cfg(feature = "enterprise")]
    let (cache, remote_write) = {
        let region_id = attempt.region.region_id;
        let time_window_size = window_seconds(attempt.region.version().compaction_time_window);
        let storage_name = attempt.options.storage.clone();
        (
            merge_read_cache(
                resources.merge_cache.clone(),
                &resources.plugins,
                storage_name.clone(),
                time_window_size,
                region_id,
            ),
            merge_write_context(
                &resources.plugins,
                storage_name,
                region_id,
                time_window_size,
            ),
        )
    };
    #[cfg(not(feature = "enterprise"))]
    let cache = resources.merge_cache.clone();
    let result = narthex::merge_series(
        layer,
        cache.as_ref(),
        attempt.metadata.clone(),
        &attempt.inputs,
        id.file_id(),
        attempt.scope.as_ref(),
        #[cfg(feature = "enterprise")]
        remote_write,
        #[cfg(feature = "enterprise")]
        Some(cancellation),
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
    if let PublicationSource::Remote { deadline } = source
        && Instant::now() >= deadline
    {
        return AttemptOutcome::Skipped(SeriesIndexMergeExpiredSnafu { region_id }.build());
    }
    let merge_elapsed = attempt.started_at.elapsed();
    let output_bytes: u64 = additions.iter().map(|file| file.file_size).sum();
    let edit = RegionEdit {
        series_indexes_to_add: additions.into_iter().map(Into::into).collect(),
        series_indexes_to_remove: attempt.inputs.iter().map(FileHandle::file_id).collect(),
        ..Default::default()
    };
    match publish_series_index_edit(
        &resources,
        &attempt.region,
        SeriesIndexPublication {
            edit,
            truncated: attempt.truncated,
            metadata: &attempt.metadata,
            inputs: &attempt.inputs,
            source,
            task: Some(&attempt.state),
        },
    )
    .await
    {
        Ok(()) => {
            info!(
                "Series index merge finished, region: {region_id}, attempt: {}, remote: {}, input files: {}, output bytes: {output_bytes}, merge: {merge_elapsed:?}, total: {:?}",
                attempt.attempt_id,
                matches!(source, PublicationSource::Remote { .. }),
                attempt.inputs.len(),
                attempt.started_at.elapsed(),
            );
            AttemptOutcome::Published
        }
        Err(error) => classify_publish_error(error),
    }
}

async fn publish_series_index_edit(
    resources: &SeriesTaskResources,
    region: &MitoRegionRef,
    mut publication: SeriesIndexPublication<'_>,
) -> Result<()> {
    region
        .region_ctx
        .intern_edit_partition_exprs(&mut publication.edit);
    let cleanup_handles: Vec<FileHandle> = if matches!(publication.source, PublicationSource::Local)
    {
        publication
            .edit
            .series_indexes_to_add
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
        .region_ctx
        .manifest_writer()
        .series_indexes(&publication, || resources.regions.is_registered(region))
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
        edit: publication.edit,
        result: result
            .map(|()| RegionEditOutcome::Written)
            .map_err(Arc::new),
        waiters: Waiters::one(tx),
        preload_sst_cache: false,
        published_at: None,
        editing: None,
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
    current.check_action(RegionAction::SeriesIndex)?;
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
        // The manifest validator rejects a snapshot that moved on (metadata, truncation,
        // tails, inputs) or a region that cannot maintain; the selected group is intact,
        // so this is a conflict to retry later, not a failed merge.
        Error::SeriesIndexPublicationRejected { .. }
        | Error::CompactionCancelled { .. }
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
    use crate::region::{LeaderState, RegionMap};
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
            drivers: FuturesUnordered::new(),
            dispatch_semaphore: Arc::new(Semaphore::new(1)),
            waits_for_local_slot: false,
            parked_on_local_slot: false,
            reserved_dispatch: None,
            local_waiter: None,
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
            merge_cache: None,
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
            .state_control()
            .start_leader_lease_wait_for_test(None);
        assert!(region.state_control().awaits_leader_lease());
        let (sender, mut result) = oneshot::channel();
        task.handle_manual(region.clone(), sender);
        let error = result.try_recv().unwrap().unwrap_err();
        assert!(
            matches!(error, Error::RegionLeaseNotReceived { .. }),
            "{error:?}"
        );
        task.planned.entry(region_id).or_default();
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        assert!(task.failed_merge.is_empty());
        assert!(task.planned.is_empty());
        assert!(task.drivers.is_empty());

        region.state_control().end_leader_lease_wait_for_test();
        assert!(!region.state_control().awaits_leader_lease());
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
            merge_cache: None,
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
        task.track_attempt(
            region,
            id,
            AttemptRecord {
                parallel_inputs: Some(rank.file_ids.to_vec()),
                rank: Some(rank.clone()),
                state: CancellableTaskState::new(),
                manual: None,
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
            task.active_by_region.get_mut(&id).unwrap().ids = active;
            let wake = ReadyWake::from_trigger(MaintenanceTrigger::Flush);
            assert!(task.route_wake(&region, wake).is_none());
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
            .region_ctx
            .update_committed(
                LeaderState::NORMAL,
                RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone())),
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
            merge_cache: None,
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
            merge_cache: None,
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

    #[rstest::rstest]
    #[case::normal(false)]
    #[case::editing(true)]
    #[tokio::test]
    async fn test_manual_series_index_after_publication(#[case] editing: bool) {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let id = RegionId::new(1024, 0);
        let region = create_local_only_series_region(&engine, id).await;
        for ts in [1_000, 2_000, 3_000] {
            flush_sample(&engine, &region, "x", 7, ts).await;
        }
        assert_eq!(region.version().ssts.series_indexes().len(), 3);

        // Use three real files, below the engine's automatic merge threshold.
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let mut resources = series_task_resources(&env, regions, Plugins::new());
        let (mut state, receiver) = SeriesIndexTaskState::new(0, 8);
        let (worker, mut replies) = mpsc::channel(1);
        state.worker = Some(worker);
        Arc::get_mut(&mut resources).unwrap().state = Arc::new(state);
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));
        task.merge_fan_in = 3;
        let (sender, mut reply) = oneshot::channel();
        task.handle_manual(region.clone(), sender);
        assert_eq!(task.drivers.len(), 1);
        // Drive the worker acknowledgement explicitly, without fabricating the driver outcome.
        let message = tokio::time::timeout(Duration::from_secs(10), replies.recv())
            .await
            .unwrap()
            .unwrap();
        let WorkerRequest::Background {
            notify: BackgroundNotify::RegionEdit(update),
            ..
        } = message.request
        else {
            panic!("expected the published series-index edit");
        };
        assert!(Arc::ptr_eq(&region, &update.origin));
        assert!(matches!(update.result, Ok(RegionEditOutcome::Written)));
        region.apply_published_edit(update.edit, &[]).await;
        update.waiters.reply_with(|| Ok(()));
        let completion = task.drivers.next().await.unwrap().unwrap();
        assert!(matches!(completion.outcome, AttemptOutcome::Published));
        let manifest = region.region_ctx.manifest().await;
        assert_eq!(manifest.series_indexes.len(), 1);
        let merged = manifest.series_indexes.values().next().unwrap();
        let version = region.version();
        assert_eq!(version.ssts.series_indexes().len(), 1);
        assert!(version.ssts.series_indexes().contains_key(&merged.file_id));

        // Change only the state between publication and delivery of its result.
        let operation = editing.then(|| region.state_control().begin_edit(false).unwrap());
        region.check_action(RegionAction::SeriesIndex).unwrap();
        task.handle_completion(completion);
        reply.try_recv().unwrap().unwrap();
        if let Some(operation) = operation {
            region.state_control().finish_operation(operation);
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
        let task = CancellableTaskState::new();
        let guard = region.region_ctx.manifest_lock_for_test().write().await;
        let publication = SeriesIndexPublication {
            edit,
            truncated,
            metadata: &metadata,
            inputs: &inputs,
            source: PublicationSource::Remote {
                deadline: Instant::now() + Duration::from_millis(20),
            },
            task: Some(&task),
        };
        let result = region
            .region_ctx
            .manifest_writer()
            .series_indexes(&publication, || true)
            .await;
        assert!(matches!(
            result,
            Err(SeriesIndexPublishFailure::Rejected(
                Error::SeriesIndexMergeExpired { .. }
            ))
        ));

        // With both signals ready, cancellation must win before the commit starts.
        assert_eq!(RequestCancelResult::CancelIssued, task.request_cancel());
        let result = region
            .region_ctx
            .manifest_writer()
            .series_indexes(&publication, || true)
            .await;
        assert!(matches!(
            result,
            Err(SeriesIndexPublishFailure::Rejected(
                Error::CompactionCancelled { .. }
            ))
        ));
        assert!(!task.commit_started());
        drop(guard);
        assert_eq!(region.version().ssts.series_indexes().len(), 2);
        let manifest = region.region_ctx.manifest().await;
        assert_eq!(manifest.series_indexes.len(), 2);
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_remote_publication_rejects_invalid_series_index_before_commit() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let region = create_mergeable_series_region(&engine, region_id).await;
        let version = region.version();
        let inputs: Vec<_> = version.ssts.series_indexes().values().cloned().collect();
        assert_eq!(DEFAULT_MERGE_FAN_IN, inputs.len());
        let task = CancellableTaskState::new();
        let before = region.region_ctx.manifest_version().await;
        // The output belongs to the target region, but lacks the series index inventory.
        let publication = SeriesIndexPublication {
            edit: RegionEdit {
                series_indexes_to_add: vec![
                    FileMeta {
                        region_id,
                        file_id: FileId::random(),
                        ..Default::default()
                    }
                    .into(),
                ],
                series_indexes_to_remove: inputs.iter().map(FileHandle::file_id).collect(),
                ..Default::default()
            },
            truncated: version.truncated_entry_id,
            metadata: &version.metadata,
            inputs: &inputs,
            source: PublicationSource::Remote {
                deadline: Instant::now() + Duration::from_secs(10),
            },
            task: Some(&task),
        };
        let result = region
            .region_ctx
            .manifest_writer()
            .series_indexes(&publication, || true)
            .await;
        assert!(matches!(
            result,
            Err(SeriesIndexPublishFailure::Rejected(
                Error::InvalidRequest { .. }
            ))
        ));
        assert!(!task.commit_started());
        assert_eq!(before, region.region_ctx.manifest_version().await);
        engine.stop().await.unwrap();
    }

    /// A publication rejected because the region moved on must be a skip, not a failed
    /// group: recording it as a failure also suppresses every later background wake.
    #[tokio::test]
    async fn test_stale_snapshot_rejection_is_skipped_not_suppressed() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let region = create_mergeable_series_region(&engine, region_id).await;
        let version = region.version();
        let inputs: Vec<_> = version.ssts.series_indexes().values().cloned().collect();
        assert_eq!(inputs.len(), DEFAULT_MERGE_FAN_IN);
        let truncated = version.truncated_entry_id;
        // The attempt selected its inputs while the metadata was one version older.
        let mut stale = (*version.metadata).clone();
        stale.schema_version += 1;
        let stale = Arc::new(stale);
        drop(version);
        let edit = RegionEdit {
            series_indexes_to_add: vec![
                FileMeta {
                    region_id,
                    file_id: FileId::random(),
                    file_size: 1024,
                    ..Default::default()
                }
                .into(),
            ],
            series_indexes_to_remove: inputs.iter().map(FileHandle::file_id).collect(),
            ..Default::default()
        };
        let result = region
            .region_ctx
            .manifest_writer()
            .series_indexes(
                &SeriesIndexPublication {
                    edit,
                    truncated,
                    metadata: &stale,
                    inputs: &inputs,
                    source: PublicationSource::Local,
                    task: None,
                },
                || true,
            )
            .await;
        let Err(SeriesIndexPublishFailure::Rejected(error)) = result else {
            panic!("a stale snapshot must be rejected");
        };
        assert!(
            matches!(error, Error::SeriesIndexPublicationRejected { .. }),
            "the manifest validator must reject the stale snapshot: {error}"
        );
        assert!(
            matches!(classify_publish_error(error), AttemptOutcome::Skipped(_)),
            "a stale snapshot is a conflict to retry, not a failed merge"
        );
        // Publishes that cannot be retried stay failures.
        assert!(matches!(
            classify_publish_error(
                InvalidRequestSnafu {
                    region_id,
                    reason: "malformed output"
                }
                .build()
            ),
            AttemptOutcome::Failed(_)
        ));
        assert_eq!(
            region.version().ssts.series_indexes().len(),
            DEFAULT_MERGE_FAN_IN
        );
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

        let guard = region.region_ctx.manifest_lock_for_test().write().await;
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
    /// The edit goes through the region context directly, so the worker never wakes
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
            .region_ctx
            .update_committed(
                LeaderState::NORMAL,
                RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone())),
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
            merge_cache: None,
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
            NODE_PERMITS - 1,
            "only the examined candidate reserves a node-wide permit"
        );
        assert!(task.waits_for_local_slot);
        assert!(
            task.awaits_local_slot(),
            "the examined candidate pins a wait for the slot"
        );
        assert!(
            !task.awaits_dispatch_permit(),
            "a queue of parked background work cannot use another node-wide permit"
        );
        assert_eq!(
            resources.selection_calls.load(AtomicOrdering::Relaxed),
            1,
            "a busy local slot must not select a group per queued region"
        );

        drop(busy);
        // The pinned waiter can already own the released slot. Handle its grant as
        // the event loop does instead of racing it for a second acquisition.
        let slot = tokio::time::timeout(
            Duration::from_secs(10),
            recv_local_slot(&mut task.local_waiter),
        )
        .await
        .expect("the waiter receives the released slot")
        .expect("the local semaphore is open");
        task.local_waiter = None;
        let permit = task.reserved_dispatch.take();
        task.schedule_ready(permit, Some(slot));
        assert!(
            !task.drivers.is_empty(),
            "a free local slot must dispatch a queued region"
        );
        // Selection is counted only while the slot is busy. Once it is free, the drivers
        // run on the compaction runtime and may release the slot again before this thread
        // observes the pass, so the count depends on that timing.
        assert_eq!(
            task.drivers.len() + task.ready.len(),
            QUEUED_REGIONS as usize,
            "every ready region is still either dispatched or queued"
        );
        let _ = tokio::time::timeout(Duration::from_secs(10), task.drivers.next()).await;
        engine.stop().await.unwrap();
    }

    /// A region parked on the busy local slot runs as soon as that slot is released, even
    /// when the driver that held it is still publishing, and without a stream of fallback
    /// drivers winning the slot first.
    #[tokio::test]
    async fn test_parked_local_work_starts_when_the_local_slot_is_released() {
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
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let state = Arc::new(state);
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            merge_cache: None,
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
        let mut task = test_series_index_task_with_dispatch(
            resources.clone(),
            receiver,
            Duration::from_secs(3600),
            Arc::new(Semaphore::new(2)),
        );

        // Another driver of this worker holds the only local slot. A manual request queued
        // behind it parks and reserves admission, and its reply is the observable event.
        let busy = resources
            .local_semaphore
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        let (sender, reply) = oneshot::channel();
        task.queue_manual(&region, sender);
        task.try_schedule_ready(None);
        assert!(task.drivers.is_empty(), "the busy slot parks the region");
        assert!(
            task.awaits_local_slot(),
            "the event loop must wait on the local slot itself, not on a driver completion"
        );

        let handle = tokio::spawn(task.run());
        // Let the loop reach its select while the slot is still held, so the release below
        // is the only event that can start the parked request.
        tokio::task::yield_now().await;
        drop(busy);
        let result = tokio::time::timeout(Duration::from_secs(10), reply)
            .await
            .expect("releasing the slot wakes the event loop")
            .unwrap();
        assert!(
            result.is_err(),
            "the manual request runs and reports the synthetic merge failure"
        );
        state.stop();
        tokio::time::timeout(Duration::from_secs(10), handle)
            .await
            .expect("the task stops")
            .unwrap();
        engine.stop().await.unwrap();
    }

    /// A background wake that cannot select anything must not take admission from work
    /// that can already run, whether it is a short inventory or an empty periodic sweep.
    #[tokio::test]
    async fn test_empty_region_does_not_take_admission_from_queued_work() {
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
        let empty_id = RegionId::new(1024, 0);
        let empty_region = create_local_only_series_region(&engine, empty_id).await;
        let remote_id = RegionId::new(1024, 1);
        create_series_region(&engine, remote_id, Some(false)).await;
        let remote_region = engine.get_region(remote_id).unwrap();
        seed_merge_group(&remote_region).await;

        let regions = Arc::new(RegionMap::default());
        regions.insert_region(empty_region);
        regions.insert_region(remote_region);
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

        let busy = resources
            .local_semaphore
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        task.enqueue_ready(empty_id, MaintenanceTrigger::Periodic);
        task.enqueue_ready(remote_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        assert!(
            task.reserved_dispatch.is_none(),
            "a region with no series index has nothing to wait for"
        );
        assert_eq!(
            task.drivers.len(),
            1,
            "the remote region keeps the permit the empty region would have held"
        );
        let _job = tokio::time::timeout(Duration::from_secs(10), job_rx.recv())
            .await
            .expect("the remote region is dispatched")
            .expect("the remote merge job");
        drop(busy);
        release.add_permits(4);
        while !task.drivers.is_empty() {
            let _ = tokio::time::timeout(Duration::from_secs(10), task.drivers.next()).await;
        }
        engine.stop().await.unwrap();
    }

    /// A reservation for parked work must not stop an unrelated remote region from using
    /// a spare node-wide permit.
    #[tokio::test]
    async fn test_reserved_local_admission_keeps_dispatch_watching_the_queue() {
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
        let remote_id = RegionId::new(1024, 1);
        create_series_region(&engine, remote_id, Some(false)).await;
        let remote_region = engine.get_region(remote_id).unwrap();
        // Two disjoint groups, so the remote region has a refill after its first dispatch.
        seed_series_indexes(
            &remote_region,
            remote_id,
            std::iter::repeat_n((0, 0, 1024), 2 * DEFAULT_MERGE_FAN_IN),
        )
        .await;

        let regions = Arc::new(RegionMap::default());
        regions.insert_region(local_region.clone());
        regions.insert_region(remote_region);
        let resources = series_task_resources(&env, regions, plugins);
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let dispatch = Arc::new(Semaphore::new(3));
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
        // A manual caller waits, so its selection reserves admission and pins the slot wait.
        let (manual_sender, _manual_reply) = oneshot::channel();
        task.queue_manual(&local_region, manual_sender);
        task.enqueue_ready(remote_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        let _first = tokio::time::timeout(Duration::from_secs(10), job_rx.recv())
            .await
            .expect("the first remote group is dispatched")
            .expect("the remote merge job");
        assert!(
            task.reserved_dispatch.is_some(),
            "the parked manual request reserves admission"
        );
        assert!(task.awaits_local_slot());
        assert!(
            task.awaits_dispatch_permit(),
            "the queued refill still needs the spare permit"
        );

        let spare = dispatch
            .clone()
            .try_acquire_owned()
            .expect("a spare permit");
        task.try_schedule_ready(Some(spare));
        let _second = tokio::time::timeout(Duration::from_secs(10), job_rx.recv())
            .await
            .expect("the refill uses the spare permit")
            .expect("the second remote merge job");

        drop(busy);
        release.add_permits(8);
        while !task.drivers.is_empty() {
            let _ = tokio::time::timeout(Duration::from_secs(10), task.drivers.next()).await;
        }
        engine.stop().await.unwrap();
    }

    /// A flush that cannot select a group must not reserve node-wide admission while it
    /// waits for a busy local slot.
    #[tokio::test]
    async fn test_flush_without_a_group_holds_no_admission() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        // Fewer files than one group: a flush has nothing to merge.
        create_series_region(&engine, region_id, None).await;
        seed_series_indexes(
            &engine.get_region(region_id).unwrap(),
            region_id,
            [(0, 0, 1024)],
        )
        .await;
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(engine.get_region(region_id).unwrap());
        let resources = series_task_resources(&env, regions, Plugins::new());
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        drop(state);
        let dispatch = Arc::new(Semaphore::new(2));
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
        task.enqueue_ready(region_id, MaintenanceTrigger::Flush);
        task.try_schedule_ready(None);
        assert!(task.drivers.is_empty());
        assert!(
            task.reserved_dispatch.is_none(),
            "a flush with nothing to merge must not hold node-wide admission"
        );
        assert!(
            task.ready.is_empty(),
            "the wake is consumed, as an empty pass does"
        );
        assert_eq!(dispatch.available_permits(), 2);
        drop(busy);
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
        let manifest = (*region.region_ctx.manifest().await).clone();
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
        // A separate manifest, so the cases below still isolate their own guard.
        let mut other_table_manifest = manifest.clone();
        other_table_manifest.series_indexes.insert(
            other_table.inputs[0].file_id,
            other_table.inputs[0].clone().into(),
        );
        assert!(
            crate::series_index::remote::validate_merge_input(
                &other_table_manifest,
                region_id,
                &other_table
            )
            .is_err(),
            "an input from another table must be rejected"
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
        let other_scope: crate::sst::file::PartitionExprRef = crate::region::parse_partition_expr(
            Some(&col("shard").lt(Value::UInt32(2)).as_json_str().unwrap()),
        )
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

        // Both new scope checks must reject on their own.
        let mut wrong_inputs = partitioned_inputs.clone();
        wrong_inputs[0].partition_expr = Some(other_scope.clone());
        let mut wrong_input_manifest = partitioned.clone();
        wrong_input_manifest
            .series_indexes
            .insert(wrong_inputs[0].file_id, wrong_inputs[0].clone().into());
        let mut wrong_input = partitioned_input.clone();
        wrong_input.inputs = wrong_inputs;
        assert!(
            crate::series_index::remote::validate_merge_input(
                &wrong_input_manifest,
                region_id,
                &wrong_input
            )
            .is_err(),
            "an input outside the manifest's partition scope must be rejected"
        );
        let mut wrong_output = partitioned_output.clone();
        wrong_output.partition_expr = Some(other_scope);
        assert!(
            crate::series_index::validate_merged_series_index(
                &partitioned,
                &wrong_output,
                None,
                &partitioned_inputs,
            )
            .is_err(),
            "an output outside the manifest's partition scope must be rejected"
        );
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_active_attempt_records_the_background_wake_of_a_manual_request() {
        let mut env = TestEnv::new().await;
        let (engine, mut task, _) = remote_task_with_one_group(&mut env, Plugins::new()).await;
        let region_id = RegionId::new(1024, 0);
        let region = engine.get_region(region_id).unwrap();
        track_parallel_attempt(&mut task, &region, 11);
        track_parallel_attempt(&mut task, &region, 12);
        let (sender, _waiter) = oneshot::channel();
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.handle_manual(region, sender);
        task.enqueue_ready(region_id, MaintenanceTrigger::Flush);
        task.try_schedule_ready(None);

        for id in [11, 12] {
            assert_eq!(
                task.attempts[&id].woken_during,
                Some(MaintenanceTrigger::Periodic)
            );
        }
        assert!(task.pending_manual.contains_key(&region_id));
        assert!(task.drivers.is_empty());
        engine.stop().await.unwrap();
    }

    async fn task_with_replaced_region(
        env: &mut TestEnv,
    ) -> (MitoEngine, SeriesIndexTask, MitoRegionRef, MitoRegionRef) {
        let (engine, task, options) = remote_task_with_one_group(env, Plugins::new()).await;
        let region_id = RegionId::new(1024, 0);
        let old_region = engine.get_region(region_id).unwrap();
        let table_dir = old_region.access_layer.table_dir().to_string();
        crate::test_util::reopen_region(&engine, region_id, table_dir, true, options).await;
        let region = engine.get_region(region_id).unwrap();
        assert!(!Arc::ptr_eq(&old_region, &region));
        task.resources.regions.remove_region(region_id);
        task.resources.regions.insert_region(region.clone());
        (engine, task, old_region, region)
    }

    #[tokio::test]
    async fn test_deferred_wake_waits_for_the_last_commit() {
        let mut env = TestEnv::new().await;
        let (engine, mut task, old_region, region) = task_with_replaced_region(&mut env).await;
        let region_id = region.region_id;
        for id in [21, 22] {
            track_parallel_attempt(&mut task, &old_region, id);
            assert!(task.attempts[&id].state.mark_commit_started());
        }
        let (sender, _waiter) = oneshot::channel();
        task.handle_manual(region, sender);
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        task.handle_completion(DriverCompletion {
            attempt_id: 21,
            region_id,
            outcome: AttemptOutcome::Published,
        });
        task.collect_pending();
        assert!(
            task.ready.is_empty(),
            "the second commit still blocks dispatch"
        );
        task.handle_completion(DriverCompletion {
            attempt_id: 22,
            region_id,
            outcome: AttemptOutcome::Skipped(RegionBusySnafu { region_id }.build()),
        });
        assert_eq!(task.ready.len(), 1);
        let wake = &task.ready_wakes[&region_id];
        assert!(wake.manual);
        assert_eq!(wake.background, Some(MaintenanceTrigger::Periodic));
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
        task.enqueue_ready(region_id, MaintenanceTrigger::Refill);
        task.handle_manual(region, sender);

        let record = task
            .attempts
            .values()
            .next()
            .expect("the manual pass starts");
        assert!(record.manual.is_some());
        assert_eq!(record.woken_during, None, "a refill is not an owed wake");
        engine.stop().await.unwrap();
    }

    /// A fresh background wake blocked by an exclusive candidate is already recorded on
    /// the running siblings, so a second copy must not outlive their retries.
    #[tokio::test]
    async fn test_blocked_fresh_wake_is_not_kept_a_second_time() {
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
        let mut task = test_series_index_task_with_dispatch(
            resources.clone(),
            receiver,
            Duration::from_secs(3600),
            Arc::new(Semaphore::new(4)),
        );

        track_parallel_attempt(&mut task, &region, 51);
        track_parallel_attempt(&mut task, &region, 52);
        task.enqueue_ready(region_id, MaintenanceTrigger::Flush);
        task.try_schedule_ready(None);

        assert_eq!(
            task.attempts[&51].woken_during,
            Some(MaintenanceTrigger::Flush),
            "the running siblings own the fresh wake"
        );
        assert_eq!(
            task.attempts[&52].woken_during,
            Some(MaintenanceTrigger::Flush)
        );
        assert!(
            task.active_by_region[&region_id].deferred.is_none(),
            "a fresh wake must not be kept a second time on the group"
        );
        assert!(task.drivers.is_empty());
        engine.stop().await.unwrap();
    }

    /// Only a fresh external wake renews the retry an earlier skip already spent. An
    /// internal refill keeps the wake a retry, or one flush would replay itself forever.
    #[test]
    fn test_refill_does_not_renew_a_replayed_wake() {
        let mut wake = ReadyWake::replay(MaintenanceTrigger::Flush);
        wake.merge(ReadyWake::from_trigger(MaintenanceTrigger::Refill));
        assert!(!wake.manual);
        assert_eq!(
            wake.follow_up(),
            None,
            "a refill must not renew the retry entitlement"
        );
        wake.merge(ReadyWake::from_trigger(MaintenanceTrigger::Flush));
        assert_eq!(
            wake.follow_up(),
            Some(MaintenanceTrigger::Flush),
            "a new flush is owed again"
        );
    }

    /// A skipped attempt retries its wake once. The retry is not a new wake for the
    /// siblings still running and does not retry itself, so one external flush cannot keep
    /// remote merges starting for as long as publication keeps failing.
    #[tokio::test]
    async fn test_skipped_attempt_replays_its_wake_only_once() {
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
        let mut task = test_series_index_task_with_dispatch(
            resources.clone(),
            receiver,
            Duration::from_secs(3600),
            Arc::new(Semaphore::new(4)),
        );

        // Two attempts ran for the region and only the first one owed the flush.
        track_parallel_attempt(&mut task, &region, 41);
        track_parallel_attempt(&mut task, &region, 42);
        task.attempts.get_mut(&41).unwrap().woken_during = Some(MaintenanceTrigger::Flush);
        let skipped = || AttemptOutcome::Skipped(RegionBusySnafu { region_id }.build());
        task.handle_completion(DriverCompletion {
            attempt_id: 41,
            region_id,
            outcome: skipped(),
        });
        assert_eq!(
            task.attempts[&42].woken_during, None,
            "a retry must not become a new wake for a sibling"
        );
        assert_eq!(
            task.ready_wakes.get(&region_id).map(|wake| wake.replayed),
            Some(true),
            "the skipped wake is queued once as a retry"
        );

        // An exclusive candidate cannot run next to its siblings. The pass keeps the retry
        // with the active group instead of dropping it, so it runs once they are gone.
        task.try_schedule_ready(None);
        assert!(
            task.drivers.is_empty(),
            "the exclusive retry cannot run next to its sibling"
        );
        assert!(
            !task.ready_wakes.contains_key(&region_id),
            "the retry leaves the ready queue instead of spinning on permits"
        );
        assert_eq!(
            task.active_by_region[&region_id]
                .deferred
                .as_ref()
                .map(|deferred| deferred.wake.replayed),
            Some(true),
            "the retry waits with the group that blocked it"
        );
        task.handle_completion(DriverCompletion {
            attempt_id: 42,
            region_id,
            outcome: skipped(),
        });
        task.try_schedule_ready(None);
        let retry_id = *task.active_by_region[&region_id]
            .ids
            .first()
            .expect("the retry starts once the siblings are gone");
        assert_ne!(retry_id, 42);
        assert_eq!(
            task.attempts[&retry_id].woken_during, None,
            "the retry owes nothing when it ends"
        );

        task.handle_completion(DriverCompletion {
            attempt_id: retry_id,
            region_id,
            outcome: skipped(),
        });
        assert!(
            !task.ready_wakes.contains_key(&region_id),
            "one wake gets exactly one retry"
        );
        engine.stop().await.unwrap();
    }

    /// Manual requests past the per-region limit are refused instead of queued, so a client
    /// that retries a slow build cannot grow the waiter set without bound.
    #[tokio::test]
    async fn test_manual_queue_stops_growing_past_its_limit() {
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

        let mut queued = Vec::new();
        for _ in 0..MAX_PENDING_MANUAL_PER_REGION {
            let (sender, receiver) = oneshot::channel();
            task.queue_manual(&region, sender);
            queued.push(receiver);
        }
        let (sender, mut receiver) = oneshot::channel();
        task.queue_manual(&region, sender);
        assert!(
            matches!(receiver.try_recv(), Ok(Err(Error::RegionBusy { .. }))),
            "a caller past the limit is answered instead of queued"
        );
        assert_eq!(
            task.pending_manual[&region_id].senders.len(),
            MAX_PENDING_MANUAL_PER_REGION,
            "the queue keeps its bound"
        );
        // Popping one admitted request frees exactly one slot.
        drop(task.next_pending_manual(region_id));
        let (sender, mut receiver) = oneshot::channel();
        task.queue_manual(&region, sender);
        assert!(
            matches!(
                receiver.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ),
            "the replacement request waits in FIFO order"
        );
        assert_eq!(
            task.pending_manual[&region_id].senders.len(),
            MAX_PENDING_MANUAL_PER_REGION
        );
        drop(queued);
        engine.stop().await.unwrap();
    }

    /// Pruning a manual request that belongs to a replaced instance keeps the
    /// background pass queued with it.
    #[tokio::test]
    async fn test_manual_wake_keeps_background_trigger() {
        let mut env = TestEnv::new().await;
        let (engine, mut task, old_region, region) = task_with_replaced_region(&mut env).await;
        let region_id = region.region_id;
        let (stale_tx, stale_rx) = oneshot::channel();
        task.queue_manual(&old_region, stale_tx);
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

    #[tokio::test]
    async fn test_manual_queue_rejects_old_waiters_and_serves_new_waiters_in_order() {
        let mut env = TestEnv::new().await;
        let (engine, mut task, old_region, region) = task_with_replaced_region(&mut env).await;
        let region_id = region.region_id;
        let rejected = RegionBusySnafu { region_id }.build();
        assert!(matches!(
            task.manual_rejection(&old_region, rejected),
            Error::InvalidRequest { .. }
        ));
        let mut stale = [(); 2].map(|_| {
            let (sender, waiter) = oneshot::channel();
            task.queue_manual(&old_region, sender);
            waiter
        });
        let [mut first, mut second] = [(); 2].map(|_| {
            let (sender, waiter) = oneshot::channel();
            task.queue_manual(&region, sender);
            waiter
        });
        for waiter in &mut stale {
            assert!(matches!(
                waiter.try_recv().unwrap(),
                Err(Error::InvalidRequest { .. })
            ));
        }

        task.try_schedule_ready(None);
        let mut completion = task.drivers.next().await.unwrap().unwrap();
        completion.outcome = AttemptOutcome::Skipped(RegionBusySnafu { region_id }.build());
        task.handle_completion(completion);
        assert!(matches!(
            first.try_recv().unwrap(),
            Err(Error::RegionBusy { .. })
        ));
        assert!(matches!(
            second.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        task.try_schedule_ready(None);
        let mut completion = task.drivers.next().await.unwrap().unwrap();
        completion.outcome = AttemptOutcome::Published;
        task.handle_completion(completion);
        second.try_recv().unwrap().unwrap();
        assert!(!task.pending_manual.contains_key(&region_id));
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
        task.queue_manual(&region, sender);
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
            task.queue_manual(&region, sender);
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
            merge_cache: None,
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
        let attempt_id = task.active_by_region[&region_id].ids[0];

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
    /// The pinned slot wait keeps its place in the semaphore queue: a driver that asked for
    /// the slot first is served first, and the parked request runs immediately after it.
    #[tokio::test]
    async fn test_pinned_slot_wait_keeps_its_place_in_the_queue() {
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
        let state = Arc::new(state);
        let mut task = test_series_index_task_with_dispatch(
            resources.clone(),
            receiver,
            Duration::from_secs(3600),
            Arc::new(Semaphore::new(2)),
        );

        let busy = resources
            .local_semaphore
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        // A driver that asked for the slot before the scheduler parks anything.
        let (granted_tx, granted_rx) = oneshot::channel();
        let (hand_over_tx, hand_over_rx) = oneshot::channel();
        let fallback_semaphore = resources.local_semaphore.clone();
        let fallback = tokio::spawn(async move {
            let permit = fallback_semaphore.acquire_owned().await.unwrap();
            let _ = granted_tx.send(());
            let _ = hand_over_rx.await;
            drop(permit);
        });

        // Let the competing driver actually queue on the semaphore before the scheduler
        // arms its own wait, so the order under test is established, not raced.
        tokio::task::yield_now().await;
        let (sender, mut reply) = oneshot::channel();
        task.queue_manual(&region, sender);
        task.try_schedule_ready(None);
        assert!(
            task.awaits_local_slot(),
            "the manual request pins a wait behind the queued driver"
        );
        let handle = tokio::spawn(task.run());
        tokio::task::yield_now().await;
        drop(busy);

        granted_rx
            .await
            .expect("the driver that asked first takes the released slot");
        assert!(
            reply.try_recv().is_err(),
            "the parked request must not jump the queue"
        );
        hand_over_tx.send(()).unwrap();
        let result = tokio::time::timeout(Duration::from_secs(10), reply)
            .await
            .expect("the parked request runs once the slot is handed over")
            .unwrap();
        assert!(result.is_err(), "the synthetic merge failure is reported");
        fallback.await.unwrap();
        state.stop();
        tokio::time::timeout(Duration::from_secs(10), handle)
            .await
            .expect("the task stops")
            .unwrap();
        engine.stop().await.unwrap();
    }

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
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let state = Arc::new(state);
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            merge_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: state.clone(),
            plugins,
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            series_index_cache: None,
            periodic_maintenance_runs: AtomicUsize::new(0),
            selection_calls: AtomicUsize::new(0),
        });
        let dispatch = Arc::new(Semaphore::new(3));
        let mut task = test_series_index_task_with_dispatch(
            resources.clone(),
            receiver,
            Duration::from_secs(3600),
            dispatch.clone(),
        );

        // Another worker holds one permit, this worker's only local slot is busy, and the
        // local region is parked before the loop starts: the state under test is fixed, not
        // left to the order of a batched wake set.
        let held_elsewhere = dispatch.clone().try_acquire_owned().unwrap();
        let busy = resources
            .local_semaphore
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        task.enqueue_ready(local_id, MaintenanceTrigger::Periodic);
        task.enqueue_ready(remote_ids[0], MaintenanceTrigger::Periodic);
        task.enqueue_ready(remote_ids[1], MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        assert!(
            task.parked_on_local_slot,
            "the local region is parked on the busy slot"
        );
        assert!(
            task.awaits_local_slot(),
            "the parked region selected a group and pins a wait for the slot"
        );
        let handle = tokio::spawn(task.run());

        let _first = tokio::time::timeout(Duration::from_secs(10), job_rx.recv())
            .await
            .expect("the first remote region is dispatched")
            .expect("the remote merge job");
        assert!(
            matches!(
                job_rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "the second remote region can only start once a permit is returned"
        );

        // Returning the permit is the only event; the event loop itself must observe it and
        // drive the region that is still queued.
        drop(held_elsewhere);
        let _second = tokio::time::timeout(Duration::from_secs(10), job_rx.recv())
            .await
            .expect("the released permit wakes the event loop")
            .expect("the second remote merge job");

        drop(busy);
        release.add_permits(8);
        state.stop();
        tokio::time::timeout(Duration::from_secs(10), handle)
            .await
            .expect("the task stops")
            .unwrap();
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_cancellable_replaced_instance_runs_the_current_instance() {
        let mut env = TestEnv::new().await;
        let (engine, mut task, old_region, region) = task_with_replaced_region(&mut env).await;
        let region_id = region.region_id;
        track_parallel_attempt(&mut task, &old_region, 31);
        // The worker can request cancellation before the scheduler sees the replacement.
        assert_eq!(
            task.attempts[&31].state.request_cancel(),
            RequestCancelResult::CancelIssued
        );
        task.enqueue_ready(region_id, MaintenanceTrigger::Refill);
        task.try_schedule_ready(None);
        assert!(
            task.drivers.is_empty(),
            "an old refill cannot start a fresh batch"
        );
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);

        assert!(task.attempts[&31].state.is_cancelled());
        assert_eq!(task.attempts[&31].woken_during, None);
        assert_eq!(task.drivers.len(), 1);
        assert!(task.active_by_region[&region_id].belongs_to(&region));
        task.drivers.next().await.unwrap().unwrap();
        engine.stop().await.unwrap();
    }

    /// The commit is the only blocker, regardless of when a cancelled sibling
    /// replies relative to the replacement's manual pass.
    #[rstest::rstest]
    #[case::commit_first_then_skip(true, OutcomeKind::Skipped)]
    #[case::commit_first_then_publish(true, OutcomeKind::Published)]
    #[case::cancel_first_then_skip(false, OutcomeKind::Skipped)]
    #[case::cancel_first_then_fail(false, OutcomeKind::Failed)]
    #[tokio::test]
    async fn test_replaced_instance_preserves_manual_and_periodic_wakes(
        #[case] commit_first: bool,
        #[case] outcome: OutcomeKind,
    ) {
        let mut env = TestEnv::new().await;
        let (engine, mut task, old_region, region) = task_with_replaced_region(&mut env).await;
        let region_id = region.region_id;
        let committing = 41;
        let cancelled = 42;
        track_parallel_attempt(&mut task, &old_region, committing);
        track_parallel_attempt(&mut task, &old_region, cancelled);
        assert!(task.attempts[&committing].state.mark_commit_started());
        let (sender, mut waiter) = oneshot::channel();
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.handle_manual(region, sender);

        assert!(task.attempts[&cancelled].state.is_cancelled());
        assert!(!task.attempts[&committing].state.is_cancelled());
        assert!(task.drivers.is_empty());
        let cancelled_completion = || DriverCompletion {
            attempt_id: cancelled,
            region_id,
            outcome: AttemptOutcome::Skipped(CompactionCancelledSnafu.build()),
        };
        if !commit_first {
            task.handle_completion(cancelled_completion());
            assert!(task.ready.is_empty(), "the commit still blocks dispatch");
        }
        task.handle_completion(DriverCompletion {
            attempt_id: committing,
            region_id,
            outcome: AttemptOutcome::Published,
        });
        task.collect_pending();
        task.try_schedule_ready(None);
        assert_eq!(task.drivers.len(), 1);
        let manual_id = task.active_by_region[&region_id].ids[0];
        if commit_first {
            task.handle_completion(cancelled_completion());
            task.collect_pending();
            assert!(task.ready.is_empty());
            assert_eq!(task.active_by_region[&region_id].ids, [manual_id]);
        }

        // Drive the completion independently of I/O on the synthetic input files.
        let mut completion = task.drivers.next().await.unwrap().unwrap();
        assert_eq!(completion.attempt_id, manual_id);
        completion.outcome = match outcome {
            OutcomeKind::Published => AttemptOutcome::Published,
            OutcomeKind::Skipped => AttemptOutcome::Skipped(RegionBusySnafu { region_id }.build()),
            OutcomeKind::Failed => {
                AttemptOutcome::Failed(SeriesIndexMergeExpiredSnafu { region_id }.build())
            }
        };
        task.handle_completion(completion);
        let result = waiter.try_recv().unwrap();
        match outcome {
            OutcomeKind::Published => result.unwrap(),
            OutcomeKind::Skipped => assert!(matches!(result, Err(Error::RegionBusy { .. }))),
            OutcomeKind::Failed => {
                assert!(matches!(result, Err(Error::SeriesIndexMergeExpired { .. })))
            }
        }
        if outcome == OutcomeKind::Failed {
            assert!(task.suppressed.contains_key(&region_id));
            assert!(task.ready.is_empty());
        } else {
            assert_eq!(task.ready.len(), 1);
            let wake = &task.ready_wakes[&region_id];
            assert!(!wake.manual);
            assert_eq!(wake.background, Some(MaintenanceTrigger::Periodic));
        }
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_local_merge_releases_its_write_guard_after_publish() {
        let mut env = TestEnv::new().await;
        let gate = Arc::new(LocalMergeOutputGate::default());
        let (sender, receiver) = oneshot::channel();
        *gate.output.lock().unwrap() = Some(sender);
        let plugins = Plugins::new();
        plugins.insert(gate.clone());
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
        let id = RegionId::new(1024, 0);
        create_series_region(&engine, id, None).await;
        let region = engine.get_region(id).unwrap();
        for (tag, timestamp) in [("a", 1_000), ("b", 2_000), ("c", 3_000), ("d", 4_000)] {
            flush_sample(&engine, &region, tag, 7, timestamp).await;
        }
        let registry = region.region_ctx.write_guard_registry.clone();
        // `reconcile_series_indexes` resolves only after the merge publishes, so
        // run it concurrently with the gate instead of awaiting it up front.
        let reconcile_engine = engine.clone();
        let reconcile = tokio::spawn(async move {
            crate::test_util::reconcile_series_indexes(&reconcile_engine, id).await;
        });
        let merged = tokio::time::timeout(Duration::from_secs(30), receiver)
            .await
            .expect("local merge must reach its publication gate within 30s")
            .expect("publication gate sender must not drop early");
        assert!(registry.is_registered(merged));
        assert!(!region.version().ssts.series_indexes().contains_key(&merged));
        assert!(
            !reconcile.is_finished(),
            "reconciliation must still be waiting for publication while parked"
        );
        gate.release.add_permits(1);

        tokio::time::timeout(Duration::from_secs(30), reconcile)
            .await
            .expect("reconciliation must finish within 30s after release")
            .expect("reconciliation task must not panic");
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let indexes = region
                    .version()
                    .ssts
                    .series_indexes()
                    .keys()
                    .copied()
                    .collect::<Vec<_>>();
                if let [only] = indexes[..]
                    && only == merged
                    && !registry.is_registered(only)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the merge must publish one index and release its write guard");
        let index = region.version().ssts.series_indexes()[&merged].clone();
        let path = index
            .meta_ref()
            .file_path(region.access_layer.table_dir(), region.path_type());
        assert!(
            region
                .access_layer
                .object_store()
                .exists(&path)
                .await
                .unwrap()
        );
        assert_eq!(
            (
                common_time::Timestamp::new_millisecond(1_000),
                common_time::Timestamp::new_millisecond(4_000)
            ),
            index.time_range(),
            "the surviving index covers every merged input"
        );
        engine.stop().await.unwrap();
    }
}
