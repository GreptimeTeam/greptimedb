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
use crate::series_index::{
    MERGE_FAN_IN, SeriesIndexMergeInput, SeriesIndexMergeOutput, is_sparse_metric_metadata,
    validate_remote_removed,
};
use crate::sst::FormatType;
use crate::sst::file::{FileHandle, FileMeta, PartitionExprRef, RegionFileId};
use crate::sst::narthex;
use crate::time_provider::TimeProviderRef;
use crate::wal::EntryId;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MaintenanceTrigger {
    Flush,
    Periodic,
    Manual,
}

impl MaintenanceTrigger {
    fn priority(self) -> u8 {
        match self {
            Self::Flush => 0,
            Self::Periodic => 1,
            Self::Manual => 2,
        }
    }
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
    #[cfg(test)]
    periodic_maintenance_runs: AtomicUsize,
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
        #[cfg(test)]
        periodic_maintenance_runs: AtomicUsize::new(0),
    });
    common_runtime::spawn_compact(async move {
        SeriesIndexTask {
            resources,
            failed_merge: HashMap::new(),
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

struct AttemptRecord {
    rank: Option<MergeRank>,
    state: CancellableTaskState,
    manual: Option<oneshot::Sender<Result<()>>>,
    origin: Weak<MitoRegion>,
    /// Highest-priority background wake this attempt received while it ran.
    /// A manual request is carried by `pending_manual` instead.
    woken_during: Option<MaintenanceTrigger>,
}

impl AttemptRecord {
    /// Records a background wake that arrived for the region while this attempt ran.
    ///
    /// A manual request is carried by `pending_manual` and must be queued again by the
    /// caller, so recording one here would only hide it behind the background slot.
    fn record_wake(&mut self, trigger: MaintenanceTrigger) {
        if trigger == MaintenanceTrigger::Manual {
            return;
        }
        if self
            .woken_during
            .is_none_or(|current| trigger.priority() > current.priority())
        {
            self.woken_during = Some(trigger);
        }
    }
}

struct FailedMerge {
    origin: Weak<MitoRegion>,
    rank: MergeRank,
}

struct PendingManual {
    origin: Weak<MitoRegion>,
    sender: oneshot::Sender<Result<()>>,
}

struct DeferredWake {
    origin: Weak<MitoRegion>,
    wake: ReadyWake,
}

/// Maintenance work queued for one region.
///
/// A manual request and a background trigger are tracked apart, so removing a
/// request that belongs to a replaced region cannot drop a wake for the current one.
#[derive(Clone, Copy, Default)]
struct ReadyWake {
    background: Option<MaintenanceTrigger>,
    manual: bool,
}

impl ReadyWake {
    fn add(&mut self, trigger: MaintenanceTrigger) {
        if trigger == MaintenanceTrigger::Manual {
            self.manual = true;
        } else if self
            .background
            .is_none_or(|current| trigger.priority() > current.priority())
        {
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

struct SeriesIndexTask {
    resources: Arc<SeriesTaskResources>,
    failed_merge: HashMap<RegionId, FailedMerge>,
    suppressed: HashMap<RegionId, Weak<MitoRegion>>,
    ready: VecDeque<RegionId>,
    ready_wakes: HashMap<RegionId, ReadyWake>,
    attempts: HashMap<u64, AttemptRecord>,
    active_by_region: HashMap<RegionId, u64>,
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

const INDEX_BUCKET_SECONDS: i64 = 5 * 24 * 60 * 60;
const REMOTE_MERGE_BUDGET_MARGIN: Duration = Duration::from_secs(60);
const REMOTE_MERGE_BUDGET_MAX: Duration = Duration::from_secs(60 * 60);

/// Returns the bucket containing the whole inclusive file range.
fn index_bucket(file: &FileHandle) -> Option<i64> {
    let (first, last) = file.time_range();
    let first = first.split().0.div_euclid(INDEX_BUCKET_SECONDS);
    let last = last.split().0.div_euclid(INDEX_BUCKET_SECONDS);
    (first == last).then_some(first)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct MergeRank {
    total_bytes: u128,
    file_ids: [FileId; MERGE_FAN_IN],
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

/// Picks the lowest-ranked mergeable group, wrapping around after a failed rank.
///
/// Extension index coverage does not partition the candidates: a merged series file
/// carries labels only, so files whose statistics differ still merge together. The
/// partition scope needs no grouping either, because a merge rescopes or filters its
/// inputs when their scopes differ.
fn pick_index_merge<'a>(
    files: impl Iterator<Item = &'a FileHandle>,
    after: Option<MergeRank>,
) -> Option<(MergeRank, [FileHandle; MERGE_FAN_IN])> {
    let mut files = files
        .filter_map(|file| index_bucket(file).map(|bucket| (bucket, file)))
        .collect::<Vec<_>>();
    files.sort_unstable_by_key(|(bucket, file)| (*bucket, file.size(), file.meta_ref().file_id));
    pick_group(&files, after).map(|(rank, inputs)| (rank, inputs.map(Clone::clone)))
}

fn pick_group<'a>(
    files: &[(i64, &'a FileHandle)],
    after: Option<MergeRank>,
) -> Option<(MergeRank, [&'a FileHandle; MERGE_FAN_IN])> {
    files
        .windows(MERGE_FAN_IN)
        .filter_map(|inputs| {
            let (bucket, largest) = inputs.last()?;
            if inputs[0].0 != *bucket {
                return None;
            }
            let total_bytes = inputs.iter().map(|(_, file)| u128::from(file.size())).sum();
            if !crate::compaction::bytes_balanced(u128::from(largest.size()), total_bytes) {
                return None;
            }
            let rank = MergeRank {
                total_bytes,
                file_ids: std::array::from_fn(|i| inputs[i].1.meta_ref().file_id),
            };
            Some((rank, inputs))
        })
        .min_by_key(|(rank, _)| (after.is_some_and(|last| *rank <= last), *rank))
        .map(|(rank, inputs)| (rank, std::array::from_fn(|i| inputs[i].1)))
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

fn select_merge(
    region: &MitoRegionRef,
    trigger: MaintenanceTrigger,
    after: Option<MergeRank>,
) -> Result<Option<SelectedMerge>> {
    let version = region.version();
    let ssts = version.ssts.clone();
    let metadata = version.metadata.clone();
    let truncated = version.truncated_entry_id;
    let options = version.options.clone();
    drop(version);
    let files = ssts.series_indexes();
    let picked = if files.len() >= MERGE_FAN_IN {
        pick_index_merge(files.values(), after)
    } else {
        None
    };
    if picked.is_none() && (trigger == MaintenanceTrigger::Flush || files.is_empty()) {
        return Ok(None);
    }
    let scope: Option<PartitionExprRef> =
        crate::region::parse_partition_expr(metadata.partition_expr.as_deref())?.map(Into::into);
    let current = |file: &FileMeta| series_index_file_current(&scope, file);
    let (inputs, rank) = if let Some((rank, group)) = picked {
        (Vec::from(group), Some(rank))
    } else if let Some(stale) = files.values().find(|file| !current(file.meta_ref())) {
        (vec![stale.clone()], None)
    } else {
        return Ok(None);
    };
    // Series files carry labels only, so no index provider is required to merge them.
    drop(ssts);
    let remote_eligible = inputs.len() == MERGE_FAN_IN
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
            let active = self
                .active_by_region
                .get(&region_id)
                .copied()
                .map(|attempt_id| {
                    let same = self
                        .attempts
                        .get(&attempt_id)
                        .and_then(|record| record.origin.upgrade())
                        .zip(self.resources.regions.get_region(region_id))
                        .is_some_and(|(origin, current)| Arc::ptr_eq(&origin, &current));
                    (attempt_id, same)
                });
            match active {
                Some((attempt_id, true)) => {
                    if let Some(record) = self.attempts.get_mut(&attempt_id) {
                        record.record_wake(MaintenanceTrigger::Flush);
                    }
                }
                Some((_, false)) | None => self.enqueue_ready(region_id, MaintenanceTrigger::Flush),
            }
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

    /// Whether the event loop can await a node-wide dispatch permit for the ready queue.
    ///
    /// A region parked on this worker's local execution slot is released by a driver
    /// completion. Awaiting the dispatch permit for it would only re-acquire and drop
    /// that permit in a loop without making progress.
    fn awaits_dispatch_permit(&self) -> bool {
        !self.ready.is_empty() && !self.waits_for_local_slot
    }

    fn try_schedule_ready(&mut self, mut permit: Option<OwnedSemaphorePermit>) {
        // An earlier pass may have parked the queue on the local slot. Retry it once and
        // park again if the slot is still busy.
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
            if let Some(attempt_id) = self.active_by_region.get(&region_id).copied() {
                let same = self
                    .attempts
                    .get(&attempt_id)
                    .and_then(|record| record.origin.upgrade())
                    .is_some_and(|origin| Arc::ptr_eq(&origin, &region));
                if same {
                    // The manual request stays in `pending_manual`, so only the background
                    // wake needs recording. Recording it through the collapsed `trigger`
                    // would drop it, because a manual trigger is not recorded.
                    if let (Some(record), Some(background)) =
                        (self.attempts.get_mut(&attempt_id), wake.background)
                    {
                        record.record_wake(background);
                    }
                    continue;
                }
                let replaceable = self.attempts.get(&attempt_id).is_some_and(|record| {
                    matches!(
                        record.state.request_cancel(),
                        RequestCancelResult::CancelIssued | RequestCancelResult::AlreadyCancelling
                    )
                });
                if !replaceable {
                    // Both parts wait for the older attempt: releasing only the manual
                    // request would drop the background maintenance this wake also asked for.
                    self.defer_wake(region_id, &region, wake);
                    continue;
                }
                // The old instance can no longer commit; its completion will not clear
                // the new attempt's state because it is no longer the active one.
                self.active_by_region.remove(&region_id);
            }
            let eligible = {
                let version = region.version();
                version.options.sst_format == Some(FormatType::Narthex)
                    && !version.has_pending_tails()
                    && region.can_run_series_index_maintenance()
                    && !region.manifest_ctx.awaits_leader_lease()
            };
            if !eligible {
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
            let after = self.take_failed_merge(&region);
            let selected = match select_merge(&region, trigger, after) {
                Ok(Some(selected)) => selected,
                Ok(None) => {
                    drop(dispatch_permit);
                    // A pass with nothing to merge succeeds, as it did inline.
                    self.complete_pending_manual(region_id);
                    continue;
                }
                Err(error) => {
                    drop(dispatch_permit);
                    warn!(error; "Failed to compact series indexes in region {region_id}");
                    self.fail_pending_manual(region_id, error);
                    continue;
                }
            };
            let local_execution = is_local_execution(&self.resources, &selected);
            let local_permit = if local_execution {
                match self.resources.local_semaphore.clone().try_acquire_owned() {
                    Ok(local_permit) => Some(local_permit),
                    Err(_) => {
                        // This worker's only slot is busy. Keep the region queued instead
                        // of parking a driver that holds neither permit, so the node-wide
                        // dispatch permit still bounds the attempts in flight. The driver
                        // holding the slot reports its completion, which resumes the queue.
                        //
                        // No attempt started, so the rotation point this pass took has to
                        // go back: otherwise the next pass rotates past the same group again
                        // and the group after it never runs while the slot stays busy.
                        if let Some(rank) = after {
                            self.failed_merge.insert(
                                region_id,
                                FailedMerge {
                                    origin: Arc::downgrade(&region),
                                    rank,
                                },
                            );
                        }
                        drop(dispatch_permit);
                        parked.push((region_id, wake));
                        continue;
                    }
                }
            } else {
                None
            };
            let manual = self.next_pending_manual(region_id);
            self.spawn_attempt(region, selected, dispatch_permit, local_permit, manual);
        }
        let parked_local_work = !parked.is_empty();
        for (region_id, wake) in parked.into_iter().rev() {
            self.requeue(region_id, wake);
        }
        // Only the local driver can resume these regions. Awaiting a dispatch permit for
        // them would re-acquire and drop it without making progress.
        self.waits_for_local_slot = parked_local_work;
    }

    fn spawn_attempt(
        &mut self,
        region: MitoRegionRef,
        selected: SelectedMerge,
        dispatch_permit: OwnedSemaphorePermit,
        local_permit: Option<OwnedSemaphorePermit>,
        manual: Option<oneshot::Sender<Result<()>>>,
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
                rank,
                state: task_state,
                manual,
                origin: Arc::downgrade(&region),
                woken_during: None,
            },
        );
        self.active_by_region.insert(region_id, attempt_id);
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
        // instead of rebuilding the rest from its message, which would turn a
        // retryable region state into an argument error. The single-waiter path above
        // keeps returning the original error; this wrapper is only paid when the
        // failure is actually shared.
        let shared = Arc::new(error);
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
        let is_active = self.active_by_region.get(&region_id) == Some(&attempt_id);
        if is_active {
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
        if !is_active || stale_publish {
            // A newer attempt owns the region; its completion carries these requests.
            if self.pending_manual.contains_key(&region_id) && self.resources.state.is_running() {
                self.enqueue_ready(region_id, MaintenanceTrigger::Manual);
            }
            return;
        }
        match kind {
            OutcomeKind::Published => {
                self.failed_merge.remove(&region_id);
                self.suppressed.remove(&region_id);
                self.resources.state.wake(region_id);
            }
            OutcomeKind::Failed => {
                if current_same {
                    let origin = record.origin.clone();
                    if let Some(rank) = record.rank {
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
                    && let Some(trigger) = record.woken_during
                {
                    // Re-run the wake that arrived, not the trigger that is finishing:
                    // a skipped manual pass has already answered its own request.
                    self.enqueue_ready(region_id, trigger);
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

    fn take_failed_merge(&mut self, region: &MitoRegionRef) -> Option<MergeRank> {
        self.failed_merge
            .remove(&region.region_id)
            .and_then(|failed| {
                failed
                    .origin
                    .upgrade()
                    .filter(|origin| Arc::ptr_eq(origin, region))
                    .map(|_| failed.rank)
            })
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
        region
            .manifest_ctx
            .ensure_leader_lease_or_downgrading(region.region_id)?;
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
        .await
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
                return AttemptOutcome::Failed(SeriesIndexMergeExpiredSnafu { region_id }.build());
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
    // A definitely-local attempt arrives with this worker's only execution slot
    // already reserved. An attempt that fell back from remote waits for it here
    // while it still holds its node-wide dispatch permit, which bounds how many
    // attempts a busy slot can park.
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
        Err(error) => return AttemptOutcome::Failed(error),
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
        return AttemptOutcome::Failed(SeriesIndexMergeExpiredSnafu { region_id }.build());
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
        | Error::RegionBusy { .. }
        | Error::RegionState { .. }
        | Error::RegionNotFound { .. }
        | Error::WorkerStopped { .. }
        | Error::RegionClosed { .. }
        | Error::RegionDropped { .. }
        | Error::RegionTruncated { .. }
        | Error::RegionStopped { .. }
        | Error::StaleCompactionExecution { .. }
        | Error::SeriesIndexPublicationRejected { .. } => true,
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
        test_series_index_task_with_dispatch(
            resources,
            receiver,
            interval,
            Arc::new(Semaphore::new(1)),
        )
    }

    /// Builds a task with an explicit node-wide dispatch semaphore, so a test can
    /// model the production capacity instead of this worker's single local slot.
    fn test_series_index_task_with_dispatch(
        resources: Arc<SeriesTaskResources>,
        receiver: Receiver<SeriesIndexCommand>,
        interval: Duration,
        dispatch_semaphore: Arc<Semaphore>,
    ) -> SeriesIndexTask {
        SeriesIndexTask {
            resources,
            failed_merge: HashMap::new(),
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
            time_provider: Arc::new(StdTimeProvider),
        }
    }

    /// Creates a Narthex region whose manifest already holds [`MERGE_FAN_IN`]
    /// mergeable series-index entries.
    async fn create_mergeable_series_region(
        engine: &MitoEngine,
        region_id: RegionId,
    ) -> MitoRegionRef {
        let region = create_empty_series_region(engine, region_id).await;
        seed_series_indexes(&region, region_id, (0..MERGE_FAN_IN).map(|_| (0, 0, 1024))).await;
        region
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
            pick_index_merge(mixed.iter(), None).is_none(),
            "a group below the fan-in must not merge"
        );
        let with_peer = file(4, true, &[2]);
        let (_, inputs) = pick_index_merge(mixed.iter().chain([&with_peer]), None).unwrap();
        assert_eq!(
            inputs.map(|file| file.meta_ref().file_id.as_bytes()[0]),
            [1, 2, 3, 4]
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
        let bucket = INDEX_BUCKET_SECONDS;
        let mixed = [
            file(1, -1, -1),
            file(2, -2, -2),
            file(3, 0, 0),
            file(4, -1, 0),
        ];
        assert!(pick_index_merge(mixed.iter(), None).is_none());
        let mut files = (1..=4).map(|id| file(id, -1, -1)).collect::<Vec<_>>();
        files.extend((5..=8).map(|id| file(id, bucket, bucket + 1)));
        files.push(file(0, -1, bucket));
        let (first, inputs) = pick_index_merge(files.iter(), None).unwrap();
        assert_eq!(
            inputs.map(|file| file.meta_ref().file_id.as_bytes()[0]),
            [1, 2, 3, 4]
        );
        let (second, inputs) = pick_index_merge(files.iter(), Some(first)).unwrap();
        assert_eq!(
            inputs.map(|file| file.meta_ref().file_id.as_bytes()[0]),
            [5, 6, 7, 8]
        );
        assert!(pick_index_merge(files.iter(), Some(second)).unwrap().0 == first);
    }

    #[test]
    fn test_publish_error_classification() {
        let region_id = RegionId::new(1024, 0);
        assert!(matches!(
            classify_publish_error(
                crate::error::SeriesIndexPublicationRejectedSnafu {
                    region_id,
                    reason: "concurrent change".to_string(),
                }
                .build()
            ),
            AttemptOutcome::Skipped(_)
        ));
        assert!(matches!(
            classify_publish_error(SeriesIndexMergeExpiredSnafu { region_id }.build()),
            AttemptOutcome::Failed(_)
        ));
    }

    #[tokio::test]
    async fn test_busy_local_slot_keeps_attempt_queued() {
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

        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region);
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(state),
            plugins: Plugins::new(),
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            periodic_maintenance_runs: AtomicUsize::new(0),
        });
        let mut task =
            test_series_index_task(resources.clone(), receiver, Duration::from_secs(3600));

        // Without a series merger the attempt runs locally, so it needs this worker's slot.
        let busy = resources
            .local_semaphore
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        assert!(
            task.drivers.is_empty(),
            "a busy local slot must not dispatch an attempt"
        );
        assert_eq!(task.ready.len(), 1, "the region stays queued");
        assert_eq!(
            task.dispatch_semaphore.available_permits(),
            1,
            "a queued local attempt must not hold a node-wide dispatch permit"
        );
        assert!(task.waits_for_local_slot);
        assert!(
            !task.awaits_dispatch_permit(),
            "a queue parked on the local slot must not await the dispatch permit again"
        );

        drop(busy);
        task.try_schedule_ready(None);
        assert_eq!(
            task.drivers.len(),
            1,
            "the queued region is dispatched once the local slot is free"
        );
        // The spawned attempt may already have failed and returned its permit, so the
        // permit it holds while running is asserted by the mixed-queue test instead.
        let _ = tokio::time::timeout(Duration::from_secs(10), task.drivers.next()).await;
        engine.stop().await.unwrap();
    }

    /// The node-wide permit, not the ready queue, bounds the attempts in flight.
    ///
    /// With a node capacity above one and several local regions ready, a busy worker
    /// slot must leave every region queued instead of parking one driver per region.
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
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let regions = Arc::new(RegionMap::default());
        let mut region_ids = Vec::new();
        for index in 0..QUEUED_REGIONS {
            let region_id = RegionId::new(1024, index);
            let region = create_mergeable_series_region(&engine, region_id).await;
            regions.insert_region(region);
            region_ids.push(region_id);
        }
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(state),
            plugins: Plugins::new(),
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            periodic_maintenance_runs: AtomicUsize::new(0),
        });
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

        // Freeing the slot lets the queue make progress. Drivers run concurrently, so
        // only the accounting that is independent of their timing is asserted here:
        // every region is either dispatched or still queued, never dropped.
        drop(busy);
        task.try_schedule_ready(None);
        assert!(
            !task.drivers.is_empty(),
            "a free local slot must dispatch a queued region"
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
        seed_series_indexes(
            &local_region,
            local_id,
            (0..MERGE_FAN_IN).map(|_| (0, 0, 1024)),
        )
        .await;
        let remote_id = RegionId::new(1024, 1);
        create_series_region(&engine, remote_id, Some(true)).await;
        let remote_region = engine.get_region(remote_id).unwrap();
        seed_series_indexes(
            &remote_region,
            remote_id,
            (0..MERGE_FAN_IN).map(|_| (0, 0, 1024)),
        )
        .await;

        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(local_region);
        regions.insert_region(remote_region);
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(state),
            plugins,
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            periodic_maintenance_runs: AtomicUsize::new(0),
        });
        let mut task =
            test_series_index_task(resources.clone(), receiver, Duration::from_secs(3600));

        // The worker's only slot is busy, so the local-only region cannot start. The
        // remote-capable region behind it still has to be dispatched.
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
        assert_eq!(job.merge_input.inputs.len(), MERGE_FAN_IN);
        assert_eq!(task.drivers.len(), 1);
        assert!(
            task.ready.contains(&local_id),
            "the local-only region stays queued for the local slot"
        );
        assert!(!task.ready.contains(&remote_id));
        assert_eq!(
            task.dispatch_semaphore.available_permits(),
            0,
            "only the dispatched remote attempt holds a node-wide permit"
        );
        assert!(task.waits_for_local_slot);

        drop(busy);
        drop(result_tx);
        let _ = tokio::time::timeout(Duration::from_secs(10), task.drivers.next()).await;
        engine.stop().await.unwrap();
    }

    /// A region postponed on the local slot must keep the group its failed attempt
    /// rotated past, so the next pass still selects the following group.
    #[tokio::test]
    async fn test_busy_local_slot_keeps_the_failed_merge_rotation() {
        let bucket = INDEX_BUCKET_SECONDS;
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let region = create_empty_series_region(&engine, region_id).await;
        // Two buckets, the older one smaller, so the second rank sorts after the first
        // regardless of the random file IDs.
        seed_series_indexes(
            &region,
            region_id,
            (0..MERGE_FAN_IN)
                .map(|_| (-1, -1, 1024))
                .chain((0..MERGE_FAN_IN).map(|_| (bucket, bucket + 1, 2048))),
        )
        .await;

        let files: Vec<_> = region
            .version()
            .ssts
            .series_indexes()
            .values()
            .cloned()
            .collect();
        let (failed, _) =
            pick_index_merge(files.iter(), None).expect("the older bucket is mergeable");
        let (next, _) =
            pick_index_merge(files.iter(), Some(failed)).expect("the newer bucket is mergeable");
        assert_ne!(failed, next);

        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(state),
            plugins: Plugins::new(),
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            periodic_maintenance_runs: AtomicUsize::new(0),
        });
        let mut task =
            test_series_index_task(resources.clone(), receiver, Duration::from_secs(3600));
        task.failed_merge.insert(
            region_id,
            FailedMerge {
                origin: Arc::downgrade(&region),
                rank: failed,
            },
        );

        let busy = resources
            .local_semaphore
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        assert!(task.drivers.is_empty());
        assert_eq!(
            task.failed_merge.get(&region_id).map(|merge| merge.rank),
            Some(failed),
            "a region postponed on the local slot keeps the group its failure rotated past"
        );

        drop(busy);
        task.try_schedule_ready(None);
        assert_eq!(task.drivers.len(), 1);
        assert!(
            !task.failed_merge.contains_key(&region_id),
            "a dispatched attempt consumes the rotation point"
        );
        assert_eq!(
            task.attempts.values().next().unwrap().rank,
            Some(next),
            "the pass still rotates past the failed group"
        );
        let _ = tokio::time::timeout(Duration::from_secs(10), task.drivers.next()).await;
        engine.stop().await.unwrap();
    }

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
        seed_series_indexes(&region, region_id, (0..MERGE_FAN_IN).map(|_| (0, 0, 1024))).await;

        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(state),
            plugins,
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            periodic_maintenance_runs: AtomicUsize::new(0),
        };
        let selected = select_merge(&region, MaintenanceTrigger::Periodic, None)
            .unwrap()
            .unwrap();
        assert!(selected.remote_eligible);
        assert!(
            is_local_execution(&resources, &selected),
            "a region whose own options forbid remote merging must reserve the local slot"
        );
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 0);
        drop(receiver);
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
        create_series_region(&engine, region_id, Some(true)).await;
        let region = engine.get_region(region_id).unwrap();
        seed_series_indexes(&region, region_id, (0..MERGE_FAN_IN).map(|_| (0, 0, 1024))).await;
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(SeriesIndexTaskState::new(0, 8).0),
            plugins,
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            periodic_maintenance_runs: AtomicUsize::new(0),
        };

        let selected = select_merge(&region, MaintenanceTrigger::Periodic, None)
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
        assert!(!Arc::ptr_eq(&old_region, &region));
        seed_series_indexes(&region, region_id, (0..MERGE_FAN_IN).map(|_| (0, 0, 1024))).await;

        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(state),
            plugins: Plugins::new(),
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            periodic_maintenance_runs: AtomicUsize::new(0),
        });
        let mut task =
            test_series_index_task(resources.clone(), receiver, Duration::from_secs(3600));

        // The manual request belongs to the replaced instance, so this pass prunes it and
        // has to keep the background trigger it was queued with.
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
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(state),
            plugins: Plugins::new(),
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            periodic_maintenance_runs: AtomicUsize::new(0),
        });
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));

        let attempt_id = 11;
        task.attempts.insert(
            attempt_id,
            AttemptRecord {
                rank: None,
                state: CancellableTaskState::new(),
                manual: None,
                origin: Arc::downgrade(&region),
                woken_during: None,
            },
        );
        task.active_by_region.insert(region_id, attempt_id);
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

        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(state),
            plugins: Plugins::new(),
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            periodic_maintenance_runs: AtomicUsize::new(0),
        });
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));

        // An attempt of the replaced instance that has crossed its commit boundary, so
        // the wake has to wait for it instead of cancelling and replacing it.
        let attempt_id = 21;
        let attempt_state = CancellableTaskState::new();
        assert!(attempt_state.mark_commit_started());
        task.attempts.insert(
            attempt_id,
            AttemptRecord {
                rank: None,
                state: attempt_state,
                manual: None,
                origin: Arc::downgrade(&old_region),
                woken_during: None,
            },
        );
        task.active_by_region.insert(region_id, attempt_id);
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
        engine.stop().await.unwrap();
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
            periodic_maintenance_runs: AtomicUsize::new(0),
        });
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(60));

        region
            .manifest_ctx
            .start_leader_lease_wait_for_test(region_id, None);
        assert!(region.manifest_ctx.awaits_leader_lease());
        let (manual_tx, manual_rx) = oneshot::channel();
        task.handle_manual(region.clone(), manual_tx);
        assert!(matches!(
            manual_rx.await.unwrap(),
            Err(Error::RegionLeaseNotReceived { .. })
        ));
        task.enqueue_ready(region_id, MaintenanceTrigger::Periodic);
        task.try_schedule_ready(None);
        assert!(task.failed_merge.is_empty());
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

    #[tokio::test]
    async fn test_failed_merge_suppression_is_scoped_to_region_instance() {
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
        let table_dir = old_region.access_layer.table_dir().to_string();
        let edit = RegionEdit {
            series_indexes_to_add: (0..MERGE_FAN_IN)
                .map(|_| {
                    FileMeta {
                        region_id,
                        file_id: FileId::random(),
                        file_size: 1024,
                        time_range: (
                            common_time::Timestamp::new_second(0),
                            common_time::Timestamp::new_second(0),
                        ),
                        ..Default::default()
                    }
                    .into()
                })
                .collect(),
            ..Default::default()
        };
        old_region
            .manifest_ctx
            .update_manifest(
                RegionLeaderState::Writable,
                RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone())),
                false,
            )
            .await
            .unwrap();
        old_region.apply_published_edit(edit, &[]).await;

        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let state = Arc::new(state);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(old_region.clone());
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions: regions.clone(),
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state,
            plugins,
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            periodic_maintenance_runs: AtomicUsize::new(0),
        });
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));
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
    async fn test_pending_manual_is_scoped_to_region_instance() {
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
        let new_region = engine.get_region(region_id).unwrap();
        assert!(!Arc::ptr_eq(&old_region, &new_region));

        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let state = Arc::new(state);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(new_region.clone());
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state,
            plugins: Plugins::new(),
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            periodic_maintenance_runs: AtomicUsize::new(0),
        });
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));

        let (old_tx, old_rx) = oneshot::channel();
        task.pending_manual
            .entry(region_id)
            .or_default()
            .push_back(PendingManual {
                origin: Arc::downgrade(&old_region),
                sender: old_tx,
            });
        let (new_tx, _new_rx) = oneshot::channel();
        task.pending_manual
            .entry(region_id)
            .or_default()
            .push_back(PendingManual {
                origin: Arc::downgrade(&new_region),
                sender: new_tx,
            });
        task.prune_stale_pending_manual(region_id, Some(&new_region));
        assert!(matches!(
            old_rx.await.unwrap(),
            Err(Error::InvalidRequest { .. })
        ));
        assert_eq!(
            task.pending_manual.get(&region_id).map(VecDeque::len),
            Some(1)
        );

        let old_attempt_id = 7;
        task.attempts.insert(
            old_attempt_id,
            AttemptRecord {
                rank: None,
                state: CancellableTaskState::new(),
                manual: None,
                origin: Arc::downgrade(&old_region),
                woken_during: None,
            },
        );
        task.active_by_region.insert(region_id, old_attempt_id);
        task.defer_wake(
            region_id,
            &new_region,
            ReadyWake::from_trigger(MaintenanceTrigger::Periodic),
        );
        task.handle_completion(DriverCompletion {
            attempt_id: old_attempt_id,
            region_id,
            outcome: AttemptOutcome::Skipped(RegionBusySnafu { region_id }.build()),
        });
        assert!(task.pending_manual.contains_key(&region_id));
        assert!(task.ready.contains(&region_id));
        assert!(task.deferred_wakes.is_empty());
        engine.stop().await.unwrap();
    }

    /// Every waiter behind one shared failure keeps the original status code, retry
    /// hint and source chain, instead of an argument error rebuilt from its message.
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
        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(state),
            plugins: Plugins::new(),
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            periodic_maintenance_runs: AtomicUsize::new(0),
        });
        let mut task = test_series_index_task(resources, receiver, Duration::from_secs(3600));

        // A single waiter still receives the original error, so only a shared failure
        // pays for the wrapper.
        let (sender, single) = oneshot::channel();
        task.pending_manual
            .entry(region_id)
            .or_default()
            .push_back(PendingManual {
                origin: Arc::downgrade(&region),
                sender,
            });
        task.fail_pending_manual(region_id, RegionBusySnafu { region_id }.build());
        assert!(matches!(
            single.await.unwrap(),
            Err(Error::RegionBusy { .. })
        ));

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

        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let map = RegionMap::default();
        map.insert_region(region.clone());
        assert!(map.remove_region(region_id).is_some());
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions: Arc::new(map),
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(state),
            plugins: Plugins::new(),
            unknown_file_lingering_time: Duration::from_secs(24 * 60 * 60),
            local_semaphore: Arc::new(Semaphore::new(1)),
            periodic_maintenance_runs: AtomicUsize::new(0),
        });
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

    #[tokio::test]
    async fn test_local_only_attempt_skips_dynamic_option_fetch() {
        use common_meta::cache::{new_schema_cache, new_table_schema_cache};
        use common_meta::key::SchemaMetadataManager;
        use common_meta::kv_backend::KvBackendRef;
        use common_meta::kv_backend::test_util::MockKvBackendBuilder;
        use common_meta::rpc::store::RangeResponse;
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

        let kv_calls = Arc::new(AtomicUsize::new(0));
        let range_calls = kv_calls.clone();
        let kv_backend: KvBackendRef = Arc::new(
            MockKvBackendBuilder::default()
                .range_fn(Arc::new(move |_| {
                    range_calls.fetch_add(1, AtomicOrdering::SeqCst);
                    Ok(RangeResponse {
                        kvs: Vec::new(),
                        more: false,
                    })
                }))
                .build()
                .unwrap(),
        );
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
            periodic_maintenance_runs: AtomicUsize::new(0),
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
        assert_eq!(kv_calls.load(AtomicOrdering::SeqCst), 0);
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
            periodic_maintenance_runs: AtomicUsize::new(0),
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
        assert_eq!(job.merge_input.inputs.len(), MERGE_FAN_IN);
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
        seed_series_indexes(&region, region_id, (0..MERGE_FAN_IN).map(|_| (0, 0, 1024))).await;

        let (state, receiver) = SeriesIndexTaskState::new(0, 8);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let resources = Arc::new(SeriesTaskResources {
            worker_id: 0,
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            state: Arc::new(state),
            plugins,
            local_semaphore: Arc::new(Semaphore::new(1)),
            // One second of remote budget, so the held merger outlives the deadline.
            unknown_file_lingering_time: REMOTE_MERGE_BUDGET_MARGIN + Duration::from_secs(1),
            periodic_maintenance_runs: AtomicUsize::new(0),
        });
        let mut task =
            test_series_index_task(resources.clone(), receiver, Duration::from_secs(3600));

        let (manual_tx, manual_rx) = oneshot::channel();
        task.handle_manual(region.clone(), manual_tx);
        let job = tokio::time::timeout(Duration::from_secs(10), job_rx.recv())
            .await
            .expect("the attempt is submitted")
            .expect("the remote merge job");
        assert_eq!(job.merge_input.inputs.len(), MERGE_FAN_IN);
        let attempt_rank = task.attempts.values().next().unwrap().rank;
        assert!(attempt_rank.is_some());

        // A flush that arrives during the attempt must not reschedule the same inputs.
        resources.state.wake(region_id);
        task.collect_pending();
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
            task.failed_merge.get(&region_id).map(|failed| failed.rank),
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
            MERGE_FAN_IN,
            "the expired attempt published nothing"
        );
        drop(result_tx);
        engine.stop().await.unwrap();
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
        for index in 0..MERGE_FAN_IN {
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
        assert_eq!(handles[0].region_id(), owner_a);
        assert_eq!(handles[2].region_id(), region_id);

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
        manifest
            .series_indexes
            .insert(input.inputs[0].file_id, input.inputs[0].clone().into());
        let scope: crate::sst::file::PartitionExprRef = crate::region::parse_partition_expr(Some(
            &col("shard").lt(Value::UInt32(1)).as_json_str().unwrap(),
        ))
        .unwrap()
        .unwrap()
        .into();
        let mut wrong_scope = input.clone();
        wrong_scope.inputs[0].partition_expr = Some(scope.clone());
        manifest.series_indexes.insert(
            wrong_scope.inputs[0].file_id,
            wrong_scope.inputs[0].clone().into(),
        );
        assert!(
            crate::series_index::remote::validate_merge_input(&manifest, region_id, &wrong_scope)
                .is_err()
        );
        manifest
            .series_indexes
            .insert(input.inputs[0].file_id, input.inputs[0].clone().into());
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

        let mut new_index = base;
        new_index.region_id = region_id;
        new_index.time_range = (
            inputs.iter().map(|meta| meta.time_range.0).min().unwrap(),
            inputs.iter().map(|meta| meta.time_range.1).max().unwrap(),
        );
        new_index.num_rows = new_index.num_series;
        new_index.available_indexes.clear();
        new_index.indexes.clear();
        new_index.json_path_index_skips.clear();
        new_index.index_file_size = 0;
        new_index.partition_expr = Some(scope.clone());
        assert!(
            crate::series_index::validate_merged_series_index(
                &manifest,
                &new_index,
                None,
                &inputs,
            )
            .is_err()
        );
        new_index.partition_expr = None;
        assert!(
            crate::series_index::validate_merged_series_index(
                &manifest,
                &new_index,
                None,
                &inputs,
            )
            .is_ok()
        );

        // A partitioned manifest has to accept the scope it declares on both inputs and
        // output, otherwise valid merges of partitioned regions would be rejected.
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
        let mut partitioned_output = new_index.clone();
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
}
