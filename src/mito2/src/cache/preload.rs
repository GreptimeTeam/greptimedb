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

//! Bounded scheduling and bandwidth limiting for edit-triggered cache preloads.
//!
//! An edit that publishes files this datanode did not write itself, such as an external SST
//! import, also preloads them into the write cache. The edited files are queued in a bounded
//! per-region queue instead of starting one background task per file:
//!
//! - At most `ingested_file_preload_concurrency` logical files download at the same time.
//! - Regions are served round-robin; within a region, files with a newer maximum timestamp
//!   are served first (a newer enqueue breaks a tie).
//! - When the queue is full, the region with the most queued files gives up its oldest file
//!   (by maximum timestamp, then enqueue order); the incoming file may itself be the one
//!   dropped.
//! - Before a file downloads, it is checked against the current region version: closed
//!   regions and files removed by compaction or truncation are skipped.
//! - A configured bandwidth limit paces every read before it reaches the object store, with a
//!   shared token bucket whose reservations are handed out in enqueue order.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use common_base::readable_size::ReadableSize;
use common_runtime::JoinHandle;
use common_telemetry::{debug, error, warn};
use common_time::Timestamp;
use parquet::file::metadata::PageIndexPolicy;
use store_api::storage::RegionId;
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::cache::file_cache::{FileCache, FileCacheRef, FileType, IndexKey};
use crate::metrics::{
    EDIT_PRELOAD_DROPPED_FILES, EDIT_PRELOAD_EVICTED_FILES, EDIT_PRELOAD_QUEUED_FILES,
    EDIT_PRELOAD_RATE_LIMIT_WAIT_SECONDS, EDIT_PRELOAD_SKIPPED_FILES,
    WRITE_CACHE_INFLIGHT_DOWNLOAD,
};
use crate::region::version::Version;
use crate::region::{MitoRegion, MitoRegionRef, RegionLeaderState, RegionRoleState};
use crate::sst::file::{FileFormat, FileHandle, FileMeta, RegionFileId};
use crate::sst::location;
use crate::worker::WorkerListener;

/// Number of files an edit preloads at once when the operator sets no limit.
pub(crate) const DEFAULT_EDIT_PRELOAD_CONCURRENCY: usize = 16;

/// Upper bound on the configured preload concurrency.
///
/// The scheduler starts one worker per concurrent file, so a value far above any useful
/// download concurrency would only create idle tasks.
pub(crate) const MAX_EDIT_PRELOAD_CONCURRENCY: usize = 1024;

/// Number of queued files admitted per concurrent preload slot.
const PRELOAD_QUEUE_FACTOR: usize = 8;

/// Read size of a paced preload, which is also the smallest bandwidth bucket.
///
/// A paced download reserves one chunk of bandwidth before it reads that chunk, so keeping the
/// two equal bounds what a throttled preload pulls ahead of its share.
pub(crate) const PACED_PRELOAD_CHUNK: usize = 1024 * 1024;

/// One logical file added by an edit that passed manifest publication.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AddedPreloadFile {
    /// Physical file id stored in the manifest.
    pub(crate) physical_file_id: RegionFileId,
    /// Whether the file lives in the region's series-index map rather than its SST levels.
    pub(crate) is_series_index: bool,
}

impl AddedPreloadFile {
    /// Builds the candidate from a manifest file metadata.
    pub(crate) fn from_meta(meta: &FileMeta, from_series_indexes: bool) -> Self {
        Self {
            physical_file_id: meta.file_id(),
            is_series_index: from_series_indexes
                || matches!(meta.format, FileFormat::NarthexSeriesIndex(_)),
        }
    }
}

/// One object to fetch into the write cache.
#[derive(Debug, Clone)]
pub(crate) struct PreloadObject {
    pub(crate) index_key: IndexKey,
    pub(crate) remote_path: String,
    pub(crate) file_size: u64,
}

/// The objects that make up one logical preload job.
#[derive(Debug)]
pub(crate) enum PreloadTarget {
    /// A Parquet SST and its optional Puffin index.
    Parquet {
        data: PreloadObject,
        index: Option<PreloadObject>,
    },
    /// All parts of one Narthex logical file.
    Narthex { parts: Vec<PreloadObject> },
}

/// A logical file waiting to be preloaded.
///
/// The download target is rebuilt from the current version when the job runs, so a queued job
/// never pins an outdated Puffin index version or Narthex inventory.
pub(crate) struct PreloadJob {
    pub(crate) region_id: RegionId,
    pub(crate) physical_file_id: RegionFileId,
    pub(crate) is_series_index: bool,
    pub(crate) max_timestamp: Timestamp,
    pub(crate) listener: WorkerListener,
    /// Weak reference so a queued preload never keeps a closed region alive.
    pub(crate) region: Weak<MitoRegion>,
}

impl PreloadJob {
    fn file_key(&self) -> PreloadFileKey {
        PreloadFileKey {
            region_id: self.region_id,
            physical_file_id: self.physical_file_id,
            is_series_index: self.is_series_index,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct PreloadFileKey {
    region_id: RegionId,
    physical_file_id: RegionFileId,
    is_series_index: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct PreloadPriority {
    max_timestamp: Timestamp,
    /// Monotonic enqueue order. A later enqueue is preferred when timestamps tie, and an
    /// older enqueue is evicted first when the queue is full.
    seq: u64,
}

struct QueuedPreloadJob {
    key: PreloadPriority,
    job: PreloadJob,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EnqueueOutcome {
    Enqueued,
    Evicted,
    Dropped,
    Duplicate,
}

#[derive(Default)]
struct SchedulerState {
    regions: HashMap<RegionId, Vec<QueuedPreloadJob>>,
    round_robin: VecDeque<RegionId>,
    queued_keys: HashSet<PreloadFileKey>,
    running_keys: HashSet<PreloadFileKey>,
    queued_files: usize,
    next_seq: u64,
    stopped: bool,
}

impl SchedulerState {
    fn insert(&mut self, key: PreloadPriority, job: PreloadJob) {
        let region_id = job.region_id;
        let file_key = job.file_key();
        let queue = self.regions.entry(region_id).or_default();
        let was_empty = queue.is_empty();
        let pos = queue.partition_point(|queued| queued.key < key);
        queue.insert(pos, QueuedPreloadJob { key, job });
        if was_empty {
            self.round_robin.push_back(region_id);
        }
        self.queued_keys.insert(file_key);
        self.queued_files += 1;
    }

    /// Drops the worst queued file of one region.
    fn remove_worst(&mut self, region_id: RegionId) {
        let Some(queue) = self.regions.get_mut(&region_id) else {
            return;
        };
        if queue.is_empty() {
            self.regions.remove(&region_id);
            self.round_robin.retain(|id| *id != region_id);
            return;
        }

        let removed = queue.remove(0);
        self.queued_keys.remove(&removed.job.file_key());
        self.queued_files -= 1;
        if queue.is_empty() {
            self.regions.remove(&region_id);
            self.round_robin.retain(|id| *id != region_id);
        }
    }

    fn pop_next(&mut self) -> Option<PreloadJob> {
        while let Some(region_id) = self.round_robin.pop_front() {
            let Some(entry) = self.regions.get_mut(&region_id).and_then(|q| q.pop()) else {
                self.regions.remove(&region_id);
                continue;
            };
            let file_key = entry.job.file_key();
            self.queued_keys.remove(&file_key);
            self.running_keys.insert(file_key);
            self.queued_files -= 1;
            if self.regions.get(&region_id).is_some_and(|q| !q.is_empty()) {
                self.round_robin.push_back(region_id);
            } else {
                self.regions.remove(&region_id);
            }
            return Some(entry.job);
        }
        None
    }

    fn admit(&mut self, job: PreloadJob, capacity: usize) -> EnqueueOutcome {
        let file_key = job.file_key();
        if self.queued_keys.contains(&file_key) || self.running_keys.contains(&file_key) {
            return EnqueueOutcome::Duplicate;
        }
        if self.queued_files < capacity {
            let seq = self.next_seq;
            self.next_seq += 1;
            self.insert(
                PreloadPriority {
                    max_timestamp: job.max_timestamp,
                    seq,
                },
                job,
            );
            return EnqueueOutcome::Enqueued;
        }
        if capacity == 0 {
            return EnqueueOutcome::Dropped;
        }

        let new_region = job.region_id;
        let new_key = PreloadPriority {
            max_timestamp: job.max_timestamp,
            seq: self.next_seq,
        };
        self.next_seq += 1;

        let mut best: Option<(RegionId, usize, PreloadPriority, bool)> = None;
        for (region_id, queue) in &self.regions {
            let mut count = queue.len();
            let mut worst = queue.first().map(|q| q.key);
            let mut worst_is_new = false;
            if *region_id == new_region {
                count += 1;
                // A newer seq makes the new job worse only when its timestamp is strictly older
                // (or the region had nothing queued).
                let is_new_worst = worst.is_none_or(|worst_key| new_key < worst_key);
                if is_new_worst {
                    worst = Some(new_key);
                    worst_is_new = true;
                }
            }
            let candidate = (*region_id, count, worst.unwrap_or(new_key), worst_is_new);
            if is_better_eviction_candidate(&candidate, best.as_ref()) {
                best = Some(candidate);
            }
        }
        if !self.regions.contains_key(&new_region) {
            let candidate = (new_region, 1, new_key, true);
            if is_better_eviction_candidate(&candidate, best.as_ref()) {
                best = Some(candidate);
            }
        }

        let Some((chosen_region, _, _, worst_is_new)) = best else {
            return EnqueueOutcome::Dropped;
        };
        if worst_is_new {
            return EnqueueOutcome::Dropped;
        }

        self.remove_worst(chosen_region);
        self.insert(new_key, job);
        EnqueueOutcome::Evicted
    }

    fn clear(&mut self) -> usize {
        let cleared = self.queued_files;
        self.regions.clear();
        self.round_robin.clear();
        self.queued_keys.clear();
        self.queued_files = 0;
        cleared
    }
}

/// Releases a running file identity after its preload worker finishes or is cancelled.
struct RunningPreloadGuard {
    state: Arc<Mutex<SchedulerState>>,
    key: PreloadFileKey,
}

impl Drop for RunningPreloadGuard {
    fn drop(&mut self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.running_keys.remove(&self.key);
    }
}

/// Chooses the region that gives up a file when the queue is full: the region with the most
/// queued files (including the incoming file), then the one with the worst queued file, then
/// the lowest region id for a deterministic tie break.
fn is_better_eviction_candidate(
    candidate: &(RegionId, usize, PreloadPriority, bool),
    current: Option<&(RegionId, usize, PreloadPriority, bool)>,
) -> bool {
    let Some(current) = current else {
        return true;
    };
    candidate.1 > current.1
        || (candidate.1 == current.1 && candidate.2 < current.2)
        || (candidate.1 == current.1
            && candidate.2 == current.2
            && candidate.0.as_u64() < current.0.as_u64())
}

/// Bounded scheduler shared by all region workers of one write cache.
pub(crate) struct EditPreloadScheduler {
    state: Arc<Mutex<SchedulerState>>,
    notify: Arc<Notify>,
    cancel: CancellationToken,
    max_queued: usize,
    file_cache: FileCacheRef,
    workers: Mutex<Vec<JoinHandle<()>>>,
}

impl EditPreloadScheduler {
    /// Creates a scheduler, or `None` when `concurrency` is zero (edit preloads disabled).
    pub(crate) fn new(
        concurrency: usize,
        bandwidth: ReadableSize,
        file_cache: FileCacheRef,
    ) -> Option<Self> {
        if concurrency == 0 {
            return None;
        }
        Some(Self::start(
            concurrency.min(MAX_EDIT_PRELOAD_CONCURRENCY),
            bandwidth,
            file_cache,
        ))
    }

    fn start(concurrency: usize, bandwidth: ReadableSize, file_cache: FileCacheRef) -> Self {
        let bandwidth = ByteBucket::new(bandwidth).map(Arc::new);
        let state = Arc::new(Mutex::new(SchedulerState::default()));
        let notify = Arc::new(Notify::new());
        let cancel = CancellationToken::new();
        let max_queued = concurrency.saturating_mul(PRELOAD_QUEUE_FACTOR);
        let mut workers = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let state = state.clone();
            let notify = notify.clone();
            let cancel = cancel.clone();
            let file_cache = file_cache.clone();
            let bandwidth = bandwidth.clone();
            workers.push(common_runtime::spawn_global(async move {
                run_preload_worker(state, notify, cancel, file_cache, bandwidth).await;
            }));
        }
        Self {
            state,
            notify,
            cancel,
            max_queued,
            file_cache,
            workers: Mutex::new(workers),
        }
    }

    fn update_queued_gauge(before: usize, after: usize) {
        if after > before {
            EDIT_PRELOAD_QUEUED_FILES.add((after - before) as i64);
        } else if before > after {
            EDIT_PRELOAD_QUEUED_FILES.sub((before - after) as i64);
        }
    }

    /// Queues a file for preload, applying the queue capacity and eviction policy.
    pub(crate) fn enqueue(&self, job: PreloadJob) -> EnqueueOutcome {
        let outcome = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.stopped {
                EnqueueOutcome::Dropped
            } else {
                let before = state.queued_files;
                let outcome = state.admit(job, self.max_queued);
                Self::update_queued_gauge(before, state.queued_files);
                outcome
            }
        };

        match outcome {
            EnqueueOutcome::Enqueued | EnqueueOutcome::Evicted => {
                if outcome == EnqueueOutcome::Evicted {
                    EDIT_PRELOAD_EVICTED_FILES.inc();
                }
                // Wake every idle worker: a stored single permit could leave other workers
                // waiting when a batch of files is enqueued before any worker runs.
                self.notify.notify_waiters();
            }
            EnqueueOutcome::Dropped => EDIT_PRELOAD_DROPPED_FILES.inc(),
            EnqueueOutcome::Duplicate => {
                EDIT_PRELOAD_SKIPPED_FILES
                    .with_label_values(&["duplicate"])
                    .inc();
            }
        }
        outcome
    }

    /// Stops the workers and drops every queued preload.
    pub(crate) fn stop(&self) {
        let cleared = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.stopped = true;
            let cleared = state.clear();
            if cleared > 0 {
                EDIT_PRELOAD_QUEUED_FILES.sub(cleared as i64);
            }
            cleared
        };
        self.cancel.cancel();
        if cleared > 0 {
            EDIT_PRELOAD_DROPPED_FILES.inc_by(cleared as u64);
        }
        self.notify.notify_waiters();
    }

    /// Stops the workers and waits for in-flight preloads to observe cancellation.
    pub(crate) async fn stop_and_wait(&self) {
        self.stop();
        let workers = {
            let mut workers = self
                .workers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            std::mem::take(&mut *workers)
        };
        for worker in workers {
            let _ = worker.await;
        }
    }
}

impl Drop for EditPreloadScheduler {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn run_preload_worker(
    state: Arc<Mutex<SchedulerState>>,
    notify: Arc<Notify>,
    cancel: CancellationToken,
    file_cache: FileCacheRef,
    bandwidth: Option<Arc<ByteBucket>>,
) {
    while let Some((job, running)) = next_preload_job(&state, &notify, &cancel).await {
        execute_preload_job(&file_cache, bandwidth.clone(), cancel.clone(), job).await;
        drop(running);
    }
}

async fn next_preload_job(
    state: &Arc<Mutex<SchedulerState>>,
    notify: &Arc<Notify>,
    cancel: &CancellationToken,
) -> Option<(PreloadJob, RunningPreloadGuard)> {
    loop {
        if cancel.is_cancelled() {
            return None;
        }

        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        {
            let mut scheduler = state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if scheduler.stopped {
                return None;
            }
            if let Some(job) = scheduler.pop_next() {
                EDIT_PRELOAD_QUEUED_FILES.sub(1);
                let key = job.file_key();
                return Some((
                    job,
                    RunningPreloadGuard {
                        state: Arc::clone(state),
                        key,
                    },
                ));
            }
        }

        tokio::select! {
            _ = cancel.cancelled() => return None,
            _ = &mut notified => {}
        }
    }
}

/// Queues the files added by a published edit. Must run after the edit is installed in the
/// region version so jobs observe exactly what the manifest published.
pub(crate) fn schedule_edit_preloads(
    region: &MitoRegionRef,
    scheduler: &EditPreloadScheduler,
    listener: &WorkerListener,
    added: &[AddedPreloadFile],
) {
    let version = region.version();
    let file_cache = scheduler.file_cache.as_ref();
    for added in added {
        let Some(handle) = visible_handle(
            version.as_ref(),
            added.physical_file_id,
            added.is_series_index,
        ) else {
            record_skipped("not_visible");
            continue;
        };
        let meta = handle.meta_ref();
        let target = build_preload_target(region, meta);
        match plan_preload(file_cache, target) {
            PreloadPlan::Download(_) => {}
            PreloadPlan::Cached => {
                record_skipped("cached");
                continue;
            }
            PreloadPlan::Oversized => {
                record_skipped("oversized");
                continue;
            }
        }

        scheduler.enqueue(PreloadJob {
            region_id: region.region_id,
            physical_file_id: added.physical_file_id,
            is_series_index: added.is_series_index,
            max_timestamp: meta.time_range.1,
            listener: listener.clone(),
            region: Arc::downgrade(region),
        });
    }
}

fn build_preload_target(region: &MitoRegion, meta: &FileMeta) -> PreloadTarget {
    let layer = &region.access_layer;
    match &meta.format {
        FileFormat::Parquet => {
            let data = PreloadObject {
                index_key: IndexKey::new(meta.region_id, meta.file_id, FileType::Parquet),
                remote_path: location::sst_file_path(
                    layer.table_dir(),
                    meta.file_id(),
                    layer.path_type(),
                ),
                file_size: meta.file_size,
            };
            let index = meta.has_downloadable_index().then(|| {
                let index_id = meta.index_id();
                PreloadObject {
                    index_key: IndexKey::new(
                        index_id.region_id(),
                        index_id.file_id(),
                        FileType::Puffin(meta.index_version),
                    ),
                    remote_path: location::index_file_path(
                        layer.table_dir(),
                        index_id,
                        layer.path_type(),
                    ),
                    file_size: meta.index_file_size(),
                }
            });
            PreloadTarget::Parquet { data, index }
        }
        FileFormat::NarthexSamples(_) | FileFormat::NarthexSeriesIndex(_) => {
            let region_dir = layer.build_region_dir(meta.region_id);
            let parts = IndexKey::narthex_objects(meta, &region_dir)
                .into_iter()
                .map(|(index_key, remote_path, file_size)| PreloadObject {
                    index_key,
                    remote_path,
                    file_size,
                })
                .collect();
            PreloadTarget::Narthex { parts }
        }
    }
}

enum PreloadPlan {
    Download(PreloadTarget),
    Cached,
    Oversized,
}

/// Filters work that is already cached or cannot fit the cache before it can evict another
/// queued file. Execution runs the same check again in case cache state changed while queued.
fn plan_preload(file_cache: &FileCache, target: PreloadTarget) -> PreloadPlan {
    match target {
        PreloadTarget::Parquet { data, index } => {
            if !file_cache.can_retain(data.index_key, data.file_size) {
                return PreloadPlan::Oversized;
            }
            let index = match index {
                Some(index) if file_cache.can_retain(index.index_key, index.file_size) => {
                    Some(index)
                }
                Some(index) => {
                    debug!(
                        "Skip oversized puffin preload, region: {}, key: {:?}",
                        data.index_key.region_id, index.index_key
                    );
                    None
                }
                None => None,
            };
            let all_cached = file_cache.contains_key(&data.index_key)
                && index
                    .as_ref()
                    .is_none_or(|index| file_cache.contains_key(&index.index_key));
            if all_cached {
                PreloadPlan::Cached
            } else {
                PreloadPlan::Download(PreloadTarget::Parquet { data, index })
            }
        }
        PreloadTarget::Narthex { parts } => {
            if parts
                .iter()
                .any(|part| !file_cache.can_retain(part.index_key, part.file_size))
            {
                return PreloadPlan::Oversized;
            }
            if parts
                .iter()
                .all(|part| file_cache.contains_key(&part.index_key))
            {
                PreloadPlan::Cached
            } else {
                PreloadPlan::Download(PreloadTarget::Narthex { parts })
            }
        }
    }
}

/// Finds the handle for a published file in the given version, matching its physical owner.
fn visible_handle(
    version: &Version,
    physical_file_id: RegionFileId,
    is_series_index: bool,
) -> Option<FileHandle> {
    let file_id = physical_file_id.file_id();
    if is_series_index {
        version
            .ssts
            .series_indexes()
            .get(&file_id)
            .filter(|handle| handle.file_id() == physical_file_id && !handle.is_deleted())
            .cloned()
    } else {
        version
            .ssts
            .levels()
            .iter()
            .filter_map(|level| level.files.get(&file_id))
            .find(|handle| handle.file_id() == physical_file_id && !handle.is_deleted())
            .cloned()
    }
}

fn region_accepts_preload(region: &MitoRegion) -> bool {
    !region.manifest_ctx.is_stopped()
        && matches!(
            region.state(),
            RegionRoleState::Leader(
                RegionLeaderState::Writable
                    | RegionLeaderState::Editing
                    | RegionLeaderState::Altering
                    | RegionLeaderState::Staging
                    | RegionLeaderState::EnteringStaging
                    | RegionLeaderState::EndingStaging
            )
        )
}

async fn execute_preload_job(
    file_cache: &FileCacheRef,
    bandwidth: Option<Arc<ByteBucket>>,
    cancel: CancellationToken,
    job: PreloadJob,
) {
    let PreloadJob {
        physical_file_id,
        is_series_index,
        listener,
        region,
        ..
    } = job;

    let Some(region) = region.upgrade() else {
        record_skipped("region_closed");
        return;
    };
    if !region_accepts_preload(&region) {
        record_skipped("region_closed");
        return;
    }
    // Keep only the target file handle alive while downloading. Holding the full Version
    // would pin flushed memtables and unrelated retired SSTs for the whole transfer. Rebuild
    // the target from this handle so an updated Puffin version or Narthex inventory is used.
    let region_cancel = region.manifest_ctx.stopped.clone();
    let (handle, target) = {
        let version = region.version();
        let Some(handle) = visible_handle(version.as_ref(), physical_file_id, is_series_index)
        else {
            record_skipped("file_removed");
            return;
        };
        let target = build_preload_target(&region, handle.meta_ref());
        (handle, target)
    };
    let object_store = region.access_layer.object_store().clone();
    drop(region);
    let _pin = handle;

    let permit = EditPreloadPermit {
        bandwidth,
        scheduler_cancel: Some(cancel),
        region_cancel: Some(region_cancel),
    };
    if permit.is_cancelled() {
        return;
    }
    let target = match plan_preload(file_cache.as_ref(), target) {
        PreloadPlan::Download(target) => target,
        PreloadPlan::Cached => {
            record_skipped("cached");
            return;
        }
        PreloadPlan::Oversized => {
            record_skipped("oversized");
            return;
        }
    };

    match target {
        PreloadTarget::Parquet { data, index } => {
            let _inflight = InflightDownloadGuard::new();
            let parquet_result = file_cache
                .download_if_absent_paced(
                    data.index_key,
                    &data.remote_path,
                    &object_store,
                    data.file_size,
                    &permit,
                )
                .await;
            if permit.is_cancelled() {
                return;
            }
            let parquet_downloaded = matches!(parquet_result, Ok(true));
            if parquet_downloaded {
                let mut cache_metrics = Default::default();
                let _ = file_cache
                    .get_parquet_meta_data(
                        data.index_key,
                        &mut cache_metrics,
                        PageIndexPolicy::Optional,
                    )
                    .await;
            }
            if permit.is_cancelled() {
                return;
            }
            if let Some(index) = index {
                let index_result = file_cache
                    .download_if_absent_paced(
                        index.index_key,
                        &index.remote_path,
                        &object_store,
                        index.file_size,
                        &permit,
                    )
                    .await;
                if permit.is_cancelled() {
                    return;
                }
                if let Err(err) = index_result {
                    error!(
                        err;
                        "Failed to download puffin file, region_id: {}, index_key: {:?}, remote_path: {}",
                        data.index_key.region_id, index.index_key, index.remote_path
                    );
                }
            }
            if parquet_downloaded {
                listener.on_file_cache_filled(physical_file_id.file_id());
            }
        }
        PreloadTarget::Narthex { parts } => {
            let _inflight = InflightDownloadGuard::new();
            let mut downloaded = false;
            let mut failed = false;
            for part in &parts {
                if permit.is_cancelled() {
                    return;
                }
                if file_cache.contains_key(&part.index_key) {
                    continue;
                }
                match file_cache
                    .download_if_absent_paced(
                        part.index_key,
                        &part.remote_path,
                        &object_store,
                        part.file_size,
                        &permit,
                    )
                    .await
                {
                    Ok(new) => downloaded |= new,
                    Err(error) => {
                        if permit.is_cancelled() {
                            return;
                        }
                        warn!(error; "Failed to preload Narthex object {}", part.remote_path);
                        failed = true;
                        break;
                    }
                }
            }
            if !permit.is_cancelled()
                && !failed
                && downloaded
                && parts
                    .iter()
                    .all(|part| file_cache.contains_key(&part.index_key))
            {
                listener.on_file_cache_filled(physical_file_id.file_id());
            }
        }
    }
}

fn record_skipped(reason: &'static str) {
    EDIT_PRELOAD_SKIPPED_FILES
        .with_label_values(&[reason])
        .inc();
}

struct InflightDownloadGuard;

impl InflightDownloadGuard {
    fn new() -> Self {
        WRITE_CACHE_INFLIGHT_DOWNLOAD.add(1);
        Self
    }
}

impl Drop for InflightDownloadGuard {
    fn drop(&mut self) {
        WRITE_CACHE_INFLIGHT_DOWNLOAD.sub(1);
    }
}

/// A permit to read from the preload bandwidth bucket.
///
/// Concurrency is bounded by the scheduler's worker pool; this permit paces reads, refunds
/// bandwidth a read reserved but did not use, and carries the scheduler and Region cancellation
/// signals for in-flight transfers.
#[derive(Debug, Clone)]
pub(crate) struct EditPreloadPermit {
    bandwidth: Option<Arc<ByteBucket>>,
    scheduler_cancel: Option<CancellationToken>,
    region_cancel: Option<CancellationToken>,
}

impl EditPreloadPermit {
    /// Whether reads under this permit are charged to a byte rate.
    pub(crate) fn is_paced(&self) -> bool {
        self.bandwidth.is_some()
    }

    /// Whether the scheduler or hosting Region has cancelled this preload.
    pub(crate) fn is_cancelled(&self) -> bool {
        self.scheduler_cancel
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
            || self
                .region_cancel
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }

    /// Completes when either the scheduler or hosting Region cancels this preload.
    pub(crate) async fn cancelled(&self) {
        match (&self.scheduler_cancel, &self.region_cancel) {
            (Some(scheduler), Some(region)) => {
                tokio::select! {
                    _ = scheduler.cancelled() => {}
                    _ = region.cancelled() => {}
                }
            }
            (Some(scheduler), None) => scheduler.cancelled().await,
            (None, Some(region)) => region.cancelled().await,
            (None, None) => std::future::pending().await,
        }
    }

    /// Reserves `bytes` of preload bandwidth, waiting until the bucket holds them.
    ///
    /// A caller reserves before it reads, so the transfer itself waits for its share instead of
    /// only the local write waiting afterwards. OpenDAL retries inside one read are not charged
    /// separately; the limit prices the bytes the preload asks the object store for.
    pub(crate) async fn pace(&self, bytes: u64) {
        if let Some(bucket) = &self.bandwidth {
            let waited = bucket.acquire(bytes).await;
            if !waited.is_zero() {
                EDIT_PRELOAD_RATE_LIMIT_WAIT_SECONDS.observe(waited.as_secs_f64());
            }
        }
    }

    /// Hands back bandwidth a read reserved but did not use.
    pub(crate) async fn refund(&self, bytes: u64) {
        if let Some(bucket) = &self.bandwidth {
            bucket.refund(bytes).await;
        }
    }

    /// Builds an unthrottled permit for tests.
    #[cfg(test)]
    pub(crate) fn unthrottled_for_test() -> Self {
        Self {
            bandwidth: None,
            scheduler_cancel: None,
            region_cancel: None,
        }
    }

    /// Builds a paced permit for tests.
    #[cfg(test)]
    pub(crate) fn paced_for_test(bandwidth: ReadableSize) -> Self {
        Self {
            bandwidth: ByteBucket::new(bandwidth).map(Arc::new),
            scheduler_cancel: None,
            region_cancel: None,
        }
    }
}

/// A token bucket denominated in bytes with reserve-before-wait semantics.
///
/// Every request deducts its bytes under the lock. A request that drives the balance negative
/// sleeps for the time that balance needs to refill, so later requests reserve behind it
/// instead of racing for the refilled tokens. This avoids the thundering herd and keeps a large
/// read from being starved by a stream of small reads.
#[derive(Debug)]
struct ByteBucket {
    /// Bytes the bucket refills per second.
    rate: f64,
    /// Most bytes the bucket can hold, and the largest single reservation.
    burst: f64,
    state: Mutex<BucketState>,
}

#[derive(Debug)]
struct BucketState {
    /// Bytes available to spend; negative while reservations are queued ahead.
    tokens: f64,
    /// When the tokens were last refilled.
    last: Instant,
}

impl ByteBucket {
    fn new(bandwidth: ReadableSize) -> Option<Self> {
        let rate = bandwidth.as_bytes();
        if rate == 0 {
            return None;
        }

        let burst = rate.max(PACED_PRELOAD_CHUNK as u64);
        Some(Self {
            rate: rate as f64,
            burst: burst as f64,
            state: Mutex::new(BucketState {
                tokens: burst as f64,
                last: Instant::now(),
            }),
        })
    }

    async fn acquire(&self, bytes: u64) -> Duration {
        let bytes = (bytes as f64).min(self.burst);
        let wait = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.refill(&mut state);
            state.tokens -= bytes;
            if state.tokens >= 0.0 {
                return Duration::ZERO;
            }
            Duration::from_secs_f64(-state.tokens / self.rate)
        };

        // Refund the reservation if this task is cancelled before the wait completes.
        let mut reservation = Reservation {
            bucket: self,
            bytes,
            armed: true,
        };
        tokio::time::sleep(wait).await;
        reservation.armed = false;
        wait
    }

    async fn refund(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.credit(bytes as f64);
    }

    fn credit(&self, bytes: f64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.refill(&mut state);
        state.tokens = (state.tokens + bytes).min(self.burst);
    }

    fn refill(&self, state: &mut BucketState) {
        let now = Instant::now();
        let earned = now.duration_since(state.last).as_secs_f64() * self.rate;
        state.last = now;
        state.tokens = (state.tokens + earned).min(self.burst);
    }
}

struct Reservation<'a> {
    bucket: &'a ByteBucket,
    bytes: f64,
    armed: bool,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.bucket.credit(self.bytes);
        }
    }
}

#[cfg(test)]
mod tests {
    use common_time::Timestamp;
    use store_api::storage::FileId;

    use super::*;

    fn test_job(region: RegionId, max_ts_millis: i64, file_byte: u8) -> PreloadJob {
        PreloadJob {
            region_id: region,
            physical_file_id: RegionFileId::new(region, FileId::from_bytes([file_byte; 16])),
            is_series_index: false,
            max_timestamp: Timestamp::new_millisecond(max_ts_millis),
            listener: WorkerListener::default(),
            region: Weak::new(),
        }
    }

    fn queued_ids(state: &SchedulerState) -> Vec<u8> {
        let mut ids = Vec::new();
        for queue in state.regions.values() {
            for queued in queue {
                ids.push(queued.job.physical_file_id.file_id().as_bytes()[0]);
            }
        }
        ids.sort_unstable();
        ids
    }

    #[test]
    fn test_zero_concurrency_disables_preloads() {
        let cache = std::sync::Arc::new(crate::cache::file_cache::FileCache::new(
            object_store::ObjectStore::new(object_store::services::Memory::default()).unwrap(),
            ReadableSize::mb(1),
            None,
            None,
            false,
        ));
        assert!(EditPreloadScheduler::new(0, ReadableSize::mb(0), cache).is_none());
    }

    #[test]
    fn test_queue_capacity_follows_concurrency() {
        let cache = std::sync::Arc::new(crate::cache::file_cache::FileCache::new(
            object_store::ObjectStore::new(object_store::services::Memory::default()).unwrap(),
            ReadableSize::mb(1),
            None,
            None,
            false,
        ));
        let scheduler = EditPreloadScheduler::new(2, ReadableSize::mb(0), cache).unwrap();
        assert_eq!(2 * PRELOAD_QUEUE_FACTOR, scheduler.max_queued);
        scheduler.stop();
    }

    #[test]
    fn test_only_a_bandwidth_limit_paces_reads() {
        assert!(!EditPreloadPermit::unthrottled_for_test().is_paced());
        assert!(EditPreloadPermit::paced_for_test(ReadableSize::mb(1)).is_paced());
    }

    #[test]
    fn test_scheduler_round_robins_regions_and_orders_newest_first() {
        let a = RegionId::new(1, 1);
        let b = RegionId::new(1, 2);
        let mut state = SchedulerState::default();

        assert_eq!(
            EnqueueOutcome::Enqueued,
            state.admit(test_job(a, 100, 1), 10)
        );
        assert_eq!(
            EnqueueOutcome::Enqueued,
            state.admit(test_job(a, 200, 2), 10)
        );
        // Same max timestamp: the newer enqueue is dispatched first.
        assert_eq!(
            EnqueueOutcome::Enqueued,
            state.admit(test_job(a, 200, 3), 10)
        );
        assert_eq!(
            EnqueueOutcome::Enqueued,
            state.admit(test_job(b, 50, 4), 10)
        );

        let order: Vec<_> = std::iter::from_fn(|| state.pop_next())
            .map(|job| job.physical_file_id.file_id().as_bytes()[0])
            .collect();
        assert_eq!(vec![3, 4, 2, 1], order);
        assert_eq!(0, state.queued_files);
    }

    #[test]
    fn test_scheduler_evicts_from_the_most_occupied_region() {
        let a = RegionId::new(1, 1);
        let b = RegionId::new(1, 2);
        let c = RegionId::new(1, 3);
        let mut state = SchedulerState::default();

        // Fill a 3-file queue with A(100, 200) and B(50).
        state.admit(test_job(a, 100, 1), 3);
        state.admit(test_job(a, 200, 2), 3);
        state.admit(test_job(b, 50, 3), 3);

        // The incoming old A file is the worst candidate and is dropped.
        assert_eq!(EnqueueOutcome::Dropped, state.admit(test_job(a, 10, 4), 3));
        assert_eq!(vec![1, 2, 3], queued_ids(&state));

        // A newer A file evicts A's oldest file.
        assert_eq!(EnqueueOutcome::Evicted, state.admit(test_job(a, 250, 5), 3));
        assert_eq!(vec![2, 3, 5], queued_ids(&state));

        // A new region evicts from A, the region with the most queued files.
        assert_eq!(EnqueueOutcome::Evicted, state.admit(test_job(c, 60, 6), 3));
        assert_eq!(vec![3, 5, 6], queued_ids(&state));

        // B now has the most queued files (2); an older B file is dropped instead of evicting.
        assert_eq!(EnqueueOutcome::Dropped, state.admit(test_job(b, 40, 7), 3));
        assert_eq!(vec![3, 5, 6], queued_ids(&state));
    }

    #[test]
    fn test_scheduler_deduplicates_queued_files() {
        let a = RegionId::new(1, 1);
        let mut state = SchedulerState::default();
        state.admit(test_job(a, 100, 1), 4);
        assert_eq!(
            EnqueueOutcome::Duplicate,
            state.admit(test_job(a, 100, 1), 4)
        );
        assert_eq!(1, state.queued_files);
    }

    #[tokio::test(start_paused = true)]
    async fn test_paced_reads_follow_the_bandwidth() {
        // One MiB per second with a one MiB bucket: the first MiB is free and each later MiB
        // costs a second.
        let start = Instant::now();
        let permit = EditPreloadPermit::paced_for_test(ReadableSize::mb(1));
        for _ in 0..4 {
            permit.pace(PACED_PRELOAD_CHUNK as u64).await;
        }

        assert!(start.elapsed() >= Duration::from_secs(3));
    }

    #[tokio::test(start_paused = true)]
    async fn test_unlimited_bandwidth_does_not_wait() {
        let start = Instant::now();
        let permit = EditPreloadPermit::unthrottled_for_test();
        for _ in 0..64 {
            permit.pace(PACED_PRELOAD_CHUNK as u64).await;
        }

        assert_eq!(Duration::ZERO, start.elapsed());
    }

    #[tokio::test(start_paused = true)]
    async fn test_refunded_bandwidth_is_spent_again() {
        let start = Instant::now();
        let permit = EditPreloadPermit::paced_for_test(ReadableSize::mb(1));
        // Spends the whole bucket, then a short read hands the reservation back.
        permit.pace(PACED_PRELOAD_CHUNK as u64).await;
        permit.refund(PACED_PRELOAD_CHUNK as u64).await;
        permit.pace(PACED_PRELOAD_CHUNK as u64).await;

        assert_eq!(Duration::ZERO, start.elapsed());
    }

    #[tokio::test(start_paused = true)]
    async fn test_large_read_is_not_starved_by_small_reads() {
        let bucket = Arc::new(ByteBucket::new(ReadableSize::mb(1)).unwrap());
        let start = Instant::now();
        // Consume the burst so the next reads queue in time.
        bucket.acquire(PACED_PRELOAD_CHUNK as u64).await;

        let big_bucket = bucket.clone();
        let big = tokio::spawn(async move {
            big_bucket.acquire(PACED_PRELOAD_CHUNK as u64).await;
            Instant::now()
        });
        // Let the big read reserve its bandwidth before the small reads arrive.
        tokio::task::yield_now().await;

        let small_bucket = bucket.clone();
        let small = tokio::spawn(async move {
            let mut finished = Vec::new();
            for _ in 0..4 {
                tokio::time::sleep(Duration::from_millis(250)).await;
                small_bucket.acquire(256 * 1024).await;
                finished.push(Instant::now());
            }
            finished
        });

        let big_finished = big.await.unwrap();
        let small_finished = small.await.unwrap();
        // The big read finishes about when its reservation matures, not after the small reads.
        assert!(big_finished.duration_since(start) <= Duration::from_millis(1_100));
        assert!(small_finished[0] > big_finished);
    }

    #[test]
    fn test_visible_handle_rejects_removed_file() {
        use crate::test_util::version_util::{VersionControlBuilder, apply_edit};

        let mut builder = VersionControlBuilder::new();
        let purger = builder.file_purger();
        builder.push_l0_file(0, 1_000);
        let version_control = builder.build();
        let version = version_control.current().version;
        let handle = version.ssts.levels()[0].files.values().next().unwrap();
        let physical = handle.file_id();
        assert!(visible_handle(version.as_ref(), physical, false).is_some());

        apply_edit(&version_control, &[], &[handle.meta_ref().clone()], purger);
        let version = version_control.current().version;
        assert!(visible_handle(version.as_ref(), physical, false).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn test_shared_bucket_serializes_large_reads() {
        let bucket = Arc::new(ByteBucket::new(ReadableSize::mb(1)).unwrap());
        // Consume the burst so both reads wait for refilled tokens.
        bucket.acquire(PACED_PRELOAD_CHUNK as u64).await;
        let start = Instant::now();

        let first_bucket = bucket.clone();
        let first = tokio::spawn(async move {
            first_bucket.acquire(512 * 1024).await;
            Instant::now()
        });
        tokio::task::yield_now().await;
        let second_bucket = bucket.clone();
        let second = tokio::spawn(async move {
            second_bucket.acquire(512 * 1024).await;
            Instant::now()
        });

        let first_done = first.await.unwrap();
        let second_done = second.await.unwrap();
        assert!(first_done.duration_since(start) >= Duration::from_millis(500));
        assert!(second_done > first_done);
    }

    #[tokio::test(start_paused = true)]
    async fn test_cancelled_reservation_is_refunded() {
        let bucket = Arc::new(ByteBucket::new(ReadableSize::mb(1)).unwrap());
        // Consume the burst.
        bucket.acquire(PACED_PRELOAD_CHUNK as u64).await;

        // Poll once so the reservation is recorded before dropping the future.
        let mut waiting = Box::pin(bucket.acquire(PACED_PRELOAD_CHUNK as u64));
        assert!(futures::poll!(&mut waiting).is_pending());
        drop(waiting);

        // The cancelled reservation was refunded, so the next read waits one refill cycle
        // instead of two.
        let start = Instant::now();
        bucket.acquire(PACED_PRELOAD_CHUNK as u64).await;
        assert!(start.elapsed() <= Duration::from_millis(1_100));
    }
}
