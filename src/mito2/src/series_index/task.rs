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

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use common_meta::key::SchemaMetadataManagerRef;
use common_telemetry::{info, warn};
use itertools::Itertools;
use snafu::ensure;
use store_api::storage::{FileId, RegionId};
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::error::{InvalidRequestSnafu, RegionBusySnafu, Result, WorkerStoppedSnafu};
use crate::metrics::{SERIES_INDEX_BUILD_ELAPSED, SERIES_INDEX_FAILURES_TOTAL};
use crate::region::{MitoRegion, MitoRegionRef, RegionLeaderState, RegionMapRef, RegionRoleState};
use crate::request::{
    BackgroundNotify, RegionEditOutcome, RegionEditResult, Waiters, WorkerRequest,
    WorkerRequestWithTime,
};
use crate::series_index::is_sparse_metric_metadata;

use crate::sst::file::{FileHandle, WindowSequence};
use crate::time_provider::TimeProviderRef;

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

/// Shared lifecycle state and command sender for a worker's series-index task.
#[derive(Debug)]
pub(crate) struct SeriesIndexTaskState {
    worker_id: u32,
    running: AtomicBool,
    sender: Sender<SeriesIndexCommand>,
    pending: Mutex<HashSet<RegionId>>,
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

    #[cfg(test)]
    pub(crate) fn has_pending_wake(&self, region_id: RegionId) -> bool {
        self.pending.lock().unwrap().contains(&region_id)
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
            // A full queue already wakes the task, which checks the running flag.
            let _ = self.sender.try_send(SeriesIndexCommand::Stop);
        }
    }
}

/// Starts Narthex series maintenance on the compaction runtime.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_series_index_tasks(
    worker_id: u32,
    write_cache: Option<crate::cache::write_cache::WriteCacheRef>,
    schema_manager: SchemaMetadataManagerRef,
    regions: RegionMapRef,
    state: Arc<SeriesIndexTaskState>,
    receiver: Receiver<SeriesIndexCommand>,
    bucket_width: Duration,
    min_files: usize,
    grace_period: Duration,
    interval: Duration,
    time_provider: TimeProviderRef,
) -> JoinHandle<()> {
    common_runtime::spawn_compact(async move {
        SeriesIndexTask {
            write_cache,
            schema_manager,
            worker_id,
            regions,
            bucket_width,
            min_files: min_files.max(1),
            failed_merge: HashMap::new(),
            last_build_window: HashMap::new(),
            state,
            receiver,
            grace_period,
            interval,
            time_provider,
        }
        .run()
        .await;
    })
}

/// Periodic series-index maintenance for one region worker.
struct SeriesIndexTask {
    write_cache: Option<crate::cache::write_cache::WriteCacheRef>,
    schema_manager: SchemaMetadataManagerRef,
    regions: RegionMapRef,
    bucket_width: Duration,
    min_files: usize,
    /// Resume after a failed merge write on the next pass. Holds no reader pins.
    failed_merge: HashMap<RegionId, MergeRank>,
    /// The last attempted automatic build for each region instance.
    last_build_window: HashMap<RegionId, (Weak<MitoRegion>, i64)>,
    worker_id: u32,
    state: Arc<SeriesIndexTaskState>,
    receiver: Receiver<SeriesIndexCommand>,
    grace_period: Duration,
    interval: Duration,
    time_provider: TimeProviderRef,
}

const MERGE_FAN_IN: usize = 4;

/// Default selection order across sequence-adjacent groups.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct MergeRank {
    total_bytes: u128,
    window_start: i64,
    file_ids: [FileId; MERGE_FAN_IN],
}

struct IndexMerge {
    rank: MergeRank,
    inputs: [FileHandle; MERGE_FAN_IN],
    window: WindowSequence,
    expected_watermark: u64,
}

/// Select the cheapest balanced run across all persisted windows.
fn pick_index_merge<'a>(
    files: impl Iterator<Item = &'a FileHandle>,
    after: Option<MergeRank>,
) -> Option<IndexMerge> {
    // A permanently unreadable group must not monopolize every pass. Visit
    // later eligible groups first, then wrap around so repaired inputs retry.
    let priority = |rank: MergeRank| (after.is_some_and(|last| rank <= last), rank);
    let mut windows = HashMap::new();
    for file in files {
        if let Some(window) = file.meta_ref().series_window() {
            windows
                .entry((window.start, window.end))
                .or_insert_with(Vec::new)
                .push((file, window.max_sequence));
        }
    }
    let mut best: Option<IndexMerge> = None;
    for ((start, end), mut files) in windows {
        let expected_watermark = files.iter().map(|(_, seq)| *seq).max().unwrap_or_default();
        files.sort_unstable_by_key(|(f, seq)| (*seq, f.meta_ref().file_id));
        for group in files.windows(MERGE_FAN_IN) {
            let total = group
                .iter()
                .map(|(f, _)| u128::from(f.meta_ref().file_size))
                .sum();
            let largest = group
                .iter()
                .map(|(f, _)| f.meta_ref().file_size)
                .max()
                .unwrap_or_default();
            if !crate::compaction::bytes_balanced(largest.into(), total) {
                continue;
            }
            let rank = MergeRank {
                total_bytes: total,
                window_start: start,
                file_ids: std::array::from_fn(|i| group[i].0.meta_ref().file_id),
            };
            if best
                .as_ref()
                .is_none_or(|previous| priority(rank) < priority(previous.rank))
            {
                best = Some(IndexMerge {
                    rank,
                    inputs: std::array::from_fn(|i| group[i].0.clone()),
                    window: WindowSequence {
                        start,
                        end,
                        max_sequence: group[MERGE_FAN_IN - 1].1,
                    },
                    expected_watermark,
                });
            }
        }
    }
    best
}

impl SeriesIndexTask {
    /// Runs periodic maintenance until the worker stops.
    async fn run(mut self) {
        let worker_id = self.worker_id;
        info!("Start series-index background task, worker: {worker_id}");
        let interval = self.time_provider.wait_duration(self.interval);
        let mut fallback = Instant::now() + interval;
        while self.state.is_running() {
            let pending = self.state.take_pending();
            if Instant::now() >= fallback {
                self.maintain_all().await;
                fallback = Instant::now() + interval;
            } else {
                for id in pending {
                    if let Some(region) = self.regions.get_region(id) {
                        self.maintain_region(region).await;
                    }
                }
            }
            if !self.state.is_running() {
                break;
            }
            // Give a queued command a turn between maintenance batches.
            let command = tokio::select! {
                biased;
                command = self.receiver.recv() => command,
                _ = tokio::time::sleep_until(fallback) => continue,
            };
            match command {
                None | Some(SeriesIndexCommand::Stop) => break,
                Some(SeriesIndexCommand::Wake) => {}
                Some(SeriesIndexCommand::Reconcile { region, sender }) => {
                    let result = self.reconcile_manual(region).await;
                    let _ = sender.send(result);
                }
            }
        }
        self.state.stop();
        self.receiver.close();
        while let Some(command) = self.receiver.recv().await {
            if let SeriesIndexCommand::Reconcile { sender, .. } = command {
                let _ = sender.send(WorkerStoppedSnafu { id: worker_id }.fail());
            }
        }
        info!("Stop series-index background task, worker: {worker_id}");
    }

    /// A manual request must still refer to the same writable region instance.
    fn validate_manual_region(&self, region: &MitoRegionRef) -> Result<()> {
        ensure!(
            self.state.is_running(),
            WorkerStoppedSnafu { id: self.worker_id }
        );
        let current = self.regions.writable_non_staging_region(region.region_id)?;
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

    async fn reconcile_manual(&mut self, region: MitoRegionRef) -> Result<()> {
        self.validate_manual_region(&region)?;
        let result = self.reconcile_region(region.clone(), true).await;
        self.validate_manual_region(&region)?;
        result
    }

    async fn reconcile_region(&mut self, region: MitoRegionRef, manual: bool) -> Result<()> {
        if region.version().options.sst_format != Some(crate::sst::FormatType::Narthex)
            || region.state() != RegionRoleState::Leader(RegionLeaderState::Writable)
        {
            return Ok(());
        }
        self.build_and_expire_narthex(&region, manual).await?;
        let version = region.version();
        if !version.pending_tails.is_empty() || !self.state.is_running() {
            return Ok(());
        }
        let after = self.failed_merge.remove(&region.region_id);
        if let Some(IndexMerge {
            rank,
            inputs,
            window,
            expected_watermark,
        }) = pick_index_merge(version.ssts.series_indexes().values(), after)
        {
            let truncated = version.truncated_entry_id;
            let metadata = version.metadata.clone();
            drop(version);
            let total_start = Instant::now();
            let output = crate::sst::narthex::write_series(
                &region.access_layer,
                self.write_cache.as_ref(),
                metadata,
                &inputs,
                window,
            )
            .await
            .inspect_err(|_| {
                self.failed_merge.insert(region.region_id, rank);
                SERIES_INDEX_FAILURES_TOTAL
                    .with_label_values(&["merge", "write"])
                    .inc();
            })?;
            let handle = FileHandle::new(output.clone(), region.file_purger.clone());
            let edit = crate::manifest::action::RegionEdit {
                series_indexes_to_add: vec![output],
                series_indexes_to_remove: inputs.iter().map(FileHandle::file_id).collect(),
                ..Default::default()
            };
            let publish_start = Instant::now();
            self.publish_narthex(
                &region,
                edit,
                &[handle],
                truncated,
                &HashMap::from([(window.start, expected_watermark)]),
            )
            .await
            .inspect_err(|_| {
                SERIES_INDEX_FAILURES_TOTAL
                    .with_label_values(&["merge", "publish"])
                    .inc();
            })?;
            SERIES_INDEX_BUILD_ELAPSED
                .with_label_values(&["merge", "publish"])
                .observe(publish_start.elapsed().as_secs_f64());
            SERIES_INDEX_BUILD_ELAPSED
                .with_label_values(&["merge", "total"])
                .observe(total_start.elapsed().as_secs_f64());
        }
        Ok(())
    }

    async fn build_and_expire_narthex(
        &mut self,
        region: &MitoRegionRef,
        manual: bool,
    ) -> Result<()> {
        let (ssts, metadata, frontier, truncated_entry_id, options, series_window_seconds) = {
            let current = region.version_control.current();
            let version = current.version;
            if !version.pending_tails.is_empty() {
                return Ok(());
            }
            let frontier = if version.memtables.is_empty()
                && current.last_sequence == current.committed_sequence
            {
                current.committed_sequence
            } else {
                version.flushed_sequence
            };
            (
                version.ssts.clone(),
                version.metadata.clone(),
                frontier,
                version.truncated_entry_id,
                version.options.clone(),
                version.series_window_seconds,
            )
        };
        let ttl = match options.ttl {
            Some(ttl) => ttl,
            None => crate::compaction::find_dynamic_options(
                region.region_id,
                &options,
                &self.schema_manager,
            )
            .await
            .map(|(_, ttl)| ttl)
            .unwrap_or_else(|error| {
                warn!(error; "Failed to resolve database TTL for region {}", region.region_id);
                common_time::TimeToLive::Forever
            }),
        };
        let now = common_time::Timestamp::new_millisecond(self.time_provider.current_time_millis());
        let expired = |f: &FileHandle| ttl.is_expired(&f.time_range().1, &now).unwrap_or(false);
        let width = series_window_seconds.unwrap_or_else(|| {
            i64::try_from(self.bucket_width.as_secs())
                .unwrap_or(i64::MAX)
                .max(1)
        });
        ensure!(
            width > 0,
            InvalidRequestSnafu {
                region_id: region.region_id,
                reason: "invalid series window width"
            }
        );
        let files = || ssts.levels().iter().flat_map(|l| l.files.values());
        let live_ranges: Vec<_> = files()
            .filter(|f| !expired(f))
            .map(FileHandle::time_range)
            .collect();
        let cutoff = match ttl {
            common_time::TimeToLive::Duration(duration) => now.sub_duration(duration).ok(),
            _ => None,
        };
        // Include expired samples in a partly live window: a later watermark covers
        // the whole window, including samples still present after a TTL change.
        let first_live_start = cutoff
            .and_then(|cut| WindowSequence::starts((cut, cut), width).next())
            .map(common_time::Timestamp::new_second);
        let mut edit = crate::manifest::action::RegionEdit::default();
        let mut watermarks = HashMap::<i64, u64>::new();
        for file in ssts.series_indexes().values() {
            if let Some(w) = file.meta_ref().series_window()
                && !ttl
                    .is_expired(&common_time::Timestamp::new_second(w.end), &now)
                    .unwrap_or(false)
                && live_ranges.iter().any(|range| w.intersects(*range))
            {
                let seq = watermarks.entry(w.start).or_default();
                *seq = (*seq).max(w.max_sequence);
            } else {
                edit.series_indexes_to_remove.push(file.file_id());
            }
        }
        let mut handles: Vec<FileHandle> = Vec::new();
        let mut total_start = None;
        let selection_time = Instant::now();
        let deferred = |file: &FileHandle| {
            !manual
                && (file.compacting()
                    || file.samples_opened_at().is_some_and(|opened_at| {
                        selection_time.saturating_duration_since(opened_at) < self.grace_period
                    }))
        };
        let after = if manual {
            None
        } else {
            self.last_build_window
                .get(&region.region_id)
                .filter(|(owner, _)| std::ptr::eq(owner.as_ptr(), Arc::as_ptr(region)))
                .map(|(_, start)| *start)
        };
        let window_order = |start| (after.is_some_and(|cursor| start <= cursor), start);
        let sequenced_files = || {
            files().filter_map(|f| {
                let sequence = f.meta_ref().sequence?.get();
                (sequence <= frontier).then_some((f, sequence))
            })
        };
        let can_build = !ttl.is_instant()
            && sequenced_files()
                .filter(|(file, _)| !expired(file) && !deferred(file))
                .take(self.min_files)
                .count()
                == self.min_files;
        // Merge the ordered window starts lazily. One wide SST can span many windows,
        // and a periodic pass only needs the first buildable one.
        let mut windows = can_build
            .then(sequenced_files)
            .into_iter()
            .flatten()
            .map(|(f, sequence)| {
                let (mut start, end) = f.time_range();
                if let Some(first) = first_live_start {
                    start = start.max(first);
                }
                let file = f.clone();
                WindowSequence::starts_rotated((start, end), width, after)
                    .map(move |start| (start, file.clone(), sequence))
            })
            .kmerge_by(|a, b| window_order(a.0) < window_order(b.0))
            .peekable();
        while let Some(&(start, _, _)) = windows.peek() {
            let previous = watermarks.get(&start).copied().unwrap_or_default();
            let mut sources = Vec::new();
            let mut max_sequence = frontier;
            while let Some((_, file, sequence)) = windows.next_if(|(next, _, _)| *next == start) {
                if sequence <= previous {
                    continue;
                }
                if deferred(&file) {
                    max_sequence = max_sequence.min(sequence - 1);
                }
                sources.push(file);
            }
            // A window watermark certifies every intersecting SST through the bound,
            // including files tied with an ineligible source and expired contributors.
            sources.retain(|file| {
                file.meta_ref()
                    .sequence
                    .is_some_and(|seq| seq.get() <= max_sequence)
            });
            if sources.iter().filter(|file| !expired(file)).count() < self.min_files {
                continue;
            }
            let window = WindowSequence {
                start,
                end: start + width,
                max_sequence,
            };
            total_start.get_or_insert_with(Instant::now);
            if !manual {
                self.last_build_window
                    .insert(region.region_id, (Arc::downgrade(region), start));
            }
            let output = crate::sst::narthex::write_series(
                &region.access_layer,
                self.write_cache.as_ref(),
                metadata.clone(),
                &sources,
                window,
            )
            .await;
            let output = match output {
                Ok(output) => output,
                Err(error) => {
                    SERIES_INDEX_FAILURES_TOTAL
                        .with_label_values(&["build", "write"])
                        .inc();
                    for handle in handles {
                        handle.mark_deleted();
                    }
                    return Err(error);
                }
            };
            handles.push(FileHandle::new(output.clone(), region.file_purger.clone()));
            edit.series_indexes_to_add.push(output);
            if !manual {
                break;
            }
        }
        if !handles.is_empty() || !edit.series_indexes_to_remove.is_empty() {
            let publish_start = Instant::now();
            let result = self
                .publish_narthex(region, edit, &handles, truncated_entry_id, &watermarks)
                .await;
            if let Some(total_start) = total_start {
                result.inspect_err(|_| {
                    SERIES_INDEX_FAILURES_TOTAL
                        .with_label_values(&["build", "publish"])
                        .inc();
                })?;
                SERIES_INDEX_BUILD_ELAPSED
                    .with_label_values(&["build", "publish"])
                    .observe(publish_start.elapsed().as_secs_f64());
                SERIES_INDEX_BUILD_ELAPSED
                    .with_label_values(&["build", "total"])
                    .observe(total_start.elapsed().as_secs_f64());
            } else {
                result?;
            }
        }
        Ok(())
    }

    async fn publish_narthex(
        &self,
        region: &MitoRegionRef,
        edit: crate::manifest::action::RegionEdit,
        handles: &[FileHandle],
        truncated_entry_id: Option<crate::wal::EntryId>,
        watermarks: &HashMap<i64, u64>,
    ) -> Result<()> {
        let Some(worker) = self
            .state
            .worker
            .as_ref()
            .filter(|_| self.state.is_running())
        else {
            for handle in handles {
                handle.mark_deleted();
            }
            return WorkerStoppedSnafu { id: self.worker_id }.fail();
        };
        let (tx, rx) = oneshot::channel();
        let result = region
            .manifest_ctx
            .publish_series_indexes(&edit, truncated_entry_id, watermarks)
            .await;
        if let Err(error) = &result
            && (matches!(error, crate::error::Error::RegionBusy { .. })
                || !error.may_have_persisted_manifest_update())
        {
            for handle in handles {
                handle.mark_deleted();
            }
        }
        let notification = WorkerRequest::Background {
            region_id: region.region_id,
            notify: BackgroundNotify::RegionEdit(RegionEditResult {
                region_id: region.region_id,
                origin: region.clone(),
                edit,
                result: result
                    .map(|()| RegionEditOutcome::Written)
                    .map_err(Arc::new),
                waiters: Waiters::one(tx),
                is_staging: false,
                preload_sst_cache: false,
                update_region_state: false,
            }),
        };
        worker
            .send(WorkerRequestWithTime::new(notification))
            .await
            .map_err(|_| WorkerStoppedSnafu { id: self.worker_id }.build())?;
        rx.await
            .map_err(|_| WorkerStoppedSnafu { id: self.worker_id }.build())??;
        Ok(())
    }

    /// Each worker contributes only its open regions, refreshed at maintenance boundaries.
    /// Runs periodic maintenance independently of incoming deletion requests.
    async fn maintain_all(&mut self) {
        self.failed_merge
            .retain(|id, _| self.regions.get_region(*id).is_some());
        self.last_build_window.retain(|id, (owner, _)| {
            self.regions
                .get_region(*id)
                .is_some_and(|region| std::ptr::eq(owner.as_ptr(), Arc::as_ptr(&region)))
        });
        for region in self.regions.list_regions() {
            if !self.state.is_running() {
                break;
            }
            self.maintain_region(region).await;
        }
    }

    async fn maintain_region(&mut self, region: MitoRegionRef) {
        let region_id = region.region_id;
        if self.state.is_running()
            && let Err(error) = self.reconcile_region(region, false).await
        {
            warn!(error; "Failed to reconcile series indexes, worker: {}, region: {region_id}", self.worker_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use object_store::layers::mock::{self, MockLayerBuilder, oio};
    use store_api::region_engine::{BoundTag, QueryScanContext, RawLabelSource, RegionEngine};
    use store_api::region_request::{RegionCloseRequest, RegionDropRequest, RegionRequest};
    use store_api::storage::{RegionId, ScanRequest, TimeSeriesDistribution};
    use tokio::sync::Notify;

    use super::*;
    use crate::config::MitoConfig;
    use crate::engine::MitoEngine;
    use crate::manifest::action::RegionEdit;
    use crate::test_util::sst_util::new_sparse_primary_key;
    use crate::test_util::{
        TestEnv, build_series_index_request, flush_region, sparse_metric_create_request,
        sparse_metric_put,
    };

    struct BlockingIndexWriter {
        inner: oio::Writer,
        entered: Arc<Notify>,
        release: Arc<Notify>,
        fail: bool,
    }

    impl mock::Write for BlockingIndexWriter {
        async fn write(&mut self, buffer: mock::Buffer) -> mock::Result<()> {
            self.inner.write(buffer).await
        }

        async fn close(&mut self) -> mock::Result<mock::Metadata> {
            self.entered.notify_one();
            self.release.notified().await;
            if self.fail {
                return Err(mock::Error::new(
                    mock::ErrorKind::Unexpected,
                    "failed index build",
                ));
            }
            self.inner.close().await
        }

        async fn abort(&mut self) -> mock::Result<()> {
            self.inner.abort().await
        }
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn test_narthex_index_build_releases_flushed_memtables(#[case] truncate: bool) {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let writer_entered = entered.clone();
        let writer_release = release.clone();
        let pause_first_write = AtomicBool::new(true);
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _, inner| {
                if path.ends_with(".series") && pause_first_write.swap(false, Ordering::Relaxed) {
                    Box::new(BlockingIndexWriter {
                        inner,
                        entered: writer_entered.clone(),
                        release: writer_release.clone(),
                        fail: false,
                    })
                } else {
                    inner
                }
            }))
            .build()
            .unwrap();
        let mut env = TestEnv::new().await.with_mock_layer(layer);
        let engine = env
            .create_engine(MitoConfig {
                experimental_enable_series_index: true,
                experimental_series_index_min_files: 1,
                ..Default::default()
            })
            .await;
        let id = RegionId::new(1, 0);
        engine
            .handle_request(
                id,
                RegionRequest::Create(sparse_metric_create_request("narthex")),
            )
            .await
            .unwrap();
        let region = engine.get_region(id).unwrap();
        let key = new_sparse_primary_key(&["api"], &region.metadata(), 42, 7);
        engine
            .handle_request(id, sparse_metric_put(key.clone(), 1000, Some(1.0)))
            .await
            .unwrap();
        flush_region(&engine, id, None).await;
        let memtables = Arc::downgrade(&region.version().memtables);

        let build = engine.handle_request(id, build_series_index_request());
        let flush_during_build = async {
            tokio::time::timeout(Duration::from_secs(10), entered.notified())
                .await
                .unwrap();
            engine
                .handle_request(id, sparse_metric_put(key, 2000, Some(2.0)))
                .await
                .unwrap();
            flush_region(&engine, id, None).await;
            assert!(
                memtables.upgrade().is_none(),
                "the build retained the old memtable version"
            );
            if truncate {
                engine
                    .handle_request(
                        id,
                        RegionRequest::Truncate(
                            store_api::region_request::RegionTruncateRequest::All,
                        ),
                    )
                    .await
                    .unwrap();
            }
            release.notify_one();
        };
        let (result, ()) = tokio::join!(build, flush_during_build);
        if truncate {
            use common_error::ext::ErrorExt;
            assert_eq!(
                result.unwrap_err().status_code(),
                common_error::status_code::StatusCode::RegionBusy
            );
            assert!(
                region
                    .manifest_ctx
                    .manifest()
                    .await
                    .series_indexes
                    .is_empty()
            );
            let store = region.access_layer.object_store();
            let dir = region.access_layer.build_region_dir(id);
            tokio::time::timeout(Duration::from_secs(10), async {
                while store
                    .list_with(&dir)
                    .recursive(true)
                    .await
                    .unwrap()
                    .iter()
                    .any(|entry| entry.path().ends_with(".series"))
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("unpublished series parts must be purged");
        } else {
            result.unwrap();
        }
        assert_eq!(region.version().ssts.series_indexes().is_empty(), truncate);
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_narthex_import_frontier_and_index_ttl() {
        let mut env = TestEnv::new().await;
        let clock = Arc::new(crate::time_provider::mock::MockTimeProvider::new(2000));
        let engine = env
            .create_engine_with_time(
                MitoConfig {
                    experimental_enable_series_index: true,
                    experimental_series_index_min_files: 1,
                    ..Default::default()
                },
                None,
                None,
                clock.clone(),
            )
            .await;
        let source = RegionId::new(1, 0);
        let target = RegionId::new(1, 1);
        for id in [source, target] {
            engine
                .handle_request(
                    id,
                    RegionRequest::Create(sparse_metric_create_request("narthex")),
                )
                .await
                .unwrap();
        }
        let owner = engine.get_region(source).unwrap();
        let key = new_sparse_primary_key(&["api"], &owner.metadata(), 42, 7);
        engine
            .handle_request(source, sparse_metric_put(key.clone(), 1000, Some(1.0)))
            .await
            .unwrap();
        flush_region(&engine, source, None).await;
        // A dirty memtable must not prevent indexing the previous flush.
        engine
            .handle_request(source, sparse_metric_put(key, 2000, Some(2.0)))
            .await
            .unwrap();
        engine
            .handle_request(source, build_series_index_request())
            .await
            .unwrap();
        assert_eq!(owner.version().ssts.series_indexes().len(), 1);

        let region = engine.get_region(target).unwrap();
        let sample = owner.version().ssts.levels()[0]
            .files
            .values()
            .next()
            .unwrap()
            .meta_ref()
            .clone();
        engine
            .edit_region(
                target,
                crate::manifest::action::RegionEdit {
                    files_to_add: vec![sample],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(region.version().flushed_sequence, 0);
        let mut options = region.version().options.clone();
        options.ttl = Some(common_time::TimeToLive::Duration(Duration::from_secs(1)));
        region.version_control.alter_options(options);
        engine
            .handle_request(target, build_series_index_request())
            .await
            .unwrap();
        let pinned = region.version();
        assert_eq!(pinned.ssts.series_indexes().len(), 1);
        clock.set_now(2001);
        engine
            .handle_request(target, build_series_index_request())
            .await
            .unwrap();
        assert!(region.version().ssts.series_indexes().is_empty());
        let index = pinned.ssts.series_indexes().values().next().unwrap();
        for (path, _) in index
            .meta_ref()
            .narthex_objects(&region.access_layer.build_region_dir(target))
            .unwrap()
        {
            assert!(
                region
                    .access_layer
                    .object_store()
                    .exists(&path)
                    .await
                    .unwrap()
            );
        }
        engine.stop().await.unwrap();
    }

    #[derive(Clone, Copy)]
    enum BrokenIndex {
        MissingPart,
        TruncatedPart,
        IncompatibleSchema,
    }

    #[rstest::rstest]
    #[case::missing_part(BrokenIndex::MissingPart)]
    #[case::truncated_part(BrokenIndex::TruncatedPart)]
    #[case::incompatible_schema(BrokenIndex::IncompatibleSchema)]
    #[tokio::test]
    async fn test_unreadable_merge_does_not_starve_another_window(#[case] broken: BrokenIndex) {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_enable_series_index: true,
                experimental_series_index_min_files: 1,
                experimental_series_index_bucket_width: Duration::from_secs(10),
                ..Default::default()
            })
            .await;
        let id = RegionId::new(1, 0);
        engine
            .handle_request(
                id,
                RegionRequest::Create(sparse_metric_create_request("narthex")),
            )
            .await
            .unwrap();
        let region = engine.get_region(id).unwrap();
        let _pause = engine.pause_compaction(id).await.unwrap();
        let metadata = region.metadata();
        let short = new_sparse_primary_key(&["a"], &metadata, 42, 1);
        let long = new_sparse_primary_key(&[&"b".repeat(256)], &metadata, 42, 2);
        let flush_windows = async |offset: i64| {
            for (ts, key) in [
                (1_000 + offset, short.clone()),
                (11_000 + offset, long.clone()),
            ] {
                engine
                    .handle_request(id, sparse_metric_put(key, ts, Some(1.0)))
                    .await
                    .unwrap();
                flush_region(&engine, id, None).await;
            }
        };
        let reconcile = async || {
            engine
                .handle_request(id, build_series_index_request())
                .await
        };
        for offset in 0..3 {
            flush_windows(offset).await;
            reconcile().await.unwrap();
        }
        let version = region.version();
        let cheapest = version
            .ssts
            .series_indexes()
            .values()
            .min_by_key(|f| {
                (
                    f.meta_ref().file_size,
                    f.meta_ref().series_window().unwrap().start,
                )
            })
            .unwrap();
        let broken_window = cheapest.meta_ref().series_window().unwrap().start;
        let path = cheapest
            .meta_ref()
            .narthex_objects(&region.access_layer.build_region_dir(id))
            .unwrap()
            .pop()
            .unwrap()
            .0;
        let store = region.access_layer.object_store();
        let saved = store.read(&path).await.unwrap().to_bytes();
        match broken {
            BrokenIndex::MissingPart => store.delete(&path).await.unwrap(),
            BrokenIndex::TruncatedPart => {
                store.write(&path, saved.slice(..1)).await.unwrap();
            }
            BrokenIndex::IncompatibleSchema => {
                use crate::series_index::columnar::codec::Cursor;
                use crate::series_index::columnar::reader::ColumnarReader;
                use crate::series_index::columnar::{SERIES_TRAILER_SIZE, Trailer};

                let mut bytes = saved.to_vec();
                let trailer_start = bytes.len() - SERIES_TRAILER_SIZE as usize;
                let trailer = Trailer::decode(&bytes[trailer_start..], bytes.len() as u64).unwrap();
                let mapping_start = trailer.catalog_start().unwrap() as usize;
                let mapping_end = mapping_start + trailer.mapping_size as usize;
                let mut page = Cursor::new(&bytes[mapping_start..mapping_end]);
                assert_eq!(page.u64().unwrap(), 1);
                assert_eq!(page.u64().unwrap(), 0);
                let stored = page.u64().unwrap();
                assert_eq!(page.u64().unwrap(), stored);
                let id_offset = mapping_end - page.remaining();
                let column_id = metadata.primary_key[2];
                assert_eq!(page.varint().unwrap(), u64::from(column_id) * 2);
                assert_eq!(mapping_end - page.remaining(), id_offset + 1);
                let unknown_id = 63;
                assert!(metadata.column_by_id(unknown_id).is_none());
                bytes[id_offset] = u8::try_from(unknown_id * 2).unwrap();
                store.write(&path, bytes).await.unwrap();

                ColumnarReader::open(
                    store.clone(),
                    cheapest.clone(),
                    &region.access_layer.build_region_dir(id),
                )
                .await
                .unwrap();
            }
        }
        drop(version);
        flush_windows(3).await;
        let error = reconcile().await.unwrap_err();
        if matches!(broken, BrokenIndex::IncompatibleSchema) {
            assert!(
                format!("{error:?}").contains("series tag absent from scan schema"),
                "{error:?}"
            );
        }
        assert_eq!(region.version().ssts.series_indexes().len(), 8);
        reconcile().await.unwrap();
        let version = region.version();
        assert_eq!(version.ssts.series_indexes().len(), 5);
        assert_eq!(
            version
                .ssts
                .series_indexes()
                .values()
                .filter(|f| f.meta_ref().series_window().unwrap().start == broken_window)
                .count(),
            4
        );
        store.write(&path, saved).await.unwrap();
        reconcile().await.unwrap();
        assert_eq!(region.version().ssts.series_indexes().len(), 2);
        engine.stop().await.unwrap();
    }

    #[test]
    fn test_pick_index_merge() {
        use crate::sst::file::{FileFormat, FileMeta, NarthexSeriesIndexMeta};
        use store_api::storage::FileId;

        let file = |id, mib, start| {
            FileHandle::new(
                FileMeta {
                    file_id: FileId::from_bytes([id; 16]),
                    file_size: mib * (1u64 << 20),
                    format: FileFormat::NarthexSeriesIndex(Box::new(NarthexSeriesIndexMeta {
                        catalog_tail_size: 1,
                        parts: Default::default(),
                        window: WindowSequence {
                            start,
                            end: start + 10,
                            max_sequence: u64::from(id) * 10,
                        },
                    })),
                    ..Default::default()
                },
                crate::test_util::new_noop_file_purger(),
            )
        };
        // The 100 MiB file lies between the small files in watermark order.
        let separated = [
            file(1, 1, 0),
            file(2, 100, 0),
            file(3, 1, 0),
            file(4, 1, 0),
            file(5, 1, 0),
        ];
        assert!(pick_index_merge(separated.iter(), None).is_none());
        let mut files = vec![
            file(0, 100, 0),
            file(1, 1, 0),
            file(2, 1, 0),
            file(3, 1, 0),
            file(5, 1, 10),
        ];
        assert!(pick_index_merge(files.iter(), None).is_none());
        files.push(file(4, 1, 0));
        let picked = |files: &[FileHandle]| {
            pick_index_merge(files.iter(), None)
                .unwrap()
                .inputs
                .map(|f| f.meta_ref().file_id.as_bytes()[0])
        };
        assert_eq!(picked(&files), [1, 2, 3, 4]);
        files.extend([
            file(6, 1, 10),
            file(7, 1, 10),
            file(8, 1, 10),
            file(9, 1, 0),
        ]);
        files.reverse();
        assert_eq!(picked(&files), [1, 2, 3, 4]);
        files.extend([
            file(10, 0, 20),
            file(11, 0, 20),
            file(12, 0, 20),
            file(13, 0, 20),
        ]);
        assert_eq!(picked(&files), [10, 11, 12, 13]);
    }

    async fn flush_sample(engine: &MitoEngine, region: &MitoRegionRef, tag: &str, ts: i64) {
        let key = new_sparse_primary_key(&[tag], &region.metadata(), 42, ts as u64);
        engine
            .handle_request(region.region_id, sparse_metric_put(key, ts, Some(1.0)))
            .await
            .unwrap();
        flush_region(engine, region.region_id, None).await;
    }

    fn watermark(region: &MitoRegionRef, start: i64) -> Option<u64> {
        region
            .version()
            .ssts
            .series_indexes()
            .values()
            .filter_map(|file| file.meta_ref().series_window())
            .filter(|window| window.start == start)
            .map(|window| window.max_sequence)
            .max()
    }

    async fn wait_for_coverage(
        region: &MitoRegionRef,
        start: i64,
        sequence: u64,
        timeout: Duration,
    ) {
        tokio::time::timeout(timeout, async {
            while watermark(region, start).is_none_or(|bound| bound < sequence) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("automatic series-index coverage did not advance");
    }

    #[tokio::test]
    async fn test_pending_wakes_during_blocked_series_index_build() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let writer_entered = entered.clone();
        let writer_release = release.clone();
        let pause_first = AtomicBool::new(true);
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _, inner| {
                if path.ends_with(".series") && pause_first.swap(false, Ordering::Relaxed) {
                    Box::new(BlockingIndexWriter {
                        inner,
                        entered: writer_entered.clone(),
                        release: writer_release.clone(),
                        fail: false,
                    })
                } else {
                    inner
                }
            }))
            .build()
            .unwrap();
        let mut env = TestEnv::new().await.with_mock_layer(layer);
        let interval = Duration::from_secs(60);
        let engine = env
            .create_engine(MitoConfig {
                num_workers: 1,
                worker_channel_size: 1,
                experimental_enable_series_index: true,
                experimental_series_index_grace_period: Duration::ZERO,
                experimental_series_index_maintenance_interval: interval,
                ..Default::default()
            })
            .await;
        let id = RegionId::new(1, 0);
        engine
            .handle_request(
                id,
                RegionRequest::Create(sparse_metric_create_request("narthex")),
            )
            .await
            .unwrap();
        let _pause = engine.pause_compaction(id).await.unwrap();
        let region = engine.get_region(id).unwrap();

        flush_sample(&engine, &region, "first", 1_000).await;
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("a single flush should start a build before fallback");
        for (region_number, request) in [
            (1, RegionRequest::Close(RegionCloseRequest::default())),
            (
                2,
                RegionRequest::Drop(RegionDropRequest {
                    fast_path: false,
                    force: false,
                    partial_drop: false,
                }),
            ),
        ] {
            let transient = RegionId::new(1, region_number);
            engine
                .handle_request(
                    transient,
                    RegionRequest::Create(sparse_metric_create_request("narthex")),
                )
                .await
                .unwrap();
            assert!(engine.has_pending_series_index_wake(transient));
            engine.handle_request(transient, request).await.unwrap();
            assert!(!engine.has_pending_series_index_wake(transient));
        }
        // The channel still holds a wake for a removed region, but the next flush
        // must be serviced when the task consumes that command.
        flush_sample(&engine, &region, "second", 2_000).await;
        let second_sequence = region.version().flushed_sequence;
        release.notify_one();
        wait_for_coverage(&region, 0, second_sequence, Duration::from_secs(5)).await;
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_automatic_build_rotates_after_failure() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let writer_entered = entered.clone();
        let writer_release = release.clone();
        let writes = std::sync::atomic::AtomicUsize::new(0);
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _, inner| {
                if path.ends_with(".series") {
                    let attempt = writes.fetch_add(1, Ordering::Relaxed);
                    if attempt == 0 || attempt == 2 {
                        return Box::new(BlockingIndexWriter {
                            inner,
                            entered: writer_entered.clone(),
                            release: writer_release.clone(),
                            fail: attempt == 0,
                        });
                    }
                }
                inner
            }))
            .build()
            .unwrap();
        let mut env = TestEnv::new().await.with_mock_layer(layer);
        let engine = env
            .create_engine(MitoConfig {
                experimental_enable_series_index: true,
                experimental_series_index_maintenance_interval: Duration::from_secs(1),
                experimental_series_index_grace_period: Duration::from_millis(100),
                experimental_series_index_bucket_width: Duration::from_secs(10),
                ..Default::default()
            })
            .await;
        let id = RegionId::new(1, 0);
        engine
            .handle_request(
                id,
                RegionRequest::Create(sparse_metric_create_request("narthex")),
            )
            .await
            .unwrap();
        let _pause = engine.pause_compaction(id).await.unwrap();
        let region = engine.get_region(id).unwrap();
        let key = new_sparse_primary_key(&["initial"], &region.metadata(), 42, 1);
        for ts in [1_000, 11_000] {
            engine
                .handle_request(id, sparse_metric_put(key.clone(), ts, Some(1.0)))
                .await
                .unwrap();
        }
        flush_region(&engine, id, None).await;

        let timeout = Duration::from_secs(5);
        tokio::time::timeout(timeout, entered.notified())
            .await
            .unwrap();
        flush_sample(&engine, &region, "backfill", 2_000).await;
        let sequence = region.version().flushed_sequence;
        release.notify_one();

        tokio::time::timeout(timeout, entered.notified())
            .await
            .unwrap();
        let (early, late) = (watermark(&region, 0), watermark(&region, 10));
        release.notify_one();
        assert_eq!(None, early);
        assert!(late.is_some());
        wait_for_coverage(&region, 0, sequence, timeout).await;
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_flush_wakes_leave_idle_region_to_fallback() {
        let mut env = TestEnv::new().await;
        let grace = Duration::from_millis(300);
        let engine = env
            .create_engine(MitoConfig {
                num_workers: 1,
                experimental_enable_series_index: true,
                experimental_series_index_maintenance_interval: Duration::from_secs(5),
                experimental_series_index_grace_period: grace,
                ..Default::default()
            })
            .await;
        let idle_id = RegionId::new(1, 0);
        let busy_id = RegionId::new(1, 1);
        for id in [idle_id, busy_id] {
            engine
                .handle_request(
                    id,
                    RegionRequest::Create(sparse_metric_create_request("narthex")),
                )
                .await
                .unwrap();
        }
        let _idle_pause = engine.pause_compaction(idle_id).await.unwrap();
        let _busy_pause = engine.pause_compaction(busy_id).await.unwrap();
        let idle = engine.get_region(idle_id).unwrap();
        let busy = engine.get_region(busy_id).unwrap();
        flush_sample(&engine, &idle, "idle", 1_000).await;
        let idle_version = idle.version();
        flush_sample(&engine, &busy, "first", 1_000).await;
        for ts in [2_000, 3_000] {
            let sequence = busy.version().flushed_sequence;
            tokio::time::sleep(grace).await;
            flush_sample(&engine, &busy, "more", ts).await;
            wait_for_coverage(&busy, 0, sequence, Duration::from_secs(2)).await;
            assert_eq!(None, watermark(&idle, 0));
        }
        wait_for_coverage(
            &idle,
            0,
            idle_version.flushed_sequence,
            Duration::from_secs(6),
        )
        .await;
        assert_eq!(Some(idle_version.flushed_sequence), watermark(&idle, 0));
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_fallback_merges_series_indexes() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_enable_series_index: true,
                experimental_series_index_maintenance_interval: Duration::from_secs(1),
                experimental_series_index_bucket_width: Duration::from_secs(10),
                experimental_series_index_min_files: MERGE_FAN_IN + 1,
                ..Default::default()
            })
            .await;
        let id = RegionId::new(1, 0);
        engine
            .handle_request(
                id,
                RegionRequest::Create(sparse_metric_create_request("narthex")),
            )
            .await
            .unwrap();
        let region = engine.get_region(id).unwrap();
        let _pause = engine.pause_compaction(id).await.unwrap();
        let mut seed = RegionEdit::default();
        for n in 0..MERGE_FAN_IN {
            flush_sample(&engine, &region, "api", 1_000 + n as i64).await;
            let version = region.version();
            let source = version
                .ssts
                .levels()
                .iter()
                .flat_map(|level| level.files.values())
                .max_by_key(|file| file.meta_ref().sequence)
                .unwrap();
            let window = WindowSequence {
                start: 0,
                end: 10,
                max_sequence: version.flushed_sequence,
            };
            seed.series_indexes_to_add.push(
                crate::sst::narthex::write_series(
                    &region.access_layer,
                    None,
                    region.metadata(),
                    std::slice::from_ref(source),
                    window,
                )
                .await
                .unwrap(),
            );
        }
        // Drain the flush wakes before making the merge inputs visible.
        engine
            .handle_request(id, build_series_index_request())
            .await
            .unwrap();
        let version = region.version();
        let expected_watermark = version.flushed_sequence;
        region
            .manifest_ctx
            .publish_series_indexes(&seed, version.truncated_entry_id, &HashMap::new())
            .await
            .unwrap();
        region
            .version_control
            .apply_edit(Some(seed), &[], region.file_purger.clone());

        let merged = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let version = region.version();
                let indexes = version.ssts.series_indexes();
                if indexes.len() == 1 {
                    break indexes.values().next().unwrap().clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("fallback did not merge the four indexes");
        assert_eq!(
            merged.meta_ref().series_window().unwrap().max_sequence,
            expected_watermark
        );
        engine.stop().await.unwrap();
    }

    #[test]
    fn test_automatic_build_stops_before_tied_compacting_sequence() {
        crate::test_util::block_on_grown_stack(
            test_automatic_build_stops_before_tied_compacting_sequence_body(),
        )
    }

    async fn test_automatic_build_stops_before_tied_compacting_sequence_body() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_enable_series_index: true,
                experimental_series_index_maintenance_interval: Duration::from_secs(4),
                experimental_series_index_grace_period: Duration::from_secs(2),
                experimental_series_index_bucket_width: Duration::from_secs(10),
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let source_id = RegionId::new(1, 0);
        let target_id = RegionId::new(1, 1);
        for id in [source_id, target_id] {
            engine
                .handle_request(
                    id,
                    RegionRequest::Create(sparse_metric_create_request("narthex")),
                )
                .await
                .unwrap();
        }
        let _source_pause = engine.pause_compaction(source_id).await.unwrap();
        let _target_pause = engine.pause_compaction(target_id).await.unwrap();
        let source = engine.get_region(source_id).unwrap();
        let target = engine.get_region(target_id).unwrap();
        flush_sample(&engine, &target, "existing", 1_000).await;
        engine
            .handle_request(target_id, build_series_index_request())
            .await
            .unwrap();
        let previous = watermark(&target, 0).unwrap();

        flush_sample(&engine, &source, "compacting", 2_000).await;
        flush_sample(&engine, &source, "tied", 3_000).await;
        let source_version = source.version();
        let files_to_add: Vec<_> = source_version.ssts.levels()[0]
            .files
            .values()
            .map(|file| file.meta_ref().clone())
            .collect();
        let compacting_id = files_to_add
            .iter()
            .find(|file| file.time_range.0.value() == 2_000)
            .unwrap()
            .file_id;
        engine
            .edit_region(
                target_id,
                RegionEdit {
                    files_to_add,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let imported = target.version();
        let tied_sequence = target.version_control.current().committed_sequence;
        assert_eq!(
            2,
            imported.ssts.levels()[0]
                .files
                .values()
                .filter(|file| file
                    .meta_ref()
                    .sequence
                    .is_some_and(|seq| seq.get() == tied_sequence))
                .count()
        );
        let compacting = &imported.ssts.levels()[0].files[&compacting_id];
        compacting.set_compacting(true);

        flush_sample(&engine, &target, "other_window", 11_000).await;
        wait_for_coverage(
            &target,
            10,
            target.version().flushed_sequence,
            Duration::from_secs(12),
        )
        .await;
        assert_eq!(Some(previous), watermark(&target, 0));
        let scan = engine
            .handle_query(
                target_id,
                ScanRequest {
                    distribution: Some(TimeSeriesDistribution::PerSeries),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let binding = RawLabelSource::PrimaryKey {
            metric_name: Arc::from("series_index_coverage"),
            physical_metadata: scan.metadata(),
            logical_tags: vec![BoundTag {
                column_id: 0,
                name: Arc::from("tag_0"),
            }]
            .into(),
        };
        let prepared = scan
            .prepare_series(
                &QueryScanContext::default(),
                &ExecutionPlanMetricsSet::new(),
                &binding,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(4, prepared.num_series());

        compacting.set_compacting(false);
        wait_for_coverage(&target, 0, tied_sequence, Duration::from_secs(8)).await;
        engine.stop().await.unwrap();
    }
}
