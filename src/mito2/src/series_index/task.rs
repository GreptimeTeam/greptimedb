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

use common_telemetry::{info, warn};
use futures::TryStreamExt;
use snafu::ensure;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{FileId, RegionId};
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::error::{Error, InvalidRequestSnafu, RegionBusySnafu, Result, WorkerStoppedSnafu};
use crate::manifest::action::RegionEdit;
use crate::metrics::SERIES_INDEX_FAILURES_TOTAL;
use crate::region::{MitoRegion, MitoRegionRef, RegionLeaderState, RegionMapRef, RegionRoleState};
use crate::request::{
    BackgroundNotify, RegionEditOutcome, RegionEditResult, Waiters, WorkerRequest,
    WorkerRequestWithTime,
};
use crate::series_index::is_sparse_metric_metadata;

use crate::sst::file::{FileFormat, FileHandle, overlaps};
use crate::sst::narthex;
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
    regions: RegionMapRef,
    state: Arc<SeriesIndexTaskState>,
    receiver: Receiver<SeriesIndexCommand>,
    grace_period: Duration,
    interval: Duration,
    time_provider: TimeProviderRef,
) -> JoinHandle<()> {
    common_runtime::spawn_compact(async move {
        SeriesIndexTask {
            write_cache,
            worker_id,
            regions,
            failed_merge: HashMap::new(),
            last_backfill: HashMap::new(),
            last_checked: HashMap::new(),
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
    regions: RegionMapRef,
    /// Resume after a failed merge write on the next pass. Holds no reader pins.
    failed_merge: HashMap<RegionId, MergeRank>,
    last_backfill: HashMap<RegionId, (Weak<MitoRegion>, FileId)>,
    last_checked: HashMap<RegionId, (Weak<MitoRegion>, FileId)>,
    worker_id: u32,
    state: Arc<SeriesIndexTaskState>,
    receiver: Receiver<SeriesIndexCommand>,
    grace_period: Duration,
    interval: Duration,
    time_provider: TimeProviderRef,
}

const MERGE_FAN_IN: usize = 4;
const INDEX_BUCKET_SECONDS: i64 = 5 * 24 * 60 * 60;

/// Returns the bucket containing the whole inclusive file range.
fn index_bucket(file: &FileHandle) -> Option<i64> {
    let (first, last) = file.time_range();
    let first = first.split().0.div_euclid(INDEX_BUCKET_SECONDS);
    let last = last.split().0.div_euclid(INDEX_BUCKET_SECONDS);
    (first == last).then_some(first)
}

/// Reason an index can be removed without a replacement.
#[derive(Clone, Copy)]
pub(crate) enum SeriesIndexRemoval {
    Unreferenced,
    Damaged,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct MergeRank {
    total_bytes: u128,
    file_ids: [FileId; MERGE_FAN_IN],
}

fn pick_index_merge<'a>(
    files: impl Iterator<Item = &'a FileHandle>,
    after: Option<MergeRank>,
) -> Option<(MergeRank, [FileHandle; MERGE_FAN_IN])> {
    let mut files = files
        .filter_map(|file| index_bucket(file).map(|bucket| (bucket, file)))
        .collect::<Vec<_>>();
    files.sort_unstable_by_key(|(bucket, file)| (*bucket, file.size(), file.meta_ref().file_id));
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
        .map(|(rank, inputs)| (rank, std::array::from_fn(|i| inputs[i].1.clone())))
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
                        self.maintain_region(region, false).await;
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
        let version = region.version();
        version.ensure_no_pending_tails()?;
        let mut indexes = version
            .ssts
            .series_indexes()
            .values()
            .cloned()
            .collect::<Vec<_>>();
        indexes.sort_unstable_by_key(|index| index.meta_ref().file_id);
        drop(version);
        for index in indexes {
            self.validate_manual_region(&region)?;
            self.check_index(&region, index).await?;
        }
        let uncovered = region
            .version()
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files.values())
            .filter(|file| !file.meta_ref().series_index_covered())
            .map(|file| file.meta_ref().file_id)
            .collect::<HashSet<_>>();
        while self.backfill(&region, Some(&uncovered)).await? {
            self.validate_manual_region(&region)?;
        }
        self.merge_indexes(&region).await?;
        self.validate_manual_region(&region)
    }

    /// Performs one index-only merge for a publication wake.
    async fn merge_indexes(&mut self, region: &MitoRegionRef) -> Result<()> {
        let version = region.version();
        let after = self.failed_merge.remove(&region.region_id);
        let Some((rank, inputs)) = pick_index_merge(version.ssts.series_indexes().values(), after)
        else {
            return Ok(());
        };
        let metadata = version.metadata.clone();
        let truncated = version.truncated_entry_id;
        drop(version);
        let new_index = narthex::write_series(
            &region.access_layer,
            self.write_cache.as_ref(),
            metadata.clone(),
            &inputs,
        )
        .await
        .inspect_err(|_| {
            self.failed_merge.insert(region.region_id, rank);
            SERIES_INDEX_FAILURES_TOTAL
                .with_label_values(&["merge", "write"])
                .inc();
        })?;
        let edit = RegionEdit {
            series_indexes_to_add: vec![new_index],
            series_indexes_to_remove: inputs.iter().map(FileHandle::file_id).collect(),
            ..Default::default()
        };
        self.publish(region, truncated, &metadata, edit, &inputs, None)
            .await?;
        self.state.wake(region.region_id);
        Ok(())
    }

    /// Checks at most one index, rotating through the current inventory.
    async fn check_next_index(&mut self, region: &MitoRegionRef) -> Result<()> {
        let after = cursor(&self.last_checked, region);
        let Some(index) = region
            .version()
            .ssts
            .series_indexes()
            .values()
            .min_by_key(|file| rotate(file.meta_ref().file_id, after))
            .cloned()
        else {
            return Ok(());
        };
        self.last_checked.insert(
            region.region_id,
            (Arc::downgrade(region), index.meta_ref().file_id),
        );
        self.check_index(region, index).await
    }

    async fn check_index(&self, region: &MitoRegionRef, index: FileHandle) -> Result<()> {
        let version = region.version();
        if version
            .ssts
            .series_indexes()
            .get(&index.meta_ref().file_id)
            .is_none_or(|current| current.meta_ref() != index.meta_ref())
        {
            return Ok(());
        }
        let referenced = version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files.values())
            .any(|sample| {
                sample.meta_ref().series_index_covered()
                    && overlaps(&sample.time_range(), &index.time_range())
            });
        let metadata = version.metadata.clone();
        let truncated = version.truncated_entry_id;
        drop(version);
        let removal = if !referenced {
            SeriesIndexRemoval::Unreferenced
        } else {
            let checked = async {
                // Bypass caches so this pass observes missing or damaged objects in storage.
                let reader =
                    narthex::open_series(&region.access_layer, None, &index, &metadata).await?;
                let mut keys = reader.read_full_keys();
                while keys.try_next().await?.is_some() {}
                Ok::<_, Error>(())
            }
            .await;
            match checked {
                Ok(()) => return Ok(()),
                Err(error)
                    if error.is_object_not_found()
                        || matches!(error, Error::InvalidMeta { .. })
                        || matches!(&error, Error::OpenDal { error, .. } if error.kind() == object_store::ErrorKind::RangeNotSatisfied) =>
                {
                    warn!(error; "Retiring damaged series index {:?}", index.file_id());
                    SeriesIndexRemoval::Damaged
                }
                Err(error) => return Err(error),
            }
        };
        let edit = RegionEdit {
            series_indexes_to_remove: vec![index.file_id()],
            ..Default::default()
        };
        self.publish(region, truncated, &metadata, edit, &[index], Some(removal))
            .await
    }

    /// Builds coverage for one bounded batch of live samples.
    async fn backfill(
        &mut self,
        region: &MitoRegionRef,
        manual_inputs: Option<&HashSet<FileId>>,
    ) -> Result<bool> {
        let version = region.version();
        let after = cursor(&self.last_backfill, region);
        let now = Instant::now();
        let mut inputs = version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files.values())
            .filter(|file| {
                matches!(file.meta_ref().format, FileFormat::NarthexSamples(_))
                    && !file.meta_ref().series_index_covered()
                    && match manual_inputs {
                        Some(ids) => ids.contains(&file.meta_ref().file_id),
                        None => {
                            !file.compacting()
                                && file.samples_opened_at().is_none_or(|opened| {
                                    now.saturating_duration_since(opened) >= self.grace_period
                                })
                        }
                    }
            })
            .cloned()
            .collect::<Vec<_>>();
        inputs.sort_unstable_by_key(|file| rotate(file.meta_ref().file_id, after));
        let Some(first) = inputs.first() else {
            return Ok(false);
        };
        if let Some(bucket) = index_bucket(first) {
            inputs.retain(|file| index_bucket(file) == Some(bucket));
            inputs.truncate(MERGE_FAN_IN);
        } else {
            inputs.truncate(1);
        }
        let last = inputs.last().unwrap();
        self.last_backfill.insert(
            region.region_id,
            (Arc::downgrade(region), last.meta_ref().file_id),
        );
        let metadata = version.metadata.clone();
        let truncated = version.truncated_entry_id;
        drop(version);
        let output = narthex::write_series(
            &region.access_layer,
            self.write_cache.as_ref(),
            metadata.clone(),
            &inputs,
        )
        .await
        .inspect_err(|_| {
            SERIES_INDEX_FAILURES_TOTAL
                .with_label_values(&["build", "write"])
                .inc();
        })?;
        let mut edit = RegionEdit {
            series_indexes_to_add: vec![output],
            ..Default::default()
        };
        edit.files_to_add.extend(inputs.iter().map(|input| {
            let mut meta = input.meta_ref().clone();
            meta.set_series_index_covered(true);
            meta
        }));
        self.publish(region, truncated, &metadata, edit, &inputs, None)
            .await?;
        Ok(true)
    }

    async fn publish(
        &self,
        region: &MitoRegionRef,
        truncated: Option<crate::wal::EntryId>,
        metadata: &RegionMetadataRef,
        mut edit: RegionEdit,
        inputs: &[FileHandle],
        removal: Option<SeriesIndexRemoval>,
    ) -> Result<()> {
        let handles: Vec<_> = edit
            .series_indexes_to_add
            .iter()
            .map(|file| FileHandle::new(file.clone(), region.file_purger.clone()))
            .collect();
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
            .publish_series_indexes(&mut edit, truncated, metadata, inputs, removal)
            .await;
        if let Err(error) = &result
            && (matches!(error, Error::RegionBusy { .. })
                || !error.may_have_persisted_manifest_update())
        {
            for handle in handles {
                handle.mark_deleted();
            }
        }
        let notify = BackgroundNotify::RegionEdit(RegionEditResult {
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
        });
        worker
            .send(WorkerRequestWithTime::new(WorkerRequest::Background {
                region_id: region.region_id,
                notify,
            }))
            .await
            .map_err(|_| WorkerStoppedSnafu { id: self.worker_id }.build())?;
        rx.await
            .map_err(|_| WorkerStoppedSnafu { id: self.worker_id }.build())??;
        Ok(())
    }

    async fn maintain_all(&mut self) {
        self.failed_merge
            .retain(|id, _| self.regions.get_region(*id).is_some());
        self.last_backfill
            .retain(|_, (region, _)| region.strong_count() > 0);
        self.last_checked
            .retain(|_, (region, _)| region.strong_count() > 0);
        for region in self.regions.list_regions() {
            if !self.state.is_running() {
                break;
            }
            self.maintain_region(region, true).await;
        }
    }

    async fn maintain_region(&mut self, region: MitoRegionRef, periodic: bool) {
        let version = region.version();
        if version.options.sst_format != Some(crate::sst::FormatType::Narthex)
            || version.has_pending_tails()
            || region.state() != RegionRoleState::Leader(RegionLeaderState::Writable)
            || !self.state.is_running()
        {
            return;
        }
        drop(version);
        let region_id = region.region_id;
        if let Err(error) = self.merge_indexes(&region).await {
            warn!(error; "Failed to compact series indexes in region {region_id}");
        }
        if periodic {
            if let Err(error) = self.check_next_index(&region).await {
                warn!(error; "Failed to check a series index in region {region_id}");
            }
            if let Err(error) = self.backfill(&region, None).await {
                warn!(error; "Failed to backfill a series index in region {region_id}");
            }
        }
    }
}

fn cursor(
    cursors: &HashMap<RegionId, (Weak<MitoRegion>, FileId)>,
    region: &MitoRegionRef,
) -> Option<FileId> {
    let (previous, file) = cursors.get(&region.region_id)?;
    std::ptr::eq(previous.as_ptr(), Arc::as_ptr(region)).then_some(*file)
}

fn rotate(file: FileId, after: Option<FileId>) -> (bool, FileId) {
    (after.is_some_and(|last| file <= last), file)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MitoConfig;
    use crate::engine::MitoEngine;
    use crate::test_util::sst_util::new_sparse_primary_key;
    use crate::test_util::{
        TestEnv, build_series_index_request, flush_region, sparse_metric_create_request,
        sparse_metric_put,
    };
    use store_api::region_engine::RegionEngine;
    use store_api::region_request::RegionRequest;

    async fn flush_sample(engine: &MitoEngine, region: &MitoRegionRef, tag: &str, timestamp: i64) {
        let key = new_sparse_primary_key(&[tag], &region.metadata(), 42, 7);
        engine
            .handle_request(
                region.region_id,
                sparse_metric_put(key, timestamp, Some(1.0)),
            )
            .await
            .unwrap();
        flush_region(engine, region.region_id, None).await;
    }

    #[tokio::test]
    async fn test_publication_merges_indexes_while_uncovered_samples_wait_for_backfill() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let mut create = sparse_metric_create_request("narthex");
        create
            .options
            .insert("compaction.type".to_owned(), "twcs".to_owned());
        for option in [
            "compaction.twcs.active_window.trigger_file_num",
            "compaction.twcs.inactive_window.trigger_file_num",
        ] {
            create.options.insert(option.to_owned(), "100".to_owned());
        }
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        let region = engine.get_region(region_id).unwrap();
        flush_sample(&engine, &region, "uncovered", 1).await;
        let version = region.version();
        let discarded = version.ssts.series_indexes().values().next().unwrap();
        engine
            .edit_region(
                region_id,
                RegionEdit {
                    series_indexes_to_remove: vec![discarded.file_id()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let uncovered_id = version.ssts.levels()[0]
            .files
            .values()
            .next()
            .unwrap()
            .meta_ref()
            .file_id;
        for tag in ["one", "two", "three"] {
            flush_sample(&engine, &region, tag, 1000).await;
        }
        let pinned = region.version();
        let pinned_inputs: Vec<_> = pinned.ssts.series_indexes().values().cloned().collect();
        assert_eq!(pinned_inputs.len(), 3);
        flush_sample(&engine, &region, "four", 1000).await;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let current = region.version();
                if current.ssts.series_indexes().len() == 1
                    && pinned_inputs.iter().all(|input| {
                        !current
                            .ssts
                            .series_indexes()
                            .contains_key(&input.meta_ref().file_id)
                    })
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let current = region.version();
        assert!(
            !current.ssts.levels()[0].files[&uncovered_id]
                .meta_ref()
                .series_index_covered()
        );
        let merged = current.ssts.series_indexes().values().next().unwrap();
        let reader = narthex::open_series(&region.access_layer, None, merged, &current.metadata)
            .await
            .unwrap();
        assert_eq!(
            reader
                .read_full_keys()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .len(),
            4
        );
        let old = narthex::open_series(
            &region.access_layer,
            None,
            &pinned_inputs[0],
            &current.metadata,
        )
        .await
        .unwrap();
        assert_eq!(
            old.read_full_keys()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .len(),
            1
        );

        let mut stale = RegionEdit {
            series_indexes_to_remove: vec![pinned_inputs[0].file_id()],
            ..Default::default()
        };
        let error = region
            .manifest_ctx
            .publish_series_indexes(
                &mut stale,
                current.truncated_entry_id,
                &current.metadata,
                &pinned_inputs[..1],
                Some(SeriesIndexRemoval::Damaged),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, Error::RegionBusy { .. }));

        engine
            .handle_request(region_id, build_series_index_request())
            .await
            .unwrap();
        assert!(
            region.version().ssts.levels()[0].files[&uncovered_id]
                .meta_ref()
                .series_index_covered()
        );
        engine.stop().await.unwrap();
    }

    #[test]
    fn test_pick_index_merge_rotates_between_buckets() {
        use common_time::Timestamp;

        let file = |id, first, last| {
            let meta = crate::sst::file::FileMeta {
                file_id: FileId::from_bytes([id; 16]),
                file_size: 1024,
                time_range: (Timestamp::new_second(first), Timestamp::new_second(last)),
                ..Default::default()
            };
            FileHandle::new(meta, crate::test_util::new_noop_file_purger())
        };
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

    #[tokio::test]
    async fn test_manual_build_checks_both_indexes_and_retires_unreferenced() {
        use store_api::region_request::RegionTruncateRequest;

        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                schedule_compaction_after_edit: false,
                experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                ..Default::default()
            })
            .await;
        let id = RegionId::new(1024, 0);
        engine
            .handle_request(
                id,
                RegionRequest::Create(sparse_metric_create_request("narthex")),
            )
            .await
            .unwrap();
        let region = engine.get_region(id).unwrap();
        flush_sample(&engine, &region, "first", 1000).await;
        flush_sample(
            &engine,
            &region,
            "second",
            INDEX_BUCKET_SECONDS * 1000 + 1000,
        )
        .await;
        let version = region.version();
        let mut indexes = version.ssts.series_indexes().values().collect::<Vec<_>>();
        indexes.sort_unstable_by_key(|index| index.meta_ref().file_id);
        let [healthy, damaged] = indexes.as_slice() else {
            panic!("expected two series indexes")
        };
        let healthy_id = healthy.meta_ref().file_id;
        let damaged_id = damaged.meta_ref().file_id;
        let damaged_range = damaged.time_range();
        let object = damaged
            .meta_ref()
            .narthex_objects(&region.access_layer.build_region_dir(id))
            .unwrap()
            .pop()
            .unwrap();
        region
            .access_layer
            .object_store()
            .delete(&object.path)
            .await
            .unwrap();
        engine
            .handle_request(id, build_series_index_request())
            .await
            .unwrap();
        let repaired = region.version();
        assert_eq!(repaired.ssts.series_indexes().len(), 2);
        assert!(repaired.ssts.series_indexes().contains_key(&healthy_id));
        assert!(!repaired.ssts.series_indexes().contains_key(&damaged_id));
        assert!(
            repaired
                .ssts
                .levels()
                .iter()
                .flat_map(|level| level.files.values())
                .all(|file| file.meta_ref().series_index_covered())
        );

        engine
            .handle_request(
                id,
                RegionRequest::Truncate(RegionTruncateRequest::ByTimeRanges {
                    time_ranges: vec![damaged_range],
                }),
            )
            .await
            .unwrap();
        assert_eq!(region.version().ssts.series_indexes().len(), 2);
        engine
            .handle_request(id, build_series_index_request())
            .await
            .unwrap();
        let current = region.version();
        assert_eq!(current.ssts.series_indexes().len(), 1);
        assert!(current.ssts.series_indexes().contains_key(&healthy_id));
        assert!(
            current.ssts.levels()[0]
                .files
                .values()
                .all(|file| file.meta_ref().series_index_covered())
        );
        engine.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_periodic_repair_restores_lost_index_coverage() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_series_index_maintenance_interval: Duration::from_millis(100),
                experimental_series_index_grace_period: Duration::ZERO,
                ..Default::default()
            })
            .await;
        let id = RegionId::new(1024, 0);
        engine
            .handle_request(
                id,
                RegionRequest::Create(sparse_metric_create_request("narthex")),
            )
            .await
            .unwrap();
        let region = engine.get_region(id).unwrap();
        flush_sample(&engine, &region, "repair", 1000).await;
        let pinned = region.version();
        let index = pinned.ssts.series_indexes().values().next().unwrap();
        let objects = index
            .meta_ref()
            .narthex_objects(&region.access_layer.build_region_dir(id))
            .unwrap();
        region
            .access_layer
            .object_store()
            .delete(&objects.last().unwrap().path)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let current = region.version();
                if current.ssts.series_indexes().len() == 1
                    && !current
                        .ssts
                        .series_indexes()
                        .contains_key(&index.meta_ref().file_id)
                    && current.ssts.levels()[0]
                        .files
                        .values()
                        .next()
                        .unwrap()
                        .meta_ref()
                        .series_index_covered()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        engine.stop().await.unwrap();
    }
}
