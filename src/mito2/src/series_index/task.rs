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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common_meta::key::SchemaMetadataManagerRef;
use common_telemetry::{info, warn};
use common_time::{TimeToLive, Timestamp};
use snafu::{ResultExt, ensure};
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{FileId, RegionId};
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::compaction::find_dynamic_options;
use crate::error::{
    BuildIndexAsyncSnafu, Error, InvalidRequestSnafu, RegionBusySnafu, Result, UnexpectedSnafu,
    WorkerStoppedSnafu,
};
use crate::manifest::action::RegionEdit;
use crate::metrics::SERIES_INDEX_FAILURES_TOTAL;
use crate::region::{MitoRegion, MitoRegionRef, RegionMapRef};
use crate::request::{
    BackgroundNotify, RegionEditOutcome, RegionEditResult, Waiters, WorkerRequest,
    WorkerRequestWithTime,
};
use crate::series_index::is_sparse_metric_metadata;
use crate::sst::file::{FileHandle, FileMeta, FileTimeRange, RegionFileId, overlaps};
use crate::sst::index::IndexBuildType;
use crate::sst::index::handler::PlanContext;
use crate::sst::index::registry::IndexRegistryRef;
use crate::sst::narthex::{self, SeriesIndexMode};
use crate::time_provider::TimeProviderRef;

#[derive(Clone, Copy, PartialEq, Eq)]
enum MaintenanceTrigger {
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
    schema_metadata_manager: SchemaMetadataManagerRef,
    state: Arc<SeriesIndexTaskState>,
    receiver: Receiver<SeriesIndexCommand>,
    registry: IndexRegistryRef,
    interval: Duration,
    time_provider: TimeProviderRef,
) -> JoinHandle<()> {
    common_runtime::spawn_compact(async move {
        SeriesIndexTask {
            write_cache,
            worker_id,
            regions,
            schema_metadata_manager,
            failed_merge: HashMap::new(),
            state,
            receiver,
            registry,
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
    schema_metadata_manager: SchemaMetadataManagerRef,
    /// Resume after a failed merge write on the next pass. Holds no reader pins.
    failed_merge: HashMap<RegionId, MergeRank>,
    worker_id: u32,
    state: Arc<SeriesIndexTaskState>,
    receiver: Receiver<SeriesIndexCommand>,
    registry: IndexRegistryRef,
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

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct MergeRank {
    total_bytes: u128,
    file_ids: [FileId; MERGE_FAN_IN],
}

/// Picks the lowest-ranked mergeable window, wrapping around after a failed rank.
/// `partition_expr` is the region's current partition expression as JSON.
/// Current indexed files must share index coverage; inherited and unindexed
/// files form a separate group.
fn pick_index_merge<'a>(
    files: impl Iterator<Item = &'a FileHandle>,
    partition_expr: Option<&str>,
    after: Option<MergeRank>,
) -> Result<Option<(MergeRank, [FileHandle; MERGE_FAN_IN])>> {
    let mut files = files
        .filter_map(|file| index_bucket(file).map(|bucket| (bucket, file)))
        .collect::<Vec<_>>();
    files.sort_unstable_by_key(|(bucket, file)| (*bucket, file.size(), file.meta_ref().file_id));
    // Retries need all groups, including those interleaved in size order.
    if after.is_none() {
        let Some((rank, inputs)) = pick_group(&files, None) else {
            return Ok(None);
        };
        let first = inputs[0].meta_ref();
        if inputs[1..].iter().all(|file| {
            let meta = file.meta_ref();
            meta.partition_expr == first.partition_expr
                && meta.available_indexes == first.available_indexes
                && meta.indexes == first.indexes
        }) {
            return Ok(Some((rank, inputs.map(Clone::clone))));
        }
    }

    // A single inherited or unindexed input can strip all sidecars from the
    // output. Keep those files mergeable, but apart from current indexes.
    // Each group retains the original bucket, size and file ID order.
    let expected_partition_expr = crate::region::parse_partition_expr(partition_expr)?;
    let mut groups = BTreeMap::new();
    for (bucket, file) in files {
        let meta = file.meta_ref();
        let coverage = (meta.exists_index()
            && meta.partition_expr.as_deref() == expected_partition_expr.as_ref())
        .then_some((&meta.available_indexes, &meta.indexes));
        groups
            .entry(coverage)
            .or_insert_with(Vec::new)
            .push((bucket, file));
    }
    Ok(groups
        .values()
        .filter_map(|group| pick_group(group, after))
        .min_by_key(|(rank, _)| (after.is_some_and(|last| *rank <= last), *rank))
        .map(|(rank, inputs)| (rank, inputs.map(Clone::clone))))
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

/// Rebuilds the entire connected component of the stale index so no retained
/// index counts the same rows when a sample file spans multiple index ranges.
fn rebuild_range<'a>(
    files: impl Iterator<Item = &'a FileHandle>,
    stale: &FileHandle,
) -> (FileTimeRange, Vec<FileHandle>) {
    let mut ordered: Vec<_> = files.collect();
    ordered.sort_unstable_by_key(|file| file.time_range().0);
    let target = stale.time_range().0;
    let mut range = ordered[0].time_range();
    let mut start = 0;
    let mut end = ordered.len();
    for (i, file) in ordered.iter().enumerate().skip(1) {
        let next = file.time_range();
        if next.0 > range.1 {
            if range.1 >= target {
                end = i;
                break;
            }
            start = i;
            range = next;
        } else {
            range.1 = range.1.max(next.1);
        }
    }
    (
        range,
        ordered[start..end].iter().map(|f| (*f).clone()).collect(),
    )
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
        region.version().ensure_no_pending_tails()?;
        self.merge_indexes(&region, MaintenanceTrigger::Manual)
            .await?;
        self.validate_manual_region(&region)
    }

    /// Flush wakes never read samples. Periodic and manual maintenance give
    /// missing coverage priority so continuous flushes cannot starve a rebuild.
    async fn merge_indexes(
        &mut self,
        region: &MitoRegionRef,
        trigger: MaintenanceTrigger,
    ) -> Result<()> {
        let version = region.version();
        let ssts = version.ssts.clone();
        let metadata = version.metadata.clone();
        let truncated = version.truncated_entry_id;
        let index_options = version.options.index_options.clone();
        drop(version);
        let files = ssts.series_indexes();
        let after = self.failed_merge.remove(&region.region_id);
        let picked = if files.len() >= MERGE_FAN_IN {
            pick_index_merge(files.values(), metadata.partition_expr.as_deref(), after)?
        } else {
            None
        };
        if picked.is_none() && (trigger == MaintenanceTrigger::Flush || files.is_empty()) {
            return Ok(());
        }
        let region_id = region.region_id;
        let scope = crate::region::parse_partition_expr(metadata.partition_expr.as_deref())?
            .map(Into::into);
        let plan =
            self.registry
                .plan_series_indexes(&metadata, &index_options, IndexBuildType::Compact);
        plan.check_success()
            .context(BuildIndexAsyncSnafu { region_id })?;
        let current = |file: &FileMeta, replay: bool| {
            let context = PlanContext {
                metadata: &metadata,
                index_options: &index_options,
                build_type: IndexBuildType::Compact,
                existing_indexes: &file.indexes,
            };
            file.partition_expr == scope
                && plan.planned().iter().all(|p| {
                    !(p.supports_series_updates() || (replay && p.supports_sample_updates()))
                        || p.is_current(file, &context)
                })
        };
        let replay = trigger != MaintenanceTrigger::Flush
            && plan.planned().iter().any(|p| p.supports_sample_updates());
        let stale = if replay || picked.is_none() {
            files
                .values()
                .find(|file| !current(file.meta_ref(), replay))
        } else {
            None
        };
        let (inputs, rank, rebuild) = if replay && let Some(stale) = stale {
            let (range, inputs) = rebuild_range(files.values(), stale);
            let samples = ssts
                .levels()
                .iter()
                .flat_map(|level| level.files())
                .filter(|file| overlaps(&range, &file.time_range()))
                .cloned()
                .collect::<Vec<_>>();
            (inputs, None, Some((range, samples)))
        } else if let Some((rank, group)) = picked {
            (Vec::from(group), Some(rank), None)
        } else if let Some(stale) = stale {
            (vec![stale.clone()], None, None)
        } else {
            return Ok(());
        };
        let metas = inputs.iter().map(FileHandle::meta_ref);
        if trigger == MaintenanceTrigger::Manual {
            self.registry
                .validate_required_kinds(&metadata, metas)
                .context(crate::error::ExternalSnafu {
                    context: "series index maintenance",
                })?;
        } else {
            // Like sample compaction, background merges must progress after a downgrade.
            self.registry
                .warn_missing_compaction_handlers(&metadata, metas);
        }
        drop(ssts);
        let id = RegionFileId::new(region_id, FileId::random());
        let layer = &region.access_layer;
        let mode = if rebuild.is_some() {
            SeriesIndexMode::ReplaySamples
        } else if inputs.iter().all(|file| {
            let meta = file.meta_ref();
            meta.partition_expr == scope && meta.exists_index()
        }) {
            SeriesIndexMode::ReuseSidecars(&inputs)
        } else {
            SeriesIndexMode::WeightedKeysOnly
        };
        let mut indexer = narthex::series_indexer(
            layer,
            metadata.clone(),
            index_options.clone(),
            plan.clone(),
            mode,
            id,
        )
        .await;
        let result = if let Some((range, samples)) = &rebuild {
            if samples.is_empty() {
                Ok(None)
            } else {
                narthex::rebuild_series(
                    layer,
                    self.write_cache.as_ref(),
                    metadata.clone(),
                    id.file_id(),
                    narthex::SeriesRebuild {
                        range: *range,
                        plan: &plan,
                        samples,
                    },
                    &mut indexer,
                )
                .await
            }
        } else {
            narthex::merge_series(
                layer,
                self.write_cache.as_ref(),
                metadata.clone(),
                &inputs,
                id.file_id(),
                scope.as_ref(),
                &mut indexer,
            )
            .await
        };
        let mut additions = Vec::new();
        match result {
            Ok(Some(mut file)) => {
                file.partition_expr = scope.clone();
                let output = indexer.finish().await;
                let result = output.apply_to(&mut file).and_then(|_| {
                    indexer
                        .check_success()
                        .context(BuildIndexAsyncSnafu { region_id })?;
                    ensure!(
                        current(&file, rebuild.is_some()),
                        UnexpectedSnafu {
                            reason: format!(
                                "incomplete series index coverage for region {region_id}"
                            )
                        }
                    );
                    Ok(())
                });
                if let Err(error) = result {
                    FileHandle::new(file, region.file_purger.clone()).mark_deleted();
                    return Err(error);
                }
                additions.push(file.into());
            }
            Ok(None) => indexer.abort().await,
            Err(error) => {
                indexer.abort().await;
                if let Some(rank) = rank {
                    self.failed_merge.insert(region_id, rank);
                }
                SERIES_INDEX_FAILURES_TOTAL
                    .with_label_values(&["merge", "write"])
                    .inc();
                return Err(error);
            }
        }
        let edit = RegionEdit {
            series_indexes_to_add: additions,
            series_indexes_to_remove: inputs.iter().map(FileHandle::file_id).collect(),
            ..Default::default()
        };
        let samples = rebuild
            .as_ref()
            .map_or(&[][..], |(_, files)| files.as_slice());
        self.publish(region, truncated, &metadata, edit, &inputs, samples)
            .await?;
        self.state.wake(region_id);
        Ok(())
    }

    async fn region_ttl(&self, region: &MitoRegion) -> TimeToLive {
        let options = region.version().options.clone();
        match find_dynamic_options(region.region_id, &options, &self.schema_metadata_manager).await
        {
            Ok((_, ttl)) => ttl,
            Err(error) => {
                warn!(error; "Failed to get TTL for series indexes in region {}", region.region_id);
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
        let expired: Vec<_> = version
            .ssts
            .series_indexes()
            .values()
            .filter(|file| file.is_expired(&now, &ttl))
            .cloned()
            .collect();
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
        self.publish(region, truncated, &metadata, edit, &expired, &[])
            .await
    }

    async fn publish(
        &self,
        region: &MitoRegionRef,
        truncated: Option<crate::wal::EntryId>,
        metadata: &RegionMetadataRef,
        mut edit: RegionEdit,
        inputs: &[FileHandle],
        samples: &[FileHandle],
    ) -> Result<()> {
        region.manifest_ctx.intern_edit_partition_exprs(&mut edit);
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
            .publish_series_indexes(&edit, truncated, metadata, inputs, samples)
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
        for region in self.regions.list_regions() {
            if !self.state.is_running() {
                break;
            }
            self.maintain_region(region, true).await;
        }
    }

    async fn maintain_region(&mut self, region: MitoRegionRef, periodic: bool) {
        let version = region.version();
        // Ordinary edits may add series indexes, but publication revalidates the pinned
        // inputs against the manifest under the manifest write lock. Staged edits publish
        // to another manifest and are excluded by the stored edit kind.
        if version.options.sst_format != Some(crate::sst::FormatType::Narthex)
            || version.has_pending_tails()
            || !region.can_run_series_index_maintenance()
            || region.manifest_ctx.awaits_leader_lease()
            || !self.state.is_running()
        {
            return;
        }
        drop(version);
        let region_id = region.region_id;
        let trigger = if periodic {
            let ttl = self.region_ttl(&region).await;
            if let Err(error) = self.expire_indexes(&region, ttl).await {
                warn!(error; "Failed to expire series indexes in region {region_id}");
            }
            MaintenanceTrigger::Periodic
        } else {
            MaintenanceTrigger::Flush
        };
        if let Err(error) = self.merge_indexes(&region, trigger).await {
            warn!(error; "Failed to compact series indexes in region {region_id}");
        }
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
    use crate::sst::index::registry::IndexRegistry;
    use crate::test_util::sst_util::new_sparse_primary_key;
    use crate::test_util::{
        TestEnv, build_series_index_request, flush_region, sparse_metric_create_request,
        sparse_metric_put,
    };
    use crate::time_provider::StdTimeProvider;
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

    #[test]
    fn test_rebuild_range_includes_transitive_overlaps() {
        let ts = Timestamp::new_millisecond;
        let file = |first, last| {
            FileHandle::new(
                FileMeta {
                    file_id: FileId::random(),
                    time_range: (ts(first), ts(last)),
                    ..Default::default()
                },
                crate::test_util::new_noop_file_purger(),
            )
        };
        let files = [
            file(8, 10),
            file(11, 12),
            file(3, 4),
            file(0, 1),
            file(2, 6),
            file(6, 8),
        ];
        let (range, inputs) = rebuild_range(files.iter(), &files[2]);
        assert_eq!(range, (ts(2), ts(10)));
        assert_eq!(
            inputs
                .iter()
                .map(FileHandle::time_range)
                .collect::<Vec<_>>(),
            [4, 2, 5, 0].map(|i| files[i].time_range())
        );
    }

    #[test]
    fn test_pick_index_merge_preserves_current_coverage() {
        use datatypes::value::Value;
        use partition::expr::col;

        use crate::sst::file::{ColumnIndexMetadata, FileMeta, IndexType};

        let scope = col("shard").lt(Value::UInt32(1));
        let json = scope.as_json_str().unwrap();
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
        let columns = &[0, 1];
        let files = [
            file(1, true, columns),
            file(3, true, columns),
            file(5, true, columns),
            file(2, false, columns),
            file(4, true, &[]),
            file(6, true, &[0, 2]),
            file(7, true, columns),
            file(8, false, columns),
            file(9, true, &[]),
        ];
        let partial = file(10, true, &[0]);
        for other in [&files[3], &files[4], &files[5], &partial] {
            assert!(
                pick_index_merge(files[..3].iter().chain([other]), Some(&json), None)
                    .unwrap()
                    .is_none()
            );
        }
        let (first, inputs) = pick_index_merge(files.iter(), Some(&json), None)
            .unwrap()
            .unwrap();
        assert_eq!(
            inputs.map(|file| file.meta_ref().file_id.as_bytes()[0]),
            [1, 3, 5, 7]
        );
        let (_, inputs) = pick_index_merge(files.iter(), Some(&json), Some(first))
            .unwrap()
            .unwrap();
        assert_eq!(
            inputs.map(|file| file.meta_ref().file_id.as_bytes()[0]),
            [2, 4, 8, 9]
        );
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
        assert!(
            pick_index_merge(mixed.iter(), None, None)
                .unwrap()
                .is_none()
        );
        let mut files = (1..=4).map(|id| file(id, -1, -1)).collect::<Vec<_>>();
        files.extend((5..=8).map(|id| file(id, bucket, bucket + 1)));
        files.push(file(0, -1, bucket));
        let (first, inputs) = pick_index_merge(files.iter(), None, None).unwrap().unwrap();
        assert_eq!(
            inputs.map(|file| file.meta_ref().file_id.as_bytes()[0]),
            [1, 2, 3, 4]
        );
        let (second, inputs) = pick_index_merge(files.iter(), None, Some(first))
            .unwrap()
            .unwrap();
        assert_eq!(
            inputs.map(|file| file.meta_ref().file_id.as_bytes()[0]),
            [5, 6, 7, 8]
        );
        assert!(
            pick_index_merge(files.iter(), None, Some(second))
                .unwrap()
                .unwrap()
                .0
                == first
        );
    }

    #[tokio::test]
    async fn test_maintain_region_skips_awaiting_leader_lease() {
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine(MitoConfig {
                experimental_series_index_maintenance_interval: Duration::from_secs(3600),
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        engine
            .handle_request(
                region_id,
                RegionRequest::Create(sparse_metric_create_request("narthex")),
            )
            .await
            .unwrap();
        let region = engine.get_region(region_id).unwrap();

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

        let (state, receiver) = SeriesIndexTaskState::new(0, 1);
        let regions = Arc::new(RegionMap::default());
        regions.insert_region(region.clone());
        let mut task = SeriesIndexTask {
            write_cache: None,
            regions,
            schema_metadata_manager: env.get_schema_metadata_manager(),
            failed_merge: std::collections::HashMap::new(),
            worker_id: 0,
            state: Arc::new(state),
            receiver,
            registry: Arc::new(IndexRegistry::from_config(&MitoConfig::default(), None).unwrap()),
            interval: Duration::from_secs(60),
            time_provider: Arc::new(StdTimeProvider),
        };

        region
            .manifest_ctx
            .start_leader_lease_wait_for_test(region_id, None);
        assert!(region.manifest_ctx.awaits_leader_lease());
        task.maintain_region(region.clone(), false).await;
        assert!(task.failed_merge.is_empty());

        region
            .manifest_ctx
            .record_leader_lease(std::time::Instant::now());
        assert!(!region.manifest_ctx.awaits_leader_lease());
        task.maintain_region(region.clone(), false).await;
        assert!(task.failed_merge.contains_key(&region_id));

        engine.stop().await.unwrap();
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
        flush_sample(&engine, &region, "old", now).await;
        let old = region
            .version()
            .ssts
            .series_indexes()
            .values()
            .next()
            .unwrap()
            .clone();
        flush_sample(&engine, &region, "new", now + 3 * hour_ms).await;
        let path = old
            .meta_ref()
            .file_path(region.access_layer.table_dir(), region.path_type());
        clock.set_now(now + 2 * hour_ms);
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
}
