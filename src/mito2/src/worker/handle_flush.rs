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

//! Handling flush related requests.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};

use common_base::readable_size::ReadableSize;
use common_telemetry::{debug, error, info};
use snafu::ResultExt;
use store_api::logstore::LogStore;
use store_api::region_request::{RegionFlushReason, RegionFlushRequest};
use store_api::storage::RegionId;

use crate::config::{IndexBuildMode, MitoConfig};
use crate::error::{FlushRegionSnafu, RegionBusySnafu, RegionNotFoundSnafu, Result};
use crate::flush::{FlushReason, MemtableSstWriter, RegionFlushTask};
use crate::region::version::VersionRef;
use crate::region::{Admission, MitoRegion, MitoRegionRef, RegionAction};
use crate::request::{BuildIndexRequest, FlushFailed, FlushFinished, OnFailure, OptionOutputTx};
use crate::sst::index::IndexBuildType;
use crate::wal::WalRelease;
use crate::worker::RegionWorkerLoop;

#[derive(Debug, Default)]
pub(crate) struct RegionWriteBufferPressure {
    pub(crate) stalled_region_ids: HashSet<RegionId>,
    pub(crate) rejected_region_ids: HashSet<RegionId>,
}

/// Staging regions of a node that have received writes.
///
/// Workers share it to bound the memtables that stay unflushed until staging ends.
#[derive(Debug, Default)]
pub(crate) struct StagingRegions {
    regions: Mutex<HashMap<RegionId, Weak<MitoRegion>>>,
}

pub(crate) type StagingRegionsRef = Arc<StagingRegions>;

impl StagingRegions {
    /// Records `region` and returns the memtable usage of the regions still in staging and the
    /// size of their writes in flight.
    fn record_and_staging_usage(&self, region: &MitoRegionRef) -> usize {
        let mut regions = self.regions.lock().unwrap();
        regions.insert(region.region_id, Arc::downgrade(region));
        let mut usage = 0;
        regions.retain(|_, region| match region.upgrade() {
            Some(region) if region.in_staging_session() => {
                usage += region.region_stats.inflight_write_bytes();
                usage += region_memtable_usage(&region.version());
                true
            }
            _ => false,
        });
        usage
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct RegionWriteBufferStatus {
    should_flush: bool,
    should_stall: bool,
    should_reject: bool,
}

fn resolve_flush_reason(
    request_reason: Option<RegionFlushReason>,
    is_downgrading: bool,
) -> FlushReason {
    match request_reason {
        Some(reason) => FlushReason::from(reason),
        None if is_downgrading => FlushReason::Downgrading,
        None => FlushReason::Manual,
    }
}

impl<S: LogStore> RegionWorkerLoop<S> {
    /// Pressure and periodic checks share the same state and drop fence.
    fn can_start_background_flush(&self, region: &MitoRegion) -> bool {
        !self.request_queue.has_drop(region.region_id)
            && matches!(
                region
                    .state()
                    .admission(region.region_id, RegionAction::BackgroundFlush),
                Admission::Proceed
            )
    }

    /// On region flush job failed.
    pub(crate) async fn handle_flush_failed(&mut self, region_id: RegionId, request: FlushFailed) {
        let pending_ddls = self
            .flush_scheduler
            .on_flush_failed(region_id, request.err.clone());
        for sender in request.senders {
            sender.send(Err(request.err.clone()).context(FlushRegionSnafu { region_id }));
        }
        if !pending_ddls.is_empty() {
            info!(
                "Flush terminated for region {}, handling {} pending lifecycle DDL requests",
                region_id,
                pending_ddls.len()
            );
            Self::resume_ddls(pending_ddls);
            self.dispatch_pending_region_requests(region_id).await;
        }
        // Maybe flush worker again.
        self.maybe_flush_worker();

        // Handle stalled requests.
        self.handle_stalled_requests().await;
    }

    /// Checks whether the engine reaches flush threshold. If so, finds regions in this
    /// worker to flush.
    pub(crate) fn maybe_flush_worker(&mut self) {
        if !self.write_buffer_manager.should_flush_engine() {
            debug!("No need to flush worker");
            // No need to flush worker.
            return;
        }

        // If the engine needs flush, each worker will find some regions to flush. We might
        // flush more memory than expect but it should be acceptable.
        if let Err(e) = self.flush_regions_on_engine_full() {
            error!(e; "Failed to flush worker");
        }
    }

    /// Finds some regions to flush to reduce write buffer usage.
    fn flush_regions_on_engine_full(&mut self) -> Result<()> {
        let regions = self.regions.list_regions();
        let now = self.time_provider.current_time_millis();
        let mut pending_regions = vec![];

        for region in &regions {
            if self.flush_scheduler.is_flush_requested(region.region_id)
                || !self.can_start_background_flush(region)
                || region.defers_background_flush()
            {
                // Already flushing, not writable, staging, whose rows must stay in the WAL, or
                // awaiting its Leader lease, which it needs to commit a flush.
                continue;
            }

            let version = region.version();
            let region_memtable_size = region_memtable_usage(&version);

            let auto_flush_interval = version
                .options
                .auto_flush_interval_or(self.config.auto_flush_interval);
            let min_last_flush_time = now.saturating_sub(
                auto_flush_interval
                    .as_millis()
                    .try_into()
                    .unwrap_or(i64::MAX),
            );

            if region.last_flush_millis() < min_last_flush_time {
                // If flush time of this region is earlier than `min_last_flush_time`, we can flush this region.
                let task =
                    self.new_flush_task(region, FlushReason::EngineFull, None, self.config.clone());
                self.flush_scheduler.schedule_flush(
                    region.region_id,
                    &region.version_control,
                    task,
                )?;
            } else if region_memtable_size > 0 {
                // We should only consider regions with memtable size > 0 to flush.
                pending_regions.push((region, region_memtable_size));
            }
        }
        pending_regions.sort_unstable_by_key(|(_, size)| std::cmp::Reverse(*size));
        // The flush target is the mutable memtable limit (half of the global buffer).
        // When memory is full, we aggressively flush regions until usage drops below this target,
        // not just below the full limit.
        let target_memory_usage = self.write_buffer_manager.flush_limit();
        let mut memory_usage = self.write_buffer_manager.memory_usage();

        #[cfg(test)]
        {
            debug!(
                "Flushing regions on engine full, target memory usage: {}, memory usage: {}, pending regions: {:?}",
                target_memory_usage,
                memory_usage,
                pending_regions
                    .iter()
                    .map(|(region, mem_size)| (region.region_id, mem_size))
                    .collect::<Vec<_>>()
            );
        }
        // Iterate over pending regions in descending order of their memory size and schedule flush tasks
        // for each region until the overall memory usage drops below the flush limit.
        for (region, region_mem_size) in pending_regions.into_iter() {
            // Make sure the first region is always flushed.
            if memory_usage < target_memory_usage {
                // Stop flushing regions if memory usage is already below the flush limit
                break;
            }
            let task =
                self.new_flush_task(region, FlushReason::EngineFull, None, self.config.clone());
            debug!("Scheduling flush task for region {}", region.region_id);
            // Schedule a flush task for the current region
            self.flush_scheduler
                .schedule_flush(region.region_id, &region.version_control, task)?;
            // Reduce memory usage by the region's size, ensuring it doesn't go negative
            memory_usage = memory_usage.saturating_sub(region_mem_size);
        }

        Ok(())
    }

    /// Flushes write regions that exceed their flush threshold and returns region pressure.
    pub(crate) fn maybe_flush_write_regions(
        &mut self,
        region_ids: HashSet<RegionId>,
    ) -> RegionWriteBufferPressure {
        let mut pressure = RegionWriteBufferPressure::default();

        for region_id in region_ids {
            let Some(region) = self.regions.get_region(region_id) else {
                continue;
            };
            if !region.is_staging() && !self.can_start_background_flush(&region) {
                continue;
            }

            let status = region_write_buffer_status(
                &region.version(),
                self.config.default_region_write_buffer_size,
                region.region_stats.inflight_write_bytes(),
                self.stalled_requests.estimated_size(&region_id),
            );

            if region.is_staging() {
                // Staging regions don't flush, so waiting would not release their memory. Writes
                // are rejected at twice the region limit or at half of the engine's flush limit,
                // which reserves memory headroom for other regions.
                let staging_usage = self.staging_regions.record_and_staging_usage(&region);
                if status.should_reject
                    || staging_usage >= self.write_buffer_manager.flush_limit() / 2
                {
                    pressure.rejected_region_ids.insert(region_id);
                }
                continue;
            }

            // A region that awaits its Leader lease cannot commit a flush yet, so it rejects the
            // writes it would stall, from its write buffer on: only the lease would release them.
            if region.state_control().awaits_leader_lease() {
                if status.should_stall || status.should_reject {
                    pressure.rejected_region_ids.insert(region_id);
                }
                continue;
            }

            if status.should_flush && !self.flush_scheduler.is_flush_requested(region.region_id) {
                let task = self.new_flush_task(
                    &region,
                    FlushReason::RegionFull,
                    None,
                    self.config.clone(),
                );
                if let Err(e) = self.flush_scheduler.schedule_flush(
                    region.region_id,
                    &region.version_control,
                    task,
                ) {
                    error!(e; "Failed to schedule flush task for region {}", region.region_id);
                }
            }

            if status.should_reject {
                pressure.rejected_region_ids.insert(region_id);
            } else if status.should_stall {
                pressure.stalled_region_ids.insert(region_id);
            }
        }

        pressure
    }

    /// Creates a flush task with specific `reason` for the `region`.
    pub(crate) fn new_flush_task(
        &self,
        region: &MitoRegionRef,
        reason: FlushReason,
        row_group_size: Option<usize>,
        engine_config: Arc<MitoConfig>,
    ) -> RegionFlushTask {
        RegionFlushTask {
            region_id: region.region_id,
            reason,
            senders: Vec::new(),
            request_sender: self.sender.clone(),
            listener: self.listener.clone(),
            manifest_ctx: region.manifest_ctx.clone(),
            sst_writer: MemtableSstWriter::new_flush(
                region,
                reason,
                row_group_size,
                engine_config,
                self.cache_manager.clone(),
                self.flush_semaphore.clone(),
                self.series_index_cache.clone(),
                Some(self.schema_metadata_manager.clone()),
            )
            .with_index_provider(self.plugins.get()),
            durability_barrier: self
                .wal
                .durability_barrier(region.region_id, &region.provider),
        }
    }
}

pub(crate) fn region_memtable_usage(version: &VersionRef) -> usize {
    version.memtables.mutable_usage() + version.memtables.immutables_usage()
}

pub(crate) fn region_write_buffer_size(
    version: &VersionRef,
    default_region_write_buffer_size: ReadableSize,
) -> Option<usize> {
    let size = version
        .options
        .write_buffer_size
        .unwrap_or(default_region_write_buffer_size);
    (size.as_bytes() > 0).then_some(size.as_bytes() as usize)
}

/// Returns the pressure state of a region's write buffer. Writes in flight add to the pressure
/// that stalls and rejects writes. They do not trigger a flush, which cannot release them yet.
fn region_write_buffer_status(
    version: &VersionRef,
    default_region_write_buffer_size: ReadableSize,
    inflight_size: usize,
    stalled_request_size: usize,
) -> RegionWriteBufferStatus {
    let Some(write_buffer_size) =
        region_write_buffer_size(version, default_region_write_buffer_size)
    else {
        return RegionWriteBufferStatus::default();
    };

    let mutable_usage = version.memtables.mutable_usage();
    let memory_usage = mutable_usage + version.memtables.immutables_usage();
    region_write_buffer_status_from_usage(
        write_buffer_size,
        mutable_usage,
        memory_usage,
        inflight_size,
        stalled_request_size,
    )
}

fn region_write_buffer_status_from_usage(
    write_buffer_size: usize,
    mutable_usage: usize,
    memory_usage: usize,
    inflight_size: usize,
    stalled_request_size: usize,
) -> RegionWriteBufferStatus {
    let mutable_limit = std::cmp::max(1, write_buffer_size / 2);
    let admitted_usage = memory_usage.saturating_add(inflight_size);
    let should_stall = admitted_usage >= write_buffer_size;
    let reject_limit = write_buffer_size.saturating_mul(2);
    let should_reject = admitted_usage.saturating_add(stalled_request_size) >= reject_limit;

    RegionWriteBufferStatus {
        should_flush: mutable_usage >= mutable_limit || memory_usage >= write_buffer_size,
        should_stall,
        should_reject,
    }
}

impl<S: LogStore> RegionWorkerLoop<S> {
    /// Handles manual flush request.
    pub(crate) fn handle_flush_request(
        &mut self,
        region_id: RegionId,
        request: RegionFlushRequest,
        sender: OptionOutputTx,
    ) {
        let region = match self.get_region_for_action(region_id, RegionAction::Flush) {
            Ok(region) => region,
            Err(e) => {
                sender.send(Err(e));
                return;
            }
        };

        if request.reason == Some(RegionFlushReason::Repartition)
            && let Err(e) = region.version().ensure_no_pending_tails()
        {
            sender.send(Err(e));
            return;
        }

        // Even an empty flush advances the WAL watermark before skipping task creation.
        self.update_topic_latest_entry_id(&region);
        if region.version().memtables.is_empty() {
            sender.send(Ok(0));
            return;
        }

        // A staging region must keep its WAL until staging ends, and a region that awaits its
        // Leader lease cannot commit a flush before it is downgraded, so they flush nothing.
        if region.is_staging() || region.state_control().is_commit_blocked_by_lease_wait() {
            sender.send(match request.reason {
                // These only ask to advance the flushed position, which can wait.
                Some(RegionFlushReason::RegionMigration | RegionFlushReason::RemoteWalPrune) => {
                    Ok(0)
                }
                _ => RegionBusySnafu { region_id }.fail(),
            });
            return;
        }

        if request.reason == Some(RegionFlushReason::Downgrading) && !region.downgrade_needs_flush()
        {
            sender.send(Ok(0));
            return;
        }

        let reason = resolve_flush_reason(request.reason, region.is_downgrading());
        let mut task =
            self.new_flush_task(&region, reason, request.row_group_size, self.config.clone());
        task.push_sender(sender);
        if let Err(e) =
            self.flush_scheduler
                .schedule_flush(region.region_id, &region.version_control, task)
        {
            error!(e; "Failed to schedule flush task for region {}", region.region_id);
        }
    }

    /// Flushes locally writable candidates selected by the WAL.
    pub(crate) fn flush_for_wal_pressure(&mut self, candidates: &[RegionId]) -> Result<()> {
        let node_id = self.file_ref_manager.node_id();
        for &region_id in candidates.iter() {
            let Some(region) = self.regions.get_region(region_id) else {
                continue;
            };
            let version = region.version();
            // A flush cannot move the WAL release of a region past one of this node's tails.
            let release_capped = version.pending_tails.iter().any(|tail| {
                Some(tail.node_id) == node_id && tail.after <= version.flushed_entry_id
            });
            if !self.can_start_background_flush(&region)
                || region.defers_background_flush()
                || self.flush_scheduler.is_flush_requested(region_id)
                || region_memtable_usage(&version) == 0
                || release_capped
            {
                continue;
            }
            let task =
                self.new_flush_task(&region, FlushReason::WalPressure, None, self.config.clone());
            self.flush_scheduler
                .schedule_flush(region_id, &region.version_control, task)?;
        }
        Ok(())
    }

    /// Flushes regions periodically.
    pub(crate) fn flush_periodically(&mut self) -> Result<()> {
        let regions = self.regions.list_regions();
        let now = self.time_provider.current_time_millis();

        for region in &regions {
            if self.flush_scheduler.is_flush_requested(region.region_id)
                || (!region.is_staging() && !self.can_start_background_flush(region))
            {
                // Already flushing or not writable.
                continue;
            }
            self.update_topic_latest_entry_id(region);
            // A staging region, whose rows must stay in the WAL until staging ends, or a region
            // that awaits its Leader lease, which it needs to commit a flush, pins its topic's
            // prune point while it has rows in the WAL: the update above only keeps the id fresh
            // while a replay of the region needs no WAL entry.
            if region.defers_background_flush() {
                continue;
            }

            let auto_flush_interval = region
                .version()
                .options
                .auto_flush_interval_or(self.config.auto_flush_interval);
            let min_last_flush_time = now.saturating_sub(
                auto_flush_interval
                    .as_millis()
                    .try_into()
                    .unwrap_or(i64::MAX),
            );

            if region.last_flush_millis() < min_last_flush_time {
                // If flush time of this region is earlier than `min_last_flush_time`, we can flush this region.
                let task = self.new_flush_task(
                    region,
                    FlushReason::Periodically,
                    None,
                    self.config.clone(),
                );
                self.flush_scheduler.schedule_flush(
                    region.region_id,
                    &region.version_control,
                    task,
                )?;
            }
        }

        Ok(())
    }

    /// Whether an auto-mode flush has a built-in index plan to build in the
    /// background. A region without indexes keeps the synchronous write path
    /// without scheduling a background task that would only abort.
    fn auto_flush_has_index_plan(&self, region: &MitoRegionRef) -> bool {
        let Ok(registry) = crate::worker::index_registry(&self.config, None) else {
            return true;
        };
        let version = region.version();
        let plan = registry.plan(&crate::sst::index::handler::PlanContext {
            metadata: &version.metadata,
            index_options: &version.options.index_options,
            build_type: IndexBuildType::Flush,
            existing_indexes: &[],
        });
        plan.check_success().is_err() || !plan.is_empty()
    }

    /// On region flush job finished.
    pub(crate) async fn handle_flush_finished(
        &mut self,
        region_id: RegionId,
        mut request: FlushFinished,
    ) {
        // Notifies other workers. Even the remaining steps of this method fail we still
        // wake up other workers as we have released some memory by flush.
        self.notify_group();

        let region = match self.regions.get_region(region_id) {
            Some(region) => region,
            None => {
                request.on_failure(RegionNotFoundSnafu { region_id }.build());
                return;
            }
        };

        self.apply_published_edit(&region, request.edit.clone(), &request.memtables_to_remove)
            .await;
        if let Some(cache) = &self.series_index_cache {
            // Only now may the rows admit a skip: the edit above made the index visible.
            for delta in &request.deltas {
                cache.commit_written(delta);
            }
        }

        // The flush has committed its manifest. Count its data files, before
        // WAL cleanup (which can fail after the commit).
        let ingested_parquet_bytes = request
            .edit
            .files_to_add
            .iter()
            .map(|file| file.file_size)
            .sum();
        region
            .region_stats
            .ingested_parquet_bytes
            .fetch_add(ingested_parquet_bytes, Ordering::Relaxed);

        region.update_flush_millis();
        // Update topic latest entry id as soon as possible after flush to make sure the prunable entry id is updated timely,
        // which is important for remote WAL pruning.
        self.update_topic_latest_entry_id(&region);

        // Delete wal.
        let release = WalRelease::keeping_tails(
            &region.version().pending_tails,
            self.file_ref_manager.node_id(),
            request.flushed_entry_id,
        );
        info!(
            "Region {} flush finished, tries to bump wal to {}",
            region_id,
            release.upto()
        );
        if let Err(e) = self
            .wal
            .obsolete(region_id, release, &region.provider)
            .await
        {
            let err = Arc::new(e);
            error!(err; "Failed to write wal, region: {}", region_id);
            request.on_shared_failure(err.clone());
            // The flush scheduler still tracks the flush, so release it as a failed flush does.
            self.handle_flush_failed(
                region_id,
                FlushFailed {
                    origin: region.manifest_ctx.clone(),
                    err,
                    senders: Vec::new(),
                },
            )
            .await;
            return;
        }

        let flush_on_close = request.flush_reason == FlushReason::Closing;

        // Asynchronous built-in indexing must preserve sidecars produced by the writer.
        if self.config.index.build_mode.builds_flush_async() {
            let mut files = std::mem::take(&mut request.edit.files_to_add);
            files
                .retain(|file| crate::worker::handle_rebuild_index::needs_background_indexes(file));
            // The default mode leaves a flush with no configured index on the
            // synchronous path instead of scheduling a background task that only aborts.
            if self.config.index.build_mode == IndexBuildMode::Auto
                && !files.is_empty()
                && !self.auto_flush_has_index_plan(&region)
            {
                files.clear();
            }
            if !files.is_empty() {
                self.handle_rebuild_index(
                    BuildIndexRequest {
                        flush_indexes: std::mem::take(&mut request.flush_indexes),
                        region_id,
                        build_type: IndexBuildType::Flush,
                        file_metas: files,
                        result_senders: Vec::new(),
                    },
                    OptionOutputTx::new(None),
                )
                .await;
            }
        }

        if flush_on_close {
            self.close_region(region_id).await;
            info!("Region {} closed after flush", region_id);
            request.on_success();
            self.listener.on_flush_success(region_id);
            return;
        }

        // Notifies waiters and observes the flush timer.
        request.on_success();
        // Handle pending requests for the region.
        if let Some((ddl_requests, mut write_requests, mut bulk_writes)) =
            self.flush_scheduler.on_flush_success(region_id)
        {
            // Perform DDLs first because they require empty memtables.
            // Return completed prerequisites to the worker queue in their original positions.
            Self::resume_ddls(ddl_requests);
            self.dispatch_pending_region_requests(region_id).await;
            if self.flush_scheduler.is_flush_requested(region_id) {
                // The DDL may schedule another flush, e.g. a close-time flush after writes
                // arrived in the mutable memtable during the previous flush. Keep pending
                // writes fenced until that flush reaches its terminal state instead of
                // accepting them while the DDL is still in progress.
                for write_request in write_requests {
                    self.flush_scheduler
                        .add_write_request_to_pending(write_request);
                }
                for bulk_write in bulk_writes {
                    self.flush_scheduler.add_bulk_request_to_pending(bulk_write);
                }
                self.listener.on_flush_success(region_id);
                return;
            }
            // A pending close DDL may have removed the region. Reject queued writes as
            // not found, then stop instead of scheduling compaction for a closed region.
            if !self.regions.is_region_exists(region_id) {
                self.handle_write_requests(&mut write_requests, &mut bulk_writes, false)
                    .await;
                self.listener.on_flush_success(region_id);
                return;
            }
            // Handle pending write requests, we don't stall these requests.
            self.handle_write_requests(&mut write_requests, &mut bulk_writes, false)
                .await;
        }
        // Maybe flush worker again.
        self.maybe_flush_worker();
        // Handle stalled requests.
        self.handle_stalled_requests().await;
        // Schedules compaction.
        self.schedule_compaction(&region).await;

        self.listener.on_flush_success(region_id);
    }

    /// Updates the latest entry id since flush of the region, unless a replay needs its WAL entries.
    /// **This is only used for remote WAL pruning.**
    pub(crate) fn update_topic_latest_entry_id(&mut self, region: &MitoRegionRef) {
        let can_advance = || {
            // Rows written without the WAL don't advance the last entry id, so they hold back no
            // entry. The flushed entry id can exceed it after a follower installed a newer manifest.
            let current = region.version_control.current();
            current.version.memtables.is_empty()
                || current.last_entry_id <= current.version.flushed_entry_id
        };
        // The WAL's latest entry may be a write in flight, which the last entry id doesn't cover.
        if region.provider.is_remote_wal()
            && region.region_stats.inflight_write_bytes() == 0
            && can_advance()
        {
            let latest_offset = self
                .wal
                .store()
                .latest_entry_id(&region.provider)
                .unwrap_or(0);
            let topic_last_entry_id = region.topic_latest_entry_id.load(Ordering::Relaxed);

            if latest_offset > topic_last_entry_id {
                region
                    .topic_latest_entry_id
                    .store(latest_offset, Ordering::Relaxed);
                debug!(
                    "Region {} latest entry id updated to {}",
                    region.region_id, latest_offset
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resolve_flush_reason_uses_request_reason() {
        assert_eq!(
            resolve_flush_reason(Some(RegionFlushReason::RegionMigration), true),
            FlushReason::RegionMigration
        );
        assert_eq!(
            resolve_flush_reason(Some(RegionFlushReason::Repartition), false),
            FlushReason::Repartition
        );
        assert_eq!(
            resolve_flush_reason(Some(RegionFlushReason::RemoteWalPrune), false),
            FlushReason::RemoteWalPrune
        );
        assert_eq!(
            resolve_flush_reason(Some(RegionFlushReason::Closing), false),
            FlushReason::Closing
        );
        assert_eq!(
            resolve_flush_reason(Some(RegionFlushReason::Downgrading), false),
            FlushReason::Downgrading
        );
    }

    #[test]
    fn test_resolve_flush_reason_fallback_unchanged() {
        assert_eq!(resolve_flush_reason(None, true), FlushReason::Downgrading);
        assert_eq!(resolve_flush_reason(None, false), FlushReason::Manual);
    }

    #[test]
    fn test_region_write_buffer_status_boundaries() {
        assert_eq!(
            RegionWriteBufferStatus::default(),
            region_write_buffer_status_from_usage(100, 49, 99, 0, 0)
        );
        assert_eq!(
            RegionWriteBufferStatus {
                should_flush: true,
                should_stall: false,
                should_reject: false,
            },
            region_write_buffer_status_from_usage(100, 50, 99, 0, 0)
        );
        assert_eq!(
            RegionWriteBufferStatus {
                should_flush: true,
                should_stall: true,
                should_reject: false,
            },
            region_write_buffer_status_from_usage(100, 50, 100, 0, 99)
        );
        assert_eq!(
            RegionWriteBufferStatus {
                should_flush: true,
                should_stall: true,
                should_reject: true,
            },
            region_write_buffer_status_from_usage(100, 50, 100, 0, 100)
        );
    }

    #[test]
    fn test_region_write_buffer_status_counts_writes_in_flight() {
        assert_eq!(
            RegionWriteBufferStatus {
                should_flush: false,
                should_stall: true,
                should_reject: false,
            },
            region_write_buffer_status_from_usage(100, 10, 10, 90, 99)
        );
        assert_eq!(
            RegionWriteBufferStatus {
                should_flush: false,
                should_stall: true,
                should_reject: true,
            },
            region_write_buffer_status_from_usage(100, 10, 10, 90, 100)
        );
    }

    #[test]
    fn test_region_write_buffer_status_saturates_reject_limit() {
        assert_eq!(
            RegionWriteBufferStatus {
                should_flush: true,
                should_stall: true,
                should_reject: true,
            },
            region_write_buffer_status_from_usage(
                usize::MAX,
                usize::MAX,
                usize::MAX,
                usize::MAX,
                usize::MAX,
            )
        );
    }
}
