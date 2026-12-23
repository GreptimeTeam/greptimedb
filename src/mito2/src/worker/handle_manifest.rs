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

//! Handles manifest.
//!
//! It updates the manifest and applies the changes to the region in background.

use std::collections::HashSet;
use std::collections::{HashMap, VecDeque};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use common_telemetry::{debug, info, warn};
use snafu::{OptionExt, ResultExt};
use store_api::logstore::LogStore;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{RegionId, SequenceNumber};

use crate::cache::preload::{AddedPreloadFile, schedule_edit_preloads};
use crate::config::IndexBuildMode;
use crate::error::{
    EditRegionSnafu, RegionBusySnafu, RegionNotFoundSnafu, RegionStateSnafu,
    RejectWriteInStagingSnafu, Result,
};
use crate::manifest::action::{
    RegionChange, RegionEdit, RegionMetaAction, RegionMetaActionList, RegionTruncate, TruncateKind,
    WalRecoveryEdit,
};
use crate::memtable::MemtableBuilderProvider;
use crate::metrics::{EDIT_STAGE_ELAPSED, NARTHEX_INGEST_PAIRS};
use crate::region::opener::{sanitize_region_options, version_builder_from_manifest_fields};
use crate::region::options::RegionOptions;
use crate::region::version::VersionControlRef;
use crate::region::{MitoRegionRef, RegionLeaderState, RegionRoleState, parse_partition_expr};
use crate::request::{
    BackgroundNotify, BuildIndexRequest, DdlRequest, DiscardUnflushedResult, OptionOutputTx,
    RegionChangeResult, RegionEditKind, RegionEditOutcome, RegionEditRequest, RegionEditResult,
    RegionSyncRequest, SenderDdlRequest, TruncateResult, WorkerRequest, WorkerRequestWithTime,
};
use crate::sst::file;
use crate::sst::index::IndexBuildType;
use crate::wal::EntryId;
use crate::worker::RegionWorkerLoop;
use crate::worker::handle_close;

pub(crate) type RegionEditQueues = HashMap<RegionId, RegionEditQueue>;

/// Outcome of admitting a region edit, independent of subsequent region role changes.
pub(crate) enum RegionEditDispatch {
    Started,
    Queued,
    Completed,
    Rejected,
}

/// A queue for region edits waiting behind an active edit or ALTER.
///
/// Normal writes and bulk inserts that arrive during `Editing` use the stalled-write queue instead.
/// When an edit completes, those writes are handled before the next queued edit starts, preserving
/// sequence ordering between direct SST edits and WAL/memtable writes unless global reject
/// backpressure rejects them first.
/// Everything is done in the region worker loop.
pub(crate) struct RegionEditQueue {
    region_id: RegionId,
    requests: VecDeque<RegionEditRequest>,
}

impl RegionEditQueue {
    const QUEUE_MAX_LEN: usize = 128;

    fn new(region_id: RegionId) -> Self {
        Self {
            region_id,
            requests: VecDeque::new(),
        }
    }

    fn enqueue(&mut self, request: RegionEditRequest) -> RegionEditDispatch {
        if self.requests.len() >= Self::QUEUE_MAX_LEN {
            request.waiters.reply_with(|| {
                RegionBusySnafu {
                    region_id: self.region_id,
                }
                .fail()
            });
            return RegionEditDispatch::Rejected;
        };
        self.requests.push_back(request);
        RegionEditDispatch::Queued
    }

    fn dequeue(&mut self) -> Option<RegionEditRequest> {
        // Generic raw additions share a sequence. Paired Narthex ingests
        // preserve one sequence per original request, even in a single edit.
        fn merge_key(request: &RegionEditRequest) -> Option<(RegionEditKind, bool)> {
            let edit = &request.edit;
            let paired = !edit.series_indexes_to_add.is_empty();
            if paired {
                let ([sample], [index]) = (
                    edit.files_to_add.as_slice(),
                    edit.series_indexes_to_add.as_slice(),
                ) else {
                    return None;
                };
                if !matches!(request.kind, RegionEditKind::Ingest { .. })
                    || !matches!(sample.format, file::FileFormat::NarthexSamples(_))
                    || !matches!(index.format, file::FileFormat::NarthexSeriesIndex(_))
                    || !file::is_supported_level(sample.level)
                    || !sample.valid_inventory()
                    || !index.valid_inventory()
                {
                    return None;
                }
            }
            (edit.files_to_add.iter().all(|f| f.sequence.is_none())
                && edit.files_to_remove.is_empty()
                && edit.series_indexes_to_remove.is_empty()
                && edit.timestamp_ms.is_none()
                && edit.compaction_time_window.is_none()
                && edit.flushed_entry_id.is_none()
                && edit.flushed_sequence.is_none()
                && edit.committed_sequence.is_none()
                && edit.wal_recovery == WalRecoveryEdit::default())
            .then_some((request.kind, paired))
        }

        let mut merged = self.requests.pop_front()?;
        let queue_time = EDIT_STAGE_ELAPSED.with_label_values(&["region_queue"]);
        queue_time.observe(merged.stage_started.elapsed().as_secs_f64());
        let Some(key) = merge_key(&merged) else {
            return Some(merged);
        };

        while let Some(request) = self.requests.pop_front_if(|request| {
            merge_key(request) == Some(key)
                && request.staging_partition_expr == merged.staging_partition_expr
                && request.preload_sst_cache == merged.preload_sst_cache
        }) {
            queue_time.observe(request.stage_started.elapsed().as_secs_f64());
            merged.edit.files_to_add.extend(request.edit.files_to_add);
            merged
                .edit
                .series_indexes_to_add
                .extend(request.edit.series_indexes_to_add);
            merged.waiters.merge(request.waiters);
        }
        debug!(
            "the files to add: [{}] are merged in one edit",
            merged
                .edit
                .files_to_add
                .iter()
                .map(|x| x.file_id.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        );
        Some(merged)
    }

    fn is_empty(&self) -> bool {
        self.requests.is_empty()
    }

    fn reject_all_as_not_found(mut self) {
        while let Some(request) = self.requests.pop_front() {
            request.waiters.reply_with(|| {
                RegionNotFoundSnafu {
                    region_id: self.region_id,
                }
                .fail()
            });
        }
    }
}

impl<S: LogStore> RegionWorkerLoop<S> {
    /// Rejects queued DDL and region edit requests as region not found.
    pub(crate) fn reject_region_requests_as_not_found(&mut self, region_id: RegionId) {
        if let Some(queue) = self.pending_ddls.remove(region_id) {
            for ddl in queue {
                ddl.sender.send(RegionNotFoundSnafu { region_id }.fail());
            }
        }
        self.reject_region_edits_as_not_found(region_id);
    }

    /// Rejects edits belonging to an abandoned staging without dropping queued controls.
    pub(crate) fn reject_region_edits_as_not_found(&mut self, region_id: RegionId) {
        if let Some(edit_queue) = self.region_edit_queues.remove(&region_id) {
            edit_queue.reject_all_as_not_found();
        }
    }

    /// Handles region change result.
    pub(crate) async fn handle_manifest_region_change_result(
        &mut self,
        change_result: RegionChangeResult,
    ) {
        let region = match self.regions.get_region(change_result.region_id) {
            Some(region) => region,
            None => {
                self.reject_region_stalled_requests(&change_result.region_id);
                change_result.sender.send(
                    RegionNotFoundSnafu {
                        region_id: change_result.region_id,
                    }
                    .fail(),
                );
                return;
            }
        };

        if change_result.result.is_ok() {
            // Updates the region metadata and format.
            Self::update_region_version(
                &region.version_control,
                change_result.new_meta,
                change_result.new_options,
                &self.memtable_builder_provider,
            );
        }

        // Sets the region as writable.
        region.switch_state_to_writable(RegionLeaderState::Altering);
        // Sends the result.
        change_result.sender.send(change_result.result.map(|_| 0));

        // In async mode, rebuild index after index metadata changed.
        if self.config.index.build_mode == IndexBuildMode::Async && change_result.need_index {
            self.handle_rebuild_index(
                BuildIndexRequest {
                    region_id: region.region_id,
                    build_type: IndexBuildType::SchemaChange,
                    file_metas: Vec::new(),
                    result_senders: Vec::new(),
                },
                OptionOutputTx::new(None),
            )
            .await;
        }
        // Handles the stalled requests.
        self.handle_region_stalled_requests(&change_result.region_id, true)
            .await;
    }

    /// Handles region sync request.
    ///
    /// Updates the manifest to at least the given version.
    /// **Note**: The installed version may be greater than the given version.
    pub(crate) async fn handle_region_sync(&mut self, request: RegionSyncRequest) {
        let region_id = request.region_id;
        let sender = request.sender;
        // A catchup replays the WAL into the memtable outside the worker, which the empty memtable
        // a sync installs would drop, and a handover commits after the manifest it read before it
        // handed the WAL over. A fenced region is refused while the worker holds a catchup or
        // reload registration for it, as an option change is (see `is_catching_up_or_reloading`).
        // Checked before the role: a catchup promotes the region as it clears its flag, and only
        // the worker begins a catchup, so a region not catching up here is not promoted by a
        // catchup before the role check. A fence marks the region before it makes it a Follower,
        // so a sync that reads the fenced region as a Follower sees the mark in the check after
        // the role; one that still reads it as a Leader gets the error a sync of any leader gets.
        if let Some(region) = self.regions.get_region(region_id)
            && self.is_catching_up_or_reloading(&region)
        {
            warn!("Region {region_id} is in a catchup or reload, refusing to sync its manifest");
            let _ = sender.send(Err(RegionBusySnafu { region_id }.build()));
            return;
        }
        let region = match self.regions.follower_region(region_id) {
            Ok(region) => region,
            Err(e) => {
                let _ = sender.send(Err(e));
                return;
            }
        };
        // A region that awaits its Leader lease keeps its memtable for that lease or for a
        // catchup again.
        if region.manifest_ctx.awaits_leader_lease() || self.is_catching_up_or_reloading(&region) {
            warn!(
                "Region {region_id} awaits its Leader lease or is in a catchup or reload, refusing to sync its manifest"
            );
            let _ = sender.send(Err(RegionBusySnafu { region_id }.build()));
            return;
        }

        let original_manifest_version = region.manifest_ctx.manifest_version().await;
        let manifest = match region
            .manifest_ctx
            .install_manifest_to(request.manifest_version)
            .await
        {
            Ok(manifest) => manifest,
            Err(e) => {
                let _ = sender.send(Err(e));
                return;
            }
        };
        let version = region.version();
        let mut region_options = version.options.clone();
        let old_format = region_options.sst_format.unwrap_or_default();
        // Updates the region options with the manifest.
        sanitize_region_options(&manifest, &mut region_options);
        if !version.memtables.is_empty() {
            let current = region.version_control.current();
            warn!(
                "Region {} memtables is not empty, which should not happen, manifest version: {}, last entry id: {}",
                region.region_id, manifest.manifest_version, current.last_entry_id
            );
        }

        // We should sanitize the region options before creating a new memtable.
        let memtable_builder = if old_format != region_options.sst_format.unwrap_or_default() {
            // Format changed, also needs to replace the memtable builder.
            Some(
                self.memtable_builder_provider
                    .builder_for_options(&region_options),
            )
        } else {
            None
        };
        let new_mutable = version
            .memtables
            .mutable
            .new_with_part_duration(version.compaction_time_window, memtable_builder);
        // Here it assumes the leader has backfilled the partition_expr of the metadata.
        let metadata = manifest.metadata.clone();

        let version =
            version_builder_from_manifest_fields(&manifest, metadata, new_mutable, region_options)
                .add_series_indexes(
                    region.file_purger.clone(),
                    manifest.series_indexes.values().cloned(),
                )
                .add_files(region.file_purger.clone(), manifest.files.values().cloned())
                .build();
        region.version_control.overwrite_current(Arc::new(version));
        // The installed manifest replaces this node's view of the region's series indexes. A
        // window cached against the old view no longer names a row the region publishes, so it is
        // dropped rather than allowed to admit a skip.
        if let Some(cache) = &self.series_index_cache {
            cache.invalidate_owner(crate::series_index::cache::region_owner(region_id));
        }
        // Restore last sequence from the manifest.
        if let Some(sequence) = manifest.committed_sequence {
            region.version_control.update_last_sequence(sequence);
        }

        let updated = manifest.manifest_version > original_manifest_version;
        let _ = sender.send(Ok((manifest.manifest_version, updated)));
    }
}

impl<S: LogStore> RegionWorkerLoop<S> {
    fn is_edit_without_staging_binding(request: &RegionEditRequest) -> bool {
        request.staging_partition_expr.is_none()
    }

    /// Whether EnterStaging is pending in the worker, flush, or compaction queue.
    fn has_pending_enter_staging(&self, region_id: RegionId) -> bool {
        self.flush_scheduler.has_pending_enter_staging(region_id)
            || self
                .compaction_scheduler
                .has_pending_enter_staging(region_id)
            || self.pending_ddls.has_enter_staging(region_id)
    }

    /// While EnterStaging drains admitted edits, new imports and direct ingestion need a staging
    /// binding. Queued edits bypass this admission check.
    pub(crate) fn handle_incoming_region_edit(
        &mut self,
        mut request: RegionEditRequest,
    ) -> RegionEditDispatch {
        EDIT_STAGE_ELAPSED
            .with_label_values(&["worker_queue"])
            .observe(request.stage_started.elapsed().as_secs_f64());
        request.stage_started = Instant::now();
        let region_id = request.region_id;
        if Self::is_edit_without_staging_binding(&request)
            && self.has_pending_enter_staging(region_id)
        {
            request
                .waiters
                .reply_with(|| RegionBusySnafu { region_id }.fail());
            return RegionEditDispatch::Rejected;
        }
        self.handle_region_edit(request, false)
    }

    /// Executes an admitted edit and reports whether the queue can continue draining.
    fn handle_region_edit(
        &mut self,
        request: RegionEditRequest,
        queued: bool,
    ) -> RegionEditDispatch {
        let region_id = request.region_id;
        let Some(region) = self.regions.get_region(region_id) else {
            request
                .waiters
                .reply_with(|| RegionNotFoundSnafu { region_id }.fail());
            return RegionEditDispatch::Rejected;
        };

        // Unbound imports and direct ingestion cannot publish into a discardable staging manifest.
        if Self::is_edit_without_staging_binding(&request) && region.in_staging_session() {
            request
                .waiters
                .reply_with(|| RejectWriteInStagingSnafu { region_id }.fail());
            return RegionEditDispatch::Rejected;
        }

        // A close-time flush ends with the region removed. A close that left staging keeps the
        // region writable until then, so an edit meant for staging would run as a normal edit.
        if self.flush_scheduler.has_close_time_flush(region_id) {
            request
                .waiters
                .reply_with(|| RegionBusySnafu { region_id }.fail());
            return RegionEditDispatch::Rejected;
        }

        // A close may have abandoned the staging this edit belongs to, even if its flush failed.
        if let Some(expected) = &request.staging_partition_expr
            && region
                .manifest_ctx
                .staging_partition_info()
                .as_ref()
                .and_then(|info| info.partition_expr())
                != Some(expected.as_str())
        {
            let state = region.state();
            request.waiters.reply_with(|| {
                RegionStateSnafu {
                    region_id,
                    state,
                    expect: RegionRoleState::Leader(RegionLeaderState::Staging),
                }
                .fail()
            });
            return RegionEditDispatch::Rejected;
        }

        if !region.is_writable() || self.scheduler_blocks_region_edits(region_id) {
            if matches!(
                region.state(),
                RegionRoleState::Leader(RegionLeaderState::Editing | RegionLeaderState::Altering)
            ) || (region.is_writable() && self.scheduler_blocks_region_edits(region_id))
            {
                return self
                    .region_edit_queues
                    .entry(region_id)
                    .or_insert_with(|| RegionEditQueue::new(region_id))
                    .enqueue(request);
            } else {
                request
                    .waiters
                    .reply_with(|| RegionBusySnafu { region_id }.fail());
            }
            return RegionEditDispatch::Rejected;
        }

        if !queued {
            EDIT_STAGE_ELAPSED
                .with_label_values(&["region_queue"])
                .observe(0.0);
        }
        let prepare = EDIT_STAGE_ELAPSED
            .with_label_values(&["prepare"])
            .start_timer();
        let RegionEditRequest {
            stage_started: _,
            region_id: _,
            kind,
            mut edit,
            waiters,
            preload_sst_cache,
            staging_partition_expr: _,
        } = request;
        let ingested_bytes = match prepare_region_edit(&region, &mut edit, kind) {
            Ok(bytes) => bytes,
            Err(error) => {
                let error = Arc::new(error);
                waiters.reply_with(|| Err(error.clone()).context(EditRegionSnafu { region_id }));
                return RegionEditDispatch::Rejected;
            }
        };

        if matches!(kind, RegionEditKind::Ingest { .. }) && edit.files_to_add.is_empty() {
            waiters.reply_with(|| Ok(()));
            return RegionEditDispatch::Completed;
        }

        // Allow retrieving `is_staging` before spawn the edit region task.
        let is_staging = region.is_staging();
        let expect_state = if is_staging {
            RegionLeaderState::Staging
        } else {
            RegionLeaderState::Writable
        };
        // Marks the region as editing.
        if let Err(e) = region.set_editing(expect_state) {
            let e = Arc::new(e);
            waiters.reply_with(|| Err(e.clone()).context(EditRegionSnafu { region_id }));
            return RegionEditDispatch::Rejected;
        }
        if let Some(sequence) = edit.committed_sequence {
            region.version_control.update_last_sequence(sequence);
        }

        drop(prepare);
        let scheduled = Instant::now();
        let request_sender = self.sender.clone();
        // Now the region is in editing state.
        // Updates manifest in background.
        common_runtime::spawn_global(async move {
            EDIT_STAGE_ELAPSED
                .with_label_values(&["task_wait"])
                .observe(scheduled.elapsed().as_secs_f64());
            let result = edit_region(&region, &mut edit, is_staging)
                .await
                .map(|()| {
                    if ingested_bytes > 0 {
                        region
                            .region_stats
                            .ingested_parquet_bytes
                            .fetch_add(ingested_bytes, Ordering::Relaxed);
                    }
                    if matches!(kind, RegionEditKind::Ingest { .. })
                        && !edit.series_indexes_to_add.is_empty()
                        && edit.series_indexes_to_add.len() == edit.files_to_add.len()
                    {
                        NARTHEX_INGEST_PAIRS.observe(edit.files_to_add.len() as f64);
                    }
                    RegionEditOutcome::Written
                })
                .map_err(Arc::new);
            let notify = WorkerRequest::Background {
                region_id,
                notify: BackgroundNotify::RegionEdit(RegionEditResult {
                    published_at: Some(Instant::now()),
                    region_id,
                    origin: region,
                    waiters,
                    edit,
                    result,
                    // we always need to restore region state after region edit
                    preload_sst_cache,
                    update_region_state: true,
                    is_staging,
                }),
            };

            // We don't set state back as the worker loop is already exited.
            if let Err(res) = request_sender
                .send(WorkerRequestWithTime::new(notify))
                .await
            {
                warn!(
                    "Failed to send region edit result back to the worker, region_id: {}, res: {:?}",
                    region_id, res
                );
            }
        });
        RegionEditDispatch::Started
    }

    /// Handles region edit result.
    pub(crate) async fn handle_region_edit_result(&mut self, edit_result: RegionEditResult) {
        let apply = edit_result.published_at.map(|at| {
            EDIT_STAGE_ELAPSED
                .with_label_values(&["notify_queue"])
                .observe(at.elapsed().as_secs_f64());
            EDIT_STAGE_ELAPSED
                .with_label_values(&["apply"])
                .start_timer()
        });
        let region = match self.regions.get_region(edit_result.region_id) {
            Some(region) => region,
            None => {
                // Fail writes stalled behind this edit if the region was removed before the
                // edit-completion notification reached the worker.
                self.fail_region_stalled_requests_as_not_found(&edit_result.region_id);
                self.reject_region_requests_as_not_found(edit_result.region_id);

                edit_result.waiters.reply_with(|| {
                    RegionNotFoundSnafu {
                        region_id: edit_result.region_id,
                    }
                    .fail()
                });
                return;
            }
        };

        if !Arc::ptr_eq(&region, &edit_result.origin) {
            // The durable edit will be recovered by open. Never replay its old
            // completion over newer files, or change the new incarnation's queues.
            edit_result.waiters.reply_with(|| {
                RegionNotFoundSnafu {
                    region_id: edit_result.region_id,
                }
                .fail()
            });
            return;
        }
        // A region waiting for a reload recovers its files when the reload replaces it. A fence
        // stops the manager and sets the mark under the manifest lock, so read both under it.
        let requires_reopen = edit_result.result.is_err() && {
            let manager = region.manifest_ctx.manifest_manager.read().await;
            manager.is_stopped() && !region.manifest_ctx.is_reload_pending()
        };
        if let Err(error) = &edit_result.result
            && requires_reopen
        {
            // An uncertain manifest write requires replay before the old Version
            // can become writable again.
            self.remove_region(edit_result.region_id).await;
            edit_result.waiters.reply_with(|| {
                Err(error.clone()).context(EditRegionSnafu {
                    region_id: edit_result.region_id,
                })
            });
            return;
        }
        let need_compaction = if edit_result.is_staging {
            // A close may have abandoned this edit and left staging already.
            if edit_result.update_region_state
                && region.state() == RegionRoleState::Leader(RegionLeaderState::Editing)
            {
                // For staging regions, edits are not applied immediately,
                // as they remain invisible until the region exits the staging state.
                region.switch_state_to_staging(RegionLeaderState::Editing);
            }

            false
        } else {
            let written = matches!(edit_result.result, Ok(RegionEditOutcome::Written));
            let need_compaction = self.config.schedule_compaction_after_edit
                && edit_result.update_region_state
                && written
                && !edit_result.edit.files_to_add.is_empty();

            if written {
                let preload_files = if edit_result.preload_sst_cache {
                    edit_result
                        .edit
                        .files_to_add
                        .iter()
                        .map(|file| AddedPreloadFile::from_meta(file, false))
                        .chain(
                            edit_result
                                .edit
                                .series_indexes_to_add
                                .iter()
                                .map(|file| AddedPreloadFile::from_meta(file, true)),
                        )
                        .collect::<Vec<_>>()
                } else {
                    Vec::new()
                };
                let edit = edit_result.edit;
                self.apply_published_edit(&region, edit, &[]).await;
                if !preload_files.is_empty()
                    && let Some(cache) = self.cache_manager.write_cache()
                    && let Some(scheduler) = cache.edit_preload_scheduler()
                {
                    schedule_edit_preloads(&region, scheduler, &self.listener, &preload_files);
                }
            }
            if edit_result.update_region_state {
                region.switch_state_to_writable(RegionLeaderState::Editing);
            }

            need_compaction
        };

        drop(apply);
        edit_result
            .waiters
            .reply_with(|| match &edit_result.result {
                Ok(_) => Ok(()),
                Err(e) => Err(e.clone()).context(EditRegionSnafu {
                    region_id: edit_result.region_id,
                }),
            });

        if edit_result.update_region_state {
            // Writes stalled specifically by this edit are handled before the next queued edit.
            // Otherwise the next edit could reserve a committed sequence before those writes.
            self.handle_region_stalled_requests(&edit_result.region_id, false)
                .await;
        }

        // Edit completion owns dispatch: stalled writes precede queued edits, and queued
        // controls precede compaction. Early returns either retire waiters or ignore an old instance.
        self.dispatch_pending_region_requests(edit_result.region_id)
            .await;

        if need_compaction {
            self.schedule_compaction(&region).await;
        }
    }

    /// Retains a control request without blocking the worker that receives its completion.
    pub(crate) fn enqueue_region_ddl(&mut self, ddl: SenderDdlRequest) {
        let region_id = ddl.region_id;
        if let Err(ddl) = self.pending_ddls.enqueue(ddl) {
            ddl.sender.send(RegionBusySnafu { region_id }.fail());
        }
    }

    /// Whether a scheduler holds lifecycle work that must finish before edits run.
    ///
    /// Running ordinary and repartition flushes retain concurrency with edits through the
    /// existing manifest synchronization. Ordinary and repartition flushes alone do not block
    /// edits.
    fn scheduler_blocks_region_edits(&self, region_id: RegionId) -> bool {
        self.flush_scheduler.has_pending_ddls(region_id)
            || self.compaction_scheduler.blocks_region_edits(region_id)
    }

    /// Defers only recoverable local contention; the original handler validates other states.
    pub(crate) fn should_defer_region_ddl(&self, ddl: &SenderDdlRequest) -> bool {
        let Some(region) = self.regions.get_region(ddl.region_id) else {
            return false;
        };
        self.can_defer_ddl_request(ddl, &region)
            && self.has_work_ahead_of_ddl(ddl.region_id, &region, &ddl.request)
    }

    /// Whether this request may wait for ongoing work in the current region state.
    /// Ineligible requests go directly to their handlers for normal validation.
    fn can_defer_ddl_request(&self, ddl: &SenderDdlRequest, region: &MitoRegionRef) -> bool {
        if !matches!(
            region.state(),
            RegionRoleState::Leader(
                RegionLeaderState::Writable
                    | RegionLeaderState::Staging
                    | RegionLeaderState::Editing
                    | RegionLeaderState::Altering
                    | RegionLeaderState::EnteringStaging
            )
        ) {
            return false;
        }
        let version = region.version();
        match &ddl.request {
            DdlRequest::Alter(_) | DdlRequest::Flush(_) | DdlRequest::ApplyStagingManifest(_) => {
                true
            }
            DdlRequest::EnterStaging(request) => {
                if version.has_pending_tails() {
                    return false;
                }
                // A different directive is not temporary contention with the active staging.
                if let Some(info) = region.manifest_ctx.staging_partition_info()
                    && info.partition_directive != request.partition_directive
                {
                    return false;
                }
                true
            }
            DdlRequest::Close(request) if !region.in_staging_session() => {
                // Another Close can take queued closes and reply without executing their
                // handlers, so reject invalid flush-on-close requests before that handoff.
                !self.flush_scheduler.has_close_time_flush(ddl.region_id)
                    && !(request.flush_on_close && version.has_pending_tails())
                    // A later close cannot bypass an earlier close's flush requirement.
                    && (handle_close::close_needs_flush(region, request)
                        || self.pending_ddls.has_close(ddl.region_id))
            }
            _ => false,
        }
    }

    /// Whether active work or queue ordering requires this DDL to wait.
    /// EnterStaging also waits for previously accepted edits to drain.
    fn has_work_ahead_of_ddl(
        &self,
        region_id: RegionId,
        region: &MitoRegionRef,
        request: &DdlRequest,
    ) -> bool {
        self.pending_ddls.contains_region(region_id)
            || self.scheduler_blocks_region_edits(region_id)
            || matches!(
                region.state(),
                RegionRoleState::Leader(
                    RegionLeaderState::Editing
                        | RegionLeaderState::Altering
                        | RegionLeaderState::EnteringStaging
                )
            )
            || (matches!(request, DdlRequest::EnterStaging(_))
                && self
                    .region_edit_queues
                    .get(&region_id)
                    .is_some_and(|queue| !queue.is_empty()))
    }

    /// Controls retain priority, except that staging first drains its accepted edit prefix.
    pub(crate) async fn dispatch_pending_region_requests(&mut self, region_id: RegionId) {
        loop {
            if self.scheduler_blocks_region_edits(region_id) {
                return;
            }
            if self.regions.get_region(region_id).is_some_and(|region| {
                matches!(
                    region.state(),
                    RegionRoleState::Leader(
                        RegionLeaderState::Editing
                            | RegionLeaderState::Altering
                            | RegionLeaderState::EnteringStaging
                    )
                )
            }) {
                return;
            }
            let drain_edits = self.pending_ddls.front_is_enter_staging(region_id);
            if !drain_edits
                || self
                    .region_edit_queues
                    .get(&region_id)
                    .is_none_or(|queue| queue.is_empty())
            {
                let next = self.pending_ddls.pop_front(region_id);
                if let Some(ddl) = next {
                    self.execute_ddl_request(ddl).await;
                    continue;
                }
            }
            let next = self
                .region_edit_queues
                .get_mut(&region_id)
                .and_then(RegionEditQueue::dequeue);
            if self
                .region_edit_queues
                .get(&region_id)
                .is_some_and(RegionEditQueue::is_empty)
            {
                self.region_edit_queues.remove(&region_id);
            }
            let Some(request) = next else {
                return;
            };
            // Synchronously completed or rejected edits produce no completion notification. Keep draining them so neither
            // the next edit nor the staging boundary is stranded. Execution bypasses admission.
            match self.handle_region_edit(request, true) {
                RegionEditDispatch::Started | RegionEditDispatch::Queued => return,
                RegionEditDispatch::Completed | RegionEditDispatch::Rejected => continue,
            }
        }
    }

    /// Writes truncate action to the manifest and then applies it to the region in background.
    pub(crate) fn handle_manifest_truncate_action(
        &self,
        region: MitoRegionRef,
        truncate: RegionTruncate,
        ranges: Vec<file::FileTimeRange>,
        sender: OptionOutputTx,
    ) {
        // Marks the region as truncating.
        // This prevents the region from being accessed by other write requests.
        if let Err(e) = region.set_truncating() {
            sender.send(Err(e));
            return;
        }
        // Now the region is in truncating state.

        let request_sender = self.sender.clone();
        let manifest_ctx = region.manifest_ctx.clone();
        let retire_series_indexes = matches!(truncate.kind, TruncateKind::Partial { .. })
            && region.version().options.sst_format == Some(crate::sst::FormatType::Narthex);
        let durability_barrier = self
            .wal
            .durability_barrier(region.region_id, &region.provider);

        // Updates manifest in background.
        common_runtime::spawn_global(async move {
            // The truncated entry id becomes the replay frontier, so the WAL
            // must be durable through it before the manifest names it.
            let durable = match &truncate.kind {
                TruncateKind::All {
                    truncated_entry_id, ..
                } => durability_barrier.wait(*truncated_entry_id).await,
                _ => Ok(()),
            };
            let result = match durable {
                Ok(()) if retire_series_indexes => {
                    manifest_ctx
                        .update_manifest_for_partial_truncate(truncate.clone(), &ranges)
                        .await
                }
                Ok(()) => {
                    let actions = RegionMetaActionList::with_action(RegionMetaAction::Truncate(
                        truncate.clone(),
                    ));
                    manifest_ctx
                        .update_manifest(RegionLeaderState::Truncating, actions, false)
                        .await
                        .map(|_| Vec::new())
                }
                Err(e) => Err(e),
            };

            // Sends the result back to the request sender.
            let truncate_result = TruncateResult {
                region_id: truncate.region_id,
                sender,
                result,
                kind: truncate.kind,
            };
            let _ = request_sender
                .send(WorkerRequestWithTime::new(WorkerRequest::Background {
                    region_id: truncate.region_id,
                    notify: BackgroundNotify::Truncate(truncate_result),
                }))
                .await
                .inspect_err(|_| warn!("failed to send truncate result"));
        });
    }

    /// Advances the durable replay frontier before discarding a region's memtables.
    pub(crate) fn handle_manifest_discard_unflushed_action(
        &self,
        region: MitoRegionRef,
        discarded_entry_id: EntryId,
        discarded_sequence: SequenceNumber,
        discarded_rows: u64,
        discarded_bytes: u64,
        sender: OptionOutputTx,
    ) {
        if let Err(e) = region.set_truncating() {
            sender.send(Err(e));
            return;
        }

        let region_id = region.region_id;
        let request_sender = self.sender.clone();
        let manifest_ctx = region.manifest_ctx.clone();
        let durability_barrier = self.wal.durability_barrier(region_id, &region.provider);

        common_runtime::spawn_global(async move {
            // The frontier moves to the last written entry and sequence, so replaying the
            // WAL after a restart skips everything the memtables held. The WAL must be
            // durable through that entry before the manifest names it.
            let edit = RegionEdit {
                files_to_add: Vec::new(),
                files_to_remove: Vec::new(),
                timestamp_ms: None,
                compaction_time_window: None,
                flushed_entry_id: Some(discarded_entry_id),
                flushed_sequence: Some(discarded_sequence),
                committed_sequence: None,
                ..Default::default()
            };
            let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit));
            let result = match durability_barrier.wait(discarded_entry_id).await {
                Ok(()) => manifest_ctx
                    .update_manifest(RegionLeaderState::Truncating, action_list, false)
                    .await
                    .map(|_| ()),
                Err(e) => Err(e),
            };

            let result = DiscardUnflushedResult {
                region_id,
                sender,
                result,
                discarded_entry_id,
                discarded_sequence,
                discarded_rows,
                discarded_bytes,
            };
            let _ = request_sender
                .send(WorkerRequestWithTime::new(WorkerRequest::Background {
                    region_id,
                    notify: BackgroundNotify::DiscardUnflushed(result),
                }))
                .await
                .inspect_err(|_| warn!("failed to send discard unflushed result"));
        });
    }

    /// Writes region change action to the manifest and then applies it to the region in background.
    pub(crate) fn handle_manifest_region_change(
        &self,
        region: MitoRegionRef,
        change: RegionChange,
        need_index: bool,
        new_options: Option<RegionOptions>,
        sender: OptionOutputTx,
    ) {
        // Marks the region as altering.
        if let Err(e) = region.set_altering() {
            sender.send(Err(e));
            return;
        }
        let listener = self.listener.clone();
        let request_sender = self.sender.clone();
        // Now the region is in altering state.
        common_runtime::spawn_global(async move {
            let new_meta = change.metadata.clone();
            let action_list = RegionMetaActionList::with_action(RegionMetaAction::Change(change));

            let result = region
                .manifest_ctx
                // Only a writable region starts altering, never a staging one.
                .update_manifest(RegionLeaderState::Altering, action_list, false)
                .await
                .map(|_| ());
            let notify = WorkerRequest::Background {
                region_id: region.region_id,
                notify: BackgroundNotify::RegionChange(RegionChangeResult {
                    region_id: region.region_id,
                    sender,
                    result,
                    new_meta,
                    need_index,
                    new_options,
                }),
            };
            listener
                .on_notify_region_change_result_begin(region.region_id)
                .await;

            if let Err(res) = request_sender
                .send(WorkerRequestWithTime::new(notify))
                .await
            {
                warn!(
                    "Failed to send region change result back to the worker, region_id: {}, res: {:?}",
                    region.region_id, res
                );
            }
        });
    }

    fn update_region_version(
        version_control: &VersionControlRef,
        new_meta: RegionMetadataRef,
        new_options: Option<RegionOptions>,
        memtable_builder_provider: &MemtableBuilderProvider,
    ) {
        let options_changed = new_options.is_some();
        let region_id = new_meta.region_id;
        if let Some(new_options) = new_options {
            // Needs to update the region with new format and memtables.
            // Creates a new memtable builder for the new options as it may change the memtable type.
            let new_memtable_builder = memtable_builder_provider.builder_for_options(&new_options);
            version_control.alter_schema_and_format(new_meta, new_options, new_memtable_builder);
        } else {
            // Only changes the schema.
            version_control.alter_schema(new_meta);
        }

        let version_data = version_control.current();
        let version = version_data.version;
        info!(
            "Region {} is altered, metadata is {:?}, options: {:?}, options_changed: {}",
            region_id, version.metadata, version.options, options_changed,
        );
    }
}

/// Prepares the edit and returns the newly ingested Parquet bytes to count after publication.
fn prepare_region_edit(
    region: &MitoRegionRef,
    edit: &mut RegionEdit,
    kind: RegionEditKind,
) -> Result<u64> {
    let external = match kind {
        RegionEditKind::Import { external } => external,
        RegionEditKind::Ingest { .. } => true,
    };
    let is_ingest = matches!(kind, RegionEditKind::Ingest { .. });
    let region_id = region.region_id;
    region.version().options.validate_file_formats(
        region_id,
        edit.files_to_add.iter().map(AsRef::as_ref),
        edit.series_indexes_to_add.iter().map(AsRef::as_ref),
    )?;
    let current = region.version_control.current();
    // The worker checks the current routing version before publishing new files.
    let ingest_scope = match kind {
        RegionEditKind::Ingest {
            partition_expr_version,
        } => {
            region.check_partition_expr_version(Some(partition_expr_version))?;
            parse_partition_expr(current.version.metadata.partition_expr.as_deref())?
                .map(file::PartitionExprRef::from)
        }
        RegionEditKind::Import { .. } => None,
    };
    snafu::ensure!(
        edit.files_to_remove
            .iter()
            .chain(edit.files_to_add.iter().map(AsRef::as_ref))
            .all(|file| file::is_supported_level(file.level)),
        crate::error::InvalidRequestSnafu {
            region_id,
            reason: "Unsupported SST level",
        }
    );
    if is_ingest {
        for index in &mut edit.series_indexes_to_add {
            index.make_mut().partition_expr = ingest_scope.clone();
        }
    }
    // A grouped ingest has just one shared index. Only the FIFO coalescer
    // produces multiple indexes, in the same order as the sample files.
    if is_ingest && edit.series_indexes_to_add.len() > 1 {
        snafu::ensure!(
            edit.files_to_add.len() == edit.series_indexes_to_add.len(),
            crate::error::InvalidRequestSnafu {
                region_id,
                reason: "Unpaired Narthex ingest"
            }
        );
        let mut seen = HashSet::new();
        let mut last = current.last_sequence;
        let mut bytes = 0u64;
        let samples = std::mem::take(&mut edit.files_to_add);
        let indexes = std::mem::take(&mut edit.series_indexes_to_add);
        for (mut sample, index) in samples.into_iter().zip(indexes) {
            // A retry must not reinstall an old index after Series maintenance.
            if !seen.insert(sample.file_id())
                || current.version.ssts.levels().iter().any(|level| {
                    level
                        .files
                        .get(&sample.file_id)
                        .is_some_and(|f| f.file_id() == sample.file_id())
                })
            {
                continue;
            }
            last = last
                .checked_add(1)
                .context(crate::error::InvalidRequestSnafu {
                    region_id,
                    reason: "Region sequence exhausted",
                })?;
            let file = sample.make_mut();
            file.partition_expr = ingest_scope.clone();
            file.row_sequence_provenance = None;
            file.copied_row_sequence = None;
            file.sequence = NonZeroU64::new(last);
            file.preserve_row_sequence = false;
            file.dedup_marker_trusted = false;
            bytes = bytes.saturating_add(file.file_size);
            edit.files_to_add.push(sample);
            edit.series_indexes_to_add.push(index);
        }
        if last != current.last_sequence {
            edit.committed_sequence = Some(last);
        }
        return Ok(bytes);
    }
    // Single-file edits need no allocation for duplicate detection.
    let single_file = edit.files_to_add.len() == 1;
    let mut seen = HashSet::new();
    let mut ingested_bytes = 0u64;
    let next_sequence = current.last_sequence.checked_add(1);
    let mut assigns_sequence = false;
    edit.files_to_add.retain_mut(|file| {
        // The proof is a statement about the bytes, so a visible object keeps whatever it already
        // states; an external caller proves nothing about an object this region has not seen.
        let visible = current
            .version
            .ssts
            .levels()
            .iter()
            .filter_map(|level| level.files.get(&file.file_id))
            .find(|handle| handle.file_id() == file.file_id());
        if is_ingest && visible.is_some() {
            return false;
        }
        let file = file.make_mut();
        if let Some(visible) = visible {
            let existing = visible.meta_ref();
            file.row_sequence_provenance = existing.row_sequence_provenance;
            if matches!(file.format, file::FileFormat::NarthexSamples(_)) {
                file.sequence = existing.sequence;
                file.preserve_row_sequence = existing.preserve_row_sequence;
                file.copied_row_sequence = existing.copied_row_sequence;
                file.dedup_marker_trusted = existing.dedup_marker_trusted;
                return true;
            }
        } else if external {
            file.row_sequence_provenance = None;
            file.copied_row_sequence = None;
            if is_ingest {
                if !single_file && !seen.insert(file.file_id()) {
                    return false;
                }
                file.partition_expr = ingest_scope.clone();
                if matches!(
                    file.format,
                    file::FileFormat::Parquet | file::FileFormat::NarthexSamples(_)
                ) {
                    ingested_bytes = ingested_bytes.saturating_add(file.file_size);
                }
            }
        }
        assigns_sequence = true;
        file.sequence = next_sequence.and_then(NonZeroU64::new);
        file.preserve_row_sequence = false;
        file.dedup_marker_trusted = !external && file.dedup_marker_trusted;
        true
    });
    if is_ingest && edit.series_indexes_to_add.is_empty() {
        // A samples-only ingest relies on an index that is already visible. Rejecting the edit
        // here keeps rows that no index describes out of the manifest.
        for file in &edit.files_to_add {
            let file = file.as_ref();
            if !matches!(file.format, file::FileFormat::NarthexSamples(_)) {
                continue;
            }
            let covered = current
                .version
                .ssts
                .series_indexes()
                .values()
                .any(|index| file::overlaps(&index.time_range(), &file.time_range));
            snafu::ensure!(
                covered,
                crate::error::InvalidRequestSnafu {
                    region_id,
                    reason: format!(
                        "Narthex samples {} overlap no series index ({:?})",
                        file.file_id, file.time_range
                    ),
                }
            );
        }
    }
    if assigns_sequence {
        edit.committed_sequence =
            Some(next_sequence.context(crate::error::InvalidRequestSnafu {
                region_id,
                reason: "Region sequence exhausted",
            })?);
    }
    Ok(ingested_bytes)
}

/// Checks the edit, writes and applies it.
async fn edit_region(
    region: &MitoRegionRef,
    edit: &mut RegionEdit,
    is_staging: bool,
) -> Result<()> {
    let region_id = region.region_id;
    let narthex_format =
        region.version().options.sst_format == Some(crate::sst::FormatType::Narthex);
    if narthex_format {
        for file in edit.files_to_add.iter().chain(&edit.series_indexes_to_add) {
            snafu::ensure!(
                file.region_id.table_id() == region_id.table_id() && file.valid_inventory(),
                crate::error::InvalidRequestSnafu {
                    region_id,
                    reason: "Invalid Narthex artifact for destination region"
                }
            );
        }
    }

    region.manifest_ctx.intern_edit_partition_exprs(edit);
    let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone()));
    let result = region
        .manifest_ctx
        .update_manifest(RegionLeaderState::Editing, action_list, is_staging)
        .await;
    if let Err(error) = &result
        && error.may_have_persisted_manifest_update()
    {
        // Recover the file list before accepting another edit after an uncertain write.
        region
            .manifest_ctx
            .manifest_manager
            .write()
            .await
            .stop()
            .await;
    }
    result.map(|_| ())
}

#[cfg(test)]
mod tests {
    use store_api::region_engine::RegionEngine;
    use store_api::region_request::RegionRequest;
    use store_api::storage::FileId;

    use super::*;
    use crate::sst::file::FileMeta;
    use crate::test_util::{CreateRequestBuilder, TestEnv};

    #[test]
    fn test_edit_queue_preserves_staging_bindings_and_import_source() {
        for (left, right) in [
            (None, None),
            (Some("a"), Some("a")),
            (None, Some("a")),
            (Some("a"), None),
            (Some("a"), Some("b")),
        ] {
            let external = RegionEditKind::Import { external: true };
            let internal = RegionEditKind::Import { external: false };
            let ingest = |partition_expr_version| RegionEditKind::Ingest {
                partition_expr_version,
            };
            for (left_kind, right_kind) in [
                (external, external),
                (internal, internal),
                (external, internal),
                (internal, external),
                (ingest(1), ingest(1)),
                (ingest(0), ingest(1)),
                (external, ingest(0)),
                (ingest(0), external),
            ] {
                let region_id = RegionId::new(1, 1);
                let mut queue = RegionEditQueue::new(region_id);
                let mut receivers = Vec::new();
                for (binding, kind) in [(left, left_kind), (right, right_kind)] {
                    let (sender, receiver) = tokio::sync::oneshot::channel();
                    let mut request =
                        RegionEditRequest::new(region_id, RegionEdit::default(), false, sender);
                    request.kind = kind;
                    request.staging_partition_expr = binding.map(str::to_string);
                    assert!(matches!(queue.enqueue(request), RegionEditDispatch::Queued));
                    receivers.push(receiver);
                }
                let first = queue.dequeue().unwrap();
                assert_eq!(left, first.staging_partition_expr.as_deref());
                assert_eq!(left_kind, first.kind);
                first.waiters.reply_with(|| Ok(()));
                assert!(receivers[0].try_recv().unwrap().is_ok());
                if left != right || left_kind != right_kind {
                    assert!(matches!(
                        receivers[1].try_recv(),
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                    ));
                    let second = queue.dequeue().unwrap();
                    assert_eq!(right, second.staging_partition_expr.as_deref());
                    assert_eq!(right_kind, second.kind);
                    second.waiters.reply_with(|| Ok(()));
                }
                assert!(receivers[1].try_recv().unwrap().is_ok());
                assert!(queue.is_empty());
            }
        }
    }

    /// A proof states whose allocator numbered a file's bytes, so admission keeps the proof of a
    /// route that read it out of committed inventory and drops what an external caller states
    /// about an object this region never saw.
    #[tokio::test]
    async fn test_region_edit_admission_of_row_sequence_proof() {
        use crate::sst::file::RowSequenceProvenance;

        let mut env = TestEnv::new().await;
        let engine = env.create_engine(Default::default()).await;
        let region_id = RegionId::new(1, 1);
        engine
            .handle_request(
                region_id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
        let region = engine.get_region(region_id).unwrap();
        let file = || {
            let file_id = FileId::random();
            FileMeta {
                region_id,
                file_id,
                row_sequence_provenance: Some(RowSequenceProvenance::Original),
                ..Default::default()
            }
        };
        let proved = |edit: &RegionEdit| edit.files_to_add[0].has_original_row_sequences();

        let original = crate::sst::file_metadata::FileMetadataInterner::new().intern(file().into());
        let mut external = RegionEdit {
            files_to_add: vec![original.clone()],
            ..Default::default()
        };
        prepare_region_edit(
            &region,
            &mut external,
            RegionEditKind::Import { external: true },
        )
        .unwrap();
        assert!(!proved(&external), "an external caller proves nothing");
        assert!(original.has_original_row_sequences());
        assert!(original.sequence.is_none());

        let mut inventory = RegionEdit {
            files_to_add: vec![file().into()],
            ..Default::default()
        };
        let allocation = std::ptr::from_ref(inventory.files_to_add[0].as_ref());
        prepare_region_edit(
            &region,
            &mut inventory,
            RegionEditKind::Import { external: false },
        )
        .unwrap();
        assert!(
            proved(&inventory),
            "a staging or copy route keeps the proof its inventory states"
        );
        assert_eq!(
            allocation,
            std::ptr::from_ref(inventory.files_to_add[0].as_ref())
        );
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn test_rejected_edit_does_not_stop_manifest(#[case] remove: bool) {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(Default::default()).await;
        let region_id = RegionId::new(1, 1);
        engine
            .handle_request(
                region_id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
        let region = engine.get_region(region_id).unwrap();
        let manifest_version = region.manifest_ctx.manifest_version().await;
        let file = FileMeta {
            region_id,
            file_id: FileId::random(),
            level: 2,
            ..Default::default()
        };
        let mut edit = if remove {
            RegionEdit {
                files_to_remove: vec![file],
                ..Default::default()
            }
        } else {
            RegionEdit {
                files_to_add: vec![file.into()],
                ..Default::default()
            }
        };
        region.set_editing(RegionLeaderState::Writable).unwrap();
        // Exercise persistence-side rejection, not the earlier worker admission guard.
        let error = edit_region(&region, &mut edit, false).await.unwrap_err();
        assert!(matches!(error, crate::error::Error::InvalidRequest { .. }));
        assert_eq!(
            manifest_version,
            region.manifest_ctx.manifest_version().await
        );
        assert!(
            !region
                .manifest_ctx
                .manifest_manager
                .read()
                .await
                .is_stopped()
        );
        assert!(
            region
                .version()
                .ssts
                .levels()
                .iter()
                .all(|level| level.files.is_empty())
        );
        // A rejected edit must not poison the manager for a subsequent valid update.
        region
            .manifest_ctx
            .update_manifest(
                RegionLeaderState::Editing,
                RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit::default())),
                false,
            )
            .await
            .unwrap();
        assert_eq!(
            manifest_version + 1,
            region.manifest_ctx.manifest_version().await
        );
    }
}
