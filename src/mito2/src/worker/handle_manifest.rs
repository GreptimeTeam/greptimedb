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

use std::collections::{HashMap, HashSet, VecDeque};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use common_telemetry::{debug, info, warn};
use parquet::file::metadata::PageIndexPolicy;
use snafu::{OptionExt, ResultExt};
use store_api::logstore::LogStore;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::{RegionId, SequenceNumber};

use crate::cache::CacheManagerRef;
use crate::cache::file_cache::{FileType, IndexKey};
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
use crate::metrics::WRITE_CACHE_INFLIGHT_DOWNLOAD;
use crate::region::opener::{
    RegionLoadCacheTask, sanitize_region_options, version_builder_from_manifest,
};
use crate::region::options::RegionOptions;
use crate::region::version::VersionControlRef;
use crate::region::{MitoRegionRef, RegionLeaderState, RegionRoleState};
use crate::request::{
    BackgroundNotify, BuildIndexRequest, DdlRequest, DiscardUnflushedResult, OptionOutputTx,
    RegionChangeResult, RegionEditKind, RegionEditOutcome, RegionEditRequest, RegionEditResult,
    RegionSyncRequest, SenderDdlRequest, TruncateResult, WorkerRequest, WorkerRequestWithTime,
};
use crate::sst::index::IndexBuildType;
use crate::sst::{file, location};
use crate::wal::EntryId;
use crate::worker::handle_close;
use crate::worker::{RegionWorkerLoop, WorkerListener};

pub(crate) type RegionEditQueues = HashMap<RegionId, RegionEditQueue>;

/// Outcome of admitting a region edit, independent of subsequent region role changes.
pub(crate) enum RegionEditDispatch {
    Started,
    Queued,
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
        fn mergeable_import(request: &RegionEditRequest) -> Option<(bool, bool)> {
            let external = match request.kind {
                RegionEditKind::Import { external } => (external, false),
                RegionEditKind::Ingest => (true, true),
                #[cfg(feature = "enterprise")]
                RegionEditKind::Compaction(_) => return None,
            };
            let edit = &request.edit;
            // Only the `RegionEdit`:
            // 1. contains the "raw" (file without a sequence) files to add,
            // 2. and no `committed_sequence`,
            // 3. and all other fields are empty,
            // can it be merged.
            //
            // However, merging them means they will all share a same sequence, and if there are
            // overlapping data in the files, the dedup is uncertain. This is a caution that must
            // be noticed for editing region.
            (edit.files_to_add.iter().all(|f| f.sequence.is_none())
                && edit.files_to_remove.is_empty()
                && edit.series_indexes_to_add.is_empty()
                && edit.series_indexes_to_remove.is_empty()
                && edit.timestamp_ms.is_none()
                && edit.compaction_time_window.is_none()
                && edit.flushed_entry_id.is_none()
                && edit.flushed_sequence.is_none()
                && edit.committed_sequence.is_none()
                && edit.wal_recovery == WalRecoveryEdit::default())
            .then_some(external)
        }

        let mut merged = self.requests.pop_front()?;
        let Some(external) = mergeable_import(&merged) else {
            return Some(merged);
        };

        // Merging must preserve the source and staging binding of every import.
        while let Some(request) = self.requests.pop_front_if(|request| {
            mergeable_import(request) == Some(external)
                && request.expected_partition_expr_version == merged.expected_partition_expr_version
                && request.staging_partition_expr == merged.staging_partition_expr
        }) {
            merged.edit.files_to_add.extend(request.edit.files_to_add);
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

        let version_builder = version_builder_from_manifest(
            &manifest,
            metadata,
            region.file_purger.clone(),
            new_mutable,
            region_options,
        );
        let version = version_builder.build();
        region.version_control.overwrite_current(Arc::new(version));
        // Restore last sequence from the manifest.
        if let Some(sequence) = manifest.committed_sequence {
            region.version_control.update_last_sequence(sequence);
        }

        let updated = manifest.manifest_version > original_manifest_version;
        let _ = sender.send(Ok((manifest.manifest_version, updated)));
    }
}

impl<S: LogStore> RegionWorkerLoop<S> {
    fn is_import_without_staging_binding(request: &RegionEditRequest) -> bool {
        matches!(request.kind, RegionEditKind::Import { .. } | RegionEditKind::Ingest)
            && request.staging_partition_expr.is_none()
    }

    /// Whether EnterStaging is pending in the worker, flush, or compaction queue.
    fn has_pending_enter_staging(&self, region_id: RegionId) -> bool {
        self.flush_scheduler.has_pending_enter_staging(region_id)
            || self
                .compaction_scheduler
                .has_pending_enter_staging(region_id)
            || self.pending_ddls.has_enter_staging(region_id)
    }

    /// Handles a newly received edit, rejecting unbound imports while EnterStaging drains
    /// previously accepted edits. Queued edits bypass this admission check.
    pub(crate) fn handle_incoming_region_edit(
        &mut self,
        request: RegionEditRequest,
    ) -> RegionEditDispatch {
        let region_id = request.region_id;
        if Self::is_import_without_staging_binding(&request)
            && self.has_pending_enter_staging(region_id)
        {
            request
                .waiters
                .reply_with(|| RegionBusySnafu { region_id }.fail());
            return RegionEditDispatch::Rejected;
        }
        self.handle_region_edit(request)
    }

    /// Executes an admitted edit and reports whether it started, queued, or failed synchronously.
    fn handle_region_edit(&mut self, request: RegionEditRequest) -> RegionEditDispatch {
        let region_id = request.region_id;
        let Some(region) = self.regions.get_region(region_id) else {
            request
                .waiters
                .reply_with(|| RegionNotFoundSnafu { region_id }.fail());
            return RegionEditDispatch::Rejected;
        };

        // Unbound imports must not be acknowledged into a manifest that staging can discard.
        if Self::is_import_without_staging_binding(&request) && region.in_staging_session() {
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

        let RegionEditRequest {
            region_id: _,
            kind,
            mut edit,
            waiters,
            preload_sst_cache,
            staging_partition_expr: _,
            expected_partition_expr_version,
        } = request;
        if expected_partition_expr_version.is_some() {
            if region.in_staging_session() || region.is_enter_staging() {
                waiters.reply_with(|| RejectWriteInStagingSnafu { region_id }.fail());
                return RegionEditDispatch::Rejected;
            }
            let current = region.expected_partition_expr_version();
            if expected_partition_expr_version != Some(current) {
                waiters.reply_with(|| {
                    super::handle_write::check_partition_expr_version(
                        region_id,
                        current,
                        expected_partition_expr_version,
                    )
                });
                return RegionEditDispatch::Rejected;
            }
        }
        #[cfg(feature = "enterprise")]
        if matches!(kind, RegionEditKind::Compaction(_)) && region.is_staging() {
            waiters.reply_with(|| RegionBusySnafu { region_id }.fail());
            return RegionEditDispatch::Rejected;
        }
        let preparation = match kind {
            RegionEditKind::Import { external } => {
                prepare_region_edit(&region, &mut edit, external)
            }
            RegionEditKind::Ingest => prepare_region_edit(&region, &mut edit, true),
            #[cfg(feature = "enterprise")]
            RegionEditKind::Compaction(_) => Ok(()),
        };
        if let Err(error) = preparation {
            let error = Arc::new(error);
            waiters.reply_with(|| Err(error.clone()).context(EditRegionSnafu { region_id }));
            return RegionEditDispatch::Rejected;
        }

        let ingested_parquet_bytes = match &kind {
            RegionEditKind::Ingest => match new_ingested_parquet_bytes(&region, &edit) {
                Ok(bytes) => bytes,
                Err(error) => {
                    let error = Arc::new(error);
                    waiters
                        .reply_with(|| Err(error.clone()).context(EditRegionSnafu { region_id }));
                    return RegionEditDispatch::Rejected;
                }
            },
            #[cfg(feature = "enterprise")]
            RegionEditKind::Compaction(_) => table_compaction_ingested_bytes(&edit),
            RegionEditKind::Import { .. } => 0,
        };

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

        let request_sender = self.sender.clone();
        let cache_manager = self.cache_manager.clone();
        let listener = self.listener.clone();
        // Now the region is in editing state.
        // Updates manifest in background.
        common_runtime::spawn_global(async move {
            let result = match kind {
                RegionEditKind::Import { .. } | RegionEditKind::Ingest => edit_region(
                    &region,
                    &mut edit,
                    cache_manager,
                    listener,
                    is_staging,
                    preload_sst_cache,
                )
                .await
                .map(|()| RegionEditOutcome::Written),
                #[cfg(feature = "enterprise")]
                RegionEditKind::Compaction(context) => {
                    crate::worker::handle_table_compaction::publish(&region, &context, edit.clone())
                        .await
                }
            }
            .map_err(Arc::new);
            let notify = WorkerRequest::Background {
                region_id,
                notify: BackgroundNotify::RegionEdit(RegionEditResult {
                    ingested_parquet_bytes,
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
                && written
                && edit_result
                    .edit
                    .files_to_add
                    .iter()
                    .any(|file| file.level < file::LEVEL_SHARED);

            if written {
                region
                    .region_stats
                    .ingested_parquet_bytes
                    .fetch_add(edit_result.ingested_parquet_bytes, Ordering::Relaxed);
                let mut edit = edit_result.edit;
                // A background publication can be superseded before its notification arrives.
                let guard = if !edit_result.update_region_state {
                    Some(region.manifest_ctx.manifest_manager.read().await)
                } else {
                    None
                };
                if let Some(manager) = &guard {
                    let manifest = manager.manifest();
                    edit.series_indexes_to_add.retain_mut(|file| {
                        if let Some(current) = manifest.series_indexes.get(&file.file_id) {
                            *file = current.as_ref().clone();
                            true
                        } else {
                            false
                        }
                    });
                    edit.series_indexes_to_remove
                        .retain(|id| !manifest.series_indexes.contains_key(&id.file_id()));
                    region
                        .version_control
                        .apply_edit(Some(edit), &[], region.file_purger.clone());
                } else {
                    let preload = edit_result.preload_sst_cache.then(|| {
                        edit.files_to_add
                            .iter()
                            .chain(&edit.series_indexes_to_add)
                            .filter(|file| !matches!(file.format, file::FileFormat::Parquet))
                            .map(|file| (file.file_id(), file.level))
                            .collect::<Vec<_>>()
                    });
                    region.apply_published_edit(edit, &[]).await;
                    if let Some(files) = preload
                        && let Some(cache) = self.cache_manager.write_cache()
                    {
                        preload_narthex_files(&region, cache, &self.listener, files);
                    }
                }
            }
            if edit_result.update_region_state {
                region.switch_state_to_writable(RegionLeaderState::Editing);
            }

            need_compaction
        };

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
            // Rejected edits produce no completion notification. Keep draining them so neither
            // the next edit nor the staging boundary is stranded. Execution bypasses admission.
            match self.handle_region_edit(request) {
                RegionEditDispatch::Started | RegionEditDispatch::Queued => return,
                RegionEditDispatch::Rejected => continue,
            }
        }
    }

    /// Writes truncate action to the manifest and then applies it to the region in background.
    pub(crate) fn handle_manifest_truncate_action(
        &self,
        region: MitoRegionRef,
        truncate: RegionTruncate,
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
        let is_staging = region.is_staging();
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
            // Write region truncated to manifest.
            let action_list =
                RegionMetaActionList::with_action(RegionMetaAction::Truncate(truncate.clone()));

            let result = match durable {
                Ok(()) => manifest_ctx
                    .update_manifest(RegionLeaderState::Truncating, action_list, is_staging)
                    .await
                    .map(|_| ()),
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
        let is_staging = region.is_staging();
        // Now the region is in altering state.
        common_runtime::spawn_global(async move {
            let new_meta = change.metadata.clone();
            let action_list = RegionMetaActionList::with_action(RegionMetaAction::Change(change));

            let result = region
                .manifest_ctx
                .update_manifest(RegionLeaderState::Altering, action_list, is_staging)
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

#[cfg(feature = "enterprise")]
fn table_compaction_ingested_bytes(edit: &RegionEdit) -> u64 {
    if edit.files_to_remove.is_empty()
        || edit
            .files_to_remove
            .iter()
            .any(|f| f.level != file::LEVEL_SHARED)
    {
        return 0;
    }
    let mut bytes = 0u64;
    for output in &edit.files_to_add {
        if output.level != 0 {
            return 0;
        }
        bytes = bytes.saturating_add(output.file_size);
    }
    bytes
}

/// Visits only incoming files and uses existing per-level maps for duplicate checks.
/// A shared file with unknown target coverage cannot be charged in full to every region.
fn new_ingested_parquet_bytes(region: &MitoRegionRef, edit: &RegionEdit) -> Result<u64> {
    let version = region.version();
    let scope = crate::region::parse_partition_expr(version.metadata.partition_expr.as_deref())?;
    let mut seen = HashSet::with_capacity(edit.files_to_add.len());
    let mut bytes = 0u64;
    let mut unscoped_files = 0;
    for file in &edit.files_to_add {
        if !seen.insert(file.file_id)
            || version
                .ssts
                .levels()
                .iter()
                .any(|level| level.files.contains_key(&file.file_id))
        {
            continue;
        }
        if file.partition_expr.as_deref() != scope.as_ref() {
            unscoped_files += 1;
            continue;
        }
        bytes = bytes.saturating_add(file.file_size);
    }
    if unscoped_files > 0 {
        warn!(
            "Bulk SST write load excludes {unscoped_files} files without matching region scope, region_id: {}",
            region.region_id
        );
    }
    Ok(bytes)
}

fn prepare_region_edit(
    region: &MitoRegionRef,
    edit: &mut RegionEdit,
    external: bool,
) -> Result<()> {
    let region_id = region.region_id;
    region.version().options.validate_file_formats(
        region_id,
        &edit.files_to_add,
        &edit.series_indexes_to_add,
    )?;
    snafu::ensure!(
        edit.series_indexes_to_add.is_empty(),
        crate::error::InvalidRequestSnafu {
            region_id,
            reason: "only a pinned Narthex maintenance build can publish sequence coverage",
        }
    );
    edit.validate_shared_reclassification(region_id)?;
    let current = region.version_control.current();
    let shared = &current.version.ssts.levels()[file::SHARED_LEVEL_SLOT].files;
    // Shared adoption is L0-only. The manifest is keyed by FileId and would
    // replace an existing reference, but installing a shared handle detaches
    // only the L0 handle, so an existing L1 reference would leave two live
    // handles for one file and duplicate its rows until reopen.
    let l1_files = &current.version.ssts.levels()[1].files;
    snafu::ensure!(
        edit.files_to_add
            .iter()
            .all(|file| file.level != file::LEVEL_SHARED || !l1_files.contains_key(&file.file_id)),
        crate::error::InvalidRequestSnafu {
            region_id,
            reason: "Cannot adopt an existing L1 SST as shared; adoption is L0-only",
        }
    );
    snafu::ensure!(
        edit.files_to_remove
            .iter()
            .all(|file| file.level < file::LEVEL_SHARED && !shared.contains_key(&file.file_id))
            && edit
                .files_to_add
                .iter()
                .all(|file| file::is_supported_level(file.level)
                    && (file.level != file::LEVEL_SHARED
                        || file.region_id.table_id() == region_id.table_id())),
        crate::error::InvalidRequestSnafu {
            region_id,
            reason: "Invalid shared SST import or removal"
        }
    );
    for file in &edit.files_to_add {
        if let Some(existing) = shared.get(&file.file_id) {
            let existing = existing.meta_ref();
            let mut imported = file.clone();
            imported.sequence = existing.sequence;
            imported.preserve_row_sequence = false;
            imported.dedup_marker_trusted = existing.dedup_marker_trusted;
            snafu::ensure!(
                &imported == existing,
                crate::error::InvalidRequestSnafu {
                    region_id,
                    reason: "Shared SST import conflicts with a visible reference",
                }
            );
        }
    }
    let existing_sequence = |file: &file::FileMeta| {
        shared
            .get(&file.file_id)
            .and_then(|handle| handle.meta_ref().sequence)
    };
    // A repeat of a still-visible shared import is not a new admission. Retired
    // imports are not tracked: compaction retries must never re-import old inputs.
    let same_import = !edit.files_to_add.is_empty()
        && edit.files_to_remove.is_empty()
        && edit
            .files_to_add
            .iter()
            .all(|file| existing_sequence(file).is_some());
    let sequence =
        if same_import || (edit.files_to_add.is_empty() && edit.files_to_remove.is_empty()) {
            None
        } else {
            let sequence = current.last_sequence.checked_add(1).context(
                crate::error::InvalidRequestSnafu {
                    region_id,
                    reason: "Region sequence exhausted",
                },
            )?;
            edit.committed_sequence = Some(sequence);
            NonZeroU64::new(sequence)
        };
    for file in &mut edit.files_to_add {
        let existing_shared = shared.get(&file.file_id).map(|handle| handle.meta_ref());
        file.sequence = existing_shared.and_then(|meta| meta.sequence).or(sequence);
        file.preserve_row_sequence = false;
        let trusted = !external && file.dedup_marker_trusted;
        file.dedup_marker_trusted =
            existing_shared.map_or(trusted, |meta| meta.dedup_marker_trusted);
    }
    Ok(())
}

/// Checks the edit, writes and applies it.
async fn edit_region(
    region: &MitoRegionRef,
    edit: &mut RegionEdit,
    cache_manager: CacheManagerRef,
    listener: WorkerListener,
    is_staging: bool,
    preload_sst_cache: bool,
) -> Result<()> {
    let region_id = region.region_id;
    // Editing fences new Narthex publications. Read the manifest after taking
    // that fence so a retired input cannot silently acknowledge invalidation.
    if !edit.series_indexes_to_remove.is_empty() {
        let manifest = region.manifest_ctx.manifest().await;
        let mut windows = HashSet::new();
        for id in &edit.series_indexes_to_remove {
            let file = manifest
                .series_indexes
                .get(&id.file_id())
                .filter(|file| file.file_id() == *id)
                .context(RegionBusySnafu { region_id })?;
            if let Some(window) = file.series_window() {
                windows.insert(window.start);
            }
        }
        edit.series_indexes_to_remove.extend(
            manifest
                .series_indexes
                .values()
                .filter(|file| {
                    file.series_window()
                        .is_some_and(|w| windows.contains(&w.start))
                })
                .map(|file| file.file_id()),
        );
        edit.series_indexes_to_remove
            .sort_unstable_by_key(|id| id.file_id());
        edit.series_indexes_to_remove.dedup();
    }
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
    if let Some(write_cache) = cache_manager.write_cache()
        && preload_sst_cache
        && !narthex_format
    {
        // TODO: Schedule Parquet edit preloads on the region cache worker as well.
        for file_meta in &edit.files_to_add {
            let write_cache = write_cache.clone();
            let layer = region.access_layer.clone();
            let listener = listener.clone();

            let index_key = IndexKey::new(region_id, file_meta.file_id, FileType::Parquet);
            let remote_path =
                location::sst_file_path(layer.table_dir(), file_meta.file_id(), layer.path_type());

            let has_downloadable_index = file_meta.has_downloadable_index();
            let index_file_size = file_meta.index_file_size();

            let index_file_index_key = IndexKey::new(
                region_id,
                file_meta.index_id().file_id.file_id(),
                FileType::Puffin(file_meta.index_version),
            );
            let index_remote_path = location::index_file_path(
                layer.table_dir(),
                file_meta.index_id(),
                layer.path_type(),
            );

            let file_size = file_meta.file_size;
            common_runtime::spawn_global(async move {
                WRITE_CACHE_INFLIGHT_DOWNLOAD.add(1);

                let parquet_cached = write_cache
                    .file_cache()
                    .download_if_absent(index_key, &remote_path, layer.object_store(), file_size)
                    .await;

                if parquet_cached.is_ok() {
                    // Triggers the filling of the parquet metadata cache.
                    // The parquet file is already downloaded.
                    let mut cache_metrics = Default::default();
                    let _ = write_cache
                        .file_cache()
                        .get_parquet_meta_data(
                            index_key,
                            &mut cache_metrics,
                            PageIndexPolicy::Optional,
                        )
                        .await;
                }
                if has_downloadable_index {
                    // also download puffin file
                    if let Err(err) = write_cache
                        .download(
                            index_file_index_key,
                            &index_remote_path,
                            layer.object_store(),
                            index_file_size,
                        )
                        .await
                    {
                        common_telemetry::error!(
                            err; "Failed to download puffin file, region_id: {}, index_file_index_key: {:?}, index_remote_path: {}", region_id, index_file_index_key, index_remote_path
                        );
                    }
                }

                WRITE_CACHE_INFLIGHT_DOWNLOAD.sub(1);
                if matches!(parquet_cached, Ok(true)) {
                    listener.on_file_cache_filled(index_key.file_id);
                }
            });
        }
    }

    info!(
        "Applying {edit:?} to region {}, is_staging: {}",
        region_id, is_staging
    );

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

fn preload_narthex_files(
    region: &MitoRegionRef,
    cache: &crate::cache::write_cache::WriteCacheRef,
    listener: &WorkerListener,
    files: Vec<(file::RegionFileId, file::Level)>,
) {
    let Some(permit) = cache.reserve_edit_preload() else {
        return;
    };
    let version = region.version();
    let files: Vec<_> = files
        .into_iter()
        .filter_map(|(id, level)| {
            version
                .ssts
                .series_indexes()
                .get(&id.file_id())
                .or_else(|| {
                    version.ssts.levels()[file::level_slot(level)?]
                        .files
                        .get(&id.file_id())
                })
                .filter(|handle| handle.file_id() == id)
                .cloned()
        })
        .collect();
    if !files.is_empty() {
        cache.load_region_cache(RegionLoadCacheTask::NarthexEdit {
            permit,
            layer: region.access_layer.clone(),
            files,
            listener: listener.clone(),
        });
    }
}

#[cfg(test)]
mod tests {
    use store_api::region_engine::RegionEngine;
    use store_api::region_request::RegionRequest;
    use store_api::storage::FileId;

    use super::*;
    use crate::sst::file::{FileMeta, LEVEL_SHARED};
    use crate::test_util::{CreateRequestBuilder, TestEnv};

    #[test]
    fn edit_queue_keeps_partition_fences_separate() {
        let region_id = RegionId::new(1, 0);
        for (left, right, merged) in [
            (None, Some(0), false),
            (Some(0), Some(1), false),
            (Some(1), Some(1), true),
        ] {
            let mut queue = RegionEditQueue::new(region_id);
            let mut callers = Vec::new();
            for version in [left, right] {
                let (tx, rx) = tokio::sync::oneshot::channel();
                let mut edit = RegionEditRequest::new(region_id, RegionEdit::default(), false, tx);
                edit.kind = RegionEditKind::Ingest;
                edit.expected_partition_expr_version = version;
                assert!(matches!(queue.enqueue(edit), RegionEditDispatch::Queued));
                callers.push(rx);
            }
            let request = queue.dequeue().unwrap();
            assert_eq!(request.expected_partition_expr_version, left);
            request.waiters.reply_with(|| Ok(()));
            assert!(callers[0].try_recv().unwrap().is_ok());
            assert_eq!(callers[1].try_recv().is_ok(), merged);
            assert_eq!(queue.dequeue().is_none(), merged);
        }
    }

    #[cfg(feature = "enterprise")]
    #[test]
    fn test_table_compaction_ingested_bytes() {
        let files = |levels: &[u8]| {
            levels
                .iter()
                .map(|&level| FileMeta {
                    level,
                    file_size: 7,
                    ..Default::default()
                })
                .collect()
        };
        for (removed, added, expected) in [
            (&[LEVEL_SHARED, LEVEL_SHARED][..], &[0, 0][..], 14),
            (&[LEVEL_SHARED, 0], &[0], 0),
            (&[LEVEL_SHARED], &[0, 1], 0),
            (&[], &[0], 0),
            (&[LEVEL_SHARED], &[], 0),
        ] {
            let edit = RegionEdit {
                files_to_remove: files(removed),
                files_to_add: files(added),
                ..Default::default()
            };
            assert_eq!(expected, table_compaction_ingested_bytes(&edit));
        }
    }

    #[test]
    fn test_edit_queue_preserves_ingestion_source() {
        for kinds in [[false, true], [true, false], [true, true]] {
            let mut queue = RegionEditQueue::new(RegionId::new(1, 1));
            let mut receivers = Vec::new();
            for ingest in kinds {
                let (tx, rx) = tokio::sync::oneshot::channel();
                let mut request =
                    RegionEditRequest::new(RegionId::new(1, 1), RegionEdit::default(), false, tx);
                if ingest {
                    request.kind = RegionEditKind::Ingest;
                }
                queue.enqueue(request);
                receivers.push(rx);
            }
            let first = queue.dequeue().unwrap();
            assert_eq!(matches!(first.kind, RegionEditKind::Ingest), kinds[0]);
            first.waiters.reply_with(|| Ok(()));
            assert!(receivers[0].try_recv().unwrap().is_ok());
            if kinds[0] == kinds[1] {
                assert!(receivers[1].try_recv().unwrap().is_ok());
            } else {
                assert!(receivers[1].try_recv().is_err());
                let second = queue.dequeue().unwrap();
                assert_eq!(matches!(second.kind, RegionEditKind::Ingest), kinds[1]);
                second.waiters.reply_with(|| Ok(()));
                assert!(receivers[1].try_recv().unwrap().is_ok());
            }
            assert!(queue.is_empty());
        }
    }

    #[test]
    fn test_edit_queue_preserves_staging_bindings_and_import_source() {
        for (left, right) in [
            (None, None),
            (Some("a"), Some("a")),
            (None, Some("a")),
            (Some("a"), None),
            (Some("a"), Some("b")),
        ] {
            for (left_external, right_external) in
                [(true, true), (false, false), (true, false), (false, true)]
            {
                let region_id = RegionId::new(1, 1);
                let mut queue = RegionEditQueue::new(region_id);
                let mut receivers = Vec::new();
                for (binding, external) in [(left, left_external), (right, right_external)] {
                    let (sender, receiver) = tokio::sync::oneshot::channel();
                    let mut request =
                        RegionEditRequest::new(region_id, RegionEdit::default(), false, sender);
                    request.kind = RegionEditKind::Import { external };
                    request.staging_partition_expr = binding.map(str::to_string);
                    assert!(matches!(queue.enqueue(request), RegionEditDispatch::Queued));
                    receivers.push(receiver);
                }
                let first = queue.dequeue().unwrap();
                assert_eq!(left, first.staging_partition_expr.as_deref());
                assert!(
                    matches!(first.kind, RegionEditKind::Import { external } if external == left_external)
                );
                first.waiters.reply_with(|| Ok(()));
                assert!(receivers[0].try_recv().unwrap().is_ok());
                if left != right || left_external != right_external {
                    assert!(matches!(
                        receivers[1].try_recv(),
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                    ));
                    let second = queue.dequeue().unwrap();
                    assert_eq!(right, second.staging_partition_expr.as_deref());
                    assert!(
                        matches!(second.kind, RegionEditKind::Import { external } if external == right_external)
                    );
                    second.waiters.reply_with(|| Ok(()));
                }
                assert!(receivers[1].try_recv().unwrap().is_ok());
                assert!(queue.is_empty());
            }
        }
    }

    #[rstest::rstest]
    #[case::shared_removal(false)]
    #[case::unsupported_level(true)]
    #[tokio::test]
    async fn test_rejected_edit_does_not_stop_manifest(#[case] unsupported_level: bool) {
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
            level: if unsupported_level {
                // An ordinary-looking but unallocated level; rejected in every build.
                2
            } else {
                LEVEL_SHARED
            },
            ..Default::default()
        };
        let mut edit = if unsupported_level {
            RegionEdit {
                files_to_add: vec![file],
                ..Default::default()
            }
        } else {
            RegionEdit {
                files_to_remove: vec![file],
                ..Default::default()
            }
        };
        region.set_editing(RegionLeaderState::Writable).unwrap();
        // Exercise persistence-side rejection, not the earlier worker admission guard.
        let error = edit_region(
            &region,
            &mut edit,
            engine.cache_manager(),
            WorkerListener::default(),
            false,
            false,
        )
        .await
        .unwrap_err();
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
