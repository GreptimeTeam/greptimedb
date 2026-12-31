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

//! Shared state and lifecycle of a region instance.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use common_telemetry::{error, info, warn};
use snafu::ensure;
use store_api::ManifestVersion;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::RegionId;
use tokio::sync::RwLockWriteGuard;
use tokio_util::sync::CancellationToken;

use crate::engine::region_hook::{PendingManifestHook, RegionHookRef};
use crate::error::{
    CatchupAbandonedSnafu, CompactionCancelledSnafu, Error, InvalidRequestSnafu, RegionBusySnafu,
    RegionLeaseExpiredSnafu, RegionStoppedSnafu, RegionTruncatedSnafu, Result,
    SeriesIndexMergeExpiredSnafu, SeriesIndexPublicationRejectedSnafu, UnexpectedSnafu,
    UpdateManifestSnafu,
};
use crate::lease::NodeLease;
use crate::manifest::action::{
    PendingTail, RegionEdit, RegionManifest, RegionMetaAction, RegionMetaActionList,
    RegionTruncate, TruncateKind,
};
use crate::manifest::manager::{ManifestTarget, RegionManifestManager};
use crate::region::state::Publication;
use crate::region::state_control::RegionStateControl;
use crate::region::{
    IndexBuildSource, IndexPublication, IndexPublicationStale, MitoRegionRef, RegionMapRef,
    TailPublication, TailsEditor, WriteGuardRegistry,
};
use crate::region::{LeaderMode, RegionOperation};
use crate::region::{LeaderState, RegionState};
use crate::sst::file::{FileHandle, FileMeta, FileTimeRange, RegionFileId, overlaps};
use crate::sst::file_metadata::FileMetadataInternerRef;

/// State, manifest and lifecycle shared by tasks for one region instance.
#[derive(Debug)]
pub(crate) struct RegionContext {
    /// Manager to maintain manifest for this region. Logical writes go through
    /// [`update_locked`](Self::update_locked) (or an [`update_manifest`](Self::update_manifest)
    /// variant; a replay of pending tails makes the same write unchecked, and the end of staging
    /// commits through [`commit_staged_locked`](Self::commit_staged_locked)) so they produce a
    /// [`PendingManifestHook`].
    pub(crate) manifest_manager: tokio::sync::RwLock<RegionManifestManager>,
    /// Edit producers share the manager's interner without locking the manifest.
    /// The manager and its interner are fixed at open for the region's lifetime.
    file_metadata_interner: FileMetadataInternerRef,
    /// Whether [`Self::manifest_manager`] publishes the manifest by conditional create, which is
    /// fixed when the manager is opened.
    conditional_publication: bool,
    /// State control shared by the worker and background manifest writers.
    pub(crate) state_control: RegionStateControl,
    /// Whether a tail replay's manifest update has an uncertain result: it may be saved in
    /// storage without being applied to this instance's manifest. Tracked only without
    /// conditional publication, where a later update takes a new version instead of
    /// conflicting with a saved one. A value left by an ended replay task keeps discards busy
    /// until a replay of this instance publishes or the region is reopened.
    replay_publication_uncertain: AtomicBool,
    /// Optional region hook for observing manifest mutations.
    hook: Option<RegionHookRef>,
    /// File IDs a writer of this region has not published yet.
    pub(crate) write_guard_registry: WriteGuardRegistry,
    /// Cancelled once the region is stopped, see [crate::region::MitoRegion::stop].
    pub(crate) stopped: CancellationToken,
    /// Notifications that the region became writable sent to its worker.
    #[cfg(test)]
    pub(crate) writable_notifications: std::sync::atomic::AtomicUsize,
}

/// Distinguishes a validation refusal before the manifest update from a failed
/// manifest update attempt. Only the latter requires the worker to run recovery
/// or installation handling.
#[derive(Debug)]
pub(crate) enum SeriesIndexPublishFailure {
    Rejected(Error),
    CommitAttemptFailed(Error),
}

impl RegionContext {
    pub(crate) fn new(
        manager: RegionManifestManager,
        state: RegionState,
        hook: Option<RegionHookRef>,
        node_lease: Arc<NodeLease>,
    ) -> Self {
        RegionContext {
            conditional_publication: manager.is_conditional_publication(),
            file_metadata_interner: manager.file_metadata_interner().clone(),
            state_control: RegionStateControl::new(
                manager.manifest().metadata.region_id,
                state,
                node_lease,
                manager.checkpointer().paused(),
            ),
            manifest_manager: tokio::sync::RwLock::new(manager),
            replay_publication_uncertain: AtomicBool::new(false),
            hook,
            write_guard_registry: WriteGuardRegistry::new(),
            stopped: CancellationToken::new(),
            #[cfg(test)]
            writable_notifications: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// The worker retains the original edit for version control. Share partition expressions
    /// before cloning, while freshly written or decoded files can still be normalized in place.
    pub(crate) fn intern_edit_partition_exprs(&self, edit: &mut RegionEdit) {
        for file in edit
            .files_to_add
            .iter_mut()
            .chain(&mut edit.series_indexes_to_add)
        {
            self.file_metadata_interner
                .intern_partition_expr_in_place(file);
        }
    }

    /// Returns the region hook if one is registered.
    pub(crate) fn hook(&self) -> Option<RegionHookRef> {
        self.hook.clone()
    }

    pub(crate) async fn manifest_version(&self) -> ManifestVersion {
        self.manifest_manager
            .read()
            .await
            .manifest()
            .manifest_version
    }

    pub(crate) async fn has_update(&self) -> Result<bool> {
        self.manifest_manager.read().await.has_update().await
    }

    /// Returns the latest manifest version in storage, at least the installed one. The listing
    /// runs without the manifest lock, so it does not hold up commits or a stop.
    pub(crate) async fn latest_stored_version(&self) -> Result<ManifestVersion> {
        let (store, installed) = {
            let manager = self.manifest_manager.read().await;
            (manager.store(), manager.last_version())
        };
        store.latest_version(installed).await
    }

    /// Waits for the in-flight checkpoint of a stopped manager. A stopped manager starts no
    /// checkpoint, so this instance no longer writes the manifest directory afterwards.
    ///
    /// Callers must not hold the manifest lock: this takes its read lock, and the lock is not
    /// reentrant. Under the lock, use [RegionManifestManager::wait_for_pending_checkpoint]
    /// instead. The wait itself holds no lock.
    pub(crate) async fn wait_for_checkpoint_after_stop(&self) {
        let done = {
            let manager = self.manifest_manager.read().await;
            debug_assert!(manager.is_stopped());
            manager.pending_checkpoint_completion()
        };
        done.await;
    }

    /// Returns the installed manifest version if the storage holds a newer one. The version is
    /// read under the manifest read lock, which is not held across the listing, so a caller
    /// rechecks it under the write lock before acting on it. It is the installed version, not
    /// `last_version`, which a failed commit leaves ahead of it.
    pub(crate) async fn installed_version_if_updated(&self) -> Result<Option<ManifestVersion>> {
        let (store, installed) = {
            let manager = self.manifest_manager.read().await;
            (manager.store(), manager.manifest().manifest_version)
        };
        // Lists without the read lock: held across the listing, it would let a queued writer
        // block every later reader.
        Ok(store
            .has_version_after(installed)
            .await?
            .then_some(installed))
    }

    /// Fences the region for a reload, see [Self::fence_for_reload], if it is still a Writable
    /// leader at `expected_version`. Returns whether it fenced the region.
    pub(crate) async fn fence_for_reload_if_unchanged(
        &self,
        manager: &mut RegionManifestManager,
        region_id: RegionId,
        expected_version: ManifestVersion,
    ) -> bool {
        let state = self.state_control.current_state();
        let version = manager.manifest().manifest_version;
        if state != RegionState::Leader(LeaderState::NORMAL) || version != expected_version {
            info!(
                "Region {region_id} is {state:?} at manifest version {version}, not a writable leader at version {expected_version}, not fencing it"
            );
            return false;
        }
        self.fence_for_reload(manager, region_id).await;
        true
    }

    /// Installs the manifest changes from the current version to the target version (inclusive).
    ///
    /// Returns installed [RegionManifest].
    /// **Note**: This function is not guaranteed to install the target version strictly.
    /// The installed version may be greater than the target version.
    pub(crate) async fn install_manifest_to(
        &self,
        version: ManifestVersion,
    ) -> Result<Arc<RegionManifest>> {
        let mut manager = self.manifest_manager.write().await;
        manager.install_manifest_to(version).await?;

        Ok(manager.manifest())
    }

    /// Selects the destination from the state acquired by [RegionStateControl::begin_edit]. The region
    /// can change role while the edit waits for the manifest lock.
    pub(crate) async fn update_manifest_for_edit(
        &self,
        editing: LeaderState,
        actions: RegionMetaActionList,
    ) -> Result<ManifestVersion> {
        debug_assert_eq!(editing.operation(), Some(RegionOperation::Edit));
        let target = if editing.mode() == LeaderMode::Staging {
            ManifestTarget::Staged
        } else {
            ManifestTarget::Committed
        };
        self.update_manifest(editing, actions, target).await
    }

    /// The partition change is staged before the region enters staging mode.
    pub(crate) async fn update_manifest_for_enter_staging(
        &self,
        actions: RegionMetaActionList,
    ) -> Result<ManifestVersion> {
        self.update_manifest(
            LeaderState::ENTERING_STAGING,
            actions,
            ManifestTarget::Staged,
        )
        .await
    }

    /// Publishes a flush against the leader mode required by its reason.
    pub(crate) async fn update_manifest_for_flush(
        &self,
        reason: crate::flush::FlushReason,
        actions: RegionMetaActionList,
    ) -> Result<ManifestVersion> {
        let publication = if reason == crate::flush::FlushReason::Downgrading {
            Publication::Operation(LeaderState::DOWNGRADING)
        } else {
            Publication::Flush
        };
        self.update_manifest_with_state_check(
            actions,
            ManifestTarget::Committed,
            false,
            |state, id| state.validate_publication(id, publication),
        )
        .await
    }

    /// Publishes directly to the visible manifest (copy, alter, truncate or flush).
    pub(crate) async fn update_committed(
        &self,
        expected: LeaderState,
        actions: RegionMetaActionList,
    ) -> Result<ManifestVersion> {
        self.update_manifest(expected, actions, ManifestTarget::Committed)
            .await
    }

    /// Updates the manifest if current state is `expect_state`.
    async fn update_manifest(
        &self,
        expect_state: LeaderState,
        action_list: RegionMetaActionList,
        target: ManifestTarget,
    ) -> Result<ManifestVersion> {
        self.update_manifest_with_state_check(
            action_list,
            target,
            expect_state.operation() == Some(RegionOperation::Edit),
            |state, id| state.validate_publication(id, Publication::Operation(expect_state)),
        )
        .await
    }

    /// Retires unused indexes in the same manifest version as the sample range truncate.
    pub(crate) async fn update_manifest_for_partial_truncate(
        &self,
        truncate: RegionTruncate,
        ranges: &[FileTimeRange],
    ) -> Result<Vec<RegionFileId>> {
        let manager = self.manifest_manager.write().await;
        let manifest = manager.manifest();
        let region_id = truncate.region_id;
        self.state_control
            .current_state()
            .validate_publication(region_id, Publication::Operation(LeaderState::TRUNCATING))?;
        let TruncateKind::Partial { files_to_remove } = &truncate.kind else {
            return UnexpectedSnafu {
                reason: "expected a partial truncate",
            }
            .fail();
        };
        let removed: HashSet<_> = files_to_remove.iter().map(|file| file.file_id).collect();
        let surviving_ranges: Vec<_> = manifest
            .files
            .values()
            .filter(|sample| !removed.contains(&sample.file_id))
            .map(|sample| sample.time_range)
            .collect();
        let indexes: Vec<_> = manifest
            .series_indexes
            .values()
            .filter(|index| {
                ranges
                    .iter()
                    .any(|range| overlaps(&index.time_range, range))
                    && !surviving_ranges
                        .iter()
                        .any(|range| overlaps(&index.time_range, range))
            })
            .map(|index| index.file_id())
            .collect();
        if removed.is_empty() && indexes.is_empty() {
            return Ok(indexes);
        }
        let timestamp_ms = truncate.timestamp_ms;
        let mut actions = RegionMetaActionList::with_action(RegionMetaAction::Truncate(truncate));
        if !indexes.is_empty() {
            actions.actions.push(RegionMetaAction::Edit(RegionEdit {
                series_indexes_to_remove: indexes.clone(),
                timestamp_ms,
                ..Default::default()
            }));
        }
        self.update_and_fire(manager, actions, ManifestTarget::Committed)
            .await?;
        Ok(indexes)
    }

    /// Updates the manifest for compaction.
    ///
    /// Compaction may finish while a direct external region edit is in the transient
    /// `Editing` state. Direct external edits can remove files both when followers
    /// apply sync-region metadata and when a writable leader performs a direct edit
    /// such as `edit_region()`. Allowing compaction to publish in `Editing` is still
    /// safe because publication happens under the manifest write lock and compaction
    /// rechecks that its input files are still valid before committing.
    ///
    /// This intentionally writes to the committed manifest.
    /// Entering staging cancels or waits for active compactions before switching the
    /// region to `Staging`, so a compaction that started before staging still finishes
    /// against the normal manifest. Even if a manual compaction is requested while the
    /// region is already staging, compaction only sees SSTs in the normal visible
    /// region version; SSTs from staging manifests are not applied to region version
    /// control until staging exits successfully.
    pub(crate) async fn update_manifest_for_compaction(
        &self,
        action_list: RegionMetaActionList,
    ) -> Result<ManifestVersion> {
        self.update_manifest_with_state_check(
            action_list,
            ManifestTarget::Committed,
            false,
            Self::check_compaction_state,
        )
        .await
    }

    /// Checks the proposal against the current manifest under the same write lock as
    /// the ordinary edit checks and commit. Disjoint edits need not share a version.
    ///
    /// `check` may replace the edit's file metadata with the current manifest
    /// entries, so a publication can record the inputs it removes without trusting
    /// pick-time metadata (for example, index metadata updated since the pick).
    pub(crate) async fn update_manifest_for_remote_compaction(
        &self,
        mut edit: RegionEdit,
        check: impl FnOnce(&RegionManifest, &mut RegionEdit) -> Result<()>,
    ) -> Result<(RegionEdit, ManifestVersion)> {
        let mut manager = self.manifest_manager.write().await;
        let manifest = self.remote_compaction_manifest(&manager)?;
        check(&manifest, &mut edit)?;
        self.intern_edit_partition_exprs(&mut edit);
        let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone()));
        Self::validate_edit_actions(&manifest, &action_list)?;
        let pending = match self
            .update_locked(&mut manager, action_list, ManifestTarget::Committed)
            .await
        {
            Ok(pending) => pending,
            Err(err) => {
                // Legacy storage allocates a version before saving the delta. If it
                // landed but its reply was lost, the next writer could checkpoint a
                // view missing this edit. A conditional conflict already fenced us.
                if !manager.is_stopped() && err.may_have_persisted_manifest_update() {
                    self.fence_for_reload(&mut manager, manifest.metadata.region_id)
                        .await;
                }
                return Err(err);
            }
        };
        let version = self.unlock_and_fire(manager, pending).await;
        Ok((edit, version))
    }

    /// Returns the manifest for a guarded remote publication. Also used to preflight
    /// the SST hook: do not report files if publication is already known to be invalid.
    pub(crate) fn remote_compaction_manifest(
        &self,
        manager: &RegionManifestManager,
    ) -> Result<Arc<RegionManifest>> {
        let manifest = manager.manifest();
        let region_id = manifest.metadata.region_id;
        let state = self.state_control.current_state();
        ensure!(
            state.can_publish_remote_compaction(),
            UpdateManifestSnafu { region_id, state }
        );
        ensure!(
            !manager.is_stopped() && !self.state_control.is_stopped(),
            RegionStoppedSnafu { region_id }
        );
        self.state_control.ensure_leader_lease_or_downgrading()?;
        self.ensure_commit_deadline(manager)?;
        Ok(manifest)
    }

    fn check_compaction_state(state: RegionState, region_id: RegionId) -> Result<()> {
        ensure!(
            state.can_publish_compaction(),
            UpdateManifestSnafu { region_id, state }
        );
        Ok(())
    }

    /// Validates the pinned inputs and publishes a maintenance edit under one lock.
    ///
    /// Publishes merged or expired series indexes. Normal edits may run concurrently:
    /// the checks below and the commit share the manifest write lock, so a publication
    /// whose inputs are still current commits regardless of an `Editing` state left by
    /// an unrelated edit. Staged edits publish to a different manifest and are rejected.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn publish_series_indexes(
        &self,
        edit: &RegionEdit,
        truncated: Option<crate::wal::EntryId>,
        metadata: &RegionMetadataRef,
        inputs: &[FileHandle],
        enforce_output_validation: bool,
        active_region: Option<(&RegionMapRef, &MitoRegionRef)>,
        deadline: Option<tokio::time::Instant>,
        task: Option<&crate::schedule::CancellableTaskState>,
    ) -> std::result::Result<(), SeriesIndexPublishFailure> {
        let region_id = metadata.region_id;
        let mut manager = if let Some(task) = task {
            let cancel = task.cancel_token();
            if let Some(deadline) = deadline {
                let cancelled = cancel.cancelled();
                tokio::select! {
                    biased;
                    _ = cancelled => return Err(SeriesIndexPublishFailure::Rejected(CompactionCancelledSnafu.build())),
                    _ = tokio::time::sleep_until(deadline) => {
                        return Err(SeriesIndexPublishFailure::Rejected(
                            SeriesIndexMergeExpiredSnafu { region_id }.build(),
                        ));
                    }
                    guard = self.manifest_manager.write() => guard,
                }
            } else {
                let cancelled = cancel.cancelled();
                tokio::select! {
                    biased;
                    _ = cancelled => return Err(SeriesIndexPublishFailure::Rejected(CompactionCancelledSnafu.build())),
                    guard = self.manifest_manager.write() => guard,
                }
            }
        } else if let Some(deadline) = deadline {
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => {
                    return Err(SeriesIndexPublishFailure::Rejected(
                        SeriesIndexMergeExpiredSnafu { region_id }.build(),
                    ));
                }
                guard = self.manifest_manager.write() => guard,
            }
        } else {
            self.manifest_manager.write().await
        };
        let manifest = manager.manifest();
        let validation = (|| -> Result<()> {
            ensure!(
                !manager.is_stopped(),
                SeriesIndexPublicationRejectedSnafu {
                    region_id,
                    reason: "manifest manager stopped"
                }
            );
            ensure!(
                self.state_control.current_state().is_normal_or_editing(),
                SeriesIndexPublicationRejectedSnafu {
                    region_id,
                    reason: "region state blocks maintenance"
                }
            );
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
                let input_metas = enforce_output_validation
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
                            &manifest,
                            file,
                            None,
                            input_metas,
                        )?;
                    }
                }
            }
            if let Some((regions, expected)) = active_region {
                ensure!(
                    regions
                        .get_region(region_id)
                        .is_some_and(|current| Arc::ptr_eq(&current, expected)),
                    RegionBusySnafu { region_id }
                );
            }
            if let Some(deadline) = deadline {
                ensure!(
                    tokio::time::Instant::now() < deadline,
                    SeriesIndexMergeExpiredSnafu { region_id }
                );
            }
            if let Some(task) = task {
                ensure!(task.mark_commit_started(), CompactionCancelledSnafu);
            }
            Ok(())
        })();
        if let Err(error) = validation {
            return Err(SeriesIndexPublishFailure::Rejected(error));
        }
        let actions = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone()));
        match self
            .update_locked(&mut manager, actions, ManifestTarget::Committed)
            .await
        {
            Ok(pending) => {
                self.unlock_and_fire(manager, pending).await;
            }
            Err(error) => {
                if error.may_have_persisted_manifest_update() {
                    manager.stop().await;
                }
                return Err(SeriesIndexPublishFailure::CommitAttemptFailed(error));
            }
        }
        Ok(())
    }

    /// Conditionally publishes rebuilt index metadata for `source`.
    ///
    /// The source SST and schema-generation checks share the manifest write lock
    /// with the update, so a concurrent compaction, schema change, or another
    /// index build cannot commit between them.
    pub(crate) async fn update_manifest_for_index(
        &self,
        source: &IndexBuildSource,
        updated: FileMeta,
    ) -> Result<IndexPublication> {
        let manager = self.manifest_manager.write().await;
        let manifest = manager.manifest();
        let current_state = self.state_control.current_state();
        if manager.is_stopped() {
            return Ok(IndexPublication::Stale(
                IndexPublicationStale::SourceChanged,
            ));
        }
        if current_state
            .validate_publication(manifest.metadata.region_id, Publication::Index)
            .is_err()
        {
            // An ALTER can change the schema after this check. Rebuild from its final
            // generation through the same retry path as an observed schema change.
            let stale = if current_state == RegionState::Leader(LeaderState::ALTERING) {
                IndexPublicationStale::Altering
            } else {
                IndexPublicationStale::SourceChanged
            };
            return Ok(IndexPublication::Stale(stale));
        }

        if manifest
            .files
            .get(&source.file_meta.file_id)
            .map(AsRef::as_ref)
            != Some(&source.file_meta)
        {
            return Ok(IndexPublication::Stale(
                IndexPublicationStale::SourceChanged,
            ));
        }

        if manifest.metadata.schema_version != source.schema_version {
            return Ok(IndexPublication::Stale(
                IndexPublicationStale::SchemaChanged,
            ));
        }

        // Only index metadata is allowed to change in this publication.
        let mut committed = source.file_meta.clone();
        committed.available_indexes = updated.available_indexes;
        committed.indexes = updated.indexes;
        committed.json_path_index_skips = updated.json_path_index_skips;
        committed.index_file_size = updated.index_file_size;
        committed.index_version = updated.index_version;

        let edit = crate::manifest::action::RegionEdit {
            files_to_add: vec![committed.clone().into()],
            files_to_remove: Vec::new(),
            timestamp_ms: Some(chrono::Utc::now().timestamp_millis()),
            flushed_sequence: None,
            flushed_entry_id: None,
            committed_sequence: None,
            compaction_time_window: None,
            ..Default::default()
        };
        let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit));
        let manifest_version = self
            .update_and_fire(manager, action_list, ManifestTarget::Committed)
            .await?;

        Ok(IndexPublication::Committed {
            manifest_version,
            file_meta: committed,
        })
    }

    /// Publishes an edit of the pending tails `expected` by `editor`, if the region is still a
    /// writable leader whose manifest records exactly those tails.
    ///
    /// Without conditional publication, a discard is busy while a replay's earlier update has an
    /// uncertain result, since it may be in storage and the discard would record the replayed
    /// tails again. A replay's update is uncertain from before its write until it commits; an
    /// attempt that fails without saving anything keeps the uncertainty of the attempts before
    /// it. With conditional publication the next update reuses the version of an uncertain
    /// one, so a discard over a saved update conflicts and the region reloads instead.
    pub(crate) async fn update_manifest_for_tails(
        &self,
        expected: &[PendingTail],
        action_list: RegionMetaActionList,
        editor: TailsEditor,
    ) -> Result<TailPublication> {
        let mut manager = self.manifest_manager.write().await;
        match self.state_control.current_state() {
            RegionState::Leader(LeaderState::NORMAL) => {}
            state
                if matches!(
                    state.operation(),
                    Some(RegionOperation::Alter | RegionOperation::Edit)
                ) =>
            {
                return Ok(TailPublication::Busy);
            }
            _ => return Ok(TailPublication::Stale),
        }
        if manager.manifest().pending_tails != expected {
            return Ok(TailPublication::Stale);
        }
        let tracks_uncertainty = !manager.is_conditional_publication();
        let was_uncertain = match editor {
            // Set under the lock before the write, so no discard commits between a saved write
            // and its error.
            TailsEditor::Replay if tracks_uncertainty => self
                .replay_publication_uncertain
                .swap(true, Ordering::Relaxed),
            TailsEditor::Discard
                if tracks_uncertainty
                    && self.replay_publication_uncertain.load(Ordering::Relaxed) =>
            {
                return Ok(TailPublication::Busy);
            }
            _ => false,
        };
        // A region that awaits its Leader lease commits a replay of its tails, not a discard.
        let result = match editor {
            TailsEditor::Replay => {
                match self
                    .write_locked(&mut manager, action_list, ManifestTarget::Committed)
                    .await
                {
                    Ok(pending) => Ok(self.unlock_and_fire(manager, pending).await),
                    Err(e) => Err(e),
                }
            }
            TailsEditor::Discard => {
                self.update_and_fire(manager, action_list, ManifestTarget::Committed)
                    .await
            }
        };
        if editor == TailsEditor::Replay && tracks_uncertainty {
            match &result {
                Ok(_) => self
                    .replay_publication_uncertain
                    .store(false, Ordering::Relaxed),
                // This attempt saved nothing, but an earlier one may have.
                Err(e) if !e.may_have_persisted_manifest_update() => self
                    .replay_publication_uncertain
                    .store(was_uncertain, Ordering::Relaxed),
                Err(_) => {}
            }
        }
        Ok(TailPublication::Committed(result?))
    }

    /// Commits the empty edit a catchup makes before the region becomes writable, as the version
    /// after the manifest the region holds when it commits. A writer that committed other content
    /// at that version conflicts with it. Two catchups that start from the same manifest version
    /// commit the same content, so they are not told apart. Only a manifest published
    /// conditionally detects a conflict, so without conditional publication it commits nothing.
    ///
    /// The region commits as a Follower, which needs no valid Leader deadline, so the commit
    /// skips the deadline check. Like a commit of a region that awaits its Leader lease, it
    /// starts no checkpoint and applies only if no checkpoint covers its version. A conflict
    /// leaves the region and its manifest manager as they are: the next catchup reopens the
    /// region from the newer manifest. A stopped region commits nothing.
    ///
    /// Fails if `abandoned` reports that nobody waits for the catchup any more; the caller must
    /// then not make the region writable. The check runs once, under the manifest lock: right
    /// before the commit or, without conditional publication, before this returns. In the latter
    /// case the caller's steps up to the promotion (for a catchup again, registering the
    /// replacement) follow the check.
    ///
    /// Returns the receipt of the manifest hook, which the caller fires once it holds no manifest
    /// lock, or None if it committed nothing.
    pub(crate) async fn commit_catchup(
        &self,
        abandoned: impl FnOnce() -> bool,
    ) -> Result<Option<PendingManifestHook>> {
        let mut manager = self.manifest_manager.write().await;
        if !manager.is_conditional_publication() {
            let region_id = manager.manifest().metadata.region_id;
            ensure!(!abandoned(), CatchupAbandonedSnafu { region_id });
            return Ok(None);
        }
        self.commit_catchup_locked(&mut manager, RegionEdit::default(), abandoned)
            .await
            .map(Some)
    }

    /// Commits the catchup of a region whose manifest is published conditionally as
    /// [Self::commit_catchup] does, with `edit` and under the caller's manifest write lock. The
    /// caller decides whether the region's worker applies `edit` to the region's version.
    pub(crate) async fn commit_catchup_locked(
        &self,
        manager: &mut RegionManifestManager,
        edit: RegionEdit,
        abandoned: impl FnOnce() -> bool,
    ) -> Result<PendingManifestHook> {
        let region_id = manager.manifest().metadata.region_id;
        self.state_control.ensure_can_commit_catchup()?;
        // The migration may have rolled back since the caller of the catchup gave up.
        ensure!(!abandoned(), CatchupAbandonedSnafu { region_id });
        let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit));
        let action_list_for_hook = self.hook.as_ref().map(|_| action_list.clone());
        let version = manager
            .update_with_verification(action_list, ManifestTarget::Committed, false, || true)
            .await?;
        let pending = PendingManifestHook::new(
            region_id,
            action_list_for_hook,
            version,
            self.hook.clone(),
            false,
        );
        Ok(pending)
    }

    /// Performs a manifest write under a caller-held write lock and returns a
    /// [`PendingManifestHook`] to [`fire`](PendingManifestHook::fire) after
    /// dropping the lock. It is the checked entry of the shared write
    /// `write_locked`, which a replay of pending tails calls without the check;
    /// the end of staging commits through [`Self::commit_staged_locked`] instead.
    ///
    /// Fails an update that is not staged while the region [awaits its Leader
    /// lease](RegionStateControl::awaits_leader_lease) and is not downgrading. Does not
    /// validate state or edit applicability — the caller must do so while still
    /// holding the lock (see `update_manifest_with_state_check` and
    /// `MitoRegion::persist_backfilled_metadata_locked`).
    pub(crate) async fn update_locked(
        &self,
        manager: &mut RegionManifestManager,
        action_list: RegionMetaActionList,
        target: ManifestTarget,
    ) -> Result<PendingManifestHook> {
        if target == ManifestTarget::Committed {
            self.state_control.ensure_leader_lease_or_downgrading()?;
        }
        self.write_locked(manager, action_list, target).await
    }

    /// Performs the manifest write of [Self::update_locked] without its Leader lease check.
    async fn write_locked(
        &self,
        manager: &mut RegionManifestManager,
        action_list: RegionMetaActionList,
        target: ManifestTarget,
    ) -> Result<PendingManifestHook> {
        let region_id = manager.manifest().metadata.region_id;
        // Clone before `action_list` is moved into `update_with_verification`
        // so the hook still sees what was written.
        let action_list_for_hook = self.hook.as_ref().map(|_| action_list.clone());
        // A lease that ends the wait during the write does not lift the checks below.
        let awaited_leader_lease = self.state_control.awaits_leader_lease();
        // The final flush of a downgrading leader must not start cleanup after the downgrade
        // checkpoint barrier, nor may a region that awaits its Leader lease and may not own the
        // region yet.
        let allow_checkpoint = target == ManifestTarget::Committed
            && self.state_control.current_state() != RegionState::Leader(LeaderState::DOWNGRADING)
            && !awaited_leader_lease;
        let version = self
            .commit_locked(manager, async |manager| {
                manager
                    .update_with_verification(action_list, target, allow_checkpoint, || {
                        awaited_leader_lease || self.state_control.must_verify_commit()
                    })
                    .await
            })
            .await?;

        Ok(PendingManifestHook::new(
            region_id,
            action_list_for_hook,
            version,
            self.hook.clone(),
            target == ManifestTarget::Staged,
        ))
    }

    /// Commits the staged actions of `manager` as one version under a caller-held write lock.
    /// Returns a [`PendingManifestHook`] to [`fire`](PendingManifestHook::fire) after dropping
    /// the lock, and the committed actions.
    pub(crate) async fn commit_staged_locked(
        &self,
        manager: &mut RegionManifestManager,
    ) -> Result<(PendingManifestHook, RegionMetaActionList)> {
        let region_id = manager.manifest().metadata.region_id;
        let (version, committed) = self
            .commit_locked(manager, async |manager| {
                manager
                    .commit_staged(|| self.state_control.must_verify_commit())
                    .await
            })
            .await?;
        let actions_for_hook = self.hook.as_ref().map(|_| committed.clone());

        let pending = PendingManifestHook::new(
            region_id,
            actions_for_hook,
            version,
            self.hook.clone(),
            false,
        );
        Ok((pending, committed))
    }

    /// Runs the manifest commit `commit` under a caller-held write lock. A writer past its
    /// Leader deadline may no longer hold the region, so in conditional publication it sends
    /// nothing; a commit that finds a newer manifest fences the region (see
    /// [Self::fence_for_reload]).
    async fn commit_locked<T>(
        &self,
        manager: &mut RegionManifestManager,
        commit: impl AsyncFnOnce(&mut RegionManifestManager) -> Result<T>,
    ) -> Result<T> {
        let region_id = manager.manifest().metadata.region_id;
        let result = match self.ensure_commit_deadline(manager) {
            Ok(()) => commit(manager).await,
            Err(error) => Err(error),
        };
        if let Err(e) = &result {
            error!(e; "Failed to update manifest, region_id: {}", region_id);
            if matches!(e, Error::ManifestVersionConflict { .. }) {
                self.fence_for_reload(manager, region_id).await;
            }
        }
        result
    }

    /// Checks the leader deadline for a conditionally published manifest.
    pub(crate) fn ensure_commit_deadline(&self, manager: &RegionManifestManager) -> Result<()> {
        ensure!(
            !manager.is_conditional_publication() || !self.state_control.is_leader_lease_expired(),
            RegionLeaseExpiredSnafu {
                region_id: manager.manifest().metadata.region_id
            }
        );
        Ok(())
    }

    /// Fences a region whose manifest another writer has advanced, under the caller's manifest
    /// lock: later commits fail, and the region stays a Follower that no promotion changes until
    /// the worker replaces it with an instance reloaded from the new manifest.
    pub(crate) async fn fence_for_reload(
        &self,
        manager: &mut RegionManifestManager,
        region_id: RegionId,
    ) {
        manager.stop().await;
        self.state_control.fence_for_reload();
        warn!("Region {region_id} is fenced until it is reloaded");
    }

    /// Updates the manifest using a caller-held write lock, releases the lock,
    /// and then fires the manifest hook.
    ///
    /// Callers must perform state and applicability checks before calling this
    /// method so the checks and update remain in the same lock critical section.
    async fn update_and_fire(
        &self,
        mut manager: RwLockWriteGuard<'_, RegionManifestManager>,
        action_list: RegionMetaActionList,
        target: ManifestTarget,
    ) -> Result<ManifestVersion> {
        let pending = self
            .update_locked(&mut manager, action_list, target)
            .await?;
        Ok(self.unlock_and_fire(manager, pending).await)
    }

    /// Releases the lock of the write that returned `pending`, then fires its hook.
    async fn unlock_and_fire(
        &self,
        manager: RwLockWriteGuard<'_, RegionManifestManager>,
        pending: PendingManifestHook,
    ) -> ManifestVersion {
        let region_id = manager.manifest().metadata.region_id;
        let version = pending.version();

        // Hook implementations may read the manifest or send region requests
        // that acquire this lock.
        drop(manager);

        if self.state_control.current_state() == RegionState::Follower {
            warn!(
                "Region {} becomes follower while updating manifest which may cause inconsistency, manifest version: {version}",
                region_id
            );
        }

        pending.fire().await;
        version
    }

    async fn update_manifest_with_state_check(
        &self,
        action_list: RegionMetaActionList,
        target: ManifestTarget,
        direct_edit: bool,
        check_state: impl FnOnce(RegionState, RegionId) -> Result<()>,
    ) -> Result<ManifestVersion> {
        let timer = |stage: &str| {
            direct_edit.then(|| {
                crate::metrics::EDIT_STAGE_ELAPSED
                    .with_label_values(&[stage])
                    .start_timer()
            })
        };
        let wait = timer("manifest_lock");
        let manager = self.manifest_manager.write().await;
        drop(wait);
        let _commit = timer("manifest_publish");
        let manifest = manager.manifest();
        // Checks state inside the lock. This is to ensure that we won't update the manifest
        // after `set_readonly_gracefully()` is called.
        check_state(
            self.state_control.current_state(),
            manifest.metadata.region_id,
        )?;
        Self::validate_edit_actions(&manifest, &action_list)?;
        self.update_and_fire(manager, action_list, target).await
    }

    fn validate_edit_actions(
        manifest: &RegionManifest,
        action_list: &RegionMetaActionList,
    ) -> Result<()> {
        for action in &action_list.actions {
            // Checks whether the edit is still applicable.
            let RegionMetaAction::Edit(edit) = &action else {
                continue;
            };

            // Checks whether the region is truncated.
            let Some(truncated_entry_id) = manifest.truncated_entry_id else {
                continue;
            };

            // This is an edit from flush.
            if let Some(flushed_entry_id) = edit.flushed_entry_id {
                // A flush edit is valid after truncate in two cases:
                // 1. `flushed_entry_id` moves past `truncated_entry_id`, meaning it definitely
                //    flushed data newer than the truncate point.
                // 2. `flushed_entry_id` equals `truncated_entry_id`, but `flushed_sequence`
                //    increases. This happens in skip-WAL tables where entry id can stay at 0,
                //    while sequence still advances for post-truncate writes.
                //
                // We still reject stale flushes from before truncate:
                // if entry id is equal and sequence does not advance, the flush is outdated.
                let is_newer_entry = truncated_entry_id < flushed_entry_id;
                let is_same_entry_with_newer_sequence = truncated_entry_id == flushed_entry_id
                    && edit.flushed_sequence.is_some_and(|flushed_sequence| {
                        manifest.flushed_sequence < flushed_sequence
                    });

                ensure!(
                    is_newer_entry || is_same_entry_with_newer_sequence,
                    RegionTruncatedSnafu {
                        region_id: manifest.metadata.region_id,
                    }
                );
            }

            // This is an edit from compaction.
            if !edit.files_to_remove.is_empty() {
                // Input files of the compaction task has been truncated.
                for file in &edit.files_to_remove {
                    ensure!(
                        manifest.files.contains_key(&file.file_id),
                        RegionTruncatedSnafu {
                            region_id: manifest.metadata.region_id,
                        }
                    );
                }
            }
        }

        Ok(())
    }

    /// Marks the region stopped as [crate::region::MitoRegion::stop] does before it stops the manifest manager.
    #[cfg(test)]
    pub(crate) fn mark_stopped_for_test(&self) {
        self.state_control.mark_stopped();
        self.stopped.cancel();
    }

    /// Returns whether the region publishes its manifest by conditional create.
    pub(crate) fn is_conditional_publication(&self) -> bool {
        self.conditional_publication
    }

    /// Returns the normal manifest of the region.
    pub(crate) async fn manifest(&self) -> Arc<crate::manifest::action::RegionManifest> {
        self.manifest_manager.read().await.manifest()
    }

    /// Returns the staging manifest of the region.
    pub(crate) async fn staging_manifest(
        &self,
    ) -> Option<Arc<crate::manifest::action::RegionManifest>> {
        self.manifest_manager.read().await.staging_manifest()
    }
}

pub(crate) type RegionContextRef = Arc<RegionContext>;
