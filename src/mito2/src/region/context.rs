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

mod manifest;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use common_telemetry::{error, info, warn};
use snafu::ensure;
use store_api::ManifestVersion;
use store_api::region_engine::SplitPhase;
use store_api::region_request::{ApplyStagingManifestRequest, StagingPartitionDirective};
use store_api::storage::{RegionId, SequenceNumber};
use tokio::sync::{RwLock, RwLockWriteGuard};
use tokio_util::sync::CancellationToken;

use crate::engine::region_hook::{PendingManifestHook, RegionHookRef};
use crate::error::{
    CatchupAbandonedSnafu, Error, RegionLeaseExpiredSnafu, RegionStoppedSnafu,
    RegionTruncatedSnafu, Result, SeriesIndexPublicationRejectedSnafu, UnexpectedSnafu,
    UpdateManifestSnafu,
};
use crate::flush::FlushReason;
use crate::lease::NodeLease;
use crate::manifest::action::{
    PendingTail, RegionChange, RegionEdit, RegionManifest, RegionMetaAction, RegionMetaActionList,
    RegionPartitionExprChange, RegionTruncate, TruncateKind,
};
use crate::manifest::manager::{ManifestTarget, RegionManifestManager};
use crate::region::state::Publication;
use crate::region::state_control::RegionStateControl;
use crate::region::{
    IndexBuildSource, IndexPublication, IndexPublicationStale, LeaderState, RegionContext,
    RegionOperation, RegionState, TailPublication, TailPublicationStale, WriteGuardRegistry,
};
use crate::series_index::SeriesIndexPublication;
use crate::sst::file::{FileMeta, FileTimeRange, RegionFileId};
use crate::wal::EntryId;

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
            state_control: RegionStateControl::new(
                manager.manifest().metadata.region_id,
                state,
                node_lease,
                manager.checkpointer().paused(),
            ),
            file_metadata_interner: manager.file_metadata_interner().clone(),
            conditional_publication: manager.is_conditional_publication(),
            manager: RwLock::new(manager),
            replay_publication_uncertain: AtomicBool::new(false),
            hook,
            write_guard_registry: WriteGuardRegistry::new(),
            stopped: CancellationToken::new(),
            #[cfg(test)]
            writable_notifications: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Exposes state control to tests that drive transitions without a worker.
    #[cfg(test)]
    pub(crate) fn state_control_for_test(&self) -> &RegionStateControl {
        &self.state_control
    }

    /// Samples the role and operation together for background scheduling.
    pub(crate) fn state(&self) -> RegionState {
        self.state_control.current_state()
    }

    /// Checks whether a catchup promotion still awaits a Leader or StagingLeader lease.
    pub(crate) fn awaits_leader_lease(&self) -> bool {
        self.state_control.awaits_leader_lease()
    }

    /// Returns the region hook if one is registered.
    pub(crate) fn hook(&self) -> Option<RegionHookRef> {
        self.hook.clone()
    }

    /// Blocks promotions and cancels instance tasks before waiting on the manifest lock.
    pub(crate) async fn stop(&self) {
        self.mark_stopped();
        self.manager.write().await.stop().await;
    }

    /// Commits the catchup of a region whose manifest is published conditionally as
    /// [RegionContext::commit_catchup] does, with `edit` and under the caller's manifest write lock. The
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

    /// Cancelling an individual task must not stop the region.
    pub(crate) fn child_token(&self) -> CancellationToken {
        self.stopped.child_token()
    }

    /// Blocks promotions and cancels region tasks without stopping the manifest manager.
    #[cfg(test)]
    pub(crate) fn mark_stopped_for_test(&self) {
        self.mark_stopped();
    }

    fn mark_stopped(&self) {
        self.state_control.mark_stopped();
        self.stopped.cancel();
    }

    /// Stops publication and blocks promotion until the worker reloads the instance.
    pub(crate) async fn fence_for_reload(&self) {
        let mut manager = self.manager.write().await;
        let region_id = manager.manifest().metadata.region_id;
        self.fence_for_reload_locked(&mut manager, region_id).await;
    }

    /// Fences the region for reload only if it is still a normal leader at `expected_version`.
    /// Returns `Ok(true)` if fenced and `Ok(false)` if either check fails.
    /// Returns `FlushCancelled` if cancellation wins while acquiring the manifest lock.
    pub(crate) async fn fence_for_reload_if_unchanged(
        &self,
        expected_version: ManifestVersion,
        cancel: CancellationToken,
    ) -> Result<bool> {
        let mut manager = tokio::select! {
            biased;
            _ = cancel.cancelled() => return crate::error::FlushCancelledSnafu.fail(),
            manager = self.manager.write() => manager,
        };
        let region_id = manager.manifest().metadata.region_id;
        let state = self.state();
        let version = manager.manifest().manifest_version;
        if !state.is_normal() || version != expected_version {
            info!(
                "Region {region_id} is {state:?} at manifest version {version}, not a writable leader at version {expected_version}, not fencing it"
            );
            return Ok(false);
        }
        self.fence_for_reload_locked(&mut manager, region_id).await;
        Ok(true)
    }

    /// Seeds committed manifest contents in tests without starting a worker operation.
    #[cfg(test)]
    pub(crate) async fn update_committed(
        &self,
        expected: LeaderState,
        actions: RegionMetaActionList,
    ) -> Result<ManifestVersion> {
        self.update_manifest(expected, actions, ManifestTarget::Committed)
            .await
    }

    /// Claims the inputs under the same lock as the pre-hook state check.
    pub(crate) async fn claim_remote_compaction(
        &self,
        claim: impl FnOnce(&RegionManifest) -> Result<()>,
    ) -> Result<()> {
        let manager = self.manager.read().await;
        let manifest = self.remote_compaction_manifest(&manager)?;
        claim(&manifest)
    }

    /// Returns the manifest for a guarded remote publication. Also used to preflight
    /// the SST hook: do not report files if publication is already known to be invalid.
    fn remote_compaction_manifest(
        &self,
        manager: &RegionManifestManager,
    ) -> Result<Arc<RegionManifest>> {
        let manifest = manager.manifest();
        let region_id = manifest.metadata.region_id;
        let state = self.state();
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

    /// Returns the operation-specific publication entry points for this instance.
    pub(crate) fn manifest_writer(&self) -> ManifestWriter<'_> {
        ManifestWriter { ctx: self }
    }
}

/// Who publishes an edit of the pending tails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TailsEditor {
    /// A tail replay, which commits its own uncertain update again.
    Replay,
    /// A discard of one node's tails.
    Discard,
}

/// Publishes one operation against the region instance. Each operation acquires
/// the manifest lock and checks its own admission rules at commit time.
pub(crate) struct ManifestWriter<'a> {
    ctx: &'a RegionContext,
}

impl ManifestWriter<'_> {
    /// Selects the destination from the state acquired by [RegionStateControl::begin_edit]. The region
    /// can change role while the edit waits for the manifest lock.
    pub(crate) async fn edit(
        self,
        editing: LeaderState,
        edit: RegionEdit,
    ) -> Result<ManifestVersion> {
        debug_assert_eq!(editing.operation(), Some(RegionOperation::Edit));
        let target = if editing.is_staged_edit() {
            ManifestTarget::Staged
        } else {
            ManifestTarget::Committed
        };
        let result = self
            .ctx
            .update_manifest(
                editing,
                RegionMetaActionList::with_action(RegionMetaAction::Edit(edit)),
                target,
            )
            .await;
        if let Err(error) = &result
            && error.may_have_persisted_manifest_update()
        {
            // Recover the file list before accepting another edit after an uncertain write.
            self.ctx.manager.write().await.stop().await;
        }
        result
    }

    /// Clears the previous session before publishing the partition change. Rejecting all
    /// writes needs only the in-memory directive.
    pub(crate) async fn enter_staging(self, directive: &StagingPartitionDirective) -> Result<()> {
        // Entering staging blocks new checkpoints. Wait for earlier cleanup before remap.
        {
            let mut manager = self.ctx.manager.write().await;
            manager.cancel_pending_checkpoint().await;
            manager.clear_staging_manifest_and_dir().await?;
        }
        let StagingPartitionDirective::UpdatePartitionExpr(expr) = directive else {
            return Ok(());
        };
        let change = RegionPartitionExprChange {
            partition_expr: Some(expr.clone()),
        };
        self.ctx
            .update_manifest(
                LeaderState::ENTERING_STAGING,
                RegionMetaActionList::with_action(RegionMetaAction::PartitionExprChange(change)),
                ManifestTarget::Staged,
            )
            .await
            .map(|_| ())
    }

    /// Publishes a flush against the leader mode required by its reason.
    pub(crate) async fn flush(
        self,
        reason: FlushReason,
        edit: RegionEdit,
    ) -> Result<ManifestVersion> {
        let publication = if reason == FlushReason::Downgrading {
            Publication::Operation(LeaderState::DOWNGRADING)
        } else {
            Publication::Flush
        };
        self.ctx
            .update_manifest_with_state_check(
                RegionMetaActionList::with_action(RegionMetaAction::Edit(edit)),
                ManifestTarget::Committed,
                false,
                |state, id| state.validate_publication(id, publication),
            )
            .await
    }

    /// Publishes files copied into a normal leader.
    pub(crate) async fn copy(self, edit: RegionEdit) -> Result<ManifestVersion> {
        self.ctx
            .update_committed_action(LeaderState::NORMAL, RegionMetaAction::Edit(edit))
            .await
    }

    /// Publishes the files of the split manifest in `request` to this private split target, unless
    /// it already imported them. `build_edit` checks them against the current manifest. `install`
    /// runs under the manifest lock, so whoever finds the import recorded also finds its files.
    pub(crate) async fn split_import(
        self,
        phase: SplitPhase,
        request: &ApplyStagingManifestRequest,
        build_edit: impl FnOnce(&RegionManifest) -> Result<RegionEdit>,
        install: impl FnOnce(RegionEdit),
    ) -> Result<()> {
        let mut manager = self.ctx.manager.write().await;
        let Some(manifest) = self.ctx.split_import_target(&manager, phase, request)? else {
            return Ok(());
        };
        let mut edit = build_edit(&manifest)?;
        self.ctx.intern_edit_partition_exprs(&mut edit);
        let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone()));
        let pending = self
            .ctx
            .update_locked(&mut manager, action_list, ManifestTarget::Committed)
            .await?;
        install(edit);
        self.ctx
            .state_control
            .record_split_import(phase, request.manifest_path.clone());
        self.ctx.unlock_and_fire(manager, pending).await;
        Ok(())
    }

    /// Publishes a schema change during Alter.
    pub(crate) async fn alter(self, change: RegionChange) -> Result<()> {
        self.ctx
            .update_committed_action(LeaderState::ALTERING, RegionMetaAction::Change(change))
            .await
            .map(|_| ())
    }

    /// Publishes a truncate that does not retire series indexes separately.
    pub(crate) async fn truncate(self, truncate: RegionTruncate) -> Result<()> {
        self.ctx
            .update_committed_action(
                LeaderState::TRUNCATING,
                RegionMetaAction::Truncate(truncate),
            )
            .await
            .map(|_| ())
    }

    /// DiscardUnflushed owns the same operation as truncate but only advances the WAL frontier.
    pub(crate) async fn discard_unflushed(
        self,
        discarded_entry_id: EntryId,
        discarded_sequence: SequenceNumber,
    ) -> Result<()> {
        let edit = RegionEdit {
            flushed_entry_id: Some(discarded_entry_id),
            flushed_sequence: Some(discarded_sequence),
            ..Default::default()
        };
        self.ctx
            .update_committed_action(LeaderState::TRUNCATING, RegionMetaAction::Edit(edit))
            .await
            .map(|_| ())
    }

    /// Retires unused indexes in the same manifest version as the sample range truncate.
    pub(crate) async fn partial_truncate(
        self,
        truncate: RegionTruncate,
        ranges: &[FileTimeRange],
    ) -> Result<Vec<RegionFileId>> {
        let manager = self.ctx.manager.write().await;
        let manifest = manager.manifest();
        let region_id = truncate.region_id;
        self.ctx
            .state_control
            .current_state()
            .validate_publication(region_id, Publication::Operation(LeaderState::TRUNCATING))?;
        let TruncateKind::Partial { files_to_remove } = &truncate.kind else {
            return UnexpectedSnafu {
                reason: "expected a partial truncate",
            }
            .fail();
        };
        let indexes = manifest.series_indexes_to_retire(files_to_remove, ranges);
        if files_to_remove.is_empty() && indexes.is_empty() {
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
        self.ctx
            .update_and_fire(manager, actions, ManifestTarget::Committed)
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
    pub(crate) async fn compaction(self, edit: RegionEdit) -> Result<ManifestVersion> {
        self.ctx
            .update_manifest_with_state_check(
                RegionMetaActionList::with_action(RegionMetaAction::Edit(edit)),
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
    pub(crate) async fn remote_compaction(
        self,
        mut edit: RegionEdit,
        check: impl FnOnce(&RegionManifest, &mut RegionEdit) -> Result<()>,
    ) -> Result<(RegionEdit, ManifestVersion)> {
        let mut manager = self.ctx.manager.write().await;
        let manifest = self.ctx.remote_compaction_manifest(&manager)?;
        check(&manifest, &mut edit)?;
        self.ctx.intern_edit_partition_exprs(&mut edit);
        let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone()));
        RegionContext::validate_edit_actions(&manifest, &action_list)?;
        let pending = match self
            .ctx
            .update_locked(&mut manager, action_list, ManifestTarget::Committed)
            .await
        {
            Ok(pending) => pending,
            Err(err) => {
                // Legacy storage allocates a version before saving the delta. If it
                // landed but its reply was lost, the next writer could checkpoint a
                // view missing this edit. A conditional conflict already fenced us.
                if !manager.is_stopped() && err.may_have_persisted_manifest_update() {
                    self.ctx
                        .fence_for_reload_locked(&mut manager, manifest.metadata.region_id)
                        .await;
                }
                return Err(err);
            }
        };
        let version = self.ctx.unlock_and_fire(manager, pending).await;
        Ok((edit, version))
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
    pub(crate) async fn series_indexes(
        self,
        publication: &SeriesIndexPublication<'_>,
        is_registered: impl FnOnce() -> bool,
    ) -> std::result::Result<(), SeriesIndexPublishFailure> {
        let mut manager = tokio::select! {
            biased;
            error = publication.cancelled_or_expired() => return Err(SeriesIndexPublishFailure::Rejected(error)),
            guard = self.ctx.manager.write() => guard,
        };
        let region_id = publication.region_id();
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
                self.ctx.state().is_normal_or_editing(),
                SeriesIndexPublicationRejectedSnafu {
                    region_id,
                    reason: "region state blocks maintenance"
                }
            );
            publication.begin_commit(&manifest, is_registered)
        })();
        if let Err(error) = validation {
            return Err(SeriesIndexPublishFailure::Rejected(error));
        }
        let actions =
            RegionMetaActionList::with_action(RegionMetaAction::Edit(publication.edit().clone()));
        match self
            .ctx
            .update_locked(&mut manager, actions, ManifestTarget::Committed)
            .await
        {
            Ok(pending) => {
                self.ctx.unlock_and_fire(manager, pending).await;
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
    pub(crate) async fn index(
        self,
        source: &IndexBuildSource,
        updated: FileMeta,
    ) -> Result<IndexPublication> {
        let manager = self.ctx.manager.write().await;
        let manifest = manager.manifest();
        let current_state = self.ctx.state();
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

        let committed = match source.apply_index_update(&manifest, updated) {
            Ok(file) => file,
            Err(stale) => return Ok(IndexPublication::Stale(stale)),
        };
        let edit = RegionEdit {
            files_to_add: vec![committed.clone().into()],
            timestamp_ms: Some(chrono::Utc::now().timestamp_millis()),
            ..Default::default()
        };
        let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit));
        let manifest_version = self
            .ctx
            .update_and_fire(manager, action_list, ManifestTarget::Committed)
            .await?;

        Ok(IndexPublication::Committed {
            manifest_version,
            file_meta: committed,
        })
    }

    /// A replay may commit while the region waits for its leader lease.
    pub(crate) async fn replay_tails(
        self,
        expected: &[PendingTail],
        edit: RegionEdit,
    ) -> Result<TailPublication> {
        self.tails(expected, edit, TailsEditor::Replay).await
    }

    /// Discard requires the ordinary commit lease.
    pub(crate) async fn discard_tails(
        self,
        expected: &[PendingTail],
        edit: RegionEdit,
    ) -> Result<TailPublication> {
        self.tails(expected, edit, TailsEditor::Discard).await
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
    async fn tails(
        self,
        expected: &[PendingTail],
        edit: RegionEdit,
        editor: TailsEditor,
    ) -> Result<TailPublication> {
        let mut manager = self.ctx.manager.write().await;
        if let Some(blocker) = self.ctx.state().tail_publication_blocker() {
            return Ok(blocker);
        }
        if manager.manifest().pending_tails != expected {
            return Ok(TailPublication::Stale(TailPublicationStale::TailsChanged));
        }
        let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit));
        let tracks_uncertainty = !manager.is_conditional_publication();
        let was_uncertain = match editor {
            // Set under the lock before the write, so no discard commits between a saved write
            // and its error.
            TailsEditor::Replay if tracks_uncertainty => self
                .ctx
                .replay_publication_uncertain
                .swap(true, Ordering::Relaxed),
            TailsEditor::Discard
                if tracks_uncertainty
                    && self
                        .ctx
                        .replay_publication_uncertain
                        .load(Ordering::Relaxed) =>
            {
                return Ok(TailPublication::Busy);
            }
            _ => false,
        };
        // A region that awaits its Leader lease commits a replay of its tails, not a discard.
        let result = match editor {
            TailsEditor::Replay => {
                match self
                    .ctx
                    .write_locked(&mut manager, action_list, ManifestTarget::Committed)
                    .await
                {
                    Ok(pending) => Ok(self.ctx.unlock_and_fire(manager, pending).await),
                    Err(e) => Err(e),
                }
            }
            TailsEditor::Discard => {
                self.ctx
                    .update_and_fire(manager, action_list, ManifestTarget::Committed)
                    .await
            }
        };
        if editor == TailsEditor::Replay && tracks_uncertainty {
            match &result {
                Ok(_) => self
                    .ctx
                    .replay_publication_uncertain
                    .store(false, Ordering::Relaxed),
                // This attempt saved nothing, but an earlier one may have.
                Err(e) if !e.may_have_persisted_manifest_update() => self
                    .ctx
                    .replay_publication_uncertain
                    .store(was_uncertain, Ordering::Relaxed),
                Err(_) => {}
            }
        }
        Ok(TailPublication::Committed(result?))
    }
}

impl RegionContext {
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
        let mut manager = self.manager.write().await;
        if !manager.is_conditional_publication() {
            let region_id = manager.manifest().metadata.region_id;
            ensure!(!abandoned(), CatchupAbandonedSnafu { region_id });
            return Ok(None);
        }
        self.commit_catchup_locked(&mut manager, RegionEdit::default(), abandoned)
            .await
            .map(Some)
    }

    /// Revalidate the prepared candidate under the same lock as the handover commit.
    pub(crate) async fn commit_prepared_catchup(
        &self,
        candidate: &crate::region::catchup::CandidateLease<'_>,
        abandoned: impl FnOnce() -> bool,
    ) -> Result<PendingManifestHook> {
        let mut manager = self.manager.write().await;
        candidate.check(manager.manifest().metadata.region_id, &manager)?;
        self.commit_catchup_locked(&mut manager, RegionEdit::default(), abandoned)
            .await
    }

    async fn update_committed_action(
        &self,
        expected: LeaderState,
        action: RegionMetaAction,
    ) -> Result<ManifestVersion> {
        self.update_manifest(
            expected,
            RegionMetaActionList::with_action(action),
            ManifestTarget::Committed,
        )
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
            && self.state() != RegionState::Leader(LeaderState::DOWNGRADING)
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
                self.fence_for_reload_locked(manager, region_id).await;
            }
        }
        result
    }

    /// Checks the leader deadline for a conditionally published manifest.
    fn ensure_commit_deadline(&self, manager: &RegionManifestManager) -> Result<()> {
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
    async fn fence_for_reload_locked(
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

        if self.state() == RegionState::Follower {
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
        let manager = self.manager.write().await;
        drop(wait);
        let _commit = timer("manifest_publish");
        let manifest = manager.manifest();
        // Checks state inside the lock. This is to ensure that we won't update the manifest
        // after `set_readonly_gracefully()` is called.
        check_state(self.state(), manifest.metadata.region_id)?;
        RegionContext::validate_edit_actions(&manifest, &action_list)?;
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
}
