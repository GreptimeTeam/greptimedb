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

//! Access to the installed and staged manifests of one open region.

use std::sync::Arc;
use std::time::{Duration, Instant};

use snafu::{OptionExt, ensure};
use store_api::ManifestVersion;
use store_api::region_engine::SplitPhase;
use store_api::region_request::ApplyStagingManifestRequest;
use tokio::sync::RwLockReadGuard;

use crate::error::{InvalidRequestSnafu, RegionBusySnafu, Result};
use crate::manifest::action::{RegionEdit, RegionManifest, RemovedFile};
use crate::manifest::manager::RegionManifestManager;
use crate::manifest::storage::staging::StagingBlobStorage;
use crate::region::{RegionContext, SplitExport};

/// Keeps commits out until a replacement is registered or GC has checked its snapshot.
pub(crate) struct PinnedManifest<'a>(RwLockReadGuard<'a, RegionManifestManager>);

impl PinnedManifest<'_> {
    /// Reads the installed manifest while the pin prevents local commits.
    pub(crate) fn manifest(&self) -> Arc<RegionManifest> {
        self.0.manifest()
    }

    /// Checks whether the manager stopped or a lost commit response left the snapshot uncertain.
    pub(crate) fn is_uncertain(&self) -> bool {
        self.0.committed_manifest_if_certain().is_none()
    }

    /// Checks storage for a manifest newer than the last local version.
    pub(crate) async fn has_update(&self) -> Result<bool> {
        self.0.has_update().await
    }
}

impl RegionContext {
    /// Blocks local manifest writes until the returned [PinnedManifest] is dropped.
    pub(crate) async fn pin_manifest(&self) -> PinnedManifest<'_> {
        PinnedManifest(self.manager.read().await)
    }

    /// A reload fence stops the manager and marks the instance under this lock.
    pub(crate) async fn requires_reopen_after_edit_failure(&self) -> bool {
        let manager = self.manager.read().await;
        manager.is_stopped() && !self.state_control.is_reload_pending()
    }

    /// Checks whether GC can still use its snapshot before deleting files.
    /// Full listings need a certain manifest to identify orphans. Fast GC only
    /// deletes files already tracked as removed by the installed manifest.
    pub(crate) async fn gc_snapshot_changed(
        &self,
        version: ManifestVersion,
        full_file_listing: bool,
    ) -> bool {
        let pinned = self.pin_manifest().await;
        pinned.0.is_stopped()
            || pinned.manifest().manifest_version != version
            || self.state().is_follower()
            || (full_file_listing && pinned.is_uncertain())
    }

    /// A commit predating the pause registers its checkpoint before releasing the
    /// manifest lock. A lease cannot end the export until the barrier exists.
    pub(crate) async fn wait_for_split_checkpoint(&self, export: &Arc<SplitExport>) -> Result<()> {
        let checkpoint = {
            let manager = self.manager.read().await;
            self.state_control
                .with_current_split_base(export, || manager.checkpoint_barrier())?
        };
        checkpoint.await;
        self.state_control.ensure_can_finish_split_base(export)
    }

    /// A failed save may have reached storage while the source still serves the rows
    /// from memory. Prefer the installed manifest in that case, even if the save
    /// failed during the listing or storage read.
    pub(crate) async fn split_source_manifest(
        &self,
        load: impl AsyncFnOnce() -> Result<Arc<RegionManifest>>,
    ) -> Result<Arc<RegionManifest>> {
        let manager = self.manager.read().await;
        if let Some(manifest) = manager.manifest_if_uncertain() {
            return Ok(manifest);
        }
        if let Some(manifest) = self.current_source_manifest(manager).await {
            return Ok(manifest);
        }
        let stored = load().await;
        if let Some(manifest) = self.manager.read().await.manifest_if_uncertain() {
            return Ok(manifest);
        }
        stored
    }

    /// Checks whether a private split target still has to import the manifest of `request`.
    pub(crate) async fn needs_split_import(
        &self,
        phase: SplitPhase,
        request: &ApplyStagingManifestRequest,
    ) -> Result<bool> {
        let manager = self.manager.read().await;
        let target = self.split_import_target(&manager, phase, request)?;
        Ok(target.is_some())
    }

    /// Returns the manifest that the import of `request` changes, or `None` if the region already
    /// imported it.
    pub(crate) fn split_import_target(
        &self,
        manager: &RegionManifestManager,
        phase: SplitPhase,
        request: &ApplyStagingManifestRequest,
    ) -> Result<Option<Arc<RegionManifest>>> {
        let region_id = manager.manifest().metadata.region_id;
        let is_new = self.state_control.check_split_import(
            phase,
            request.central_region_id,
            &request.manifest_path,
        )?;
        // Nothing resolves an import whose result is unknown, so a retry must not wait for it.
        let manifest = manager
            .committed_manifest_if_certain()
            .context(InvalidRequestSnafu {
                region_id,
                reason: "An earlier import may have been saved",
            })?;
        ensure!(
            manifest.metadata.partition_expr.as_ref() == Some(&request.partition_expr),
            InvalidRequestSnafu {
                region_id,
                reason: format!("Partition expression is not {}", request.partition_expr),
            }
        );
        Ok(is_new.then_some(manifest))
    }

    /// Reuses a current local snapshot only if the staging session survives the storage listing.
    pub(crate) async fn remap_source_manifest(
        &self,
        session_id: u64,
    ) -> Option<Arc<RegionManifest>> {
        let snapshot = self
            .current_source_manifest(self.manager.read().await)
            .await?;
        (self.state_control.staging_session_id_for_remap() == Some(session_id)).then_some(snapshot)
    }

    /// A lost commit response can leave storage ahead of the installed manifest.
    async fn current_source_manifest(
        &self,
        manager: RwLockReadGuard<'_, RegionManifestManager>,
    ) -> Option<Arc<RegionManifest>> {
        let snapshot = manager.committed_manifest_if_certain()?;
        let store = manager.store();
        drop(manager);
        let is_behind = store
            .has_version_after(snapshot.manifest_version)
            .await
            .ok()?;
        (!is_behind && self.state_control.has_valid_leader_lease()).then_some(snapshot)
    }

    /// Revalidates the remap and excludes cleanup and retries until the upload finishes.
    pub(crate) async fn stage_remap<T>(
        &self,
        session_id: u64,
        local_version: Option<ManifestVersion>,
        upload: impl AsyncFnOnce(&StagingBlobStorage) -> Result<T>,
    ) -> Result<(T, Duration)> {
        let waiting = Instant::now();
        let manager = self.manager.write().await;
        let lock_wait = waiting.elapsed();
        let region_id = manager.manifest().metadata.region_id;
        ensure!(
            self.state_control.staging_session_id_for_remap() == Some(session_id),
            RegionBusySnafu { region_id }
        );
        if let Some(version) = local_version {
            ensure!(
                self.state_control.has_valid_leader_lease()
                    && manager
                        .committed_manifest_if_certain()
                        .is_some_and(|m| m.manifest_version == version),
                RegionBusySnafu { region_id }
            );
        }
        let storage = manager.store();
        let result = upload(storage.staging_storage().blob_storage()).await?;
        Ok((result, lock_wait))
    }

    /// Waits for an in-flight staging commit before aborting any remaining session on close.
    pub(crate) async fn abort_staging_for_close(&self) {
        let _manager = self.manager.write().await;
        self.state_control.abort_staging();
    }

    /// Clears entries for files that GC has deleted from storage.
    pub(crate) async fn clear_deleted_files(&self, files: Vec<RemovedFile>) {
        self.manager.write().await.clear_deleted_files(files);
    }

    /// Exposes the lock for tests that control publication order or inject manager state.
    /// Snapshot reads use [Self::manifest] or [Self::manifest_version].
    #[cfg(test)]
    pub(crate) fn manifest_lock_for_test(&self) -> &tokio::sync::RwLock<RegionManifestManager> {
        &self.manager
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

    /// Reads the version of the installed manifest.
    pub(crate) async fn manifest_version(&self) -> ManifestVersion {
        self.manager.read().await.manifest().manifest_version
    }

    /// Checks storage for a manifest newer than the last local version.
    pub(crate) async fn has_update(&self) -> Result<bool> {
        self.manager.read().await.has_update().await
    }

    /// Returns the latest manifest version in storage, at least the installed one. The listing
    /// runs without the manifest lock, so it does not hold up commits or a stop.
    pub(crate) async fn latest_stored_version(&self) -> Result<ManifestVersion> {
        let (store, installed) = {
            let manager = self.manager.read().await;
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
            let manager = self.manager.read().await;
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
            let manager = self.manager.read().await;
            (manager.store(), manager.manifest().manifest_version)
        };
        // Lists without the read lock: held across the listing, it would let a queued writer
        // block every later reader.
        Ok(store
            .has_version_after(installed)
            .await?
            .then_some(installed))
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
        let mut manager = self.manager.write().await;
        manager.install_manifest_to(version).await?;

        Ok(manager.manifest())
    }

    /// Returns whether the region publishes its manifest by conditional create.
    pub(crate) fn is_conditional_publication(&self) -> bool {
        self.conditional_publication
    }

    /// Returns the normal manifest of the region.
    pub(crate) async fn manifest(&self) -> Arc<RegionManifest> {
        self.manager.read().await.manifest()
    }

    /// Returns the staging manifest of the region.
    pub(crate) async fn staged_manifest(&self) -> Option<Arc<RegionManifest>> {
        self.manager.read().await.staging_manifest()
    }
}
