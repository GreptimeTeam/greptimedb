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

//! Region hook extension point for observing SST writes and manifest mutations.
//!
//! ## Design
//!
//! The [`RegionHook`] trait observes region activity through two categories of
//! callbacks — manifest/file observation and region lifecycle:
//!
//! - [`on_sst_files_written`]: Fires when mito2 physically writes SST **data files**.
//!   Provides per-file [`SstInfo`] + [`FileMeta`]; metadata richness varies by path
//!   (see [`SstFileInfo`] and the coverage footnote).
//!
//! - [`on_manifest_updated`]: Fires after a manifest write is committed to the **live**
//!   (normal) manifest directory. Actions staged in memory (enter staging,
//!   operations during staging, the intermediate apply-staging edit) are suppressed —
//!   their effects are accumulated and delivered in a single notification when the
//!   staged actions are promoted to the live manifest. Receives the full
//!   [`RegionMetaActionList`] so consumers can inspect what changed (file additions/
//!   removals, schema changes, truncation, partition expression changes, etc.).
//!
//! - [`on_region_opened`] / [`on_region_closed`] / [`on_region_dropped`] / [`on_region_files_removed`]:
//!   Region **lifecycle** callbacks for open, close, logical drop, and physical file removal.
//!   See [Region lifecycle](#region-lifecycle) below.
//!
//! Hook implementations are registered via the [`Plugins`](common_base::Plugins) system:
//! ```ignore
//! plugins.insert(Arc::new(MyHook) as RegionHookRef);
//! ```
//!
//! ## Coverage
//!
//! Only manifest writes to the **normal** (live) manifest directory trigger
//! `on_manifest_updated`. Actions staged in memory (operations
//! that happen while the region is in staging mode) are intentionally suppressed:
//! their effects are accumulated and delivered in a single notification when
//! the staged actions are committed to the live manifest via `end_staging_locked`.
//!
//! | Scenario                     | `on_sst_files_written` | `on_manifest_updated` |
//! |------------------------------|:----------------------:|:---------------------:|
//! | Flush (memtable → SST)       | ✅ Yes                 | ✅ Yes                |
//! | Local compaction             | ✅ Yes                 | ✅ Yes                |
//! | Pending WAL tail replay      | ✅ Yes                 | ✅ Yes                |
//! | Remote compaction            | ✅ (compactor node) ¹     | ✅ (compactor node) ¹    |
//! | RegionEdit / bulk ingestion  | ❌ (files pre-written)  | ✅ Yes                |
//! | Copy region                  | ❌ (object-store copy)  | ✅ Yes                |
//! | Apply staging (promote)      | ❌ (delegates to edit)  | ✅ Yes ²               |
//! | Alter (schema change)        | ❌ (no SST files)       | ✅ Yes                |
//! | Truncate                     | ❌ (removes files)      | ✅ Yes                |
//! | Enter staging                | ❌ (no SST files)       | ❌ (in memory)        |
//! | Operations during staging    | N/A                    | ❌ (in memory)        |
//! | Async index build            | ❌ (index files only)   | ✅ Yes                |
//! | Writable catchup ³           | ❌ (no SST files) ⁴     | ✅ Yes                |
//!
//! ¹ Remote compaction runs on a dedicated compactor node via `CompactionRegionOpener::open()`;
//!   pass plugins via `OpenCompactionRegionRequest` to enable hooks there. `sst_infos` is
//!   `#[serde(skip)]` over the wire, so each [`SstInfo`] is rebuilt from [`FileMeta`] with
//!   empty footer/index — see [`SstFileInfo`] for field-level detail.
//! ² Apply staging fires `on_manifest_updated` once when `end_staging_locked` commits
//!   all staged manifest actions (including the SST file additions) into the live manifest.
//!   The intermediate staging `RegionEdit` is staged in memory and does not
//!   fire the hook — its file list is included in the promote notification.
//! ³ Only under conditional manifest publication: the catchup commits a `RegionEdit` while the
//!   region is still a Follower. A catchup that replays the WAL commits an empty edit. A handover
//!   records this node's handoff floor. If the source bound exceeds its replay start, it also records the
//!   region's pending tails with the source's new tail appended, and the raised committed
//!   sequence.
//! ⁴ Except the handover or takeover of a region at a metadata path (a metric engine's metadata
//!   region): it replays the source's entries into SSTs, fires `on_sst_files_written` for them,
//!   and its edit adds them instead of appending a tail.
//!
//! The following paths do **not** trigger any hook:
//! - Follower region sync, and a catchup that does not make the region writable (manifest
//!   read-only; followers don't author changes). A catchup that makes the region writable
//!   under conditional manifest publication commits an edit (³) and fires
//!   `on_manifest_updated` for it.
//! - GC / checkpoint / remap (internal bookkeeping, not logical state changes)
//!
//! An explicit region **drop** does fire lifecycle hooks — see
//! [Region lifecycle](#region-lifecycle).
//!
//! ## Region lifecycle
//!
//! Beyond manifest/SST observation, the hook observes the high-level lifecycle of an
//! active region:
//!
//! | Event | Method | When |
//! |-------|--------|------|
//! | Open | [`on_region_opened`] | A create or open request registers the region as active (the counterpart to close/drop). Does not fire for the compactor's transient regions or the catch-up reopen. |
//! | Close | [`on_region_closed`] | A close request (or a close-after-flush) removes the region from the active set. Data files, manifest and WAL state are **preserved**; the region may be reopened. |
//! | Logical drop | [`on_region_dropped`] | A drop request has been handled: the region leaves the active set and its WAL entries are marked obsolete. Data files are **not yet deleted**. |
//! | Physical file removal | [`on_region_files_removed`] | The drop GC worker has deleted the region directory. Terminal file-lifecycle event. |
//! | Global GC pass | [`on_region_gc`] | The datanode's global GC worker finished a GC pass for a region — both periodic GC for live regions and the global reclamation of dropped/repartitioned regions (`is_region_dropped`). Also fired by the offline cleanup path (`handle_offline_cleanup_request`, i.e. soft-drop PURGE) once the region directory is removed, with `is_region_dropped = true` and `full_file_listing = true`. |
//!
//! Notes:
//! - `on_region_closed` / `on_region_dropped` run **inline in the region worker loop**,
//!   so implementations must be fast (same contract as `on_manifest_updated`).
//! - `on_region_opened` runs inline in the worker loop on the **create** path, but on the
//!   **open** path it fires inside the spawned open task (`common_runtime::spawn_global`),
//!   i.e. concurrently with the worker loop — after WAL replay, before the region is
//!   registered and its open request is acknowledged. Implementations must still be fast
//!   and must not assume worker-loop-thread affinity or strict ordering against concurrent
//!   requests to other regions.
//! - `on_region_files_removed` runs on the background drop GC task, outside the worker loop.
//! - When global GC is enabled and a normal table region is dropped with `partial_drop`, its
//!   directory is left for global reclamation and `on_region_files_removed` is **not** fired
//!   by the drop worker (observe it via the global GC path instead).
//! - The offline cleanup path (`handle_offline_cleanup_request`, reached by a soft-drop
//!   `PURGE`) force-removes the region directory but has no `RegionMetadataRef` for the
//!   offline region, so it cannot fire `on_region_files_removed`. It fires `on_region_gc`
//!   instead — with `is_region_dropped = true` and `full_file_listing = true` — so
//!   extensions can reclaim sidecar state for the now-removed region. A hook `Err` is
//!   propagated so the caller retries the (idempotent) cleanup.
//! - Logical file removal (compaction, region edit, truncate) is already observable via
//!   [`on_manifest_updated`] (`Edit.files_to_remove` / `Truncate` action); only the drop
//!   worker's physical directory deletion needs a dedicated file hook.
//!
//! ## Invocation points
//!
//! `on_sst_files_written` is invoked at the SST write site (flush task, compaction task or
//! tail replay task), immediately after SST files are written but **before** the manifest
//! is committed.
//!
//! `on_manifest_updated` is funneled through the shared write that
//! [`ManifestContext::update_locked`] makes after it checks the Leader lease; the
//! write calls the low-level [`RegionManifestManager::update_with_verification`]
//! and packages each successful write into a [`PendingManifestHook`]. The caller
//! owns the write lock, drops it, and *then* fires the receipt — the hook must
//! never run under the lock. [`ManifestContext::update_manifest`] is the common
//! case: it acquires the lock, delegates to `update_locked`, and fires the
//! receipt in one go. The role-state backfill and the table-compaction publication
//! call `update_locked` directly under their own held guard; a replay of pending
//! tails makes the same write without the Leader lease check, the end of
//! staging builds its receipt in `commit_staged_locked`, and the edit of a catchup
//! builds its receipt in [`ManifestContext::commit_catchup_locked`].
//!
//! Non-logical writes (GC, staging bookkeeping) call the manager's own methods
//! directly and intentionally do not fire the hook.
//!
//! ## Future work
//!
//! `on_region_files_removed` currently covers only the **drop** GC worker's physical
//! directory removal. The global-GC reclamation path and the offline-cleanup path
//! (soft-drop PURGE) are covered by `on_region_gc` instead. A broader per-file
//! `on_files_removed` hook covering compaction removal and truncate is not yet implemented
//! (though logical file removal is already observable via `on_manifest_updated`,
//! and the global GC reclamation path is covered by `on_region_gc`).
//! Role/leadership transitions (`on_region_role_changed`) are also not hooked.
//!
//! [`on_sst_files_written`]: RegionHook::on_sst_files_written
//! [`on_manifest_updated`]: RegionHook::on_manifest_updated
//! [`on_region_opened`]: RegionHook::on_region_opened
//! [`on_region_closed`]: RegionHook::on_region_closed
//! [`on_region_dropped`]: RegionHook::on_region_dropped
//! [`on_region_files_removed`]: RegionHook::on_region_files_removed
//! [`on_region_gc`]: RegionHook::on_region_gc
//! [`RegionManifestManager::update_with_verification`]: crate::manifest::manager::RegionManifestManager::update_with_verification
//! [`ManifestContext::update_locked`]: crate::region::ManifestContext::update_locked
//! [`ManifestContext::update_manifest`]: crate::region::ManifestContext::update_manifest
//! [`ManifestContext::commit_catchup_locked`]: crate::region::ManifestContext::commit_catchup_locked

use std::collections::HashSet;
use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use parquet::file::metadata::ParquetMetaData;
use store_api::ManifestVersion;
use store_api::metadata::RegionMetadataRef;
use store_api::storage::RegionId;

use crate::access_layer::{AccessLayer, AccessLayerRef};
use crate::error::Result;
use crate::manifest::action::{RegionMetaActionList, RemovedFile};
use crate::sst::file::{FileMeta, RegionFileId};
use crate::sst::parquet::SstInfo;

/// A deferred [`RegionHook::on_manifest_updated`] notification produced by a
/// logical manifest write via [`ManifestContext::update_locked`](crate::region::ManifestContext::update_locked),
/// a replay of pending tails or the end of staging.
///
/// Must be [`fire`](Self::fire)d **after** the manifest write lock is released
/// (the hook may read the manifest). `#[must_use]` so a forgotten receipt warns.
///
/// ## Staging suppression
///
/// When `is_staging` is `true`, [`fire`](Self::fire) is a no-op — the actions were
/// staged in memory. The hook only observes writes to the live (normal)
/// manifest directory. Staging actions are accumulated and delivered in a single
/// notification when `end_staging_locked` commits them (`is_staging = false`).
#[must_use = "the region hook must be fired after releasing the manifest write lock"]
pub(crate) struct PendingManifestHook {
    region_id: RegionId,
    /// `None` when no hook is registered (fire becomes a no-op).
    action_list: Option<RegionMetaActionList>,
    version: ManifestVersion,
    hook: Option<RegionHookRef>,
    /// Whether the actions were staged in memory.
    /// When `true`, `fire()` is suppressed — the hook only observes live manifest writes.
    is_staging: bool,
}

impl PendingManifestHook {
    pub(crate) fn new(
        region_id: RegionId,
        action_list: Option<RegionMetaActionList>,
        version: ManifestVersion,
        hook: Option<RegionHookRef>,
        is_staging: bool,
    ) -> Self {
        Self {
            region_id,
            action_list,
            version,
            hook,
            is_staging,
        }
    }

    /// The manifest version produced by the write.
    pub(crate) fn version(&self) -> ManifestVersion {
        self.version
    }

    /// Fires the hook if one is registered, **unless** the actions were staged in
    /// memory (`is_staging = true`). Safe to call unconditionally:
    /// it is a no-op when no hook is registered or when the actions were staged in memory.
    pub(crate) async fn fire(self) {
        if self.is_staging {
            return;
        }
        if let (Some(hook), Some(action_list)) = (self.hook, self.action_list) {
            hook.on_manifest_updated(self.region_id, &action_list, self.version)
                .await;
        }
    }

    /// Merges two pending notifications into one so consumers observe a single
    /// `on_manifest_updated` call covering all actions. The combined action list
    /// keeps `self`'s actions followed by `other`'s, and the *later* manifest
    /// version wins. Used when a sequence of writes (e.g. staging-exit followed
    /// by metadata backfill) should notify the hook exactly once.
    ///
    /// `is_staging` is `true` only if **both** sides are staging; if either side
    /// is a live write, the merged result is also live.
    pub(crate) fn merge(self, other: PendingManifestHook) -> PendingManifestHook {
        debug_assert_eq!(
            self.region_id, other.region_id,
            "Cannot merge pending hooks of different regions: {:?} and {:?}",
            self.region_id, other.region_id
        );
        PendingManifestHook {
            region_id: self.region_id,
            action_list: match (self.action_list, other.action_list) {
                (Some(mut a), Some(b)) => {
                    a.actions.extend(b.actions);
                    Some(a)
                }
                (a, None) => a,
                (None, b) => b,
            },
            version: self.version.max(other.version),
            hook: self.hook.or(other.hook),
            is_staging: self.is_staging && other.is_staging,
        }
    }
}

/// Information about a single SST data file written during flush or compaction.
///
/// `file_meta` is always complete. `sst_info_ref` mirrors those scalars and adds the
/// Parquet footer (`file_metadata`) and full `index_metadata` — but **only when mito2
/// wrote the file in-process** (flush, local compaction). On remote compaction `SstInfo`
/// is rebuilt from `FileMeta`, so both are empty; hooks needing column statistics must
/// fetch the footer from object storage.
pub struct SstFileInfo<'a> {
    pub sst_info_ref: &'a SstInfo,
    pub file_meta: &'a FileMeta,
}

/// Externally produced SST with its verified footer. Index-builder statistics
/// are deliberately absent: they cannot be reconstructed from FileMeta.
pub struct VerifiedSstFileInfo<'a> {
    pub file_meta: &'a FileMeta,
    pub footer: &'a Arc<ParquetMetaData>,
}

/// Hook for observing region mutations in mito2.
///
/// Implementations can be registered via the `Plugins` system:
/// ```ignore
/// use std::sync::Arc;
/// use common_base::Plugins;
/// use mito2::engine::region_hook::{RegionHook, RegionHookRef};
///
/// plugins.insert(Arc::new(MyHook) as RegionHookRef);
/// ```
#[async_trait]
pub trait RegionHook: Send + Sync + Debug {
    /// Called after SST **data files** are physically written, before manifest commit.
    ///
    /// This fires only when mito2 itself writes SST files (flush, compaction, the replay
    /// of pending WAL tails, and the replay of a source's WAL in the catchup of a region at a
    /// metadata path).
    /// It does **not** fire when SST files are pre-written externally (bulk ingestion,
    /// copy region) or when only index files are written (async index build).
    ///
    /// # Metadata availability
    /// See [`SstFileInfo`]: `file_meta` is always complete, but the [`SstInfo`] footer
    /// and index output are empty on remote compaction. Hooks needing column statistics
    /// (e.g. an Iceberg manifest) must fetch the footer from object storage.
    async fn on_sst_files_written(
        &self,
        region_id: RegionId,
        region_metadata: &RegionMetadataRef,
        files: &[SstFileInfo<'_>],
    ) {
        let _ = (region_id, region_metadata, files);
    }

    /// Queries durable file protections immediately before deletion. Implementations
    /// must include pending uploads, inputs and undecided outputs, and fail on
    /// unavailable/uncertain state. File identities are scoped by the access layer's
    /// storage, table directory and PathType; protection covers all index generations.
    /// GC rechecks the manifest after this await. This is not `on_region_gc`, which
    /// is too late to protect anything. Calls must not retain a manifest lock.
    async fn protected_sst_files(
        &self,
        access: &AccessLayer,
        files: &[RegionFileId],
    ) -> Result<HashSet<RegionFileId>> {
        let _ = (access, files);
        Ok(HashSet::new())
    }

    /// Called for verified table-compaction outputs before manifest publication.
    /// Unlike `on_sst_files_written`, this carries actual remote footers without
    /// fabricating unavailable index-builder statistics. Retries may repeat it;
    /// no manifest lock is held and implementations must be idempotent. Publication
    /// may still fail after this callback; it is not a publication acknowledgement.
    /// Use `on_manifest_updated` to observe a successful manifest commit.
    async fn on_sst_files_verified(
        &self,
        region_id: RegionId,
        region_metadata: &RegionMetadataRef,
        files: &[VerifiedSstFileInfo<'_>],
    ) {
        let _ = (region_id, region_metadata, files);
    }

    /// Called after the region manifest is successfully committed to the **live**
    /// (normal) manifest directory.
    ///
    /// Fires for: flush, compaction, region edit, copy region, alter, truncate,
    /// async index build, apply-staging promote, and a catchup that makes the
    /// region writable under conditional manifest publication (a `RegionEdit`
    /// committed while the region is still a Follower, whose contents the module
    /// docs list). Does **not**
    /// fire for actions staged in memory (enter staging, operations during staging,
    /// the intermediate apply-staging edit) — those are suppressed because their
    /// effects are accumulated and delivered in a single promote notification.
    ///
    /// Does **not** fire for:
    /// - Follower sync and a catchup that does not make the region writable
    ///   (no write)
    /// - GC / checkpoint (internal bookkeeping)
    /// - Failed manifest updates
    async fn on_manifest_updated(
        &self,
        region_id: RegionId,
        action_list: &RegionMetaActionList,
        manifest_version: ManifestVersion,
    ) {
        let _ = (region_id, action_list, manifest_version);
    }

    /// Called once a region **open** or **create** succeeds, but **before** the
    /// region is registered in the engine's active set (`insert_region` runs
    /// immediately afterwards).
    ///
    /// Fires once when a region becomes active via a create or open request —
    /// the natural counterpart to [`on_region_closed`] / [`on_region_dropped`].
    /// It does **not** fire for the compactor's transient compaction regions
    /// (`CompactionRegionOpener::open`), nor for the internal reopen performed during
    /// follower catch-up / leadership promotion.
    ///
    /// On the **create** path it runs inline in the region worker loop; on the
    /// **open** path it runs inside the spawned open task
    /// (`common_runtime::spawn_global`), concurrently with the worker loop
    /// (after WAL replay, before the region is registered/acknowledged).
    /// Implementations must be fast and must **not** assume worker-loop-thread
    /// affinity or strict ordering against concurrent requests to other regions.
    ///
    /// [`on_region_closed`]: RegionHook::on_region_closed
    /// [`on_region_dropped`]: RegionHook::on_region_dropped
    async fn on_region_opened(&self, region_id: RegionId, region_metadata: &RegionMetadataRef) {
        let _ = (region_id, region_metadata);
    }

    /// Called after a region is **closed** via a close request.
    ///
    /// The region is removed from the engine's active set, but its data files,
    /// manifest, and WAL state are **preserved**; the region may be reopened
    /// later. Fires once per successful close, after the region's background
    /// tasks (flush/compaction) have been stopped.
    ///
    /// Fires for a region of **any** role (leader or follower) that is closed.
    /// Does **not** fire when a region is dropped (see [`on_region_dropped`]).
    ///
    /// Runs inline in the region worker loop; implementations should be fast.
    ///
    /// [`on_region_dropped`]: RegionHook::on_region_dropped
    async fn on_region_closed(&self, region_id: RegionId, region_metadata: &RegionMetadataRef) {
        let _ = (region_id, region_metadata);
    }

    /// Called after a region is **logically dropped** (a drop request has been
    /// handled).
    ///
    /// The region is removed from the active set and its WAL entries are marked
    /// obsolete. Its data files are **not yet deleted** — they are scheduled for
    /// asynchronous removal by the GC worker. Observe physical deletion via
    /// [`on_region_files_removed`].
    ///
    /// Runs inline in the region worker loop; implementations should be fast.
    ///
    /// [`on_region_files_removed`]: RegionHook::on_region_files_removed
    async fn on_region_dropped(&self, region_id: RegionId, region_metadata: &RegionMetadataRef) {
        let _ = (region_id, region_metadata);
    }

    /// Called after a dropped region's data files are **physically removed** by
    /// the drop GC worker (the region directory has been deleted).
    ///
    /// This is the terminal event in a region's file lifecycle; no further
    /// callbacks fire for this region id afterwards. Fires only when the drop
    /// worker itself deletes the directory. When global GC is enabled and the
    /// region is a normal table region dropped with `partial_drop`, the
    /// directory is left for global reclamation and this hook is **not** fired
    /// by the drop worker.
    ///
    /// Runs on a background task, outside the region worker loop.
    async fn on_region_files_removed(
        &self,
        region_id: RegionId,
        region_metadata: &RegionMetadataRef,
    ) {
        let _ = (region_id, region_metadata);
    }

    /// Called after the datanode's global GC worker (`LocalGcWorker`) finishes a
    /// GC pass for a region — live regions (periodic GC) or dropped/repartitioned
    /// regions (the global reclamation path). Also fired by the offline cleanup
    /// path (`handle_offline_cleanup_request`, i.e. soft-drop PURGE) once the
    /// region directory has been removed. Lets extensions with sidecar files
    /// outside mito2's region dir clean up residual files.
    ///
    /// Always scoped to [`RegionGcInfo::removed_files`]: clean only sidecar
    /// artifacts for the files mito deleted this pass. On a
    /// [`RegionGcInfo::full_file_listing`] pass you may also reconcile
    /// sidecar-only orphans (e.g. detect a fully-reaped region by cross-checking
    /// the region dir against your own manifest). This callback never authorizes
    /// blind whole-directory removal — derive "fully reaped" from your own state
    /// so a stale mito snapshot can't cause accidental deletion.
    /// [`RegionGcInfo::is_region_dropped`] is context, not authorization.
    ///
    /// # Retry
    ///
    /// Returning `Err` keeps the region un-acknowledged (`need_retry_regions`)
    /// for a future replay. **Dropped/repartitioned**: guaranteed — metasrv keeps
    /// the `table_repart` tombstone until `Ok`, so full-listing passes continue
    /// until cleanup finishes. **Live**: best-effort — not expedited through
    /// candidate selection, and a later full-listing pass may not reconstruct the
    /// same `removed_files`; treat live cleanup as opportunistic.
    ///
    /// `region_metadata` is `None` for dropped regions; use `region_id` +
    /// `access_layer`. Idempotent.
    ///
    /// # Execution context
    ///
    /// On the global-GC path this runs on the background GC task, outside the
    /// region worker loop. The offline cleanup path
    /// (`handle_offline_cleanup_request`, reached by soft-drop PURGE) instead
    /// runs it **inline in the region worker loop** and propagates `Err` so the
    /// caller retries the (idempotent) cleanup. So — like `on_region_closed` /
    /// `on_region_dropped` — implementations **must be fast and must not block
    /// indefinitely** while awaited there: while the callback is pending, every
    /// subsequent DDL request for every region on that worker is blocked.
    /// Extension authors who wrote their hook against the "background GC task"
    /// contract must account for this second, latency-sensitive trigger.
    ///
    /// The offline cleanup path fires this callback once the region directory is
    /// confirmed **absent** — including no-op purges where nothing was actually
    /// removed this call (a retry after the directory was already gone, or a
    /// region that never had files on this datanode, since
    /// `remove_region_dir_for_full_drop` returns `Ok` for an absent/empty
    /// prefix). `RegionGcInfo::removed_files` is empty in that case; do **not**
    /// interpret the call as "files were deleted in this call". This is
    /// asymmetric with the GC path, which fires only when files were deleted or
    /// a full listing was performed.
    async fn on_region_gc(
        &self,
        region_id: RegionId,
        region_metadata: Option<&RegionMetadataRef>,
        access_layer: &AccessLayerRef,
        info: &RegionGcInfo<'_>,
    ) -> Result<()> {
        let _ = (region_id, region_metadata, access_layer, info);
        Ok(())
    }
}

/// What mito2's GC pass deleted for a region, handed to
/// [`RegionHook::on_region_gc`].
pub struct RegionGcInfo<'a> {
    /// Files mito2 physically deleted this pass. Cleanup must be scoped to these
    /// (plus sidecar-only orphans you can identify on a [`Self::full_file_listing`]
    /// pass).
    pub removed_files: &'a [RemovedFile],
    /// `true` when the region is dropped/absent (e.g. a repartitioned source).
    /// Context only — not authorization. `region_metadata` is `None` when `true`.
    pub is_region_dropped: bool,
    /// Whether this pass did a full object-store listing.
    pub full_file_listing: bool,
}

pub type RegionHookRef = Arc<dyn RegionHook>;
