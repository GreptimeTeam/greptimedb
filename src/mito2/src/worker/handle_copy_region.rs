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

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use common_telemetry::{debug, error, info};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::region_engine::MitoCopyRegionFromResponse;
use store_api::region_request::PathType;
use store_api::storage::{FileId, RegionId};

use crate::error::{InvalidRequestSnafu, MissingManifestSnafu, RegionNotFoundSnafu, Result};
use crate::manifest::action::{RegionEdit, RegionMetaAction, RegionMetaActionList};
use crate::region::{
    FileDescriptor, MitoRegionRef, RegionFileCopier, RegionLeaderState, RegionMetadataLoader,
};
use crate::request::{
    BackgroundNotify, CopyRegionFromFinished, CopyRegionFromRequest, WorkerRequest,
};
use crate::sst::file::{self, FileMeta};
use crate::sst::location::region_dir_from_table_dir;
use crate::worker::handle_manifest::prepare_region_edit;
use crate::worker::{RegionWorkerLoop, WorkerRequestWithTime, resume_queued_writes};

/// COPY locks shared by one region worker and its background tasks.
#[derive(Clone, Default)]
pub(super) struct CopyRegionLocks {
    entries: Arc<Mutex<HashMap<RegionId, CopyRegionLock>>>,
}

struct CopyRegionLock {
    mutex: Arc<tokio::sync::Mutex<()>>,
    users: usize,
}

/// Registers a COPY before it is spawned, including while it waits for the lock.
struct CopyRegionGuard {
    locks: CopyRegionLocks,
    region_id: RegionId,
    mutex: Arc<tokio::sync::Mutex<()>>,
}

impl CopyRegionLocks {
    fn register(&self, region_id: RegionId) -> CopyRegionGuard {
        let mut entries = self.entries.lock().unwrap();
        let entry = entries.entry(region_id).or_insert_with(|| CopyRegionLock {
            mutex: Arc::new(tokio::sync::Mutex::new(())),
            users: 0,
        });
        entry.users += 1;
        CopyRegionGuard {
            locks: self.clone(),
            region_id,
            mutex: entry.mutex.clone(),
        }
    }
}

impl Drop for CopyRegionGuard {
    fn drop(&mut self) {
        // Registration and removal share the map lock, so a queued COPY cannot
        // lose its entry and race a new COPY using a different mutex.
        let mut entries = self.locks.entries.lock().unwrap();
        let entry = entries.get_mut(&self.region_id).unwrap();
        entry.users -= 1;
        if entry.users == 0 {
            entries.remove(&self.region_id);
        }
    }
}

impl<S> RegionWorkerLoop<S> {
    pub(crate) fn handle_copy_region_from_request(&mut self, request: CopyRegionFromRequest) {
        let region_id = request.region_id;
        let source_region_id = request.source_region_id;
        let sender = request.sender;
        let region = match self.regions.writable_non_staging_region(region_id) {
            Ok(region) => region,
            Err(e) => {
                let _ = sender.send(Err(e));
                return;
            }
        };

        let same_table = source_region_id.table_id() == region_id.table_id();
        if !same_table {
            let _ = sender.send(
                InvalidRequestSnafu {
                    region_id,
                    reason: format!("Source and target regions must be from the same table, source_region_id: {source_region_id}, target_region_id: {region_id}"),
                }
                .fail(),
            );
            return;
        }
        if source_region_id == region_id {
            let _ = sender.send(
                InvalidRequestSnafu {
                    region_id,
                    reason: format!("Source and target regions must be different, source_region_id: {source_region_id}, target_region_id: {region_id}"),
                }
                .fail(),
            );
            return;
        }

        let region_metadata_loader = RegionMetadataLoader::new(
            self.config.clone(),
            self.object_store_manager.clone(),
            self.node_lease.is_enabled(),
            self.file_ref_manager.file_metadata_interner.clone(),
        );
        let worker_sender = self.sender.clone();

        // The copy itself runs with the region writable: moving the objects of the source
        // region changes nothing this region publishes, so a publish window held for the
        // whole copy would stall every write of the region for the duration of the object
        // copy. The window is opened where its admission barrier `B` is allocated and the
        // copied edit applied instead (see `handle_copy_region_from_finished`), which is what
        // keeps `B` above every sequence already attributed to a row.
        let copy_guard = self.copy_region_locks.register(region_id);
        common_runtime::spawn_global(async move {
            let _copy_lock = copy_guard.mutex.lock().await;
            let (files_to_add, source_file_ids) = match Self::copy_region_files(
                &region,
                region_metadata_loader,
                source_region_id,
                region_id,
                request.parallelism.max(1),
            )
            .await
            {
                Ok(copied) => copied,
                Err(e) => {
                    // No window was opened and nothing was published: the region stays
                    // writable and keeps the writes it admitted during the copy.
                    let _ = sender.send(Err(e));
                    return;
                }
            };

            match files_to_add {
                // The target already holds every file of the source, so there is nothing to
                // publish: no barrier is allocated and no window is opened. The response lists
                // installed references, including shared SSTs whose objects stay in place; it
                // is not a physical COPY count.
                None => {
                    let _ = sender.send(Ok(MitoCopyRegionFromResponse {
                        copied_file_ids: source_file_ids,
                    }));
                }
                // The worker loop opens the publish window when it applies the copied files:
                // it is the only place that can prove no write context is in flight, so the
                // barrier it allocates is a real admission boundary.
                Some(files_to_add) => {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    if let Err(e) = worker_sender
                        .send(WorkerRequestWithTime::new(WorkerRequest::Background {
                            region_id,
                            notify: BackgroundNotify::CopyRegionFromFinished(
                                CopyRegionFromFinished {
                                    region_id,
                                    files_to_add,
                                    source_file_ids,
                                    sender: tx,
                                },
                            ),
                        }))
                        .await
                    {
                        error!(e; "Failed to send copy region from finished notification, region_id: {}", region_id);
                        let _ = sender.send(RegionNotFoundSnafu { region_id }.fail());
                        return;
                    }
                    // Keep ownership of the COPY lock until the worker installs the published
                    // version, so a retry cannot race the failure cleanup of this attempt.
                    let result = match rx.await {
                        Ok(result) => result,
                        Err(error) => Err(error).context(crate::error::RecvSnafu),
                    };
                    let _ = sender.send(result);
                }
            }
        });
    }

    /// Publishes the files a finished copy installed, inside the publish window it opens.
    ///
    /// The copy runs with the region writable (see [`Self::handle_copy_region_from_request`]),
    /// so the window — and with it the admission barrier `B` — is opened here instead, in the
    /// worker loop. The loop is the only place that can prove no write context is in flight:
    /// `B` is therefore above every sequence already attributed to a row, and every write the
    /// loop admits from now on is queued until the copied files are visible (see
    /// `handle_write.rs`). `Editing` is the state of the window, so the region cannot be
    /// looked up through `writable_region`.
    pub(crate) fn handle_copy_region_from_finished(&mut self, request: CopyRegionFromFinished) {
        let region_id = request.region_id;
        let sender = request.sender;
        let Some(region) = self.regions.get_region(region_id) else {
            let _ = sender.send(RegionNotFoundSnafu { region_id }.fail());
            return;
        };

        // The copy re-homes rows of another region, so it publishes nothing while a WAL tail
        // this node still has to replay may carry rows of the same domain.
        if let Err(e) = region.version().ensure_no_pending_tails() {
            let _ = sender.send(Err(e));
            return;
        }
        if let Err(e) = region.begin_publish_window(RegionLeaderState::Writable) {
            let _ = sender.send(Err(e));
            return;
        }
        // Allocated inside the window: no write can be admitted at or below it, and no
        // sequence attributed to a row is above it.
        let barrier = match region
            .version_control
            .current()
            .last_sequence
            .checked_add(1)
            .context(InvalidRequestSnafu {
                region_id,
                reason: "Region sequence exhausted",
            }) {
            Ok(barrier) => barrier,
            Err(e) => {
                // The publish never ran, so the writes the window queued must never stay queued
                // behind it.
                if let Err(release) = region.end_publish_window(RegionLeaderState::Writable) {
                    error!(release; "Failed to release the copy publish window of region {}", region_id);
                }
                let _ = sender.send(Err(e));
                return;
            }
        };
        let worker_sender = self.sender.clone();
        let files_to_add = request.files_to_add;
        let source_file_ids = request.source_file_ids;

        common_runtime::spawn_global(async move {
            // The publish released the window on both paths, so the writes it queued can be
            // admitted now; on success they obtain a sequence above the barrier (see
            // `handle_editing_window_closed`).
            let result = Self::publish_copied_files(&region, files_to_add, barrier).await;
            let _ = sender.send(result.map(|()| MitoCopyRegionFromResponse {
                copied_file_ids: source_file_ids,
            }));
            resume_queued_writes(&worker_sender, region_id).await;
        });
    }

    /// Persists the copied files at the barrier `barrier` and publishes them in one version,
    /// then releases the publish window the worker loop opened.
    ///
    /// The window is released to `Writable` on the success path, because the layout is
    /// visible, and on a failure that provably published nothing, because the region is still
    /// writable then. A failure that may have persisted the edit fences the region for a reload
    /// and releases the window with it.
    async fn publish_copied_files(
        region: &MitoRegionRef,
        mut files_to_add: Vec<FileMeta>,
        barrier: u64,
    ) -> Result<()> {
        let region_id = region.region_id;
        // The copy filtered the files against the version it read when it started, and it ran
        // with the region writable: publishing a file the region already holds (or has
        // compacted away meanwhile) would undo that step, so drop it here too.
        let visible_files = visible_file_ids(region);
        files_to_add.retain(|file| !visible_files.contains(&file.file_id));

        if !files_to_add.is_empty() {
            let mut edit = RegionEdit {
                files_to_add,
                files_to_remove: vec![],
                timestamp_ms: Some(chrono::Utc::now().timestamp_millis()),
                compaction_time_window: None,
                flushed_entry_id: None,
                flushed_sequence: None,
                // Publish a committed watermark with the files, so a later full rebuild
                // starts above the copied rows instead of re-reading them.
                committed_sequence: Some(barrier),
                ..Default::default()
            };
            if edit
                .files_to_add
                .iter()
                .any(|file| file.level == file::LEVEL_SHARED)
            {
                // A shared reference is another region's bytes: the rows keep the creator's
                // numbering, so the copy admits it through the import rules (`external =
                // false`) the edit lane uses, instead of re-marking it as rewritten bytes.
                // That is what keeps the founder's `region_id`, the trusted dedup marker and
                // the reference `sequence` an exact read needs (a foreign-owned file without
                // one is refused as a broken sequence domain, see
                // `read::scan_region::exact_sequence_range`), and it validates the shared
                // compounds this path would otherwise admit unchecked.
                prepare_region_edit(region, &mut edit, false)?;
                // The helper allocates the same barrier the window reserved; clamping keeps a
                // publication that landed inside the window from making the watermark disagree
                // with the sequences it stamped on the files.
                edit.committed_sequence = Some(
                    edit.committed_sequence
                        .map_or(barrier, |prepared| prepared.max(barrier)),
                );
            } else {
                // Backfill the barrier on the copied files in the same publish: a barrier-less
                // copy would be reported as an incomplete discovery candidate set forever, so
                // the degraded path could never make progress. The rows are virtualized at the
                // barrier, which is exactly what `remap_copied_file_meta` refuses to trust from
                // the source domain.
                for file in &mut edit.files_to_add {
                    file.sequence = std::num::NonZeroU64::new(barrier);
                    file.preserve_row_sequence = false;
                }
            }
            // Shared references are persisted on this path too. Handing them to the region
            // edit lane instead would drop them back onto the publish window this publication
            // holds, so they must be persisted and published in the window like physically
            // copied files (see `handle_copy_region_from_request`).
            let action_list =
                RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone()));
            info!(
                "Applying {:?} to region {region_id}, reason: CopyRegionFrom",
                edit
            );
            match region
                .manifest_ctx
                .update_manifest(RegionLeaderState::Editing, action_list, false)
                .await
            {
                Ok(version) => {
                    info!(
                        "Successfully update manifest version to {version}, region: {region_id}, reason: CopyRegionFrom"
                    );
                    // Make the persisted files visible, then release the window.
                    region.apply_published_edit(edit, &[]).await;
                }
                Err(e) => {
                    if e.may_have_persisted_manifest_update() {
                        // The commit may have landed without this instance learning its version,
                        // so the copied files cannot be made visible here: fence the region for a
                        // reload instead of publishing into a manifest that may have moved on.
                        let mut manager = region.manifest_ctx.manifest_manager.write().await;
                        region
                            .manifest_ctx
                            .fence_for_reload(&mut manager, region_id)
                            .await;
                        return Err(e);
                    }
                    // Nothing was published, so the region stays writable.
                    if let Err(release) = region.end_publish_window(RegionLeaderState::Writable) {
                        error!(release; "Failed to release the copy publish window of region {}", region_id);
                    }
                    return Err(e);
                }
            }
        }

        if let Err(e) = region.end_publish_window(RegionLeaderState::Writable) {
            error!(e; "Failed to release the copy publish window of region {}", region_id);
        }
        Ok(())
    }

    /// Copies the files of the source region the target does not hold yet into the target's
    /// storage, with the target region writable, and returns the files to publish (without a
    /// sequence, see [`remap_copied_file_meta`]) together with the ids of all files of the
    /// source region — including shared references, whose objects stay in place.
    ///
    /// Nothing is published here: no barrier is allocated and no manifest is written, so the
    /// region's `last_sequence` and visible file set are untouched while the copy runs. The
    /// caller publishes the returned files inside the publish window (see
    /// [`Self::handle_copy_region_from_finished`]); `None` means there is nothing to publish.
    async fn copy_region_files(
        region: &MitoRegionRef,
        region_metadata_loader: RegionMetadataLoader,
        source_region_id: RegionId,
        target_region_id: RegionId,
        parallelism: usize,
    ) -> Result<(Option<Vec<FileMeta>>, Vec<FileId>)> {
        let table_dir = region.table_dir();
        let path_type = region.path_type();
        let region_dir = region_dir_from_table_dir(table_dir, source_region_id, path_type);
        info!(
            "Loading source region manifest from region dir: {region_dir}, target region: {target_region_id}"
        );
        let source_region_manifest = region_metadata_loader
            .load_manifest(&region_dir, &region.version().options)
            .await?
            .context(MissingManifestSnafu {
                region_id: source_region_id,
            })?;
        let narthex_format =
            region.version().options.sst_format == Some(crate::sst::FormatType::Narthex);
        ensure!(
            (source_region_manifest.sst_format == crate::sst::FormatType::Narthex)
                == narthex_format,
            InvalidRequestSnafu {
                region_id: target_region_id,
                reason: "Cannot copy between Parquet and Narthex regions",
            }
        );
        // Metadata sync transforms copied rows and then removes these references.
        // It cannot retire shared inputs through the ordinary edit API, so reject
        // them before either physical copying or extending the target manifest.
        ensure!(
            path_type != PathType::Metadata
                || source_region_manifest
                    .files
                    .values()
                    .all(|file| file.level != file::LEVEL_SHARED),
            InvalidRequestSnafu {
                region_id: target_region_id,
                reason: "Shared SST references are not supported in metadata-region copies",
            }
        );
        let mut new_file_metas = vec![];
        // The files the target already holds are read from its visible version, which needs no
        // manifest lock: the copy runs with the region writable, so it must not hold the lock
        // that the publishes of the region need. The publish re-checks the set before it adds
        // anything (see `publish_copied_files`).
        let target_files = visible_file_ids(region);
        let source_file_ids = source_region_manifest
            .files
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        debug!(
            "source region files: {:?}, source region id: {}",
            source_region_manifest.files, source_region_id
        );
        let mut file_descriptors = Vec::new();
        for (file_id, file_meta) in &source_region_manifest.files {
            if target_files.contains(file_id) {
                continue;
            }
            if file_meta.level == file::LEVEL_SHARED {
                new_file_metas.push(file_meta.as_ref().clone());
            } else if narthex_format {
                let (copied, objects) = prepare_narthex_copy(region, file_meta).await?;
                new_file_metas.push(copied);
                file_descriptors.extend(objects);
            } else {
                let copied = remap_copied_file_meta(file_meta, target_region_id);
                file_descriptors.extend(file_descriptors_for_meta(&copied));
                new_file_metas.push(copied);
            }
        }
        if new_file_metas.is_empty() {
            return Ok((None, source_file_ids));
        }

        debug!("File descriptors to copy: {:?}", file_descriptors);
        let copier = RegionFileCopier::new(region.access_layer());
        // TODO(weny): ensure the target region is empty.
        copier
            .copy_files(
                source_region_id,
                target_region_id,
                file_descriptors,
                parallelism,
            )
            .await?;

        // The files are published at the barrier the worker loop allocates inside the
        // publish window: no sequence is allocated here, so the copy cannot hold back the
        // writes of the region (see `handle_copy_region_from_finished`).
        Ok((Some(new_file_metas), source_file_ids))
    }
}

/// Returns the ids of the files the visible version of `region` holds.
///
/// It reads the published version instead of the manifest, so the caller needs no manifest
/// lock: a copy runs with the region writable and must not hold the lock the region's
/// publishes need.
fn visible_file_ids(region: &MitoRegionRef) -> HashSet<FileId> {
    region
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .map(|file| file.meta_ref().file_id)
        .collect()
}

fn remap_copied_file_meta(file_meta: &FileMeta, target_region_id: RegionId) -> FileMeta {
    let mut new_file_meta = file_meta.clone();
    new_file_meta.region_id = target_region_id;
    // The target region has an independent sequence domain: the physical
    // per-row sequences in the copied file belong to the source region, so they
    // must not be trusted for exact sequence-range reads on the target. Clear
    // the `preserve_row_sequence` marker and source-domain max sequence to fail
    // closed until the scan provably cannot intersect the copied rows (see
    // `files_allow_exact_sequence_range`); otherwise an exact request would
    // replay source-domain rows as target sequences, and an unmarked file with
    // a stale source-domain `sequence` hint could be silently skipped as
    // "proven disjoint".
    new_file_meta.preserve_row_sequence = false;
    new_file_meta.sequence = None;
    new_file_meta
}

fn file_descriptors_for_meta(file_meta: &FileMeta) -> Vec<FileDescriptor> {
    let data = FileDescriptor::Data {
        file_id: file_meta.file_id,
        size: file_meta.file_size,
    };
    if file_meta.exists_index() {
        let region_index_id = file_meta.index_id();
        vec![
            data,
            FileDescriptor::Index {
                file_id: region_index_id.file_id.file_id(),
                version: region_index_id.version,
                size: file_meta.index_file_size(),
            },
        ]
    } else {
        vec![data]
    }
}

/// Prepares a physical narthex copy without rewriting encoded parts. The artifact
/// manifest records the physical owner; paths are resolved from FileMeta on read.
async fn prepare_narthex_copy(
    region: &MitoRegionRef,
    source: &FileMeta,
) -> Result<(FileMeta, Vec<FileDescriptor>)> {
    use crate::series_index::columnar::{invalid, require};
    use crate::sst::file::FileFormat;

    let layer = region.access_layer();
    let source_objects = source
        .narthex_objects(&layer.build_region_dir(source.region_id))
        .ok_or_else(|| invalid("expected Narthex copy source"))?;
    let (source_manifest, parts) = source_objects
        .split_last()
        .expect("Narthex inventory includes manifest");
    let bytes = layer
        .object_store()
        .read(&source_manifest.path)
        .await
        .context(crate::error::OpenDalSnafu)?
        .to_bytes();
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|error| invalid(error.to_string()))?;
    require(
        manifest["region_id"].as_u64() == Some(source.region_id.as_u64())
            && manifest["generation"].as_str() == Some(source.file_id.to_string().as_str()),
        "narthex copy manifest identity mismatch",
    )?;
    manifest["region_id"] = serde_json::json!(region.region_id.as_u64());
    let bytes = bytes::Bytes::from(
        serde_json::to_vec(&manifest).map_err(|error| invalid(error.to_string()))?,
    );
    let target_region_dir = layer.build_region_dir(region.region_id);
    let mut copied = remap_copied_file_meta(source, region.region_id);
    let manifest_size = bytes.len() as u64;
    match &mut copied.format {
        FileFormat::NarthexSamples(meta) => meta.manifest_size = manifest_size,
        FileFormat::NarthexSeriesIndex(meta) => meta.manifest_size = manifest_size,
        FileFormat::Parquet => return Err(invalid("expected Narthex copy source")),
    }
    let targets = copied
        .narthex_objects(&target_region_dir)
        .expect("Narthex copy");
    let descriptors: Vec<_> = source_objects
        .iter()
        .zip(targets)
        .enumerate()
        .map(|(i, (object, target))| FileDescriptor::NarthexObject {
            source: object.path.clone(),
            target: target.path,
            size: target.file_size,
            manifest: (i == parts.len()).then(|| bytes.clone()),
        })
        .collect();
    copied.file_size = descriptors.iter().try_fold(0u64, |size, object| {
        size.checked_add(object.size())
            .ok_or_else(|| invalid("narthex copy size overflow"))
    })?;
    Ok((copied, descriptors))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn copy_lock_guard_cleans_up_after_waiter_cancellation() {
        let locks = CopyRegionLocks::default();
        let region_id = RegionId::new(1, 1);
        let first = locks.register(region_id);
        let held = first.mutex.lock().await;
        let waiting = locks.register(region_id);
        assert!(Arc::ptr_eq(&first.mutex, &waiting.mutex));
        let task = tokio::spawn(async move {
            let _held = waiting.mutex.lock().await;
        });
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(locks.entries.lock().unwrap()[&region_id].users, 1);
        drop(held);
        drop(first);
        assert!(locks.entries.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn copy_lock_guard_retains_entry_for_waiting_copy() {
        let locks = CopyRegionLocks::default();
        let region_id = RegionId::new(1, 1);
        let first = locks.register(region_id);
        let held = first.mutex.lock().await;
        let waiting = locks.register(region_id);
        assert!(waiting.mutex.try_lock().is_err());
        drop(held);
        drop(first);
        let next = locks.register(region_id);
        assert!(Arc::ptr_eq(&waiting.mutex, &next.mutex));
        let held = waiting.mutex.lock().await;
        assert!(next.mutex.try_lock().is_err());
        drop(held);
        drop(waiting);
        assert_eq!(locks.entries.lock().unwrap()[&region_id].users, 1);
        drop(next);
        assert!(locks.entries.lock().unwrap().is_empty());
    }
}
