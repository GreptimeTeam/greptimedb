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

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};

use common_telemetry::{debug, error, info};
use futures::{StreamExt, TryStreamExt};
use snafu::{OptionExt, ResultExt, ensure};
use store_api::region_engine::MitoCopyRegionFromResponse;
use store_api::storage::{FileId, RegionId};

use crate::error::{InvalidRequestSnafu, MissingManifestSnafu, Result};
use crate::manifest::action::{RegionEdit, RegionMetaAction, RegionMetaActionList};
use crate::region::{
    FileDescriptor, LeaderState, MitoRegionRef, RegionAction, RegionFileCopier,
    RegionMetadataLoader,
};
use crate::request::{
    BackgroundNotify, CopyRegionFromFinished, CopyRegionFromRequest, WorkerRequest,
};
use crate::series_index::samples::reader::SamplesReader;
use crate::sst::file::{FileHandle, FileMeta, FileMetaRef};
use crate::sst::location::region_dir_from_table_dir;
use crate::worker::{RegionWorkerLoop, WorkerRequestWithTime};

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
        let region = match self.get_region_for_action(region_id, RegionAction::Copy) {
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

        let copy_guard = self.copy_region_locks.register(region_id);
        common_runtime::spawn_global(async move {
            let _copy_lock = copy_guard.mutex.lock().await;
            let (region_edit, source_file_ids) = match Self::copy_region_from(
                &region,
                region_metadata_loader,
                source_region_id,
                region_id,
                request.parallelism.max(1),
            )
            .await
            {
                Ok(region_files) => region_files,
                Err(e) => {
                    let _ = sender.send(Err(e));
                    return;
                }
            };

            match region_edit {
                Some(region_edit) => {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    if let Err(e) = worker_sender
                        .send(WorkerRequestWithTime::new(WorkerRequest::Background {
                            region_id,
                            notify: BackgroundNotify::CopyRegionFromFinished(
                                CopyRegionFromFinished {
                                    region_id,
                                    edit: region_edit,
                                    sender: tx,
                                },
                            ),
                        }))
                        .await
                    {
                        error!(e; "Failed to send copy region from finished notification, region_id: {}", region_id);
                        let _ = sender.send(crate::error::RegionNotFoundSnafu { region_id }.fail());
                        return;
                    }
                    // Keep ownership until the worker installs the published version.
                    let result = match rx.await {
                        Ok(result) => result.map(|mut response| {
                            if response.copied_file_ids.is_empty() {
                                response.copied_file_ids = source_file_ids;
                            }
                            response
                        }),
                        Err(error) => Err(error).context(crate::error::RecvSnafu),
                    };
                    let _ = sender.send(result);
                }
                None => {
                    let _ = sender.send(Ok(MitoCopyRegionFromResponse {
                        copied_file_ids: source_file_ids,
                    }));
                }
            }
        });
    }

    pub(crate) async fn handle_copy_region_from_finished(
        &mut self,
        request: CopyRegionFromFinished,
    ) {
        let region_id = request.region_id;
        let sender = request.sender;
        // The manifest commit also accepts a downgrading leader, so install the edit in any
        // state, as flush and compaction do.
        let Some(region) = self.regions.get_region(region_id) else {
            let _ = sender.send(crate::error::RegionNotFoundSnafu { region_id }.fail());
            return;
        };

        let copied_file_ids = request
            .edit
            .files_to_add
            .iter()
            .map(|file_meta| file_meta.file_id)
            .collect();

        self.apply_published_edit(&region, request.edit, &[]).await;

        let _ = sender.send(Ok(MitoCopyRegionFromResponse { copied_file_ids }));
    }

    /// Returns the region edit and source file IDs.
    ///
    /// If no need to copy files, returns (None, source_file_ids).
    async fn copy_region_from(
        region: &MitoRegionRef,
        region_metadata_loader: RegionMetadataLoader,
        source_region_id: RegionId,
        target_region_id: RegionId,
        parallelism: usize,
    ) -> Result<(Option<RegionEdit>, Vec<FileId>)> {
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
        let mut new_file_metas = vec![];
        let target_region_manifest = region.manifest_ctx.manifest().await;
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
        let mut narthex_files = Vec::new();
        for (file_id, file_meta) in &source_region_manifest.files {
            if target_region_manifest.files.contains_key(file_id) {
                continue;
            }
            if narthex_format {
                let (copied, objects) = prepare_narthex_copy(region, file_meta)?;
                narthex_files.push((file_meta.clone(), copied));
                file_descriptors.extend(objects);
            } else {
                let copied = remap_copied_file_meta(file_meta, target_region_id);
                file_descriptors.extend(file_descriptors_for_meta(&copied));
                new_file_metas.push(copied.into());
            }
        }
        let narthex_files: Vec<FileMeta> = futures::stream::iter(narthex_files)
            .map(|(source, mut copied)| async move {
                copied.copied_row_sequence =
                    source_row_sequence(region, source_region_id, source).await?;
                Ok::<_, crate::error::Error>(copied)
            })
            .buffered(parallelism)
            .try_collect()
            .await?;
        new_file_metas.extend(narthex_files.into_iter().map(Into::into));
        let mut copied_indexes = Vec::new();
        if narthex_format {
            for index in source_region_manifest.series_indexes.values() {
                if let Some(existing) = target_region_manifest.series_indexes.get(&index.file_id) {
                    ensure!(
                        existing.as_ref() == index.as_ref()
                            || existing.as_ref()
                                == &remap_copied_file_meta(index, target_region_id),
                        InvalidRequestSnafu {
                            region_id: target_region_id,
                            reason: "Copied series index disagrees with destination inventory",
                        }
                    );
                    continue;
                }
                let (copied, objects) = prepare_narthex_copy(region, index)?;
                copied_indexes.push(copied.into());
                file_descriptors.extend(objects);
            }
        }

        if new_file_metas.is_empty() && copied_indexes.is_empty() {
            return Ok((None, source_file_ids));
        }

        // Copied Narthex rows keep the source's sequences, so later writes must start above them,
        // including writes that arrive while the objects are copied.
        let committed_sequence = narthex_format.then(|| {
            source_region_manifest
                .flushed_sequence
                .max(source_region_manifest.committed_sequence.unwrap_or(0))
        });
        if let Some(sequence) = committed_sequence {
            region.version_control.update_last_sequence(sequence);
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
        let mut edit = RegionEdit {
            files_to_add: new_file_metas,
            series_indexes_to_add: copied_indexes,
            files_to_remove: vec![],
            timestamp_ms: Some(chrono::Utc::now().timestamp_millis()),
            compaction_time_window: None,
            flushed_entry_id: None,
            flushed_sequence: None,
            committed_sequence,
            ..Default::default()
        };
        info!(
            "Applying {:?} to region {target_region_id}, reason: CopyRegionFrom",
            edit
        );
        region.manifest_ctx.intern_edit_partition_exprs(&mut edit);
        let action_list = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone()));
        let version = region
            .manifest_ctx
            .update_committed(LeaderState::NORMAL, action_list)
            .await?;
        info!(
            "Successfully update manifest version to {version}, region: {target_region_id}, reason: CopyRegionFrom"
        );

        Ok((Some(edit), source_file_ids))
    }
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
    // The copy is a new creator object: the numbers in it were allocated by the source
    // region, so the target states no proof of its own.
    new_file_meta.row_sequence_provenance = None;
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

/// Returns the sequence that readers of the source region see for every row of `file`, if it
/// replaces the encoded ones. The copy must keep it to order row versions like the source.
async fn source_row_sequence(
    region: &MitoRegionRef,
    source_region_id: RegionId,
    file: FileMetaRef,
) -> Result<Option<NonZeroU64>> {
    if file.sequence.is_none() {
        return Ok(file.copied_row_sequence);
    }
    let layer = region.access_layer();
    let region_dir = layer.build_region_dir(file.region_id);
    let handle = FileHandle::new(file, region.file_purger.clone());
    let reader =
        SamplesReader::open_cached(layer.object_store().clone(), handle, &region_dir, None).await?;
    Ok(reader
        .sequence_override(source_region_id)
        .and_then(NonZeroU64::new))
}

/// Resolves byte-identical Narthex parts from the physical owner's inventory.
fn prepare_narthex_copy(
    region: &MitoRegionRef,
    source: &FileMeta,
) -> Result<(FileMeta, Vec<FileDescriptor>)> {
    use crate::series_index::columnar::invalid;

    let layer = region.access_layer();
    if !source.valid_inventory() {
        return Err(invalid("invalid Narthex copy source inventory"));
    }
    let source_objects = source
        .narthex_objects(&layer.build_region_dir(source.region_id))
        .ok_or_else(|| invalid("expected Narthex copy source"))?;
    let copied = remap_copied_file_meta(source, region.region_id);
    let targets = copied
        .narthex_objects(&layer.build_region_dir(region.region_id))
        .ok_or_else(|| invalid("missing Narthex copy target inventory"))?;
    let mut descriptors: Vec<_> = source_objects
        .into_iter()
        .zip(targets)
        .map(
            |((source, _), (target, size))| FileDescriptor::NarthexObject {
                source,
                target,
                size,
            },
        )
        .collect();
    if source.exists_index() {
        let path = |meta: &FileMeta| {
            crate::sst::location::index_file_path(
                layer.table_dir(),
                meta.index_id(),
                layer.path_type(),
            )
        };
        descriptors.push(FileDescriptor::NarthexObject {
            source: path(source),
            target: path(&copied),
            size: source.index_file_size(),
        });
    }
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
