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
use std::io::{self, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common_error::ext::BoxedError;
use common_meta::instruction::{SPLIT_BASE_PREFIX, SPLIT_DELTA_PREFIX};
use common_telemetry::{debug, info, warn};
use futures::future::{BoxFuture, join_all, try_join_all};
use partition::expr::PartitionExpr;
use serde::Serialize;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::region_engine::SplitPhase;
use store_api::storage::RegionId;
use tokio::sync::{RwLockReadGuard, mpsc, oneshot};
use uuid::Uuid;

use crate::error::{self, FetchManifestsSnafu, InvalidRequestSnafu, MissingManifestSnafu, Result};
use crate::manifest::action::{RegionManifest, RemapStagingBlob};
use crate::manifest::codec;
use crate::manifest::manager::RegionManifestManager;
use crate::manifest::storage::manifest_dir;
use crate::manifest::storage::staging::{StagingBlobStorage, staging_blob_path};
use crate::manifest::storage::utils::CHUNK_SIZE;
use crate::region::{MitoRegionRef, RegionAction, RegionMetadataLoader, SplitBase, SplitExport};
use crate::remap_manifest::{
    RemapManifest, StagingManifests, ensure_split_source, is_split_target_set, split_delta,
    split_targets,
};
use crate::request::RemapManifestsRequest;
use crate::sst::FormatType;
use crate::sst::location::region_dir_from_table_dir;
use crate::worker::RegionWorkerLoop;

/// A split export that the worker admitted, to run off the worker.
type SplitExportFuture = BoxFuture<'static, Result<HashMap<RegionId, String>>>;

/// Checks that a request splits its region into new regions only, which are the keys of the
/// partition expressions.
fn ensure_split_request(request: &RemapManifestsRequest) -> Result<()> {
    let source = request.region_id;
    let targets = request.region_mapping.get(&source);
    let targets = targets.map(Vec::as_slice).unwrap_or_default();
    // The directory of a region does not contain its group.
    let is_target = |id: &RegionId| {
        *id != source
            && id.table_id() == source.table_id()
            && id.region_group() == source.region_group()
    };
    let reason = if request.validate_only {
        "A split export has no validate-only mode".to_string()
    } else if request.input_regions != [source] {
        let inputs = &request.input_regions;
        format!("A split export reads only its source, got inputs: {inputs:?}")
    } else if !request.region_mapping.keys().eq([&source]) {
        let mapping = &request.region_mapping;
        format!("A split export maps only its source, got mapping: {mapping:?}")
    } else if !is_split_target_set(targets, &request.new_partition_exprs) {
        let exprs = request.new_partition_exprs.keys();
        format!(
            "A split export requires at least two distinct new regions with one partition \
             expression each, got regions: {targets:?}, expressions for: {exprs:?}"
        )
    } else if let Some(id) = targets.iter().find(|id| !is_target(id)) {
        format!("Region {id} is not a new region in the table and group of the split source")
    } else {
        return Ok(());
    };
    InvalidRequestSnafu {
        region_id: source,
        reason,
    }
    .fail()
}

impl<S> RegionWorkerLoop<S> {
    pub(crate) fn handle_remap_manifests_request(&mut self, request: RemapManifestsRequest) {
        if let Some(phase) = request.split_phase {
            self.handle_split_export(request, phase);
            return;
        }
        let region_id = request.region_id;
        let sender = request.sender;
        if request.validate_only {
            // The pre-publication check of the repartition procedure: nothing is staged yet, so
            // this reads the region's ordinary manifest and reports whether it holds a file it
            // did not create itself. It writes nothing and returns no manifest paths.
            let Some(region) = self.regions.get_region(region_id) else {
                let _ = sender.send(error::RegionNotFoundSnafu { region_id }.fail());
                return;
            };
            common_runtime::spawn_global(async move {
                let manifest = region.manifest_ctx.manifest().await;
                let result =
                    crate::remap_manifest::ensure_region_owns_its_files(region_id, &manifest)
                        .map(|()| HashMap::new());
                let _ = sender.send(result);
            });
            return;
        }

        let region = match self.get_region_for_action(region_id, RegionAction::Remap) {
            Ok(region) => region,
            Err(e) => {
                let _ = sender.send(Err(e));
                return;
            }
        };

        let same_table = request
            .input_regions
            .iter()
            .map(|r| r.table_id())
            .all(|t| t == region_id.table_id());

        if !same_table {
            let _ = sender.send(
                InvalidRequestSnafu {
                    region_id,
                    reason: "Input regions must be from the same table",
                }
                .fail(),
            );
            return;
        }

        let Some(staging_session_id) = region.state_control().staging_session_id_for_remap() else {
            let _ = sender.send(error::RegionBusySnafu { region_id }.fail());
            return;
        };
        let region_metadata_loader = self.region_metadata_loader();
        common_runtime::spawn_global(async move {
            let result = Self::fetch_and_remap_manifests(
                region,
                region_metadata_loader,
                staging_session_id,
                request.input_regions,
                request.new_partition_exprs,
                request.region_mapping,
                request.use_remap_staging_blob,
            )
            .await;

            let _ = sender.send(result);
        });
    }

    fn handle_split_export(&mut self, request: RemapManifestsRequest, phase: SplitPhase) {
        // A base would cancel a compaction or replace another export for a caller that is gone.
        if request.sender.is_closed() {
            return;
        }
        let checked = ensure_split_request(&request);
        let RemapManifestsRequest {
            sender,
            region_id,
            new_partition_exprs: targets,
            ..
        } = request;
        let export = checked.and_then(|()| match phase {
            SplitPhase::Base => self.start_split_base(region_id, targets),
            SplitPhase::Delta => self.start_split_delta(region_id, &targets),
        });
        match export {
            Ok(export) => {
                common_runtime::spawn_global(async move {
                    let _ = sender.send(export.await);
                });
            }
            Err(e) => {
                let _ = sender.send(Err(e));
            }
        }
    }

    fn start_split_base(
        &mut self,
        region_id: RegionId,
        targets: HashMap<RegionId, PartitionExpr>,
    ) -> Result<SplitExportFuture> {
        let region = self.get_region_for_action(region_id, RegionAction::SplitBase)?;
        ensure!(
            region.version().options.sst_format != Some(FormatType::Narthex),
            InvalidRequestSnafu {
                region_id,
                reason: "A split export does not support Narthex regions",
            }
        );
        let pause = self.compaction_scheduler.pause_region(region_id)?;
        let export = match region
            .state_control()
            .begin_split_export(targets, pause.guard)?
        {
            SplitBase::Started(export) => export,
            SplitBase::Exported(paths) => return Ok(Box::pin(async move { Ok(paths) })),
        };
        // A refused request leaves the running compaction alone.
        self.compaction_scheduler.cancel_for_pause(region_id);
        let loader = self.region_metadata_loader();
        Ok(Box::pin(async move {
            let result = export_split_base(&region, &export, pause.idle, &loader).await;
            if result.is_err() {
                region.state_control().abandon_split_export(&export);
            }
            result
        }))
    }

    fn start_split_delta(
        &mut self,
        region_id: RegionId,
        targets: &HashMap<RegionId, PartitionExpr>,
    ) -> Result<SplitExportFuture> {
        let region = self.get_region_for_action(region_id, RegionAction::SplitDelta)?;
        let (export, base) = region.state_control().split_export_for_delta(targets)?;
        // Like a base, a delta that still runs answers no other request.
        let delta = export.delta_paths.clone().try_lock_owned();
        let mut delta = delta.ok().context(error::RegionBusySnafu { region_id })?;
        if let Some(paths) = delta.clone() {
            return Ok(Box::pin(async move { Ok(paths) }));
        }
        let loader = self.region_metadata_loader();
        Ok(Box::pin(async move {
            let paths = export_split_delta(&region, &export, base, &loader).await?;
            *delta = Some(paths.clone());
            Ok(paths)
        }))
    }

    fn region_metadata_loader(&self) -> RegionMetadataLoader {
        RegionMetadataLoader::new(
            self.config.clone(),
            self.object_store_manager.clone(),
            self.node_lease.is_enabled(),
            self.file_ref_manager.file_metadata_interner.clone(),
        )
    }

    // Fetches manifests for input regions, remaps them according to the provided
    // mapping and partition expressions.
    //
    // Returns a map from each new region to its relative staging manifest path.
    async fn fetch_and_remap_manifests(
        region: MitoRegionRef,
        region_metadata_loader: RegionMetadataLoader,
        staging_session_id: u64,
        input_regions: Vec<RegionId>,
        new_partition_exprs: HashMap<RegionId, PartitionExpr>,
        region_mapping: HashMap<RegionId, Vec<RegionId>>,
        use_remap_staging_blob: bool,
    ) -> Result<HashMap<RegionId, String>> {
        let now = Instant::now();
        let local = if input_regions == [region.region_id]
            && region.state_control().has_valid_leader_lease()
        {
            local_remap_manifest(&region, staging_session_id, &new_partition_exprs).await
        } else {
            None
        };
        let local_version = local.as_ref().map(|manifest| manifest.manifest_version);
        let manifests = if let Some(manifest) = local {
            HashMap::from([(region.region_id, manifest)])
        } else {
            let options = &region.version().options;
            let loader = &region_metadata_loader;
            let tasks = input_regions.iter().map(|&region_id| {
                let dir =
                    region_dir_from_table_dir(region.table_dir(), region_id, region.path_type());
                async move { loader.load_manifest(&dir, options).await }
            });
            try_join_all(tasks)
                .await
                .map_err(BoxedError::new)
                .context(FetchManifestsSnafu)?
                .into_iter()
                .zip(input_regions)
                .map(|(manifest, region_id)| {
                    let manifest = manifest.context(MissingManifestSnafu { region_id })?;
                    Ok((region_id, manifest))
                })
                .collect::<Result<_>>()?
        };
        let load = now.elapsed();
        let mapper = RemapManifest::new(manifests, new_partition_exprs, region_mapping);
        let remap_result =
            common_runtime::spawn_blocking_compact(move || mapper.into_staging_manifests())
                .await
                .context(error::JoinSnafu)??;

        // Cleanup and retries take the same lock. No upload may outlive the guard.
        let waiting = Instant::now();
        let manifest_manager = region.manifest_ctx.manifest_manager.write().await;
        let lock_wait = waiting.elapsed();
        // Staging may have ended while the mapper was building the targets.
        ensure!(
            region.state_control().staging_session_id_for_remap() == Some(staging_session_id),
            error::RegionBusySnafu {
                region_id: region.region_id
            }
        );
        if let Some(version) = local_version {
            ensure!(
                region.state_control().has_valid_leader_lease()
                    && manifest_manager
                        .committed_manifest_if_certain()
                        .is_some_and(|m| m.manifest_version == version),
                error::RegionBusySnafu {
                    region_id: region.region_id
                }
            );
        }
        let storage = manifest_manager.store();
        let paths = stage_manifests(
            storage.staging_storage().blob_storage(),
            remap_result,
            use_remap_staging_blob,
        )
        .await?;
        info!(
            "Remapped manifests, region: {}, targets: {}, load: {load:?}, lock_wait: {lock_wait:?}, total: {:?}",
            region.region_id,
            paths.len(),
            now.elapsed()
        );
        Ok(paths)
    }
}

/// Stages every file of the source while it keeps serving writes and flushes.
async fn export_split_base(
    region: &MitoRegionRef,
    export: &Arc<SplitExport>,
    idle: Option<oneshot::Receiver<Result<()>>>,
    loader: &RegionMetadataLoader,
) -> Result<HashMap<RegionId, String>> {
    if let Some(idle) = idle {
        info!(
            "Split base of region {} waits for a running compaction",
            region.region_id
        );
        idle.await.context(error::RecvSnafu)??;
    }
    // An update that did not see the pause holds this lock until it registered its checkpoint, so
    // the barrier covers that one. Later updates start none.
    let manager = region.manifest_ctx.manifest_manager.read().await;
    let checkpoint = region
        .state_control()
        .split_checkpoint_barrier(export, &manager)?;
    drop(manager);
    checkpoint.await;
    // Another base may have replaced this one during the waits.
    region
        .state_control()
        .ensure_can_finish_split_base(export)?;

    let base = split_source_manifest(region, loader).await?;
    let paths = stage_split(region, export, base.clone(), None).await?;
    if let Err(e) = region
        .state_control()
        .finish_split_base(export, base, paths.clone())
    {
        remove_split_blobs(region, &paths).await;
        return Err(e);
    }
    Ok(paths)
}

/// Stages the files that the source added after `base`. The source already rejects writes.
async fn export_split_delta(
    region: &MitoRegionRef,
    export: &Arc<SplitExport>,
    base: Arc<RegionManifest>,
    loader: &RegionMetadataLoader,
) -> Result<HashMap<RegionId, String>> {
    let installed_version = region.manifest_ctx.manifest().await.manifest_version;
    let source = split_source_manifest(region, loader).await?;
    let paths = stage_split(region, export, source, Some(base)).await?;
    let manifest = region.manifest_ctx.manifest().await;
    if !region.state_control().can_finish_split_delta(export)
        || manifest.manifest_version != installed_version
    {
        remove_split_blobs(region, &paths).await;
        return error::RegionBusySnafu {
            region_id: region.region_id,
        }
        .fail();
    }
    Ok(paths)
}

/// Returns the manifest to export, which lists every file that the source serves.
///
/// An update whose save failed can still be in storage, but the source keeps the data of that
/// update: a failed flush keeps its memtables, for example, and writes their rows to another file.
/// A manifest read from storage could then list these rows twice, so the installed one is used. The
/// callers check the lease after they staged it.
async fn split_source_manifest(
    region: &MitoRegionRef,
    loader: &RegionMetadataLoader,
) -> Result<Arc<RegionManifest>> {
    let manager = region.manifest_ctx.manifest_manager.read().await;
    if let Some(manifest) = manager.manifest_if_uncertain() {
        return Ok(manifest);
    }
    if let Some(manifest) = current_manifest(region, manager).await {
        return Ok(manifest);
    }
    let region_id = region.region_id;
    let dir = region.access_layer().build_region_dir(region_id);
    let options = region.version().options.clone();
    let stored = loader.load_manifest(&dir, &options).await;
    // A flush can fail while the manifest loads.
    let manager = region.manifest_ctx.manifest_manager.read().await;
    if let Some(manifest) = manager.manifest_if_uncertain() {
        return Ok(manifest);
    }
    stored?.context(MissingManifestSnafu { region_id })
}

/// Stages one manifest per target of `export` with the files of `source`, or only those added after
/// `base`.
///
/// Each manifest goes to the staging directory of its target, which a rollback drops with the
/// target. Its name is unique, so an upload that an earlier attempt left in flight, for example
/// before the source was reopened, cannot replace a manifest that this one returns.
async fn stage_split(
    region: &MitoRegionRef,
    export: &Arc<SplitExport>,
    source: Arc<RegionManifest>,
    base: Option<Arc<RegionManifest>>,
) -> Result<HashMap<RegionId, String>> {
    let start = Instant::now();
    let region_id = region.region_id;
    ensure_split_source(&source)?;
    let version = source.manifest_version;
    let prefix = match base {
        Some(_) => SPLIT_DELTA_PREFIX,
        None => SPLIT_BASE_PREFIX,
    };
    let encoded = export.clone();
    let (blobs, num_files) = common_runtime::spawn_blocking_compact(move || {
        let delta = base.map(|base| split_delta(&base, &source)).transpose()?;
        let source = delta.as_ref().unwrap_or(&source);
        let targets = split_targets(source, &encoded.targets)?;
        Ok::<_, error::Error>((source.encode_shared_files(targets)?, source.files.len()))
    })
    .await
    .context(error::JoinSnafu)??;
    let remap = start.elapsed();

    let key = format!("{prefix}{}", Uuid::new_v4());
    let uploaded =
        upload_shared_manifests(blobs, |id| (staging_blob_storage(region, id), key.clone())).await;
    let paths = match uploaded {
        Ok(paths) => paths,
        Err(e) => {
            // A failed upload can still have reached storage.
            let paths = export.targets.keys().map(|id| (*id, key.clone())).collect();
            remove_split_blobs(region, &paths).await;
            return Err(e);
        }
    };
    info!(
        "Staged split manifests, region: {region_id}, key: {key}, version: {version}, targets: {}, files: {num_files}, remap: {remap:?}, total: {:?}",
        paths.len(),
        start.elapsed()
    );
    Ok(paths)
}

async fn remove_split_blobs(region: &MitoRegionRef, paths: &HashMap<RegionId, String>) {
    join_all(paths.iter().map(|(&target, key)| async move {
        let storage = staging_blob_storage(region, target);
        let path = format!("{}{key}", storage.path());
        if let Err(e) = storage.object_store().delete(&path).await {
            warn!(e; "Failed to remove split manifest {path}");
        }
    }))
    .await;
}

/// Returns the installed manifest if storage holds no newer one. A lost commit response can leave
/// storage ahead of it even though the region is now staging.
async fn current_manifest(
    region: &MitoRegionRef,
    manager: RwLockReadGuard<'_, RegionManifestManager>,
) -> Option<Arc<RegionManifest>> {
    let snapshot = manager.committed_manifest_if_certain()?;
    let store = manager.store();
    drop(manager);
    let is_behind = store
        .has_version_after(snapshot.manifest_version)
        .await
        .ok()?;
    (!is_behind && region.state_control().has_valid_leader_lease()).then_some(snapshot)
}

async fn local_remap_manifest(
    region: &MitoRegionRef,
    staging_session_id: u64,
    targets: &HashMap<RegionId, PartitionExpr>,
) -> Option<Arc<RegionManifest>> {
    let info = region.state_control().staging_partition_info()?;
    let target = targets
        .get(&region.region_id)
        .map(|expr| expr.as_json_str())
        .transpose()
        .ok()?;
    if info.partition_expr() != target.as_deref() {
        return None;
    }

    let manager = region.manifest_ctx.manifest_manager.read().await;
    let snapshot = current_manifest(region, manager).await?;
    (region.state_control().staging_session_id_for_remap() == Some(staging_session_id))
        .then_some(snapshot)
}

/// Wait for every upload even on error so a retry cannot overlap an unfinished write.
async fn run_remap_targets<V>(
    uploads: impl IntoIterator<Item = impl Future<Output = Result<(RegionId, V)>>>,
) -> Result<HashMap<RegionId, V>> {
    join_all(uploads).await.into_iter().collect()
}

async fn stage_manifests(
    storage: &StagingBlobStorage,
    manifests: StagingManifests,
    use_remap_staging_blob: bool,
) -> Result<HashMap<RegionId, String>> {
    match manifests {
        StagingManifests::PerTargetFiles(targets) => {
            let uploads = targets.into_iter().map(|(id, target)| async move {
                if use_remap_staging_blob {
                    stage_manifest(storage, id, RemapStagingBlob::blob_key(id), move || {
                        RemapStagingBlob::from_target(target)
                    })
                    .await
                } else {
                    stage_manifest(storage, id, legacy_manifest_key(&id), move || Ok(target)).await
                }
            });
            run_remap_targets(uploads).await
        }
        StagingManifests::SharedFiles {
            source_manifest,
            target_manifests,
        } if use_remap_staging_blob => {
            let id = source_manifest.metadata.region_id;
            let key = RemapStagingBlob::blob_key(id);
            let paths = target_manifests
                .keys()
                .map(|id| (*id, key.clone()))
                .collect();
            stage_manifest(storage, id, key, move || {
                RemapStagingBlob::from_split(&source_manifest, &target_manifests)
            })
            .await?;
            Ok(paths)
        }
        StagingManifests::SharedFiles {
            source_manifest,
            target_manifests,
        } => {
            // A retry must not encode another copy of the files while waiting for the lock.
            let blobs = common_runtime::spawn_blocking_compact(move || {
                source_manifest.encode_shared_files(target_manifests)
            })
            .await
            .context(error::JoinSnafu)??;
            upload_shared_manifests(blobs, |id| (storage.clone(), legacy_manifest_key(&id))).await
        }
    }
}

/// Writes the manifest of each target to the storage and key that `destination` returns for it.
async fn upload_shared_manifests(
    blobs: Vec<(RegionId, object_store::Buffer)>,
    destination: impl Fn(RegionId) -> (StagingBlobStorage, String),
) -> Result<HashMap<RegionId, String>> {
    let uploads = blobs.into_iter().map(|(region_id, blob)| {
        let (storage, key) = destination(region_id);
        async move {
            let mut writer = storage.writer(&key).await?;
            let result = async {
                writer.write(blob).await.context(error::OpenDalSnafu)?;
                writer.close().await.context(error::OpenDalSnafu)?;
                Ok((region_id, key))
            }
            .await;
            if result.is_err()
                && let Err(e) = writer.abort().await
            {
                warn!(e; "Failed to abort staging upload, target: {region_id}");
            }
            result
        }
    });
    run_remap_targets(uploads).await
}

// Materialize file lists on the encoder thread, not the async worker.
async fn stage_manifest<T: Serialize>(
    storage: &StagingBlobStorage,
    region_id: RegionId,
    key: String,
    prepare: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<(RegionId, String)> {
    let (encode, upload) = if storage.object_store().info().capability().write_can_multi() {
        stream_manifest(storage, &key, region_id, prepare).await?
    } else {
        let (bytes, encode) = common_runtime::spawn_blocking_compact(move || {
            let start = Instant::now();
            let bytes =
                codec::encode(&prepare()?).context(error::SerializeManifestSnafu { region_id })?;
            Ok::<_, error::Error>((bytes, start.elapsed()))
        })
        .await
        .context(error::JoinSnafu)??;
        let start = Instant::now();
        storage.put(&key, bytes).await?;
        (encode, start.elapsed())
    };
    debug!("Staged manifest, target: {region_id}, encode: {encode:?}, upload: {upload:?}");
    Ok((region_id, key))
}

async fn stream_manifest<T: Serialize>(
    storage: &StagingBlobStorage,
    key: &str,
    region_id: RegionId,
    prepare: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<(Duration, Duration)> {
    let start = Instant::now();
    let writer = storage.writer(key).await?;
    let upload = start.elapsed();
    let (sender, chunks) = mpsc::channel(1);
    // Backpressure can park the encoder, so keep it off the compaction pool.
    let encoder = common_runtime::spawn_blocking_global(move || {
        let mut output = ManifestChunkWriter::<CHUNK_SIZE> {
            sender,
            buffer: Vec::new(),
            send_elapsed: Duration::ZERO,
        };
        let start = Instant::now();
        codec::encode_to(&mut output, &prepare()?)
            .and_then(|()| output.flush().map_err(serde_json::Error::io))
            .context(error::SerializeManifestSnafu { region_id })?;
        Ok::<_, error::Error>(start.elapsed() - output.send_elapsed)
    });

    upload_manifest_chunks(region_id, writer, upload, chunks, encoder).await
}

async fn upload_manifest_chunks(
    region_id: RegionId,
    mut writer: object_store::Writer,
    mut upload: Duration,
    mut chunks: mpsc::Receiver<Vec<u8>>,
    encoder: common_runtime::JoinHandle<Result<Duration>>,
) -> Result<(Duration, Duration)> {
    let result = async {
        while let Some(bytes) = chunks.recv().await {
            let start = Instant::now();
            writer.write(bytes).await.context(error::OpenDalSnafu)?;
            upload += start.elapsed();
        }
        Ok::<_, error::Error>(())
    }
    .await;
    // Unblock a producer waiting on a full channel after an upload failure. A
    // closed channel alone is not success: never close a writer on truncated JSON.
    drop(chunks);
    let encoded = encoder.await.context(error::JoinSnafu);
    let result = async {
        result?;
        let encode = encoded??;
        let start = Instant::now();
        writer.close().await.context(error::OpenDalSnafu)?;
        Ok((encode, upload + start.elapsed()))
    }
    .await;
    if result.is_err()
        && let Err(e) = writer.abort().await
    {
        warn!(e; "Failed to abort staging upload, target: {region_id}");
    }
    result
}

/// Splits serde's synchronous writes at chunk boundaries, including inside a JSON string.
struct ManifestChunkWriter<const SIZE: usize> {
    sender: mpsc::Sender<Vec<u8>>,
    buffer: Vec<u8>,
    send_elapsed: Duration,
}

impl<const SIZE: usize> Write for ManifestChunkWriter<SIZE> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let len = bytes.len().min(SIZE - self.buffer.len());
        self.buffer.extend_from_slice(&bytes[..len]);
        if self.buffer.len() == SIZE {
            self.flush()?;
        }
        Ok(len)
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.buffer.is_empty() {
            let start = Instant::now();
            self.sender
                .blocking_send(std::mem::take(&mut self.buffer))
                .map_err(|_| io::ErrorKind::BrokenPipe)?;
            self.send_elapsed += start.elapsed();
        }
        Ok(())
    }
}

/// Returns the staging blob storage of `region_id`, a region in the same table as `region`.
fn staging_blob_storage(region: &MitoRegionRef, region_id: RegionId) -> StagingBlobStorage {
    let dir = region.access_layer().build_region_dir(region_id);
    StagingBlobStorage::new(
        staging_blob_path(&manifest_dir(&dir)),
        region.access_layer().object_store().clone(),
    )
}

fn legacy_manifest_key(region_id: &RegionId) -> String {
    format!("remap_manifest_{}", region_id.as_u64())
}

#[cfg(test)]
mod tests {
    use object_store::layers::mock::{
        Buffer, Error as MockError, ErrorKind, Metadata, MockLayerBuilder, Result as MockResult,
        Write as MockWrite,
    };
    use object_store::{ObjectStore, services::Memory};
    use tokio::sync::Notify;

    use super::*;

    #[tokio::test]
    async fn test_remap_failure_drains_concurrent_uploads() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let release = &Notify::new();
        let started = &AtomicUsize::new(0);
        let finished = &AtomicUsize::new(0);
        let uploads = (0..8).map(|i| async move {
            started.fetch_add(1, Ordering::Relaxed);
            release.notified().await;
            if i == 0 {
                return error::NoOldManifestsSnafu.fail();
            }
            finished.fetch_add(1, Ordering::Relaxed);
            Ok((RegionId::new(1, i), ()))
        });
        let mut remap = std::pin::pin!(run_remap_targets(uploads));
        assert!(futures::poll!(&mut remap).is_pending());
        assert_eq!(started.load(Ordering::Relaxed), 8);
        release.notify_waiters();
        assert!(matches!(
            remap.await,
            Err(error::Error::NoOldManifests { .. })
        ));
        assert_eq!(finished.load(Ordering::Relaxed), 7);
    }

    struct FailWhenFullWriter(Arc<Notify>);

    impl MockWrite for FailWhenFullWriter {
        async fn write(&mut self, _: Buffer) -> MockResult<()> {
            self.0.notified().await;
            Err(MockError::new(ErrorKind::Unexpected, "write failed"))
        }

        async fn close(&mut self) -> MockResult<Metadata> {
            panic!("published incomplete JSON")
        }

        async fn abort(&mut self) -> MockResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_remap_manifest_failed_write_unblocks_encoder() {
        let full = Arc::new(Notify::new());
        let ready = full.clone();
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |_, _, _| {
                Box::new(FailWhenFullWriter(ready.clone()))
            }))
            .build()
            .unwrap();
        let store = ObjectStore::new(Memory::default()).unwrap().layer(layer);
        let writer = store.writer("failed").await.unwrap();
        let (sender, chunks) = mpsc::channel(1);
        let (finished, mut done) = tokio::sync::oneshot::channel();
        let encoder = common_runtime::spawn_blocking_global(move || {
            sender.blocking_send(vec![1]).unwrap();
            sender.blocking_send(vec![2]).unwrap();
            // The writer holds the first chunk, the queue the second. Only dropping
            // the receiver on failure can unblock the third send.
            full.notify_one();
            finished
                .send(sender.blocking_send(vec![3]).is_err())
                .unwrap();
            Ok(Duration::ZERO)
        });
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            upload_manifest_chunks(RegionId::new(1, 1), writer, Duration::ZERO, chunks, encoder),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(error::Error::OpenDal { .. })));
        assert!(done.try_recv().unwrap());
    }

    #[test]
    fn test_remap_manifest_chunks_split_inside_json_string() {
        let (sender, mut chunks) = mpsc::channel(8);
        let mut output = ManifestChunkWriter::<5> {
            sender,
            buffer: Vec::new(),
            send_elapsed: Duration::ZERO,
        };
        let value = "abc日本語\n\"def";
        serde_json::to_writer(&mut output, value).unwrap();
        output.flush().unwrap();
        drop(output);

        let mut bytes = Vec::new();
        while let Some(chunk) = chunks.blocking_recv() {
            assert!(chunk.len() <= 5);
            bytes.extend_from_slice(&chunk);
        }
        assert_eq!(bytes, serde_json::to_vec(value).unwrap());
    }
}
