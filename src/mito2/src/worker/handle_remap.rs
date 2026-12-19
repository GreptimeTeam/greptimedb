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
use futures::future::{join_all, try_join_all};
use partition::expr::PartitionExpr;
use serde::Serialize;
use snafu::{OptionExt, ResultExt, ensure};
use store_api::region_engine::SplitPhase;
use store_api::storage::RegionId;
use tokio::sync::mpsc;

use crate::error::{self, FetchManifestsSnafu, InvalidRequestSnafu, MissingManifestSnafu, Result};
use crate::manifest::action::{RegionManifest, RemapStagingBlob};
use crate::manifest::codec;
use crate::manifest::storage::manifest_dir;
use crate::manifest::storage::staging::{StagingBlobStorage, staging_blob_path};
use crate::manifest::storage::utils::CHUNK_SIZE;
use crate::region::{MitoRegionRef, RegionMetadataLoader, SplitRemap};
use crate::remap_manifest::{self, RemapManifest, StagingManifests};
use crate::request::RemapManifestsRequest;
use crate::sst::FormatType;
use crate::sst::location::region_dir_from_table_dir;
use crate::worker::RegionWorkerLoop;

fn split_targets(request: &RemapManifestsRequest) -> Option<[RegionId; 2]> {
    let source = request.region_id;
    if request.validate_only
        || request.input_regions != [source]
        || request.region_mapping.len() != 1
        || request.new_partition_exprs.len() != 2
    {
        return None;
    }
    let &[left, right] = request.region_mapping.get(&source)?.as_slice() else {
        return None;
    };
    let mut targets = [left, right];
    if left == right
        || targets.iter().any(|id| {
            *id == source
                || id.table_id() != source.table_id()
                || !request.new_partition_exprs.contains_key(id)
        })
    {
        return None;
    }
    targets.sort_unstable();
    Some(targets)
}

impl<S> RegionWorkerLoop<S> {
    pub(crate) fn handle_remap_manifests_request(&mut self, request: RemapManifestsRequest) {
        let region_id = request.region_id;
        let targets = request.split_phase.and_then(|_| split_targets(&request));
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

        if let Some(phase) = request.split_phase {
            let pass = self.regions.writable_region(region_id).and_then(|region| {
                let targets = targets.context(InvalidRequestSnafu {
                    region_id,
                    reason: "A private split requires two fresh targets in the source table",
                })?;
                // Only Base pauses compaction. A late Delta after rollback must
                // not cancel new compactions. Drain off the worker so it can
                // still process the compaction completion.
                let (guard, idle) = match phase {
                    SplitPhase::Base => {
                        let (tx, mut rx) = tokio::sync::oneshot::channel();
                        self.compaction_scheduler.pause_compaction(region_id, tx);
                        let pause = rx
                            .try_recv()
                            .map_err(|_| error::RegionBusySnafu { region_id }.build())??;
                        (Some(pause.guard), pause.idle)
                    }
                    SplitPhase::Delta => (None, None),
                };
                let pass = region.start_split_remap(targets, guard)?;
                Ok((region, pass, idle))
            });
            common_runtime::spawn_global(async move {
                let result = async {
                    let (region, pass, idle) = pass?;
                    if let Some(idle) = idle {
                        idle.await.context(error::RecvSnafu)??;
                    }
                    let remap = || {
                        remap_split(
                            &region,
                            &pass,
                            request.new_partition_exprs,
                            request.region_mapping,
                        )
                    };
                    match &pass {
                        SplitRemap::Prepare(_) => remap().await,
                        SplitRemap::Cutover { split, .. } => {
                            split.delta_paths.get_or_try_init(remap).await.cloned()
                        }
                    }
                }
                .await;
                let _ = sender.send(result);
            });
            return;
        }

        let region = match self.regions.staging_region(region_id) {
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

        let Some(staging_session) = region.staging_session() else {
            let _ = sender.send(error::RegionBusySnafu { region_id }.fail());
            return;
        };
        let region_metadata_loader = RegionMetadataLoader::new(
            self.config.clone(),
            self.object_store_manager.clone(),
            self.node_lease.is_enabled(),
            self.file_ref_manager.file_metadata_interner.clone(),
        );
        common_runtime::spawn_global(async move {
            let result = Self::fetch_and_remap_manifests(
                region,
                region_metadata_loader,
                staging_session,
                request.input_regions,
                request.new_partition_exprs,
                request.region_mapping,
                request.use_remap_staging_blob,
            )
            .await;

            let _ = sender.send(result);
        });
    }

    // Fetches manifests for input regions, remaps them according to the provided
    // mapping and partition expressions.
    //
    // Returns a map from each new region to its relative staging manifest path.
    async fn fetch_and_remap_manifests(
        region: MitoRegionRef,
        region_metadata_loader: RegionMetadataLoader,
        staging_session: u64,
        input_regions: Vec<RegionId>,
        new_partition_exprs: HashMap<RegionId, PartitionExpr>,
        region_mapping: HashMap<RegionId, Vec<RegionId>>,
        use_remap_staging_blob: bool,
    ) -> Result<HashMap<RegionId, String>> {
        let now = Instant::now();
        let local = if input_regions == [region.region_id]
            && region.manifest_ctx.has_valid_leader_lease()
        {
            local_remap_manifest(&region, staging_session, &new_partition_exprs).await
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
            region.staging_session() == Some(staging_session),
            error::RegionBusySnafu {
                region_id: region.region_id
            }
        );
        if let Some(version) = local_version {
            ensure!(
                region.manifest_ctx.has_valid_leader_lease()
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

/// Prepare never holds the manifest lock across encoding or upload: flushes
/// during this pass are precisely the files the cutover must import.
async fn remap_split(
    region: &MitoRegionRef,
    pass: &SplitRemap,
    expressions: HashMap<RegionId, PartitionExpr>,
    mapping: HashMap<RegionId, Vec<RegionId>>,
) -> Result<HashMap<RegionId, String>> {
    let start = Instant::now();
    let region_id = region.region_id;
    let ctx = &region.manifest_ctx;
    let (snapshot, baseline, prefix, barrier) = match pass {
        SplitRemap::Prepare(_) => {
            // Commits that observed the old gate have released this lock and registered
            // their checkpoint. Let its publication overlap the base transfer, not cutover.
            let manager = ctx.manifest_manager.read().await;
            let snapshot = manager
                .committed_manifest_if_certain()
                .context(error::RegionBusySnafu { region_id })?;
            (
                snapshot,
                None,
                SPLIT_BASE_PREFIX,
                Some(manager.checkpoint_barrier()),
            )
        }
        SplitRemap::Cutover {
            session, baseline, ..
        } => {
            // Neither target is the source, so local_remap_manifest requires a
            // RejectAllWrites directive. Never fall back to reloading the whole inventory.
            let snapshot = local_remap_manifest(region, *session, &expressions)
                .await
                .context(InvalidRequestSnafu {
                    region_id,
                    reason: "Split cutover requires a certain, write-fenced source manifest",
                })?;
            (snapshot, Some(baseline.clone()), SPLIT_DELTA_PREFIX, None)
        }
    };
    ensure!(
        snapshot.sst_format != FormatType::Narthex
            && snapshot.series_indexes.is_empty()
            && snapshot.pending_tails.is_empty(),
        InvalidRequestSnafu {
            region_id,
            reason: "Two-pass split requires a Parquet source without pending tails",
        }
    );
    let load = start.elapsed();
    let source = snapshot.clone();
    let (blobs, files) = common_runtime::spawn_blocking_compact(move || {
        let source = match baseline {
            Some(base) => Arc::new(remap_manifest::split_delta(&base, &source)?),
            None => source,
        };
        let mapper = RemapManifest::new(HashMap::from([(region_id, source)]), expressions, mapping);
        let (source, targets) = mapper.into_private_split_manifests()?;
        Ok::<_, error::Error>((source.encode_shared_files(targets)?, source.files.len()))
    })
    .await
    .context(error::JoinSnafu)??;
    let remap = start.elapsed() - load;
    let staging = Instant::now();
    // Each unpublished target owns its blobs. Rollback drops its directory even if
    // the source never enters staging; activation clears staging after a successful split.
    let destination = |target| {
        (
            staging_blob_storage(region, target),
            remap_manifest_key(&region_id, prefix),
        )
    };
    let result = upload_shared_manifests(blobs, destination).await;
    let stage = staging.elapsed();
    let validated: Result<_> = async {
        let paths = result?;
        if let Some(done) = barrier {
            done.await;
        }
        match pass {
            SplitRemap::Prepare(split) => region.finish_split_prepare(split, snapshot.clone())?,
            SplitRemap::Cutover { session, .. } => {
                let manager = ctx.manifest_manager.read().await;
                ensure!(
                    region.staging_session() == Some(*session)
                        && ctx.has_valid_leader_lease()
                        && manager
                            .committed_manifest_if_certain()
                            .is_some_and(|m| m.manifest_version == snapshot.manifest_version),
                    error::RegionBusySnafu { region_id }
                );
            }
        }
        Ok(paths)
    }
    .await;
    if validated.is_err() {
        // A timed-out upload can land after rollback has removed the target directory.
        // Clean only this pass's two keys, before allowing another delta attempt.
        let (SplitRemap::Prepare(split) | SplitRemap::Cutover { split, .. }) = pass;
        join_all(split.targets.map(|target| async move {
            let (storage, key) = destination(target);
            if let Err(e) = storage
                .object_store()
                .delete(&format!("{}{key}", storage.path()))
                .await
            {
                warn!(e; "Failed to clean up split blob, target: {target}, key: {key}");
            }
        }))
        .await;
    }
    let paths = validated?;
    info!(
        "Two-pass split remap, phase: {prefix}, region: {region_id}, version: {}, source_files: {}, staged_files: {files}, load: {load:?}, remap: {remap:?}, stage: {stage:?}, total: {:?}",
        snapshot.manifest_version,
        snapshot.files.len(),
        start.elapsed()
    );
    Ok(paths)
}

/// Reuses only the committed view. A lost commit response can leave storage
/// ahead of the installed manifest even though the region is now staging.
async fn local_remap_manifest(
    region: &MitoRegionRef,
    session: u64,
    targets: &HashMap<RegionId, PartitionExpr>,
) -> Option<Arc<RegionManifest>> {
    let info = region.manifest_ctx.staging_partition_info()?;
    let target = targets
        .get(&region.region_id)
        .map(|expr| expr.as_json_str())
        .transpose()
        .ok()?;
    if info.partition_expr() != target.as_deref() {
        return None;
    }

    let (snapshot, store) = {
        let manager = region.manifest_ctx.manifest_manager.read().await;
        (manager.committed_manifest_if_certain()?, manager.store())
    };
    if store
        .has_version_after(snapshot.manifest_version)
        .await
        .ok()?
        || !region.manifest_ctx.has_valid_leader_lease()
    {
        return None;
    }
    (region.staging_session() == Some(session)).then_some(snapshot)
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
                    stage_manifest(storage, id, remap_manifest_key(&id, ""), move || Ok(target))
                        .await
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
            upload_shared_manifests(blobs, |id| (storage, remap_manifest_key(&id, ""))).await
        }
    }
}

/// Each blob is a standalone manifest. Ordinary remaps stage them together
/// at the central region; private splits stage each one at its own target.
async fn upload_shared_manifests<B: std::borrow::Borrow<StagingBlobStorage>>(
    blobs: Vec<(RegionId, object_store::Buffer)>,
    destination: impl Fn(RegionId) -> (B, String),
) -> Result<HashMap<RegionId, String>> {
    let uploads = blobs.into_iter().map(|(region_id, blob)| {
        let (storage, key) = destination(region_id);
        async move {
            let mut writer = storage.borrow().writer(&key).await?;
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

/// Opens the staging directory of the region that owns the remap blob.
pub(crate) fn staging_blob_storage(region: &MitoRegionRef, owner: RegionId) -> StagingBlobStorage {
    let dir = region_dir_from_table_dir(region.table_dir(), owner, region.path_type());
    StagingBlobStorage::new(
        staging_blob_path(&manifest_dir(&dir)),
        region.access_layer().object_store().clone(),
    )
}

/// Ordinary full manifests are keyed by target; private passes by phase and source.
pub(crate) fn remap_manifest_key(region_id: &RegionId, prefix: &str) -> String {
    format!("{prefix}remap_manifest_{}", region_id.as_u64())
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
