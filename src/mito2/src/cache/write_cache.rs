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

//! A write-through cache for remote object stores.

use std::sync::Arc;
use std::time::{Duration, Instant};

use common_base::readable_size::ReadableSize;
use common_telemetry::{debug, info};
use object_store::ObjectStore;
use snafu::{IntoError, ResultExt};
use store_api::storage::RegionId;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio_util::sync::CancellationToken;

use crate::access_layer::{
    EncodedSstIndexBuildParams, FilePathProvider, Metrics, OperationType, RegionFilePathFactory,
    SstInfoArray, SstWriteRequest, TempFileCleaner, WriteCachePathProvider, new_fs_cache_store,
};
use crate::cache::file_cache::{FileCache, FileCacheRef, FileType, IndexKey, IndexValue};
use crate::cache::manifest_cache::ManifestCache;
use crate::cache::preload::{ByteBucket, EditPreloadScheduler, WarmupScheduler};
use crate::error::{self, Result};
use crate::metrics::UPLOAD_BYTES_TOTAL;
use crate::region::opener::RegionLoadCacheTask;
use crate::sst::file::RegionFileId;
use crate::sst::index::intermediate::IntermediateManager;
use crate::sst::index::puffin_manager::{PuffinManagerFactory, SstPuffinManager};
use crate::sst::index::registry::IndexRegistry;
use crate::sst::index::{IndexerBuilderImpl, build_index_from_parquet_bytes};
use crate::sst::parquet::writer::{ParquetWriter, SstWriteContext};
use crate::sst::parquet::{SstInfo, WriteOptions};
use crate::sst::upload::{self, UploadError};
use crate::sst::{DEFAULT_WRITE_BUFFER_SIZE, DEFAULT_WRITE_CONCURRENCY};

/// Wraps the remote object store used by write cache uploads.
pub trait WriteCacheUploadStoreWrapper: Send + Sync {
    /// Wraps an object store before uploading a cached file.
    ///
    /// `op_type` identifies the origin of the upload so implementations can
    /// apply different policies per operation, e.g. throttling compaction
    /// uploads but not flush uploads. Index rebuild uploads are reported as
    /// [`OperationType::Compact`].
    fn wrap(&self, store: ObjectStore, op_type: OperationType) -> ObjectStore;
}

pub type WriteCacheUploadStoreWrapperRef = Arc<dyn WriteCacheUploadStoreWrapper>;

/// A cache for uploading files to remote object stores.
///
/// It keeps files in local disk and then sends files to object stores.
pub struct WriteCache {
    /// Local file cache.
    file_cache: FileCacheRef,
    /// Puffin manager factory for index.
    puffin_manager_factory: PuffinManagerFactory,
    /// Intermediate manager for index.
    intermediate_manager: IntermediateManager,
    /// Sender for region load cache tasks.
    task_sender: UnboundedSender<RegionLoadCacheTask>,
    /// Optional cache for manifest files.
    manifest_cache: Option<ManifestCache>,
    /// Optional wrapper for remote stores used by uploads.
    upload_store_wrapper: Option<WriteCacheUploadStoreWrapperRef>,
    /// Manual jobs share one ordering and capacity check at a time per node.
    pub(crate) warmup_scheduler: WarmupScheduler,
    /// Shared by manual warmup and edit preloads, even when edit workers are disabled.
    pub(super) preload_bandwidth: Option<Arc<ByteBucket>>,
    /// Schedules the preloads of files added by edits. `None` disables them.
    edit_preload: Option<EditPreloadScheduler>,
}

pub type WriteCacheRef = Arc<WriteCache>;

impl WriteCache {
    /// Returns the edit preload scheduler when edit preloads are enabled.
    pub(crate) fn edit_preload_scheduler(&self) -> Option<&EditPreloadScheduler> {
        self.edit_preload.as_ref()
    }

    /// Stops the preload workers, drops queued preloads and waits for in-flight downloads
    /// to observe cancellation.
    pub(crate) async fn stop_preloads(&self) {
        self.warmup_scheduler.stop_and_wait().await;
        if let Some(scheduler) = &self.edit_preload {
            scheduler.stop_and_wait().await;
        }
    }

    /// Replaces the edit preload scheduler. A zero concurrency disables edit preloads.
    pub(crate) fn with_edit_preload(
        mut self,
        concurrency: usize,
        max_bandwidth: ReadableSize,
    ) -> Self {
        if let Some(scheduler) = self.edit_preload.take() {
            scheduler.stop();
        }
        self.preload_bandwidth = ByteBucket::new(max_bandwidth).map(Arc::new);
        self.edit_preload = EditPreloadScheduler::new(
            concurrency,
            self.preload_bandwidth.clone(),
            self.file_cache.clone(),
        );
        self
    }

    /// Create the cache with a `local_store` to cache files and a
    /// `object_store_manager` for all object stores.
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        local_store: ObjectStore,
        cache_capacity: ReadableSize,
        ttl: Option<Duration>,
        index_cache_percent: Option<u8>,
        enable_background_worker: bool,
        puffin_manager_factory: PuffinManagerFactory,
        intermediate_manager: IntermediateManager,
        manifest_cache: Option<ManifestCache>,
    ) -> Result<Self> {
        let (task_sender, task_receiver) = unbounded_channel();

        let file_cache = Arc::new(FileCache::new(
            local_store,
            cache_capacity,
            ttl,
            index_cache_percent,
            enable_background_worker,
        ));
        file_cache.recover(false, Some(task_receiver)).await;

        Ok(Self {
            file_cache,
            puffin_manager_factory,
            intermediate_manager,
            task_sender,
            manifest_cache,
            upload_store_wrapper: None,
            warmup_scheduler: WarmupScheduler::new(),
            preload_bandwidth: None,
            edit_preload: None,
        })
    }

    /// Creates a write cache based on local fs.
    #[allow(clippy::too_many_arguments)]
    pub async fn new_fs(
        cache_dir: &str,
        cache_capacity: ReadableSize,
        ttl: Option<Duration>,
        index_cache_percent: Option<u8>,
        enable_background_worker: bool,
        puffin_manager_factory: PuffinManagerFactory,
        intermediate_manager: IntermediateManager,
        manifest_cache_capacity: ReadableSize,
    ) -> Result<Self> {
        info!("Init write cache on {cache_dir}, capacity: {cache_capacity}");

        let local_store = new_fs_cache_store(cache_dir).await?;

        // Create manifest cache if capacity is non-zero
        let manifest_cache = if manifest_cache_capacity.as_bytes() > 0 {
            Some(ManifestCache::new(local_store.clone(), manifest_cache_capacity, ttl, false).await)
        } else {
            None
        };

        Self::new(
            local_store,
            cache_capacity,
            ttl,
            index_cache_percent,
            enable_background_worker,
            puffin_manager_factory,
            intermediate_manager,
            manifest_cache,
        )
        .await
    }

    /// Returns the file cache of the write cache.
    pub(crate) fn file_cache(&self) -> FileCacheRef {
        self.file_cache.clone()
    }

    /// Returns the manifest cache if available.
    pub(crate) fn manifest_cache(&self) -> Option<ManifestCache> {
        self.manifest_cache.clone()
    }

    /// Sets the wrapper for remote stores used by uploads.
    pub(crate) fn with_upload_store_wrapper(
        mut self,
        upload_store_wrapper: Option<WriteCacheUploadStoreWrapperRef>,
    ) -> Self {
        self.upload_store_wrapper = upload_store_wrapper;
        self
    }

    /// Build the puffin manager
    pub(crate) fn build_puffin_manager(&self) -> SstPuffinManager {
        let store = self.file_cache.local_store();
        let path_provider = WriteCachePathProvider::new(self.file_cache.clone());
        self.puffin_manager_factory.build(store, path_provider)
    }

    /// Put encoded SST data to the cache and upload to the remote object store.
    ///
    /// Builds the SST's indexes from `data` when `index_build_params` is set and uploads them
    /// with the SST.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn put_and_upload_sst(
        &self,
        data: &bytes::Bytes,
        region_id: RegionId,
        sst_info: &mut SstInfo,
        upload_request: SstUploadRequest,
        write_buffer_size: ReadableSize,
        index_build_params: Option<EncodedSstIndexBuildParams>,
        preserve_existing: bool,
        metrics: &mut Metrics,
        #[cfg(feature = "enterprise")] bypass: Option<&crate::cache::remote_write::RemoteSstBypass>,
    ) -> Result<()> {
        let file_id = sst_info.file_id;
        let region_file_id = RegionFileId::new(region_id, file_id);

        // Create index key for the SST file
        let parquet_key = IndexKey::new(region_id, file_id, FileType::Parquet);

        // Write to cache first
        let cache_start = Instant::now();
        let cache_path = self.file_cache.cache_file_path(parquet_key);
        let store = self.file_cache.local_store();
        let cleaner = TempFileCleaner::new(region_id, store.clone());
        let write_res = store
            .write_with(&cache_path, data.clone())
            .chunk(write_buffer_size.as_bytes() as usize)
            .await
            .context(crate::error::OpenDalSnafu);
        if let Err(e) = write_res {
            cleaner.clean_by_file_id(file_id).await;
            return Err(e);
        }

        metrics.write_batch = cache_start.elapsed();

        if let Some(params) = index_build_params {
            let start = Instant::now();
            let builder = params.indexer_builder(
                self.build_puffin_manager(),
                true,
                self.intermediate_manager.clone(),
            );
            sst_info.index_metadata =
                build_index_from_parquet_bytes(&builder, region_file_id, data).await;
            metrics.update_index = start.elapsed();
        }

        // Upload to remote store
        let remote_store = &upload_request.remote_store;
        let mut upload_tracker = UploadTracker::new(region_id);
        let upload_start = Instant::now();
        let remote_path = upload_request
            .dest_path_provider
            .build_sst_file_path(region_file_id);
        let mut result = self
            .upload_with_cancellation(
                parquet_key,
                &remote_path,
                remote_store,
                UploadOptions {
                    // `put_and_upload_sst` is only used by the flush path.
                    op_type: OperationType::Flush,
                    write_buffer_size,
                    expected_size: None,
                },
                None,
                #[cfg(feature = "enterprise")]
                bypass,
            )
            .await;
        metrics.upload_parquet = upload_start.elapsed();

        if result.is_ok() && sst_info.index_metadata.file_size > 0 {
            if !preserve_existing {
                upload_tracker.push_uploaded_file(remote_path);
            }
            let puffin_key = IndexKey::new(region_id, file_id, FileType::Puffin(0));
            let puffin_path = upload_request
                .dest_path_provider
                .build_index_file_path(region_file_id);
            let start = Instant::now();
            result = self
                .upload(
                    puffin_key,
                    &puffin_path,
                    remote_store,
                    UploadOptions {
                        op_type: OperationType::Flush,
                        write_buffer_size: DEFAULT_WRITE_BUFFER_SIZE,
                        expected_size: None,
                    },
                )
                .await;
            metrics.upload_puffin = start.elapsed();
        }

        if let Err(e) = result {
            upload_tracker
                .clean(
                    std::slice::from_ref(sst_info),
                    &self.file_cache,
                    remote_store,
                )
                .await;
            return Err(e);
        }
        Ok(())
    }

    /// Returns the intermediate manager of the write cache.
    pub(crate) fn intermediate_manager(&self) -> &IntermediateManager {
        &self.intermediate_manager
    }

    /// Preserves write ownership and cancellation through local encoding and upload.
    pub(crate) async fn write_and_upload_sst_with_context(
        &self,
        write_request: SstWriteRequest,
        upload_request: SstUploadRequest,
        write_opts: &WriteOptions,
        metrics: &mut Metrics,
        context: SstWriteContext,
    ) -> Result<SstInfoArray> {
        let region_id = write_request.metadata.region_id;
        let override_sequence = write_request.sequence_override();

        let store = self.file_cache.local_store();
        let path_provider = WriteCachePathProvider::new(self.file_cache.clone());
        let indexer = IndexerBuilderImpl {
            index_build_inputs: write_request.index_build_inputs,
            build_type: write_request.op_type.into(),
            metadata: write_request.metadata.clone(),
            puffin_manager: self
                .puffin_manager_factory
                .build(store.clone(), path_provider.clone()),
            write_cache_enabled: true,
            intermediate_manager: self.intermediate_manager.clone(),
            index_options: write_request.index_options,
            registry: Arc::new(IndexRegistry::new(
                write_request.inverted_index_config,
                write_request.fulltext_index_config,
                write_request.bloom_filter_index_config,
            )),
        };

        let cleaner = TempFileCleaner::new(region_id, store.clone());
        // Write to FileCache.
        let mut writer = ParquetWriter::new_with_object_store(
            store.clone(),
            write_request.metadata,
            write_request.index_config,
            indexer,
            path_provider.clone(),
            metrics,
        )
        .await
        .with_file_cleaner(cleaner)
        .with_write_guard(context.guard)
        .with_cancellation(context.cancellation.clone());

        let sst_info = match write_request.sst_write_format {
            crate::sst::FormatType::PrimaryKey => {
                writer
                    .write_all_flat_as_primary_key(
                        write_request.source,
                        override_sequence,
                        write_opts,
                    )
                    .await?
            }
            crate::sst::FormatType::Narthex => {
                return crate::error::UnsupportedOperationSnafu {
                    err_msg: "narthex writer bypasses Parquet write cache",
                }
                .fail();
            }
            crate::sst::FormatType::Flat => {
                writer
                    .write_all_flat(write_request.source, override_sequence, write_opts)
                    .await?
            }
        };

        // Upload sst file to remote object store.
        if sst_info.is_empty() {
            return Ok(sst_info);
        }

        let mut upload_tracker = UploadTracker::new(region_id);
        let mut err = None;
        let op_type = write_request.op_type;
        let remote_store = &upload_request.remote_store;
        for sst in &sst_info {
            if context
                .cancellation
                .as_ref()
                .is_some_and(|handle| handle.is_cancelled())
            {
                err = Some(error::SstWriteCancelledSnafu.build());
                break;
            }
            let parquet_key = IndexKey::new(region_id, sst.file_id, FileType::Parquet);
            let parquet_path = upload_request
                .dest_path_provider
                .build_sst_file_path(RegionFileId::new(region_id, sst.file_id));
            // Mirror the existing upload stream under its authoritative name, one
            // rolled SST at a time. A local close alone never publishes a copy.
            #[cfg(feature = "enterprise")]
            let bypass_cancellation = context
                .remote_write_cancellation
                .clone()
                .or_else(|| context.cancellation.clone());
            #[cfg(feature = "enterprise")]
            let bypass = context
                .remote_write
                .as_ref()
                .filter(|ctx| ctx.matches_window(sst.time_range.1))
                .map(|ctx| {
                    crate::cache::remote_write::RemoteSstBypass::open_with_cancellation(
                        ctx,
                        parquet_path.clone(),
                        region_id,
                        bypass_cancellation.clone(),
                    )
                });
            let start = Instant::now();
            if let Err(e) = self
                .upload_with_cancellation(
                    parquet_key,
                    &parquet_path,
                    remote_store,
                    UploadOptions {
                        op_type,
                        write_buffer_size: write_opts.write_buffer_size,
                        expected_size: None,
                    },
                    context.cancellation.as_ref(),
                    #[cfg(feature = "enterprise")]
                    bypass.as_deref(),
                )
                .await
            {
                #[cfg(feature = "enterprise")]
                if let Some(bypass) = bypass {
                    if matches!(e, crate::error::Error::SstWriteCancelled { .. }) {
                        bypass.cancel();
                    } else {
                        bypass.abandon();
                    }
                }
                err = Some(e);
                break;
            }
            #[cfg(feature = "enterprise")]
            if let Some(bypass) = bypass {
                if bypass_cancellation
                    .as_ref()
                    .is_some_and(CancellationToken::is_cancelled)
                {
                    bypass.cancel();
                } else {
                    bypass.finish(sst.file_size, sst.time_range.1);
                }
            }
            metrics.upload_parquet += start.elapsed();
            upload_tracker.push_uploaded_file(parquet_path);

            if sst.index_metadata.file_size > 0 {
                let puffin_key = IndexKey::new(region_id, sst.file_id, FileType::Puffin(0));
                let puffin_path = upload_request
                    .dest_path_provider
                    .build_index_file_path(RegionFileId::new(region_id, sst.file_id));
                let start = Instant::now();
                if let Err(e) = self
                    .upload_with_cancellation(
                        puffin_key,
                        &puffin_path,
                        remote_store,
                        UploadOptions {
                            op_type,
                            write_buffer_size: DEFAULT_WRITE_BUFFER_SIZE,
                            expected_size: None,
                        },
                        context.cancellation.as_ref(),
                        #[cfg(feature = "enterprise")]
                        None,
                    )
                    .await
                {
                    err = Some(e);
                    break;
                }
                metrics.upload_puffin += start.elapsed();
                upload_tracker.push_uploaded_file(puffin_path);
            }
        }

        if let Some(err) = err {
            // Cleans files on failure.
            upload_tracker
                .clean(&sst_info, &self.file_cache, remote_store)
                .await;
            return Err(err);
        }

        Ok(sst_info)
    }

    /// Removes a file from the cache by `index_key`.
    pub(crate) async fn remove(&self, index_key: IndexKey) {
        self.file_cache.remove(index_key).await
    }

    pub(crate) const NARTHEX_STAGE: &'static str = "cache/staging/narthex/";

    /// Staging is distinct from authoritative paths even if both stores share an FS root.
    pub(crate) fn narthex_stage(path: &str) -> String {
        format!("{}{path}", Self::NARTHEX_STAGE)
    }

    /// Uploads a Parquet file or a Puffin file to the remote object store.
    pub(crate) async fn upload(
        &self,
        index_key: IndexKey,
        upload_path: &str,
        remote_store: &ObjectStore,
        options: UploadOptions,
    ) -> Result<()> {
        self.upload_with_cancellation(
            index_key,
            upload_path,
            remote_store,
            options,
            None,
            #[cfg(feature = "enterprise")]
            None,
        )
        .await
    }

    async fn upload_with_cancellation(
        &self,
        index_key: IndexKey,
        upload_path: &str,
        remote_store: &ObjectStore,
        options: UploadOptions,
        cancellation: Option<&CancellationToken>,
        #[cfg(feature = "enterprise")] bypass: Option<&crate::cache::remote_write::RemoteSstBypass>,
    ) -> Result<()> {
        let region_id = index_key.region_id;
        let file_id = index_key.file_id;
        let cache_path = self.file_cache.cache_file_path(index_key);

        let start = Instant::now();
        let cached_value = self
            .file_cache
            .local_store()
            .stat(&cache_path)
            .await
            .context(error::OpenDalSnafu)?;
        let mut reader = self
            .file_cache
            .local_store()
            .reader_with(&cache_path)
            .chunk(options.write_buffer_size.as_bytes().max(1) as usize)
            .await
            .context(error::OpenDalSnafu)?
            .into_stream(0..cached_value.content_length())
            .await
            .context(error::OpenDalSnafu)?;

        let upload_store = self.upload_store_wrapper.as_ref().map_or_else(
            || remote_store.clone(),
            |wrapper| wrapper.wrap(remote_store.clone(), options.op_type),
        );
        let mut writer = upload_store
            .writer_with(upload_path)
            .chunk(options.write_buffer_size.as_bytes() as usize)
            .concurrent(DEFAULT_WRITE_CONCURRENCY)
            .await
            .context(error::OpenDalSnafu)?;

        #[cfg(feature = "enterprise")]
        let mut reader = {
            use futures::TryStreamExt;
            (&mut reader).inspect_ok(|buffer| {
                if let Some(bypass) = bypass {
                    for chunk in buffer.clone() {
                        bypass.write(&chunk);
                    }
                }
            })
        };
        let result = async {
            let bytes_written = upload::copy(
                &mut reader,
                &mut writer,
                options.write_buffer_size.as_bytes() as usize,
                cancellation,
            )
            .await
            .map_err(|error| match error {
                UploadError::Cancelled => error::SstWriteCancelledSnafu.build(),
                UploadError::Read { source } => error::OpenDalSnafu.into_error(source),
                UploadError::Write { source } => error::UploadSnafu {
                    region_id,
                    file_id,
                    file_type: index_key.file_type,
                }
                .into_error(std::io::Error::from(source)),
            })?;
            if cancellation.is_some_and(CancellationToken::is_cancelled) {
                return error::SstWriteCancelledSnafu.fail();
            }
            if let Some(expected) = options.expected_size
                && bytes_written != expected
            {
                // This staged file is known bad, so drop it before the caller aborts the
                // remote writer: an unindexed short copy must not survive a restart.
                self.file_cache.remove(index_key).await;
                return Err(error::UploadSnafu {
                    region_id,
                    file_id,
                    file_type: index_key.file_type,
                }
                .into_error(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("staged upload holds {bytes_written} of {expected} expected bytes"),
                )));
            }
            writer
                .close()
                .await
                .map_err(std::io::Error::from)
                .context(error::UploadSnafu {
                    region_id,
                    file_id,
                    file_type: index_key.file_type,
                })?;
            Ok(bytes_written)
        }
        .await;
        let bytes_written = match result {
            Ok(bytes_written) => bytes_written,
            Err(error) => {
                if let Err(abort_error) = writer.abort().await {
                    common_telemetry::warn!(abort_error; "Failed to abort SST upload, region: {}, file: {}", region_id, file_id);
                }
                return Err(error);
            }
        };

        UPLOAD_BYTES_TOTAL.inc_by(bytes_written);

        debug!(
            "Successfully upload file to remote, region: {}, file: {}, upload_path: {}, cost: {:?}",
            region_id,
            file_id,
            upload_path,
            start.elapsed(),
        );

        let index_value = IndexValue::new(bytes_written);
        // Register to file cache
        self.file_cache.put(index_key, index_value).await;

        Ok(())
    }

    /// Sends a region load cache task to the background processing queue.
    ///
    /// If the receiver has been dropped, the error is ignored.
    pub(crate) fn load_region_cache(&self, task: RegionLoadCacheTask) {
        let _ = self.task_sender.send(task);
    }
}

/// The writer owns a fresh physical file ID until the complete upload returns.
pub(crate) struct NarthexUpload {
    cache: WriteCacheRef,
    remote: ObjectStore,
    artifact_dir: String,
    file: crate::sst::file::RegionFileId,
    op_type: OperationType,
    cancellation: Option<CancellationToken>,
    uploaded: Vec<IndexKey>,
}

impl NarthexUpload {
    pub(crate) fn new(
        cache: &WriteCacheRef,
        remote: &ObjectStore,
        artifact_dir: String,
        file: crate::sst::file::RegionFileId,
        op_type: OperationType,
        cancellation: Option<CancellationToken>,
    ) -> Self {
        Self {
            cache: cache.clone(),
            remote: remote.clone(),
            artifact_dir,
            file,
            op_type,
            cancellation,
            uploaded: Vec::new(),
        }
    }

    /// Uploads the closed part under the cache key supplied by its writer.
    ///
    /// `expected_size` is the length the part encoder announced.
    pub(crate) async fn upload_closed(
        &mut self,
        path: &str,
        kind: FileType,
        expected_size: u64,
    ) -> Result<()> {
        let key = IndexKey::new(self.file.region_id(), self.file.file_id(), kind);
        self.uploaded.push(key);
        let disk = self.cache.file_cache();
        disk.local_store()
            .rename(&WriteCache::narthex_stage(path), &disk.cache_file_path(key))
            .await
            .context(error::OpenDalSnafu)?;
        self.cache
            .upload_with_cancellation(
                key,
                path,
                &self.remote,
                UploadOptions {
                    op_type: self.op_type,
                    write_buffer_size: DEFAULT_WRITE_BUFFER_SIZE,
                    expected_size: Some(expected_size),
                },
                self.cancellation.as_ref(),
                #[cfg(feature = "enterprise")]
                None,
            )
            .await
    }

    pub(crate) async fn clean(&mut self) {
        for &key in &self.uploaded {
            self.cache.remove(key).await;
        }
        self.uploaded.clear();
        if let Err(error) = self
            .remote
            .delete_with(&self.artifact_dir)
            .recursive(true)
            .await
        {
            common_telemetry::warn!(error; "Failed to remove unpublished Narthex artifact {}", self.artifact_dir);
        }
    }
}

/// Request to write and upload a SST.
pub struct SstUploadRequest {
    /// Destination path provider of which SST files in write cache should be uploaded to.
    pub dest_path_provider: RegionFilePathFactory,
    /// Remote object store to upload.
    pub remote_store: ObjectStore,
}

/// Policies for uploading a cached SST or index file.
pub(crate) struct UploadOptions {
    /// Origin of the upload, used by the remote store wrapper.
    pub op_type: OperationType,
    /// Buffer size for the remote writer.
    pub write_buffer_size: ReadableSize,
    /// Length the encoder announced for a staged Narthex part, if it has one.
    pub expected_size: Option<u64>,
}

/// A structs to track files to upload and clean them if upload failed.
pub(crate) struct UploadTracker {
    /// Id of the region to track.
    region_id: RegionId,
    /// Paths of files uploaded successfully.
    files_uploaded: Vec<String>,
}

impl UploadTracker {
    /// Creates a new instance of `UploadTracker` for a given region.
    pub(crate) fn new(region_id: RegionId) -> Self {
        Self {
            region_id,
            files_uploaded: Vec::new(),
        }
    }

    /// Add a file path to the list of uploaded files.
    pub(crate) fn push_uploaded_file(&mut self, path: String) {
        self.files_uploaded.push(path);
    }

    /// Cleans uploaded files and files in the file cache at best effort.
    pub(crate) async fn clean(
        &self,
        sst_info: &[SstInfo],
        file_cache: &FileCacheRef,
        remote_store: &ObjectStore,
    ) {
        common_telemetry::info!(
            "Start cleaning files on upload failure, region: {}, num_ssts: {}",
            self.region_id,
            sst_info.len()
        );

        // Cleans files in the file cache first.
        for sst in sst_info {
            let parquet_key = IndexKey::new(self.region_id, sst.file_id, FileType::Parquet);
            file_cache.remove(parquet_key).await;

            if sst.index_metadata.file_size > 0 {
                let puffin_key = IndexKey::new(
                    self.region_id,
                    sst.file_id,
                    FileType::Puffin(sst.index_metadata.version),
                );
                file_cache.remove(puffin_key).await;
            }
        }

        // Cleans uploaded files.
        for file_path in &self.files_uploaded {
            if let Err(e) = remote_store.delete(file_path).await {
                common_telemetry::error!(e; "Failed to delete file {}", file_path);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use bytes::Bytes;
    use common_test_util::temp_dir::create_temp_dir;
    use object_store::services::Memory;
    use object_store::{ATOMIC_WRITE_DIR, ObjectStore};
    use parquet::file::metadata::PageIndexPolicy;
    use store_api::region_request::PathType;
    use store_api::storage::FileId;

    use super::*;
    use crate::access_layer::{OperationType, WriteType};
    use crate::cache::file_cache::IndexValue;
    use crate::cache::preload::PreloadPermit;
    use crate::cache::test_util::{assert_parquet_metadata_equal, new_fs_store};
    use crate::cache::{CacheManager, CacheStrategy};
    use crate::error::InvalidBatchSnafu;
    use crate::read::FlatSource;
    use crate::region::options::IndexOptions;
    use crate::sst::parquet::reader::ParquetReaderBuilder;
    use crate::test_util::TestEnv;
    use crate::test_util::sst_util::{
        WriteChunkRecorder, new_flat_source_from_record_batches, new_record_batch_by_range,
        sst_file_handle_with_file_id, sst_region_metadata,
    };

    /// Downloads through the edit preload path, which the tests below exercise without limits.
    async fn download_if_absent(
        write_cache: &WriteCache,
        key: IndexKey,
        remote_path: &str,
        remote_store: &ObjectStore,
        file_size: u64,
    ) -> Result<bool> {
        let permit = PreloadPermit::unthrottled_for_test();
        write_cache
            .file_cache()
            .download_preload(key, remote_path, remote_store, file_size, Some(&permit))
            .await
    }

    struct CancellingUploadWriter {
        inner: object_store::layers::mock::oio::Writer,
        cancellation: CancellationToken,
        bytes_written: Arc<std::sync::atomic::AtomicUsize>,
        aborted: Arc<std::sync::atomic::AtomicBool>,
    }

    impl object_store::layers::mock::oio::Write for CancellingUploadWriter {
        async fn write(&mut self, buffer: object_store::Buffer) -> object_store::Result<()> {
            let len = buffer.len();
            self.inner.write(buffer).await?;
            self.bytes_written
                .fetch_add(len, std::sync::atomic::Ordering::Relaxed);
            self.cancellation.cancel();
            Ok(())
        }
        async fn close(
            &mut self,
        ) -> object_store::layers::mock::Result<object_store::layers::mock::Metadata> {
            self.inner.close().await
        }
        async fn abort(&mut self) -> object_store::Result<()> {
            self.aborted
                .store(true, std::sync::atomic::Ordering::Relaxed);
            self.inner.abort().await
        }
    }

    #[tokio::test]
    async fn test_cancel_upload_aborts_incomplete_object() {
        use object_store::layers::mock::MockLayerBuilder;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let env = TestEnv::new().await;
        let local_store = ObjectStore::new(Memory::default()).unwrap();
        let cancellation = CancellationToken::new();
        let bytes_written = Arc::new(AtomicUsize::new(0));
        let aborted = Arc::new(AtomicBool::new(false));
        let signal = cancellation.clone();
        let bytes = bytes_written.clone();
        let abort = aborted.clone();
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |_, _, inner| {
                Box::new(CancellingUploadWriter {
                    inner,
                    cancellation: signal.clone(),
                    bytes_written: bytes.clone(),
                    aborted: abort.clone(),
                })
            }))
            .build()
            .unwrap();
        let remote_store = ObjectStore::new(Memory::default()).unwrap().layer(layer);
        let cache = env
            .create_write_cache(local_store.clone(), ReadableSize::mb(10))
            .await;
        let key = IndexKey::new(RegionId::new(1024, 1), FileId::random(), FileType::Parquet);
        let data = vec![42; 1024 * 1024];
        local_store
            .write(&cache.file_cache.cache_file_path(key), data.clone())
            .await
            .unwrap();
        let result = cache
            .upload_with_cancellation(
                key,
                "cancelled.parquet",
                &remote_store,
                UploadOptions {
                    op_type: OperationType::Compact,
                    write_buffer_size: ReadableSize::kb(1),
                    expected_size: None,
                },
                Some(&cancellation),
                #[cfg(feature = "enterprise")]
                None,
            )
            .await;
        assert!(matches!(
            result,
            Err(error::Error::SstWriteCancelled { .. })
        ));
        assert!(aborted.load(Ordering::Relaxed));
        let bytes = bytes_written.load(Ordering::Relaxed);
        assert!(
            bytes > 0 && bytes < data.len(),
            "wrote {bytes} bytes before cancelling"
        );
        assert!(!remote_store.exists("cancelled.parquet").await.unwrap());
    }

    struct FailingUploadWriter {
        inner: object_store::layers::mock::oio::Writer,
        fail_close: bool,
        fail_abort: bool,
        successful_writes: usize,
    }

    impl object_store::layers::mock::oio::Write for FailingUploadWriter {
        async fn write(&mut self, bytes: object_store::Buffer) -> object_store::Result<()> {
            if !self.fail_close && self.successful_writes == 1 {
                return Err(object_store::Error::new(
                    object_store::ErrorKind::NotFound,
                    "injected write failure",
                ));
            }
            self.inner.write(bytes).await?;
            self.successful_writes += 1;
            Ok(())
        }

        async fn close(&mut self) -> object_store::Result<object_store::layers::mock::Metadata> {
            Err(object_store::Error::new(
                object_store::ErrorKind::NotFound,
                "injected close failure",
            ))
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            if self.fail_abort {
                return Err(object_store::Error::new(
                    object_store::ErrorKind::Unexpected,
                    "injected abort failure",
                ));
            }
            self.inner.abort().await
        }
    }

    #[rstest::rstest]
    #[case::write(false, false)]
    #[case::close(true, false)]
    #[case::write_and_abort(false, true)]
    #[tokio::test]
    async fn test_upload_error_preserves_file_context(
        #[case] fail_close: bool,
        #[case] fail_abort: bool,
    ) {
        use object_store::layers::mock::{MockLayerBuilder, ObservedWriter, WriterObservations};

        let env = TestEnv::new().await;
        let local_store = ObjectStore::new(Memory::default()).unwrap();
        let observations = Arc::new(std::sync::Mutex::new(WriterObservations::default()));
        let observed = observations.clone();
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |_, _, inner| {
                Box::new(ObservedWriter::new(
                    Box::new(FailingUploadWriter {
                        inner,
                        fail_close,
                        fail_abort,
                        successful_writes: 0,
                    }),
                    observed.clone(),
                ))
            }))
            .build()
            .unwrap();
        let remote_store = ObjectStore::new(Memory::default()).unwrap().layer(layer);
        let cache = env
            .create_write_cache(local_store.clone(), ReadableSize::mb(10))
            .await;
        let key = IndexKey::new(RegionId::new(1024, 1), FileId::random(), FileType::Parquet);
        local_store
            .write(&cache.file_cache.cache_file_path(key), vec![42; 4096])
            .await
            .unwrap();
        assert!(!cache.file_cache.contains_key(&key));
        let err = cache
            .upload(
                key,
                "failed.parquet",
                &remote_store,
                UploadOptions {
                    op_type: OperationType::Compact,
                    write_buffer_size: ReadableSize::kb(1),
                    expected_size: None,
                },
            )
            .await
            .unwrap_err();
        assert!(!err.is_object_not_found());
        assert!(err.may_have_persisted_manifest_update());
        match err {
            error::Error::Upload {
                region_id,
                file_id,
                file_type,
                error,
                ..
            } => {
                assert_eq!(key.region_id, region_id);
                assert_eq!(key.file_id, file_id);
                assert_eq!(key.file_type, file_type);
                assert_eq!(std::io::ErrorKind::NotFound, error.kind());
                let message = if fail_close {
                    "injected close failure"
                } else {
                    "injected write failure"
                };
                assert!(error.to_string().contains(message));
            }
            err => panic!("expected Upload error, got {err:?}"),
        }
        assert!(!cache.file_cache.contains_key(&key));
        assert!(!remote_store.exists("failed.parquet").await.unwrap());
        let observations = observations.lock().unwrap();
        // The write failure follows one completed chunk, so partial progress is exercised.
        assert_eq!(
            vec![1024; if fail_close { 4 } else { 2 }],
            observations.write_sizes
        );
        assert_eq!(1, observations.abort_calls);
        assert_eq!(usize::from(fail_close), observations.close_calls);
    }

    #[rstest::rstest]
    #[case::failed_final_part(false)]
    #[case::cancelled_final_part(true)]
    #[tokio::test]
    async fn narthex_upload_cleans_staged_and_uploaded_parts(#[case] cancel: bool) {
        use object_store::layers::mock::MockLayerBuilder;
        let env = TestEnv::new().await;
        let root = create_temp_dir("narthex-upload");
        let cache = env
            .create_write_cache_from_path(root.path().to_str().unwrap(), ReadableSize::mb(8))
            .await;
        let local = cache.file_cache().local_store();
        let signal = CancellationToken::new();
        let on_final_part = signal.clone();
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _, inner| {
                if path.ends_with("part-2.series") {
                    if cancel {
                        on_final_part.cancel();
                    }
                    return Box::new(FailingUploadWriter {
                        inner,
                        fail_close: true,
                        fail_abort: false,
                        successful_writes: 0,
                    });
                }
                inner
            }))
            .build()
            .unwrap();
        let remote_root = create_temp_dir("narthex-remote");
        let remote = new_fs_store(remote_root.path().to_str().unwrap()).layer(layer);
        let owner = RegionId::new(1, 1);
        let id = FileId::random();
        let artifact_dir = crate::sst::location::narthex_series_index_dir("region", id);
        let mut inventory = Vec::new();
        for (part, name) in [
            (0, "part-0.series"),
            (1, "part-1.series"),
            (2, "part-2.series"),
        ] {
            let path = format!("{artifact_dir}{name}");
            local
                .write(&WriteCache::narthex_stage(&path), vec![42; 16])
                .await
                .unwrap();
            inventory.push((IndexKey::new(owner, id, FileType::Series(part)), path));
        }
        let mut upload = NarthexUpload::new(
            &cache,
            &remote,
            artifact_dir.clone(),
            crate::sst::file::RegionFileId::new(owner, id),
            OperationType::Compact,
            Some(signal),
        );
        for (part, (_, path)) in inventory[..2].iter().enumerate() {
            upload
                .upload_closed(path, FileType::Series(part as u32), 16)
                .await
                .unwrap();
            assert!(remote.exists(path).await.unwrap());
            assert!(
                !local
                    .exists(&WriteCache::narthex_stage(path))
                    .await
                    .unwrap()
            );
        }
        let error = upload
            .upload_closed(&inventory[2].1, FileType::Series(2), 16)
            .await
            .unwrap_err();
        let directory = remote_root.path().join(&artifact_dir);
        assert!(directory.is_dir());
        upload.clean().await;
        assert!(!directory.try_exists().unwrap());
        assert_eq!(
            matches!(error, error::Error::SstWriteCancelled { .. }),
            cancel
        );
        for (key, path) in inventory {
            assert!(!remote.exists(&path).await.unwrap());
            assert!(
                !local
                    .exists(&WriteCache::narthex_stage(&path))
                    .await
                    .unwrap()
            );
            assert!(
                !local
                    .exists(&cache.file_cache.cache_file_path(key))
                    .await
                    .unwrap()
            );
            assert!(!cache.file_cache.contains_key(&key));
        }
    }

    /// A staged Narthex part shorter than its encoder announced fails the upload before
    /// the remote writer closes, leaving no object and no cache entry behind.
    #[tokio::test]
    async fn narthex_upload_rejects_a_short_staged_part() {
        let env = TestEnv::new().await;
        let root = create_temp_dir("narthex-short-part");
        let cache = env
            .create_write_cache_from_path(root.path().to_str().unwrap(), ReadableSize::mb(8))
            .await;
        let local = cache.file_cache().local_store();
        let remote = ObjectStore::new(Memory::default()).unwrap();
        let owner = RegionId::new(1024, 1);
        let file = RegionFileId::new(owner, FileId::random());
        let artifact_dir =
            crate::sst::location::narthex_series_index_dir("region/", file.file_id());
        let path = crate::sst::location::narthex_part_path(&artifact_dir, 0, "series");
        let key = IndexKey::new(owner, file.file_id(), FileType::Series(0));
        let cache_path = cache.file_cache().cache_file_path(key);
        // The staging write completed, but it holds fewer bytes than the encoder named.
        local
            .write(&WriteCache::narthex_stage(&path), vec![7; 12])
            .await
            .unwrap();
        let mut upload = NarthexUpload::new(
            &cache,
            &remote,
            artifact_dir.clone(),
            file,
            OperationType::Flush,
            None,
        );
        let error = upload
            .upload_closed(&path, FileType::Series(0), 32)
            .await
            .expect_err("a short staged part must fail its upload");
        match error {
            error::Error::Upload {
                region_id,
                file_id,
                file_type,
                error,
                ..
            } => {
                assert_eq!(owner, region_id);
                assert_eq!(file.file_id(), file_id);
                assert_eq!(FileType::Series(0), file_type);
                assert_eq!(std::io::ErrorKind::InvalidData, error.kind());
                assert!(error.to_string().contains("12 of 32"), "{error}");
            }
            other => panic!("unexpected error: {other}"),
        }
        // Nothing was published, and the known-bad staged file is gone.
        assert!(!remote.exists(&path).await.unwrap());
        assert!(!cache.file_cache().contains_key(&key));
        assert!(!local.exists(&cache_path).await.unwrap());
    }

    #[tokio::test]
    async fn test_upload_local_read_error() {
        use object_store::layers::mock::MockLayerBuilder;

        let env = TestEnv::new().await;
        // The unit reader rejects reads after stat and reader creation succeed.
        let layer = MockLayerBuilder::default()
            .reader_factory(Arc::new(|_, _, _| Box::new(())))
            .build()
            .unwrap();
        let local_store = ObjectStore::new(Memory::default()).unwrap().layer(layer);
        let remote_store = ObjectStore::new(Memory::default()).unwrap();
        let cache = env
            .create_write_cache(local_store.clone(), ReadableSize::mb(10))
            .await;
        let key = IndexKey::new(RegionId::new(1024, 1), FileId::random(), FileType::Parquet);
        local_store
            .write(&cache.file_cache.cache_file_path(key), vec![42; 4096])
            .await
            .unwrap();
        let err = cache
            .upload(
                key,
                "failed.parquet",
                &remote_store,
                UploadOptions {
                    op_type: OperationType::Compact,
                    write_buffer_size: ReadableSize::kb(1),
                    expected_size: None,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(err, error::Error::OpenDal { .. }));
        assert!(!remote_store.exists("failed.parquet").await.unwrap());
    }

    struct RedirectUploadStoreWrapper {
        target_store: ObjectStore,
        last_op_type: Mutex<Option<OperationType>>,
    }

    impl WriteCacheUploadStoreWrapper for RedirectUploadStoreWrapper {
        fn wrap(&self, _store: ObjectStore, op_type: OperationType) -> ObjectStore {
            *self.last_op_type.lock().unwrap() = Some(op_type);
            self.target_store.clone()
        }
    }

    #[rstest::rstest]
    #[case::fits(ReadableSize::mb(10), true)]
    #[case::oversized(ReadableSize(32), false)]
    #[case::disabled_capacity(ReadableSize(0), false)]
    #[tokio::test]
    async fn test_upload_uses_wrapped_remote_store(
        #[case] capacity: ReadableSize,
        #[case] retained: bool,
    ) {
        let env = TestEnv::new().await;
        let dir = create_temp_dir("wrapped-upload-cache");
        let local_store = new_fs_store(dir.path().to_str().unwrap());
        let original_store = ObjectStore::new(Memory::default()).unwrap();
        let target_store = ObjectStore::new(Memory::default()).unwrap();
        let wrapper = Arc::new(RedirectUploadStoreWrapper {
            target_store: target_store.clone(),
            last_op_type: Mutex::new(None),
        });
        let write_cache = Arc::new(
            WriteCache::new(
                local_store.clone(),
                capacity,
                None,
                None,
                false,
                env.get_puffin_manager(),
                env.get_intermediate_manager(),
                None,
            )
            .await
            .unwrap()
            .with_upload_store_wrapper(Some(wrapper.clone())),
        );

        let region_id = RegionId::new(1024, 1);
        let file_id = FileId::random();
        let key = IndexKey::new(region_id, file_id, FileType::Series(0));
        let artifact_dir = crate::sst::location::narthex_series_index_dir("region", file_id);
        let upload_path = format!("{artifact_dir}part-0.series");
        let staged_path = WriteCache::narthex_stage(&upload_path);
        let data = Bytes::from_static(b"wrapped upload data");
        local_store.write(&staged_path, data.clone()).await.unwrap();

        let mut upload = NarthexUpload::new(
            &write_cache,
            &original_store,
            artifact_dir,
            RegionFileId::new(region_id, file_id),
            OperationType::Compact,
            None,
        );
        upload
            .upload_closed(&upload_path, FileType::Series(0), data.len() as u64)
            .await
            .unwrap();

        assert_eq!(
            *wrapper.last_op_type.lock().unwrap(),
            Some(OperationType::Compact)
        );

        assert!(!local_store.exists(&staged_path).await.unwrap());
        assert_eq!(write_cache.file_cache.contains_key(&key), retained);
        assert_eq!(
            local_store
                .exists(&write_cache.file_cache.cache_file_path(key))
                .await
                .unwrap(),
            retained
        );
        assert!(original_store.stat(&upload_path).await.is_err());
        assert_eq!(
            target_store.read(&upload_path).await.unwrap().to_vec(),
            data.to_vec()
        );
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn test_write_and_upload_sst(
        #[values(OperationType::Flush, OperationType::Compact)] op_type: OperationType,
    ) {
        // TODO(QuenKar): maybe find a way to create some object server for testing,
        // and now just use local file system to mock.
        let mut env = TestEnv::new().await;
        let remote_chunks = WriteChunkRecorder::default();
        let mock_store = env.init_object_store_manager().layer(remote_chunks.layer());
        let path_provider = RegionFilePathFactory::new("test".to_string(), PathType::Bare);

        let local_dir = create_temp_dir("");
        let local_chunks = WriteChunkRecorder::default();
        let local_store =
            new_fs_store(local_dir.path().to_str().unwrap()).layer(local_chunks.layer());

        let write_cache = env
            .create_write_cache(local_store.clone(), ReadableSize::mb(10))
            .await;

        // Create source.
        let metadata = Arc::new(sst_region_metadata());
        let region_id = metadata.region_id;
        let source = new_flat_source_from_record_batches(vec![
            new_record_batch_by_range(&["a", "d"], 0, 60),
            new_record_batch_by_range(&["b", "f"], 0, 40),
            new_record_batch_by_range(&["b", "h"], 100, 200),
        ]);

        let write_request = SstWriteRequest {
            index_build_inputs: None,
            op_type,
            metadata,
            source,
            max_sequence: None,
            sst_write_format: Default::default(),
            cache_manager: Default::default(),
            preserve_row_sequence: false,
            index_options: IndexOptions::default(),
            index_config: Default::default(),
            inverted_index_config: Default::default(),
            fulltext_index_config: Default::default(),
            bloom_filter_index_config: Default::default(),
        };

        let upload_request = SstUploadRequest {
            dest_path_provider: path_provider.clone(),
            remote_store: mock_store.clone(),
        };

        let write_opts = WriteOptions {
            write_buffer_size: ReadableSize::kb(1),
            row_group_size: 512,
            ..Default::default()
        };

        // Write to cache and upload sst to mock remote store
        let mut metrics = Metrics::new(WriteType::Flush);
        let mut sst_infos = write_cache
            .write_and_upload_sst_with_context(
                write_request,
                upload_request,
                &write_opts,
                &mut metrics,
                SstWriteContext::default(),
            )
            .await
            .unwrap();
        let sst_info = sst_infos.remove(0);

        let file_id = sst_info.file_id;
        let sst_upload_path =
            path_provider.build_sst_file_path(RegionFileId::new(region_id, file_id));
        let index_upload_path =
            path_provider.build_index_file_path(RegionFileId::new(region_id, file_id));

        // Check write cache contains the key
        let key = IndexKey::new(region_id, file_id, FileType::Parquet);
        assert!(write_cache.file_cache.contains_key(&key));

        // Check file data
        let remote_data = mock_store.read(&sst_upload_path).await.unwrap();
        let cache_data = local_store
            .read(&write_cache.file_cache.cache_file_path(key))
            .await
            .unwrap();
        assert_eq!(remote_data.to_vec(), cache_data.to_vec());
        let chunk_size = write_opts.write_buffer_size.as_bytes() as usize;
        assert!(remote_data.len() > chunk_size);
        remote_chunks.assert_chunks(&sst_upload_path, chunk_size, remote_data.len());
        local_chunks.assert_chunks(
            &write_cache.file_cache.cache_file_path(key),
            chunk_size,
            cache_data.len(),
        );

        // Check write cache contains the index key
        let index_key = IndexKey::new(region_id, file_id, FileType::Puffin(0));
        assert!(write_cache.file_cache.contains_key(&index_key));

        let remote_index_data = mock_store.read(&index_upload_path).await.unwrap();
        let cache_index_data = local_store
            .read(&write_cache.file_cache.cache_file_path(index_key))
            .await
            .unwrap();
        assert_eq!(remote_index_data.to_vec(), cache_index_data.to_vec());
        remote_chunks.assert_chunks(
            &index_upload_path,
            DEFAULT_WRITE_BUFFER_SIZE.as_bytes() as usize,
            remote_index_data.len(),
        );

        // Removes the file from the cache.
        let sst_index_key = IndexKey::new(region_id, file_id, FileType::Parquet);
        write_cache.remove(sst_index_key).await;
        assert!(!write_cache.file_cache.contains_key(&sst_index_key));
        write_cache.remove(index_key).await;
        assert!(!write_cache.file_cache.contains_key(&index_key));
    }

    #[tokio::test]
    async fn test_read_metadata_from_write_cache() {
        common_telemetry::init_default_ut_logging();
        let mut env = TestEnv::new().await;
        // Object keys are relative to the mock store root, not native paths.
        let data_home = "write-cache-test".to_string();
        let mock_store = env.init_object_store_manager();

        let local_dir = create_temp_dir("");
        let local_path = local_dir.path().to_str().unwrap();
        let local_store = new_fs_store(local_path);

        // Create a cache manager using only write cache
        let write_cache = env
            .create_write_cache(local_store.clone(), ReadableSize::mb(10))
            .await;
        let cache_manager = Arc::new(
            CacheManager::builder()
                .write_cache(Some(write_cache.clone()))
                .build(),
        );
        assert!(!cache_manager.sst_meta_cache_enabled());

        // Create source
        let metadata = Arc::new(sst_region_metadata());

        let source = new_flat_source_from_record_batches(vec![
            new_record_batch_by_range(&["a", "d"], 0, 60),
            new_record_batch_by_range(&["b", "f"], 0, 40),
            new_record_batch_by_range(&["b", "h"], 100, 200),
        ]);

        // Write to local cache and upload sst to mock remote store
        let write_request = SstWriteRequest {
            index_build_inputs: None,
            op_type: OperationType::Flush,
            metadata,
            source,
            max_sequence: None,
            sst_write_format: Default::default(),
            cache_manager: cache_manager.clone(),
            preserve_row_sequence: false,
            index_options: IndexOptions::default(),
            index_config: Default::default(),
            inverted_index_config: Default::default(),
            fulltext_index_config: Default::default(),
            bloom_filter_index_config: Default::default(),
        };
        let write_opts = WriteOptions {
            row_group_size: 512,
            ..Default::default()
        };
        let upload_request = SstUploadRequest {
            dest_path_provider: RegionFilePathFactory::new(data_home.clone(), PathType::Bare),
            remote_store: mock_store.clone(),
        };

        let mut metrics = Metrics::new(WriteType::Flush);
        let mut sst_infos = write_cache
            .write_and_upload_sst_with_context(
                write_request,
                upload_request,
                &write_opts,
                &mut metrics,
                SstWriteContext::default(),
            )
            .await
            .unwrap();
        let sst_info = sst_infos.remove(0);
        let write_parquet_metadata = sst_info.file_metadata.unwrap();

        // Read metadata from write cache without preparing an in-memory metadata cache entry.
        let handle = sst_file_handle_with_file_id(sst_info.file_id, 0, 1000);
        let builder = ParquetReaderBuilder::new(
            data_home,
            PathType::Bare,
            handle.clone(),
            mock_store.clone(),
        )
        .cache(CacheStrategy::EnableAll(cache_manager.clone()))
        .page_index_policy(PageIndexPolicy::Optional);
        let reader = builder.build().await.unwrap().unwrap();
        let cached_write_parquet_metadata = crate::cache::CachedSstMeta::try_new(
            "test.sst",
            Arc::unwrap_or_clone(write_parquet_metadata),
        )
        .unwrap()
        .parquet_metadata();

        // Check parquet metadata
        assert_parquet_metadata_equal(cached_write_parquet_metadata, reader.parquet_metadata());
    }

    #[tokio::test]
    async fn test_write_cache_clean_tmp_files() {
        common_telemetry::init_default_ut_logging();
        let mut env = TestEnv::new().await;
        let data_home = env.data_home().display().to_string();
        let mock_store = env.init_object_store_manager();

        let write_cache_dir = create_temp_dir("");
        let write_cache_path = write_cache_dir.path().to_str().unwrap();
        let write_cache = env
            .create_write_cache_from_path(write_cache_path, ReadableSize::mb(10))
            .await;

        // Create a cache manager using only write cache
        let cache_manager = Arc::new(
            CacheManager::builder()
                .write_cache(Some(write_cache.clone()))
                .build(),
        );

        // Create source
        let metadata = Arc::new(sst_region_metadata());

        // Creates a source that can return an error to abort the writer.
        let record_batch = new_record_batch_by_range(&["a", "d"], 0, 60);
        let schema = record_batch.schema();
        let iter = Box::new(
            [
                Ok(record_batch),
                InvalidBatchSnafu {
                    reason: "Abort the writer",
                }
                .fail(),
            ]
            .into_iter(),
        );
        let source = FlatSource::new_iter(schema, iter);

        // Write to local cache and upload sst to mock remote store
        let write_request = SstWriteRequest {
            index_build_inputs: None,
            op_type: OperationType::Flush,
            metadata,
            source,
            max_sequence: None,
            sst_write_format: Default::default(),
            cache_manager: cache_manager.clone(),
            preserve_row_sequence: false,
            index_options: IndexOptions::default(),
            index_config: Default::default(),
            inverted_index_config: Default::default(),
            fulltext_index_config: Default::default(),
            bloom_filter_index_config: Default::default(),
        };
        let write_opts = WriteOptions {
            row_group_size: 512,
            ..Default::default()
        };
        let upload_request = SstUploadRequest {
            dest_path_provider: RegionFilePathFactory::new(data_home.clone(), PathType::Bare),
            remote_store: mock_store.clone(),
        };

        let mut metrics = Metrics::new(WriteType::Flush);
        write_cache
            .write_and_upload_sst_with_context(
                write_request,
                upload_request,
                &write_opts,
                &mut metrics,
                SstWriteContext::default(),
            )
            .await
            .unwrap_err();
        let atomic_write_dir = write_cache_dir.path().join(ATOMIC_WRITE_DIR);
        let mut entries = tokio::fs::read_dir(&atomic_write_dir).await.unwrap();
        let mut has_files = false;
        while let Some(entry) = entries.next_entry().await.unwrap() {
            if entry.file_type().await.unwrap().is_dir() {
                continue;
            }
            has_files = true;
            common_telemetry::warn!(
                "Found remaining temporary file in atomic dir: {}",
                entry.path().display()
            );
        }

        assert!(!has_files);
    }

    #[tokio::test]
    async fn test_download_if_absent_skips_when_cached() {
        let mut env = TestEnv::new().await;
        let remote_store = env.init_object_store_manager();

        let local_dir = create_temp_dir("");
        let local_store = new_fs_store(local_dir.path().to_str().unwrap());
        let write_cache = env
            .create_write_cache(local_store.clone(), ReadableSize::mb(10))
            .await;

        let region_id = RegionId::new(1024, 1);
        let file_id = FileId::random();
        let key = IndexKey::new(region_id, file_id, FileType::Parquet);
        write_cache.file_cache().put(key, IndexValue::new(1)).await;

        let downloaded =
            download_if_absent(&write_cache, key, "missing/path.parquet", &remote_store, 1)
                .await
                .unwrap();

        assert!(!downloaded);
    }

    #[tokio::test]
    async fn test_download_if_absent_downloads_when_missing() {
        let mut env = TestEnv::new().await;
        let remote_store = env.init_object_store_manager();

        let local_dir = create_temp_dir("");
        let local_store = new_fs_store(local_dir.path().to_str().unwrap());
        let write_cache = env
            .create_write_cache(local_store.clone(), ReadableSize::mb(10))
            .await;

        let region_id = RegionId::new(1024, 2);
        let file_id = FileId::random();
        let key = IndexKey::new(region_id, file_id, FileType::Parquet);
        let remote_path = format!("download-if-absent/{file_id}.parquet");
        let remote_data = Bytes::from_static(b"download-if-absent-test");
        remote_store
            .write(&remote_path, remote_data.clone())
            .await
            .unwrap();

        let downloaded = download_if_absent(
            &write_cache,
            key,
            &remote_path,
            &remote_store,
            remote_data.len() as u64,
        )
        .await
        .unwrap();

        assert!(downloaded);
        assert!(write_cache.file_cache().contains_key(&key));

        let cached_data = local_store
            .read(&write_cache.file_cache().cache_file_path(key))
            .await
            .unwrap();
        assert_eq!(cached_data.to_vec(), remote_data.to_vec());
    }
}
