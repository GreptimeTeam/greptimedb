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

//! A cache for files.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use common_base::readable_size::ReadableSize;
use common_runtime::Runtime;
use common_telemetry::{debug, error, info, warn};
use futures::{AsyncWriteExt, FutureExt, TryStreamExt};
use moka::future::Cache;
use moka::notification::RemovalCause;
use moka::policy::EvictionPolicy;
use object_store::util::join_path;
use object_store::{ErrorKind, ObjectStore, Reader};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use snafu::ResultExt;
use store_api::storage::{FileId, RegionId};
use tokio::sync::mpsc::{Sender, UnboundedReceiver};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::access_layer::TempFileCleaner;
use crate::cache::cache_size::{
    disk_cache_bytes_per_unit, disk_cache_metric_bytes, disk_cache_weight,
};
use crate::cache::{
    CachedSstMeta, FILE_TYPE, INDEX_TYPE, SstMetaPreparation, decode_sst_meta, prepare_sst_meta,
};
use crate::error::{self, OpenDalSnafu, Result};
use crate::metrics::{
    CACHE_BYTES, CACHE_HIT, CACHE_MISS, WRITE_CACHE_DOWNLOAD_BYTES_TOTAL,
    WRITE_CACHE_DOWNLOAD_ELAPSED,
};
use crate::region::opener::RegionLoadCacheTask;
use crate::sst::parquet::helper::fetch_byte_ranges;
use crate::sst::parquet::metadata::MetadataLoader;
use crate::sst::parquet::reader::MetadataCacheMetrics;

/// Subdirectory of cached files for write.
///
/// This must contain three layers, corresponding to [`build_prometheus_metrics_layer`](object_store::layers::build_prometheus_metrics_layer).
const FILE_DIR: &str = "cache/object/write/";

/// Default percentage for index (puffin) cache (20% of total capacity).
pub(crate) const DEFAULT_INDEX_CACHE_PERCENT: u8 = 20;

/// Minimum capacity for each cache (512MB).
const MIN_CACHE_CAPACITY: u64 = 512 * 1024 * 1024;

/// Channel capacity for background download tasks.
const DOWNLOAD_TASK_CHANNEL_SIZE: usize = 64;

// Bound the payload retained by the queue separately from its task count.
pub(crate) const RANGE_WRITE_BUDGET: usize = 16 * 1024 * 1024;
// Charge small files for index and filesystem overhead to bound the entry count.
const MIN_RANGE_CHARGE: u64 = 64 * 1024;

enum Refill {
    Download(DownloadTask),
    Range {
        key: IndexKey,
        data: Bytes,
        _pin: crate::sst::file::FileHandle,
        _permit: OwnedSemaphorePermit,
    },
}

/// A task to download a file in the background.
struct DownloadTask {
    _pin: Option<crate::sst::file::FileHandle>,
    index_key: IndexKey,
    remote_path: String,
    remote_store: ObjectStore,
    file_size: u64,
}

/// Inner struct for FileCache that can be used in spawned tasks.
#[derive(Debug)]
struct FileCacheInner {
    /// Local store to cache files.
    local_store: ObjectStore,
    /// Index to track cached Parquet files.
    parquet_index: FileCacheIndex,
    /// Index to track cached Puffin files.
    puffin_index: FileCacheIndex,
}

#[derive(Debug)]
struct FileCacheIndex {
    cache: Cache<IndexKey, IndexValue>,
    bytes_per_unit: u64,
}

impl FileCacheIndex {
    fn can_fit(&self, size: u64, used_weight: u64) -> bool {
        let capacity = self.cache.policy().max_capacity().unwrap_or(0);
        capacity != 0
            && u64::from(disk_cache_weight(size, self.bytes_per_unit))
                <= capacity.saturating_sub(used_weight)
    }

    /// Accounts for the file before inserting, since Moka may evict during insertion.
    async fn insert(&self, key: IndexKey, value: IndexValue, store: &ObjectStore) {
        CACHE_BYTES
            .with_label_values(&[key.file_type.metric_label()])
            .add(disk_cache_metric_bytes(value.file_size));
        // Moka skips insertion and notification when its capacity is zero.
        if self.cache.policy().max_capacity() == Some(0) {
            delete_cached_file(store, key, value).await;
        } else {
            self.cache.insert(key, value).await;
        }
    }
}

impl FileCacheInner {
    /// Returns the appropriate memory index for the given file type.
    fn index(&self, file_type: FileType) -> &FileCacheIndex {
        match file_type {
            FileType::Parquet | FileType::ParquetRange(..) | FileType::Samples(_) => {
                &self.parquet_index
            }
            FileType::Puffin(_) | FileType::Series(_) => &self.puffin_index,
        }
    }

    fn memory_index(&self, file_type: FileType) -> &Cache<IndexKey, IndexValue> {
        &self.index(file_type).cache
    }

    /// Returns the cache file path for the key.
    fn cache_file_path(&self, key: IndexKey) -> String {
        cache_file_path(FILE_DIR, key)
    }

    /// Registers a file already written to its final cache path.
    async fn put(&self, key: IndexKey, value: IndexValue) {
        let index = self.index(key.file_type);
        index.insert(key, value, &self.local_store).await;
        index.cache.run_pending_tasks().await;
    }

    /// Recovers the index from local store.
    async fn recover(&self, modified_before: Option<SystemTime>) -> Result<()> {
        let now = Instant::now();
        let mut lister = self
            .local_store
            .lister_with(FILE_DIR)
            .await
            .context(OpenDalSnafu)?;
        let (mut total_size, mut total_keys) = (0u128, 0);
        while let Some(entry) = lister.try_next().await.context(OpenDalSnafu)? {
            if !entry.metadata().is_file() {
                continue;
            }
            let Some(key) = parse_index_key(entry.name()) else {
                continue;
            };

            let index = self.index(key.file_type);
            if index.cache.contains_key(&key) {
                continue;
            }
            let metadata = match self.local_store.stat(entry.path()).await {
                Ok(meta) => meta,
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                Err(error) => return Err(error).context(OpenDalSnafu),
            };
            if let Some(cutoff) = modified_before
                && !metadata
                    .last_modified()
                    .is_some_and(|modified| SystemTime::from(modified) < cutoff)
            {
                continue;
            }
            let file_size = metadata.content_length();
            index
                .insert(key, IndexValue { file_size }, &self.local_store)
                .await;
            total_size += u128::from(file_size);
            total_keys += 1;
        }

        let parquet_index = &self.parquet_index.cache;
        let puffin_index = &self.puffin_index.cache;
        parquet_index.run_pending_tasks().await;
        puffin_index.run_pending_tasks().await;
        info!(
            "Recovered file cache, num_keys: {}, num_bytes: {}, parquet(count: {}, weight: {}), puffin(count: {}, weight: {}), cost: {:?}",
            total_keys,
            total_size,
            parquet_index.entry_count(),
            parquet_index.weighted_size(),
            puffin_index.entry_count(),
            puffin_index.weighted_size(),
            now.elapsed()
        );
        Ok(())
    }

    /// Downloads a file without cleaning up on error.
    async fn download_without_cleaning(
        &self,
        index_key: IndexKey,
        remote_path: &str,
        remote_store: &ObjectStore,
        file_size: u64,
        concurrency: usize,
    ) -> Result<()> {
        const DOWNLOAD_READER_CHUNK_SIZE: ReadableSize = ReadableSize::mb(8);

        let file_type = index_key.file_type;
        let timer = WRITE_CACHE_DOWNLOAD_ELAPSED
            .with_label_values(&[match file_type {
                FileType::Parquet | FileType::ParquetRange(..) => "download_parquet",
                FileType::Series(_) => "download_series",
                FileType::Samples(_) => "download_samples",
                FileType::Puffin { .. } => "download_puffin",
            }])
            .start_timer();

        let reader = remote_store
            .reader_with(remote_path)
            .concurrent(concurrency)
            .chunk(DOWNLOAD_READER_CHUNK_SIZE.as_bytes() as usize)
            .await
            .context(error::OpenDalSnafu)?
            .into_futures_async_read(0..file_size)
            .await
            .context(error::OpenDalSnafu)?;

        let cache_path = self.cache_file_path(index_key);
        let mut writer = self
            .local_store
            .writer(&cache_path)
            .await
            .context(error::OpenDalSnafu)?
            .into_futures_async_write();

        let region_id = index_key.region_id;
        let file_id = index_key.file_id;
        let bytes_written =
            futures::io::copy(reader, &mut writer)
                .await
                .context(error::DownloadSnafu {
                    region_id,
                    file_id,
                    file_type,
                })?;
        writer.close().await.context(error::DownloadSnafu {
            region_id,
            file_id,
            file_type,
        })?;

        WRITE_CACHE_DOWNLOAD_BYTES_TOTAL.inc_by(bytes_written);

        let elapsed = timer.stop_and_record();
        debug!(
            "Successfully download file '{}' to local '{}', file size: {}, region: {}, cost: {:?}s",
            remote_path, cache_path, bytes_written, region_id, elapsed,
        );

        let index_value = IndexValue {
            file_size: bytes_written,
        };
        self.put(index_key, index_value).await;
        Ok(())
    }

    /// Downloads a file from remote store to local cache if it fits the selected cache.
    async fn download(
        &self,
        index_key: IndexKey,
        remote_path: &str,
        remote_store: &ObjectStore,
        file_size: u64,
        concurrency: usize,
    ) -> Result<bool> {
        if !self.index(index_key.file_type).can_fit(file_size, 0) {
            return Ok(false);
        }

        if let Err(e) = self
            .download_without_cleaning(index_key, remote_path, remote_store, file_size, concurrency)
            .await
        {
            error!(e; "Failed to download file '{}' for region {}", remote_path, index_key.region_id);

            let filename = index_key.to_string();
            TempFileCleaner::clean_atomic_dir_files(&self.local_store, &[&filename]).await;

            return Err(e);
        }

        Ok(true)
    }

    /// Checks if the key is in the file cache.
    fn contains_key(&self, key: &IndexKey) -> bool {
        self.memory_index(key.file_type).contains_key(key)
    }
}

/// A file cache manages files on local store and evict files based
/// on size.
#[derive(Debug, Clone)]
pub(crate) struct FileCache {
    /// Inner cache state shared with background worker.
    inner: Arc<FileCacheInner>,
    /// Channel for background download tasks. None if background worker is disabled.
    download_task_tx: Option<Sender<Refill>>,
    range_budget: Arc<Semaphore>,
}

pub(crate) type FileCacheRef = Arc<FileCache>;

impl FileCache {
    /// Splits the configured total capacity between parquet and puffin caches
    /// without exceeding the requested overall budget.
    fn split_cache_capacities(total_capacity: u64, index_percent: u8) -> (u64, u64) {
        let desired_puffin_capacity =
            (u128::from(total_capacity) * u128::from(index_percent) / 100) as u64;
        let min_cache_capacity = MIN_CACHE_CAPACITY.min(total_capacity / 2);
        let puffin_capacity =
            desired_puffin_capacity.clamp(min_cache_capacity, total_capacity - min_cache_capacity);
        let parquet_capacity = total_capacity - puffin_capacity;
        (parquet_capacity, puffin_capacity)
    }

    /// Creates a new file cache.
    pub(crate) fn new(
        local_store: ObjectStore,
        capacity: ReadableSize,
        ttl: Option<Duration>,
        index_cache_percent: Option<u8>,
        enable_background_worker: bool,
    ) -> FileCache {
        // Validate and use the provided percent or default
        let index_percent = index_cache_percent
            .filter(|&percent| percent > 0 && percent < 100)
            .unwrap_or(DEFAULT_INDEX_CACHE_PERCENT);
        let total_capacity = capacity.as_bytes();

        let (parquet_capacity, puffin_capacity) =
            Self::split_cache_capacities(total_capacity, index_percent);

        info!(
            "Initializing file cache with index_percent: {}%, total_capacity: {}, parquet_capacity: {}, puffin_capacity: {}",
            index_percent,
            ReadableSize(total_capacity),
            ReadableSize(parquet_capacity),
            ReadableSize(puffin_capacity)
        );

        let parquet_index = Self::build_cache(local_store.clone(), parquet_capacity, ttl);
        let puffin_index = Self::build_cache(local_store.clone(), puffin_capacity, ttl);

        // Create inner cache shared with background worker
        let inner = Arc::new(FileCacheInner {
            local_store,
            parquet_index,
            puffin_index,
        });

        // Only create channel and spawn worker if background download is enabled
        let download_task_tx = if enable_background_worker {
            let (tx, rx) = tokio::sync::mpsc::channel(DOWNLOAD_TASK_CHANNEL_SIZE);
            Self::spawn_download_worker(inner.clone(), rx);
            Some(tx)
        } else {
            None
        };

        FileCache {
            inner,
            download_task_tx,
            range_budget: Arc::new(Semaphore::new(RANGE_WRITE_BUDGET)),
        }
    }

    /// Spawns a background worker to process download tasks.
    fn spawn_download_worker(
        inner: Arc<FileCacheInner>,
        mut download_task_rx: tokio::sync::mpsc::Receiver<Refill>,
    ) {
        tokio::spawn(async move {
            info!("Background download worker started");
            while let Some(task) = download_task_rx.recv().await {
                let task = match task {
                    Refill::Download(task) => task,
                    Refill::Range {
                        key,
                        data,
                        _pin,
                        _permit,
                    } => {
                        if !inner.contains_key(&key) {
                            let file_size = data.len() as u64;
                            let path = inner.cache_file_path(key);
                            match inner.local_store.write(&path, data).await {
                                Ok(_) => inner.put(key, IndexValue { file_size }).await,
                                Err(e) => warn!(e; "Failed to cache Parquet range {}", path),
                            }
                        }
                        continue;
                    }
                };
                // Check if the file is already in the cache
                if inner.contains_key(&task.index_key) {
                    debug!(
                        "Skipping background download for region {}, file {} - already in cache",
                        task.index_key.region_id, task.index_key.file_id
                    );
                    continue;
                }

                // Ignores background download errors.
                let _ = inner
                    .download(
                        task.index_key,
                        &task.remote_path,
                        &task.remote_store,
                        task.file_size,
                        1, // Background downloads use concurrency=1
                    )
                    .await;
            }
            info!("Background download worker stopped");
        });
    }

    /// Builds a cache for a specific file type.
    fn build_cache(
        local_store: ObjectStore,
        capacity: u64,
        ttl: Option<Duration>,
    ) -> FileCacheIndex {
        let bytes_per_unit = disk_cache_bytes_per_unit(capacity);
        let mut builder = Cache::builder()
            .support_invalidation_closures()
            .eviction_policy(EvictionPolicy::lru())
            .weigher(move |key: &IndexKey, value: &IndexValue| {
                disk_cache_weight(key.cache_charge(value.file_size), bytes_per_unit)
            })
            .max_capacity(capacity / bytes_per_unit)
            .async_eviction_listener(move |key, value, cause| {
                let store = local_store.clone();
                async move {
                    if cause == RemovalCause::Replaced {
                        CACHE_BYTES
                            .with_label_values(&[key.file_type.metric_label()])
                            .sub(disk_cache_metric_bytes(value.file_size));
                    } else {
                        delete_cached_file(&store, *key, value).await;
                    }
                }
                .boxed()
            });
        if let Some(ttl) = ttl {
            builder = builder.time_to_idle(ttl);
        }
        FileCacheIndex {
            cache: builder.build(),
            bytes_per_unit,
        }
    }

    /// Puts a file into the cache index.
    ///
    /// The `WriteCache` should ensure the file is in the correct path.
    pub(crate) async fn put(&self, key: IndexKey, value: IndexValue) {
        self.inner.put(key, value).await
    }

    pub(crate) async fn get(&self, key: IndexKey) -> Option<IndexValue> {
        self.inner.memory_index(key.file_type).get(&key).await
    }

    /// Reads a file from the cache.
    #[allow(unused)]
    pub(crate) async fn reader(&self, key: IndexKey) -> Option<Reader> {
        // We must use `get()` to update the estimator of the cache.
        // See https://docs.rs/moka/latest/moka/future/struct.Cache.html#method.contains_key
        let index = self.inner.memory_index(key.file_type);
        if index.get(&key).await.is_none() {
            CACHE_MISS
                .with_label_values(&[key.file_type.metric_label()])
                .inc();
            return None;
        }

        let file_path = self.inner.cache_file_path(key);
        match self.get_reader(&file_path).await {
            Ok(Some(reader)) => {
                CACHE_HIT
                    .with_label_values(&[key.file_type.metric_label()])
                    .inc();
                return Some(reader);
            }
            Err(e) => {
                if e.kind() != ErrorKind::NotFound {
                    warn!(e; "Failed to get file for key {:?}", key);
                }
            }
            Ok(None) => {}
        }

        // We removes the file from the index.
        index.remove(&key).await;
        CACHE_MISS
            .with_label_values(&[key.file_type.metric_label()])
            .inc();
        None
    }

    fn admits_range(range: &Range<u64>) -> bool {
        (1..=RANGE_WRITE_BUDGET as u64).contains(&range.end.saturating_sub(range.start))
    }

    /// Reuse decoder bytes without a second remote read.
    pub(crate) fn refill_ranges(
        &self,
        file: &crate::sst::file::FileHandle,
        ranges: &[Range<u64>],
        data: &[Bytes],
    ) {
        let Some(tx) = &self.download_task_tx else {
            return;
        };
        let key = IndexKey::new(
            file.region_id(),
            file.file_id().file_id(),
            FileType::Parquet,
        );
        let size = file.meta_ref().file_size;
        if size <= MIN_RANGE_CHARGE || self.contains_key(&key) {
            return;
        }
        for (range, bytes) in ranges.iter().zip(data) {
            let key = IndexKey {
                file_type: FileType::ParquetRange(range.start, range.end),
                ..key
            };
            if !Self::admits_range(range)
                || range.end > size
                || range.end.checked_sub(range.start) != Some(bytes.len() as u64)
                || !self.can_retain(key, bytes.len() as u64)
                || self.contains_key(&key)
            {
                continue;
            }
            let Ok(permit) = self
                .range_budget
                .clone()
                .try_acquire_many_owned(key.cache_charge(bytes.len() as u64) as u32)
            else {
                continue;
            };
            let Ok(slot) = tx.try_reserve() else {
                break;
            };
            slot.send(Refill::Range {
                key,
                data: Bytes::copy_from_slice(bytes),
                _pin: file.clone(),
                _permit: permit,
            });
        }
    }

    /// Return exact hits with their original positions, including repeated ranges.
    pub(crate) async fn read_parquet_ranges(
        &self,
        key: IndexKey,
        ranges: &[Range<u64>],
    ) -> Vec<(usize, Bytes)> {
        let mut hits = Vec::new();
        for (position, range) in ranges.iter().enumerate() {
            if !Self::admits_range(range) {
                continue;
            }
            let key = IndexKey {
                file_type: FileType::ParquetRange(range.start, range.end),
                ..key
            };
            let Some(value) = self.get(key).await else {
                continue;
            };
            match self
                .inner
                .local_store
                .read(&self.cache_file_path(key))
                .await
            {
                Ok(data)
                    if data.len() as u64 == value.file_size
                        && range.end - range.start == value.file_size =>
                {
                    hits.push((position, data.to_bytes()));
                }
                _ => {
                    self.inner.parquet_index.cache.remove(&key).await;
                }
            }
        }
        if hits.len() == ranges.len() {
            CACHE_HIT.with_label_values(&[FILE_TYPE]).inc();
        } else {
            CACHE_MISS.with_label_values(&[FILE_TYPE]).inc();
        }
        hits
    }

    /// Reads ranges from the cache.
    pub(crate) async fn read_ranges(
        &self,
        key: IndexKey,
        ranges: &[Range<u64>],
    ) -> Option<Vec<Bytes>> {
        let index = self.inner.memory_index(key.file_type);
        if index.get(&key).await.is_none() {
            CACHE_MISS
                .with_label_values(&[key.file_type.metric_label()])
                .inc();
            return None;
        }

        let file_path = self.inner.cache_file_path(key);
        // In most cases, it will use blocking read,
        // because FileCache is normally based on local file system, which supports blocking read.
        // The samples reader coalesces and reserves its own I/O windows.
        let bytes_result = if matches!(key.file_type, FileType::Samples(_)) {
            crate::sst::parquet::helper::fetch_byte_ranges_with_gap(
                &file_path,
                self.inner.local_store.clone(),
                ranges,
                0,
            )
            .await
        } else {
            fetch_byte_ranges(&file_path, self.inner.local_store.clone(), ranges).await
        };
        match bytes_result {
            Ok(bytes)
                if bytes.len() == ranges.len()
                    && bytes
                        .iter()
                        .zip(ranges)
                        .all(|(b, r)| b.len() as u64 == r.end - r.start) =>
            {
                CACHE_HIT
                    .with_label_values(&[key.file_type.metric_label()])
                    .inc();
                Some(bytes)
            }
            result => {
                if let Err(e) = result
                    && e.kind() != ErrorKind::NotFound
                {
                    warn!(e; "Failed to get file for key {:?}", key);
                }

                // We removes the file from the index.
                index.remove(&key).await;
                CACHE_MISS
                    .with_label_values(&[key.file_type.metric_label()])
                    .inc();
                None
            }
        }
    }

    /// Removes a file from the cache explicitly.
    /// It always tries to remove the file from the local store because we may not have the file
    /// in the memory index if upload is failed.
    pub(crate) async fn remove(&self, key: IndexKey) {
        if key.file_type == FileType::Parquet
            && let Err(e) = self
                .inner
                .parquet_index
                .cache
                .invalidate_entries_if(move |k, _| {
                    k.file_id == key.file_id
                        && k.region_id == key.region_id
                        && matches!(k.file_type, FileType::ParquetRange(..))
                })
        {
            warn!("Failed to invalidate Parquet ranges for {key}: {e:?}");
        }

        let file_path = self.inner.cache_file_path(key);
        self.inner.memory_index(key.file_type).remove(&key).await;
        // Always delete the file from the local store.
        if let Err(e) = self.inner.local_store.delete(&file_path).await {
            warn!(e; "Failed to delete a cached file {}", file_path);
        }
    }

    /// Recovers the index from local store.
    ///
    /// If `task_receiver` is provided, spawns a background task after recovery
    /// to process `RegionLoadCacheTask` messages for loading files into the cache.
    pub(crate) async fn recover(
        &self,
        sync: bool,
        task_receiver: Option<UnboundedReceiver<RegionLoadCacheTask>>,
    ) {
        // Capture the cutoff before serving writes. Leave room for filesystems
        // that round modification timestamps down (FAT has two-second resolution).
        let modified_before = (!sync).then(|| SystemTime::now() - Duration::from_secs(2));
        let moved_self = self.clone();
        let handle = tokio::spawn(async move {
            if let Err(err) = moved_self.inner.recover(modified_before).await {
                error!(err; "Failed to recover file cache.")
            }

            // Spawns background task to process region load cache tasks after recovery.
            // So it won't block the recovery when `sync` is true.
            if let Some(mut receiver) = task_receiver {
                info!("Spawning background task for processing region load cache tasks");
                tokio::spawn(async move {
                    while let Some(task) = receiver.recv().await {
                        task.fill_cache(&moved_self).await;
                    }
                    info!("Background task for processing region load cache tasks stopped");
                });
            }
        });

        if sync {
            let _ = handle.await;
        }
    }

    /// Returns the cache file path for the key.
    pub(crate) fn cache_file_path(&self, key: IndexKey) -> String {
        self.inner.cache_file_path(key)
    }

    /// Returns the local store of the file cache.
    pub(crate) fn local_store(&self) -> ObjectStore {
        self.inner.local_store.clone()
    }

    /// Get the parquet metadata in file cache.
    /// If the file is not in the cache or fail to load metadata, return None.
    pub(crate) async fn get_parquet_meta_data(
        &self,
        key: IndexKey,
        cache_metrics: &mut MetadataCacheMetrics,
        page_index_policy: PageIndexPolicy,
    ) -> Option<ParquetMetaData> {
        // Check if file cache contains the key
        if let Some(index_value) = self.inner.parquet_index.cache.get(&key).await {
            // Load metadata from file cache
            let local_store = self.local_store();
            let file_path = self.inner.cache_file_path(key);
            let file_size = index_value.file_size;
            let mut metadata_loader = MetadataLoader::new(local_store, &file_path, file_size);
            metadata_loader.with_page_index_policy(page_index_policy);

            match metadata_loader.load(cache_metrics).await {
                Ok(metadata) => {
                    CACHE_HIT
                        .with_label_values(&[key.file_type.metric_label()])
                        .inc();
                    Some(metadata)
                }
                Err(e) => {
                    if !e.is_object_not_found() {
                        warn!(
                            e; "Failed to get parquet metadata for key {:?}",
                            key
                        );
                    }
                    // We removes the file from the index.
                    self.inner.parquet_index.cache.remove(&key).await;
                    CACHE_MISS
                        .with_label_values(&[key.file_type.metric_label()])
                        .inc();
                    None
                }
            }
        } else {
            CACHE_MISS
                .with_label_values(&[key.file_type.metric_label()])
                .inc();
            None
        }
    }

    /// Get fused SST metadata from the file cache.
    /// If the file is not in the cache, or metadata loading/decoding fails, return None.
    /// Compact cache encoding failures return decoded-only metadata to the caller.
    pub(crate) async fn get_sst_meta_data(
        &self,
        key: IndexKey,
        cache_metrics: &mut MetadataCacheMetrics,
        page_index_policy: PageIndexPolicy,
        runtime: &Runtime,
    ) -> Option<SstMetaPreparation> {
        let file_path = self.inner.cache_file_path(key);
        let metadata = self
            .get_parquet_meta_data(key, cache_metrics, page_index_policy)
            .await?;
        match prepare_sst_meta(&file_path, metadata, None, page_index_policy, runtime).await {
            Ok(metadata) => Some(metadata),
            Err(err) => {
                CACHE_MISS
                    .with_label_values(&[key.file_type.metric_label()])
                    .inc();
                warn!(
                    err; "Failed to prepare cached parquet metadata for key {:?}",
                    key
                );
                None
            }
        }
    }

    /// Gets decoded SST metadata without preparing an in-memory cache entry.
    pub(crate) async fn get_decoded_sst_meta_data(
        &self,
        key: IndexKey,
        cache_metrics: &mut MetadataCacheMetrics,
        page_index_policy: PageIndexPolicy,
        runtime: &Runtime,
    ) -> Option<Arc<CachedSstMeta>> {
        let file_path = self.inner.cache_file_path(key);
        let metadata = self
            .get_parquet_meta_data(key, cache_metrics, page_index_policy)
            .await?;
        match decode_sst_meta(&file_path, metadata, None, page_index_policy, runtime).await {
            Ok(metadata) => Some(metadata),
            Err(err) => {
                CACHE_MISS
                    .with_label_values(&[key.file_type.metric_label()])
                    .inc();
                warn!(
                    err; "Failed to decode cached parquet metadata for key {:?}",
                    key
                );
                None
            }
        }
    }

    async fn get_reader(&self, file_path: &str) -> object_store::Result<Option<Reader>> {
        if self.inner.local_store.exists(file_path).await? {
            Ok(Some(self.inner.local_store.reader(file_path).await?))
        } else {
            Ok(None)
        }
    }

    /// Checks if the key is in the file cache.
    pub(crate) fn contains_key(&self, key: &IndexKey) -> bool {
        self.inner.contains_key(key)
    }

    /// Checks whether the file fits on its own in the selected cache.
    fn can_retain(&self, key: IndexKey, size: u64) -> bool {
        self.inner
            .index(key.file_type)
            .can_fit(key.cache_charge(size), 0)
    }

    /// Checks whether a preload fits without evicting an existing entry.
    pub(crate) fn can_preload(&self, key: IndexKey, size: u64) -> bool {
        let index = self.inner.index(key.file_type);
        index.can_fit(size, index.cache.weighted_size())
    }

    /// Downloads the target file into write cache only when it is not cached.
    ///
    /// Returns whether the download ran. Cached and oversized files are skipped.
    pub(crate) async fn download_if_absent(
        &self,
        index_key: IndexKey,
        remote_path: &str,
        remote_store: &ObjectStore,
        file_size: u64,
    ) -> Result<bool> {
        if self.contains_key(&index_key) {
            debug!(
                "Skip downloading file already in write cache, region: {}, file: {}",
                index_key.region_id, index_key.file_id
            );
            return Ok(false);
        }

        self.download(index_key, remote_path, remote_store, file_size)
            .await
    }

    /// Downloads a file in `remote_path` from the remote object store to the local cache
    /// (specified by `index_key`). Returns false if the file exceeds the cache budget.
    pub(crate) async fn download(
        &self,
        index_key: IndexKey,
        remote_path: &str,
        remote_store: &ObjectStore,
        file_size: u64,
    ) -> Result<bool> {
        self.inner
            .download(index_key, remote_path, remote_store, file_size, 8) // Foreground uses concurrency=8
            .await
    }

    /// Downloads a file in `remote_path` from the remote object store to the local cache
    /// (specified by `index_key`) in the background. Errors are logged but not returned.
    ///
    /// This method attempts to send a download task to the background worker.
    /// If the channel is full, the task is silently dropped.
    pub(crate) fn maybe_download_background(
        &self,
        index_key: IndexKey,
        remote_path: String,
        remote_store: ObjectStore,
        file_size: u64,
    ) {
        // For larger SSTs, wait for the decoder to identify the bytes it needs.
        if index_key.file_type == FileType::Parquet && file_size > MIN_RANGE_CHARGE {
            return;
        }
        self.queue_download(index_key, remote_path, remote_store, file_size, None);
    }

    pub(crate) fn queue_download(
        &self,
        index_key: IndexKey,
        remote_path: String,
        remote_store: ObjectStore,
        file_size: u64,
        pin: Option<crate::sst::file::FileHandle>,
    ) {
        // Do nothing if background worker is disabled (channel is None)
        let Some(tx) = &self.download_task_tx else {
            return;
        };

        if !self.can_retain(index_key, file_size) {
            return;
        }
        let task = DownloadTask {
            _pin: pin,
            index_key,
            remote_path,
            remote_store,
            file_size,
        };

        // Try to send the task; if the channel is full, just drop it
        if let Err(e) = tx.try_send(Refill::Download(task)) {
            debug!(
                "Failed to queue background download task for region {}, file {}: {:?}",
                index_key.region_id, index_key.file_id, e
            );
        }
    }
}

/// Key of file cache index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IndexKey {
    pub region_id: RegionId,
    pub file_id: FileId,
    pub file_type: FileType,
}

impl IndexKey {
    fn cache_charge(&self, size: u64) -> u64 {
        match self.file_type {
            FileType::ParquetRange(..) => size.max(MIN_RANGE_CHARGE),
            _ => size,
        }
    }

    /// Narthex objects are in part-ID order.
    pub(crate) fn narthex_objects(
        file: &crate::sst::file::FileMeta,
        region_dir: &str,
    ) -> Vec<(Self, String, u64)> {
        let Some(objects) = file.narthex_objects(region_dir) else {
            return Vec::new();
        };
        objects
            .into_iter()
            .enumerate()
            .map(|(i, (path, size))| {
                let part = i as u32;
                let kind = match &file.format {
                    crate::sst::file::FileFormat::NarthexSamples(_) => FileType::Samples(part),
                    crate::sst::file::FileFormat::NarthexSeriesIndex(_) => FileType::Series(part),
                    _ => unreachable!(),
                };
                (Self::new(file.region_id, file.file_id, kind), path, size)
            })
            .collect()
    }

    /// Creates a new index key.
    pub fn new(region_id: RegionId, file_id: FileId, file_type: FileType) -> IndexKey {
        IndexKey {
            region_id,
            file_id,
            file_type,
        }
    }
}

impl fmt::Display for IndexKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}.{}.{}",
            self.region_id.as_u64(),
            self.file_id,
            self.file_type
        )
    }
}

/// Type of the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FileType {
    /// Parquet file.
    Parquet,
    /// Local cache entry for a half-open interval in an immutable Parquet file.
    ParquetRange(u64, u64),
    /// Puffin file.
    Puffin(u64),
    /// Immutable numbered Narthex part.
    Series(u32),
    Samples(u32),
}

impl From<crate::sst::location::SstObjectType> for FileType {
    fn from(kind: crate::sst::location::SstObjectType) -> Self {
        match kind {
            crate::sst::location::SstObjectType::Parquet => Self::Parquet,
            crate::sst::location::SstObjectType::Puffin(version) => Self::Puffin(version),
        }
    }
}

impl fmt::Display for FileType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FileType::Samples(part) => write!(f, "{part}.samples"),
            FileType::Series(part) => write!(f, "{part}.series"),
            FileType::Parquet => write!(f, "parquet"),
            FileType::ParquetRange(start, end) => write!(f, "{start}-{end}.range"),
            FileType::Puffin(version) => write!(f, "{}.puffin", version),
        }
    }
}

impl FileType {
    /// Parses the file type from string.
    pub(crate) fn parse(s: &str) -> Option<FileType> {
        if let Some(range) = s.strip_suffix(".range") {
            let (start, end) = range.split_once('-')?;
            let (start, end) = (start.parse().ok()?, end.parse().ok()?);
            return (start < end).then_some(Self::ParquetRange(start, end));
        }
        if let Some(part) = s.strip_suffix(".series") {
            return part.parse().ok().map(Self::Series);
        }
        if let Some(part) = s.strip_suffix(".samples") {
            return part.parse().ok().map(Self::Samples);
        }
        crate::sst::location::SstObjectType::parse(s).map(Self::from)
    }

    /// Returns the metric label for this file type.
    fn metric_label(&self) -> &'static str {
        match self {
            FileType::Parquet | FileType::ParquetRange(..) | FileType::Samples(_) => FILE_TYPE,
            FileType::Puffin(_) | FileType::Series(_) => INDEX_TYPE,
        }
    }
}

/// An entity that describes the file in the file cache.
///
/// It should only keep minimal information needed by the cache.
#[derive(Debug, Clone)]
pub(crate) struct IndexValue {
    /// Size of the file in bytes.
    pub(crate) file_size: u64,
}

/// Removes an evicted file and accounts for its bytes when deletion succeeds.
async fn delete_cached_file(store: &ObjectStore, key: IndexKey, value: IndexValue) {
    let file_path = cache_file_path(FILE_DIR, key);
    match store.delete(&file_path).await {
        Ok(()) => {
            CACHE_BYTES
                .with_label_values(&[key.file_type.metric_label()])
                .sub(disk_cache_metric_bytes(value.file_size));
        }
        Err(error) => {
            warn!(error; "Failed to delete cached file {} for region {}", file_path, key.region_id);
        }
    }
}

/// Generates the path to the cached file.
///
/// The file name format is `{region_id}.{file_id}.{file_type}`
fn cache_file_path(cache_file_dir: &str, key: IndexKey) -> String {
    join_path(cache_file_dir, &key.to_string())
}

/// Parses the key from a cache filename.
fn parse_index_key(name: &str) -> Option<IndexKey> {
    let mut split = name.splitn(3, '.');
    let region_id = split.next().and_then(|s| {
        let id = s.parse::<u64>().ok()?;
        Some(RegionId::from_u64(id))
    })?;
    let file_id = split.next().and_then(|s| FileId::parse_str(s).ok())?;
    let file_type = split.next().and_then(FileType::parse)?;
    Some(IndexKey::new(region_id, file_id, file_type))
}

#[cfg(test)]
mod tests {
    use common_test_util::temp_dir::create_temp_dir;
    use object_store::services::Fs;

    use super::*;

    fn new_fs_store(path: &str) -> ObjectStore {
        let builder = Fs::default().root(path);
        ObjectStore::new(builder).unwrap()
    }

    #[tokio::test]
    async fn test_file_cache_ttl() {
        let dir = create_temp_dir("");
        let local_store = new_fs_store(dir.path().to_str().unwrap());

        let cache = FileCache::new(
            local_store.clone(),
            ReadableSize::mb(10),
            Some(Duration::from_millis(10)),
            None,
            true, // enable_background_worker
        );
        let region_id = RegionId::new(2000, 0);
        let file_id = FileId::random();
        let key = IndexKey::new(region_id, file_id, FileType::Parquet);
        let file_path = cache.cache_file_path(key);

        // Get an empty file.
        assert!(cache.reader(key).await.is_none());

        // Write a file.
        local_store
            .write(&file_path, b"hello".as_slice())
            .await
            .unwrap();

        // Add to the cache.
        cache
            .put(
                IndexKey::new(region_id, file_id, FileType::Parquet),
                IndexValue { file_size: 5 },
            )
            .await;

        let exist = cache.reader(key).await;
        assert!(exist.is_some());
        tokio::time::sleep(Duration::from_millis(15)).await;
        cache.inner.parquet_index.cache.run_pending_tasks().await;
        let non = cache.reader(key).await;
        assert!(non.is_none());
    }

    #[tokio::test]
    async fn test_file_cache_basic() {
        let dir = create_temp_dir("");
        let local_store = new_fs_store(dir.path().to_str().unwrap());

        let cache = FileCache::new(
            local_store.clone(),
            ReadableSize::mb(10),
            None,
            None,
            true, // enable_background_worker
        );
        let region_id = RegionId::new(2000, 0);
        let file_id = FileId::random();
        let key = IndexKey::new(region_id, file_id, FileType::Parquet);
        let file_path = cache.cache_file_path(key);

        // Get an empty file.
        assert!(cache.reader(key).await.is_none());

        // Write a file.
        local_store
            .write(&file_path, b"hello".as_slice())
            .await
            .unwrap();
        // Add to the cache.
        cache
            .put(
                IndexKey::new(region_id, file_id, FileType::Parquet),
                IndexValue { file_size: 5 },
            )
            .await;

        // Read file content.
        let reader = cache.reader(key).await.unwrap();
        let buf = reader.read(..).await.unwrap().to_vec();
        assert_eq!("hello", String::from_utf8(buf).unwrap());

        // Get weighted size.
        cache.inner.parquet_index.cache.run_pending_tasks().await;
        assert_eq!(5, cache.inner.parquet_index.cache.weighted_size());

        // Remove the file.
        cache.remove(key).await;
        assert!(cache.reader(key).await.is_none());

        // Ensure all pending tasks of the moka cache is done before assertion.
        cache.inner.parquet_index.cache.run_pending_tasks().await;

        // The file also not exists.
        assert!(!local_store.exists(&file_path).await.unwrap());
        assert_eq!(0, cache.inner.parquet_index.cache.weighted_size());
    }

    #[tokio::test]
    async fn test_file_cache_file_removed() {
        let dir = create_temp_dir("");
        let local_store = new_fs_store(dir.path().to_str().unwrap());

        let cache = FileCache::new(
            local_store.clone(),
            ReadableSize::mb(10),
            None,
            None,
            true, // enable_background_worker
        );
        let region_id = RegionId::new(2000, 0);
        let file_id = FileId::random();
        let key = IndexKey::new(region_id, file_id, FileType::Parquet);
        let file_path = cache.cache_file_path(key);

        // Write a file.
        local_store
            .write(&file_path, b"hello".as_slice())
            .await
            .unwrap();
        // Add to the cache.
        cache
            .put(
                IndexKey::new(region_id, file_id, FileType::Parquet),
                IndexValue { file_size: 5 },
            )
            .await;

        // Remove the file but keep the index.
        local_store.delete(&file_path).await.unwrap();

        // Reader is none.
        assert!(cache.reader(key).await.is_none());
        // Key is removed.
        assert!(!cache.inner.parquet_index.cache.contains_key(&key));
    }

    #[tokio::test]
    async fn parquet_ranges_survive_restart_without_becoming_complete_files() {
        use crate::sst::file::{FileHandle, FileMeta};
        use crate::test_util::new_noop_file_purger;

        let dir = create_temp_dir("");
        let store = new_fs_store(dir.path().to_str().unwrap());
        let cache = FileCache::new(store.clone(), ReadableSize::mb(2), None, None, true);
        let key = IndexKey::new(RegionId::new(2000, 0), FileId::random(), FileType::Parquet);
        let file = FileHandle::new(
            FileMeta {
                region_id: key.region_id,
                file_id: key.file_id,
                file_size: 2 << 20,
                ..Default::default()
            },
            new_noop_file_purger(),
        );
        let ranges = [0..65536, 131072..196608];
        let data = [Bytes::from(vec![1; 65536]), Bytes::from(vec![2; 65536])];
        assert!(!cache.can_preload(key, file.meta_ref().file_size));
        cache.refill_ranges(&file, &ranges, &data);
        // Acquiring the entire budget waits for both queued writes to finish.
        let permit = tokio::time::timeout(
            Duration::from_secs(5),
            cache.range_budget.acquire_many(RANGE_WRITE_BUDGET as u32),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            cache.read_parquet_ranges(key, &ranges).await,
            [(0, data[0].clone()), (1, data[1].clone())]
        );
        drop(permit);
        drop(cache);

        let cache = FileCache::new(store.clone(), ReadableSize::mb(2), None, None, false);
        cache.inner.recover(None).await.unwrap();
        assert!(!cache.contains_key(&key));
        assert_eq!(
            cache
                .read_parquet_ranges(key, &[ranges[1].clone(), ranges[0].clone()])
                .await,
            [(0, data[1].clone()), (1, data[0].clone())]
        );
        let other = IndexKey {
            region_id: RegionId::new(2001, 0),
            ..key
        };
        assert!(cache.read_parquet_ranges(other, &ranges).await.is_empty());

        let first = IndexKey {
            file_type: FileType::ParquetRange(0, 65536),
            ..key
        };
        store
            .write(&cache.cache_file_path(first), b"truncated".as_slice())
            .await
            .unwrap();
        assert_eq!(
            cache.read_parquet_ranges(key, &ranges).await,
            [(1, data[1].clone())]
        );
        assert!(!cache.contains_key(&first));
        cache.remove(key).await;
        assert!(
            cache
                .read_parquet_ranges(key, &ranges[1..])
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn test_file_cache_recovery_cutoff() {
        let dir = create_temp_dir("");
        let store = new_fs_store(dir.path().to_str().unwrap());
        let cache = FileCache::new(store.clone(), ReadableSize::mb(10), None, None, false);
        let region = RegionId::new(2000, 0);
        let old = IndexKey::new(region, FileId::random(), FileType::Parquet);
        let at_cutoff = IndexKey::new(region, FileId::random(), FileType::Parquet);
        let new = IndexKey::new(region, FileId::random(), FileType::Parquet);
        let cutoff = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        for (key, modified) in [
            (old, cutoff - Duration::from_secs(10)),
            (at_cutoff, cutoff),
            (new, cutoff + Duration::from_secs(10)),
        ] {
            let path = cache.cache_file_path(key);
            store.write(&path, b"data".as_slice()).await.unwrap();
            std::fs::File::options()
                .write(true)
                .open(dir.path().join(path))
                .unwrap()
                .set_modified(modified)
                .unwrap();
        }

        cache.inner.recover(Some(cutoff)).await.unwrap();
        assert!(cache.contains_key(&old));
        for key in [at_cutoff, new] {
            assert!(!cache.contains_key(&key));
            assert!(store.exists(&cache.cache_file_path(key)).await.unwrap());
        }

        cache.recover(true, None).await;
        assert!(cache.contains_key(&at_cutoff));
        assert!(cache.contains_key(&new));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_file_cache_recovers_large_parts_with_separate_budgets() {
        let dir = create_temp_dir("");
        let store = new_fs_store(dir.path().to_str().unwrap());
        let cache = FileCache::new(
            store.clone(),
            ReadableSize::mb(12800),
            None,
            Some(40),
            false,
        );
        let region = RegionId::new(2000, 0);
        let file_id = FileId::random();
        let valid_size = ReadableSize::gb(4).as_bytes();
        let oversized = ReadableSize::gb(8).as_bytes();

        for file_type in [FileType::Series(0), FileType::Samples(0)] {
            let key = IndexKey::new(region, file_id, file_type);
            let path = dir.path().join(cache.cache_file_path(key));
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::File::create(path)
                .unwrap()
                .set_len(valid_size)
                .unwrap();
        }
        let rejected = IndexKey::new(region, file_id, FileType::Series(1));
        let rejected_path = cache.cache_file_path(rejected);
        std::fs::File::create(dir.path().join(&rejected_path))
            .unwrap()
            .set_len(oversized)
            .unwrap();

        cache.recover(true, None).await;

        for file_type in [FileType::Series(0), FileType::Samples(0)] {
            let key = IndexKey::new(region, file_id, file_type);
            assert_eq!(cache.get(key).await.unwrap().file_size, valid_size);
        }
        assert!(cache.get(rejected).await.is_none());
        assert!(!store.exists(&rejected_path).await.unwrap());

        // Series uses a smaller budget than Samples even with both buckets holding 4 GiB.
        let series = IndexKey::new(region, file_id, FileType::Series(2));
        let samples = IndexKey::new(region, file_id, FileType::Samples(2));
        let remaining_probe = ReadableSize::mb(1536).as_bytes();
        assert!(!cache.can_preload(series, remaining_probe));
        assert!(cache.can_preload(samples, remaining_probe));
    }

    #[tokio::test]
    async fn test_oversized_refill_skips_remote_io() {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let cache = FileCache::new(store.clone(), ReadableSize::gb(10), None, Some(50), false);
        let key = IndexKey::new(RegionId::new(1, 1), FileId::random(), FileType::Series(0));

        assert!(
            !cache
                .download(key, "missing", &store, ReadableSize::gb(8).as_bytes())
                .await
                .unwrap()
        );
        assert!(cache.get(key).await.is_none());
        assert!(!store.exists(&cache.cache_file_path(key)).await.unwrap());
    }

    #[tokio::test]
    async fn test_file_cache_recover() {
        let dir = create_temp_dir("");
        let local_store = new_fs_store(dir.path().to_str().unwrap());
        let cache = FileCache::new(
            local_store.clone(),
            ReadableSize::mb(10),
            None,
            None,
            true, // enable_background_worker
        );

        let region_id = RegionId::new(2000, 0);
        let file_type = FileType::Parquet;
        // Write N files.
        let file_ids: Vec<_> = (0..10).map(|_| FileId::random()).collect();
        let mut total_size = 0;
        for (i, file_id) in file_ids.iter().enumerate() {
            let key = IndexKey::new(region_id, *file_id, file_type);
            let file_path = cache.cache_file_path(key);
            let bytes = i.to_string().into_bytes();
            local_store.write(&file_path, bytes.clone()).await.unwrap();

            // Add to the cache.
            cache
                .put(
                    IndexKey::new(region_id, *file_id, file_type),
                    IndexValue {
                        file_size: bytes.len() as u64,
                    },
                )
                .await;
            total_size += bytes.len();
        }

        // Earlier numbered parts may have been evicted before restart.
        let native = IndexKey::new(region_id, FileId::random(), FileType::Samples(7));
        local_store
            .write(&cache.cache_file_path(native), "part")
            .await
            .unwrap();
        total_size += 4;

        // Recover the cache.
        let cache = FileCache::new(
            local_store.clone(),
            ReadableSize::mb(10),
            None,
            None,
            true, // enable_background_worker
        );
        // No entry before recovery.
        assert!(
            cache
                .reader(IndexKey::new(region_id, file_ids[0], file_type))
                .await
                .is_none()
        );
        cache.recover(true, None).await;
        assert!(cache.contains_key(&native));

        // Check size.
        cache.inner.parquet_index.cache.run_pending_tasks().await;
        assert_eq!(
            total_size,
            cache.inner.parquet_index.cache.weighted_size() as usize
        );

        for (i, file_id) in file_ids.iter().enumerate() {
            let key = IndexKey::new(region_id, *file_id, file_type);
            let reader = cache.reader(key).await.unwrap();
            let buf = reader.read(..).await.unwrap().to_vec();
            assert_eq!(i.to_string(), String::from_utf8(buf).unwrap());
        }
    }

    #[tokio::test]
    async fn test_file_cache_read_ranges() {
        let dir = create_temp_dir("");
        let local_store = new_fs_store(dir.path().to_str().unwrap());
        let file_cache = FileCache::new(
            local_store.clone(),
            ReadableSize::mb(10),
            None,
            None,
            true, // enable_background_worker
        );
        let region_id = RegionId::new(2000, 0);
        let file_id = FileId::random();
        let key = IndexKey::new(region_id, file_id, FileType::Parquet);
        let file_path = file_cache.cache_file_path(key);
        // Write a file.
        let data = b"hello greptime database";
        local_store
            .write(&file_path, data.as_slice())
            .await
            .unwrap();
        // Add to the cache.
        file_cache.put(key, IndexValue { file_size: 5 }).await;
        // Ranges
        let ranges = vec![0..5, 6..10, 15..19, 0..data.len() as u64];
        let bytes = file_cache.read_ranges(key, &ranges).await.unwrap();

        assert_eq!(4, bytes.len());
        assert_eq!(b"hello", bytes[0].as_ref());
        assert_eq!(b"grep", bytes[1].as_ref());
        assert_eq!(b"data", bytes[2].as_ref());
        assert_eq!(data, bytes[3].as_ref());
    }

    #[test]
    fn test_file_cache_capacity_respects_total_budget() {
        let total_capacity = ReadableSize::mb(256).as_bytes();
        let (parquet_capacity, puffin_capacity) =
            FileCache::split_cache_capacities(total_capacity, 20);

        assert_eq!(total_capacity, parquet_capacity + puffin_capacity);
        assert_eq!(ReadableSize::mb(128).as_bytes(), parquet_capacity);
        assert_eq!(ReadableSize::mb(128).as_bytes(), puffin_capacity);
    }

    #[test]
    fn test_file_cache_capacity_keeps_split_when_total_allows_it() {
        let total_capacity = ReadableSize::gb(5).as_bytes();
        let (parquet_capacity, puffin_capacity) =
            FileCache::split_cache_capacities(total_capacity, 20);

        assert_eq!(total_capacity, parquet_capacity + puffin_capacity);
        assert_eq!(ReadableSize::gb(4).as_bytes(), parquet_capacity);
        assert_eq!(ReadableSize::gb(1).as_bytes(), puffin_capacity);
    }

    #[test]
    fn test_cache_file_path() {
        let file_id = FileId::parse_str("3368731b-a556-42b8-a5df-9c31ce155095").unwrap();
        assert_eq!(
            "test_dir/5299989643269.3368731b-a556-42b8-a5df-9c31ce155095.parquet",
            cache_file_path(
                "test_dir",
                IndexKey::new(RegionId::new(1234, 5), file_id, FileType::Parquet)
            )
        );
        assert_eq!(
            "test_dir/5299989643269.3368731b-a556-42b8-a5df-9c31ce155095.parquet",
            cache_file_path(
                "test_dir/",
                IndexKey::new(RegionId::new(1234, 5), file_id, FileType::Parquet)
            )
        );
    }

    #[test]
    fn test_parse_file_name() {
        let file_id = FileId::parse_str("3368731b-a556-42b8-a5df-9c31ce155095").unwrap();
        let region_id = RegionId::new(1234, 5);
        assert_eq!(
            IndexKey::new(region_id, file_id, FileType::Parquet),
            parse_index_key("5299989643269.3368731b-a556-42b8-a5df-9c31ce155095.parquet").unwrap()
        );
        assert_eq!(
            IndexKey::new(region_id, file_id, FileType::Puffin(0)),
            parse_index_key("5299989643269.3368731b-a556-42b8-a5df-9c31ce155095.puffin").unwrap()
        );
        assert_eq!(
            IndexKey::new(region_id, file_id, FileType::Puffin(42)),
            parse_index_key("5299989643269.3368731b-a556-42b8-a5df-9c31ce155095.42.puffin")
                .unwrap()
        );
        assert!(parse_index_key("").is_none());
        assert!(parse_index_key(".").is_none());
        assert!(parse_index_key("5299989643269").is_none());
        assert!(parse_index_key("5299989643269.").is_none());
        assert!(parse_index_key(".5299989643269").is_none());
        assert!(parse_index_key("5299989643269.").is_none());
        assert!(parse_index_key("5299989643269.3368731b-a556-42b8-a5df").is_none());
        assert!(parse_index_key("5299989643269.3368731b-a556-42b8-a5df-9c31ce155095").is_none());
        assert!(
            parse_index_key("5299989643269.3368731b-a556-42b8-a5df-9c31ce155095.parque").is_none()
        );
        assert!(
            parse_index_key("5299989643269.3368731b-a556-42b8-a5df-9c31ce155095.parquet.puffin")
                .is_none()
        );
    }
}
