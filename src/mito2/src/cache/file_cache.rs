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

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;
use common_base::readable_size::ReadableSize;
use common_cache::metrics::{CacheSizeMetrics, CacheSizeRegistration};
use common_runtime::Runtime;
use common_telemetry::{debug, error, info, warn};
use futures::io::{AsyncRead, AsyncWrite};
use futures::{AsyncReadExt, AsyncWriteExt, FutureExt, TryStreamExt};
use moka::future::Cache;
use moka::notification::RemovalCause;
use moka::policy::EvictionPolicy;
use object_store::util::join_path;
use object_store::{ErrorKind, ObjectStore, Reader};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use snafu::ResultExt;
use store_api::storage::{FileId, RegionId};
use tokio::sync::mpsc::{Sender, UnboundedReceiver};

use crate::access_layer::TempFileCleaner;
use crate::cache::cache_size::{disk_cache_bytes_per_unit, disk_cache_weight};
use crate::cache::preload::{PACED_PRELOAD_CHUNK, PreloadObject, PreloadPermit};
use crate::cache::{
    CachedSstMeta, FILE_TYPE, INDEX_TYPE, SstMetaPreparation, decode_sst_meta, prepare_sst_meta,
};
use crate::error::{self, OpenDalSnafu, Result};
use crate::metrics::{
    CACHE_BYTES, CACHE_HIT, CACHE_MISS, WRITE_CACHE_DOWNLOAD_BYTES_TOTAL,
    WRITE_CACHE_DOWNLOAD_ELAPSED,
};
use crate::region::opener::RegionLoadCacheTask;
use crate::sst::byte_range;
use crate::sst::parquet::metadata::MetadataLoader;
use crate::sst::parquet::reader::MetadataCacheMetrics;

/// Subdirectory of cached files for write.
///
/// This must contain three layers, corresponding to [`build_prometheus_metrics_layer`](object_store::layers::build_prometheus_metrics_layer).
pub(crate) const FILE_DIR: &str = "cache/object/write/";

/// Default percentage for index (puffin) cache (20% of total capacity).
pub(crate) const DEFAULT_INDEX_CACHE_PERCENT: u8 = 20;

/// Minimum capacity for each cache (512MB).
const MIN_CACHE_CAPACITY: u64 = 512 * 1024 * 1024;

/// Channel capacity for background download tasks.
const DOWNLOAD_TASK_CHANNEL_SIZE: usize = 64;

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
    /// Downloads currently running, shared by every download path.
    downloads: Arc<Mutex<HashSet<IndexKey>>>,
    /// Exact disk accounting, present only for a cache that owns its directory.
    ledger: Option<Arc<dyn FileCacheLedger>>,
    /// Whether the cache serves whole Parquet files only.
    data_only: bool,
}

/// Keeps a download registered until it finishes or is cancelled.
struct DownloadGuard {
    downloads: Arc<Mutex<HashSet<IndexKey>>>,
    key: IndexKey,
}

impl Drop for DownloadGuard {
    fn drop(&mut self) {
        self.downloads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.key);
    }
}

struct DownloadRequest<'a> {
    index_key: IndexKey,
    remote_path: &'a str,
    remote_store: &'a ObjectStore,
    file_size: u64,
    concurrency: usize,
    pace: Option<&'a PreloadPermit>,
}

struct FileCacheIndex {
    cache: Cache<IndexKey, IndexValue>,
    bytes_per_unit: u64,
    /// Publishers share the lock. Exclusive operations serialize with publication,
    /// never with the download itself.
    publication: tokio::sync::RwLock<()>,
    /// Bytes the entries of this index hold, reported while the instance is alive.
    bytes: Arc<AtomicU64>,
    /// Withdraws this instance's contribution when it is dropped.
    _metric: CacheSizeRegistration,
}

impl std::fmt::Debug for FileCacheIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileCacheIndex")
            .field("entries", &self.cache.entry_count())
            .field("bytes", &self.bytes.load(Ordering::Relaxed))
            .field("bytes_per_unit", &self.bytes_per_unit)
            .finish()
    }
}

impl FileCacheIndex {
    async fn invalidate_all(&self) {
        crate::cache::invalidate_disk_cache(&self.cache, &self.publication).await;
    }

    fn stats(&self) -> common_cache::CacheStats {
        common_cache::CacheStats {
            capacity: self.cache.policy().max_capacity().unwrap_or_default() * self.bytes_per_unit,
            used: self.bytes.load(Ordering::Relaxed),
            entries: self.cache.entry_count(),
        }
    }

    fn can_fit(&self, size: u64, used_weight: u64) -> bool {
        let capacity = self.cache.policy().max_capacity().unwrap_or(0);
        capacity != 0
            && u64::from(disk_cache_weight(size, self.bytes_per_unit))
                <= capacity.saturating_sub(used_weight)
    }

    /// Accounts for the file before inserting, since Moka may evict during insertion.
    ///
    /// This is the only place that charges a file, so a published and a recovered file follow
    /// the same path.
    async fn insert(
        &self,
        key: IndexKey,
        mut value: IndexValue,
        store: &ObjectStore,
        ledger: Option<&Arc<dyn FileCacheLedger>>,
    ) {
        // Moka skips insertion and notification when its capacity is zero.
        if self.cache.policy().max_capacity() == Some(0) {
            delete_cached_file(store, key, value, ledger).await;
        } else {
            // Charge the disk before the index can evict this file while inserting it.
            if let Some(ledger) = ledger {
                value.generation = ledger.occupied(key, value.file_size);
            }
            self.bytes.fetch_add(value.file_size, Ordering::Relaxed);
            self.cache.insert(key, value).await;
        }
    }
}

impl FileCacheInner {
    /// Returns the memory index that holds `file_type`.
    ///
    /// A data-only cache serves every data object it admits - a Parquet data file and each part
    /// of a Narthex samples or series index artifact - from the one budget it was created with, so
    /// they evict each other. The write cache keeps its own split, where a series index shares the
    /// Puffin pool.
    fn index(&self, file_type: FileType) -> &FileCacheIndex {
        if self.data_only {
            return match file_type {
                FileType::Puffin(_) => &self.puffin_index,
                FileType::Parquet | FileType::Samples(_) | FileType::Series(_) => {
                    &self.parquet_index
                }
            };
        }
        match file_type {
            FileType::Parquet | FileType::Samples(_) => &self.parquet_index,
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
        let _publish = index.publication.read().await;
        index
            .insert(key, value, &self.local_store, self.ledger.as_ref())
            .await;
        index.cache.run_pending_tasks().await;
    }

    /// Recovers the index from local store.
    async fn recover(&self, modified_before: Option<SystemTime>) -> Result<RecoverSummary> {
        let now = Instant::now();
        let mut lister = self
            .local_store
            .lister_with(FILE_DIR)
            .await
            .context(OpenDalSnafu)?;
        let mut summary = RecoverSummary::default();
        while let Some(entry) = lister.try_next().await.context(OpenDalSnafu)? {
            if !entry.metadata().is_file() {
                continue;
            }
            let Some(key) = parse_index_key(entry.name()) else {
                continue;
            };
            if self.data_only && !key.file_type.is_data_object() {
                warn!("Ignoring the cached file {} in a data-only cache", key);
                continue;
            }
            // A non-canonical spelling names another path than the one reads and deletes use.
            if self.data_only && entry.name() != key.to_string() {
                warn!(
                    "Ignoring the non-canonical cache file name {}",
                    entry.name()
                );
                continue;
            }
            // Older binaries cached the bytes of version 0 under the legacy name of a later
            // version. This binary never writes that name, so it is stale at any age.
            if matches!(key.file_type, FileType::Puffin(version) if version > 0)
                && key.to_string() != entry.name()
            {
                if let Err(error) = self.local_store.delete(entry.path()).await {
                    warn!(error; "Failed to delete stale cached index {}", entry.path());
                }
                continue;
            }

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
            if self.data_only && file_size == 0 {
                // A zero-length file serves no range and would hold its name forever.
                if let Err(error) = self.local_store.delete(entry.path()).await {
                    warn!(error; "Failed to remove the empty cached file {}", entry.path());
                }
                continue;
            }
            let _publish = index.publication.read().await;
            index
                .insert(
                    key,
                    IndexValue::new(file_size),
                    &self.local_store,
                    self.ledger.as_ref(),
                )
                .await;
            summary.record(key.file_type, file_size);
        }

        let parquet_index = &self.parquet_index.cache;
        let puffin_index = &self.puffin_index.cache;
        parquet_index.run_pending_tasks().await;
        puffin_index.run_pending_tasks().await;
        if self.data_only {
            info!(
                "Recovered data-only file cache, num_keys: {}, num_bytes: {}, parquet: {}, samples: {}, series: {}, index(count: {}, weight: {}), cost: {:?}",
                summary.total_keys(),
                summary.total_bytes(),
                summary.parquet_files,
                summary.samples_files,
                summary.series_files,
                parquet_index.entry_count(),
                parquet_index.weighted_size(),
                now.elapsed()
            );
        } else {
            info!(
                "Recovered file cache, num_keys: {}, num_bytes: {}, parquet(count: {}, weight: {}), puffin(count: {}, weight: {}), cost: {:?}",
                summary.total_keys(),
                summary.total_bytes(),
                parquet_index.entry_count(),
                parquet_index.weighted_size(),
                puffin_index.entry_count(),
                puffin_index.weighted_size(),
                now.elapsed()
            );
        }
        Ok(summary)
    }

    /// Downloads a file without cleaning up on error.
    async fn download_without_cleaning(
        &self,
        index_key: IndexKey,
        remote_path: &str,
        remote_store: &ObjectStore,
        file_size: u64,
        concurrency: usize,
        pace: Option<&PreloadPermit>,
    ) -> Result<()> {
        let file_type = index_key.file_type;
        let timer = WRITE_CACHE_DOWNLOAD_ELAPSED
            .with_label_values(&[match file_type {
                FileType::Parquet => "download_parquet",
                FileType::Series(_) => "download_series",
                FileType::Samples(_) => "download_samples",
                FileType::Puffin { .. } => "download_puffin",
            }])
            .start_timer();

        // Only a byte rate limit needs the small paced reads.
        let paced = pace.is_some_and(|permit| permit.is_paced());
        let (concurrency, chunk_size) = download_reader_settings(concurrency, paced);

        let reader = remote_store
            .reader_with(remote_path)
            .concurrent(concurrency)
            .chunk(chunk_size)
            .await
            .context(error::OpenDalSnafu)?
            .into_futures_async_read(0..file_size)
            .await
            .context(error::OpenDalSnafu)?;

        if pace.is_some_and(|p| p.manual) {
            let cache = self.memory_index(file_type);
            if cache.policy().time_to_idle().is_some() {
                // A miss can hide an expired entry. Retire it and wait for any
                // in-flight maintenance deleting this path before reusing it.
                cache.invalidate(&index_key).await;
                cache.run_pending_tasks().await;
            }
        }

        let cache_path = self.cache_file_path(index_key);
        let mut writer = self
            .local_store
            .writer(&cache_path)
            .await
            .context(error::OpenDalSnafu)?
            .into_futures_async_write();

        let region_id = index_key.region_id;
        let file_id = index_key.file_id;
        let downloaded = match pace {
            Some(permit) if permit.is_paced() => {
                copy_paced(reader, &mut writer, permit, file_size).await
            }
            Some(permit) => {
                tokio::select! {
                    biased;
                    _ = permit.cancelled() => Err(cancelled_download_io_error()),
                    copied = futures::io::copy(reader, &mut writer) => copied,
                }
            }
            None => futures::io::copy(reader, &mut writer).await,
        };
        let bytes_written = downloaded.context(error::DownloadSnafu {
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

        let index_value = IndexValue::new(bytes_written);
        if pace.is_some_and(|p| p.manual) {
            let index = self.index(file_type);
            let _publish = index.publication.write().await;
            index.cache.run_pending_tasks().await;
            // A foreground fill may have consumed the space during the transfer.
            if !index.can_fit(bytes_written, index.cache.weighted_size()) {
                delete_cached_file(
                    &self.local_store,
                    index_key,
                    index_value,
                    self.ledger.as_ref(),
                )
                .await;
                return Ok(());
            }
            index
                .insert(
                    index_key,
                    index_value,
                    &self.local_store,
                    self.ledger.as_ref(),
                )
                .await;
            index.cache.run_pending_tasks().await;
        } else {
            self.put(index_key, index_value).await;
        }
        Ok(())
    }

    /// Downloads a file from remote store to local cache if it fits the selected cache.
    async fn download(&self, request: DownloadRequest<'_>) -> Result<bool> {
        let DownloadRequest {
            index_key,
            remote_path,
            remote_store,
            file_size,
            concurrency,
            pace,
        } = request;
        if !self.index(index_key.file_type).can_fit(file_size, 0) {
            return Ok(false);
        }

        let Some(_guard) = self.begin_download(index_key) else {
            return Ok(false);
        };
        // A download that finished between the caller's check and this registration left the
        // file in the cache, so a new leader must not fetch it again.
        if self.contains_key(&index_key) {
            return Ok(false);
        }

        if let Err(e) = self
            .download_without_cleaning(
                index_key,
                remote_path,
                remote_store,
                file_size,
                concurrency,
                pace,
            )
            .await
        {
            let cancelled = matches!(
                &e,
                error::Error::Download { error, .. }
                    if error.kind() == std::io::ErrorKind::Interrupted
            );
            if cancelled {
                debug!(
                    "Cancelled download of file '{}' for region {}: {}",
                    remote_path, index_key.region_id, e
                );
            } else {
                error!(e; "Failed to download file '{}' for region {}", remote_path, index_key.region_id);
            }

            let filename = index_key.to_string();
            TempFileCleaner::clean_atomic_dir_files(&self.local_store, |name| {
                name.starts_with(&filename)
            })
            .await;
            return Err(e);
        }

        Ok(true)
    }

    /// Registers this download or returns `None` when another caller owns the key.
    fn begin_download(&self, key: IndexKey) -> Option<DownloadGuard> {
        self.downloads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key)
            .then(|| DownloadGuard {
                downloads: self.downloads.clone(),
                key,
            })
    }

    /// Checks if the key is in the file cache.
    fn contains_key(&self, key: &IndexKey) -> bool {
        self.memory_index(key.file_type).contains_key(key)
    }
}

/// Recovered file counts and byte totals by file type.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RecoverSummary {
    pub(crate) parquet_files: u64,
    pub(crate) parquet_bytes: u64,
    pub(crate) samples_files: u64,
    pub(crate) samples_bytes: u64,
    pub(crate) series_files: u64,
    pub(crate) series_bytes: u64,
    pub(crate) puffin_files: u64,
    pub(crate) puffin_bytes: u64,
}

impl RecoverSummary {
    fn record(&mut self, file_type: FileType, size: u64) {
        match file_type {
            FileType::Parquet => {
                self.parquet_files += 1;
                self.parquet_bytes = self.parquet_bytes.saturating_add(size);
            }
            FileType::Samples(_) => {
                self.samples_files += 1;
                self.samples_bytes = self.samples_bytes.saturating_add(size);
            }
            FileType::Series(_) => {
                self.series_files += 1;
                self.series_bytes = self.series_bytes.saturating_add(size);
            }
            FileType::Puffin(_) => {
                self.puffin_files += 1;
                self.puffin_bytes = self.puffin_bytes.saturating_add(size);
            }
        }
    }

    fn total_keys(&self) -> u64 {
        self.parquet_files + self.samples_files + self.series_files + self.puffin_files
    }

    fn total_bytes(&self) -> u128 {
        u128::from(self.parquet_bytes)
            + u128::from(self.samples_bytes)
            + u128::from(self.series_bytes)
            + u128::from(self.puffin_bytes)
    }
}

/// Lifecycle and accounting operations the shared index needs from a cache that owns its
/// directory.
///
/// The index stores, weighs and expires entries; a cache with a ledger decides how a file is
/// charged, which generation owns a name and how the bytes reach the disk. Declaring that here
/// keeps the index independent of the standalone implementation.
#[async_trait]
pub(crate) trait FileCacheLedger: std::fmt::Debug + Send + Sync {
    /// Charges a file that is entering the index and returns the generation that owns its name.
    fn occupied(&self, key: IndexKey, size: u64) -> Option<u64>;

    /// Whether `generation` still owns the name of `key`.
    fn owns(&self, key: IndexKey, generation: Option<u64>) -> bool;

    /// Reports that the index evicted `generation` of `key` for `cause`, before file deletion.
    fn evicted(&self, _key: IndexKey, _generation: Option<u64>, _cause: RemovalCause) {}

    /// Removes the file of one generation, keeping the directory until the removal ends.
    async fn remove_file(
        self: Arc<Self>,
        store: ObjectStore,
        path: String,
        key: IndexKey,
        generation: Option<u64>,
    );
}

/// A file cache manages files on local store and evict files based
/// on size.
#[derive(Debug, Clone)]
pub(crate) struct FileCache {
    /// Inner cache state shared with background worker.
    inner: Arc<FileCacheInner>,
    /// Held across the startup scan so a clear cannot drain a partial index.
    recovery: Arc<tokio::sync::Mutex<()>>,
    /// Channel for background download tasks. None if background worker is disabled.
    download_task_tx: Option<Sender<DownloadTask>>,
}

pub(crate) type FileCacheRef = Arc<FileCache>;

impl FileCache {
    pub(crate) async fn invalidate_all(&self, data: bool, index: bool) {
        let _guard = self.recovery.lock().await;
        if data {
            self.inner.parquet_index.invalidate_all().await;
        }
        if index {
            self.inner.puffin_index.invalidate_all().await;
        }
    }

    pub(crate) fn stats(&self) -> (common_cache::CacheStats, common_cache::CacheStats) {
        (
            self.inner.parquet_index.stats(),
            self.inner.puffin_index.stats(),
        )
    }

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
        Self::new_with_metrics(
            local_store,
            capacity,
            ttl,
            index_cache_percent,
            enable_background_worker,
            &CACHE_BYTES,
        )
    }

    /// Creates a new file cache that reports its bytes to `metrics`.
    fn new_with_metrics(
        local_store: ObjectStore,
        capacity: ReadableSize,
        ttl: Option<Duration>,
        index_cache_percent: Option<u8>,
        enable_background_worker: bool,
        metrics: &CacheSizeMetrics,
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

        let parquet_index = Self::build_cache(
            local_store.clone(),
            parquet_capacity,
            ttl,
            None,
            FileType::Parquet.metric_label(),
            metrics,
        );
        let puffin_index = Self::build_cache(
            local_store.clone(),
            puffin_capacity,
            ttl,
            None,
            FileType::Puffin(0).metric_label(),
            metrics,
        );

        // Create inner cache shared with background worker
        let inner = Arc::new(FileCacheInner {
            local_store,
            parquet_index,
            puffin_index,
            downloads: Arc::new(Mutex::new(HashSet::new())),
            ledger: None,
            data_only: false,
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
            recovery: Arc::default(),
            download_task_tx,
        }
    }

    /// Spawns a background worker to process download tasks.
    fn spawn_download_worker(
        inner: Arc<FileCacheInner>,
        mut download_task_rx: tokio::sync::mpsc::Receiver<DownloadTask>,
    ) {
        tokio::spawn(async move {
            info!("Background download worker started");
            while let Some(task) = download_task_rx.recv().await {
                // Check if the file is already in the cache
                if inner.contains_key(&task.index_key) {
                    debug!(
                        "Skipping background download for region {}, file {} - already in cache",
                        task.index_key.region_id, task.index_key.file_id
                    );
                    continue;
                }

                // Ignores background download errors. A file already downloading through
                // another path is skipped instead of blocking this single worker on its waiter.
                let _ = inner
                    .download(DownloadRequest {
                        index_key: task.index_key,
                        remote_path: &task.remote_path,
                        remote_store: &task.remote_store,
                        file_size: task.file_size,
                        concurrency: 1,
                        pace: None,
                    })
                    .await;
            }
            info!("Background download worker stopped");
        });
    }

    /// Creates a cache that serves whole data files and owns an independent directory.
    ///
    /// It admits the immutable objects of the read path - a Parquet data file and each part of a
    /// Narthex samples or series index artifact - and holds them in one budget, so a part competes
    /// for capacity with a Parquet file. A Puffin index has no capacity here, so a write of one is
    /// rejected before a byte is staged. Background downloads stay out of this instance. The byte
    /// gauge of the shared cache still follows the insertions and evictions here.
    pub(crate) fn new_data_only(
        local_store: ObjectStore,
        capacity: ReadableSize,
        ttl: Option<Duration>,
        ledger: Arc<dyn FileCacheLedger>,
    ) -> FileCache {
        let parquet_index = Self::build_cache(
            local_store.clone(),
            capacity.as_bytes(),
            ttl,
            Some(ledger.clone()),
            FileType::Parquet.metric_label(),
            &CACHE_BYTES,
        );
        let puffin_index = Self::build_cache(
            local_store.clone(),
            0,
            ttl,
            Some(ledger.clone()),
            FileType::Puffin(0).metric_label(),
            &CACHE_BYTES,
        );
        info!(
            "Initializing a data-only file cache with capacity {}",
            capacity
        );
        FileCache {
            inner: Arc::new(FileCacheInner {
                local_store,
                parquet_index,
                puffin_index,
                downloads: Arc::new(Mutex::new(HashSet::new())),
                ledger: Some(ledger),
                data_only: true,
            }),
            recovery: Arc::default(),
            download_task_tx: None,
        }
    }

    /// Builds a cache for a specific file type.
    fn build_cache(
        local_store: ObjectStore,
        capacity: u64,
        ttl: Option<Duration>,
        ledger: Option<Arc<dyn FileCacheLedger>>,
        label: &str,
        metrics: &CacheSizeMetrics,
    ) -> FileCacheIndex {
        let bytes_per_unit = disk_cache_bytes_per_unit(capacity);
        // The gauge is sampled from this instance, so dropping the cache withdraws its bytes
        // instead of leaving them behind for the next instance on the same directory.
        let bytes = Arc::new(AtomicU64::new(0));
        let metric = metrics.bind(&[label]).register({
            let sampled = bytes.clone();
            move || sampled.load(Ordering::Relaxed)
        });
        let listener_bytes = bytes.clone();
        let mut builder = Cache::builder()
            .eviction_policy(EvictionPolicy::lru())
            .weigher(move |_: &IndexKey, value: &IndexValue| {
                disk_cache_weight(value.file_size, bytes_per_unit)
            })
            .max_capacity(capacity / bytes_per_unit)
            .async_eviction_listener(move |key, value, cause| {
                let store = local_store.clone();
                let ledger = ledger.clone();
                let bytes = listener_bytes.clone();
                async move {
                    // The entry left the index in every case, so its bytes leave the count here.
                    bytes
                        .try_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
                            Some(held.saturating_sub(value.file_size))
                        })
                        .ok();
                    if cause == RemovalCause::Replaced {
                        return;
                    }
                    // A stale entry can outlive its file: the name already belongs to a newer
                    // generation, whose own charge and deletion cover that path.
                    if let Some(ledger) = ledger.as_deref() {
                        if !ledger.owns(*key, value.generation) {
                            return;
                        }
                        ledger.evicted(*key, value.generation, cause);
                    }
                    delete_cached_file(&store, *key, value, ledger.as_ref()).await;
                }
                .boxed()
            });
        if let Some(ttl) = ttl {
            builder = builder.time_to_idle(ttl);
        }
        FileCacheIndex {
            publication: tokio::sync::RwLock::new(()),
            cache: builder.build(),
            bytes_per_unit,
            bytes,
            _metric: metric,
        }
    }

    /// Puts a file into the cache index.
    ///
    /// The `WriteCache` should ensure the file is in the correct path.
    pub(crate) async fn put(&self, key: IndexKey, value: IndexValue) {
        self.inner.put(key, value).await
    }

    /// Drops the index entry of `key` and lets the eviction callback remove its file.
    ///
    /// The caller holds the name reservation for the generation it invalidates, so the entry
    /// present here is that generation's and no replacement can appear until the callback has
    /// removed the file.
    pub(crate) async fn forget_file(&self, key: IndexKey) {
        self.inner.memory_index(key.file_type).remove(&key).await;
    }

    /// Returns whether this cache serves files of `file_type`.
    pub(crate) fn is_file_type_enabled(&self, file_type: FileType) -> bool {
        if self.inner.data_only {
            return file_type.is_data_object();
        }
        self.inner
            .index(file_type)
            .cache
            .policy()
            .max_capacity()
            .is_some_and(|capacity| capacity > 0)
    }

    /// Processes pending evictions, including expired entries.
    pub(crate) async fn run_pending_tasks(&self) {
        self.inner.parquet_index.cache.run_pending_tasks().await;
        self.inner.puffin_index.cache.run_pending_tasks().await;
    }

    /// Recovers the index from the local files and reports a failed scan.
    ///
    /// The caller gets an error instead of an open cache that misses files it should serve.
    pub(crate) async fn recover_files(&self) -> Result<RecoverSummary> {
        self.inner.recover(None).await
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

    /// Reads ranges from the cache.
    pub(crate) async fn read_ranges(
        &self,
        key: IndexKey,
        ranges: &[Range<u64>],
    ) -> Option<Vec<Bytes>> {
        // The samples reader coalesces and reserves its own I/O windows.
        let gap = match key.file_type {
            FileType::Samples(_) => 0,
            _ => byte_range::MERGE_GAP,
        };
        self.read_ranges_with_gap(key, ranges, gap).await
    }

    /// Reads cached ranges, coalescing gaps of at most `gap` bytes.
    pub(crate) async fn read_ranges_with_gap(
        &self,
        key: IndexKey,
        ranges: &[Range<u64>],
        gap: usize,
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
        let bytes_result =
            byte_range::fetch(&self.inner.local_store, &file_path, ranges, gap).await;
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
        // Reserve the scan before spawning it, even if the task has yet to run.
        let recovery = self.recovery.clone().lock_owned().await;
        let moved_self = self.clone();
        let handle = tokio::spawn(async move {
            if let Err(err) = moved_self.inner.recover(modified_before).await {
                error!(err; "Failed to recover file cache.")
            }
            drop(recovery);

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
    pub(crate) fn can_retain(&self, key: IndexKey, size: u64) -> bool {
        self.inner.index(key.file_type).can_fit(size, 0)
    }

    /// All objects of a single artifact use the same budget. Charge each missing
    /// part separately because each Moka weight rounds up independently.
    pub(crate) fn can_warmup(
        &self,
        objects: &[PreloadObject],
        pending: &HashMap<IndexKey, u64>,
    ) -> bool {
        let Some(first) = objects.first() else {
            return true;
        };
        let index = self.inner.index(first.index_key.file_type);
        // Sibling regions can reference the same physical file. Charge it only once,
        // even if another reader has published it since we queued the download.
        let missing = objects
            .iter()
            .filter(|o| !pending.contains_key(&o.index_key))
            .map(|o| (&o.index_key, &o.file_size));
        let mut used = index.cache.weighted_size();
        for (key, &size) in pending.iter().chain(missing) {
            if self.contains_key(key) {
                continue;
            }
            if !index.can_fit(size, used) {
                return false;
            }
            used += u64::from(disk_cache_weight(size, index.bytes_per_unit));
        }
        true
    }

    /// Checks whether a preload fits without evicting an existing entry.
    pub(crate) fn can_preload(&self, key: IndexKey, size: u64) -> bool {
        let index = self.inner.index(key.file_type);
        index.can_fit(size, index.cache.weighted_size())
    }

    /// Downloads a file into the write cache as a preload.
    ///
    /// Manual warmup can read multiple ranges per object. A bandwidth limit forces
    /// one paced read at a time. Skip cached, oversized and already in-flight objects.
    ///
    /// Returns whether this call performed the download.
    pub(crate) async fn download_preload(
        &self,
        index_key: IndexKey,
        remote_path: &str,
        remote_store: &ObjectStore,
        file_size: u64,
        permit: Option<&PreloadPermit>,
    ) -> Result<bool> {
        if self.contains_key(&index_key) {
            return Ok(false);
        }

        self.inner
            .download(DownloadRequest {
                index_key,
                remote_path,
                remote_store,
                file_size,
                concurrency: if permit.is_some_and(|p| p.manual) {
                    WARMUP_READ_CONCURRENCY
                } else {
                    PRELOAD_READ_CONCURRENCY
                },
                pace: permit,
            })
            .await
    }

    /// Downloads a file in `remote_path` from the remote object store to the local cache
    /// (specified by `index_key`) the way a foreground read does. Returns false if the file
    /// exceeds the cache budget.
    #[cfg(test)]
    pub(crate) async fn download(
        &self,
        index_key: IndexKey,
        remote_path: &str,
        remote_store: &ObjectStore,
        file_size: u64,
    ) -> Result<bool> {
        self.inner
            .download(DownloadRequest {
                index_key,
                remote_path,
                remote_store,
                file_size,
                concurrency: 8,
                pace: None,
            })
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
        if let Err(e) = tx.try_send(task) {
            debug!(
                "Failed to queue background download task for region {}, file {}: {:?}",
                index_key.region_id, index_key.file_id, e
            );
        }
    }
}

/// Maximum parallel range reads per unpaced manual warmup object.
const WARMUP_READ_CONCURRENCY: usize = 8;

/// Reader concurrency used by edit preloads when no bandwidth limit is set.
///
/// Preloads keep the larger range chunks of a normal download so their request count does not
/// grow, while running one range read at a time per file bounds the bytes in flight.
const PRELOAD_READ_CONCURRENCY: usize = 1;

/// Reader settings for one download: concurrency and range size.
///
/// A byte rate limit reads one paced chunk at a time, so each reservation precedes the range
/// read it pays for. Anything else keeps the caller's concurrency and large chunks, which is one
/// range request per 8 MiB.
fn download_reader_settings(concurrency: usize, paced: bool) -> (usize, usize) {
    const UNPACED_READER_CHUNK_SIZE: ReadableSize = ReadableSize::mb(8);

    match paced {
        true => (1, PACED_PRELOAD_CHUNK),
        false => (concurrency, UNPACED_READER_CHUNK_SIZE.as_bytes() as usize),
    }
}

fn cancelled_download_io_error() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::Interrupted, "preload cancelled")
}

/// Copies `reader` into `writer`, reserving `permit`'s bandwidth before every read.
///
/// The reservation happens first so the remote read itself waits for its share. A read that
/// returns less than it reserved, including the final read of a short object, hands the rest
/// back. Cancellation drops the pending reservation (refunding it) and returns `Interrupted`
/// so the caller can clean up the partial local file.
async fn copy_paced<R, W>(
    mut reader: R,
    writer: &mut W,
    permit: &PreloadPermit,
    file_size: u64,
) -> std::io::Result<u64>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let buffer_size = file_size.min(PACED_PRELOAD_CHUNK as u64) as usize;
    let mut buffer = vec![0; buffer_size];
    let mut copied = 0;
    while copied < file_size {
        let want = (file_size - copied).min(PACED_PRELOAD_CHUNK as u64) as usize;
        // Charge the bytes this read requests. Retries inside the object store client
        // re-fetch a failed range without an extra reservation.
        tokio::select! {
            biased;
            _ = permit.cancelled() => return Err(cancelled_download_io_error()),
            _ = permit.pace(want as u64) => {}
        }

        let read = tokio::select! {
            biased;
            _ = permit.cancelled() => return Err(cancelled_download_io_error()),
            read = reader.read(&mut buffer[..want]) => read?,
        };
        if read < want {
            permit.refund((want - read) as u64);
        }
        if permit.is_cancelled() {
            return Err(cancelled_download_io_error());
        }
        if read == 0 {
            break;
        }

        writer.write_all(&buffer[..read]).await?;
        copied += read as u64;
    }

    Ok(copied)
}

/// Key of file cache index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IndexKey {
    /// Physical region that owns the file. It stays the same across splits and repartitions,
    /// which is what lets sibling regions share one cached copy.
    pub region_id: RegionId,
    /// Identifier of the immutable file inside its region.
    pub file_id: FileId,
    /// Format of the file and, for a Narthex or Puffin file, the part or version it names.
    pub file_type: FileType,
}

impl IndexKey {
    /// File type of one Narthex part; Parquet files have none.
    fn narthex_part_type(format: &crate::sst::file::FileFormat, part: usize) -> FileType {
        match format {
            crate::sst::file::FileFormat::NarthexSamples(_) => FileType::Samples(part as u32),
            crate::sst::file::FileFormat::NarthexSeriesIndex(_) => FileType::Series(part as u32),
            crate::sst::file::FileFormat::Parquet => {
                unreachable!("a Parquet file has no Narthex parts")
            }
        }
    }

    /// Narthex part keys and sizes in part-ID order, without building object paths.
    pub(crate) fn narthex_part_sizes(file: &crate::sst::file::FileMeta) -> Vec<(Self, u64)> {
        let sizes: Vec<u64> = match &file.format {
            crate::sst::file::FileFormat::NarthexSamples(meta) => {
                meta.parts.iter().map(|part| part.file_size).collect()
            }
            crate::sst::file::FileFormat::NarthexSeriesIndex(meta) => {
                meta.parts.iter().map(|part| part.file_size).collect()
            }
            crate::sst::file::FileFormat::Parquet => return Vec::new(),
        };
        sizes
            .into_iter()
            .enumerate()
            .map(|(part, size)| {
                let file_type = Self::narthex_part_type(&file.format, part);
                (Self::new(file.region_id, file.file_id, file_type), size)
            })
            .collect()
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
            .map(|(part, (path, size))| {
                let file_type = Self::narthex_part_type(&file.format, part);
                (
                    Self::new(file.region_id, file.file_id, file_type),
                    path,
                    size,
                )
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
    /// Parquet data file.
    Parquet,
    /// Puffin index file, identified by its version.
    Puffin(u64),
    /// Numbered part of a Narthex series index file.
    Series(u32),
    /// Numbered part of a Narthex samples file. Each part is cached under its own key.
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
            FileType::Puffin(0) => write!(f, "0.puffin"),
            // Distinct from the legacy `{version}.puffin`, see `FileCacheInner::recover`.
            FileType::Puffin(version) => write!(f, "v{version}.puffin"),
        }
    }
}

impl FileType {
    /// Whether this file type is a whole immutable data object of the read path.
    ///
    /// A data-only cache serves exactly these: Parquet data files and every part of a Narthex
    /// samples or series index artifact. A Puffin index is a sidecar of a Parquet file, not a data
    /// object, so it never enters one.
    fn is_data_object(&self) -> bool {
        matches!(self, Self::Parquet | Self::Samples(_) | Self::Series(_))
    }

    /// Parses the file type from string.
    pub(crate) fn parse(s: &str) -> Option<FileType> {
        if let Some(part) = s.strip_suffix(".series") {
            return part.parse().ok().map(Self::Series);
        }
        if let Some(part) = s.strip_suffix(".samples") {
            return part.parse().ok().map(Self::Samples);
        }
        if let Some(version) = s.strip_prefix('v').and_then(|s| s.strip_suffix(".puffin")) {
            return version
                .parse()
                .ok()
                .filter(|version| *version > 0)
                .map(Self::Puffin);
        }
        crate::sst::location::SstObjectType::parse(s).map(Self::from)
    }

    /// Returns the metric label for this file type.
    fn metric_label(&self) -> &'static str {
        match self {
            FileType::Parquet | FileType::Samples(_) => FILE_TYPE,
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
    /// Generation that owns the name, when the cache charges its disk.
    pub(crate) generation: Option<u64>,
}

impl IndexValue {
    /// Returns an entry that no ledger has charged yet.
    pub(crate) fn new(file_size: u64) -> Self {
        Self {
            file_size,
            generation: None,
        }
    }
}

/// Removes an evicted file. The caller has already accounted for the index entry.
async fn delete_cached_file(
    store: &ObjectStore,
    key: IndexKey,
    value: IndexValue,
    ledger: Option<&Arc<dyn FileCacheLedger>>,
) {
    let file_path = cache_file_path(FILE_DIR, key);
    match ledger {
        // A cache that owns its directory keeps it until the removal ends.
        Some(ledger) => {
            Arc::clone(ledger)
                .remove_file(store.clone(), file_path, key, value.generation)
                .await;
        }
        None => match store.delete(&file_path).await {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                warn!(error; "Failed to delete cached file {} for region {}", file_path, key.region_id);
            }
        },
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
    use std::sync::atomic::{AtomicUsize, Ordering};

    use common_test_util::temp_dir::create_temp_dir;
    use object_store::layers::mock::MockLayerBuilder;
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
                IndexValue::new(5),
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
                IndexValue::new(5),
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
    async fn test_clear_cache_waits_for_slow_disk_evictions() {
        use object_store::layers::mock;

        struct SlowDelete(mock::Deleter);

        impl mock::Delete for SlowDelete {
            async fn delete(&mut self, path: &str, args: mock::OpDelete) -> mock::Result<()> {
                // Exceed Moka's maintenance deadline in the first batch.
                tokio::time::sleep(Duration::from_millis(150)).await;
                self.0.delete(path, args).await
            }

            async fn close(&mut self) -> mock::Result<()> {
                self.0.close().await
            }
        }

        for ttl in [None, Some(Duration::from_secs(1))] {
            let deletes = Arc::new(AtomicUsize::new(0));
            let counter = deletes.clone();
            let layer = MockLayerBuilder::default()
                .deleter_factory(Arc::new(move |inner| {
                    if counter.fetch_add(1, Ordering::Relaxed) == 0 {
                        Box::new(SlowDelete(inner))
                    } else {
                        inner
                    }
                }))
                .build()
                .unwrap();
            let store = ObjectStore::new(object_store::services::Memory::default())
                .unwrap()
                .layer(layer);
            let capacity = ReadableSize::mb(10);
            let cache = FileCache::new(store.clone(), capacity, ttl, None, false);
            for i in 0..1536 {
                let key =
                    IndexKey::new(RegionId::new(2000, i), FileId::random(), FileType::Parquet);
                store.write(&cache.cache_file_path(key), "x").await.unwrap();
            }
            cache.recover(true, None).await;
            assert_eq!(cache.stats().0.entries, 1536);
            if ttl.is_some() {
                tokio::time::timeout(Duration::from_secs(5), async {
                    while cache.inner.parquet_index.cache.iter().next().is_some() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                assert_eq!(deletes.load(Ordering::Relaxed), 0);
            }
            cache.invalidate_all(true, false).await;
            assert_eq!(deletes.load(Ordering::Relaxed), 1536);
            assert_eq!(cache.stats().0.entries, 0);
            drop(cache);

            let recovered = FileCache::new(store, capacity, None, None, false);
            recovered.recover(true, None).await;
            assert_eq!(recovered.stats().0.entries, 0);
        }
    }

    #[tokio::test]
    async fn test_clear_cache_waits_for_file_recovery() {
        let dir = create_temp_dir("");
        let faults = crate::test_util::DeltaFaults::default();
        let store = new_fs_store(dir.path().to_str().unwrap()).layer(faults.layer());
        let capacity = ReadableSize::mb(10);
        let cache = FileCache::new(store.clone(), capacity, None, None, false);
        let key = IndexKey::new(RegionId::new(1, 1), FileId::random(), FileType::Parquet);
        let path = cache.cache_file_path(key);
        store.write(&path, "old").await.unwrap();
        // Async recovery ignores files written close to startup.
        std::fs::File::options()
            .write(true)
            .open(dir.path().join(&path))
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(60))
            .unwrap();

        faults.list_gate.arm();
        cache.recover(false, None).await;
        faults.list_gate.wait_entered().await;
        let mut clear = std::pin::pin!(cache.invalidate_all(true, false));
        assert!(futures::poll!(&mut clear).is_pending());
        faults.list_gate.release();
        tokio::time::timeout(Duration::from_secs(5), clear)
            .await
            .unwrap();
        assert!(!store.exists(&path).await.unwrap());
        let reopened = FileCache::new(store, capacity, None, None, false);
        reopened.recover(true, None).await;
        assert_eq!(reopened.stats().0.entries, 0);
    }

    #[tokio::test]
    async fn test_clear_cache_preserves_unselected_files() {
        let dir = create_temp_dir("");
        let store = new_fs_store(dir.path().to_str().unwrap());
        let cache = FileCache::new(store.clone(), ReadableSize::mb(10), None, None, false);
        let region = RegionId::new(2000, 0);
        for (data, index) in [(true, false), (false, true), (true, true)] {
            let file = FileId::random();
            let keys = [
                IndexKey::new(region, file, FileType::Parquet),
                IndexKey::new(region, file, FileType::Puffin(3)),
            ];
            for key in keys {
                store
                    .write(&cache.cache_file_path(key), b"hello".as_slice())
                    .await
                    .unwrap();
                cache.put(key, IndexValue::new(5)).await;
            }
            cache.invalidate_all(data, index).await;
            for (key, cleared) in keys.into_iter().zip([data, index]) {
                assert_eq!(cache.get(key).await.is_some(), !cleared);
                assert_eq!(
                    store.exists(&cache.cache_file_path(key)).await.unwrap(),
                    !cleared
                );
            }
        }
        drop(cache);
        let recovered = FileCache::new(store, ReadableSize::mb(10), None, None, false);
        recovered.recover(true, None).await;
        let (data, index) = recovered.stats();
        assert_eq!((data.entries, index.entries), (0, 0));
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
                IndexValue::new(5),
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

    #[tokio::test]
    async fn test_file_cache_recover_drops_legacy_index_versions() {
        let dir = create_temp_dir("");
        let store = new_fs_store(dir.path().to_str().unwrap());
        let region = RegionId::new(2000, 0);
        let file_id = FileId::random();
        let v0 = IndexKey::new(region, file_id, FileType::Puffin(0));
        let v2 = IndexKey::new(region, file_id, FileType::Puffin(2));
        let legacy_v2 = format!("{FILE_DIR}{}.{file_id}.2.puffin", region.as_u64());
        let cache = FileCache::new(store.clone(), ReadableSize::mb(10), None, None, false);
        let past = SystemTime::now() - Duration::from_secs(60);
        for path in [cache.cache_file_path(v0), legacy_v2.clone()] {
            store.write(&path, b"data".as_slice()).await.unwrap();
            std::fs::File::options()
                .write(true)
                .open(dir.path().join(path))
                .unwrap()
                .set_modified(past)
                .unwrap();
        }
        // A legacy entry written right before the restart is still dropped by the
        // async recovery, which skips recently modified files.
        let fresh_legacy_v3 = format!("{FILE_DIR}{}.{file_id}.3.puffin", region.as_u64());
        store
            .write(&fresh_legacy_v3, b"data".as_slice())
            .await
            .unwrap();

        cache
            .inner
            .recover(Some(SystemTime::now() - Duration::from_secs(2)))
            .await
            .unwrap();
        assert!(cache.contains_key(&v0));
        assert!(!cache.contains_key(&v2));
        assert!(!store.exists(&legacy_v2).await.unwrap());
        assert!(!store.exists(&fresh_legacy_v3).await.unwrap());

        store
            .write(&cache.cache_file_path(v2), b"data".as_slice())
            .await
            .unwrap();
        let cache = FileCache::new(store.clone(), ReadableSize::mb(10), None, None, false);
        cache.recover(true, None).await;
        assert!(cache.contains_key(&v0));
        assert!(cache.contains_key(&v2));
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

    #[tokio::test(start_paused = true)]
    async fn test_paced_download_follows_bandwidth() {
        let remote = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let local = create_temp_dir("");
        let cache = FileCache::new(
            new_fs_store(local.path().to_str().unwrap()),
            ReadableSize::mb(64),
            None,
            None,
            false, // enable_background_worker
        );
        let key = IndexKey::new(RegionId::new(1, 1), FileId::random(), FileType::Parquet);
        let path = "test/paced.parquet";
        let data = vec![7u8; 4 * PACED_PRELOAD_CHUNK];
        remote.write(path, data.clone()).await.unwrap();

        // One MiB per second with a one MiB bucket: the first chunk is free and each later
        // chunk costs a second.
        let permit = PreloadPermit::paced_for_test(ReadableSize::mb(1));
        let start = tokio::time::Instant::now();
        assert!(
            cache
                .download_preload(key, path, &remote, data.len() as u64, Some(&permit))
                .await
                .unwrap()
        );

        assert!(start.elapsed() >= Duration::from_secs(3));
        let cached = cache.reader(key).await.unwrap().read(..).await.unwrap();
        assert_eq!(data, cached.to_vec());
    }

    #[tokio::test]
    async fn test_warmup_reserves_missing_parts_once() {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let cache = FileCache::new(store, ReadableSize(20), None, Some(50), false);
        let id = FileId::random();
        let part = |n, file_size| PreloadObject {
            index_key: IndexKey::new(RegionId::new(1, 1), id, FileType::Samples(n)),
            remote_path: String::new(),
            file_size,
        };
        let parts = [part(0, 6), part(1, 4), part(2, 1)];
        let key = parts[0].index_key;
        let pending = HashMap::from([(key, 6)]);
        // A sibling references the same first part. Only four bytes remain.
        assert!(cache.can_warmup(&parts[..2], &pending));
        assert!(!cache.can_warmup(&parts[1..], &pending));
        // Publication can precede our observation of the download's completion.
        cache.put(key, IndexValue::new(6)).await;
        cache.run_pending_tasks().await;
        assert!(cache.can_warmup(&parts[..2], &pending));
        assert!(!cache.can_warmup(&parts[1..], &pending));
    }

    #[tokio::test]
    async fn test_warmup_replaces_expired_file() {
        let remote = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        remote.write("candidate", "new").await.unwrap();
        let dir = create_temp_dir("");
        let store = new_fs_store(dir.path().to_str().unwrap());
        let cache = FileCache::new(
            store.clone(),
            ReadableSize::mb(10),
            Some(Duration::from_millis(100)),
            None,
            false,
        );
        let key = IndexKey::new(RegionId::new(1, 1), FileId::random(), FileType::Parquet);
        let path = cache.cache_file_path(key);
        store.write(&path, "old").await.unwrap();
        cache.put(key, IndexValue::new(3)).await;
        cache.run_pending_tasks().await;
        assert!(cache.contains_key(&key));
        tokio::time::timeout(Duration::from_secs(5), async {
            while cache.contains_key(&key) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(store.exists(&path).await.unwrap());

        let mut permit = PreloadPermit::unthrottled_for_test();
        permit.manual = true;
        assert!(
            cache
                .download_preload(key, "candidate", &remote, 3, Some(&permit))
                .await
                .unwrap()
        );
        cache.run_pending_tasks().await;
        assert!(cache.contains_key(&key));
        assert_eq!(store.read(&path).await.unwrap().to_vec(), b"new");
    }

    #[tokio::test]
    async fn test_warmup_rechecks_capacity_at_publication() {
        let remote = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let local = create_temp_dir("");
        let cache = FileCache::new(
            new_fs_store(local.path().to_str().unwrap()),
            ReadableSize(20),
            None,
            None,
            false,
        );
        let key = |id| {
            IndexKey::new(
                RegionId::new(1, 1),
                FileId::from_bytes([id; 16]),
                FileType::Parquet,
            )
        };
        remote.write("candidate", vec![0; 6]).await.unwrap();
        assert!(cache.can_preload(key(1), 6));
        // Simulate an intervening foreground fill after selection and before publication.
        cache.put(key(2), IndexValue::new(5)).await;
        let mut permit = PreloadPermit::unthrottled_for_test();
        permit.manual = true;
        cache
            .download_preload(key(1), "candidate", &remote, 6, Some(&permit))
            .await
            .unwrap();
        assert!(cache.contains_key(&key(2)));
        assert!(!cache.contains_key(&key(1)));
        assert!(
            !cache
                .local_store()
                .exists(&cache.cache_file_path(key(1)))
                .await
                .unwrap()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_concurrent_downloads_of_same_key_share_one_read() {
        let reads = Arc::new(AtomicUsize::new(0));
        let observed = reads.clone();
        let layer = MockLayerBuilder::default()
            .reader_factory(Arc::new(move |path, _, inner| {
                if path == "test/shared.parquet" {
                    observed.fetch_add(1, Ordering::Relaxed);
                }
                inner
            }))
            .build()
            .unwrap();
        let remote = ObjectStore::new(object_store::services::Memory::default())
            .unwrap()
            .layer(layer);
        let local = create_temp_dir("");
        let cache = Arc::new(FileCache::new(
            new_fs_store(local.path().to_str().unwrap()),
            ReadableSize::mb(64),
            None,
            None,
            false,
        ));
        let key = IndexKey::new(RegionId::new(1, 1), FileId::random(), FileType::Parquet);
        let path = "test/shared.parquet";
        let data = vec![5u8; 4 * PACED_PRELOAD_CHUNK];
        remote.write(path, data.clone()).await.unwrap();

        // The first download is paced so it stays in flight while the second joins it.
        let permit = PreloadPermit::paced_for_test(ReadableSize::mb(1));
        let leader = {
            let cache = cache.clone();
            let remote = remote.clone();
            let data_len = data.len() as u64;
            tokio::spawn(async move {
                cache
                    .download_preload(key, path, &remote, data_len, Some(&permit))
                    .await
            })
        };
        while reads.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
        let waiter = cache.download(key, path, &remote, data.len() as u64);
        let joined = tokio::join!(leader, waiter);
        assert!(joined.0.unwrap().unwrap());
        // The joining caller did not start a second remote download.
        assert!(!joined.1.unwrap());
        assert_eq!(1, reads.load(Ordering::Relaxed));
        let cached = cache.reader(key).await.unwrap().read(..).await.unwrap();
        assert_eq!(data, cached.to_vec());
    }

    #[test]
    fn test_only_paced_downloads_use_small_chunks() {
        // An unthrottled preload keeps the range size of any other download.
        assert_eq!(
            (8, ReadableSize::mb(8).as_bytes() as usize),
            download_reader_settings(8, false)
        );
        assert_eq!(
            (
                PRELOAD_READ_CONCURRENCY,
                ReadableSize::mb(8).as_bytes() as usize
            ),
            download_reader_settings(PRELOAD_READ_CONCURRENCY, false)
        );
        assert_eq!((1, PACED_PRELOAD_CHUNK), download_reader_settings(8, true));
    }

    /// A reader that records when each read starts, so a test can see the pacing.
    struct ReadTimeline {
        remaining: u64,
        reads: Arc<Mutex<Vec<tokio::time::Instant>>>,
    }

    impl AsyncRead for ReadTimeline {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &mut [u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            self.reads.lock().unwrap().push(tokio::time::Instant::now());
            if self.remaining == 0 {
                return std::task::Poll::Ready(Ok(0));
            }

            let read = self.remaining.min(buf.len() as u64) as usize;
            self.remaining -= read as u64;
            std::task::Poll::Ready(Ok(read))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_paced_copy_reserves_bandwidth_before_each_read() {
        let permit = PreloadPermit::paced_for_test(ReadableSize::mb(1));
        let reads = Arc::new(Mutex::new(Vec::new()));
        let file_size = 3 * PACED_PRELOAD_CHUNK as u64;
        let reader = ReadTimeline {
            remaining: file_size,
            reads: reads.clone(),
        };

        let start = tokio::time::Instant::now();
        let copied = copy_paced(reader, &mut futures::io::sink(), &permit, file_size)
            .await
            .unwrap();

        assert_eq!(file_size, copied);
        // The first chunk is free; every later read starts only once its bandwidth is
        // available, instead of transferring first and charging afterwards.
        let started: Vec<_> = reads
            .lock()
            .unwrap()
            .iter()
            .map(|at| at.duration_since(start))
            .collect();
        assert_eq!(
            vec![
                Duration::ZERO,
                Duration::from_secs(1),
                Duration::from_secs(2)
            ],
            started
        );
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
                    IndexValue::new(bytes.len() as u64),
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
        file_cache.put(key, IndexValue::new(5)).await;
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

    #[cfg(test)]
    impl FileCache {
        /// Creates a file cache that reports its bytes to `metrics`.
        fn new_with_metrics_for_test(
            local_store: ObjectStore,
            capacity: ReadableSize,
            metrics: &CacheSizeMetrics,
        ) -> FileCache {
            FileCache::new_with_metrics(local_store, capacity, None, None, false, metrics)
        }
    }

    /// Sums the bytes the collector samples for `metrics` under `label`.
    fn sampled_bytes(metrics: &CacheSizeMetrics, label: &str) -> f64 {
        use prometheus::core::Collector;

        metrics
            .collect()
            .iter()
            .flat_map(|family| family.get_metric())
            .filter(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|pair| pair.name() == "type" && pair.value() == label)
            })
            .map(|metric| metric.get_gauge().value())
            .sum()
    }

    #[tokio::test]
    async fn test_metric_follows_the_live_instances_through_the_collector() {
        let metrics = CacheSizeMetrics::new(
            prometheus::Opts::new("test_file_cache_bytes", "test gauge"),
            &["type"],
        )
        .unwrap();
        let capacity = ReadableSize::mb(10);
        let first_dir = create_temp_dir("");
        let first_store = new_fs_store(first_dir.path().to_str().unwrap());
        let first = FileCache::new_with_metrics_for_test(first_store.clone(), capacity, &metrics);
        let first_key = IndexKey::new(RegionId::new(2000, 0), FileId::random(), FileType::Parquet);
        first_store
            .write(&first.cache_file_path(first_key), b"hello".as_slice())
            .await
            .unwrap();
        first.put(first_key, IndexValue::new(5)).await;
        // A Parquet file reports under `file`; the index pool stays empty.
        assert_eq!(sampled_bytes(&metrics, "file"), 5.0);
        assert_eq!(sampled_bytes(&metrics, "index"), 0.0);

        // Two instances over two directories are sampled as one sum.
        let second_dir = create_temp_dir("");
        let second_store = new_fs_store(second_dir.path().to_str().unwrap());
        let second = FileCache::new_with_metrics_for_test(second_store.clone(), capacity, &metrics);
        let second_key = IndexKey::new(RegionId::new(2000, 1), FileId::random(), FileType::Parquet);
        second_store
            .write(&second.cache_file_path(second_key), b"hello".as_slice())
            .await
            .unwrap();
        second.put(second_key, IndexValue::new(5)).await;
        assert_eq!(sampled_bytes(&metrics, "file"), 10.0);
        assert_eq!(sampled_bytes(&metrics, "index"), 0.0);

        // Removing an entry takes its bytes out while the instance is still alive.
        first.remove(first_key).await;
        assert_eq!(sampled_bytes(&metrics, "file"), 5.0);
        assert_eq!(sampled_bytes(&metrics, "index"), 0.0);

        // Dropping an instance withdraws its contribution.
        drop(first);
        assert_eq!(sampled_bytes(&metrics, "file"), 5.0);
        drop(second);
        assert_eq!(sampled_bytes(&metrics, "file"), 0.0);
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
        let v42 = IndexKey::new(region_id, file_id, FileType::Puffin(42));
        assert_eq!(v42, parse_index_key(&v42.to_string()).unwrap());
        assert!(
            parse_index_key("5299989643269.3368731b-a556-42b8-a5df-9c31ce155095.v0.puffin")
                .is_none()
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
