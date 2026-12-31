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

//! A cache for manifest files.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common_base::readable_size::ReadableSize;
use common_telemetry::{error, info, warn};
use futures::{FutureExt, TryStreamExt};
use moka::future::Cache;
use moka::notification::RemovalCause;
use moka::policy::EvictionPolicy;
use object_store::util::join_path;
use object_store::{Buffer, ObjectStore};
use snafu::ResultExt;

use crate::cache::cache_size::{
    disk_cache_bytes_per_unit, disk_cache_metric_bytes, disk_cache_weight,
};
use crate::error::{OpenDalSnafu, Result};
use crate::metrics::{CACHE_BYTES, CACHE_HIT, CACHE_MISS};

/// Subdirectory of cached manifest files.
///
/// This must contain three layers, corresponding to [`build_prometheus_metrics_layer`](object_store::layers::build_prometheus_metrics_layer).
const MANIFEST_DIR: &str = "cache/object/manifest/";

/// Metric label for manifest files.
const MANIFEST_TYPE: &str = "manifest";

const CHUNK_SIZE: usize = 64 * 1024 * 1024; // 64MB

/// A manifest cache manages manifest files on local store and evicts files based
/// on size.
#[derive(Debug, Clone)]
pub struct ManifestCache {
    /// Local store to cache files.
    local_store: ObjectStore,
    /// Index to track cached manifest files.
    index: Cache<String, IndexValue>,
    /// Held across the startup scan so a clear cannot drain a partial index.
    recovery: Arc<tokio::sync::Mutex<()>>,
    publication: Arc<tokio::sync::RwLock<()>>,
    bytes_per_unit: u64,
}

impl ManifestCache {
    /// Invalidates all resident entries. Existing readers may retain their values.
    pub(crate) async fn invalidate_all(&self) {
        let _guard = self.recovery.lock().await;
        crate::cache::invalidate_disk_cache(&self.index, &self.publication).await;
    }

    /// Samples cache occupancy without touching the admission policy.
    pub(crate) fn stats(&self) -> common_cache::CacheStats {
        common_cache::CacheStats {
            capacity: self.index.policy().max_capacity().unwrap_or_default() * self.bytes_per_unit,
            used: self.index.weighted_size() * self.bytes_per_unit,
            entries: self.index.entry_count(),
        }
    }

    /// Creates a new manifest cache and recovers the index from local store.
    pub async fn new(
        local_store: ObjectStore,
        capacity: ReadableSize,
        ttl: Option<Duration>,
        recover_sync: bool,
    ) -> ManifestCache {
        let total_capacity = capacity.as_bytes();

        info!(
            "Initializing manifest cache with capacity: {}",
            ReadableSize(total_capacity)
        );

        let index = Self::build_cache(local_store.clone(), total_capacity, ttl);

        let cache = ManifestCache {
            local_store,
            index,
            recovery: Arc::default(),
            publication: Arc::default(),
            bytes_per_unit: disk_cache_bytes_per_unit(total_capacity),
        };

        // Recovers the cache index from local store.
        cache.recover(recover_sync).await;

        cache
    }

    /// Builds the cache.
    fn build_cache(
        local_store: ObjectStore,
        capacity: u64,
        ttl: Option<Duration>,
    ) -> Cache<String, IndexValue> {
        let bytes_per_unit = disk_cache_bytes_per_unit(capacity);
        let mut builder = Cache::builder()
            .eviction_policy(EvictionPolicy::lru())
            .weigher(move |key: &String, value: &IndexValue| {
                disk_cache_weight(
                    value.file_size.saturating_add(key.len() as u64),
                    bytes_per_unit,
                )
            })
            .max_capacity(capacity / bytes_per_unit)
            .async_eviction_listener(move |key: Arc<String>, value: IndexValue, cause| {
                let store = local_store.clone();
                // Stores files under MANIFEST_DIR.
                let file_path = join_path(MANIFEST_DIR, &key);
                async move {
                    if let RemovalCause::Replaced = cause {
                        // The cache is replaced by another file. We don't remove the same
                        // file but updates the metrics as the file is already replaced by users.
                        CACHE_BYTES
                            .with_label_values(&[MANIFEST_TYPE])
                            .sub(disk_cache_metric_bytes(value.file_size));
                        return;
                    }

                    delete_cached_manifest(&store, &file_path, value.file_size).await;
                }
                .boxed()
            });
        if let Some(ttl) = ttl {
            builder = builder.time_to_idle(ttl);
        }
        builder.build()
    }

    /// Puts a file into the cache index.
    ///
    /// The caller should ensure the file is in the correct path.
    pub(crate) async fn put(&self, key: String, value: IndexValue) {
        self.insert(key, value).await;

        // Since files can be large items, we run the pending tasks immediately.
        self.index.run_pending_tasks().await;
    }

    async fn insert(&self, key: String, value: IndexValue) {
        CACHE_BYTES
            .with_label_values(&[MANIFEST_TYPE])
            .add(disk_cache_metric_bytes(value.file_size));
        if self.index.policy().max_capacity() == Some(0) {
            // A disabled Moka cache does not notify its eviction listener.
            delete_cached_manifest(
                &self.local_store,
                &self.cache_file_path(&key),
                value.file_size,
            )
            .await;
        } else {
            let _publish = self.publication.read().await;
            self.index.insert(key, value).await;
        }
    }

    /// Gets the index value for the key.
    pub(crate) async fn get(&self, key: &str) -> Option<IndexValue> {
        self.index.get(key).await
    }

    /// Removes a file from the cache explicitly.
    pub(crate) async fn remove(&self, key: &str) {
        let file_path = self.cache_file_path(key);
        self.index.remove(key).await;
        // Always deletes the file from the local store.
        if let Err(e) = self.local_store.delete(&file_path).await {
            warn!(e; "Failed to delete a cached manifest file {}", file_path);
        }
    }

    /// Removes multiple files from the cache in batch.
    pub(crate) async fn remove_batch(&self, keys: &[String]) {
        if keys.is_empty() {
            return;
        }

        for key in keys {
            self.index.remove(key).await;
        }

        let file_paths: Vec<String> = keys.iter().map(|key| self.cache_file_path(key)).collect();

        if let Err(e) = self.local_store.delete_iter(file_paths).await {
            warn!(e; "Failed to delete cached manifest files in batch");
        }
    }

    async fn recover_inner(&self) -> Result<()> {
        let now = Instant::now();
        let mut lister = self
            .local_store
            .lister_with(MANIFEST_DIR)
            .recursive(true)
            .await
            .context(OpenDalSnafu)?;
        let (mut total_size, mut total_keys) = (0u128, 0);
        while let Some(entry) = lister.try_next().await.context(OpenDalSnafu)? {
            let meta = entry.metadata();
            if !meta.is_file() {
                continue;
            }

            let file_size = match self.local_store.stat(entry.path()).await {
                Ok(meta) => meta.content_length(),
                Err(error) if error.kind() == object_store::ErrorKind::NotFound => continue,
                Err(error) => return Err(error).context(OpenDalSnafu),
            };
            let key = entry.path().trim_start_matches(MANIFEST_DIR).to_string();
            common_telemetry::debug!("Manifest cache recover {}, size: {}", key, file_size);
            self.insert(key, IndexValue { file_size }).await;
            total_size += u128::from(file_size);
            total_keys += 1;
        }

        // Runs all pending tasks of the moka cache so that the cache size is updated
        // and the eviction policy is applied.
        self.index.run_pending_tasks().await;

        let weight = self.index.weighted_size();
        let count = self.index.entry_count();
        info!(
            "Recovered manifest cache, num_keys: {}, num_bytes: {}, count: {}, weight: {}, cost: {:?}",
            total_keys,
            total_size,
            count,
            weight,
            now.elapsed()
        );
        Ok(())
    }

    /// Recovers the index from local store.
    pub(crate) async fn recover(&self, sync: bool) {
        // Reserve the scan before spawning it, even if the task has yet to run.
        let recovery = self.recovery.clone().lock_owned().await;
        let moved_self = self.clone();
        let handle = tokio::spawn(async move {
            if let Err(err) = moved_self.recover_inner().await {
                error!(err; "Failed to recover manifest cache.")
            }
            drop(recovery);

            moved_self.clean_empty_dirs(true).await;
        });

        if sync {
            let _ = handle.await;
        }
    }

    /// Returns the cache file path for the key.
    pub(crate) fn cache_file_path(&self, key: &str) -> String {
        join_path(MANIFEST_DIR, key)
    }

    /// Gets the encoded object-store payload from cache.
    /// Returns the file data if found in cache, None otherwise.
    pub(crate) async fn get_file(&self, key: &str) -> Option<Vec<u8>> {
        if self.get(key).await.is_none() {
            CACHE_MISS.with_label_values(&[MANIFEST_TYPE]).inc();
            return None;
        }

        let cache_file_path = self.cache_file_path(key);
        match self.local_store.read(&cache_file_path).await {
            Ok(data) => {
                CACHE_HIT.with_label_values(&[MANIFEST_TYPE]).inc();
                Some(data.to_vec())
            }
            Err(e) => {
                warn!(e; "Failed to read cached manifest file {}", cache_file_path);
                CACHE_MISS.with_label_values(&[MANIFEST_TYPE]).inc();
                None
            }
        }
    }

    /// Caches the object-store payload verbatim, before decompression.
    pub(crate) async fn put_file(&self, key: String, data: impl Into<Buffer>) {
        let cache_file_path = self.cache_file_path(&key);
        let data = data.into();
        let file_size = data.len() as u64;

        if let Err(e) = self
            .local_store
            .write_with(&cache_file_path, data)
            .chunk(CHUNK_SIZE)
            .await
        {
            warn!(e; "Failed to write manifest to cache {}", cache_file_path);
            return;
        }

        self.put(key, IndexValue { file_size }).await;
    }

    /// Removes empty directories recursively under the manifest cache directory.
    ///
    /// If `check_mtime` is true, only removes directories that have not been modified
    /// for at least 1 hour.
    pub(crate) async fn clean_empty_dirs(&self, check_mtime: bool) {
        info!("Clean empty dirs start");

        let root = self.local_store.info().root();
        let manifest_dir = PathBuf::from(root).join(MANIFEST_DIR);
        let manifest_dir_clone = manifest_dir.clone();

        let result = tokio::task::spawn_blocking(move || {
            Self::clean_empty_dirs_sync(&manifest_dir_clone, check_mtime)
        })
        .await;

        match result {
            Ok(Ok(())) => {
                info!("Clean empty dirs end");
            }
            Ok(Err(e)) => {
                warn!(e; "Failed to clean empty directories under {}", manifest_dir.display());
            }
            Err(e) => {
                warn!(e; "Failed to spawn blocking task for cleaning empty directories");
            }
        }
    }

    /// Removes all manifest files under the given directory from cache and cleans up empty directories.
    pub(crate) async fn clean_manifests(&self, dir: &str) {
        info!("Clean manifest cache for directory: {}", dir);

        let cache_dir = join_path(MANIFEST_DIR, dir);
        let mut lister = match self
            .local_store
            .lister_with(&cache_dir)
            .recursive(true)
            .await
        {
            Ok(lister) => lister,
            Err(e) => {
                warn!(e; "Failed to list manifest files under {}", cache_dir);
                return;
            }
        };

        let mut keys_to_remove = Vec::new();
        loop {
            match lister.try_next().await {
                Ok(Some(entry)) => {
                    let meta = entry.metadata();
                    if meta.is_file() {
                        keys_to_remove
                            .push(entry.path().trim_start_matches(MANIFEST_DIR).to_string());
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    warn!(e; "Failed to read entry while listing {}", cache_dir);
                    break;
                }
            }
        }

        info!(
            "Going to remove files from manifest cache, files: {:?}",
            keys_to_remove
        );

        // Removes all files from cache in batch
        self.remove_batch(&keys_to_remove).await;

        // Cleans up empty directories under the given dir
        let root = self.local_store.info().root();
        let dir_path = PathBuf::from(root).join(&cache_dir);
        let dir_path_clone = dir_path.clone();

        let result = tokio::task::spawn_blocking(move || {
            Self::clean_empty_dirs_sync(&dir_path_clone, false)
        })
        .await;

        match result {
            Ok(Ok(())) => {
                info!("Cleaned manifest cache for directory: {}", dir);
            }
            Ok(Err(e)) => {
                warn!(e; "Failed to clean empty directories under {}", dir_path.display());
            }
            Err(e) => {
                warn!(e; "Failed to spawn blocking task for cleaning empty directories");
            }
        }
    }

    /// Synchronously removes empty directories recursively.
    ///
    /// If `check_mtime` is true, only removes directories that have not been modified
    /// for at least 1 hour.
    fn clean_empty_dirs_sync(dir: &PathBuf, check_mtime: bool) -> std::io::Result<()> {
        let is_empty = Self::remove_empty_dirs_recursive_sync(dir, check_mtime)?;
        if is_empty {
            if let Err(e) = std::fs::remove_dir(dir) {
                if e.kind() != std::io::ErrorKind::NotFound {
                    warn!(e; "Failed to remove empty root dir {}", dir.display());
                    return Err(e);
                } else {
                    info!("Empty root dir not found before removal {}", dir.display());
                }
            } else {
                info!(
                    "Removed empty root dir {} from manifest cache",
                    dir.display()
                );
            }
        }
        Ok(())
    }

    fn remove_empty_dirs_recursive_sync(dir: &PathBuf, check_mtime: bool) -> std::io::Result<bool> {
        common_telemetry::debug!(
            "Maybe remove empty dir: {:?}, check_mtime: {}",
            dir,
            check_mtime
        );
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Directory doesn't exist, treat as already removed (empty)
                return Ok(true);
            }
            Err(e) => return Err(e),
        };

        let mut is_empty = true;
        // Iterates all entries under the directory.
        // We have to check all entries to clean up all empty subdirectories.
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            let metadata = std::fs::metadata(&path)?;

            if metadata.is_dir() {
                // Checks if we should skip this directory based on modification time
                if check_mtime
                    && let Ok(modified) = metadata.modified()
                    && let Ok(elapsed) = modified.elapsed()
                    && elapsed < Duration::from_secs(3600)
                {
                    common_telemetry::debug!("Skip directory by mtime, elapsed: {:?}", elapsed);
                    // Only removes if not modified for at least 1 hour.
                    is_empty = false;
                    continue;
                }

                let subdir_empty = Self::remove_empty_dirs_recursive_sync(&path, check_mtime)?;
                if subdir_empty {
                    if let Err(e) = std::fs::remove_dir(&path) {
                        if e.kind() != std::io::ErrorKind::NotFound {
                            warn!(e; "Failed to remove empty directory {}", path.display());
                            is_empty = false;
                        } else {
                            info!(
                                "Empty directory {} not found before removal",
                                path.display()
                            );
                        }
                    } else {
                        info!(
                            "Removed empty directory {} from manifest cache",
                            path.display()
                        );
                    }
                } else {
                    is_empty = false;
                }
            } else {
                is_empty = false;
            }
        }

        Ok(is_empty)
    }
}

async fn delete_cached_manifest(store: &ObjectStore, path: &str, file_size: u64) {
    match store.delete(path).await {
        Ok(()) => {
            CACHE_BYTES
                .with_label_values(&[MANIFEST_TYPE])
                .sub(disk_cache_metric_bytes(file_size));
        }
        Err(error) => {
            warn!(error; "Failed to delete cached manifest file {}", path);
        }
    }
}

/// An entity that describes the file in the manifest cache.
///
/// It should only keep minimal information needed by the cache.
#[derive(Debug, Clone)]
pub(crate) struct IndexValue {
    /// Size of the file in bytes.
    pub(crate) file_size: u64,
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
    async fn test_clear_cache_waits_for_manifest_recovery() {
        let dir = create_temp_dir("");
        let faults = crate::test_util::DeltaFaults::default();
        let store = new_fs_store(dir.path().to_str().unwrap()).layer(faults.layer());
        let capacity = ReadableSize::mb(10);
        let path = join_path(MANIFEST_DIR, "region_1/manifest/00000000000000000007.json");
        store.write(&path, "old").await.unwrap();
        faults.list_gate.arm();
        let cache = ManifestCache::new(store.clone(), capacity, None, false).await;
        faults.list_gate.wait_entered().await;
        let mut clear = std::pin::pin!(cache.invalidate_all());
        assert!(futures::poll!(&mut clear).is_pending());
        faults.list_gate.release();
        tokio::time::timeout(Duration::from_secs(5), clear)
            .await
            .unwrap();
        assert!(!store.exists(&path).await.unwrap());
        let reopened = ManifestCache::new(store, capacity, None, true).await;
        assert_eq!(reopened.stats().entries, 0);
    }

    #[tokio::test]
    async fn test_clear_cache_removes_manifests_before_recovery() {
        let dir = create_temp_dir("");
        let store = new_fs_store(dir.path().to_str().unwrap());
        let cache = ManifestCache::new(store.clone(), ReadableSize::mb(10), None, true).await;
        let key = "region_1/manifest/00000000000000000007.json";
        cache
            .put_file(key.to_string(), b"manifest".as_slice())
            .await;
        assert!(cache.get(key).await.is_some());
        cache.invalidate_all().await;
        assert!(!store.exists(&cache.cache_file_path(key)).await.unwrap());
        drop(cache);
        let recovered = ManifestCache::new(store, ReadableSize::mb(10), None, true).await;
        assert_eq!(recovered.stats().entries, 0);
    }

    #[tokio::test]
    async fn test_manifest_cache_basic() {
        common_telemetry::init_default_ut_logging();

        let dir = create_temp_dir("");
        let local_store = new_fs_store(dir.path().to_str().unwrap());

        let cache = ManifestCache::new(local_store.clone(), ReadableSize::mb(10), None, true).await;
        let key = "region_1/manifest/00000000000000000007.json";
        let file_path = cache.cache_file_path(key);

        // Get an empty file.
        assert!(cache.get(key).await.is_none());

        // Write a file.
        local_store
            .write(&file_path, b"manifest content".as_slice())
            .await
            .unwrap();
        // Add to the cache.
        cache
            .put(key.to_string(), IndexValue { file_size: 16 })
            .await;

        // Get the cached value.
        let value = cache.get(key).await.unwrap();
        assert_eq!(16, value.file_size);

        // Get weighted size.
        cache.index.run_pending_tasks().await;
        assert_eq!(59, cache.index.weighted_size());

        // Remove the file.
        cache.remove(key).await;
        cache.index.run_pending_tasks().await;
        assert!(cache.get(key).await.is_none());

        // Ensure all pending tasks of the moka cache is done before assertion.
        cache.index.run_pending_tasks().await;

        // The file also not exists.
        assert!(!local_store.exists(&file_path).await.unwrap());
        assert_eq!(0, cache.index.weighted_size());
    }

    #[tokio::test]
    async fn test_manifest_weight_includes_key_before_rounding() {
        let store = ObjectStore::new(object_store::services::Memory::default()).unwrap();
        let budget = ReadableSize::gb(4).as_bytes();
        let cache = ManifestCache::new(store.clone(), ReadableSize(budget), None, true).await;
        let key = "region/manifest/1.json";
        let path = cache.cache_file_path(key);

        // Model a large payload without allocating its bytes.
        store.write(&path, "payload").await.unwrap();
        let file_size = budget - key.len() as u64;
        cache.put(key.to_string(), IndexValue { file_size }).await;
        assert_eq!(cache.get(key).await.unwrap().file_size, file_size);
        assert_eq!(cache.index.weighted_size(), budget / 2);

        cache.remove(key).await;
        cache.index.run_pending_tasks().await;
        store.write(&path, "payload").await.unwrap();
        cache
            .put(
                key.to_string(),
                IndexValue {
                    file_size: file_size + 1,
                },
            )
            .await;
        assert!(cache.get(key).await.is_none());
        assert!(!store.exists(&path).await.unwrap());
    }

    #[tokio::test]
    async fn test_manifest_cache_recover() {
        common_telemetry::init_default_ut_logging();

        let dir = create_temp_dir("");
        let local_store = new_fs_store(dir.path().to_str().unwrap());
        let cache = ManifestCache::new(local_store.clone(), ReadableSize::mb(10), None, true).await;

        // Write some manifest files with different paths
        let keys = [
            "region_1/manifest/00000000000000000001.json",
            "region_1/manifest/00000000000000000002.json",
            "region_1/manifest/00000000000000000001.checkpoint",
            "region_2/manifest/00000000000000000001.json",
        ];

        let mut total_size = 0;
        for (i, key) in keys.iter().enumerate() {
            let file_path = cache.cache_file_path(key);
            let content = format!("manifest-{}", i).into_bytes();
            local_store
                .write(&file_path, content.clone())
                .await
                .unwrap();

            // Add to the cache.
            cache
                .put(
                    key.to_string(),
                    IndexValue {
                        file_size: content.len() as u64,
                    },
                )
                .await;
            total_size += content.len() + key.len();
        }

        // Create a new cache instance which will automatically recover from local store
        let cache = ManifestCache::new(local_store.clone(), ReadableSize::mb(10), None, true).await;

        // Check size.
        cache.index.run_pending_tasks().await;
        let total_cached = cache.index.weighted_size() as usize;
        assert_eq!(total_size, total_cached);

        // Verify all files
        for (i, key) in keys.iter().enumerate() {
            let value = cache.get(key).await.unwrap();
            assert_eq!(format!("manifest-{}", i).len() as u64, value.file_size);
        }
    }

    #[tokio::test]
    async fn test_cache_file_path() {
        let dir = create_temp_dir("");
        let local_store = new_fs_store(dir.path().to_str().unwrap());
        let cache = ManifestCache::new(local_store, ReadableSize::mb(10), None, true).await;

        assert_eq!(
            "cache/object/manifest/region_1/manifest/00000000000000000007.json",
            cache.cache_file_path("region_1/manifest/00000000000000000007.json")
        );
        assert_eq!(
            "cache/object/manifest/region_1/manifest/00000000000000000007.checkpoint",
            cache.cache_file_path("region_1/manifest/00000000000000000007.checkpoint")
        );
    }

    #[tokio::test]
    async fn test_clean_empty_dirs_sync_no_mtime_check() {
        common_telemetry::init_default_ut_logging();

        let dir = create_temp_dir("");
        let root = PathBuf::from(dir.path());

        // Create a directory structure:
        // root/
        //   empty_dir1/
        //   empty_dir2/
        //     empty_subdir/
        //   non_empty_dir/
        //     file.txt
        //   nested/
        //     empty_subdir1/
        //     non_empty_subdir/
        //       file.txt

        let empty_dir1 = root.join("empty_dir1");
        let empty_dir2 = root.join("empty_dir2");
        let empty_subdir = empty_dir2.join("empty_subdir");
        let non_empty_dir = root.join("non_empty_dir");
        let nested = root.join("nested");
        let nested_empty = nested.join("empty_subdir1");
        let nested_non_empty = nested.join("non_empty_subdir");

        // Create directories
        std::fs::create_dir_all(&empty_dir1).unwrap();
        std::fs::create_dir_all(&empty_subdir).unwrap();
        std::fs::create_dir_all(&non_empty_dir).unwrap();
        std::fs::create_dir_all(&nested_empty).unwrap();
        std::fs::create_dir_all(&nested_non_empty).unwrap();

        // Create files in non-empty directories
        std::fs::write(non_empty_dir.join("file.txt"), b"content").unwrap();
        std::fs::write(nested_non_empty.join("file.txt"), b"content").unwrap();

        // Verify initial state
        assert!(empty_dir1.exists());
        assert!(empty_dir2.exists());
        assert!(empty_subdir.exists());
        assert!(non_empty_dir.exists());
        assert!(nested.exists());
        assert!(nested_empty.exists());
        assert!(nested_non_empty.exists());

        // Clean empty directories with check_mtime = false
        ManifestCache::clean_empty_dirs_sync(&root, false).unwrap();

        // Verify empty directories are removed
        assert!(!empty_dir1.exists());
        assert!(!empty_dir2.exists());
        assert!(!empty_subdir.exists());
        assert!(!nested_empty.exists());

        // Verify non-empty directories still exist
        assert!(non_empty_dir.exists());
        assert!(non_empty_dir.join("file.txt").exists());
        assert!(nested.exists());
        assert!(nested_non_empty.exists());
        assert!(nested_non_empty.join("file.txt").exists());
    }

    #[tokio::test]
    async fn test_clean_empty_dirs_sync_with_mtime_check() {
        common_telemetry::init_default_ut_logging();

        let dir = create_temp_dir("");
        let root = PathBuf::from(dir.path());

        // Create a directory structure with recently created empty directories
        // root/
        //   empty_dir1/
        //   empty_dir2/
        //     empty_subdir/
        //   non_empty_dir/
        //     file.txt

        let empty_dir1 = root.join("empty_dir1");
        let empty_dir2 = root.join("empty_dir2");
        let empty_subdir = empty_dir2.join("empty_subdir");
        let non_empty_dir = root.join("non_empty_dir");

        // Create directories
        std::fs::create_dir_all(&empty_dir1).unwrap();
        std::fs::create_dir_all(&empty_subdir).unwrap();
        std::fs::create_dir_all(&non_empty_dir).unwrap();

        // Create file in non-empty directory
        std::fs::write(non_empty_dir.join("file.txt"), b"content").unwrap();

        // Verify initial state
        assert!(empty_dir1.exists());
        assert!(empty_dir2.exists());
        assert!(empty_subdir.exists());
        assert!(non_empty_dir.exists());

        // Clean empty directories with check_mtime = true
        // Since the directories were just created (mtime < 1 hour), they should NOT be removed
        ManifestCache::clean_empty_dirs_sync(&root, true).unwrap();

        // Verify empty directories are NOT removed (they're too recent)
        assert!(empty_dir1.exists());
        assert!(empty_dir2.exists());
        assert!(empty_subdir.exists());

        // Verify non-empty directory still exists
        assert!(non_empty_dir.exists());
        assert!(non_empty_dir.join("file.txt").exists());
    }
}
