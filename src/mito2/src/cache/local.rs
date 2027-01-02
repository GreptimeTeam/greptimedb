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

//! A cache for whole immutable data files on one local directory.
//!
//! It serves the data objects of the read path: a Parquet data file and every part of a Narthex
//! samples or series index artifact, all in one budget. A `FileType::Puffin` index is not a data
//! object, so a write of one fails with [`LocalFileError::UnsupportedType`] before a byte is
//! staged. The cache keeps the write cache's layout: staged bytes live under `<root>/tmp/` and
//! published files under `<root>/cache/object/write/<region>.<file>.<type>`. A published file name
//! is reversible, so [`LocalFileCache::new`] rebuilds the index from names and file lengths without
//! reading any file content. The cache owns its directory: it refuses a second instance on the same
//! root, removes abandoned staging files on startup, and never writes outside the root.

use std::collections::{HashMap, HashSet};
use std::fmt::{self, Debug};
use std::fs::{self, File};
use std::io::{self, Write};
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use common_base::readable_size::ReadableSize;
use common_cache::metrics::CacheSizeRegistration;
use common_error::ext::{ErrorExt, RetryHint, retry_hint_from_io_error};
use common_error::status_code::StatusCode;
use common_macro::stack_trace_debug;
use common_runtime::runtime::RuntimeTrait;
use common_telemetry::{error, info, warn};
use futures::Stream;
use moka::notification::RemovalCause;
use object_store::{ATOMIC_WRITE_DIR, ErrorKind, ObjectStore};
use prometheus::IntCounter;
use snafu::{Location, OptionExt, ResultExt, Snafu};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::sleep;
use uuid::Uuid;

use crate::access_layer::build_fs_cache_store;
use crate::cache::file_cache::{FileCache, FileCacheLedger, IndexValue, RecoverSummary};
use crate::cache::{FileCacheKey, FileType};
use crate::error::Error as EngineError;
use crate::metrics::{
    LOCAL_FILE_CACHE_BYTES, LOCAL_FILE_CACHE_CLEANED_STAGED_FILES_TOTAL,
    LOCAL_FILE_CACHE_EVICTED_BYTES_TOTAL, LOCAL_FILE_CACHE_EVICTED_OBJECT_AGE_SECONDS,
    LOCAL_FILE_CACHE_EVICTED_OBJECT_HITS, LOCAL_FILE_CACHE_EVICTIONS_TOTAL, LOCAL_FILE_CACHE_FILES,
    LOCAL_FILE_CACHE_IO_BYTES_TOTAL, LOCAL_FILE_CACHE_IO_DURATION_SECONDS,
    LOCAL_FILE_CACHE_IO_ERRORS_TOTAL, LOCAL_FILE_CACHE_LOOKUPS_TOTAL,
    LOCAL_FILE_CACHE_RECOVERED_BYTES_TOTAL, LOCAL_FILE_CACHE_RECOVERED_FILES_TOTAL,
    LOCAL_FILE_CACHE_RECOVERY_DURATION_SECONDS,
};

/// File that guards exclusive use of a cache directory.
const LOCK_FILE: &str = "cache.lock";

/// Largest chunk a stream read returns.
const READ_CHUNK_BYTES: usize = 1024 * 1024;

/// Interval between housekeeping runs that expire idle files and retry deletions.
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(1);

/// Longest idle time the cache accepts. Moka rejects longer values by panicking, so the cache
/// rejects them with a configuration error instead.
const MAX_TTL: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);

/// Options of an independent [`LocalFileCache`].
pub struct LocalFileCacheOptions {
    /// Bytes the index holds before it evicts. A file that does not fit alone is rejected.
    ///
    /// This bounds the indexed bytes, which is what the cache evicts against. It does not bound
    /// the directory: a writer stages its bytes under `<root>/tmp/` before publishing, and an
    /// evicted file stays on disk, and stays counted in [`LocalFileUsage::occupied_bytes`], until
    /// its last reader closes. A caller that needs a physical bound keeps `occupied_bytes` plus
    /// the bytes it lets in flight inside its own budget; [`LocalFileUsage::writers`] and
    /// [`LocalFileWriter::written`] report that in-flight state.
    pub capacity: ReadableSize,
    /// Idle time after which a file expires. A read restarts the timer.
    pub ttl: Option<Duration>,
    /// Optional observer of the disk accounting.
    pub observer: Option<Arc<dyn LocalFileCacheObserver>>,
}

impl LocalFileCacheOptions {
    /// Returns options for a cache that holds `capacity` bytes and never expires a file.
    pub fn new(capacity: ReadableSize) -> Self {
        Self {
            capacity,
            ttl: None,
            observer: None,
        }
    }
}

impl Debug for LocalFileCacheOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalFileCacheOptions")
            .field("capacity", &self.capacity)
            .field("ttl", &self.ttl)
            .field("observer", &self.observer.is_some())
            .finish()
    }
}

/// One generation leaving the index. Residence time and lookup hits start at publication or
/// recovery and stop at eviction, even if open readers still pin the file on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalFileEviction {
    /// Evicted object key.
    pub key: FileCacheKey,
    /// File size in bytes.
    pub size: u64,
    /// Reason the index dropped the entry.
    pub cause: LocalFileEvictionCause,
    /// Elapsed time between publication/recovery and eviction.
    pub age: Duration,
    /// Successful opens served by this generation before eviction.
    pub hits: u64,
}

/// Why an indexed file was removed from the local file cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalFileEvictionCause {
    /// Evicted to stay within the configured index capacity.
    Capacity,
    /// Evicted because the idle TTL elapsed.
    Expired,
    /// Explicitly invalidated or forgotten.
    Explicit,
}

impl LocalFileEvictionCause {
    fn as_metric_label(self) -> &'static str {
        match self {
            Self::Capacity => "capacity",
            Self::Expired => "expired",
            Self::Explicit => "explicit",
        }
    }
}

/// Disk accounting transitions of one cache instance.
///
/// The calls describe the files of one instance for as long as it lives: a file reports
/// `occupied` when the instance charges it, including when recovery finds it on disk, and
/// `released` when its bytes leave the budget, including a file that was evicted while a reader
/// held it. `released` follows the `occupied` of the same file at most once. The `evicted` event
/// is recorded when the index drops an entry before physical unlinking; `released` may happen
/// later once every reader closes its handle. During startup recovery, observer notifications are
/// buffered and delivered after initialization succeeds, so an evicted file may already have been
/// unlinked by the time `evicted` runs. Observer callbacks must not block or rely on unwinding, as
/// panics are caught and logged to keep file reclamation running. Calls for different files may
/// arrive in any order: use the events to mirror byte totals, not to reconstruct a sequence across
/// files.
///
/// The events end with the instance. A cache dropped with files still on disk does not report
/// them as released, because the bytes are still there, and the next instance on the same
/// directory reports them as occupied again. A caller that mirrors totals therefore scopes the
/// observer to one instance and resets it when it reopens the directory.
pub trait LocalFileCacheObserver: Send + Sync + 'static {
    /// `size` bytes of `key` now occupy the disk.
    fn occupied(&self, key: FileCacheKey, size: u64);

    /// The bytes of `key` left the disk.
    fn released(&self, key: FileCacheKey, size: u64);

    /// The index evicted one generation. Disk release may follow later once readers close.
    fn evicted(&self, _event: LocalFileEviction) {}
}

/// Point-in-time usage of one [`LocalFileCache`].
///
/// The byte counts are exact object bytes, not the rounded weights Moka evicts against, and they
/// exclude the staging files of in-progress writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalFileUsage {
    /// Capacity the cache was created with. See [`LocalFileCacheOptions::capacity`] for what it
    /// bounds.
    pub capacity_bytes: u64,
    /// Bytes still on disk. Includes a file that was evicted while a reader holds it open and a
    /// file whose removal is still pending.
    pub occupied_bytes: u64,
    /// Files on disk, including a file that was evicted while a reader holds it open.
    pub files: u64,
    /// Writers that have not published or discarded yet. Each may hold up to `capacity` staged
    /// bytes under `<root>/tmp/`.
    pub writers: usize,
}

/// Extended point-in-time accounting snapshot of one [`LocalFileCache`].
///
/// Byte and file totals exclude staging files of in-progress writes, matching [`LocalFileUsage`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalFileStats {
    /// Capacity the cache was created with.
    pub capacity_bytes: u64,
    /// Total bytes on disk, excluding staging files. Includes indexed generations, evicted
    /// generations awaiting unlink, and unlinked generations still pinned by active readers.
    pub occupied_bytes: u64,
    /// Bytes of currently indexed generations.
    pub indexed_bytes: u64,
    /// Bytes of evicted/unlinked generations kept on disk by active readers.
    pub pinned_evicted_bytes: u64,
    /// Total files on disk, excluding staging files. Includes indexed generations, evicted
    /// generations awaiting unlink, and unlinked generations still pinned by active readers.
    pub files: u64,
    /// Files currently indexed.
    pub indexed_files: u64,
    /// Evicted/unlinked files kept on disk by active readers.
    pub pinned_evicted_files: u64,
    /// Files whose deletion failed and awaits background retry.
    pub pending_unlinks: usize,
    /// Active reader pins holding file generations open.
    pub active_readers: usize,
    /// Writers that have not published or discarded yet.
    pub writers: usize,
}

/// A cache of whole immutable data files over one local directory.
///
/// Files are keyed by [`FileCacheKey`] alone: the physical region, the file id and the file type,
/// which together identify one immutable object. A Parquet data file and each part of a Narthex
/// samples or series index artifact are served; a Puffin index is rejected, and the bytes on disk
/// are exactly the object bytes, so a file written here reads as the object it came from.
///
/// Clones share the index, the disk budget and the directory lock.
#[derive(Clone, Debug)]
pub struct LocalFileCache {
    inner: Arc<LocalCacheInner>,
}

struct LocalCacheInner {
    cache: FileCache,
    ledger: Arc<LocalLedger>,
    directory: Arc<Directory>,
    capacity_bytes: u64,
    _metrics: Vec<CacheSizeRegistration>,
}

impl Debug for LocalCacheInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalCacheInner")
            .field("cache", &self.cache)
            .field("ledger", &self.ledger)
            .field("directory", &self.directory)
            .field("capacity_bytes", &self.capacity_bytes)
            .finish()
    }
}

/// Owns one cache directory.
///
/// Every task that still opens, reads or removes a file of the directory holds this guard, so
/// the lock is released only after the last of them is gone.
#[derive(Debug)]
struct Directory {
    root: PathBuf,
    _lock: File,
}

impl LocalFileCache {
    /// Opens `root` for exclusive use, removes abandoned staging files and recovers the index.
    ///
    /// Recovery runs to completion before this returns, so a caller never serves a file that the
    /// index does not know about yet. A scan failure is reported instead of leaving the cache in
    /// a half-recovered state.
    pub async fn new(
        root: impl AsRef<Path>,
        options: LocalFileCacheOptions,
    ) -> Result<Self, LocalFileError> {
        options.validate()?;
        let root = root.as_ref().to_path_buf();
        if root.as_os_str().is_empty() {
            return InvalidConfigSnafu {
                reason: "root must not be empty",
            }
            .fail();
        }
        let path = root
            .to_str()
            .with_context(|| NonUtf8PathSnafu {
                path: root.display().to_string(),
            })?
            .to_owned();
        let capacity_bytes = options.capacity.as_bytes();
        // One task owns the lock, the cleanup and the recovery. A caller that stops waiting
        // cannot hand the directory to a second instance while the cleanup still runs.
        let inner = common_runtime::global_runtime()
            .spawn(async move { initialize(path, options, capacity_bytes).await })
            .await
            .context(JoinSnafu)??;
        // Publish the recovery charges only once the caller receives the cache, so a dropped
        // initialization leaves no accounting behind. Neither call awaits.
        inner.ledger.finish_recovery();
        Self::spawn_maintenance(Arc::downgrade(&inner));
        Ok(Self { inner })
    }

    /// Reports the current usage without touching the filesystem.
    pub fn usage(&self) -> LocalFileUsage {
        self.inner.ledger.usage(self.inner.capacity_bytes)
    }

    /// Reports detailed storage, reader-pinning, and concurrency stats without touching the filesystem.
    pub fn stats(&self) -> LocalFileStats {
        self.inner.ledger.stats(self.inner.capacity_bytes)
    }

    /// Opens one published generation, or returns `None` if the file is not cached.
    ///
    /// The returned reader keeps its generation on disk after an eviction and stays readable
    /// until it is dropped. A lookup refreshes the idle timer of the entry.
    pub async fn open(&self, key: FileCacheKey) -> Result<Option<LocalFileReader>, LocalFileError> {
        let kind = file_type_label(key.file_type);
        // A read restarts the idle timer, so consult the index before the accounting below.
        if self.inner.cache.get(key).await.is_none() {
            LOCAL_FILE_CACHE_LOOKUPS_TOTAL
                .with_label_values(&[kind, "miss"])
                .inc();
            return Ok(None);
        }
        let Some(pin) = self.inner.ledger.pin(key) else {
            LOCAL_FILE_CACHE_LOOKUPS_TOTAL
                .with_label_values(&[kind, "miss"])
                .inc();
            return Ok(None);
        };
        // The reservation keeps the name from being republished while the handle is opened, so
        // a descriptor can never belong to a generation other than the one this reader pins.
        let claim = self.inner.ledger.begin_open(key);
        let path = self.path(key);
        let inner = self.inner.clone();
        let handle_pin = pin.clone();
        // The descriptor, its pin, the reservation and the directory travel together, so a
        // caller that stops waiting leaves none of them behind.
        let opened = common_runtime::global_runtime()
            .spawn_blocking(move || {
                let started = Instant::now();
                let file = match File::open(&path) {
                    Ok(file) => file,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        LOCAL_FILE_CACHE_IO_DURATION_SECONDS
                            .with_label_values(&["open"])
                            .observe(started.elapsed().as_secs_f64());
                        return Ok(None);
                    }
                    Err(error) => {
                        LOCAL_FILE_CACHE_IO_DURATION_SECONDS
                            .with_label_values(&["open"])
                            .observe(started.elapsed().as_secs_f64());
                        LOCAL_FILE_CACHE_IO_ERRORS_TOTAL
                            .with_label_values(&["open"])
                            .inc();
                        return Err(error).context(IoSnafu);
                    }
                };
                let len = match file.metadata() {
                    Ok(meta) => meta.len(),
                    Err(error) => {
                        LOCAL_FILE_CACHE_IO_DURATION_SECONDS
                            .with_label_values(&["open"])
                            .observe(started.elapsed().as_secs_f64());
                        LOCAL_FILE_CACHE_IO_ERRORS_TOTAL
                            .with_label_values(&["open"])
                            .inc();
                        return Err(error).context(IoSnafu);
                    }
                };
                LOCAL_FILE_CACHE_IO_DURATION_SECONDS
                    .with_label_values(&["open"])
                    .observe(started.elapsed().as_secs_f64());
                // Bind the descriptor to its generation before the name can be reused.
                if !inner.ledger.is_current(&key, handle_pin.lease()) || len != handle_pin.size() {
                    return Ok(None);
                }
                let state = Arc::new(ReaderState {
                    file,
                    size: len,
                    _pin: handle_pin,
                    _cache: inner,
                    #[cfg(test)]
                    gate: Mutex::new(None),
                });
                // From here the lease protects the bytes; the name may be reused again.
                drop(claim);
                Ok::<_, LocalFileError>(Some(state))
            })
            .await
            .context(JoinSnafu)??;
        match opened {
            Some(state) => {
                pin.lease().hits.fetch_add(1, Ordering::Relaxed);
                LOCAL_FILE_CACHE_LOOKUPS_TOTAL
                    .with_label_values(&[kind, "hit"])
                    .inc();
                Ok(Some(LocalFileReader { state }))
            }
            None => {
                LOCAL_FILE_CACHE_LOOKUPS_TOTAL
                    .with_label_values(&[kind, "invalidated"])
                    .inc();
                self.invalidate_generation(key, &pin).await;
                Ok(None)
            }
        }
    }

    /// Reserves the name for one writer. The object becomes visible only after `commit`.
    ///
    /// The returned writer owns the name until it publishes, discards or is dropped. An evicted
    /// file that a reader still holds releases its name immediately and keeps charging its bytes.
    ///
    /// A key of a `FileType::Puffin` index, which is not a data object, fails with
    /// [`LocalFileError::UnsupportedType`]. A key whose file exists, is being written, or is being
    /// invalidated fails with [`LocalFileError::Exists`], and a size hint the cache cannot hold
    /// fails with [`LocalFileError::TooLarge`].
    pub async fn writer(
        &self,
        key: FileCacheKey,
        size_hint: Option<u64>,
    ) -> Result<LocalFileWriter, LocalFileError> {
        if !self.inner.cache.is_file_type_enabled(key.file_type) {
            return UnsupportedTypeSnafu {
                file_type: key.file_type.to_string(),
            }
            .fail();
        }
        if let Some(size) = size_hint {
            self.check_fits(key, size)?;
        }
        // The slot frees the name if this future is dropped before the writer exists.
        let slot = self
            .inner
            .ledger
            .begin_write(key)
            .with_context(|| ExistsSnafu {
                key: key.to_string(),
            })?;
        let directory = self.inner.directory.clone();
        let stage = match common_runtime::global_runtime()
            .spawn_blocking(move || StagedFile::new(directory))
            .await
        {
            Ok(Ok(stage)) => stage,
            Ok(Err(error)) => return Err(error),
            Err(error) => return Err(error).context(JoinSnafu),
        };
        Ok(LocalFileWriter {
            cache: self.clone(),
            key,
            size_hint,
            written: 0,
            stage: Some(stage),
            pending: None,
            slot: Some(slot),
            poisoned: false,
        })
    }

    /// Drops the index entry of a generation whose file disappeared or no longer matches, and
    /// removes the file.
    ///
    /// The ledger reserves the name for the whole operation: no writer can publish a replacement
    /// until this invalidation drops its guard.
    async fn invalidate_generation(&self, key: FileCacheKey, pin: &LeasePin) {
        let Some(_claim) = self.inner.ledger.begin_unlink(key, pin.generation()) else {
            return;
        };
        self.inner.cache.forget_file(key).await;
    }

    /// Path of the published file of `key`.
    fn path(&self, key: FileCacheKey) -> PathBuf {
        self.inner
            .directory
            .root
            .join(self.inner.cache.cache_file_path(key))
    }

    fn check_fits(&self, key: FileCacheKey, size: u64) -> Result<(), LocalFileError> {
        if !self.inner.cache.can_retain(key, size) {
            return TooLargeSnafu {
                key: key.to_string(),
                size,
                capacity: self.inner.capacity_bytes,
            }
            .fail();
        }
        Ok(())
    }

    /// Expires idle files and retries failed deletions even on a cache without requests.
    fn spawn_maintenance(inner: Weak<LocalCacheInner>) {
        common_runtime::global_runtime().spawn(async move {
            loop {
                sleep(MAINTENANCE_INTERVAL).await;
                let Some(inner) = inner.upgrade() else {
                    break;
                };
                inner.cache.run_pending_tasks().await;
                retry_unlinks(&inner).await;
            }
        });
    }
}

impl LocalFileCacheOptions {
    fn validate(&self) -> Result<(), LocalFileError> {
        if self.capacity.as_bytes() == 0 {
            return InvalidConfigSnafu {
                reason: "capacity must be positive",
            }
            .fail();
        }
        if let Some(ttl) = self.ttl
            && (ttl.is_zero() || ttl > MAX_TTL)
        {
            return InvalidConfigSnafu {
                reason: "idle time must be between 1ns and 100 years",
            }
            .fail();
        }
        Ok(())
    }
}

/// Opens the directory and recovers its index while holding the lock end to end.
async fn initialize(
    path: String,
    options: LocalFileCacheOptions,
    capacity_bytes: u64,
) -> Result<Arc<LocalCacheInner>, LocalFileError> {
    // Validate the directory before anything removes files below it: the store setup cleans
    // `tmp/`, and an empty or relative root would clean the process working directory.
    let directory = common_runtime::global_runtime()
        .spawn_blocking(move || prepare_root(PathBuf::from(path)))
        .await
        .context(JoinSnafu)??;
    let root_path = directory
        .root
        .to_str()
        .with_context(|| NonUtf8PathSnafu {
            path: directory.root.display().to_string(),
        })?
        .to_owned();
    // Shares the write cache's staging directory name, but only removes the files this cache
    // wrote; the write cache's earlier cleanups stay its own business.
    let cleaned = clean_staged_files(&directory.root).await?;
    if cleaned > 0 {
        LOCAL_FILE_CACHE_CLEANED_STAGED_FILES_TOTAL.inc_by(cleaned);
    }
    let store = {
        let path = root_path.clone();
        // OpenDAL reads the root and creates `atomic_write_dir` with synchronous calls.
        common_runtime::global_runtime()
            .spawn_blocking(move || build_fs_cache_store(&path))
            .await
            .context(JoinSnafu)?
            .context(StoreSnafu)?
    };
    let ledger = Arc::new(LocalLedger::new(options.observer, directory.clone()));
    let cache = FileCache::new_data_only(store, options.capacity, options.ttl, ledger.clone());
    let recover_started = Instant::now();
    let summary = cache.recover_files().await.context(StoreSnafu)?;
    LOCAL_FILE_CACHE_RECOVERY_DURATION_SECONDS.observe(recover_started.elapsed().as_secs_f64());
    record_recovery_summary(&summary);

    let metrics = register_instance_metrics(&ledger, capacity_bytes);
    let inner = Arc::new(LocalCacheInner {
        cache,
        ledger,
        directory,
        capacity_bytes,
        _metrics: metrics,
    });
    info!(
        "Opened local file cache at {} with capacity {}",
        root_path, options.capacity
    );
    Ok(inner)
}

fn record_recovery_summary(summary: &RecoverSummary) {
    for (label, files, bytes) in [
        ("parquet", summary.parquet_files, summary.parquet_bytes),
        (
            "narthex_samples",
            summary.samples_files,
            summary.samples_bytes,
        ),
        (
            "narthex_series_index",
            summary.series_files,
            summary.series_bytes,
        ),
        ("puffin", summary.puffin_files, summary.puffin_bytes),
    ] {
        if files > 0 {
            LOCAL_FILE_CACHE_RECOVERED_FILES_TOTAL
                .with_label_values(&[label])
                .inc_by(files);
        }
        if bytes > 0 {
            LOCAL_FILE_CACHE_RECOVERED_BYTES_TOTAL
                .with_label_values(&[label])
                .inc_by(bytes);
        }
    }
}

fn register_instance_metrics(
    ledger: &Arc<LocalLedger>,
    capacity_bytes: u64,
) -> Vec<CacheSizeRegistration> {
    let weak = Arc::downgrade(ledger);
    let read_stats = move |f: fn(LocalFileStats) -> u64| {
        let weak = weak.clone();
        move || {
            weak.upgrade()
                .map_or(0, |ledger| f(ledger.stats(capacity_bytes)))
        }
    };
    vec![
        LOCAL_FILE_CACHE_BYTES
            .bind(&["capacity"])
            .register(move || capacity_bytes),
        LOCAL_FILE_CACHE_BYTES
            .bind(&["occupied"])
            .register(read_stats(|s| s.occupied_bytes)),
        LOCAL_FILE_CACHE_BYTES
            .bind(&["indexed"])
            .register(read_stats(|s| s.indexed_bytes)),
        LOCAL_FILE_CACHE_BYTES
            .bind(&["pinned_evicted"])
            .register(read_stats(|s| s.pinned_evicted_bytes)),
        LOCAL_FILE_CACHE_FILES
            .bind(&["occupied"])
            .register(read_stats(|s| s.files)),
        LOCAL_FILE_CACHE_FILES
            .bind(&["indexed"])
            .register(read_stats(|s| s.indexed_files)),
        LOCAL_FILE_CACHE_FILES
            .bind(&["pinned_evicted"])
            .register(read_stats(|s| s.pinned_evicted_files)),
        LOCAL_FILE_CACHE_FILES
            .bind(&["pending_unlink"])
            .register(read_stats(|s| s.pending_unlinks as u64)),
        LOCAL_FILE_CACHE_FILES
            .bind(&["active_readers"])
            .register(read_stats(|s| s.active_readers as u64)),
        LOCAL_FILE_CACHE_FILES
            .bind(&["active_writers"])
            .register(read_stats(|s| s.writers as u64)),
    ]
}

fn file_type_label(file_type: FileType) -> &'static str {
    match file_type {
        FileType::Parquet => "parquet",
        FileType::Puffin(_) => "puffin",
        FileType::Samples(_) => "narthex_samples",
        FileType::Series(_) => "narthex_series_index",
    }
}

/// Creates and normalizes the directory, then takes the exclusive lock on it.
///
/// Both run on a blocking worker and before the store cleans `tmp/`.
fn prepare_root(root: PathBuf) -> Result<Arc<Directory>, LocalFileError> {
    fs::create_dir_all(&root).context(IoSnafu)?;
    // Resolve `.`, `..` and symlinks before deciding whether this directory is safe to own.
    let root = fs::canonicalize(&root).context(IoSnafu)?;
    let cwd = std::env::current_dir().context(IoSnafu)?;
    let cwd = fs::canonicalize(&cwd).unwrap_or(cwd);
    if root.parent().is_none() || root == cwd {
        return InvalidConfigSnafu {
            reason: "root must be a cache directory, not the working directory or a filesystem root",
        }
        .fail();
    }
    // Locking requires read and write access; an append-only handle cannot be locked on Windows.
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join(LOCK_FILE))
        .context(IoSnafu)?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            return LockedSnafu {
                path: root.display().to_string(),
            }
            .fail();
        }
        Err(std::fs::TryLockError::Error(error)) => return Err(error).context(IoSnafu),
    }
    Ok(Arc::new(Directory { root, _lock: lock }))
}

/// Removes the staging files this cache wrote before it was stopped.
///
/// Only the names [`staged_file_name`] produces are ours. Everything else below the root stays
/// untouched, so a root that also holds other data cannot lose it at startup.
async fn clean_staged_files(root: &Path) -> Result<u64, LocalFileError> {
    let dir = root.join(ATOMIC_WRITE_DIR);
    let mut entries = match tokio::fs::read_dir(&dir).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error).context(IoSnafu),
    };
    let mut cleaned = 0;
    while let Some(entry) = entries.next_entry().await.context(IoSnafu)? {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !is_staged_name(name) || !entry.file_type().await.context(IoSnafu)?.is_file() {
            continue;
        }
        tokio::fs::remove_file(entry.path())
            .await
            .context(IoSnafu)?;
        cleaned += 1;
    }
    Ok(cleaned)
}

/// Prefix of the staging files this cache writes.
const STAGED_PREFIX: &str = "local-cache-";

/// Returns the name of one staged file.
fn staged_file_name() -> String {
    format!("{STAGED_PREFIX}{}.tmp", Uuid::new_v4())
}

/// Returns whether `name` is a staged file this cache wrote.
///
/// Creation and cleanup both go through [`staged_file_name`], so a `<uuid>.tmp` of another
/// component, including one whose stem merely parses as a UUID, is not ours to remove.
fn is_staged_name(name: &str) -> bool {
    let Some(stem) = name
        .strip_prefix(STAGED_PREFIX)
        .and_then(|name| name.strip_suffix(".tmp"))
    else {
        return false;
    };
    // `Uuid::parse_str` accepts forms this cache never writes; compare the canonical name.
    Uuid::parse_str(stem).is_ok_and(|uuid| format!("{STAGED_PREFIX}{uuid}.tmp") == name)
}

/// Removes the files of names whose deletion failed earlier.
async fn retry_unlinks(inner: &LocalCacheInner) {
    for key in inner.ledger.pending_unlinks() {
        let path = inner.cache.cache_file_path(key);
        inner
            .ledger
            .clone()
            .remove_file(inner.cache.local_store(), path, key, None)
            .await;
    }
}

/// One ordered write. The file becomes visible only when [`LocalFileWriter::commit`] succeeds.
///
/// A writer that is dropped without committing discards its staged bytes.
pub struct LocalFileWriter {
    cache: LocalFileCache,
    key: FileCacheKey,
    size_hint: Option<u64>,
    written: u64,
    /// Taken by `commit` and `discard`; a writer that is dropped discards the stage.
    stage: Option<StagedFile>,
    /// An append whose caller stopped waiting. The task always hands the stage back.
    pending: Option<oneshot::Receiver<(StagedFile, Option<LocalFileError>)>>,
    /// Frees the name when the writer is done with it.
    slot: Option<WriteGuard>,
    /// A failed or abandoned append left the staged file in an unknown state.
    poisoned: bool,
}

impl LocalFileWriter {
    /// Identity of the file this writer publishes.
    pub fn key(&self) -> FileCacheKey {
        self.key
    }

    /// Bytes accepted so far.
    pub fn written(&self) -> u64 {
        self.written
    }

    /// Appends one non-empty chunk.
    ///
    /// A chunk rejected before it touches the disk leaves the writer usable. An I/O failure or a
    /// cancelled chunk closes it: the staged file may hold a prefix of the chunk.
    pub async fn write(&mut self, chunk: Bytes) -> Result<(), LocalFileError> {
        if self.poisoned || self.pending.is_some() {
            return ClosedWriterSnafu.fail();
        }
        if chunk.is_empty() {
            return EmptyChunkSnafu.fail();
        }
        let Some(next) = self.written.checked_add(chunk.len() as u64) else {
            return TooLargeSnafu {
                key: self.key.to_string(),
                size: u64::MAX,
                capacity: self.cache.inner.capacity_bytes,
            }
            .fail();
        };
        if let Some(hint) = self.size_hint
            && next > hint
        {
            return SizeMismatchSnafu {
                expected: hint,
                actual: next,
            }
            .fail();
        }
        self.cache.check_fits(self.key, next)?;

        // The stage travels with the blocking task, so a cancelled caller cannot lose it.
        // `discard` recovers it from `pending` and removes the file before it returns.
        let mut stage = self.stage.take().context(ClosedWriterSnafu)?;
        let (ready, received) = oneshot::channel();
        self.pending = Some(received);
        common_runtime::global_runtime().spawn_blocking(move || {
            let error = stage.append(&chunk).err();
            let _ = ready.send((stage, error));
        });

        let outcome = {
            let pending = self.pending.as_mut().context(ClosedWriterSnafu)?;
            pending.await
        };
        self.pending = None;
        let Ok((stage, error)) = outcome else {
            // The task dropped the stage, which removes the file on its own.
            self.poisoned = true;
            return ClosedWriterSnafu.fail();
        };
        self.stage = Some(stage);
        if let Some(error) = error {
            self.poisoned = true;
            return Err(error);
        }
        self.written = next;
        Ok(())
    }

    /// Publishes the file after checking every declared length.
    ///
    /// The publish, the disk charge, the index registration and the name reservation belong to
    /// one owned task, so a caller that stops waiting cannot leave a published file without its
    /// index entry.
    pub async fn commit(self, final_size: u64) -> Result<(), LocalFileError> {
        let transaction = self.start_publish(final_size)?;
        transaction.await.context(JoinSnafu)?
    }

    /// Starts the publish transaction. Dropping the handle leaves the transaction running.
    fn start_publish(
        mut self,
        final_size: u64,
    ) -> Result<JoinHandle<Result<(), LocalFileError>>, LocalFileError> {
        if self.poisoned || self.pending.is_some() {
            return ClosedWriterSnafu.fail();
        }
        if self.written == 0 {
            return EmptyFileSnafu.fail();
        }
        if self.written != final_size {
            return SizeMismatchSnafu {
                expected: final_size,
                actual: self.written,
            }
            .fail();
        }
        if let Some(hint) = self.size_hint
            && hint != final_size
        {
            return SizeMismatchSnafu {
                expected: hint,
                actual: final_size,
            }
            .fail();
        }
        self.cache.check_fits(self.key, final_size)?;

        let stage = self.stage.take().context(ClosedWriterSnafu)?;
        let slot = self.slot.take();
        let cache = self.cache.clone();
        let key = self.key;
        let destination = cache.path(key);
        Ok(common_runtime::global_runtime().spawn(async move {
            // Hold the name until the file is in the index, whatever the caller does.
            let _slot = slot;
            let size = common_runtime::global_runtime()
                .spawn_blocking(move || stage.publish(&destination, final_size))
                .await
                .context(JoinSnafu)??;
            cache.inner.cache.put(key, IndexValue::new(size)).await;
            Ok(())
        }))
    }

    /// Drops the staged bytes and returns once the staging file is removed.
    ///
    /// An append abandoned by a cancelled caller is awaited first, so the returned value covers
    /// the physical removal the caller accounts for.
    pub async fn discard(mut self) -> Result<(), LocalFileError> {
        if let Some(pending) = self.pending.take()
            && let Ok((stage, _)) = pending.await
        {
            self.stage = Some(stage);
        }
        let Some((path, directory)) = self.stage.take().and_then(StagedFile::into_removal) else {
            return Ok(());
        };
        common_runtime::global_runtime()
            .spawn_blocking(move || {
                // The removal owns the directory until the file is gone.
                let _directory = directory;
                remove_staged(&path)
            })
            .await
            .context(JoinSnafu)?
            .context(IoSnafu)
    }
}

/// One open generation, shared with the blocking tasks that read it.
struct ReaderState {
    file: File,
    size: u64,
    /// Keeps the generation charged, and its directory locked, while the handle is open.
    _pin: LeasePin,
    _cache: Arc<LocalCacheInner>,
    /// Parks the next read inside its blocking task so a test can abandon it.
    #[cfg(test)]
    gate: Mutex<Option<Arc<ReadGate>>>,
}

/// Holds one blocking read until a test releases it.
#[cfg(test)]
#[derive(Default)]
struct ReadGate {
    started: std::sync::atomic::AtomicBool,
    released: Mutex<bool>,
    wake: std::sync::Condvar,
}

#[cfg(test)]
impl ReadGate {
    /// Signals that the read started and waits for the release.
    fn enter(&self) {
        self.started
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut released = lock(&self.released);
        while !*released {
            released = self
                .wake
                .wait(released)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    fn release(&self) {
        *lock(&self.released) = true;
        self.wake.notify_all();
    }

    fn is_started(&self) -> bool {
        self.started.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl ReaderState {
    /// Reads `len` bytes at `start` without relying on the current file position.
    ///
    /// Every read names its own offset, so concurrent tasks stay independent: none of them waits
    /// on a lock that another, possibly cancelled, task still holds, and retries cannot pile up
    /// readers on the blocking pool. The file cursor is irrelevant here, including on Windows
    /// where `seek_read` moves it.
    fn read(&self, start: u64, len: usize) -> Result<Bytes, LocalFileError> {
        // A test parks the next read here to exercise a caller that stops waiting.
        #[cfg(test)]
        if let Some(gate) = { lock(&self.gate).take() } {
            // The block drops its guard before the read parks, so a retry is not held behind it.
            gate.enter();
        }
        let started = Instant::now();
        let transferred = LOCAL_FILE_CACHE_IO_BYTES_TOTAL.with_label_values(&["read"]);
        let result = read_exact_at(&self.file, start, len, &transferred);
        LOCAL_FILE_CACHE_IO_DURATION_SECONDS
            .with_label_values(&["read"])
            .observe(started.elapsed().as_secs_f64());
        if result.is_err() {
            LOCAL_FILE_CACHE_IO_ERRORS_TOTAL
                .with_label_values(&["read"])
                .inc();
        }
        result.map_err(io_error)
    }
}

/// Reads exactly `len` bytes at `start`, retrying interruptions.
///
/// Bytes the kernel delivered are counted even when the read then fails.
fn read_exact_at(
    file: &File,
    start: u64,
    len: usize,
    transferred: &IntCounter,
) -> io::Result<Bytes> {
    let mut buffer = vec![0; len];
    let mut filled = 0;
    let result = loop {
        if filled == len {
            break Ok(());
        }
        match read_at(file, &mut buffer[filled..], start + filled as u64) {
            Ok(0) => break Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => break Err(error),
        }
    };
    if filled > 0 {
        transferred.inc_by(filled as u64);
    }
    result.map(|()| Bytes::from(buffer))
}

/// Reads at an absolute offset without moving the shared file position.
#[cfg(unix)]
fn read_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(file, buffer, offset)
}

/// Reads at an absolute offset. Windows moves the file cursor, which no reader depends on because
/// each call names its own offset.
#[cfg(windows)]
fn read_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::windows::fs::FileExt::seek_read(file, buffer, offset)
}

/// Reports an I/O failure detected here.
fn io_error(source: io::Error) -> LocalFileError {
    LocalFileError::Io {
        error: source,
        location: Location::new(file!(), line!(), column!()),
    }
}

/// An open generation. Its bytes stay charged until the handle and every read that holds it are
/// dropped.
pub struct LocalFileReader {
    state: Arc<ReaderState>,
}

impl LocalFileReader {
    /// Length of the whole file.
    pub fn size(&self) -> u64 {
        self.state.size
    }

    /// Reads exactly `range` or fails.
    ///
    /// The blocking task holds a share of the generation, so a cancelled read keeps the bytes
    /// charged until the syscall returns and the descriptor is closed.
    pub async fn read_range(&mut self, range: Range<u64>) -> Result<Bytes, LocalFileError> {
        let len = self.range_len(&range)?;
        let state = self.state.clone();
        let start = range.start;
        common_runtime::global_runtime()
            .spawn_blocking(move || state.read(start, len))
            .await
            .context(JoinSnafu)?
    }

    /// Yields contiguous chunks with their absolute offsets.
    ///
    /// A short read ends the stream with an error, so a caller can resume from the first offset
    /// it has not delivered.
    pub fn stream(
        &mut self,
        range: Range<u64>,
    ) -> impl Stream<Item = Result<(u64, Bytes), LocalFileError>> + Send + '_ {
        async_stream::try_stream! {
            let mut remaining = self.range_len(&range)?;
            let mut offset = range.start;
            while remaining > 0 {
                let len = remaining.min(READ_CHUNK_BYTES);
                let state = self.state.clone();
                let data = common_runtime::global_runtime()
                    .spawn_blocking(move || state.read(offset, len))
                    .await
                    .context(JoinSnafu)??;
                yield (offset, data);
                offset += len as u64;
                remaining -= len;
            }
        }
    }

    fn range_len(&self, range: &Range<u64>) -> Result<usize, LocalFileError> {
        let invalid = || {
            InvalidRangeSnafu {
                start: range.start,
                end: range.end,
                size: self.state.size,
            }
            .build()
        };
        if range.start >= range.end || range.end > self.state.size {
            return Err(invalid());
        }
        usize::try_from(range.end - range.start).map_err(|_| invalid())
    }
}

/// Staging file of one writer. Dropping it removes the file if it was not published.
///
/// The stage holds the directory, so creating, appending to, publishing or removing a staged
/// file keeps the directory locked even when the caller dropped the cache meanwhile.
struct StagedFile {
    path: Option<PathBuf>,
    file: Option<File>,
    directory: Arc<Directory>,
}

impl StagedFile {
    fn new(directory: Arc<Directory>) -> Result<Self, LocalFileError> {
        let started = Instant::now();
        let dir = directory.root.join(ATOMIC_WRITE_DIR);
        let result = (|| {
            fs::create_dir_all(&dir).context(IoSnafu)?;
            let path = dir.join(staged_file_name());
            let file = File::options()
                .write(true)
                .create_new(true)
                .open(&path)
                .context(IoSnafu)?;
            Ok(Self {
                path: Some(path),
                file: Some(file),
                directory,
            })
        })();
        LOCAL_FILE_CACHE_IO_DURATION_SECONDS
            .with_label_values(&["stage_open"])
            .observe(started.elapsed().as_secs_f64());
        if result.is_err() {
            LOCAL_FILE_CACHE_IO_ERRORS_TOTAL
                .with_label_values(&["stage_open"])
                .inc();
        }
        result
    }

    fn append(&mut self, chunk: &[u8]) -> Result<(), LocalFileError> {
        let Some(file) = self.file.as_mut() else {
            // A closed writer touches no disk, so it fails before the operation is timed.
            return Err(io::Error::from(io::ErrorKind::BrokenPipe)).context(IoSnafu);
        };
        let started = Instant::now();
        let transferred = LOCAL_FILE_CACHE_IO_BYTES_TOTAL.with_label_values(&["write"]);
        let result = write_exact(file, chunk, &transferred).context(IoSnafu);
        LOCAL_FILE_CACHE_IO_DURATION_SECONDS
            .with_label_values(&["stage_write"])
            .observe(started.elapsed().as_secs_f64());
        if result.is_err() {
            LOCAL_FILE_CACHE_IO_ERRORS_TOTAL
                .with_label_values(&["stage_write"])
                .inc();
        }
        result
    }

    /// Closes the staging file, checks its length and renames it over the cache path.
    fn publish(mut self, destination: &Path, expected: u64) -> Result<u64, LocalFileError> {
        let started = Instant::now();
        let result = self.publish_inner(destination, expected);
        LOCAL_FILE_CACHE_IO_DURATION_SECONDS
            .with_label_values(&["publish"])
            .observe(started.elapsed().as_secs_f64());
        if result.is_err() {
            LOCAL_FILE_CACHE_IO_ERRORS_TOTAL
                .with_label_values(&["publish"])
                .inc();
            // Already on a blocking worker, so the stage is gone before the error is reported.
            self.remove_now();
        }
        result
    }

    fn publish_inner(&mut self, destination: &Path, expected: u64) -> Result<u64, LocalFileError> {
        let mut file = self.file.take().context(ClosedWriterSnafu)?;
        file.flush().context(IoSnafu)?;
        let size = file.metadata().context(IoSnafu)?.len();
        if size != expected {
            return SizeMismatchSnafu {
                expected,
                actual: size,
            }
            .fail();
        }
        // Cached bytes are rebuildable, so the file is not synced before it is published.
        drop(file);
        if let Some(parent) = destination.parent() {
            fs::create_dir_all(parent).context(IoSnafu)?;
        }
        let path = self.path.as_ref().context(ClosedWriterSnafu)?;
        fs::rename(path, destination).context(IoSnafu)?;
        self.path = None;
        Ok(size)
    }

    /// Closes and removes the stage on the current thread.
    fn remove_now(&mut self) {
        drop(self.file.take());
        let Some(path) = self.path.take() else {
            return;
        };
        if let Err(error) = remove_staged(&path) {
            warn!(error; "Failed to remove the staged cache file {}", path.display());
        }
    }

    /// Consumes the stage without publishing it, together with its directory.
    fn into_removal(mut self) -> Option<(PathBuf, Arc<Directory>)> {
        drop(self.file.take());
        Some((self.path.take()?, self.directory.clone()))
    }
}

/// Writes all of `chunk` like [`std::io::Write::write_all`] and counts the bytes the writer
/// accepted, including the prefix of a failed write.
fn write_exact(writer: &mut impl Write, chunk: &[u8], transferred: &IntCounter) -> io::Result<()> {
    let mut written = 0;
    let result = loop {
        if written == chunk.len() {
            break Ok(());
        }
        match writer.write(&chunk[written..]) {
            Ok(0) => break Err(io::Error::from(io::ErrorKind::WriteZero)),
            Ok(count) => written += count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => break Err(error),
        }
    };
    if written > 0 {
        transferred.inc_by(written as u64);
    }
    result
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        // Close the handle before unlinking so a non-POSIX filesystem can remove the stage.
        drop(self.file.take());
        let Some(path) = self.path.take() else {
            return;
        };
        // The caller may have stopped waiting, and the removal must still happen. The guard
        // keeps the directory locked until the removal ends.
        let directory = self.directory.clone();
        common_runtime::global_runtime().spawn_blocking(move || {
            let _directory = directory;
            if let Err(error) = remove_staged(&path) {
                warn!(error; "Failed to remove the staged cache file {}", path.display());
            }
        });
    }
}

fn remove_staged(path: &Path) -> io::Result<()> {
    let started = Instant::now();
    let result = match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    };
    LOCAL_FILE_CACHE_IO_DURATION_SECONDS
        .with_label_values(&["discard"])
        .observe(started.elapsed().as_secs_f64());
    if result.is_err() {
        LOCAL_FILE_CACHE_IO_ERRORS_TOTAL
            .with_label_values(&["discard"])
            .inc();
    }
    result
}

/// Exact disk accounting for one cache instance.
///
/// Moka weights are rounded up and eventually consistent, so they cannot answer whether another
/// file fits or whether a name may be reused. The ledger also tracks readers: an evicted file
/// keeps its bytes charged until the last reader, and every read that still holds its handle, is
/// gone.
struct LocalLedger {
    state: Mutex<LedgerState>,
    active_readers: AtomicUsize,
    observer: Option<Arc<dyn LocalFileCacheObserver>>,
    /// Kept until the last task that opens, reads or removes a file of this directory is gone.
    directory: Arc<Directory>,
}

#[derive(Default)]
struct LedgerState {
    next_generation: u64,
    occupied_bytes: u64,
    /// Generations still charged, including unlinked files a reader holds.
    files: u64,
    /// Bytes of currently indexed generations (excludes evicted files awaiting unlink and
    /// unlinked reader-pinned files).
    indexed_bytes: u64,
    /// Files currently indexed (excludes evicted files awaiting unlink and unlinked
    /// reader-pinned files).
    indexed_files: u64,
    /// Bytes of unlinked generations still pinned on disk by active readers.
    pinned_evicted_bytes: u64,
    /// Unlinked generations still pinned on disk by active readers.
    pinned_evicted_files: u64,
    /// One lease per name that still occupies the disk. A lease leaves the map when its file is
    /// unlinked, which frees the name; readers then keep the bytes charged on their own.
    leases: HashMap<FileCacheKey, Arc<Lease>>,
    /// Names a guard reserved: an invalidation until its file is gone, an open until its
    /// descriptor is bound to a generation. Writers cannot take a reserved name.
    reserved: HashMap<FileCacheKey, usize>,
    /// Writers that own a name and have not published or discarded yet.
    writers: HashSet<FileCacheKey>,
    /// Names whose file could not be removed yet.
    pending_unlinks: HashSet<FileCacheKey>,
    /// Transitions held back until recovery completes.
    buffered: Option<Vec<LedgerEvent>>,
}

/// One accounting transition, held back while the cache recovers.
enum LedgerEvent {
    Occupied(FileCacheKey, u64),
    Released(FileCacheKey, u64),
    Evicted(LocalFileEviction),
}

/// One generation of a cached file.
struct Lease {
    key: FileCacheKey,
    size: u64,
    generation: u64,
    created_at: Instant,
    hits: AtomicU64,
    /// Set once the index evicts this generation, before its file is unlinked.
    evicted: AtomicBool,
    /// Set when the file is unlinked while active readers still pin this generation.
    pinned_after_unlink: AtomicBool,
    pins: Mutex<LeasePins>,
}

#[derive(Default)]
struct LeasePins {
    readers: usize,
    unlinked: bool,
}

/// Keeps one generation readable, and its bytes charged, after the file is unlinked.
///
/// A clone keeps the charge alive on behalf of one blocking read.
struct LeasePin {
    ledger: Arc<LocalLedger>,
    lease: Arc<Lease>,
}

impl Clone for LeasePin {
    fn clone(&self) -> Self {
        lock(&self.lease.pins).readers += 1;
        self.ledger.active_readers.fetch_add(1, Ordering::Relaxed);
        Self {
            ledger: self.ledger.clone(),
            lease: self.lease.clone(),
        }
    }
}

/// Reserves one name for a writer and frees it however the writer ends.
struct WriteGuard {
    ledger: Arc<LocalLedger>,
    key: FileCacheKey,
}

/// Reserves one name for an invalidation, so no writer takes it before the file is gone.
struct UnlinkGuard {
    ledger: Arc<LocalLedger>,
    key: FileCacheKey,
}

/// Reserves one name while its descriptor is opened and bound to a generation.
struct OpenGuard {
    ledger: Arc<LocalLedger>,
    key: FileCacheKey,
}

impl LocalLedger {
    fn new(observer: Option<Arc<dyn LocalFileCacheObserver>>, directory: Arc<Directory>) -> Self {
        Self {
            state: Mutex::new(LedgerState {
                // Without an observer nothing is buffered: a recovered file costs no memory.
                buffered: observer.is_some().then(Vec::new),
                ..LedgerState::default()
            }),
            active_readers: AtomicUsize::new(0),
            observer,
            directory,
        }
    }

    /// Claims `key` for one writer, or returns `None` if a file, an invalidation or another
    /// writer holds it.
    fn begin_write(self: &Arc<Self>, key: FileCacheKey) -> Option<WriteGuard> {
        let mut state = lock(&self.state);
        if state.leases.contains_key(&key) || state.reserved.contains_key(&key) {
            return None;
        }
        if !state.writers.insert(key) {
            return None;
        }
        drop(state);
        Some(WriteGuard {
            ledger: self.clone(),
            key,
        })
    }

    fn end_write(&self, key: FileCacheKey) {
        lock(&self.state).writers.remove(&key);
    }

    /// Reserves `key` for invalidating `generation`.
    ///
    /// The reservation is a count, not a lock: two invalidations of the same generation can each
    /// hold a guard. What it guarantees is that no writer takes the name until the last guard is
    /// dropped, so the entry removal and the file deletion cannot hit a replacement.
    fn begin_unlink(self: &Arc<Self>, key: FileCacheKey, generation: u64) -> Option<UnlinkGuard> {
        let mut state = lock(&self.state);
        if !state
            .leases
            .get(&key)
            .is_some_and(|lease| lease.generation == generation)
        {
            return None;
        }
        *state.reserved.entry(key).or_default() += 1;
        drop(state);
        Some(UnlinkGuard {
            ledger: self.clone(),
            key,
        })
    }

    /// Reserves `key` until the descriptor of its generation is open.
    fn begin_open(self: &Arc<Self>, key: FileCacheKey) -> OpenGuard {
        *lock(&self.state).reserved.entry(key).or_default() += 1;
        OpenGuard {
            ledger: self.clone(),
            key,
        }
    }

    fn release_reservation(&self, key: FileCacheKey) {
        let mut state = lock(&self.state);
        if let Some(count) = state.reserved.get_mut(&key) {
            *count -= 1;
            if *count == 0 {
                state.reserved.remove(&key);
            }
        }
    }

    /// Removes the file of one generation.
    ///
    /// The task owns the directory and the ledger until the removal ends, so neither a cancelled
    /// caller nor a cancelled eviction can release the directory while the file is still being
    /// deleted.
    async fn remove_file(
        self: Arc<Self>,
        store: ObjectStore,
        path: String,
        key: FileCacheKey,
        generation: Option<u64>,
    ) {
        let directory = self.directory.clone();
        let ledger = self;
        let task = common_runtime::global_runtime().spawn(async move {
            let _directory = directory;
            let started = Instant::now();
            match store.delete(&path).await {
                Ok(()) => {
                    LOCAL_FILE_CACHE_IO_DURATION_SECONDS
                        .with_label_values(&["unlink"])
                        .observe(started.elapsed().as_secs_f64());
                    ledger.unlinked(key, generation);
                }
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    LOCAL_FILE_CACHE_IO_DURATION_SECONDS
                        .with_label_values(&["unlink"])
                        .observe(started.elapsed().as_secs_f64());
                    ledger.unlinked(key, generation);
                }
                Err(error) => {
                    LOCAL_FILE_CACHE_IO_DURATION_SECONDS
                        .with_label_values(&["unlink"])
                        .observe(started.elapsed().as_secs_f64());
                    LOCAL_FILE_CACHE_IO_ERRORS_TOTAL
                        .with_label_values(&["unlink"])
                        .inc();
                    warn!(error; "Failed to delete the cached file {}; retrying later", path);
                    ledger.defer_unlink(key);
                }
            }
        });
        // A cancelled eviction keeps running; only the wait is dropped.
        let _ = task.await;
    }

    /// Charges a file that is about to enter the index, or one found during recovery.
    ///
    /// Returns the generation that owns the name. A second charge for the same name changes
    /// nothing and returns `None`.
    fn occupied(&self, key: FileCacheKey, size: u64) -> Option<u64> {
        let generation = {
            let mut state = lock(&self.state);
            if state.leases.contains_key(&key) {
                // A second charge would leak the bytes of the first lease.
                warn!("Cache file {} was charged twice", key);
                return None;
            }
            state.next_generation += 1;
            let generation = state.next_generation;
            state.leases.insert(
                key,
                Arc::new(Lease {
                    key,
                    size,
                    generation,
                    created_at: Instant::now(),
                    hits: AtomicU64::new(0),
                    evicted: AtomicBool::new(false),
                    pinned_after_unlink: AtomicBool::new(false),
                    pins: Mutex::new(LeasePins::default()),
                }),
            );
            state.occupied_bytes += size;
            state.files += 1;
            state.indexed_bytes += size;
            state.indexed_files += 1;
            generation
        };
        self.notify(LedgerEvent::Occupied(key, size));
        Some(generation)
    }

    /// Whether `generation` still owns `key`. A cache without a ledger owns every name.
    fn owns(&self, key: FileCacheKey, generation: Option<u64>) -> bool {
        let state = lock(&self.state);
        state.leases.get(&key).is_some_and(|lease| {
            generation.is_some_and(|generation| lease.generation == generation)
        })
    }

    /// Records an index eviction before its file is removed from disk.
    fn evicted(&self, key: FileCacheKey, generation: Option<u64>, cause: RemovalCause) {
        let Some(cause) = map_eviction_cause(cause) else {
            return;
        };
        let event = {
            let mut state = lock(&self.state);
            let Some(lease) = state
                .leases
                .get(&key)
                .filter(|lease| generation.is_none_or(|gen_id| lease.generation == gen_id))
                .cloned()
            else {
                return;
            };
            if lease.evicted.swap(true, Ordering::AcqRel) {
                return;
            }
            state.indexed_bytes = state.indexed_bytes.saturating_sub(lease.size);
            state.indexed_files = state.indexed_files.saturating_sub(1);
            LocalFileEviction {
                key,
                size: lease.size,
                cause,
                age: lease.created_at.elapsed(),
                hits: lease.hits.load(Ordering::Relaxed),
            }
        };
        let labels = &[
            file_type_label(event.key.file_type),
            cause.as_metric_label(),
        ];
        LOCAL_FILE_CACHE_EVICTIONS_TOTAL
            .with_label_values(labels)
            .inc();
        LOCAL_FILE_CACHE_EVICTED_BYTES_TOTAL
            .with_label_values(labels)
            .inc_by(event.size);
        LOCAL_FILE_CACHE_EVICTED_OBJECT_AGE_SECONDS
            .with_label_values(labels)
            .observe(event.age.as_secs_f64());
        LOCAL_FILE_CACHE_EVICTED_OBJECT_HITS
            .with_label_values(labels)
            .observe(event.hits as f64);
        self.notify(LedgerEvent::Evicted(event));
    }

    /// The file left the disk. The name is free; the bytes leave the budget with the last reader.
    ///
    /// `generation` limits the release to one generation; `None` releases the current owner.
    fn unlinked(&self, key: FileCacheKey, generation: Option<u64>) {
        let release_now = {
            let mut state = lock(&self.state);
            // A reservation belongs to its guard; the removal must not release it.
            state.pending_unlinks.remove(&key);
            let removed = match state.leases.get(&key) {
                Some(lease)
                    if generation.is_none_or(|generation| lease.generation == generation) =>
                {
                    state.leases.remove(&key)
                }
                _ => None,
            };
            let Some(lease) = removed else {
                return;
            };
            if !lease.evicted.swap(true, Ordering::AcqRel) {
                state.indexed_bytes = state.indexed_bytes.saturating_sub(lease.size);
                state.indexed_files = state.indexed_files.saturating_sub(1);
            }
            if lease.mark_unlinked() {
                Some(lease)
            } else {
                lease.pinned_after_unlink.store(true, Ordering::Release);
                state.pinned_evicted_bytes = state.pinned_evicted_bytes.saturating_add(lease.size);
                state.pinned_evicted_files = state.pinned_evicted_files.saturating_add(1);
                None
            }
        };
        if let Some(lease) = release_now {
            self.release(&lease);
        }
    }

    /// Keeps the name until a later maintenance run removes its file successfully.
    fn defer_unlink(&self, key: FileCacheKey) {
        lock(&self.state).pending_unlinks.insert(key);
    }

    /// Names whose file still waits for a removal.
    fn pending_unlinks(&self) -> Vec<FileCacheKey> {
        lock(&self.state).pending_unlinks.iter().copied().collect()
    }

    /// Pins the generation that currently owns `key`.
    fn pin(self: &Arc<Self>, key: FileCacheKey) -> Option<LeasePin> {
        // Hold the ledger lock while counting the reader so an unlink cannot miss it.
        let state = lock(&self.state);
        let lease = state.leases.get(&key)?.clone();
        lock(&lease.pins).readers += 1;
        self.active_readers.fetch_add(1, Ordering::Relaxed);
        drop(state);
        Some(LeasePin {
            ledger: self.clone(),
            lease,
        })
    }

    /// Whether `lease` still owns the name. A failed read may only drop that generation.
    fn is_current(&self, key: &FileCacheKey, lease: &Arc<Lease>) -> bool {
        lock(&self.state)
            .leases
            .get(key)
            .is_some_and(|current| Arc::ptr_eq(current, lease))
    }

    fn usage(&self, capacity_bytes: u64) -> LocalFileUsage {
        let state = lock(&self.state);
        LocalFileUsage {
            capacity_bytes,
            occupied_bytes: state.occupied_bytes,
            files: state.files,
            writers: state.writers.len(),
        }
    }

    fn stats(&self, capacity_bytes: u64) -> LocalFileStats {
        let state = lock(&self.state);
        LocalFileStats {
            capacity_bytes,
            occupied_bytes: state.occupied_bytes,
            indexed_bytes: state.indexed_bytes,
            pinned_evicted_bytes: state.pinned_evicted_bytes,
            files: state.files,
            indexed_files: state.indexed_files,
            pinned_evicted_files: state.pinned_evicted_files,
            pending_unlinks: state.pending_unlinks.len(),
            active_readers: self.active_readers.load(Ordering::Relaxed),
            writers: state.writers.len(),
        }
    }

    fn release(&self, lease: &Lease) {
        {
            let mut state = lock(&self.state);
            state.occupied_bytes = state.occupied_bytes.saturating_sub(lease.size);
            state.files = state.files.saturating_sub(1);
            if lease.pinned_after_unlink.swap(false, Ordering::AcqRel) {
                state.pinned_evicted_bytes = state.pinned_evicted_bytes.saturating_sub(lease.size);
                state.pinned_evicted_files = state.pinned_evicted_files.saturating_sub(1);
            }
        }
        self.notify(LedgerEvent::Released(lease.key, lease.size));
    }

    /// Publishes the charges recorded while the index was rebuilt.
    ///
    /// A cache whose initialization fails emits nothing: the buffer is dropped with the ledger.
    fn finish_recovery(&self) {
        let events = {
            let mut state = lock(&self.state);
            state.buffered.take()
        };
        for event in events.unwrap_or_default() {
            self.dispatch(event);
        }
    }

    fn notify(&self, event: LedgerEvent) {
        if self.observer.is_none() {
            return;
        }
        {
            let mut state = lock(&self.state);
            if let Some(buffer) = state.buffered.as_mut() {
                buffer.push(event);
                return;
            }
        }
        self.dispatch(event);
    }

    fn dispatch(&self, event: LedgerEvent) {
        let Some(observer) = &self.observer else {
            return;
        };
        // Isolate observer panics so a misbehaving observer can never abort file deletion or
        // cause Moka to permanently disable its eviction listener.
        let outcome = catch_unwind(AssertUnwindSafe(|| match event {
            LedgerEvent::Occupied(key, size) => observer.occupied(key, size),
            LedgerEvent::Released(key, size) => observer.released(key, size),
            LedgerEvent::Evicted(eviction) => observer.evicted(eviction),
        }));
        if outcome.is_err() {
            error!("LocalFileCacheObserver callback panicked; continuing cache reclamation");
        }
    }
}

fn map_eviction_cause(cause: RemovalCause) -> Option<LocalFileEvictionCause> {
    match cause {
        RemovalCause::Size => Some(LocalFileEvictionCause::Capacity),
        RemovalCause::Expired => Some(LocalFileEvictionCause::Expired),
        RemovalCause::Explicit => Some(LocalFileEvictionCause::Explicit),
        RemovalCause::Replaced => None,
    }
}

#[async_trait]
impl FileCacheLedger for LocalLedger {
    fn occupied(&self, key: FileCacheKey, size: u64) -> Option<u64> {
        LocalLedger::occupied(self, key, size)
    }

    fn owns(&self, key: FileCacheKey, generation: Option<u64>) -> bool {
        LocalLedger::owns(self, key, generation)
    }

    fn evicted(&self, key: FileCacheKey, generation: Option<u64>, cause: RemovalCause) {
        LocalLedger::evicted(self, key, generation, cause);
    }

    async fn remove_file(
        self: Arc<Self>,
        store: ObjectStore,
        path: String,
        key: FileCacheKey,
        generation: Option<u64>,
    ) {
        LocalLedger::remove_file(self, store, path, key, generation).await
    }
}

impl Debug for LocalLedger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = lock(&self.state);
        f.debug_struct("LocalLedger")
            .field("occupied_bytes", &state.occupied_bytes)
            .field("files", &state.files)
            .field("leases", &state.leases.len())
            .field("reserved", &state.reserved.len())
            .field("writers", &state.writers.len())
            .field("pending_unlinks", &state.pending_unlinks.len())
            .finish()
    }
}

impl Lease {
    /// Returns true when the generation is unlinked and no reader holds it.
    fn mark_unlinked(&self) -> bool {
        let mut pins = lock(&self.pins);
        pins.unlinked = true;
        pins.readers == 0
    }

    /// Returns true when the last reader released an unlinked generation.
    fn unpin(&self) -> bool {
        let mut pins = lock(&self.pins);
        pins.readers -= 1;
        pins.unlinked && pins.readers == 0
    }
}

impl LeasePin {
    fn lease(&self) -> &Arc<Lease> {
        &self.lease
    }

    fn generation(&self) -> u64 {
        self.lease.generation
    }

    fn size(&self) -> u64 {
        self.lease.size
    }
}

impl Drop for LeasePin {
    fn drop(&mut self) {
        self.ledger.active_readers.fetch_sub(1, Ordering::Relaxed);
        if self.lease.unpin() {
            self.ledger.release(&self.lease);
        }
    }
}

impl Drop for WriteGuard {
    fn drop(&mut self) {
        self.ledger.end_write(self.key);
    }
}

impl Drop for UnlinkGuard {
    fn drop(&mut self) {
        self.ledger.release_reservation(self.key);
    }
}

impl Drop for OpenGuard {
    fn drop(&mut self) {
        self.ledger.release_reservation(self.key);
    }
}

/// Locks a mutex without propagating a panic of another holder.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Errors of a [`LocalFileCache`].
#[derive(Snafu)]
#[snafu(visibility(pub(crate)))]
#[stack_trace_debug]
pub enum LocalFileError {
    #[snafu(display("Invalid local file cache configuration: {reason}"))]
    InvalidConfig {
        reason: &'static str,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Cache directory {} is used by another instance", path))]
    Locked {
        path: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Cache directory {} is not a UTF-8 path", path))]
    NonUtf8Path {
        path: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Cache file {} exists or is being written", key))]
    Exists {
        key: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display(
        "Cache file {} needs {size} bytes, over the {capacity}-byte capacity",
        key
    ))]
    TooLarge {
        key: String,
        size: u64,
        capacity: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Cache does not serve files of type {}", file_type))]
    UnsupportedType {
        file_type: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Cache writer is closed"))]
    ClosedWriter {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Cache write received no data"))]
    EmptyFile {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Cache write received an empty chunk"))]
    EmptyChunk {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Expected {expected} bytes, received {actual}"))]
    SizeMismatch {
        expected: u64,
        actual: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Range {start}..{end} is outside a file of {size} bytes"))]
    InvalidRange {
        start: u64,
        end: u64,
        size: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Local file cache I/O failed"))]
    Io {
        #[snafu(source)]
        error: io::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Local file cache task failed"))]
    Join {
        #[snafu(source)]
        error: tokio::task::JoinError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to initialize the local file cache"))]
    Store {
        #[snafu(source)]
        source: EngineError,
        #[snafu(implicit)]
        location: Location,
    },
}

impl ErrorExt for LocalFileError {
    fn status_code(&self) -> StatusCode {
        match self {
            LocalFileError::InvalidConfig { .. }
            | LocalFileError::NonUtf8Path { .. }
            | LocalFileError::EmptyFile { .. }
            | LocalFileError::EmptyChunk { .. }
            | LocalFileError::SizeMismatch { .. }
            | LocalFileError::InvalidRange { .. } => StatusCode::InvalidArguments,
            LocalFileError::UnsupportedType { .. } => StatusCode::Unsupported,
            LocalFileError::Locked { .. }
            | LocalFileError::Exists { .. }
            | LocalFileError::ClosedWriter { .. } => StatusCode::IllegalState,
            LocalFileError::TooLarge { .. } => StatusCode::RuntimeResourcesExhausted,
            LocalFileError::Io { .. } => StatusCode::StorageUnavailable,
            LocalFileError::Join { .. } => StatusCode::Internal,
            LocalFileError::Store { source, .. } => source.status_code(),
        }
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn retry_hint(&self) -> RetryHint {
        match self {
            LocalFileError::Io { error, .. } => retry_hint_from_io_error(error),
            LocalFileError::Store { source, .. } => source.retry_hint(),
            _ => RetryHint::NonRetryable,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Future, poll_fn};
    use std::sync::Mutex;
    use std::task::Poll;

    use common_test_util::temp_dir::create_temp_dir;
    use futures::TryStreamExt;
    use store_api::storage::{FileId, RegionId};
    use tokio::time::{Duration, sleep, timeout};

    use super::*;
    use crate::cache::file_cache::FILE_DIR;
    use crate::cache::file_cache::FileType;

    fn key(region: u32, byte: u8) -> FileCacheKey {
        FileCacheKey::new(
            RegionId::new(region, 0),
            FileId::from_bytes([byte; 16]),
            FileType::Parquet,
        )
    }

    fn options(capacity: u64) -> LocalFileCacheOptions {
        LocalFileCacheOptions::new(ReadableSize(capacity))
    }

    async fn open_cache(dir: &Path, capacity: u64) -> LocalFileCache {
        LocalFileCache::new(dir, options(capacity)).await.unwrap()
    }

    fn path(dir: &Path, key: FileCacheKey) -> PathBuf {
        dir.join(FILE_DIR).join(key.to_string())
    }

    async fn write_file(
        cache: &LocalFileCache,
        key: FileCacheKey,
        bytes: &[u8],
    ) -> Result<(), LocalFileError> {
        let mut writer = cache.writer(key, Some(bytes.len() as u64)).await?;
        writer.write(Bytes::copy_from_slice(bytes)).await?;
        writer.commit(bytes.len() as u64).await
    }

    async fn wait_until(mut condition: impl FnMut() -> bool) {
        timeout(Duration::from_secs(5), async {
            while !condition() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("condition was not reached in time");
    }

    #[tokio::test]
    async fn stores_the_raw_object_under_the_shared_file_name() {
        let dir = create_temp_dir("local-file-cache-raw");
        let cache = open_cache(dir.path(), 1024 * 1024).await;
        let object = key(1, 1);

        write_file(&cache, object, b"PAR1payloadPAR1")
            .await
            .unwrap();

        // The file holds the object bytes only: no trailer and no header of this cache.
        let stored = std::fs::read(path(dir.path(), object)).unwrap();
        assert_eq!(stored, b"PAR1payloadPAR1");

        let mut reader = cache.open(object).await.unwrap().unwrap();
        assert_eq!(reader.size(), 15);
        assert_eq!(reader.read_range(4..11).await.unwrap().as_ref(), b"payload");
        assert_eq!(reader.read_range(0..4).await.unwrap().as_ref(), b"PAR1");
        assert_eq!(reader.read_range(11..15).await.unwrap().as_ref(), b"PAR1");
        for range in [4..4, 0..16, 15..u64::MAX] {
            assert!(matches!(
                reader.read_range(range).await,
                Err(LocalFileError::InvalidRange { .. })
            ));
        }
        assert_eq!(cache.usage().occupied_bytes, 15);
        assert_eq!(cache.usage().files, 1);
    }

    #[tokio::test]
    async fn staged_bytes_stay_invisible_until_the_writer_publishes_them() {
        let dir = create_temp_dir("local-file-cache-stage");
        let cache = open_cache(dir.path(), 1024 * 1024).await;
        let object = key(1, 2);

        let mut writer = cache.writer(object, None).await.unwrap();
        writer.write(Bytes::from_static(b"abc")).await.unwrap();
        assert!(cache.open(object).await.unwrap().is_none());
        assert!(!path(dir.path(), object).exists());
        assert_eq!(cache.usage().writers, 1);
        assert_eq!(cache.usage().occupied_bytes, 0);

        writer.discard().await.unwrap();
        assert_eq!(cache.usage().writers, 0);
        assert_eq!(
            std::fs::read_dir(dir.path().join(ATOMIC_WRITE_DIR))
                .unwrap()
                .count(),
            0
        );
        assert!(cache.open(object).await.unwrap().is_none());

        // The discarded name is free again.
        write_file(&cache, object, b"abc").await.unwrap();
        assert_eq!(cache.open(object).await.unwrap().unwrap().size(), 3);
    }

    #[tokio::test]
    async fn recovers_the_index_from_names_and_lengths_only() {
        let dir = create_temp_dir("local-file-cache-recover");
        let first = key(1, 1);
        let second = key(1, 2);
        {
            let cache = open_cache(dir.path(), 1024 * 1024).await;
            write_file(&cache, first, b"one").await.unwrap();
            write_file(&cache, second, b"two").await.unwrap();
        }
        // A file published by another writer of the same layout is recovered as it is.
        let external = key(2, 3);
        std::fs::write(path(dir.path(), external), b"direct").unwrap();
        // A staging file this cache wrote and a foreign name are not indexed.
        let staging = dir.path().join(ATOMIC_WRITE_DIR);
        std::fs::create_dir_all(&staging).unwrap();
        let abandoned = staging.join(staged_file_name());
        std::fs::write(&abandoned, b"partial").unwrap();
        let foreign = dir.path().join(FILE_DIR).join("not-a-cache-name");
        std::fs::write(&foreign, b"ignored").unwrap();

        let cache = open_cache(dir.path(), 1024 * 1024).await;

        assert_eq!(cache.usage().files, 3);
        assert_eq!(cache.usage().occupied_bytes, 12);
        assert!(!abandoned.exists());
        assert!(foreign.exists());
        let mut reader = cache.open(second).await.unwrap().unwrap();
        assert_eq!(reader.read_range(0..3).await.unwrap().as_ref(), b"two");
        assert_eq!(cache.open(external).await.unwrap().unwrap().size(), 6);
    }

    #[tokio::test]
    async fn recovery_drops_an_empty_file_and_keeps_its_name_free() {
        let dir = create_temp_dir("local-file-cache-empty");
        let empty = key(1, 3);
        let valid = key(1, 4);
        {
            let cache = open_cache(dir.path(), 1024 * 1024).await;
            write_file(&cache, valid, b"data").await.unwrap();
        }
        std::fs::write(path(dir.path(), empty), b"").unwrap();

        let cache = open_cache(dir.path(), 1024 * 1024).await;

        assert!(cache.open(empty).await.unwrap().is_none());
        assert!(!path(dir.path(), empty).exists());
        // The name is not held by an unreadable generation.
        write_file(&cache, empty, b"now readable").await.unwrap();
        assert_eq!(cache.open(empty).await.unwrap().unwrap().size(), 12);
    }

    #[tokio::test]
    async fn an_evicted_file_stays_charged_until_its_last_reader_closes() {
        let dir = create_temp_dir("local-file-cache-evict");
        let cache = open_cache(dir.path(), 1000).await;
        let first = key(1, 1);
        let second = key(1, 2);
        let third = key(1, 3);

        write_file(&cache, first, &[1; 400]).await.unwrap();
        let mut pinned = cache.open(first).await.unwrap().unwrap();
        write_file(&cache, second, &[2; 400]).await.unwrap();
        // The pinned generation is the coldest entry, so the next file evicts it.
        write_file(&cache, third, &[3; 400]).await.unwrap();

        wait_until(|| !path(dir.path(), first).exists()).await;
        // The index holds two files; the evicted one is still held by its reader.
        assert_eq!(cache.usage().files, 3);
        assert_eq!(cache.usage().occupied_bytes, 1200);
        assert!(cache.open(first).await.unwrap().is_none());
        assert_eq!(pinned.read_range(0..2).await.unwrap().as_ref(), &[1, 1]);

        // The name is free before the reader closes and the new file is a separate generation.
        write_file(&cache, first, &[9; 200]).await.unwrap();
        assert_eq!(pinned.read_range(0..2).await.unwrap().as_ref(), &[1, 1]);

        drop(pinned);
        wait_until(|| cache.usage().occupied_bytes == 1000).await;
        assert_eq!(cache.usage().files, 3);
        let mut fresh = cache.open(first).await.unwrap().unwrap();
        assert_eq!(fresh.size(), 200);
        assert_eq!(fresh.read_range(0..2).await.unwrap().as_ref(), &[9, 9]);
    }

    #[tokio::test]
    async fn rejects_duplicate_oversized_and_mismatched_writes() {
        let dir = create_temp_dir("local-file-cache-reject");
        let cache = open_cache(dir.path(), 1000).await;
        let published = key(1, 1);
        write_file(&cache, published, b"data").await.unwrap();

        assert!(matches!(
            cache.writer(published, None).await,
            Err(LocalFileError::Exists { .. })
        ));
        let inflight = key(1, 2);
        let writer = cache.writer(inflight, None).await.unwrap();
        assert!(matches!(
            cache.writer(inflight, None).await,
            Err(LocalFileError::Exists { .. })
        ));
        drop(writer);

        let large = key(1, 3);
        assert!(matches!(
            cache.writer(large, Some(2000)).await,
            Err(LocalFileError::TooLarge { .. })
        ));
        let mut writer = cache.writer(large, None).await.unwrap();
        assert!(matches!(
            writer.write(Bytes::from(vec![0; 2000])).await,
            Err(LocalFileError::TooLarge { .. })
        ));
        assert!(matches!(
            writer.write(Bytes::new()).await,
            Err(LocalFileError::EmptyChunk { .. })
        ));
        // A rejected chunk never reached the disk, so the writer stays usable.
        writer.write(Bytes::from_static(b"ok")).await.unwrap();
        writer.commit(2).await.unwrap();

        let mismatched = key(1, 4);
        let mut writer = cache.writer(mismatched, Some(10)).await.unwrap();
        writer.write(Bytes::from_static(b"abc")).await.unwrap();
        assert!(matches!(
            writer.commit(3).await,
            Err(LocalFileError::SizeMismatch { .. })
        ));
        let empty = key(1, 5);
        assert!(matches!(
            cache.writer(empty, None).await.unwrap().commit(0).await,
            Err(LocalFileError::EmptyFile { .. })
        ));

        assert_eq!(cache.usage().writers, 0);
        wait_until(|| {
            std::fs::read_dir(dir.path().join(ATOMIC_WRITE_DIR))
                .map(|entries| entries.count() == 0)
                .unwrap_or(true)
        })
        .await;
        assert!(cache.open(mismatched).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn streams_a_range_in_contiguous_chunks() {
        let dir = create_temp_dir("local-file-cache-stream");
        let cache = open_cache(dir.path(), 4 * 1024 * 1024).await;
        let object = key(1, 17);
        let source: Vec<u8> = (0..(READ_CHUNK_BYTES + 1234))
            .map(|i| (i % 251) as u8)
            .collect();
        write_file(&cache, object, &source).await.unwrap();
        let mut reader = cache.open(object).await.unwrap().unwrap();

        let chunks: Vec<(u64, Bytes)> = reader
            .stream(0..source.len() as u64)
            .try_collect()
            .await
            .unwrap();

        assert!(chunks.len() > 1);
        let mut next = 0;
        for (offset, data) in &chunks {
            assert_eq!(*offset, next);
            assert!(!data.is_empty() && data.len() <= READ_CHUNK_BYTES);
            next += data.len() as u64;
        }
        assert_eq!(next, source.len() as u64);
        let joined: Vec<u8> = chunks
            .into_iter()
            .flat_map(|(_, data)| data.to_vec())
            .collect();
        assert_eq!(joined, source);
    }

    #[tokio::test]
    async fn concurrent_reads_share_one_descriptor() {
        let dir = create_temp_dir("local-file-cache-concurrent-read");
        let cache = open_cache(dir.path(), 4 * 1024 * 1024).await;
        let object = key(1, 24);
        let source: Vec<u8> = (0..8192).map(|i| (i % 251) as u8).collect();
        write_file(&cache, object, &source).await.unwrap();
        let reader = cache.open(object).await.unwrap().unwrap();

        // Positional reads let two tasks read the same descriptor at once.
        let state = reader.state.clone();
        let (left, right) = (state.clone(), state.clone());
        let (first, second) = tokio::join!(
            common_runtime::global_runtime().spawn_blocking(move || left.read(0, 4096)),
            common_runtime::global_runtime().spawn_blocking(move || right.read(4096, 4096)),
        );

        assert_eq!(first.unwrap().unwrap().as_ref(), &source[..4096]);
        assert_eq!(second.unwrap().unwrap().as_ref(), &source[4096..]);
    }

    #[tokio::test]
    async fn a_cancelled_read_does_not_block_a_retry() {
        let dir = create_temp_dir("local-file-cache-cancel-read");
        let cache = open_cache(dir.path(), 1024 * 1024).await;
        let object = key(1, 27);
        write_file(&cache, object, b"payload!").await.unwrap();
        let mut reader = cache.open(object).await.unwrap().unwrap();

        // Park the next read inside its blocking task.
        let gate = Arc::new(ReadGate::default());
        *lock(&reader.state.gate) = Some(gate.clone());

        // Start a public `read_range`, wait until its blocking task parks, then drop the caller.
        let mut cancelled = Box::pin(reader.read_range(0..8));
        tokio::select! {
            _ = wait_until(|| gate.is_started()) => {}
            result = &mut cancelled => panic!("the read finished instead of parking: {result:?}"),
        }
        drop(cancelled);

        // The retry is served while the parked read is still in flight: they share no lock.
        let retried = timeout(Duration::from_secs(5), reader.read_range(0..8))
            .await
            .expect("the retry blocked behind the cancelled read")
            .unwrap();

        // Release before asserting, so a regression fails the timeout instead of hanging.
        gate.release();
        assert_eq!(retried.as_ref(), b"payload!");
    }

    #[tokio::test]
    async fn a_truncated_file_fails_the_read() {
        let dir = create_temp_dir("local-file-cache-short");
        let cache = open_cache(dir.path(), 1024 * 1024).await;
        let object = key(1, 18);
        write_file(&cache, object, b"abc").await.unwrap();
        let mut reader = cache.open(object).await.unwrap().unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(path(dir.path(), object))
            .unwrap()
            .set_len(1)
            .unwrap();

        assert!(matches!(
            reader.read_range(0..3).await,
            Err(LocalFileError::Io { .. })
        ));

        // The kernel delivered one byte before the EOF, so that byte is counted even though the
        // caller only sees the error. A fresh counter isolates this observation from other tests.
        let transferred = IntCounter::new("read_exact_at_truncated", "test").unwrap();
        let file = File::open(path(dir.path(), object)).unwrap();
        let error = read_exact_at(&file, 0, 3, &transferred).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(transferred.get(), 1, "only the delivered prefix is counted");

        // A complete read adds its bytes once.
        let delivered = IntCounter::new("read_exact_at_success", "test").unwrap();
        let bytes = read_exact_at(&file, 0, 1, &delivered).unwrap();
        assert_eq!(bytes.as_ref(), b"a");
        assert_eq!(delivered.get(), 1);
    }

    /// Replays scripted write results, so accounting is observed without a filesystem.
    struct ScriptedWriter {
        steps: std::collections::VecDeque<Result<usize, io::ErrorKind>>,
        accepted: Vec<u8>,
    }

    impl ScriptedWriter {
        fn new(steps: impl IntoIterator<Item = Result<usize, io::ErrorKind>>) -> Self {
            Self {
                steps: steps.into_iter().collect(),
                accepted: Vec::new(),
            }
        }
    }

    impl Write for ScriptedWriter {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            match self.steps.pop_front().expect("the script ran out") {
                Ok(count) => {
                    let count = count.min(buffer.len());
                    self.accepted.extend_from_slice(&buffer[..count]);
                    Ok(count)
                }
                Err(kind) => Err(io::Error::from(kind)),
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn staged_writes_credit_only_the_bytes_they_wrote() {
        type Step = Result<usize, io::ErrorKind>;
        // Each case is a write script, the bytes it must count, and the result the caller sees.
        let cases: [(&[Step], u64, Option<io::ErrorKind>); 4] = [
            (
                &[Ok(2), Err(io::ErrorKind::Other)],
                2,
                Some(io::ErrorKind::Other),
            ),
            (&[Ok(4), Ok(0)], 4, Some(io::ErrorKind::WriteZero)),
            (&[Err(io::ErrorKind::Other)], 0, Some(io::ErrorKind::Other)),
            (
                &[Ok(2), Err(io::ErrorKind::Interrupted), Ok(5), Ok(3)],
                10,
                None,
            ),
        ];

        for (index, (script, bytes, expected)) in cases.into_iter().enumerate() {
            let transferred = IntCounter::new("write_exact_case", "test").unwrap();
            let mut writer = ScriptedWriter::new(script.iter().copied());
            let result = write_exact(&mut writer, b"0123456789", &transferred);
            match expected {
                Some(kind) => assert_eq!(result.unwrap_err().kind(), kind),
                None => assert!(result.is_ok(), "the write must complete"),
            }
            assert_eq!(transferred.get(), bytes, "case {index}");
            assert_eq!(writer.accepted.len() as u64, bytes, "case {index}");
        }
    }

    #[tokio::test]
    async fn a_failed_deletion_is_retried_by_the_maintenance_task() {
        let dir = create_temp_dir("local-file-cache-retry");
        let cache = open_cache(dir.path(), 1024 * 1024).await;
        let object = key(1, 19);
        write_file(&cache, object, b"stuck").await.unwrap();
        let pin = cache.inner.ledger.pin(object).unwrap();
        let file = path(dir.path(), object);
        // A non-empty directory at the cache path makes the removal itself fail on every platform.
        std::fs::remove_file(&file).unwrap();
        std::fs::create_dir(&file).unwrap();
        std::fs::write(file.join("keep"), b"x").unwrap();

        // The invalidation drops the entry; its failed removal keeps the name and the bytes.
        cache.invalidate_generation(object, &pin).await;
        drop(pin);
        let failed_stats = cache.stats();
        assert_eq!(failed_stats.occupied_bytes, 5);
        assert_eq!(failed_stats.indexed_bytes, 0);
        assert_eq!(failed_stats.indexed_files, 0);
        assert_eq!(failed_stats.pinned_evicted_bytes, 0);
        assert_eq!(failed_stats.pending_unlinks, 1);
        assert!(matches!(
            cache.writer(object, None).await,
            Err(LocalFileError::Exists { .. })
        ));

        // Once the path is removable again, the maintenance task retries and frees the name.
        std::fs::remove_dir_all(&file).unwrap();
        wait_until(|| cache.usage().occupied_bytes == 0).await;
        assert_eq!(cache.stats().pending_unlinks, 0);
        write_file(&cache, object, b"retried").await.unwrap();
    }

    #[tokio::test]
    async fn an_invalidation_keeps_the_name_while_its_file_is_removed() {
        let dir = create_temp_dir("local-file-cache-unlink");
        let cache = open_cache(dir.path(), 1000).await;
        let object = key(1, 5);
        write_file(&cache, object, &[1; 400]).await.unwrap();
        let pin = cache.inner.ledger.pin(object).unwrap();
        // A failing read reserves the name before it removes the file.
        let claim = cache
            .inner
            .ledger
            .begin_unlink(object, pin.generation())
            .expect("the generation owns the name");

        // A capacity eviction removes the lease and the file while the claim is alive.
        write_file(&cache, key(1, 6), &[2; 400]).await.unwrap();
        write_file(&cache, key(1, 7), &[3; 400]).await.unwrap();
        wait_until(|| !path(dir.path(), object).exists()).await;

        // The claim, not the lease, keeps the name reserved.
        assert!(matches!(
            cache.writer(object, None).await,
            Err(LocalFileError::Exists { .. })
        ));
        drop(claim);
        write_file(&cache, object, b"replacement").await.unwrap();
        assert_eq!(cache.open(object).await.unwrap().unwrap().size(), 11);
    }

    #[tokio::test]
    async fn a_released_generation_does_not_remove_its_replacement() {
        let dir = create_temp_dir("local-file-cache-stale");
        let cache = open_cache(dir.path(), 1000).await;
        let object = key(1, 6);
        write_file(&cache, object, &[1; 400]).await.unwrap();
        let stale = cache.inner.ledger.pin(object).unwrap();
        write_file(&cache, key(1, 8), &[2; 400]).await.unwrap();
        write_file(&cache, key(1, 9), &[3; 400]).await.unwrap();
        wait_until(|| !path(dir.path(), object).exists()).await;

        // A replacement takes the name before the stale reader notices.
        write_file(&cache, object, &[9; 200]).await.unwrap();
        cache.invalidate_generation(object, &stale).await;

        assert_eq!(
            std::fs::read(path(dir.path(), object)).unwrap(),
            vec![9; 200]
        );
        let reader = cache.open(object).await.unwrap().unwrap();
        assert_eq!(reader.size(), 200);
    }

    #[tokio::test]
    async fn a_reader_keeps_the_instance_and_its_bytes() {
        let dir = create_temp_dir("local-file-cache-reader");
        let object = key(1, 14);
        let reader = {
            let cache = open_cache(dir.path(), 1024 * 1024).await;
            write_file(&cache, object, b"held").await.unwrap();
            cache.open(object).await.unwrap().unwrap()
        };

        // The open handle owns the directory: a second instance cannot take it over.
        assert!(matches!(
            LocalFileCache::new(dir.path(), options(1024 * 1024)).await,
            Err(LocalFileError::Locked { .. })
        ));
        // A read that outlives the reader keeps both the directory and the charge.
        let state = reader.state.clone();
        drop(reader);
        assert!(
            LocalFileCache::new(dir.path(), options(1024 * 1024))
                .await
                .is_err()
        );
        drop(state);
        assert!(
            LocalFileCache::new(dir.path(), options(1024 * 1024))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn recovery_ignores_a_non_canonical_file_name() {
        let dir = create_temp_dir("local-file-cache-name");
        let object = key(1, 16);
        std::fs::create_dir_all(dir.path().join(FILE_DIR)).unwrap();
        // A leading zero parses to the same key but names another path than reads use.
        let non_canonical = dir.path().join(FILE_DIR).join(format!("0{object}"));
        std::fs::write(&non_canonical, b"data").unwrap();

        let cache = open_cache(dir.path(), 1024 * 1024).await;

        assert_eq!(cache.usage().files, 0);
        assert!(cache.open(object).await.unwrap().is_none());
        assert!(non_canonical.exists());
    }

    #[tokio::test]
    async fn recovery_reports_its_charges_only_after_it_finishes() {
        let dir = create_temp_dir("local-file-cache-buffer");
        let directory = prepare_root(dir.path().to_path_buf()).unwrap();
        let recorder = Arc::new(Recorder::default());
        let observer: Arc<dyn LocalFileCacheObserver> = recorder.clone();
        let ledger = LocalLedger::new(Some(observer), directory);
        let object = key(1, 15);

        ledger.occupied(object, 10).unwrap();
        // A cache whose initialization fails must emit no partial accounting.
        assert!(recorder.events.lock().unwrap().is_empty());

        ledger.finish_recovery();
        assert_eq!(recorder.events.lock().unwrap().len(), 1);

        ledger.unlinked(object, None);
        assert_eq!(recorder.events.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn a_ledger_without_observer_buffers_nothing() {
        let dir = create_temp_dir("local-file-cache-no-observer");
        let directory = prepare_root(dir.path().to_path_buf()).unwrap();
        let ledger = LocalLedger::new(None, directory);
        let object = key(1, 21);

        // Recovery must not collect events nobody reads.
        ledger.occupied(object, 10).unwrap();
        ledger.finish_recovery();
        ledger.occupied(key(1, 22), 5).unwrap();
        ledger.unlinked(object, None);

        assert_eq!(ledger.usage(1024).files, 1);
        assert_eq!(ledger.usage(1024).occupied_bytes, 5);
    }

    fn key_of(byte: u8, file_type: FileType) -> FileCacheKey {
        FileCacheKey::new(
            RegionId::new(1, 0),
            FileId::from_bytes([byte; 16]),
            file_type,
        )
    }

    #[tokio::test]
    async fn serves_every_data_object_and_rejects_a_puffin_index() {
        let dir = create_temp_dir("local-file-cache-types");
        let cache = open_cache(dir.path(), 1024 * 1024).await;
        for file_type in [
            FileType::Parquet,
            FileType::Samples(0),
            FileType::Samples(7),
            FileType::Series(0),
        ] {
            write_file(&cache, key_of(8, file_type), b"part")
                .await
                .unwrap();
        }
        for file_type in [FileType::Puffin(0), FileType::Puffin(42)] {
            let object = key_of(9, file_type);
            assert!(matches!(
                cache.writer(object, None).await,
                Err(LocalFileError::UnsupportedType { .. })
            ));
        }
        write_file(&cache, key(1, 9), b"parquet").await.unwrap();
        assert_eq!(cache.usage().files, 5);
    }

    #[tokio::test]
    async fn parts_and_parquet_files_share_one_budget() {
        let dir = create_temp_dir("local-file-cache-shared-budget");
        // Two 600-byte objects do not fit the 1 KiB budget, whatever their types.
        let cache = open_cache(dir.path(), 1024).await;
        let parquet = key(1, 12);
        let samples = key_of(13, FileType::Samples(0));

        write_file(&cache, parquet, &[1; 600]).await.unwrap();
        write_file(&cache, samples, &[2; 600]).await.unwrap();

        wait_until(|| cache.usage().files == 1).await;
        assert!(cache.open(parquet).await.unwrap().is_none());
        let mut reader = cache.open(samples).await.unwrap().unwrap();
        assert_eq!(
            reader.read_range(0..600).await.unwrap().as_ref(),
            &[2u8; 600][..]
        );

        // A single part may not exceed the budget either.
        let oversized = key_of(14, FileType::Series(0));
        assert!(matches!(
            cache.writer(oversized, Some(2048)).await,
            Err(LocalFileError::TooLarge { .. })
        ));
    }

    #[tokio::test]
    async fn recovery_indexes_every_part_and_ignores_a_puffin_index() {
        let dir = create_temp_dir("local-file-cache-part-recovery");
        let objects = [
            (key(1, 31), &b"parquet"[..]),
            (key_of(31, FileType::Samples(0)), &b"tail"[..]),
            (key_of(31, FileType::Samples(1)), &b"more"[..]),
            (key_of(31, FileType::Series(0)), &b"catalog"[..]),
        ];
        {
            let cache = open_cache(dir.path(), 1024 * 1024).await;
            for (object, bytes) in objects {
                write_file(&cache, object, bytes).await.unwrap();
            }
        }
        // A Puffin index that outlived the restart is not a data object.
        let puffin = key_of(31, FileType::Puffin(0));
        std::fs::write(path(dir.path(), puffin), b"index").unwrap();

        let cache = open_cache(dir.path(), 1024 * 1024).await;

        assert_eq!(cache.usage().files, objects.len() as u64);
        assert!(path(dir.path(), puffin).exists());
        for (object, bytes) in objects {
            let mut reader = cache.open(object).await.unwrap().unwrap();
            assert_eq!(
                reader
                    .read_range(0..bytes.len() as u64)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes,
                "{object}"
            );
        }
    }

    #[tokio::test]
    async fn a_dropped_write_slot_releases_the_name() {
        let dir = create_temp_dir("local-file-cache-slot");
        let cache = open_cache(dir.path(), 1024 * 1024).await;
        let object = key(1, 10);
        {
            // A `writer()` call that is dropped before it returns releases the name the same way.
            let slot = cache.inner.ledger.begin_write(object).unwrap();
            assert!(matches!(
                cache.writer(object, None).await,
                Err(LocalFileError::Exists { .. })
            ));
            drop(slot);
        }
        assert_eq!(cache.usage().writers, 0);
        write_file(&cache, object, b"retry").await.unwrap();
    }

    #[tokio::test]
    async fn a_detached_commit_still_publishes_and_registers() {
        let dir = create_temp_dir("local-file-cache-commit");
        let cache = open_cache(dir.path(), 1024 * 1024).await;
        let object = key(1, 11);
        let mut writer = cache.writer(object, Some(3)).await.unwrap();
        writer.write(Bytes::from_static(b"abc")).await.unwrap();
        let transaction = writer.start_publish(3).unwrap();
        // The caller stops waiting, which must not leave an unregistered published file.
        drop(transaction);

        timeout(Duration::from_secs(5), async {
            while cache.open(object).await.unwrap().is_none() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the detached transaction did not register the file");
        assert_eq!(std::fs::read(path(dir.path(), object)).unwrap(), b"abc");
        let mut reader = cache.open(object).await.unwrap().unwrap();
        assert_eq!(reader.read_range(0..3).await.unwrap().as_ref(), b"abc");
    }

    #[tokio::test]
    async fn a_staging_file_keeps_the_directory_until_it_is_removed() {
        let dir = create_temp_dir("local-file-cache-stage-guard");
        let object = key(1, 23);
        let cache = open_cache(dir.path(), 1024 * 1024).await;
        let mut writer = cache.writer(object, None).await.unwrap();
        writer.write(Bytes::from_static(b"abc")).await.unwrap();

        // Keep only the staging file, as a cancelled writer would after handing it to a task.
        let stage = writer.stage.take().unwrap();
        drop(writer);
        drop(cache);
        assert!(matches!(
            LocalFileCache::new(dir.path(), options(1024 * 1024)).await,
            Err(LocalFileError::Locked { .. })
        ));

        // The removal that runs on drop owns the directory until it finishes.
        drop(stage);
        timeout(Duration::from_secs(5), async {
            loop {
                if LocalFileCache::new(dir.path(), options(1024 * 1024))
                    .await
                    .is_ok()
                {
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the staging removal did not release the directory");
    }

    #[tokio::test]
    async fn discard_removes_the_stage_of_an_abandoned_append() {
        let dir = create_temp_dir("local-file-cache-discard");
        let cache = open_cache(dir.path(), 1024 * 1024).await;
        let object = key(1, 12);
        let mut writer = cache.writer(object, None).await.unwrap();
        {
            // Poll the append once and drop it: the blocking task keeps the stage.
            let mut write = Box::pin(writer.write(Bytes::from(vec![7; 4096])));
            poll_fn(|cx| {
                let _ = write.as_mut().poll(cx);
                Poll::Ready(())
            })
            .await;
        }
        writer.discard().await.unwrap();

        assert_eq!(
            std::fs::read_dir(dir.path().join(ATOMIC_WRITE_DIR))
                .unwrap()
                .count(),
            0
        );
        assert!(cache.open(object).await.unwrap().is_none());
        assert_eq!(cache.usage().writers, 0);
        write_file(&cache, object, b"ok").await.unwrap();
    }

    #[tokio::test]
    async fn expires_an_idle_file_and_releases_its_bytes() {
        let dir = create_temp_dir("local-file-cache-ttl");
        let cache = LocalFileCache::new(
            dir.path(),
            LocalFileCacheOptions {
                capacity: ReadableSize(1024 * 1024),
                ttl: Some(Duration::from_millis(100)),
                observer: None,
            },
        )
        .await
        .unwrap();
        let object = key(1, 1);
        write_file(&cache, object, b"idle").await.unwrap();
        assert_eq!(cache.usage().occupied_bytes, 4);

        wait_until(|| cache.usage().occupied_bytes == 0).await;
        assert!(!path(dir.path(), object).exists());
        assert!(cache.open(object).await.unwrap().is_none());
        assert_eq!(cache.usage().files, 0);
    }

    #[tokio::test]
    async fn rejects_an_empty_root_and_unusable_options() {
        let dir = create_temp_dir("local-file-cache-options");
        assert!(matches!(
            LocalFileCache::new("", options(1024)).await,
            Err(LocalFileError::InvalidConfig { .. })
        ));
        assert!(matches!(
            LocalFileCache::new(dir.path(), options(0)).await,
            Err(LocalFileError::InvalidConfig { .. })
        ));
        for ttl in [Duration::ZERO, Duration::MAX] {
            let options = LocalFileCacheOptions {
                ttl: Some(ttl),
                ..options(1024)
            };
            assert!(matches!(
                LocalFileCache::new(dir.path(), options).await,
                Err(LocalFileError::InvalidConfig { .. })
            ));
        }
        // Rejected options never touch the directory.
        assert!(!dir.path().join(LOCK_FILE).exists());
        assert!(!dir.path().join(ATOMIC_WRITE_DIR).exists());
    }

    #[tokio::test]
    async fn rejects_the_working_directory_and_a_filesystem_root() {
        for root in [PathBuf::from("."), PathBuf::from("/")] {
            assert!(
                matches!(
                    LocalFileCache::new(&root, options(1024 * 1024)).await,
                    Err(LocalFileError::InvalidConfig { .. })
                ),
                "{root:?}"
            );
        }
        // A directory below the working directory is a cache directory.
        let dir = create_temp_dir("local-file-cache-root");
        let nested = dir.path().join("nested").join("cache");
        assert!(
            LocalFileCache::new(&nested, options(1024 * 1024))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn startup_removes_only_the_staging_files_it_wrote() {
        let dir = create_temp_dir("local-file-cache-own-stage");
        let staging = dir.path().join(ATOMIC_WRITE_DIR);
        std::fs::create_dir_all(&staging).unwrap();
        let ours = staging.join(staged_file_name());
        std::fs::write(&ours, b"partial").unwrap();
        // Another component's UUID-shaped staging files are not this cache's to remove.
        let foreign_uuid = staging.join(format!("{}.tmp", Uuid::new_v4()));
        std::fs::write(&foreign_uuid, b"other").unwrap();
        let foreign_hex = staging.join("0123456789abcdef0123456789abcdef.tmp");
        std::fs::write(&foreign_hex, b"hex").unwrap();
        let keep = staging.join("keep.tmp");
        std::fs::write(&keep, b"keep").unwrap();
        let legacy = dir.path().join(".tmp");
        std::fs::create_dir_all(&legacy).unwrap();
        std::fs::write(legacy.join("legacy.tmp"), b"legacy").unwrap();
        let narthex = dir.path().join("cache/staging/narthex");
        std::fs::create_dir_all(&narthex).unwrap();
        std::fs::write(narthex.join("part-0.samples"), b"samples").unwrap();

        let _cache = open_cache(dir.path(), 1024 * 1024).await;

        // Only the file this cache left behind is removed; the other staging areas stay.
        assert!(!ours.exists());
        assert!(foreign_uuid.exists());
        assert!(foreign_hex.exists());
        assert!(keep.exists());
        assert!(legacy.join("legacy.tmp").exists());
        assert!(narthex.join("part-0.samples").exists());
    }

    #[tokio::test]
    async fn locks_the_directory_against_a_second_instance() {
        let dir = create_temp_dir("local-file-cache-lock");
        let cache = open_cache(dir.path(), 1024 * 1024).await;
        assert!(matches!(
            LocalFileCache::new(dir.path(), options(1024 * 1024)).await,
            Err(LocalFileError::Locked { .. })
        ));
        drop(cache);
        assert!(
            LocalFileCache::new(dir.path(), options(1024 * 1024))
                .await
                .is_ok()
        );
    }

    #[derive(Default)]
    struct Recorder {
        events: Mutex<Vec<String>>,
    }

    impl Recorder {
        fn record(&self, event: String) {
            self.events.lock().unwrap().push(event);
        }
    }

    impl LocalFileCacheObserver for Recorder {
        fn occupied(&self, key: FileCacheKey, size: u64) {
            self.record(format!("occupied {} {size}", key.file_id));
        }

        fn released(&self, key: FileCacheKey, size: u64) {
            self.record(format!("released {} {size}", key.file_id));
        }
    }

    #[tokio::test]
    async fn errors_carry_a_status_code_and_a_retry_hint() {
        let config = InvalidConfigSnafu { reason: "root" }.build();
        assert_eq!(config.status_code(), StatusCode::InvalidArguments);
        assert_eq!(config.retry_hint(), RetryHint::NonRetryable);

        let unsupported = UnsupportedTypeSnafu {
            file_type: "0.samples",
        }
        .build();
        assert_eq!(unsupported.status_code(), StatusCode::Unsupported);
        assert_eq!(unsupported.retry_hint(), RetryHint::NonRetryable);

        for error in [
            LockedSnafu { path: "root" }.build(),
            ExistsSnafu { key: "key" }.build(),
            ClosedWriterSnafu.build(),
        ] {
            assert_eq!(error.status_code(), StatusCode::IllegalState);
        }

        let large = TooLargeSnafu {
            key: "key",
            size: 2u64,
            capacity: 1u64,
        }
        .build();
        assert_eq!(large.status_code(), StatusCode::RuntimeResourcesExhausted);

        // A transient I/O failure stays retryable, a permanent one does not.
        let transient = Err::<(), _>(io::Error::from(io::ErrorKind::TimedOut))
            .context(IoSnafu)
            .unwrap_err();
        assert_eq!(transient.status_code(), StatusCode::StorageUnavailable);
        assert_eq!(transient.retry_hint(), RetryHint::Retryable);
        let permanent = Err::<(), _>(io::Error::from(io::ErrorKind::PermissionDenied))
            .context(IoSnafu)
            .unwrap_err();
        assert_eq!(permanent.retry_hint(), RetryHint::NonRetryable);
        assert!(std::error::Error::source(&permanent).is_some());

        let join = tokio::task::spawn_blocking(|| panic!("boom"))
            .await
            .unwrap_err();
        let join = Err::<(), _>(join).context(JoinSnafu).unwrap_err();
        assert_eq!(join.status_code(), StatusCode::Internal);

        // A store failure keeps the classification of the engine error behind it.
        let engine = Err::<(), _>(crate::error::Error::Unexpected {
            reason: "x".into(),
            location: Location::new(file!(), line!(), column!()),
        })
        .context(StoreSnafu)
        .unwrap_err();
        assert_eq!(engine.status_code(), StatusCode::Unexpected);
        assert_eq!(engine.retry_hint(), RetryHint::NonRetryable);
    }

    #[tokio::test]
    async fn the_observer_reports_one_instance_lifetime() {
        let dir = create_temp_dir("local-file-cache-observer");
        let recorder = Arc::new(Recorder::default());
        let object = key(1, 26);
        {
            let cache = LocalFileCache::new(
                dir.path(),
                LocalFileCacheOptions {
                    capacity: ReadableSize(1024 * 1024),
                    ttl: None,
                    observer: Some(recorder.clone()),
                },
            )
            .await
            .unwrap();
            write_file(&cache, object, b"kept").await.unwrap();
            assert_eq!(recorder.events.lock().unwrap().len(), 1);
        }

        // The file is still on disk, so dropping the instance releases nothing.
        assert_eq!(recorder.events.lock().unwrap().len(), 1);

        // A new instance on the same directory charges the file again. A mirror of one instance
        // therefore must not span a reopen.
        let reopened = LocalFileCache::new(
            dir.path(),
            LocalFileCacheOptions {
                capacity: ReadableSize(1024 * 1024),
                ttl: None,
                observer: Some(recorder.clone()),
            },
        )
        .await
        .unwrap();
        let events = recorder.events.lock().unwrap().clone();
        assert_eq!(events.len(), 2, "{events:?}");
        assert!(events.iter().all(|event| event.starts_with("occupied")));
        assert_eq!(reopened.usage().occupied_bytes, 4);
    }

    #[tokio::test]
    async fn reports_every_charge_and_release_once() {
        let dir = create_temp_dir("local-file-cache-events");
        let recorder = Arc::new(Recorder::default());
        let cache = LocalFileCache::new(
            dir.path(),
            LocalFileCacheOptions {
                capacity: ReadableSize(1000),
                ttl: None,
                observer: Some(recorder.clone()),
            },
        )
        .await
        .unwrap();
        let first = key(1, 1);
        let mut writer = cache.writer(first, None).await.unwrap();
        writer.write(Bytes::from(vec![1; 400])).await.unwrap();
        writer.commit(400).await.unwrap();
        let mut reader = cache.open(first).await.unwrap().unwrap();
        write_file(&cache, key(1, 2), &[2; 400]).await.unwrap();
        write_file(&cache, key(1, 3), &[3; 400]).await.unwrap();

        let events = recorder.events.lock().unwrap().clone();
        // One charge per file: the publish registers the entry through a single path.
        assert_eq!(events.len(), 3, "{events:?}");
        assert!(events.iter().all(|event| event.starts_with("occupied")));

        // The evicted generation is released only after its reader closes.
        assert_eq!(reader.read_range(0..1).await.unwrap().as_ref(), &[1]);
        drop(reader);
        wait_until(|| recorder.events.lock().unwrap().len() == 4).await;
        let events = recorder.events.lock().unwrap().clone();
        assert_eq!(events[3], format!("released {} 400", first.file_id));
    }

    #[tokio::test]
    async fn reports_eviction_metadata_and_pinned_stats() {
        #[derive(Default)]
        struct EvictionRecorder {
            evictions: Mutex<Vec<LocalFileEviction>>,
        }

        impl LocalFileCacheObserver for EvictionRecorder {
            fn occupied(&self, _key: FileCacheKey, _size: u64) {}
            fn released(&self, _key: FileCacheKey, _size: u64) {}
            fn evicted(&self, event: LocalFileEviction) {
                self.evictions.lock().unwrap().push(event);
            }
        }

        let dir = create_temp_dir("local-file-cache-eviction-stats");
        let recorder = Arc::new(EvictionRecorder::default());
        let cache = LocalFileCache::new(
            dir.path(),
            LocalFileCacheOptions {
                capacity: ReadableSize(1000),
                ttl: None,
                observer: Some(recorder.clone()),
            },
        )
        .await
        .unwrap();

        let misses_before = LOCAL_FILE_CACHE_LOOKUPS_TOTAL
            .with_label_values(&["parquet", "miss"])
            .get();
        let hits_before = LOCAL_FILE_CACHE_LOOKUPS_TOTAL
            .with_label_values(&["parquet", "hit"])
            .get();
        let evictions_before = LOCAL_FILE_CACHE_EVICTIONS_TOTAL
            .with_label_values(&["parquet", "capacity"])
            .get();

        let first = key(1, 1);
        assert!(cache.open(first).await.unwrap().is_none());
        assert!(
            LOCAL_FILE_CACHE_LOOKUPS_TOTAL
                .with_label_values(&["parquet", "miss"])
                .get()
                > misses_before
        );

        write_file(&cache, first, &[1; 400]).await.unwrap();
        let mut reader = cache.open(first).await.unwrap().unwrap();
        let second_reader = cache.open(first).await.unwrap().unwrap();
        drop(second_reader);
        assert_eq!(reader.read_range(0..4).await.unwrap().as_ref(), &[1; 4]);
        assert!(
            LOCAL_FILE_CACHE_LOOKUPS_TOTAL
                .with_label_values(&["parquet", "hit"])
                .get()
                >= hits_before + 2
        );

        write_file(&cache, key(1, 2), &[2; 400]).await.unwrap();
        write_file(&cache, key(1, 3), &[3; 400]).await.unwrap();

        wait_until(|| !recorder.evictions.lock().unwrap().is_empty()).await;
        let evictions = recorder.evictions.lock().unwrap().clone();
        assert_eq!(evictions.len(), 1);
        assert_eq!(evictions[0].key, first);
        assert_eq!(evictions[0].size, 400);
        assert_eq!(evictions[0].cause, LocalFileEvictionCause::Capacity);
        assert_eq!(evictions[0].hits, 2);
        assert!(
            LOCAL_FILE_CACHE_EVICTIONS_TOTAL
                .with_label_values(&["parquet", "capacity"])
                .get()
                > evictions_before
        );

        // Wait until the evicted file is unlinked while `reader` still pins it.
        wait_until(|| cache.stats().pinned_evicted_bytes == 400).await;
        let stats = cache.stats();
        assert_eq!(stats.occupied_bytes, 1200);
        assert_eq!(stats.indexed_bytes, 800);
        assert_eq!(stats.pinned_evicted_bytes, 400);
        assert_eq!(stats.pinned_evicted_files, 1);
        assert_eq!(stats.active_readers, 1);

        drop(reader);
        wait_until(|| cache.stats().pinned_evicted_bytes == 0).await;
        let after = cache.stats();
        assert_eq!(after.occupied_bytes, 800);
        assert_eq!(after.indexed_bytes, 800);
        assert_eq!(after.active_readers, 0);
    }

    #[tokio::test]
    async fn panicking_observer_does_not_disable_eviction_cleanup() {
        struct PanickingEvictionObserver;

        impl LocalFileCacheObserver for PanickingEvictionObserver {
            fn occupied(&self, _key: FileCacheKey, _size: u64) {}
            fn released(&self, _key: FileCacheKey, _size: u64) {}
            fn evicted(&self, _event: LocalFileEviction) {
                panic!("observer boom");
            }
        }

        let dir = create_temp_dir("local-file-cache-panicking-observer");
        let cache = LocalFileCache::new(
            dir.path(),
            LocalFileCacheOptions {
                capacity: ReadableSize(1000),
                ttl: None,
                observer: Some(Arc::new(PanickingEvictionObserver)),
            },
        )
        .await
        .unwrap();

        let k1 = key(1, 1);
        let k2 = key(1, 2);
        let k3 = key(1, 3);
        let k4 = key(1, 4);
        write_file(&cache, k1, &[1; 400]).await.unwrap();
        write_file(&cache, k2, &[2; 400]).await.unwrap();
        // First eviction panics inside the observer; k1 must still be unlinked and released.
        write_file(&cache, k3, &[3; 400]).await.unwrap();
        wait_until(|| cache.usage().occupied_bytes == 800).await;
        assert!(!cache.path(k1).exists());

        // Second eviction must still fire the listener and reclaim k2.
        write_file(&cache, k4, &[4; 400]).await.unwrap();
        wait_until(|| cache.usage().occupied_bytes == 800 && !cache.path(k2).exists()).await;
        assert_eq!(cache.stats().indexed_files, 2);
        assert_eq!(cache.stats().files, 2);
    }
}
