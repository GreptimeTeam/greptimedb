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

//! A cache for whole immutable files on one local directory.
//!
//! The cache keeps the write cache's layout: staged bytes live under `<root>/tmp/` and published
//! files under `<root>/cache/object/write/<region>.<file>.<type>`. A published file name is
//! reversible, so [`LocalFileCache::new`] rebuilds the index from names and file lengths without
//! reading any file content. The cache owns its directory: it refuses a second instance on the
//! same root, removes abandoned staging files on startup, and never writes outside the root.

use std::collections::{HashMap, HashSet};
use std::fmt::{self, Debug};
use std::fs::{self, File};
use std::io::{self, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use bytes::Bytes;
use common_base::readable_size::ReadableSize;
use common_telemetry::{info, warn};
use futures::Stream;
use object_store::ATOMIC_WRITE_DIR;
use snafu::{Location, OptionExt, ResultExt, Snafu};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::runtime::Handle;
use tokio::task;
use tokio::time::sleep;
use uuid::Uuid;

use crate::access_layer::new_fs_cache_store;
use crate::cache::file_cache::{FileCache, IndexKey};
use crate::error::Error as EngineError;

/// File that guards exclusive use of a cache directory.
const LOCK_FILE: &str = "cache.lock";

/// Largest chunk a stream read returns.
const READ_CHUNK_BYTES: usize = 1024 * 1024;

/// Interval between housekeeping runs that expire idle files.
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(1);

/// Options of an independent [`LocalFileCache`].
pub struct LocalFileCacheOptions {
    /// Bytes the published files may occupy. A file that does not fit alone is rejected.
    pub capacity: ReadableSize,
    /// Idle time after which a file expires. A read restarts the timer.
    pub ttl: Option<Duration>,
    /// Optional observer of the disk accounting.
    pub events: Option<Arc<dyn LocalFileEvents>>,
}

impl LocalFileCacheOptions {
    /// Returns options for a cache that holds `capacity` bytes and never expires a file.
    pub fn new(capacity: ReadableSize) -> Self {
        Self {
            capacity,
            ttl: None,
            events: None,
        }
    }
}

impl Debug for LocalFileCacheOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalFileCacheOptions")
            .field("capacity", &self.capacity)
            .field("ttl", &self.ttl)
            .field("events", &self.events.is_some())
            .finish()
    }
}

/// Disk accounting transitions of one cache instance.
///
/// Both calls run outside the cache lock, in the order the transitions happen, and `released`
/// follows `occupied` exactly once per file, including a recovered file. A file that is evicted
/// while a reader holds it is released only after that reader closes.
pub trait LocalFileEvents: Send + Sync + 'static {
    /// `size` bytes of `key` now occupy the disk.
    fn occupied(&self, key: IndexKey, size: u64);

    /// The bytes of `key` left the disk.
    fn released(&self, key: IndexKey, size: u64);
}

/// Point-in-time usage of one [`LocalFileCache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalFileUsage {
    /// Capacity the cache was created with.
    pub capacity_bytes: u64,
    /// Bytes still on disk. Includes a file that was evicted while a reader holds it open.
    pub occupied_bytes: u64,
    /// Published files, including evicted files that a reader still holds open.
    pub files: u64,
    /// Writers that have not published or discarded yet.
    pub writers: usize,
}

/// A cache of whole immutable files over one local directory.
///
/// Clones share the index, the disk budget and the directory lock.
#[derive(Clone, Debug)]
pub struct LocalFileCache {
    inner: Arc<LocalCacheInner>,
}

#[derive(Debug)]
struct LocalCacheInner {
    cache: FileCache,
    ledger: Arc<LocalLedger>,
    root: PathBuf,
    capacity_bytes: u64,
    /// Held for as long as this instance owns the directory.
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
        let root = root.as_ref().to_path_buf();
        let display = root.display().to_string();
        fs::create_dir_all(&root).context(IoSnafu)?;
        let lock = File::options()
            .create(true)
            .append(true)
            .open(root.join(LOCK_FILE))
            .context(IoSnafu)?;
        if lock.try_lock().is_err() {
            return LockedSnafu {
                path: display.clone(),
            }
            .fail();
        }
        let path = root
            .to_str()
            .context(NonUtf8PathSnafu { path: display })?
            .to_owned();
        // Shares the write cache's store setup so both paths clean and name the same directories.
        let store = new_fs_cache_store(&path).await.context(StoreSnafu)?;
        let ledger = Arc::new(LocalLedger::new(options.events));
        let cache = FileCache::new_data_only(store, options.capacity, options.ttl, ledger.clone());
        cache.recover_files().await.context(StoreSnafu)?;

        let capacity_bytes = options.capacity.as_bytes();
        let inner = Arc::new(LocalCacheInner {
            cache,
            ledger,
            root,
            capacity_bytes,
            _lock: lock,
        });
        info!(
            "Opened local file cache at {} with capacity {}",
            path, options.capacity
        );
        Self::spawn_maintenance(Arc::downgrade(&inner));
        Ok(Self { inner })
    }

    /// Reports the current usage without touching the filesystem.
    pub fn usage(&self) -> LocalFileUsage {
        self.inner.ledger.usage(self.inner.capacity_bytes)
    }

    /// Opens one published generation, or returns `None` if the file is not cached.
    ///
    /// The returned reader keeps its generation on disk after an eviction and stays readable
    /// until it is dropped. A lookup refreshes the idle timer of the entry.
    pub async fn open(&self, key: IndexKey) -> Result<Option<LocalFileReader>, LocalFileError> {
        // A read restarts the idle timer, so consult the index before the accounting below.
        if self.inner.cache.file_size(key).await.is_none() {
            return Ok(None);
        }
        let Some(pin) = self.inner.ledger.pin(key) else {
            return Ok(None);
        };
        let path = self.path(key);
        let file = match task::spawn_blocking(move || File::open(&path))
            .await
            .context(JoinSnafu)?
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.invalidate_vanished(key, &pin).await;
                return Ok(None);
            }
            Err(error) => return Err(error).context(IoSnafu),
        };
        let size = pin.size();
        let len = file.metadata().context(IoSnafu)?.len();
        if len != size {
            self.invalidate_vanished(key, &pin).await;
            return Ok(None);
        }
        Ok(Some(LocalFileReader {
            file: tokio::fs::File::from_std(file),
            size,
            _pin: pin,
        }))
    }

    /// Reserves the name for one writer. The object becomes visible only after `commit`.
    ///
    /// A published file, a file that was evicted but is still held by a reader, and another
    /// writer all occupy the name, so a second writer for the same key is rejected until the
    /// name is free.
    pub async fn writer(
        &self,
        key: IndexKey,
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
        if !self.inner.ledger.begin_write(key) {
            return ExistsSnafu {
                key: key.to_string(),
            }
            .fail();
        }

        let root = self.inner.root.clone();
        let stage = match task::spawn_blocking(move || Stage::new(&root)).await {
            Ok(Ok(stage)) => stage,
            Ok(Err(error)) => {
                self.inner.ledger.end_write(key);
                return Err(error).context(IoSnafu);
            }
            Err(error) => {
                self.inner.ledger.end_write(key);
                return Err(error).context(JoinSnafu);
            }
        };
        Ok(LocalFileWriter {
            cache: self.clone(),
            key,
            size_hint,
            written: 0,
            stage: Some(stage),
        })
    }

    /// Drops the index entry of a generation whose file disappeared and whose name is still
    /// owned. A generation that was replaced meanwhile is left alone.
    async fn invalidate_vanished(&self, key: IndexKey, pin: &LeasePin) {
        if self.inner.ledger.is_current(&key, pin.lease()) {
            self.inner.cache.forget_file(key).await;
        }
    }

    /// Path of the published file of `key`.
    fn path(&self, key: IndexKey) -> PathBuf {
        self.inner.root.join(self.inner.cache.cache_file_path(key))
    }

    fn check_fits(&self, key: IndexKey, size: u64) -> Result<(), LocalFileError> {
        if !self.inner.cache.can_retain_file(key, size) {
            return TooLargeSnafu {
                key: key.to_string(),
                size,
                capacity: self.inner.capacity_bytes,
            }
            .fail();
        }
        Ok(())
    }

    /// Expires idle files even on a cache that receives no requests.
    fn spawn_maintenance(inner: Weak<LocalCacheInner>) {
        tokio::spawn(async move {
            loop {
                sleep(MAINTENANCE_INTERVAL).await;
                let Some(inner) = inner.upgrade() else {
                    break;
                };
                inner.cache.run_pending_tasks().await;
            }
        });
    }
}

/// One ordered write. The file becomes visible only when [`LocalFileWriter::commit`] succeeds.
///
/// A writer that is dropped without committing discards its staged bytes.
pub struct LocalFileWriter {
    cache: LocalFileCache,
    key: IndexKey,
    size_hint: Option<u64>,
    written: u64,
    /// Taken by `commit` and `discard`; a writer that is dropped discards the stage.
    stage: Option<Stage>,
}

impl LocalFileWriter {
    /// Identity of the file this writer publishes.
    pub fn key(&self) -> IndexKey {
        self.key
    }

    /// Bytes accepted so far.
    pub fn written(&self) -> u64 {
        self.written
    }

    /// Appends one non-empty chunk.
    ///
    /// A failed or cancelled chunk permanently closes this writer: the staged file may already
    /// hold a prefix of the chunk, so the stream must not continue.
    pub async fn write(&mut self, chunk: Bytes) -> Result<(), LocalFileError> {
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

        // Take the stage before the first await: a failed append must not be retried against a
        // file that already contains a prefix of it.
        let mut stage = self.stage.take().context(ClosedWriterSnafu)?;
        let written = match task::spawn_blocking(move || {
            stage.append(&chunk)?;
            Ok::<_, io::Error>(stage)
        })
        .await
        .context(JoinSnafu)?
        {
            Ok(stage) => stage,
            Err(error) => return Err(error).context(IoSnafu),
        };
        self.stage = Some(written);
        self.written = next;
        Ok(())
    }

    /// Publishes the file after checking every declared length.
    ///
    /// The rename and the index registration complete even if the caller stops waiting, so a
    /// published file never lacks its index entry.
    pub async fn commit(mut self, final_size: u64) -> Result<(), LocalFileError> {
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
        let destination = self.cache.path(self.key);
        let size = task::spawn_blocking(move || stage.publish(&destination, final_size))
            .await
            .context(JoinSnafu)??;
        // Charge the disk before the index can evict this file during insertion.
        self.cache.inner.ledger.occupied(self.key, size);
        self.cache.inner.cache.register_file(self.key, size).await;
        Ok(())
    }

    /// Drops the staged bytes and returns once the staging file is removed.
    pub async fn discard(mut self) -> Result<(), LocalFileError> {
        let Some(path) = self.stage.take().and_then(Stage::into_path) else {
            return Ok(());
        };
        task::spawn_blocking(move || remove_staged(&path))
            .await
            .context(JoinSnafu)?
            .context(IoSnafu)
    }
}

impl Drop for LocalFileWriter {
    fn drop(&mut self) {
        // An unpublished stage removes itself, and the name becomes free only afterwards.
        drop(self.stage.take());
        self.cache.inner.ledger.end_write(self.key);
    }
}

/// An open generation. Its bytes stay charged until the reader is dropped.
pub struct LocalFileReader {
    file: tokio::fs::File,
    size: u64,
    _pin: LeasePin,
}

impl LocalFileReader {
    /// Length of the whole file.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Reads exactly `range` or fails.
    pub async fn read_range(&mut self, range: Range<u64>) -> Result<Bytes, LocalFileError> {
        let len = self.range_len(&range)?;
        self.file
            .seek(SeekFrom::Start(range.start))
            .await
            .context(IoSnafu)?;
        self.read_exact(len).await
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
            self.file.seek(SeekFrom::Start(range.start)).await.context(IoSnafu)?;
            let mut offset = range.start;
            while remaining > 0 {
                let len = remaining.min(READ_CHUNK_BYTES);
                let data = self.read_exact(len).await?;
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
                size: self.size,
            }
            .build()
        };
        if range.start >= range.end || range.end > self.size {
            return Err(invalid());
        }
        usize::try_from(range.end - range.start).map_err(|_| invalid())
    }

    async fn read_exact(&mut self, len: usize) -> Result<Bytes, LocalFileError> {
        let mut buffer = vec![0; len];
        self.file.read_exact(&mut buffer).await.context(IoSnafu)?;
        Ok(Bytes::from(buffer))
    }
}

/// Staging file of one writer. Dropping it removes the file if it was not published.
struct Stage {
    path: Option<PathBuf>,
    file: Option<File>,
    /// Runs the removal when the writer is dropped instead of awaited.
    runtime: Handle,
}

impl Stage {
    fn new(root: &Path) -> io::Result<Self> {
        let dir = root.join(ATOMIC_WRITE_DIR);
        fs::create_dir_all(&dir)?;
        let path = dir.join(format!("{}.tmp", Uuid::new_v4()));
        let file = File::options().write(true).create_new(true).open(&path)?;
        Ok(Self {
            path: Some(path),
            file: Some(file),
            runtime: Handle::current(),
        })
    }

    fn append(&mut self, chunk: &[u8]) -> io::Result<()> {
        self.file
            .as_mut()
            .ok_or_else(|| io::Error::from(io::ErrorKind::BrokenPipe))?
            .write_all(chunk)
    }

    /// Closes the staging file, checks its length and renames it over the cache path.
    fn publish(mut self, destination: &Path, expected: u64) -> Result<u64, LocalFileError> {
        let result = self.publish_inner(destination, expected);
        if result.is_err() {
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

    /// Consumes the stage without publishing it.
    fn into_path(mut self) -> Option<PathBuf> {
        drop(self.file.take());
        self.path.take()
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        // Close the handle before unlinking so a non-POSIX filesystem can remove the stage.
        drop(self.file.take());
        let Some(path) = self.path.take() else {
            return;
        };
        // The caller may have stopped waiting, and the removal must still happen.
        self.runtime.clone().spawn_blocking(move || {
            if let Err(error) = remove_staged(&path) {
                warn!(error; "Failed to remove the staged cache file {}", path.display());
            }
        });
    }
}

fn remove_staged(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// Exact disk accounting for one cache instance.
///
/// Moka weights are rounded up and eventually consistent, so they cannot answer whether another
/// file fits or whether a name may be reused. The ledger also tracks readers: an evicted file
/// keeps its bytes charged until the last reader closes.
pub(crate) struct LocalLedger {
    state: Mutex<LedgerState>,
    events: Option<Arc<dyn LocalFileEvents>>,
}

#[derive(Default)]
struct LedgerState {
    occupied_bytes: u64,
    /// One lease per name that still occupies the disk. A lease leaves the map when its file is
    /// unlinked, which frees the name; readers then keep the bytes charged on their own.
    leases: HashMap<IndexKey, Arc<Lease>>,
    /// Writers that own a name and have not published or discarded yet.
    writers: HashSet<IndexKey>,
}

/// One generation of a cached file.
pub(crate) struct Lease {
    key: IndexKey,
    size: u64,
    pins: Mutex<LeasePins>,
}

#[derive(Default)]
struct LeasePins {
    readers: usize,
    unlinked: bool,
}

/// Keeps one generation readable, and its bytes charged, after the file is unlinked.
pub(crate) struct LeasePin {
    ledger: Arc<LocalLedger>,
    lease: Arc<Lease>,
}

impl LocalLedger {
    pub(crate) fn new(events: Option<Arc<dyn LocalFileEvents>>) -> Self {
        Self {
            state: Mutex::new(LedgerState::default()),
            events,
        }
    }

    /// Claims `key` for one writer, or returns false if a file or another writer holds it.
    pub(crate) fn begin_write(&self, key: IndexKey) -> bool {
        let mut state = lock(&self.state);
        if state.leases.contains_key(&key) {
            return false;
        }
        state.writers.insert(key)
    }

    pub(crate) fn end_write(&self, key: IndexKey) {
        lock(&self.state).writers.remove(&key);
    }

    /// Charges a file that is about to enter the index, or one found during recovery.
    pub(crate) fn occupied(&self, key: IndexKey, size: u64) {
        let lease = Arc::new(Lease {
            key,
            size,
            pins: Mutex::new(LeasePins::default()),
        });
        {
            let mut state = lock(&self.state);
            if state.leases.contains_key(&key) {
                // A second charge would leak the bytes of the first lease.
                warn!("Cache file {} was charged twice", key);
                return;
            }
            state.leases.insert(key, lease);
            state.occupied_bytes += size;
        }
        self.notify(|events| events.occupied(key, size));
    }

    /// The file left the disk. The name is free; the bytes leave the budget with the last reader.
    pub(crate) fn unlinked(&self, key: IndexKey) {
        let Some(lease) = lock(&self.state).leases.remove(&key) else {
            return;
        };
        if lease.mark_unlinked() {
            self.release(&lease);
        }
    }

    /// Pins the generation that currently owns `key`.
    pub(crate) fn pin(self: &Arc<Self>, key: IndexKey) -> Option<LeasePin> {
        // Hold the ledger lock while counting the reader so an unlink cannot miss it.
        let state = lock(&self.state);
        let lease = state.leases.get(&key)?.clone();
        lock(&lease.pins).readers += 1;
        drop(state);
        Some(LeasePin {
            ledger: self.clone(),
            lease,
        })
    }

    /// Whether `lease` still owns the name. A failed read may only drop that generation.
    pub(crate) fn is_current(&self, key: &IndexKey, lease: &Arc<Lease>) -> bool {
        lock(&self.state)
            .leases
            .get(key)
            .is_some_and(|current| Arc::ptr_eq(current, lease))
    }

    pub(crate) fn usage(&self, capacity_bytes: u64) -> LocalFileUsage {
        let state = lock(&self.state);
        LocalFileUsage {
            capacity_bytes,
            occupied_bytes: state.occupied_bytes,
            files: state.leases.len() as u64,
            writers: state.writers.len(),
        }
    }

    fn release(&self, lease: &Lease) {
        {
            let mut state = lock(&self.state);
            state.occupied_bytes = state.occupied_bytes.saturating_sub(lease.size);
        }
        self.notify(|events| events.released(lease.key, lease.size));
    }

    fn notify(&self, event: impl FnOnce(&dyn LocalFileEvents)) {
        if let Some(events) = &self.events {
            event(events.as_ref());
        }
    }
}

impl Debug for LocalLedger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = lock(&self.state);
        f.debug_struct("LocalLedger")
            .field("occupied_bytes", &state.occupied_bytes)
            .field("leases", &state.leases.len())
            .field("writers", &state.writers.len())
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
    pub(crate) fn lease(&self) -> &Arc<Lease> {
        &self.lease
    }

    pub(crate) fn size(&self) -> u64 {
        self.lease.size
    }
}

impl Drop for LeasePin {
    fn drop(&mut self) {
        if self.lease.unpin() {
            self.ledger.release(&self.lease);
        }
    }
}

/// Locks a mutex without propagating a panic of another holder.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Errors of a [`LocalFileCache`].
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum LocalFileError {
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
        source: io::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Local file cache task failed"))]
    Join {
        #[snafu(source)]
        source: tokio::task::JoinError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("Failed to open the local object store"))]
    Store {
        #[snafu(source)]
        source: EngineError,
        #[snafu(implicit)]
        location: Location,
    },
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use common_test_util::temp_dir::create_temp_dir;
    use store_api::storage::{FileId, RegionId};
    use tokio::time::{Duration, sleep, timeout};

    use super::*;
    use crate::cache::file_cache::FILE_DIR;
    use crate::cache::file_cache::FileType;

    fn key(region: u32, byte: u8) -> IndexKey {
        IndexKey::new(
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

    fn path(dir: &Path, key: IndexKey) -> PathBuf {
        dir.join(FILE_DIR).join(key.to_string())
    }

    async fn write_file(
        cache: &LocalFileCache,
        key: IndexKey,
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

        // The file holds the object bytes only: no trailer, no header of this cache.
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
        // Staging leftovers and foreign names are not indexed.
        let staging = dir.path().join(ATOMIC_WRITE_DIR);
        std::fs::create_dir_all(&staging).unwrap();
        std::fs::write(staging.join("abandoned.tmp"), b"partial").unwrap();
        let foreign = dir.path().join(FILE_DIR).join("not-a-cache-name");
        std::fs::write(&foreign, b"ignored").unwrap();

        let cache = open_cache(dir.path(), 1024 * 1024).await;

        assert_eq!(cache.usage().files, 3);
        assert_eq!(cache.usage().occupied_bytes, 12);
        assert_eq!(std::fs::read_dir(&staging).unwrap().count(), 0);
        assert!(foreign.exists());
        let mut reader = cache.open(second).await.unwrap().unwrap();
        assert_eq!(reader.read_range(0..3).await.unwrap().as_ref(), b"two");
        assert_eq!(cache.open(external).await.unwrap().unwrap().size(), 6);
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
        assert_eq!(cache.usage().files, 2);
        assert_eq!(cache.usage().occupied_bytes, 1200);
        assert!(cache.open(first).await.unwrap().is_none());
        assert_eq!(pinned.read_range(0..2).await.unwrap().as_ref(), &[1, 1]);

        // The name is free before the reader closes and the new file is a separate generation.
        write_file(&cache, first, &[9; 200]).await.unwrap();
        assert_eq!(pinned.read_range(0..2).await.unwrap().as_ref(), &[1, 1]);

        drop(pinned);
        wait_until(|| cache.usage().occupied_bytes == 1000).await;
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
        drop(writer);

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

        let puffin = IndexKey::new(
            RegionId::new(1, 0),
            FileId::from_bytes([7; 16]),
            FileType::Puffin(0),
        );
        assert!(matches!(
            cache.writer(puffin, None).await,
            Err(LocalFileError::UnsupportedType { .. })
        ));

        // Every rejected writer released its name and its staging file.
        assert_eq!(cache.usage().writers, 0);
        assert_eq!(cache.usage().occupied_bytes, 4);
        wait_until(|| {
            std::fs::read_dir(dir.path().join(ATOMIC_WRITE_DIR))
                .map(|entries| entries.count() == 0)
                .unwrap_or(true)
        })
        .await;
        assert!(cache.open(mismatched).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn expires_an_idle_file_and_releases_its_bytes() {
        let dir = create_temp_dir("local-file-cache-ttl");
        let cache = LocalFileCache::new(
            dir.path(),
            LocalFileCacheOptions {
                capacity: ReadableSize(1024 * 1024),
                ttl: Some(Duration::from_millis(100)),
                events: None,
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

    impl LocalFileEvents for Recorder {
        fn occupied(&self, key: IndexKey, size: u64) {
            self.record(format!("occupied {} {size}", key.file_id));
        }

        fn released(&self, key: IndexKey, size: u64) {
            self.record(format!("released {} {size}", key.file_id));
        }
    }

    #[tokio::test]
    async fn reports_every_charge_and_release_to_the_observer() {
        let dir = create_temp_dir("local-file-cache-events");
        let recorder = Arc::new(Recorder::default());
        let cache = LocalFileCache::new(
            dir.path(),
            LocalFileCacheOptions {
                capacity: ReadableSize(1000),
                ttl: None,
                events: Some(recorder.clone()),
            },
        )
        .await
        .unwrap();
        let first = key(1, 1);
        let mut pinned = cache.writer(first, None).await.unwrap();
        pinned.write(Bytes::from(vec![1; 400])).await.unwrap();
        pinned.commit(400).await.unwrap();
        let mut reader = cache.open(first).await.unwrap().unwrap();
        write_file(&cache, key(1, 2), &[2; 400]).await.unwrap();
        write_file(&cache, key(1, 3), &[3; 400]).await.unwrap();

        let events = recorder.events.lock().unwrap().clone();
        assert_eq!(events.len(), 3, "{events:?}");
        assert!(events[0].starts_with("occupied"));
        assert!(events.iter().all(|event| !event.starts_with("released")));

        // The evicted generation is released only after its reader closes.
        assert_eq!(reader.read_range(0..1).await.unwrap().as_ref(), &[1]);
        drop(reader);
        wait_until(|| recorder.events.lock().unwrap().len() == 4).await;
        let events = recorder.events.lock().unwrap().clone();
        assert_eq!(events[3], format!("released {} 400", first.file_id));
    }
}
