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

//! File-log retention based on the total size of managed log files.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use common_base::readable_size::ReadableSize;
use parking_lot::{Mutex, MutexGuard};
use snafu::ResultExt;
use tracing_appender::rolling::{RollingFileAppender, Rotation};

use crate::logging::{FileAppenderSnafu, InitLoggingError, LoggingOptions};

/// A managed file-log kind.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum LogFileKind {
    Default,
    Error,
    SlowQuery,
}

impl LogFileKind {
    fn index(self) -> usize {
        match self {
            Self::Default => 0,
            Self::Error => 1,
            Self::SlowQuery => 2,
        }
    }

    fn prefix(self) -> &'static str {
        match self {
            Self::Default => "greptimedb",
            Self::Error => "greptimedb-err",
            Self::SlowQuery => "greptimedb-slow-queries",
        }
    }

    fn current_link_name(self) -> &'static str {
        match self {
            Self::Default => ".greptimedb.current",
            Self::Error => ".greptimedb-err.current",
            Self::SlowQuery => ".greptimedb-slow-queries.current",
        }
    }

    fn kind_from_file_name(name: &str) -> Option<Self> {
        [Self::SlowQuery, Self::Error, Self::Default]
            .into_iter()
            .find_map(|kind| {
                name.strip_prefix(kind.prefix())
                    .and_then(|suffix| suffix.strip_prefix('.'))
                    .filter(|suffix| Self::is_hourly_suffix(suffix))
                    .map(|_| kind)
            })
    }

    fn is_hourly_suffix(suffix: &str) -> bool {
        suffix.len() == 13
            && suffix.bytes().enumerate().all(|(index, byte)| {
                matches!(index, 4 | 7 | 10) && byte == b'-'
                    || !matches!(index, 4 | 7 | 10) && byte.is_ascii_digit()
            })
    }
}

#[derive(Clone, Debug)]
struct LogFile {
    kind: LogFileKind,
    path: PathBuf,
    last_modified: SystemTime,
    size: u64,
}

#[derive(Default)]
struct FileIndex {
    active: HashMap<LogFileKind, LogFile>,
    closed: BTreeMap<(SystemTime, PathBuf), LogFile>,
    closed_counts: [usize; 3],
    total_size: u64,
}

impl FileIndex {
    fn track(&mut self, kind: LogFileKind, path: PathBuf, size: u64, last_modified: SystemTime) {
        if let Some(active) = self.active.get_mut(&kind)
            && active.path == path
        {
            active.size = active.size.saturating_add(size);
            active.last_modified = last_modified;
            self.total_size = self.total_size.saturating_add(size);
            return;
        }

        // A scan can see the new file before it observes the updated current link.
        let previous_size = self.take_closed(&path).map_or(0, |file| file.size);
        self.set_active(LogFile {
            kind,
            path,
            last_modified,
            size: previous_size.saturating_add(size),
        });
    }

    fn take_closed(&mut self, path: &Path) -> Option<LogFile> {
        let key = self.closed.keys().find(|(_, p)| p == path)?.clone();
        self.remove(&key)
    }

    fn replace_active(&mut self, file: LogFile) {
        self.take_closed(&file.path);
        self.set_active(file);
    }

    fn set_active(&mut self, file: LogFile) {
        let kind = file.kind;
        self.total_size = self.total_size.saturating_add(file.size);
        if let Some(previous) = self.active.insert(kind, file) {
            self.total_size = self.total_size.saturating_sub(previous.size);
            if previous.path != self.active[&kind].path {
                self.insert_closed(previous);
            }
        }
    }

    fn insert_closed(&mut self, file: LogFile) {
        self.insert_closed_at((file.last_modified, file.path.clone()), file);
    }

    fn insert_closed_at(&mut self, key: (SystemTime, PathBuf), file: LogFile) {
        let kind = file.kind;
        self.total_size = self.total_size.saturating_add(file.size);
        if let Some(replaced) = self.closed.insert(key, file) {
            self.total_size = self.total_size.saturating_sub(replaced.size);
            self.closed_counts[replaced.kind.index()] -= 1;
        }
        self.closed_counts[kind.index()] += 1;
    }

    fn count(&self, kind: LogFileKind) -> usize {
        usize::from(self.active.contains_key(&kind)) + self.closed_counts[kind.index()]
    }

    fn remove(&mut self, key: &(SystemTime, PathBuf)) -> Option<LogFile> {
        let file = self.closed.remove(key)?;
        self.total_size = self.total_size.saturating_sub(file.size);
        self.closed_counts[file.kind.index()] -= 1;
        Some(file)
    }
}

/// Only one scan or deletion runs at a time. Writers can still update the index.
#[derive(Default)]
enum Maintenance {
    #[default]
    Idle,
    Scanning {
        changes: Vec<LogFile>,
    },
    /// A writer could not resolve its active file. The pending snapshot is stale.
    ScanFailed,
    Deleting,
}

#[derive(Default)]
struct RetentionState {
    kinds: HashSet<LogFileKind>,
    files: FileIndex,
    initialized: bool,
    maintenance: Maintenance,
    published_scan_id: u64,
    writing: [usize; 3],
    cleanup_error_reported: bool,
}

impl RetentionState {
    fn begin_write(&mut self, kind: LogFileKind) {
        let slot = &mut self.writing[kind.index()];
        *slot = slot.saturating_add(1);
    }

    fn end_write(&mut self, kind: LogFileKind) {
        let slot = &mut self.writing[kind.index()];
        *slot = slot.saturating_sub(1);
    }

    fn is_writing(&self, kind: LogFileKind) -> bool {
        self.writing[kind.index()] > 0
    }

    fn invalidate(&mut self) {
        self.initialized = false;
        if matches!(self.maintenance, Maintenance::Scanning { .. }) {
            self.maintenance = Maintenance::ScanFailed;
        }
    }
}

/// Reserves a [`LogFileKind`] across `inner.write()` so concurrent pruning cannot
/// unlink a newly rotated file before its post-write metadata is recorded.
struct WriteGuard<'a> {
    retention: &'a DirectoryRetention,
    kind: LogFileKind,
    baseline_scan: Option<u64>,
    active: bool,
}

impl WriteGuard<'_> {
    fn finish(mut self, written: u64) {
        self.active = false;
        self.retention
            .finish_write(self.kind, written, self.baseline_scan);
    }
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            let mut state = self.retention.state.lock();
            state.end_write(self.kind);
            if matches!(state.maintenance, Maintenance::Scanning { .. })
                || self.baseline_scan != state.initialized.then_some(state.published_scan_id)
            {
                state.invalidate();
            }
        }
    }
}

/// Retains managed file logs within configured directory-size and file-count limits.
#[derive(Clone)]
pub(crate) struct DirectoryRetention {
    directory: Arc<PathBuf>,
    max_size: u64,
    max_log_files: usize,
    state: Arc<Mutex<RetentionState>>,
    #[cfg(all(test, unix))]
    io_paused: Option<std::sync::mpsc::Sender<std::sync::mpsc::Sender<()>>>,
}

impl DirectoryRetention {
    /// Returns a retention manager when the configured limit is enabled.
    pub(crate) fn new(
        directory: impl Into<PathBuf>,
        max_size: ReadableSize,
        max_log_files: usize,
    ) -> Option<Self> {
        (max_size.as_bytes() > 0).then(|| Self {
            directory: Arc::new(directory.into()),
            max_size: max_size.as_bytes(),
            max_log_files,
            state: Arc::new(Mutex::new(RetentionState::default())),
            #[cfg(all(test, unix))]
            io_paused: None,
        })
    }

    /// Loads the initial file state after all enabled file-log kinds are registered.
    pub(crate) fn initialize(&self) {
        let mut state = self.state.lock();
        if !self.ensure_initialized(&mut state) {
            return;
        }

        self.prune_files(&mut state);
        self.prune_size(&mut state, 0);
    }

    fn register(&self, kind: LogFileKind) {
        let mut state = self.state.lock();
        debug_assert!(!state.initialized);
        state.kinds.insert(kind);
    }

    fn begin_write(&self, kind: LogFileKind, incoming_size: u64) -> WriteGuard<'_> {
        let mut state = self.state.lock();
        if self.ensure_initialized(&mut state) {
            self.prune_size(&mut state, incoming_size);
        }
        state.begin_write(kind);
        let baseline_scan = state.initialized.then_some(state.published_scan_id);
        WriteGuard {
            retention: self,
            kind,
            baseline_scan,
            active: true,
        }
    }

    #[cfg(test)]
    fn reclaim(&self, incoming_size: u64) {
        let mut state = self.state.lock();
        if !self.ensure_initialized(&mut state) {
            return;
        }

        self.prune_size(&mut state, incoming_size);
    }

    #[cfg(test)]
    fn track(&self, kind: LogFileKind, written: u64) {
        let baseline_scan = {
            let mut state = self.state.lock();
            state.begin_write(kind);
            state.initialized.then_some(state.published_scan_id)
        };
        self.finish_write(kind, written, baseline_scan);
    }

    fn finish_write(&self, kind: LogFileKind, written: u64, baseline_scan: Option<u64>) {
        let latest_file = self.current(kind);
        let last_modified = SystemTime::now();
        let mut state = self.state.lock();
        let Ok(path) = latest_file else {
            state.end_write(kind);
            self.report_error(&mut state, "resolving the latest log file");
            if matches!(state.maintenance, Maintenance::Idle) {
                self.reconcile(&mut state);
            } else {
                state.invalidate();
            }
            return;
        };

        if state.initialized && baseline_scan == Some(state.published_scan_id) {
            state.files.track(kind, path, written, last_modified);
        } else if state.initialized || matches!(state.maintenance, Maintenance::Scanning { .. }) {
            self.sync_active(&mut state, kind, path, written, last_modified);
        }
        state.end_write(kind);
        if self.ensure_initialized(&mut state) {
            self.prune_files(&mut state);
            self.prune_size(&mut state, 0);
        }
    }

    /// A concurrent scan may already include this write. Read the absolute size
    /// once per path, then accumulate later writes from the same appender.
    fn sync_active(
        &self,
        state: &mut MutexGuard<'_, RetentionState>,
        kind: LogFileKind,
        path: PathBuf,
        written: u64,
        last_modified: SystemTime,
    ) {
        if let Maintenance::Scanning { changes } = &mut state.maintenance
            && let Some(file) = changes.iter_mut().rev().find(|file| file.kind == kind)
            && file.path == path
        {
            file.size = file.size.saturating_add(written);
            file.last_modified = last_modified;
            return;
        }

        // The write reservation protects this path even if the scan publishes
        // it as closed while the mutex is released.
        let metadata = MutexGuard::unlocked(state, || {
            let metadata = fs::symlink_metadata(&path);
            #[cfg(all(test, unix))]
            self.pause_io();
            metadata
        });
        let size = match metadata {
            Ok(metadata) if metadata.is_file() => metadata.len(),
            _ => {
                self.report_error(state, "reading the current log file");
                state.invalidate();
                return;
            }
        };
        let mut file = LogFile {
            kind,
            path,
            last_modified,
            size,
        };
        if let Maintenance::Scanning { changes } = &mut state.maintenance {
            changes.push(file);
        } else if state.initialized {
            // The published index may already contain a later append.
            if let Some(active) = state.files.active.get(&kind)
                && active.path == file.path
            {
                file.size = file.size.max(active.size);
                file.last_modified = file.last_modified.max(active.last_modified);
            }
            state.files.replace_active(file);
        }
    }

    fn scan(&self, kinds: &HashSet<LogFileKind>) -> io::Result<FileIndex> {
        let active_paths = kinds
            .iter()
            .map(|kind| self.current(*kind).map(|path| (*kind, path)))
            .collect::<io::Result<HashMap<_, _>>>()?;
        #[cfg(all(test, unix))]
        self.pause_io();
        let mut files = FileIndex::default();

        for entry in fs::read_dir(self.directory.as_ref())? {
            let entry = entry?;
            let file_name = entry.file_name();
            let Some(file_name) = file_name.to_str() else {
                continue;
            };
            let Some(kind) = LogFileKind::kind_from_file_name(file_name) else {
                continue;
            };

            let path = entry.path();
            let metadata = fs::symlink_metadata(&path)?;
            if !metadata.is_file() {
                continue;
            }

            let file = LogFile {
                kind,
                path: path.clone(),
                last_modified: metadata.modified()?,
                size: metadata.len(),
            };
            if active_paths.get(&kind) == Some(&path) {
                files.set_active(file);
            } else {
                files.insert_closed(file);
            }
        }

        if files.active.len() != active_paths.len() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "latest log symlink target does not exist",
            ));
        }

        Ok(files)
    }

    #[cfg(all(test, unix))]
    fn pause_io(&self) {
        if let Some(paused) = &self.io_paused {
            let (release, resume) = std::sync::mpsc::channel();
            if paused.send(release).is_ok() {
                let _ = resume.recv();
            }
        }
    }

    /// Rebuilds the index without holding the state lock during filesystem I/O.
    fn reconcile(&self, state: &mut MutexGuard<'_, RetentionState>) -> bool {
        if !matches!(state.maintenance, Maintenance::Idle) {
            return false;
        }
        state.initialized = false;
        state.maintenance = Maintenance::Scanning {
            changes: Vec::new(),
        };
        let kinds = state.kinds.clone();
        let snapshot = MutexGuard::unlocked(state, || self.scan(&kinds));
        let mut files = match snapshot {
            Ok(files) => files,
            Err(_) => {
                state.maintenance = Maintenance::Idle;
                self.report_error(state, "loading log directory");
                return false;
            }
        };

        let Maintenance::Scanning { changes } = std::mem::take(&mut state.maintenance) else {
            return false;
        };
        for file in changes {
            files.replace_active(file);
        }
        state.files = files;
        state.initialized = true;
        state.published_scan_id = state.published_scan_id.wrapping_add(1);
        state.cleanup_error_reported = false;
        true
    }

    fn ensure_initialized(&self, state: &mut MutexGuard<'_, RetentionState>) -> bool {
        state.initialized || self.reconcile(state)
    }

    fn current(&self, kind: LogFileKind) -> io::Result<PathBuf> {
        let symlink = self.directory.join(kind.current_link_name());
        let target = fs::read_link(&symlink)?;
        let Some(file_name) = target.file_name().and_then(|name| name.to_str()) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid latest log symlink {}", symlink.display()),
            ));
        };
        let Some(candidate) = LogFileKind::kind_from_file_name(file_name) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid latest log symlink {}", symlink.display()),
            ));
        };
        if candidate != kind {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid latest log symlink {}", symlink.display()),
            ));
        }

        Ok(self.directory.join(file_name))
    }

    fn prune_files(&self, state: &mut MutexGuard<'_, RetentionState>) {
        if self.max_log_files == 0
            || !state.initialized
            || !matches!(state.maintenance, Maintenance::Idle)
        {
            return;
        }

        for kind in [
            LogFileKind::Default,
            LogFileKind::Error,
            LogFileKind::SlowQuery,
        ] {
            if !state.kinds.contains(&kind) {
                continue;
            }
            while state.initialized
                && matches!(state.maintenance, Maintenance::Idle)
                && !state.is_writing(kind)
                && state.files.count(kind) > self.max_log_files
            {
                let Some(key) = state
                    .files
                    .closed
                    .iter()
                    .find(|(_, file)| file.kind == kind)
                    .map(|(key, _)| key.clone())
                else {
                    break;
                };

                if !self.delete(state, key) {
                    return;
                }
            }
        }
    }

    fn prune_size(&self, state: &mut MutexGuard<'_, RetentionState>, incoming_size: u64) {
        while state.initialized
            && matches!(state.maintenance, Maintenance::Idle)
            && state.files.total_size.saturating_add(incoming_size) > self.max_size
        {
            let Some(key) = state
                .files
                .closed
                .iter()
                .find(|(_, file)| !state.is_writing(file.kind))
                .map(|(key, _)| key.clone())
            else {
                if state.files.closed.is_empty() {
                    // The limit is intentionally soft: active files and a single
                    // oversized log record are never removed or truncated.
                    self.report_error(
                        state,
                        "log directory exceeds the configured limit but only active files remain",
                    );
                }
                return;
            };

            if !self.delete(state, key) {
                return;
            }
        }
    }

    fn delete(
        &self,
        state: &mut MutexGuard<'_, RetentionState>,
        key: (SystemTime, PathBuf),
    ) -> bool {
        let Some(file) = state.files.remove(&key) else {
            return false;
        };
        state.maintenance = Maintenance::Deleting;
        let result = MutexGuard::unlocked(state, || {
            #[cfg(all(test, unix))]
            self.pause_io();
            fs::remove_file(&file.path)
        });
        state.maintenance = Maintenance::Idle;
        match result {
            Ok(()) => {
                state.cleanup_error_reported = false;
                true
            }
            Err(error) => {
                self.report_error(state, &format!("removing {}: {error}", file.path.display()));
                if error.kind() == io::ErrorKind::NotFound {
                    self.reconcile(state);
                } else if !state
                    .files
                    .active
                    .values()
                    .any(|active| active.path == file.path)
                {
                    state.files.insert_closed_at(key, file);
                }
                false
            }
        }
    }

    #[allow(clippy::print_stderr)]
    fn report_error(&self, state: &mut RetentionState, message: &str) {
        if !state.cleanup_error_reported {
            // Do not use tracing here: this writer is itself on the tracing path.
            eprintln!(
                "Failed to retain log directory {}: {message}",
                self.directory.display()
            );
            state.cleanup_error_reported = true;
        }
    }
}

/// A [`RollingFileAppender`] with shared directory-size retention.
pub(crate) struct RetentionAppender {
    inner: RollingFileAppender,
    retention: DirectoryRetention,
    kind: LogFileKind,
}

impl RetentionAppender {
    fn new(inner: RollingFileAppender, retention: DirectoryRetention, kind: LogFileKind) -> Self {
        Self {
            inner,
            retention,
            kind,
        }
    }
}

impl Write for RetentionAppender {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let write = self.retention.begin_write(self.kind, buf.len() as u64);
        let written = self.inner.write(buf)?;
        write.finish(written as u64);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// Builds the existing hourly appender, optionally wrapped with retention.
pub(crate) fn build_file_appender(
    opts: &LoggingOptions,
    kind: LogFileKind,
    retention: Option<&DirectoryRetention>,
) -> Result<Box<dyn Write + Send>, InitLoggingError> {
    // Directory retention owns size and count pruning so its index remains authoritative.
    let upstream_max_log_files = if retention.is_some() {
        0
    } else {
        opts.max_log_files
    };
    let mut builder = RollingFileAppender::builder()
        .rotation(Rotation::HOURLY)
        .filename_prefix(kind.prefix())
        .max_log_files(upstream_max_log_files);
    if retention.is_some() {
        builder = builder.latest_symlink(kind.current_link_name());
    }

    // FIXME(tokio-rs/tracing#3612): tracing-appender lists the directory to prune old logs
    // before creating it, so a missing directory prints a misleading error. If this fails,
    // `build` reports it.
    let _ = fs::create_dir_all(&opts.dir);
    let appender = builder.build(&opts.dir).with_context(|_| FileAppenderSnafu {
        directory: opts.dir.clone(),
        hint: if retention.is_some() {
            " logging.max_log_dir_size requires creating symbolic links in this directory. Check directory permissions and conflicting paths; on Windows, enable Developer Mode or set logging.max_log_dir_size = \"0B\" to disable size-based retention."
        } else {
            ""
        },
    })?;

    if let Some(retention) = retention {
        retention.register(kind);
        Ok(Box::new(RetentionAppender::new(
            appender,
            retention.clone(),
            kind,
        )))
    } else {
        Ok(Box::new(appender))
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::fs;
    use std::fs::File;
    use std::io::Write;
    #[cfg(unix)]
    use std::os::unix::fs::symlink;
    use std::path::{Path, PathBuf};
    use std::time::SystemTime;

    use common_base::readable_size::ReadableSize;
    use tempfile::TempDir;

    use super::FileIndex;
    #[cfg(unix)]
    use crate::logging::LoggingOptions;
    #[cfg(unix)]
    use crate::logging::file_retention::build_file_appender;
    use crate::logging::file_retention::{DirectoryRetention, LogFileKind};

    fn write_file(path: &Path, contents: &[u8]) {
        let mut file = File::create(path).unwrap();
        file.write_all(contents).unwrap();
    }

    #[cfg(unix)]
    fn register_default_kind(retention: &DirectoryRetention, directory: &Path, active: &Path) {
        retention.register(LogFileKind::Default);
        symlink(active, directory.join(".greptimedb.current")).unwrap();
    }

    #[cfg(unix)]
    fn while_io_paused(
        retention: &DirectoryRetention,
        maintain: impl FnOnce(DirectoryRetention) + Send,
        write: impl FnOnce() + Send,
    ) {
        use std::sync::mpsc;
        use std::thread;
        use std::time::Duration;

        thread::scope(|scope| {
            let timeout = Duration::from_secs(5);
            let (paused, waiting) = mpsc::channel();
            let mut worker = retention.clone();
            worker.io_paused = Some(paused);
            scope.spawn(move || maintain(worker));
            let release = waiting.recv_timeout(timeout).unwrap();
            drop(waiting);

            let (done, tracked) = mpsc::channel();
            scope.spawn(move || {
                write();
                let _ = done.send(());
            });
            let result = tracked.recv_timeout(timeout);
            drop(release);
            result.expect("track blocked during retention I/O");
        });
    }

    #[cfg(unix)]
    #[test]
    fn test_track_does_not_wait_for_scan() {
        let directory = TempDir::new().unwrap();
        let active = directory.path().join("greptimedb.2026-01-01-00");
        write_file(&active, b"old");
        let retention = DirectoryRetention::new(directory.path(), ReadableSize::mb(1), 0).unwrap();
        register_default_kind(&retention, directory.path(), &active);

        while_io_paused(
            &retention,
            |r| r.initialize(),
            || {
                let mut file = File::options().append(true).open(&active).unwrap();
                for _ in 0..2 {
                    file.write_all(b"+").unwrap();
                    retention.track(LogFileKind::Default, 1);
                }
            },
        );
        let state = retention.state.lock();
        assert_eq!(state.files.active[&LogFileKind::Default].size, 5);
        assert_eq!(state.files.total_size, 5);
    }

    #[cfg(unix)]
    #[test]
    fn test_failed_track_discards_stale_scan() {
        let directory = TempDir::new().unwrap();
        let active = directory.path().join("greptimedb.2026-01-01-00");
        write_file(&active, b"old");
        let retention = DirectoryRetention::new(directory.path(), ReadableSize::mb(1), 0).unwrap();
        register_default_kind(&retention, directory.path(), &active);
        while_io_paused(
            &retention,
            |r| r.initialize(),
            || {
                fs::remove_file(&active).unwrap();
                retention.track(LogFileKind::Default, 1);
            },
        );
        assert!(!retention.state.lock().initialized);
        write_file(&active, b"new");
        retention.reclaim(0);
        assert_eq!(retention.state.lock().files.total_size, 3);
    }

    #[cfg(unix)]
    #[test]
    fn test_rotation_during_scan_protects_new_active_file() {
        let directory = TempDir::new().unwrap();
        let old = directory.path().join("greptimedb.2026-01-01-00");
        let new = directory.path().join("greptimedb.2026-01-01-01");
        write_file(&old, b"old");
        write_file(&new, b"");
        let retention = DirectoryRetention::new(directory.path(), ReadableSize::mb(1), 1).unwrap();
        register_default_kind(&retention, directory.path(), &old);
        while_io_paused(
            &retention,
            |r| r.initialize(),
            || {
                let link = directory.path().join(".greptimedb.current");
                fs::remove_file(&link).unwrap();
                symlink(&new, link).unwrap();
                write_file(&new, b"new");
                retention.track(LogFileKind::Default, 3);
            },
        );
        assert!(!old.exists());
        assert!(new.exists());
        let state = retention.state.lock();
        assert_eq!(state.files.total_size, 3);
        assert_eq!(state.files.active[&LogFileKind::Default].path, new);
        assert!(state.files.closed.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn test_track_does_not_wait_for_delete() {
        let directory = TempDir::new().unwrap();
        let old = directory.path().join("greptimedb.2026-01-01-00");
        let active = directory.path().join("greptimedb.2026-01-01-01");
        write_file(&old, b"old");
        write_file(&active, b"new");
        let retention = DirectoryRetention::new(directory.path(), ReadableSize(6), 0).unwrap();
        register_default_kind(&retention, directory.path(), &active);
        retention.initialize();
        while_io_paused(
            &retention,
            |r| r.reclaim(1),
            || {
                retention.reclaim(1);
                File::options()
                    .append(true)
                    .open(&active)
                    .unwrap()
                    .write_all(b"+")
                    .unwrap();
                retention.track(LogFileKind::Default, 1);
                assert!(old.exists());
            },
        );
        assert!(!old.exists());
        assert_eq!(retention.state.lock().files.total_size, 4);
    }

    #[cfg(unix)]
    #[test]
    fn test_failed_delete_restores_closed_file() {
        let directory = TempDir::new().unwrap();
        let old = directory.path().join("greptimedb.2026-01-01-00");
        write_file(&old, b"old");
        let retention = DirectoryRetention::new(directory.path(), ReadableSize(3), 0).unwrap();
        retention.initialize();
        // A directory makes remove_file fail even when the test runs as root.
        fs::remove_file(&old).unwrap();
        fs::create_dir(&old).unwrap();
        retention.reclaim(1);
        let state = retention.state.lock();
        assert_eq!(state.files.total_size, 3);
        assert_eq!(state.files.closed.len(), 1);
        assert_eq!(state.files.count(LogFileKind::Default), 1);
    }

    #[cfg(unix)]
    #[test]
    fn test_uncalibrated_refresh_does_not_clobber_scanned_size() {
        use std::sync::mpsc;
        use std::thread;
        use std::time::Duration;

        let directory = TempDir::new().unwrap();
        let active = directory.path().join("greptimedb.2026-01-01-00");
        write_file(&active, &[b'a'; 100]);
        let retention = DirectoryRetention::new(directory.path(), ReadableSize::mb(1), 0).unwrap();
        register_default_kind(&retention, directory.path(), &active);

        let (mid_snapshot, scan_ok, track_ok) = thread::scope(|scope| {
            let timeout = Duration::from_secs(5);
            let (scan_paused, scan_waiting) = mpsc::channel();
            let (scan_done_tx, scan_done_rx) = mpsc::channel();
            let mut scanner = retention.clone();
            scanner.io_paused = Some(scan_paused);
            scope.spawn(move || {
                scanner.initialize();
                let _ = scan_done_tx.send(());
            });
            let release_scan = scan_waiting.recv_timeout(timeout).unwrap();

            let mut file = File::options().append(true).open(&active).unwrap();
            file.write_all(b"123").unwrap();

            let (refresh_paused, refresh_waiting) = mpsc::channel();
            let (track_done_tx, track_done_rx) = mpsc::channel();
            let mut writer = retention.clone();
            writer.io_paused = Some(refresh_paused);
            scope.spawn(move || {
                writer.track(LogFileKind::Default, 3);
                let _ = track_done_tx.send(());
            });
            let release_refresh = refresh_waiting.recv_timeout(timeout).unwrap();

            drop(release_scan);
            let scan_ok = scan_done_rx.recv_timeout(timeout).is_ok();
            let mid_snapshot = {
                let state = retention.state.lock();
                (
                    state.initialized,
                    state
                        .files
                        .active
                        .get(&LogFileKind::Default)
                        .map(|f| f.size),
                    state.files.total_size,
                )
            };

            file.write_all(b"45").unwrap();
            retention.track(LogFileKind::Default, 2);

            drop(release_refresh);
            let track_ok = track_done_rx.recv_timeout(timeout).is_ok();
            (mid_snapshot, scan_ok, track_ok)
        });

        assert!(scan_ok, "initialize timed out");
        assert!(track_ok, "track timed out");
        assert_eq!(mid_snapshot, (true, Some(103), 103));
        let state = retention.state.lock();
        assert_eq!(state.files.active[&LogFileKind::Default].size, 105);
        assert_eq!(state.files.total_size, 105);
        assert_eq!(state.files.count(LogFileKind::Default), 1);
    }

    #[cfg(unix)]
    #[test]
    fn test_failed_count_prune_still_prunes_size_and_reclaim_skips_count() {
        use std::time::Duration;

        let directory = TempDir::new().unwrap();
        let oldest_default = directory.path().join("greptimedb.2026-01-01-00");
        let active_default = directory.path().join("greptimedb.2026-01-01-01");
        let stuck_error = directory.path().join("greptimedb-err.2026-01-01-00");
        let active_error = directory.path().join("greptimedb-err.2026-01-01-01");
        let rotated_error = directory.path().join("greptimedb-err.2026-01-01-02");

        write_file(&oldest_default, b"12345678");
        write_file(&active_default, b"12");
        write_file(&stuck_error, b"12");
        write_file(&active_error, b"12");

        for (index, path) in [
            &oldest_default,
            &stuck_error,
            &active_default,
            &active_error,
        ]
        .into_iter()
        .enumerate()
        {
            File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(index as u64 + 1))
                .unwrap();
        }

        let retention = DirectoryRetention::new(directory.path(), ReadableSize(15), 2).unwrap();
        register_default_kind(&retention, directory.path(), &active_default);
        retention.register(LogFileKind::Error);
        symlink(
            &active_error,
            directory.path().join(".greptimedb-err.current"),
        )
        .unwrap();
        retention.initialize();

        fs::remove_file(&stuck_error).unwrap();
        fs::create_dir(&stuck_error).unwrap();

        write_file(&rotated_error, b"12");
        let err_link = directory.path().join(".greptimedb-err.current");
        fs::remove_file(&err_link).unwrap();
        symlink(&rotated_error, &err_link).unwrap();

        // `prune_files` fails on `stuck_error`, restores its count, and still
        // lets `prune_size` reclaim `oldest_default`.
        retention.track(LogFileKind::Error, 2);
        assert!(!oldest_default.exists());
        {
            let mut state = retention.state.lock();
            assert_eq!(state.files.count(LogFileKind::Default), 1);
            assert_eq!(state.files.count(LogFileKind::Error), 3);
            assert_eq!(state.files.total_size, 8);
            state.cleanup_error_reported = false;
        }

        // `reclaim` only checks size, so an over-count kind does not trigger pruning here.
        retention.reclaim(1);
        let state = retention.state.lock();
        assert!(!state.cleanup_error_reported);
        assert_eq!(state.files.count(LogFileKind::Error), 3);
    }

    #[cfg(unix)]
    #[test]
    fn test_rescan_between_write_and_track_does_not_double_count() {
        use std::sync::mpsc;
        use std::thread;
        use std::time::Duration;

        let directory = TempDir::new().unwrap();
        let missing_default = directory.path().join("greptimedb.2026-01-01-00");
        let kept_default = directory.path().join("greptimedb.2026-01-01-01");
        let active_default = directory.path().join("greptimedb.2026-01-01-02");
        let active_error = directory.path().join("greptimedb-err.2026-01-01-00");

        write_file(&missing_default, b"a");
        write_file(&kept_default, b"bbb");
        write_file(&active_default, b"ccc");
        write_file(&active_error, b"e");

        for (index, path) in [
            &missing_default,
            &kept_default,
            &active_default,
            &active_error,
        ]
        .into_iter()
        .enumerate()
        {
            File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(index as u64 + 1))
                .unwrap();
        }

        let retention = DirectoryRetention::new(directory.path(), ReadableSize(12), 0).unwrap();
        register_default_kind(&retention, directory.path(), &active_default);
        retention.register(LogFileKind::Error);
        symlink(
            &active_error,
            directory.path().join(".greptimedb-err.current"),
        )
        .unwrap();
        retention.initialize();
        fs::remove_file(&missing_default).unwrap();

        let scanner_ok = thread::scope(|scope| {
            let timeout = Duration::from_secs(5);
            let (paused_tx, paused_rx) = mpsc::channel();
            let (done_tx, done_rx) = mpsc::channel();
            let mut scanner = retention.clone();
            scanner.io_paused = Some(paused_tx);
            scope.spawn(move || {
                scanner.reclaim(5);
                let _ = done_tx.send(());
            });

            // `scanner` is paused right before `remove_file(&missing_default)`.
            let release_delete = paused_rx.recv_timeout(timeout).unwrap();

            // `Error` writes 4 bytes on disk (1 -> 5 bytes; total 11 of 12 bytes)
            // and pauses before `finish()`.
            let error_write = retention.begin_write(LogFileKind::Error, 4);
            File::options()
                .append(true)
                .open(&active_error)
                .unwrap()
                .write_all(b"1234")
                .unwrap();

            // Let `NotFound` trigger and finish `reconcile()` before `Error` finishes tracking.
            drop(release_delete);
            let release_scan = paused_rx.recv_timeout(timeout).unwrap();
            drop(release_scan);
            let scanner_ok = done_rx.recv_timeout(timeout).is_ok();

            error_write.finish(4);
            scanner_ok
        });

        assert!(scanner_ok, "scanner timed out");
        assert!(kept_default.exists());
        let state = retention.state.lock();
        assert_eq!(state.files.active[&LogFileKind::Error].size, 5);
        assert_eq!(state.files.total_size, 11);
    }

    #[cfg(unix)]
    #[test]
    fn test_rotation_between_write_and_track_during_rescan_keeps_active_file() {
        check_rotation_during_rescan(false);
    }

    #[cfg(unix)]
    #[test]
    fn test_rotation_during_rescan_keeps_active_file_until_metadata_is_applied() {
        check_rotation_during_rescan(true);
    }

    #[cfg(unix)]
    fn check_rotation_during_rescan(pause_after_metadata: bool) {
        use std::sync::mpsc;
        use std::thread;
        use std::time::Duration;

        let directory = TempDir::new().unwrap();
        let missing_default = directory.path().join("greptimedb.2026-01-01-00");
        let active_default = directory.path().join("greptimedb.2026-01-01-01");
        let old_error = directory.path().join("greptimedb-err.2026-01-01-00");
        let new_error = directory.path().join("greptimedb-err.2026-01-01-01");

        write_file(&missing_default, b"def");
        write_file(&old_error, b"old");
        let retention = DirectoryRetention::new(directory.path(), ReadableSize(8), 1).unwrap();
        register_default_kind(&retention, directory.path(), &missing_default);
        retention.register(LogFileKind::Error);
        let err_link = directory.path().join(".greptimedb-err.current");
        symlink(&old_error, &err_link).unwrap();
        retention.initialize();

        // Rotate `Default` and remove its previous file externally so pruning hits `NotFound`.
        write_file(&active_default, b"de");
        let default_link = directory.path().join(".greptimedb.current");
        fs::remove_file(&default_link).unwrap();
        symlink(&active_default, &default_link).unwrap();
        fs::remove_file(&missing_default).unwrap();

        let (metadata_tx, metadata_rx) = mpsc::channel();
        let mut writer = retention.clone();
        writer.io_paused = pause_after_metadata.then_some(metadata_tx);
        let (scanner_ok, survived_mid_prune) = thread::scope(|scope| {
            let timeout = Duration::from_secs(5);
            let (paused_tx, paused_rx) = mpsc::channel();
            let (done_tx, done_rx) = mpsc::channel();
            let mut scanner = retention.clone();
            scanner.io_paused = Some(paused_tx);
            scope.spawn(move || {
                scanner.track(LogFileKind::Default, 2);
                let _ = done_tx.send(());
            });

            let release_delete = paused_rx.recv_timeout(timeout).unwrap();
            let error_write = writer.begin_write(LogFileKind::Error, 4);

            // `NotFound` triggers `reconcile()`, which reads `old_error` from `.current`
            // and pauses before `read_dir`.
            drop(release_delete);
            let release_scan = paused_rx.recv_timeout(timeout).unwrap();

            // `Error` rotates during `inner.write()`, before `read_dir` and before `finish()`.
            write_file(&new_error, b"new!");
            File::options()
                .write(true)
                .open(&new_error)
                .unwrap()
                .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(1))
                .unwrap();
            fs::remove_file(&err_link).unwrap();
            symlink(&new_error, &err_link).unwrap();

            // Publish the snapshot with new_error in closed, then try both prune paths.
            let prune = || {
                drop(release_scan);
                let scanner_ok = done_rx.recv_timeout(timeout).is_ok();
                retention.track(LogFileKind::Default, 0);
                (scanner_ok, new_error.exists())
            };
            if pause_after_metadata {
                scope.spawn(move || error_write.finish(4));
                let release = metadata_rx.recv_timeout(timeout).unwrap();
                drop(metadata_rx);
                let result = prune();
                drop(release);
                result
            } else {
                let result = prune();
                error_write.finish(4);
                result
            }
        });

        assert!(scanner_ok, "scanner timed out");
        assert!(survived_mid_prune, "active rotated file was unlinked");
        assert!(new_error.exists());
        assert!(!old_error.exists());
        assert!(fs::read_link(&err_link).unwrap().exists());
        let state = retention.state.lock();
        assert_eq!(state.files.active[&LogFileKind::Error].path, new_error);
        assert_eq!(state.files.active[&LogFileKind::Error].size, 4);
        assert_eq!(state.files.count(LogFileKind::Error), 1);
        assert_eq!(state.files.total_size, 6);
    }

    #[test]
    fn test_disabled_retention() {
        assert!(DirectoryRetention::new("/tmp", ReadableSize::default(), 0).is_none());
    }

    #[test]
    fn test_recognizes_managed_file_name() {
        assert!(LogFileKind::kind_from_file_name("greptimedb.2026-01-01-00").is_some());
        assert!(LogFileKind::kind_from_file_name("greptimedb-err.2026-01-01-00").is_some());
        assert!(
            LogFileKind::kind_from_file_name("greptimedb-slow-queries.2026-01-01-00").is_some()
        );
        assert!(LogFileKind::kind_from_file_name("greptimedb.2026-01-01-00.1").is_none());
    }

    #[test]
    fn test_file_index_ignores_missing_closed_file() {
        let mut files = FileIndex::default();

        files.remove(&(SystemTime::UNIX_EPOCH, PathBuf::from("missing")));

        assert_eq!(files.total_size, 0);
    }

    #[cfg(unix)]
    #[test]
    fn test_file_appender_creates_current_link_before_first_write() {
        let directory = TempDir::new().unwrap();
        let opts = LoggingOptions {
            dir: directory.path().display().to_string(),
            ..Default::default()
        };
        let retention = DirectoryRetention::new(directory.path(), ReadableSize::mb(1), 0).unwrap();

        let _appender = build_file_appender(&opts, LogFileKind::Default, Some(&retention)).unwrap();

        let symlink = directory.path().join(".greptimedb.current");
        assert!(symlink.is_symlink());
        assert!(fs::read_link(symlink).unwrap().exists());
    }

    #[cfg(unix)]
    #[test]
    fn test_file_appender_prunes_closed_files_by_size() {
        let directory = TempDir::new().unwrap();
        let oldest = directory.path().join("greptimedb.2026-01-01-00");
        let old = directory.path().join("greptimedb.2026-01-01-01");
        write_file(&oldest, &vec![b'a'; 2 * 1024]);
        write_file(&old, &vec![b'b'; 2 * 1024]);

        let opts = LoggingOptions {
            dir: directory.path().display().to_string(),
            ..Default::default()
        };
        let retention = DirectoryRetention::new(directory.path(), ReadableSize(1024), 0).unwrap();
        let mut appender =
            build_file_appender(&opts, LogFileKind::Default, Some(&retention)).unwrap();

        retention.initialize();
        appender.write_all(b"current").unwrap();

        assert!(!oldest.exists());
        assert!(!old.exists());
        assert!(
            fs::read_link(directory.path().join(".greptimedb.current"))
                .unwrap()
                .exists()
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_file_appender_prunes_oldest_closed_file_by_size() {
        let directory = TempDir::new().unwrap();
        let oldest = directory.path().join("greptimedb.2026-01-01-00");
        let old = directory.path().join("greptimedb.2026-01-01-01");
        write_file(&oldest, &vec![b'a'; 2 * 1024]);
        write_file(&old, &vec![b'b'; 512]);

        let opts = LoggingOptions {
            dir: directory.path().display().to_string(),
            ..Default::default()
        };
        let retention = DirectoryRetention::new(directory.path(), ReadableSize(1024), 0).unwrap();
        let mut appender =
            build_file_appender(&opts, LogFileKind::Default, Some(&retention)).unwrap();

        retention.initialize();
        appender.write_all(b"current").unwrap();

        assert!(!oldest.exists());
        assert!(old.exists());
    }

    #[cfg(unix)]
    #[test]
    fn test_file_appender_prunes_closed_files_by_count() {
        let directory = TempDir::new().unwrap();
        let oldest = directory.path().join("greptimedb.2026-01-01-00");
        let old = directory.path().join("greptimedb.2026-01-01-01");
        write_file(&oldest, b"oldest");
        write_file(&old, b"old");

        let opts = LoggingOptions {
            dir: directory.path().display().to_string(),
            ..Default::default()
        };
        let retention = DirectoryRetention::new(directory.path(), ReadableSize::gb(1), 2).unwrap();
        let mut appender =
            build_file_appender(&opts, LogFileKind::Default, Some(&retention)).unwrap();

        retention.initialize();
        appender.write_all(b"current").unwrap();

        assert!(!oldest.exists());
        assert!(old.exists());
        assert!(
            fs::read_link(directory.path().join(".greptimedb.current"))
                .unwrap()
                .exists()
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_file_appender_keeps_oversized_active_file() {
        let directory = TempDir::new().unwrap();
        let opts = LoggingOptions {
            dir: directory.path().display().to_string(),
            ..Default::default()
        };
        let retention = DirectoryRetention::new(directory.path(), ReadableSize(1), 0).unwrap();
        let mut appender =
            build_file_appender(&opts, LogFileKind::Default, Some(&retention)).unwrap();

        retention.initialize();
        appender.write_all(b"current").unwrap();

        let active = fs::metadata(directory.path().join(".greptimedb.current")).unwrap();
        assert!(active.len() > 1);
    }

    #[cfg(unix)]
    #[test]
    fn test_retention_removes_closed_files() {
        let directory = TempDir::new().unwrap();
        let old = directory.path().join("greptimedb.2026-01-01-00");
        let active = directory.path().join("greptimedb.2026-01-01-01");
        write_file(&old, b"old");
        write_file(&active, b"new");

        let retention = DirectoryRetention::new(directory.path(), ReadableSize(4), 0).unwrap();
        register_default_kind(&retention, directory.path(), &active);
        retention.initialize();

        assert!(!old.exists());
        assert!(active.exists());
    }

    #[cfg(unix)]
    #[test]
    fn test_retention_keeps_active_file() {
        let directory = TempDir::new().unwrap();
        let active = directory.path().join("greptimedb.2026-01-01-00");
        write_file(&active, b"active");

        let retention = DirectoryRetention::new(directory.path(), ReadableSize(1), 0).unwrap();
        register_default_kind(&retention, directory.path(), &active);
        retention.initialize();

        assert!(active.exists());
    }

    #[cfg(unix)]
    #[test]
    fn test_retention_tracks_rotated_file_in_memory() {
        let directory = TempDir::new().unwrap();
        let old = directory.path().join("greptimedb.2026-01-01-00");
        let active = directory.path().join("greptimedb.2026-01-01-01");
        write_file(&old, b"old");
        write_file(&active, b"");

        let retention = DirectoryRetention::new(directory.path(), ReadableSize(3), 0).unwrap();
        register_default_kind(&retention, directory.path(), &old);
        retention.initialize();
        fs::remove_file(directory.path().join(".greptimedb.current")).unwrap();
        symlink(&active, directory.path().join(".greptimedb.current")).unwrap();
        retention.track(LogFileKind::Default, 1);

        assert!(!old.exists());
        assert!(active.exists());
    }

    #[cfg(unix)]
    #[test]
    fn test_retention_retries_initialization() {
        let directory = TempDir::new().unwrap();
        let old = directory.path().join("greptimedb.2026-01-01-00");
        let active = directory.path().join("greptimedb.2026-01-01-01");
        let retention = DirectoryRetention::new(directory.path(), ReadableSize(5), 0).unwrap();

        retention.register(LogFileKind::Default);
        retention.initialize();
        assert!(!retention.state.lock().initialized);

        write_file(&old, b"old");
        write_file(&active, b"new");
        symlink(&active, directory.path().join(".greptimedb.current")).unwrap();
        retention.reclaim(1);

        assert!(!old.exists());
        assert!(active.exists());
        assert!(retention.state.lock().initialized);
    }

    #[cfg(unix)]
    #[test]
    fn test_retention_track_retries_initialization() {
        let directory = TempDir::new().unwrap();
        let active = directory.path().join("greptimedb.2026-01-01-00");
        let retention = DirectoryRetention::new(directory.path(), ReadableSize(1), 0).unwrap();

        retention.register(LogFileKind::Default);
        retention.initialize();
        assert!(!retention.state.lock().initialized);

        write_file(&active, b"");
        symlink(&active, directory.path().join(".greptimedb.current")).unwrap();
        retention.track(LogFileKind::Default, 0);

        let state = retention.state.lock();
        assert!(state.initialized);
        assert_eq!(state.files.active[&LogFileKind::Default].path, active);
    }

    #[cfg(unix)]
    #[test]
    fn test_retention_reconciles_after_remove_failure() {
        let directory = TempDir::new().unwrap();
        let old = directory.path().join("greptimedb.2026-01-01-00");
        let active = directory.path().join("greptimedb.2026-01-01-01");
        write_file(&old, b"old");
        write_file(&active, b"new");

        let retention = DirectoryRetention::new(directory.path(), ReadableSize(6), 0).unwrap();
        register_default_kind(&retention, directory.path(), &active);
        retention.initialize();
        fs::remove_file(&old).unwrap();

        retention.reclaim(1);

        let state = retention.state.lock();
        assert!(state.files.closed.is_empty());
        assert_eq!(state.files.total_size, 3);
    }

    #[cfg(unix)]
    #[test]
    fn test_retention_enforces_max_log_files() {
        let directory = TempDir::new().unwrap();
        let oldest = directory.path().join("greptimedb.2026-01-01-00");
        let old = directory.path().join("greptimedb.2026-01-01-01");
        let active = directory.path().join("greptimedb.2026-01-01-02");
        write_file(&oldest, b"oldest");
        write_file(&old, b"old");
        write_file(&active, b"active");

        let retention = DirectoryRetention::new(directory.path(), ReadableSize::gb(1), 2).unwrap();
        register_default_kind(&retention, directory.path(), &active);
        retention.initialize();

        assert!(!oldest.exists());
        assert!(old.exists());
        assert!(active.exists());
    }

    #[cfg(unix)]
    #[test]
    fn test_retention_enforces_max_log_files_after_rotation() {
        let directory = TempDir::new().unwrap();
        let oldest = directory.path().join("greptimedb.2026-01-01-00");
        let old = directory.path().join("greptimedb.2026-01-01-01");
        let active = directory.path().join("greptimedb.2026-01-01-02");
        write_file(&oldest, b"oldest");
        write_file(&old, b"old");

        let retention = DirectoryRetention::new(directory.path(), ReadableSize::gb(1), 2).unwrap();
        register_default_kind(&retention, directory.path(), &old);
        retention.initialize();
        write_file(&active, b"");
        fs::remove_file(directory.path().join(".greptimedb.current")).unwrap();
        symlink(&active, directory.path().join(".greptimedb.current")).unwrap();
        retention.track(LogFileKind::Default, 1);

        assert!(!oldest.exists());
        assert!(old.exists());
        assert!(active.exists());
    }

    #[test]
    fn test_unmanaged_files_are_ignored() {
        let directory = TempDir::new().unwrap();
        let unmanaged = directory.path().join("keep-me");
        write_file(&unmanaged, b"unmanaged");
        write_file(
            &directory.path().join("greptimedb.2026-01-01-00"),
            b"managed",
        );

        let retention = DirectoryRetention::new(directory.path(), ReadableSize(1), 0).unwrap();
        retention.initialize();

        assert!(unmanaged.exists());
    }

    #[cfg(unix)]
    #[test]
    fn test_managed_file_symlink_is_ignored() {
        let directory = TempDir::new().unwrap();
        let target = directory.path().join("target");
        write_file(&target, b"target");

        let link = directory.path().join("greptimedb.2026-01-01-00");
        symlink(&target, &link).unwrap();

        let retention = DirectoryRetention::new(directory.path(), ReadableSize(1), 0).unwrap();
        retention.initialize();

        assert!(link.exists());
    }
}
