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

//! A capability-based filesystem backend for untrusted object paths.

use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::vec::IntoIter;
use std::{fmt, io};

use cap_std::ambient_authority;
use cap_std::fs::{Dir, DirEntry, OpenOptions, ReadDir};
use opendal::layers::SimulateLayer;
use opendal::raw::*;
use opendal::{
    Buffer, BytesRange, Capability, EntryMode, Error, ErrorKind, Hints, Metadata, MetadataBuilder,
    OperationContext, Operator, Result,
};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

const LIST_BATCH_SIZE: usize = 128;

/// An opened filesystem root that confines all descendant path resolution.
#[derive(Clone)]
pub struct SecureFsRoot {
    dir: Arc<Dir>,
    path: Arc<PathBuf>,
}

impl fmt::Debug for SecureFsRoot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecureFsRoot")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl SecureFsRoot {
    /// Creates and opens `path` using ambient authority.
    ///
    /// Callers must only pass a server-controlled path.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        std::fs::create_dir_all(path)?;
        if std::fs::symlink_metadata(path)?.file_type().is_symlink() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "filesystem sandbox root must not be a symbolic link",
            ));
        }

        let path = path.canonicalize()?;
        let dir = Dir::open_ambient_dir(&path, ambient_authority())?;
        Ok(Self {
            dir: Arc::new(dir),
            path: Arc::new(path),
        })
    }

    /// Returns the canonical path used to open this root.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Checks for a regular file without following the final symbolic link.
    pub async fn is_file(&self, path: &str) -> Result<bool> {
        let path = backend_path(path).map_err(new_std_io_error)?;
        let root = self.clone();
        common_runtime::spawn_blocking_global(move || {
            root.dir
                .symlink_metadata(path)
                .map(|metadata| metadata.is_file())
        })
        .await
        .map_err(new_task_join_error)?
        .map_err(new_std_io_error)
    }

    /// Opens a descendant directory without leaving this capability root.
    pub fn open_subdir(&self, path: impl AsRef<Path>) -> io::Result<Self> {
        let path = normalize_relative_path(path.as_ref())?;
        if path.as_os_str().is_empty() {
            return Ok(self.clone());
        }

        let dir = self.dir.open_dir(&path)?;
        Ok(Self {
            dir: Arc::new(dir),
            path: Arc::new(self.path.join(path)),
        })
    }

    /// Creates and opens a descendant directory without leaving this capability root.
    pub fn create_subdir(&self, path: impl AsRef<Path>) -> io::Result<Self> {
        let path = normalize_relative_path(path.as_ref())?;
        if path.as_os_str().is_empty() {
            return Ok(self.clone());
        }

        self.dir.create_dir_all(&path)?;
        let dir = self.dir.open_dir(&path)?;
        Ok(Self {
            dir: Arc::new(dir),
            path: Arc::new(self.path.join(path)),
        })
    }

    /// Builds an OpenDAL operator confined to this root.
    pub fn build_operator(&self) -> Operator {
        Operator::from_parts(
            OperationContext::default(),
            Arc::new(SecureFsBackend::new(self.clone())) as Servicer,
        )
        .layer(SimulateLayer::default())
    }
}

fn normalize_relative_path(path: &Path) -> io::Result<PathBuf> {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(value) => normalized.push(value),
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "path escapes the filesystem sandbox",
                ));
            }
        }
    }
    Ok(normalized)
}

fn backend_path(path: &str) -> io::Result<PathBuf> {
    let path = path.trim_matches('/');
    if path.is_empty() {
        Ok(PathBuf::new())
    } else {
        normalize_relative_path(Path::new(path))
    }
}

fn parse_write_error(error: io::Error, if_not_exists: bool) -> Error {
    if if_not_exists && error.kind() == io::ErrorKind::AlreadyExists {
        Error::new(
            ErrorKind::ConditionNotMatch,
            "the file already exists in the filesystem",
        )
        .set_source(error)
    } else {
        new_std_io_error(error)
    }
}

fn metadata_from_fs(metadata: cap_std::fs::Metadata) -> Result<Metadata> {
    let mut builder = if metadata.is_dir() {
        MetadataBuilder::dir()
    } else if metadata.is_file() {
        MetadataBuilder::file(metadata.len())
    } else {
        MetadataBuilder::unknown()
    };

    builder.last_modified(Timestamp::try_from(
        metadata.modified().map_err(new_std_io_error)?.into_std(),
    )?);
    Ok(builder.build())
}

#[derive(Clone, Debug)]
struct SecureFsBackend {
    root: SecureFsRoot,
    info: ServiceInfo,
}

impl SecureFsBackend {
    fn new(root: SecureFsRoot) -> Self {
        let info = ServiceInfo::new("fs", root.path().to_string_lossy(), "");
        Self { root, info }
    }
}

impl Service for SecureFsBackend {
    type Reader = oio::StreamReader<SecureFsReader>;
    type Writer = SecureFsWriter;
    type Lister = SecureFsLister;
    type Deleter = oio::OneShotDeleter<SecureFsDeleter>;
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.info.clone()
    }

    fn capability(&self) -> Capability {
        Capability::new()
            .with_stat(true)
            .with_read(true)
            .with_write(true)
            .with_write_can_empty(true)
            .with_write_can_append(true)
            .with_write_can_multi(true)
            .with_write_with_if_not_exists(true)
            .with_create_dir(true)
            .with_delete(true)
            .with_delete_with_recursive(true)
            .with_list(true)
    }

    fn hints(&self) -> Hints {
        Hints::new().with_shared(true).with_dir_stat(true)
    }

    async fn create_dir(
        &self,
        _: &OperationContext,
        path: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        let path = backend_path(path).map_err(new_std_io_error)?;
        let root = self.root.clone();
        common_runtime::spawn_blocking_global(move || root.dir.create_dir_all(path))
            .await
            .map_err(new_task_join_error)?
            .map_err(new_std_io_error)?;
        Ok(RpCreateDir::default())
    }

    async fn stat(&self, _: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        let path = backend_path(path).map_err(new_std_io_error)?;
        let root = self.root.clone();
        let metadata = common_runtime::spawn_blocking_global(move || {
            if path.as_os_str().is_empty() {
                root.dir.dir_metadata()
            } else {
                root.dir.metadata(path)
            }
        })
        .await
        .map_err(new_task_join_error)?
        .map_err(new_std_io_error)?;
        Ok(RpStat::new(metadata_from_fs(metadata)?))
    }

    fn read(&self, _: &OperationContext, path: &str, _: OpRead) -> Result<Self::Reader> {
        let path = backend_path(path).map_err(new_std_io_error)?;
        Ok(oio::StreamReader::new(SecureFsReader {
            root: self.root.clone(),
            path,
        }))
    }

    fn write(&self, _: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let path = backend_path(path).map_err(new_std_io_error)?;
        Ok(SecureFsWriter {
            root: self.root.clone(),
            path,
            args,
            file: None,
            synced: false,
        })
    }

    fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(SecureFsDeleter {
            root: self.root.clone(),
        }))
    }

    fn list(&self, _: &OperationContext, path: &str, _: OpList) -> Result<Self::Lister> {
        let path = backend_path(path).map_err(new_std_io_error)?;
        let display_prefix = if path.as_os_str().is_empty() {
            String::new()
        } else {
            format!("{}/", path.to_string_lossy().replace('\\', "/"))
        };
        Ok(SecureFsLister {
            root: self.root.clone(),
            path,
            display_prefix,
            read_dir: None,
            entries: vec![].into_iter(),
            seeded: false,
            done: false,
        })
    }

    fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }
}

struct SecureFsReader {
    root: SecureFsRoot,
    path: PathBuf,
}

impl oio::StreamRead for SecureFsReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let path = self.path.clone();
        let root = self.root.clone();
        let file = common_runtime::spawn_blocking_global(move || root.dir.open(path))
            .await
            .map_err(new_task_join_error)?
            .map_err(new_std_io_error)?;
        let mut file = tokio::fs::File::from_std(file.into_std());
        if range.offset() != 0 {
            file.seek(io::SeekFrom::Start(range.offset()))
                .await
                .map_err(new_std_io_error)?;
        }
        Ok((
            RpRead::default(),
            Box::new(SecureFsReadStream {
                file,
                remaining: range.size().unwrap_or(u64::MAX),
                require_first_byte: range.size().is_some_and(|size| size > 0),
            }),
        ))
    }
}

struct SecureFsReadStream {
    file: tokio::fs::File,
    remaining: u64,
    require_first_byte: bool,
}

impl oio::ReadStream for SecureFsReadStream {
    async fn read(&mut self) -> Result<Buffer> {
        if self.remaining == 0 {
            return Ok(Buffer::new());
        }

        let size = self.remaining.min(2 * 1024 * 1024) as usize;
        let mut buffer = vec![0; size];
        let read = self
            .file
            .read(&mut buffer)
            .await
            .map_err(new_std_io_error)?;
        if read == 0 {
            if self.require_first_byte {
                return Err(Error::new(
                    ErrorKind::RangeNotSatisfied,
                    "range starts at or beyond the end of the file",
                ));
            }
            self.remaining = 0;
            return Ok(Buffer::new());
        }
        self.require_first_byte = false;
        self.remaining = self.remaining.saturating_sub(read as u64);
        buffer.truncate(read);
        Ok(Buffer::from(buffer))
    }
}

struct SecureFsWriter {
    root: SecureFsRoot,
    path: PathBuf,
    args: OpWrite,
    file: Option<tokio::fs::File>,
    synced: bool,
}

#[derive(Debug)]
struct UnsyncedOverwrite {
    flush_error: Option<Error>,
}

impl fmt::Display for UnsyncedOverwrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "overwrite file was not synced")
    }
}

impl std::error::Error for UnsyncedOverwrite {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.flush_error.as_ref().map(|error| error as _)
    }
}

/// Whether an abort error proves an opened overwrite has not been synced.
pub fn is_unsynced_overwrite_abort(error: &Error) -> bool {
    std::error::Error::source(error).is_some_and(|source| source.is::<UnsyncedOverwrite>())
}

impl SecureFsWriter {
    async fn ensure_file(&mut self) -> Result<&mut tokio::fs::File> {
        if self.file.is_none() {
            let path = self.path.clone();
            let root = self.root.clone();
            let if_not_exists = self.args.if_not_exists();
            let append = self.args.append();
            let file = common_runtime::spawn_blocking_global(move || {
                if let Some(parent) = path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    root.dir.create_dir_all(parent).map_err(new_std_io_error)?;
                }

                let mut options = OpenOptions::new();
                options.write(true);
                if if_not_exists {
                    options.create_new(true);
                } else {
                    options.create(true);
                }
                if append {
                    options.append(true);
                } else {
                    options.truncate(true);
                }
                root.dir
                    .open_with(path, &options)
                    .map_err(|error| parse_write_error(error, if_not_exists))
            })
            .await
            .map_err(new_task_join_error)??;

            self.file = Some(tokio::fs::File::from_std(file.into_std()));
        }
        Ok(self.file.as_mut().expect("file must be initialized"))
    }
}

impl oio::Write for SecureFsWriter {
    async fn write(&mut self, buffer: Buffer) -> Result<()> {
        self.ensure_file()
            .await?
            .write_all(&buffer.to_bytes())
            .await
            .map_err(new_std_io_error)
    }

    async fn close(&mut self) -> Result<Metadata> {
        {
            let file = self.ensure_file().await?;
            file.flush().await.map_err(new_std_io_error)?;
            file.sync_all().await.map_err(new_std_io_error)?;
        }
        self.synced = true;
        let metadata = self
            .ensure_file()
            .await?
            .metadata()
            .await
            .map_err(new_std_io_error)?;
        let mut builder = MetadataBuilder::file(metadata.len());
        builder.last_modified(Timestamp::try_from(
            metadata.modified().map_err(new_std_io_error)?,
        )?);
        Ok(builder.build())
    }

    async fn abort(&mut self) -> Result<()> {
        // Tokio writes may finish in the blocking pool after write_all returns.
        let flush = match self.file.as_mut() {
            Some(file) => file.flush().await.map_err(new_std_io_error),
            None => Ok(()),
        };
        if self.args.if_not_exists() {
            // A failed exclusive create owns no file. Once data is synced, preserve
            // potentially committed output for the caller's deliberate retry.
            if let Some(file) = self.file.take() {
                drop(file);
                if !self.synced {
                    let root = self.root.clone();
                    let path = self.path.clone();
                    let cleanup =
                        common_runtime::spawn_blocking_global(move || root.dir.remove_file(path))
                            .await
                            .map_err(new_task_join_error)
                            .and_then(|result| result.map_err(new_std_io_error));
                    return flush.and(cleanup);
                }
            }
            return flush;
        }
        if self.file.is_none() {
            return flush;
        }
        let error = Error::new(
            ErrorKind::Unsupported,
            "filesystem writes cannot be aborted without atomic writes",
        );
        if !self.synced {
            return Err(error.set_source(UnsyncedOverwrite {
                flush_error: flush.err(),
            }));
        }
        flush?;
        Err(error)
    }
}

struct SecureFsLister {
    root: SecureFsRoot,
    path: PathBuf,
    display_prefix: String,
    read_dir: Option<Arc<Mutex<ReadDir>>>,
    entries: IntoIter<oio::Entry>,
    seeded: bool,
    done: bool,
}

impl oio::List for SecureFsLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        if !self.seeded {
            self.seeded = true;
            let path = self.path.clone();
            let root = self.root.clone();
            let display_prefix = self.display_prefix.clone();
            let read_dir = common_runtime::spawn_blocking_global(move || {
                let result = (|| {
                    let dir = if path.as_os_str().is_empty() {
                        root.dir.open_dir(".")?
                    } else {
                        root.dir.open_dir(&path)?
                    };
                    dir.entries()
                })();

                match result {
                    Ok(read_dir) => Ok(Some(read_dir)),
                    Err(error)
                        if matches!(
                            error.kind(),
                            io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                        ) =>
                    {
                        Ok(None)
                    }
                    Err(error) => Err(error),
                }
            })
            .await
            .map_err(new_task_join_error)?
            .map_err(new_std_io_error)?;

            let Some(read_dir) = read_dir else {
                self.done = true;
                return Ok(None);
            };
            self.read_dir = Some(Arc::new(Mutex::new(read_dir)));
            let current_path = oio::Entry::new(
                if display_prefix.is_empty() {
                    "/"
                } else {
                    &display_prefix
                },
                MetadataBuilder::dir().build(),
            );
            self.entries = vec![current_path].into_iter();
        }

        if let Some(entry) = self.entries.next() {
            return Ok(Some(entry));
        }
        if self.done {
            return Ok(None);
        }

        let Some(read_dir) = self.read_dir.clone() else {
            self.done = true;
            return Ok(None);
        };
        let display_prefix = self.display_prefix.clone();
        let (entries, done) = common_runtime::spawn_blocking_global(move || {
            let mut read_dir = read_dir
                .lock()
                .map_err(|_| io::Error::other("filesystem directory iterator lock is poisoned"))?;
            read_list_batch(&mut read_dir, &display_prefix)
        })
        .await
        .map_err(new_task_join_error)?
        .map_err(new_std_io_error)?;

        self.entries = entries.into_iter();
        self.done = done;
        Ok(self.entries.next())
    }
}

fn read_list_batch(
    read_dir: &mut ReadDir,
    display_prefix: &str,
) -> io::Result<(Vec<oio::Entry>, bool)> {
    let mut entries = Vec::with_capacity(LIST_BATCH_SIZE);
    while entries.len() < LIST_BATCH_SIZE {
        let entry = match read_dir.next() {
            Some(Ok(entry)) => entry,
            Some(Err(error)) if error.kind() == io::ErrorKind::NotFound => {
                return Ok((entries, true));
            }
            Some(Err(error)) => return Err(error),
            None => return Ok((entries, true)),
        };

        if let Some(entry) = read_list_entry(entry, display_prefix)? {
            entries.push(entry);
        }
    }
    Ok((entries, false))
}

fn read_list_entry(entry: DirEntry, display_prefix: &str) -> io::Result<Option<oio::Entry>> {
    let file_type = match entry.file_type() {
        Ok(file_type) => file_type,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let name = entry.file_name().to_string_lossy().to_string();
    let (path, mode) = if file_type.is_dir() {
        (format!("{display_prefix}{name}/"), EntryMode::DIR)
    } else if file_type.is_file() {
        (format!("{display_prefix}{name}"), EntryMode::FILE)
    } else {
        (format!("{display_prefix}{name}"), EntryMode::Unknown)
    };
    let metadata = if mode == EntryMode::Unknown {
        MetadataBuilder::unknown().build()
    } else {
        match entry.metadata() {
            Ok(metadata) => match metadata_from_fs(metadata) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(io::Error::other(error.to_string())),
            },
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        }
    };
    Ok(Some(oio::Entry::new(&path, metadata)))
}

struct SecureFsDeleter {
    root: SecureFsRoot,
}

impl oio::OneShotDelete for SecureFsDeleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> Result<()> {
        let path = backend_path(&path).map_err(new_std_io_error)?;
        if path.as_os_str().is_empty() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "deleting the filesystem sandbox root is not supported",
            ));
        }
        let root = self.root.clone();
        common_runtime::spawn_blocking_global(move || {
            let metadata = match root.dir.symlink_metadata(&path) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error),
            };

            if metadata.is_dir() {
                if args.recursive() {
                    root.dir.remove_dir_all(path)
                } else {
                    root.dir.remove_dir(path)
                }
            } else {
                root.dir.remove_file(path)
            }
        })
        .await
        .map_err(new_task_join_error)?
        .map_err(new_std_io_error)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use common_test_util::temp_dir::create_temp_dir;
    use opendal::raw::oio::List;
    use opendal::raw::{OpList, Service};
    use opendal::{BytesRange, ErrorKind, OperationContext};

    use super::{LIST_BATCH_SIZE, SecureFsBackend, SecureFsRoot, read_list_entry};

    #[tokio::test]
    async fn test_operator_suffix_reads_final_bytes() {
        let temp_dir = create_temp_dir("secure_fs_operator_suffix");
        std::fs::write(temp_dir.path().join("file"), b"0123456789").unwrap();
        let operator = SecureFsRoot::open(temp_dir.path())
            .unwrap()
            .build_operator();

        assert_eq!(
            Bytes::from_static(b"789"),
            operator
                .read_with("file")
                .range(7..10)
                .await
                .unwrap()
                .to_bytes()
        );
        assert_eq!(
            Bytes::from_static(b"789"),
            operator
                .read_with("file")
                .range(BytesRange::Suffix { size: 3 })
                .await
                .unwrap()
                .to_bytes()
        );
    }

    #[tokio::test]
    async fn test_limited_read_at_eof() {
        let temp_dir = create_temp_dir("secure_fs_limited_read");
        std::fs::write(temp_dir.path().join("file"), b"abc").unwrap();
        let operator = SecureFsRoot::open(temp_dir.path())
            .unwrap()
            .build_operator();

        let tail = operator
            .read_with("file")
            .range(2..)
            .limit(4)
            .await
            .unwrap();
        assert_eq!(tail.to_bytes(), Bytes::from_static(b"c"));
        let err = operator
            .read_with("file")
            .range(3..)
            .limit(4)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
    }

    #[tokio::test]
    async fn test_lister_streams_entries() {
        let temp_dir = create_temp_dir("secure_fs_lister_streams_entries");
        for index in 0..129 {
            std::fs::write(temp_dir.path().join(format!("{index}.parquet")), []).unwrap();
        }

        let root = SecureFsRoot::open(temp_dir.path()).unwrap();
        let backend = SecureFsBackend::new(root);
        let ctx = OperationContext::default();
        let mut lister = backend.list(&ctx, "/", OpList::new()).unwrap();

        let mut paths = Vec::new();
        while let Some(entry) = lister.next().await.unwrap() {
            paths.push(entry.path().to_string());
            assert!(lister.entries.len() <= LIST_BATCH_SIZE);
        }
        assert_eq!(130, paths.len());
        assert!(paths.iter().any(|path| path == "/"));
        assert!(paths.iter().any(|path| path == "128.parquet"));
    }

    #[tokio::test]
    async fn test_if_not_exists_returns_condition_not_match() {
        let temp_dir = create_temp_dir("secure_fs_if_not_exists");
        let operator = SecureFsRoot::open(temp_dir.path())
            .unwrap()
            .build_operator();
        operator
            .write("existing", Bytes::from_static(b"original"))
            .await
            .unwrap();

        let error = operator
            .write_with("existing", Bytes::from_static(b"replacement"))
            .if_not_exists(true)
            .await
            .unwrap_err();

        assert_eq!(ErrorKind::ConditionNotMatch, error.kind());
        assert_eq!(
            Bytes::from_static(b"original"),
            operator.read("existing").await.unwrap().to_bytes()
        );
    }

    #[tokio::test]
    async fn test_if_not_exists_does_not_remap_parent_directory_error() {
        let temp_dir = create_temp_dir("secure_fs_if_not_exists_parent_error");
        std::fs::write(temp_dir.path().join("parent"), []).unwrap();
        let operator = SecureFsRoot::open(temp_dir.path())
            .unwrap()
            .build_operator();

        let error = operator
            .write_with("parent/file", Bytes::new())
            .if_not_exists(true)
            .await
            .unwrap_err();

        assert_eq!(ErrorKind::AlreadyExists, error.kind());
    }

    #[tokio::test]
    async fn test_list_missing_or_non_directory_is_empty() {
        let temp_dir = create_temp_dir("secure_fs_list_missing_or_non_directory");
        std::fs::write(temp_dir.path().join("file"), []).unwrap();
        let operator = SecureFsRoot::open(temp_dir.path())
            .unwrap()
            .build_operator();

        assert!(operator.list("missing/").await.unwrap().is_empty());
        assert!(operator.list("file/").await.unwrap().is_empty());
    }

    // On Windows, `std::fs::DirEntry` is a snapshot taken by
    // `FindFirstFileW`: `file_type()` and `metadata()` keep returning the
    // cached data even after the file is removed, so `read_list_entry`
    // may return `Some` with the stale entry. On platforms where metadata
    // is fetched from the live filesystem (e.g. Unix `lstat` returns
    // `ENOENT` after removal), `read_list_entry` returns `None` instead.
    // The strong assertion is Unix-specific; the portable part still
    // verifies the call succeeds and yields the expected path.
    #[test]
    fn test_lister_skips_entry_removed_during_iteration() {
        let temp_dir = create_temp_dir("secure_fs_lister_removed_entry");
        let path = temp_dir.path().join("removed");
        std::fs::write(&path, []).unwrap();
        let root = SecureFsRoot::open(temp_dir.path()).unwrap();
        let mut read_dir = root.dir.entries().unwrap();
        let entry = read_dir.next().unwrap().unwrap();
        std::fs::remove_file(path).unwrap();

        let result = read_list_entry(entry, "").unwrap();

        if let Some(entry) = &result {
            assert_eq!("removed", entry.path());
        }

        #[cfg(not(windows))]
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_delete_root_is_unsupported() {
        let temp_dir = create_temp_dir("secure_fs_delete_root");
        let operator = SecureFsRoot::open(temp_dir.path())
            .unwrap()
            .build_operator();
        operator
            .write("nested/file", Bytes::from_static(b"data"))
            .await
            .unwrap();

        let error = operator.delete_with("/").recursive(true).await.unwrap_err();

        assert_eq!(ErrorKind::Unsupported, error.kind());
        assert!(temp_dir.path().join("nested/file").exists());

        operator
            .delete_with("nested/")
            .recursive(true)
            .await
            .unwrap();
        assert!(!temp_dir.path().join("nested").exists());
    }

    #[tokio::test]
    async fn test_conditional_abort_only_removes_owned_partial_file() {
        let temp_dir = create_temp_dir("secure_fs_conditional_abort");
        let operator = SecureFsRoot::open(temp_dir.path())
            .unwrap()
            .build_operator();
        for started in [false, true] {
            let mut writer = operator
                .writer_with("partial")
                .if_not_exists(true)
                .await
                .unwrap();
            if started {
                writer.write(Bytes::from_static(b"partial")).await.unwrap();
            }
            writer.abort().await.unwrap();
            assert!(!operator.exists("partial").await.unwrap());
        }
    }

    #[tokio::test]
    async fn test_overwrite_abort_preserves_unopened_destination() {
        use std::path::PathBuf;

        use opendal::raw::OpWrite;
        use opendal::raw::oio::Write;

        let temp_dir = create_temp_dir("secure_fs_unopened_abort");
        std::fs::write(temp_dir.path().join("existing"), b"original").unwrap();
        let mut writer = super::SecureFsWriter {
            root: SecureFsRoot::open(temp_dir.path()).unwrap(),
            path: PathBuf::from("existing"),
            args: OpWrite::default(),
            file: None,
            synced: false,
        };

        writer.abort().await.unwrap();
        assert_eq!(
            std::fs::read(temp_dir.path().join("existing")).unwrap(),
            b"original"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_abort_after_background_write_error() {
        use std::path::PathBuf;

        use opendal::options::WriteOptions;
        use opendal::raw::OpWrite;
        use opendal::raw::oio::Write;
        use tokio::io::AsyncWriteExt;

        for if_not_exists in [true, false] {
            let temp_dir = create_temp_dir("secure_fs_flush_error_abort");
            let root = SecureFsRoot::open(temp_dir.path()).unwrap();
            let (args, _) = OpWrite::from_options(
                &root.build_operator().info().capability(),
                WriteOptions {
                    if_not_exists,
                    ..Default::default()
                },
            )
            .unwrap();
            let mut writer = super::SecureFsWriter {
                root,
                path: PathBuf::from("partial"),
                args,
                file: None,
                synced: false,
            };
            writer.ensure_file().await.unwrap();
            let mut failing_file = tokio::fs::OpenOptions::new()
                .write(true)
                .open("/dev/full")
                .await
                .unwrap();
            failing_file.write_all(b"partial").await.unwrap();
            writer.file = Some(failing_file);

            let error = writer.abort().await.unwrap_err();
            if if_not_exists {
                assert!(!temp_dir.path().join("partial").exists());
            } else {
                assert_eq!(error.kind(), opendal::ErrorKind::Unsupported);
                assert!(std::error::Error::source(&error).is_some());
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_conditional_abort_after_close_flush_error() {
        use std::path::PathBuf;

        use opendal::options::WriteOptions;
        use opendal::raw::OpWrite;
        use opendal::raw::oio::Write;
        use tokio::io::AsyncWriteExt;

        let temp_dir = create_temp_dir("secure_fs_close_flush_error");
        let root = SecureFsRoot::open(temp_dir.path()).unwrap();
        let (args, _) = OpWrite::from_options(
            &root.build_operator().info().capability(),
            WriteOptions {
                if_not_exists: true,
                ..Default::default()
            },
        )
        .unwrap();
        let mut writer = super::SecureFsWriter {
            root,
            path: PathBuf::from("partial"),
            args,
            file: None,
            synced: false,
        };
        writer.ensure_file().await.unwrap();
        let mut failing_file = tokio::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .await
            .unwrap();
        failing_file.write_all(b"partial").await.unwrap();
        writer.file = Some(failing_file);

        assert!(writer.close().await.is_err());
        writer.abort().await.unwrap();
        assert!(!temp_dir.path().join("partial").exists());
    }

    #[test]
    fn test_writer_abort_drains_before_reporting_unsupported() {
        use std::path::PathBuf;

        use opendal::Buffer;
        use opendal::raw::OpWrite;
        use opendal::raw::oio::Write;

        use super::SecureFsWriter;

        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap()
            .block_on(async {
                let temp_dir = create_temp_dir("secure_fs_writer_abort");
                let mut writer = SecureFsWriter {
                    root: SecureFsRoot::open(temp_dir.path()).unwrap(),
                    path: PathBuf::from("partial"),
                    args: OpWrite::default(),
                    file: None,
                    synced: false,
                };
                writer.ensure_file().await.unwrap();
                let (started, ready) = tokio::sync::oneshot::channel();
                let (release, blocked) = std::sync::mpsc::channel();
                let blocking = tokio::task::spawn_blocking(move || {
                    started.send(()).unwrap();
                    blocked.recv().unwrap();
                });
                ready.await.unwrap();
                writer.write(Buffer::from("partial")).await.unwrap();
                let abort = writer.abort();
                tokio::pin!(abort);
                let pending = futures::poll!(&mut abort).is_pending();
                release.send(()).unwrap();
                assert!(pending);
                assert_eq!(ErrorKind::Unsupported, abort.await.unwrap_err().kind());
                blocking.await.unwrap();
                assert_eq!(
                    std::fs::read(temp_dir.path().join("partial")).unwrap(),
                    b"partial"
                );
            });
    }
}
