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

//! Opens trusted roots for the shared capability-based filesystem backend.

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::{fmt, io};

use cap_std::ambient_authority;
use cap_std::fs::Dir;
use opendal::{Operator, Result};

pub use opendal_secure_fs::is_unsynced_overwrite_abort;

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
        opendal_secure_fs::is_file(self.dir.clone(), path).await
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
        opendal_secure_fs::build_operator(self.dir.clone(), &self.path.to_string_lossy())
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
