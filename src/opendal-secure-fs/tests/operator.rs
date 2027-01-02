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

use std::sync::Arc;

use cap_std::ambient_authority;
use cap_std::fs::Dir;
use opendal_core::{BytesRange, ErrorKind, Operator};
use opendal_secure_fs::{SecureFsBuilder, build_operator};
use tempfile::TempDir;

fn setup() -> (TempDir, Operator) {
    let directory = tempfile::tempdir().unwrap();
    let root = Dir::open_ambient_dir(directory.path(), ambient_authority()).unwrap();
    let operator = Operator::new(SecureFsBuilder::from_dir(root)).unwrap();
    (directory, operator)
}

#[test]
fn test_building_requires_a_directory() {
    let error = Operator::new(SecureFsBuilder::default()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
    assert_eq!(
        error.message(),
        "SecureFsBuilder requires an open directory"
    );
}

#[test]
fn test_constructor_metadata() {
    let (directory, operator) = setup();
    let info = operator.info();
    assert_eq!(info.scheme(), "fs");
    assert_eq!(info.root(), "/");

    let root = Dir::open_ambient_dir(directory.path(), ambient_authority()).unwrap();
    let operator = build_operator(Arc::new(root), "/data/secure-fs/");
    let info = operator.info();
    assert_eq!(info.scheme(), "fs");
    assert_eq!(info.root(), "/data/secure-fs/");
}

#[tokio::test]
async fn test_operators_use_the_directory_they_were_given() {
    let (_first_dir, first) = setup();
    let (_second_dir, second) = setup();

    first.write("file", "first").await.unwrap();
    second.write("file", "second").await.unwrap();
    assert_eq!(
        first.read("file").await.unwrap().to_bytes().as_ref(),
        b"first"
    );
    assert_eq!(
        second.read("file").await.unwrap().to_bytes().as_ref(),
        b"second"
    );
}

#[tokio::test]
async fn test_writes_lists_and_reads_ranges() {
    let (_directory, operator) = setup();
    operator.create_dir("nested/").await.unwrap();
    let root = operator.stat("/").await.unwrap();
    assert!(root.is_dir());

    operator.write("nested/file", "abcdef").await.unwrap();
    operator
        .write_with("nested/file", "ghi")
        .append(true)
        .await
        .unwrap();
    let metadata = operator.stat("nested/file").await.unwrap();
    assert_eq!(metadata.content_length(), 9);
    let range = operator.read_with("nested/file").range(2..5).await.unwrap();
    assert_eq!(range.to_bytes().as_ref(), b"cde");
    let suffix = operator
        .read_with("nested/file")
        .range(BytesRange::Suffix { size: 3 })
        .await
        .unwrap();
    assert_eq!(suffix.to_bytes().as_ref(), b"ghi");

    let entries = operator.list("nested/").await.unwrap();
    assert!(entries.iter().any(|entry| entry.path() == "nested/file"));
    assert!(operator.list("missing/").await.unwrap().is_empty());
    assert!(operator.list("nested/file/").await.unwrap().is_empty());
}

#[tokio::test]
async fn test_conditional_create_preserves_existing_data() {
    let (_directory, operator) = setup();
    operator
        .write_with("nested/file", "")
        .if_not_exists(true)
        .await
        .unwrap();
    let error = operator
        .write_with("nested/file", "replacement")
        .if_not_exists(true)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ConditionNotMatch);
    assert!(operator.read("nested/file").await.unwrap().is_empty());
}

#[tokio::test]
async fn test_deletes_descendants_but_preserves_root() {
    let (directory, operator) = setup();
    operator.write("nested/file", "data").await.unwrap();
    let error = operator.delete_with("/").recursive(true).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert_eq!(
        std::fs::read(directory.path().join("nested/file")).unwrap(),
        b"data"
    );
    operator
        .delete_with("nested/")
        .recursive(true)
        .await
        .unwrap();
    assert!(!operator.exists("nested/file").await.unwrap());
    operator.delete("missing").await.unwrap();
}

#[tokio::test]
async fn test_rejects_parent_components_even_inside_the_root() {
    let (_directory, operator) = setup();
    operator.create_dir("nested/").await.unwrap();
    operator.write("file", "original").await.unwrap();

    let error = operator.read("nested/../file").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
}

#[tokio::test]
async fn test_rejects_nul_in_object_path() {
    let (_directory, operator) = setup();
    operator.write("file", "data").await.unwrap();

    let error = operator.read("file\0ignored").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
}

#[cfg(unix)]
#[tokio::test]
async fn test_unix_names_with_colons_or_whitespace_round_trip() {
    let (_directory, operator) = setup();
    for path in ["logs/2024-01-01T00:00:00.csv", "logs/ spaced "] {
        operator.write(path, "data").await.unwrap();
        assert_eq!(
            operator.read(path).await.unwrap().to_bytes().as_ref(),
            b"data"
        );

        let entries = operator.list("logs/").await.unwrap();
        assert!(entries.iter().any(|entry| entry.path() == path));
    }
}

#[cfg(windows)]
#[tokio::test]
async fn test_windows_object_paths_reject_alias_components() {
    let (_directory, operator) = setup();
    for path in ["file:stream", "file ", "file.", "dir\\file"] {
        let error = operator.write(path, "data").await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied, "{path}");
    }
}

#[cfg(windows)]
#[tokio::test]
async fn test_windows_lists_files_with_trailing_spaces_and_periods() {
    let (directory, operator) = setup();
    // Windows canonicalization uses verbatim paths, which preserve trailing characters.
    let native_root = directory.path().canonicalize().unwrap();
    let names = ["trailing-space ", "trailing-period."];
    for name in names {
        std::fs::write(native_root.join(name), b"data").unwrap();
    }

    let entries = operator.list("/").await.unwrap();
    for name in names {
        assert!(
            entries.iter().any(|entry| entry.path() == name),
            "listing omitted {name:?}"
        );
        let error = operator.read(name).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied, "{name:?}");
    }
}

#[cfg(windows)]
#[tokio::test]
async fn test_windows_names_with_leading_spaces_round_trip() {
    let (_directory, operator) = setup();
    let path = " a.csv";
    operator.write(path, "data").await.unwrap();
    assert_eq!(
        operator.read(path).await.unwrap().to_bytes().as_ref(),
        b"data"
    );
    let entries = operator.list("/").await.unwrap();
    assert!(entries.iter().any(|entry| entry.path() == path));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_lists_lossy_names_for_non_utf8_files() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let (directory, operator) = setup();
    let file_name = OsStr::from_bytes(b"invalid-\xff.csv");
    std::fs::write(directory.path().join(file_name), b"data").unwrap();

    let path = "invalid-\u{fffd}.csv";
    let entries = operator.list("/").await.unwrap();
    assert!(entries.iter().any(|entry| entry.path() == path));
    let error = operator.read(path).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound);
}

#[cfg(unix)]
#[tokio::test]
async fn test_outward_file_and_directory_links_are_denied() {
    use std::os::unix::fs::symlink;

    let (root, operator) = setup();
    let outside = tempfile::tempdir().unwrap();
    let sentinel = outside.path().join("file");
    std::fs::write(&sentinel, b"original").unwrap();
    symlink(&sentinel, root.path().join("file-link")).unwrap();
    symlink(outside.path(), root.path().join("dir-link")).unwrap();

    for path in ["file-link", "dir-link/file"] {
        let error = operator.read(path).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied, "{path}");
        let error = operator.write(path, "changed").await.unwrap_err();
        assert!(
            matches!(
                error.kind(),
                ErrorKind::PermissionDenied | ErrorKind::AlreadyExists
            ),
            "{path}: {error}"
        );
        let error = operator.stat(path).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied, "{path}");
    }
    for path in ["file-link/", "dir-link/"] {
        let error = operator.list(path).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied, "{path}");
    }
    assert_eq!(std::fs::read(&sentinel).unwrap(), b"original");
}

#[cfg(unix)]
#[tokio::test]
async fn test_recursive_delete_only_removes_entries_inside_the_root() {
    use std::os::unix::fs::symlink;

    let (root, operator) = setup();
    let outside = tempfile::tempdir().unwrap();
    let sentinel = outside.path().join("file");
    std::fs::write(&sentinel, b"original").unwrap();
    operator.create_dir("nested/").await.unwrap();
    symlink(outside.path(), root.path().join("nested/dir-link")).unwrap();
    symlink(&sentinel, root.path().join("nested/file-link")).unwrap();

    operator
        .delete_with("nested/")
        .recursive(true)
        .await
        .unwrap();

    assert!(!root.path().join("nested").exists());
    assert_eq!(std::fs::read(&sentinel).unwrap(), b"original");
}
