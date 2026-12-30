# SecureFs for OpenDAL

This workspace crate provides a capability-rooted filesystem service for
[GreptimeDB #8988](https://github.com/GreptimeTeam/greptimedb/issues/8988) and
[OpenDAL #8200](https://github.com/apache/opendal/issues/8200). The code adapts
GreptimeDB's existing Apache-licensed `SecureFsBackend` for OpenDAL's
`Builder` and `Service` interfaces. GreptimeDB's `object-store` crate opens
trusted roots and delegates filesystem operations to this service.

```rust
use cap_std::fs::Dir;
use opendal_core::Operator;
use opendal_secure_fs::SecureFsBuilder;

fn operator(root: Dir) -> opendal_core::Result<Operator> {
    Operator::new(SecureFsBuilder::from_dir(root))
}
```

Both constructors report the `fs` scheme so callers can identify them as local
storage. `Operator::new(SecureFsBuilder::from_dir(root))` reports `/` as its root
label and installs OpenDAL's default layers. `build_operator` accepts a shared
directory handle and a caller-supplied root label, and installs the simulation
layer. The directory handle determines where file operations run.

## Security boundary

The caller chooses and opens the trusted directory. The service stores the
directory handle and uses capability-relative operations, including when opening
files for Tokio I/O. An OpenDAL object name never selects an ambient filesystem
root. The guarantee is limited to path resolution provided by `cap-std` on
the running platform. Provision the directory for regular files and directories.
Control who can move or mount files into it, create special files, or introduce
hard links to sensitive files.

OpenDAL normalizes paths before calling the service, including removing an
initial slash from object names. A caller that rejects absolute user paths must
check the original input before calling OpenDAL. The service accepts slash
separated names and the OpenDAL root marker `/`. Parent directory components
and NULs are rejected on all platforms. On Windows, object paths with backslashes,
colons, trailing spaces, or trailing periods are also rejected. Directory
listings still include entries with trailing spaces or periods. Opening those
paths returns `PermissionDenied`. On Linux, listings include non-UTF-8 names
with invalid bytes replaced. Reading a listed path fails if the replacement
name does not exist.

## Operations

The service implements directory creation, stat, reads and range reads, writes
(including append, empty writes, and conditional creation), bounded-batch listing,
and descendant deletion, including recursive deletion. Root deletion is refused.
Copy, rename, compose, and presign are unsupported. Writes go directly to the
destination. Aborting an unopened writer leaves the destination alone. If a
conditional create opened the file and did not sync it, abort removes that partial
file. Aborting an opened overwrite cannot restore the previous contents.

Operations require a Tokio runtime. Directory operations run on GreptimeDB's
global blocking pool. A blocking call already running may finish after the
caller drops its future.

## Local validation

Run these from the repository root.

```sh
cargo fmt -p opendal-secure-fs -- --check
cargo nextest run --locked -p opendal-secure-fs
cargo clippy --locked -p opendal-secure-fs --all-targets -- -D warnings
```

Run the tests on Windows and Linux. The outward symlink cases use Unix symlinks.
