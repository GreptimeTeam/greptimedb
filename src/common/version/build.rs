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

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Once;
use std::{env, fs, io};

const SHADOW_FILE_NAME: &str = "shadow.rs";

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Refresh VCS-derived build info only in release builds. In non-release builds (debug,
    // bench, etc.), skip refreshing to preserve incremental compilation.
    let profile = env::var("PROFILE").unwrap_or_default();
    let refresh = profile == "release";

    println!("cargo:rerun-if-env-changed=RUSTC");
    println!("cargo:rerun-if-env-changed=GREPTIME_PRODUCT_NAME");
    println!("cargo:rerun-if-env-changed=CARGO_WORKSPACE_DIR");

    // Resolve the workspace root from CARGO_MANIFEST_DIR (this crate is
    // src/common/version, three levels below the root). The path remains absolute
    // and is used at build time. CARGO_WORKSPACE_DIR remains an explicit override
    // for submodule builds; see https://github.com/rust-lang/cargo/issues/3946.
    let workspace_dir = match env::var("CARGO_WORKSPACE_DIR") {
        Ok(dir) if !dir.is_empty() => dir,
        _ => env::var("CARGO_MANIFEST_DIR").map(|dir| {
            PathBuf::from(dir)
                .join("../../..")
                .to_string_lossy()
                .into_owned()
        })?,
    };
    let workspace_root = PathBuf::from(&workspace_dir);
    println!(
        "cargo:rerun-if-changed={}",
        workspace_root.join("Cargo.toml").display()
    );

    let product_version = load_product_version(&workspace_root);
    println!("cargo:rustc-env=GREPTIME_PRODUCT_VERSION={product_version}");

    let product_name = load_product_name();
    println!("cargo:rustc-env=GREPTIME_PRODUCT_NAME={product_name}");

    let has_git_repo = workspace_root.join(".git").exists();

    if refresh && has_git_repo {
        emit_workspace_watch_list(&workspace_root);
        emit_git_watch_list(&workspace_root);
    }

    let version_state = VersionState::collect(&workspace_root, has_git_repo);

    let out_dir = PathBuf::from(env::var("OUT_DIR")?);
    let shadow_file = out_dir.join(SHADOW_FILE_NAME);
    write_if_changed(&shadow_file, render_shadow_rs(&version_state))?;

    Ok(())
}

#[derive(Debug, Clone)]
struct VersionState {
    branch: String,
    commit_hash: String,
    short_commit: String,
    git_clean: bool,
    rust_version: String,
    build_target: String,
}

impl VersionState {
    fn collect(workspace_root: &Path, has_git_repo: bool) -> Self {
        Self {
            branch: if has_git_repo {
                git_branch(workspace_root)
            } else {
                String::new()
            },
            commit_hash: if has_git_repo {
                git_commit_hash(workspace_root)
            } else {
                String::new()
            },
            short_commit: if has_git_repo {
                git_short_commit(workspace_root)
            } else {
                String::new()
            },
            git_clean: has_git_repo && git_clean(workspace_root),
            rust_version: rustc_version(),
            build_target: env::var("TARGET").unwrap_or_default(),
        }
    }
}

/// Reads `[workspace.metadata.greptime] product_version = "..."` from the root `Cargo.toml`
/// without pulling TOML parser crates into build-dependencies.
fn load_product_version(workspace_root: &Path) -> String {
    let manifest_path = workspace_root.join("Cargo.toml");
    let content = fs::read_to_string(&manifest_path)
        .unwrap_or_else(|err| panic!("Failed to read {}: {err}", manifest_path.display()));

    parse_product_version(&content).unwrap_or_else(|| env::var("CARGO_PKG_VERSION").unwrap())
}

fn parse_product_version(content: &str) -> Option<String> {
    let mut in_greptime_metadata = false;
    for raw_line in content.lines() {
        let line = strip_toml_comment(raw_line).trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            let header = line[1..line.len() - 1].trim();
            in_greptime_metadata = header == "workspace.metadata.greptime";
            continue;
        }
        if in_greptime_metadata
            && let Some((key, value)) = line.split_once('=')
            && key.trim() == "product_version"
        {
            return parse_toml_string(value.trim());
        }
    }
    None
}

fn strip_toml_comment(line: &str) -> &str {
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for (idx, ch) in line.char_indices() {
        if in_double {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_double = false;
            }
        } else if in_single {
            if ch == '\'' {
                in_single = false;
            }
        } else {
            match ch {
                '"' => in_double = true,
                '\'' => in_single = true,
                '#' => return &line[..idx],
                _ => {}
            }
        }
    }
    line
}

fn parse_toml_string(value: &str) -> Option<String> {
    value
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .or_else(|| value.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')))
        .map(str::to_string)
}

fn load_product_name() -> String {
    env::var("GREPTIME_PRODUCT_NAME").unwrap_or_else(|_| "GreptimeDB".to_string())
}

fn emit_workspace_watch_list(workspace_root: &Path) {
    let mut watch_roots = BTreeSet::new();

    if let Some(paths) = git_tracked_files(workspace_root) {
        watch_roots.extend(tracked_watch_roots(workspace_root, &paths));
    }

    if let Some(paths) = git_status_paths(workspace_root) {
        watch_roots.extend(tracked_watch_roots(workspace_root, &paths));
    }

    for path in watch_roots {
        println!("cargo:rerun-if-changed={}", path.display());
    }
}

fn tracked_watch_roots(workspace_root: &Path, relative_paths: &[String]) -> BTreeSet<PathBuf> {
    relative_paths
        .iter()
        .filter_map(|relative| {
            Path::new(relative)
                .components()
                .next()
                .map(|first| workspace_root.join(first))
        })
        .collect()
}

fn git_tracked_files(workspace_root: &Path) -> Option<Vec<String>> {
    let bytes = git_stdout_bytes(workspace_root, &["ls-files", "-z"])?;
    Some(
        bytes
            .split(|&b| b == 0)
            .filter(|entry| !entry.is_empty())
            .filter_map(|entry| std::str::from_utf8(entry).ok().map(str::to_string))
            .collect(),
    )
}

fn git_status_paths(workspace_root: &Path) -> Option<Vec<String>> {
    let bytes = git_stdout_bytes(
        workspace_root,
        &["status", "--porcelain=v1", "-z", "--untracked-files=all"],
    )?;
    let mut paths = Vec::new();
    let mut iter = bytes.split(|&b| b == 0);
    while let Some(entry) = iter.next() {
        if entry.len() <= 3 {
            continue;
        }
        let status = &entry[..2];
        if let Ok(path) = std::str::from_utf8(&entry[3..]) {
            paths.push(path.to_string());
        }
        // Renames/copies emit an extra NUL-terminated original path entry.
        if (status[0] == b'R' || status[0] == b'C' || status[1] == b'R' || status[1] == b'C')
            && let Some(orig) = iter.next()
            && let Ok(path) = std::str::from_utf8(orig)
        {
            paths.push(path.to_string());
        }
    }
    Some(paths)
}

fn emit_git_watch_list(workspace_root: &Path) {
    let Some(git_dir) = git_resolve_path(workspace_root, &["rev-parse", "--git-dir"]) else {
        return;
    };
    let common_dir = git_resolve_path(workspace_root, &["rev-parse", "--git-common-dir"])
        .unwrap_or_else(|| git_dir.clone());

    for path in [git_dir.join("HEAD"), git_dir.join("index")] {
        println!("cargo:rerun-if-changed={}", path.display());
    }

    // Linked worktrees share branch references and packed refs.
    let packed_refs = common_dir.join("packed-refs");
    if packed_refs.exists() {
        println!("cargo:rerun-if-changed={}", packed_refs.display());
    }

    if let Some(head_ref) = git_stdout(workspace_root, &["symbolic-ref", "--quiet", "HEAD"])
        .filter(|head_ref| head_ref.starts_with("refs/heads/"))
    {
        let path = common_dir.join(head_ref);
        // A packed branch gets a loose ref on the next commit.
        if path.exists() {
            println!("cargo:rerun-if-changed={}", path.display());
        } else if let Some(parent) = path.ancestors().find(|dir| dir.is_dir()) {
            println!("cargo:rerun-if-changed={}", parent.display());
        }
    }
}

fn git_resolve_path(workspace_root: &Path, args: &[&str]) -> Option<PathBuf> {
    let raw = git_stdout(workspace_root, args)?;
    let path = PathBuf::from(raw);
    if path.is_absolute() {
        Some(path)
    } else {
        Some(workspace_root.join(path))
    }
}

fn render_shadow_rs(version_state: &VersionState) -> String {
    format!(
        "// Code automatically generated by src/common/version/build.rs, do not edit.\n\
         pub const BRANCH: &str = {branch:?};\n\
         pub const COMMIT_HASH: &str = {commit_hash:?};\n\
         pub const SHORT_COMMIT: &str = {short_commit:?};\n\
         pub const GIT_CLEAN: bool = {git_clean};\n\
         pub const RUST_VERSION: &str = {rust_version:?};\n\
         pub const BUILD_TARGET: &str = {build_target:?};\n",
        branch = version_state.branch,
        commit_hash = version_state.commit_hash,
        short_commit = version_state.short_commit,
        git_clean = version_state.git_clean,
        rust_version = version_state.rust_version,
        build_target = version_state.build_target,
    )
}

fn write_if_changed(path: &Path, content: String) -> io::Result<()> {
    if fs::read_to_string(path).ok().as_deref() == Some(content.as_str()) {
        return Ok(());
    }

    fs::write(path, content)
}

fn git_branch(workspace_root: &Path) -> String {
    git_stdout(
        workspace_root,
        &["symbolic-ref", "--quiet", "--short", "HEAD"],
    )
    .unwrap_or_default()
}

fn git_commit_hash(workspace_root: &Path) -> String {
    git_stdout(workspace_root, &["rev-parse", "--verify", "HEAD"]).unwrap_or_default()
}

fn git_short_commit(workspace_root: &Path) -> String {
    git_stdout(
        workspace_root,
        &["rev-parse", "--short", "--verify", "HEAD"],
    )
    .unwrap_or_default()
}

fn git_clean(workspace_root: &Path) -> bool {
    git_stdout_bytes(
        workspace_root,
        &["status", "--porcelain=v1", "--untracked-files=all"],
    )
    .map(|output| output.is_empty())
    .unwrap_or(false)
}

fn git_stdout(workspace_root: &Path, args: &[&str]) -> Option<String> {
    let bytes = git_stdout_bytes(workspace_root, args)?;
    String::from_utf8(bytes)
        .ok()
        .map(|stdout| stdout.trim().to_string())
}

static MISSING_GIT_WARNING: Once = Once::new();

fn git_stdout_bytes(workspace_root: &Path, args: &[&str]) -> Option<Vec<u8>> {
    match Command::new("git")
        .arg("-C")
        .arg(workspace_root)
        .args(args)
        .output()
    {
        Ok(output) if output.status.success() => Some(output.stdout),
        Ok(output) => {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let message = stderr
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .collect::<Vec<_>>()
                .join(" | ");
            if !message.is_empty() {
                cargo_warning(format!(
                    "git {args:?} failed at {} ({}): {message}. Git-derived build info may be unavailable.",
                    workspace_root.display(),
                    output.status
                ));
            }
            None
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            MISSING_GIT_WARNING.call_once(|| {
                cargo_warning(format!(
                    "git binary not found in PATH while {} contains .git. Git-derived build info will be unavailable.",
                    workspace_root.display()
                ));
            });
            None
        }
        Err(err) => {
            cargo_warning(format!(
                "Failed to run git {args:?} at {}: {err}. Git-derived build info may be unavailable.",
                workspace_root.display()
            ));
            None
        }
    }
}

fn rustc_version() -> String {
    let rustc = env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    Command::new(rustc)
        .arg("--version")
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|stdout| stdout.trim().to_string())
        .unwrap_or_default()
}

fn cargo_warning(message: impl AsRef<str>) {
    println!("cargo:warning={}", message.as_ref());
}
