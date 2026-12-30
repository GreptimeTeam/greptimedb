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

const PRODUCT_VERSION_PATH: [&str; 4] = ["workspace", "metadata", "greptime", "product_version"];

#[derive(Debug, PartialEq, Eq)]
struct ProductVersionLookup {
    version: Option<String>,
    saw_greptime_metadata: bool,
}

/// Reads `[workspace.metadata.greptime] product_version = "..."` from the root `Cargo.toml`
/// without pulling TOML parser crates into build-dependencies.
fn load_product_version(workspace_root: &Path) -> String {
    let manifest_path = workspace_root.join("Cargo.toml");
    let content = fs::read_to_string(&manifest_path)
        .unwrap_or_else(|err| panic!("Failed to read {}: {err}", manifest_path.display()));

    let lookup = parse_product_version(&content);
    if let Some(version) = lookup.version {
        return version;
    }
    if lookup.saw_greptime_metadata {
        cargo_warning(format!(
            "{} defines workspace.metadata.greptime but no valid string product_version was parsed; falling back to CARGO_PKG_VERSION.",
            manifest_path.display()
        ));
    }
    env::var("CARGO_PKG_VERSION").unwrap()
}

fn parse_product_version(content: &str) -> ProductVersionLookup {
    let mut scanner = TomlScanner::new(content);
    let mut current_table: Vec<String> = Vec::new();
    let mut result = ProductVersionLookup {
        version: None,
        saw_greptime_metadata: false,
    };

    while !scanner.is_eof() {
        scanner.skip_ws_and_comments();
        if scanner.is_eof() {
            break;
        }
        let start_pos = scanner.pos;
        if scanner.peek() == Some(b'[') {
            if let Some(table) = scanner.parse_table_header() {
                if table.len() == 3 && is_path_prefix(&table) {
                    result.saw_greptime_metadata = true;
                }
                current_table = table;
            } else {
                scanner.skip_to_eol();
            }
            continue;
        }

        if let Some(key) = scanner.parse_dotted_key() {
            scanner.skip_inline_ws();
            if scanner.consume_byte(b'=') {
                scanner.skip_inline_ws();
                let mut full_path = current_table.clone();
                full_path.extend(key);
                scanner.visit_value(&full_path, &mut result);
                continue;
            }
        }
        if scanner.pos == start_pos {
            scanner.skip_to_eol();
        }
    }

    result
}

fn is_path_prefix(path: &[String]) -> bool {
    path.len() <= PRODUCT_VERSION_PATH.len()
        && path
            .iter()
            .zip(PRODUCT_VERSION_PATH)
            .all(|(segment, expected)| segment == expected)
}

struct TomlScanner<'a> {
    src: &'a str,
    pos: usize,
}

impl<'a> TomlScanner<'a> {
    fn new(src: &'a str) -> Self {
        Self { src, pos: 0 }
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.src.len()
    }

    fn rest(&self) -> &'a str {
        &self.src[self.pos..]
    }

    fn peek(&self) -> Option<u8> {
        self.src.as_bytes().get(self.pos).copied()
    }

    fn starts_with(&self, prefix: &str) -> bool {
        self.rest().starts_with(prefix)
    }

    fn consume_byte(&mut self, expected: u8) -> bool {
        if self.peek() == Some(expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn skip_inline_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t')) {
            self.pos += 1;
        }
    }

    fn skip_to_eol(&mut self) {
        while let Some(b) = self.peek() {
            self.pos += 1;
            if b == b'\n' {
                break;
            }
        }
    }

    fn skip_ws_and_comments(&mut self) {
        loop {
            while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
                self.pos += 1;
            }
            if self.peek() == Some(b'#') {
                self.skip_to_eol();
            } else {
                break;
            }
        }
    }

    fn parse_table_header(&mut self) -> Option<Vec<String>> {
        let is_array = self.starts_with("[[");
        self.pos += if is_array { 2 } else { 1 };
        self.skip_inline_ws();
        let path = self.parse_dotted_key()?;
        self.skip_inline_ws();
        if is_array {
            if !self.starts_with("]]") {
                return None;
            }
            self.pos += 2;
        } else if !self.consume_byte(b']') {
            return None;
        }
        Some(path)
    }

    fn parse_dotted_key(&mut self) -> Option<Vec<String>> {
        let mut segments = vec![self.parse_key_segment()?];
        loop {
            self.skip_inline_ws();
            if !self.consume_byte(b'.') {
                break;
            }
            self.skip_inline_ws();
            segments.push(self.parse_key_segment()?);
        }
        Some(segments)
    }

    fn parse_key_segment(&mut self) -> Option<String> {
        match self.peek()? {
            b'"' => self.parse_basic_string(),
            b'\'' => self.parse_literal_string(),
            _ => {
                let start = self.pos;
                while let Some(b) = self.peek() {
                    if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
                        self.pos += 1;
                    } else {
                        break;
                    }
                }
                (self.pos > start).then(|| self.src[start..self.pos].to_string())
            }
        }
    }

    fn visit_value(&mut self, full_path: &[String], result: &mut ProductVersionLookup) {
        if full_path.len() >= 3 && is_path_prefix(&full_path[..3]) {
            result.saw_greptime_metadata = true;
        }
        if full_path == PRODUCT_VERSION_PATH {
            if let Some(value) = self.parse_string() {
                result.version = Some(value);
            } else {
                self.skip_value();
            }
            return;
        }
        if full_path.len() < PRODUCT_VERSION_PATH.len()
            && is_path_prefix(full_path)
            && self.peek() == Some(b'{')
        {
            self.parse_inline_table(full_path, result);
            return;
        }
        self.skip_value();
    }

    fn parse_inline_table(&mut self, prefix: &[String], result: &mut ProductVersionLookup) {
        if !self.consume_byte(b'{') {
            return;
        }
        loop {
            self.skip_inline_ws();
            if self.is_eof() || self.consume_byte(b'}') {
                break;
            }
            let start_pos = self.pos;
            if let Some(key) = self.parse_dotted_key() {
                self.skip_inline_ws();
                if self.consume_byte(b'=') {
                    self.skip_inline_ws();
                    let mut full_path = prefix.to_vec();
                    full_path.extend(key);
                    self.visit_value(&full_path, result);
                }
            }
            self.skip_inline_ws();
            if self.consume_byte(b',') {
                continue;
            }
            if self.consume_byte(b'}') || self.pos == start_pos {
                break;
            }
        }
    }

    fn skip_value(&mut self) {
        match self.peek() {
            Some(b'"' | b'\'') => {
                let _ = self.parse_string();
            }
            Some(b'[') => self.skip_array(),
            Some(b'{') => self.skip_inline_table(),
            _ => {
                while let Some(b) = self.peek() {
                    if matches!(b, b'\n' | b'\r' | b'#' | b',' | b']' | b'}') {
                        break;
                    }
                    self.pos += 1;
                }
            }
        }
    }

    fn skip_array(&mut self) {
        self.pos += 1;
        loop {
            self.skip_ws_and_comments();
            if self.is_eof() || self.consume_byte(b']') {
                break;
            }
            let start_pos = self.pos;
            self.skip_value();
            self.skip_ws_and_comments();
            let _ = self.consume_byte(b',');
            if self.pos == start_pos {
                self.pos += 1;
            }
        }
    }

    fn skip_inline_table(&mut self) {
        self.pos += 1;
        loop {
            self.skip_inline_ws();
            if self.is_eof() || self.consume_byte(b'}') {
                break;
            }
            let start_pos = self.pos;
            if self.parse_dotted_key().is_some() {
                self.skip_inline_ws();
                if self.consume_byte(b'=') {
                    self.skip_inline_ws();
                    self.skip_value();
                }
            }
            self.skip_inline_ws();
            if self.consume_byte(b',') {
                continue;
            }
            if self.consume_byte(b'}') || self.pos == start_pos {
                break;
            }
        }
    }

    fn parse_string(&mut self) -> Option<String> {
        if self.starts_with("\"\"\"") {
            self.parse_multiline_basic_string()
        } else if self.starts_with("'''") {
            self.parse_multiline_literal_string()
        } else if self.peek() == Some(b'"') {
            self.parse_basic_string()
        } else if self.peek() == Some(b'\'') {
            self.parse_literal_string()
        } else {
            None
        }
    }

    fn parse_basic_string(&mut self) -> Option<String> {
        if !self.consume_byte(b'"') {
            return None;
        }
        let mut out = String::new();
        while let Some(ch) = self.next_char() {
            match ch {
                '"' => return Some(out),
                '\\' => out.push(self.parse_escape()?),
                '\n' | '\r' => return None,
                other => out.push(other),
            }
        }
        None
    }

    fn parse_literal_string(&mut self) -> Option<String> {
        if !self.consume_byte(b'\'') {
            return None;
        }
        let start = self.pos;
        while let Some(ch) = self.next_char() {
            match ch {
                '\'' => return Some(self.src[start..self.pos - 1].to_string()),
                '\n' | '\r' => return None,
                _ => {}
            }
        }
        None
    }

    fn parse_multiline_basic_string(&mut self) -> Option<String> {
        if !self.starts_with("\"\"\"") {
            return None;
        }
        self.pos += 3;
        self.trim_leading_newline();
        let mut out = String::new();
        while !self.is_eof() {
            if self.starts_with("\"\"\"") {
                self.pos += 3;
                // TOML allows one or two extra quotes immediately before closing delimiter.
                while self.consume_byte(b'"') {
                    out.push('"');
                }
                return Some(out);
            }
            match self.next_char()? {
                '\\' => {
                    if self.skip_line_ending_backslash() {
                        continue;
                    }
                    out.push(self.parse_escape()?);
                }
                other => out.push(other),
            }
        }
        None
    }

    fn parse_multiline_literal_string(&mut self) -> Option<String> {
        if !self.starts_with("'''") {
            return None;
        }
        self.pos += 3;
        self.trim_leading_newline();
        let start = self.pos;
        while !self.is_eof() {
            if self.starts_with("'''") {
                let end = self.pos;
                self.pos += 3;
                let mut out = self.src[start..end].to_string();
                while self.consume_byte(b'\'') {
                    out.push('\'');
                }
                return Some(out);
            }
            self.next_char()?;
        }
        None
    }

    fn trim_leading_newline(&mut self) {
        if self.starts_with("\r\n") {
            self.pos += 2;
        } else {
            let _ = self.consume_byte(b'\n');
        }
    }

    fn skip_line_ending_backslash(&mut self) -> bool {
        let saved = self.pos;
        while matches!(self.peek(), Some(b' ' | b'\t')) {
            self.pos += 1;
        }
        if matches!(self.peek(), Some(b'\r' | b'\n')) {
            while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
                self.pos += 1;
            }
            true
        } else {
            self.pos = saved;
            false
        }
    }

    fn parse_escape(&mut self) -> Option<char> {
        match self.next_char()? {
            'b' => Some('\u{0008}'),
            't' => Some('\t'),
            'n' => Some('\n'),
            'f' => Some('\u{000C}'),
            'r' => Some('\r'),
            '"' => Some('"'),
            '\\' => Some('\\'),
            'u' => self.parse_unicode_escape(4),
            'U' => self.parse_unicode_escape(8),
            _ => None,
        }
    }

    fn parse_unicode_escape(&mut self, digits: usize) -> Option<char> {
        let hex = self.rest().get(..digits)?;
        if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        self.pos += digits;
        u32::from_str_radix(hex, 16).ok().and_then(char::from_u32)
    }

    fn next_char(&mut self) -> Option<char> {
        let ch = self.rest().chars().next()?;
        self.pos += ch.len_utf8();
        Some(ch)
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_standard_table_and_literal_string() {
        let toml = r#"
[workspace]
members = ["src/a"]

[workspace.metadata.greptime]
product_version = '1.2.3-ent' # trailing comment
"#;
        assert_eq!(
            parse_product_version(toml),
            ProductVersionLookup {
                version: Some("1.2.3-ent".to_string()),
                saw_greptime_metadata: true,
            }
        );
    }

    #[test]
    fn test_dotted_keys_and_inline_tables() {
        let dotted = r#"
[workspace.metadata]
greptime.product_version = "2.0.0"
"#;
        assert_eq!(
            parse_product_version(dotted).version.as_deref(),
            Some("2.0.0")
        );

        let inline = r#"
[workspace.metadata]
greptime = { other = [1, 2], product_version = "2.1.0" }
"#;
        assert_eq!(
            parse_product_version(inline).version.as_deref(),
            Some("2.1.0")
        );

        let nested_inline = r#"
[workspace]
metadata = { greptime = { product_version = "2.2.0" } }
"#;
        assert_eq!(
            parse_product_version(nested_inline).version.as_deref(),
            Some("2.2.0")
        );

        let top_level = r#"
workspace.metadata.greptime.product_version = "2.3.0"
"#;
        assert_eq!(
            parse_product_version(top_level).version.as_deref(),
            Some("2.3.0")
        );
    }

    #[test]
    fn test_escaped_and_multiline_strings() {
        let escaped = r#"
[workspace.metadata.greptime]
product_version = "1.0.0-\"beta\"\\1\u002B"
"#;
        assert_eq!(
            parse_product_version(escaped).version.as_deref(),
            Some("1.0.0-\"beta\"\\1+")
        );

        let ml_basic = r#"
[workspace.metadata.greptime]
product_version = """
1.0.0-\
rc1"""
"#;
        assert_eq!(
            parse_product_version(ml_basic).version.as_deref(),
            Some("1.0.0-rc1")
        );

        let ml_literal = r#"
[workspace.metadata.greptime]
product_version = '''
1.0.0-lit'''
"#;
        assert_eq!(
            parse_product_version(ml_literal).version.as_deref(),
            Some("1.0.0-lit")
        );
    }

    #[test]
    fn test_ignores_fake_headers_in_strings_and_warns_on_missing_version() {
        let fake_header = r#"
[package]
description = """
[workspace.metadata.greptime]
product_version = "9.9.9"
"""
"#;
        assert_eq!(
            parse_product_version(fake_header),
            ProductVersionLookup {
                version: None,
                saw_greptime_metadata: false,
            }
        );

        let malformed = r#"
[workspace.metadata.greptime]
product_version = 123
"#;
        assert_eq!(
            parse_product_version(malformed),
            ProductVersionLookup {
                version: None,
                saw_greptime_metadata: true,
            }
        );
    }
}
