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

//! Standalone `RUSTC_WRAPPER` for tiered codegen and selective ThinLTO on release/nightly builds.
//!
//! Inspired by Databend's tiered ThinLTO build strategy:
//! - Tier 1 (hot data-plane workspace crates): `-C opt-level=3` (+ `-C linker-plugin-lto` when
//!   `GREPTIME_SELECTIVE_LTO=1`, default)
//! - Tier 2 (hot third-party compute/storage libraries): `-C opt-level=3 -C lto=no -C embed-bitcode=no`
//! - Tier 3 (cold control-plane, RPC, cloud SDKs, CLI): `-C opt-level=s -C lto=no -C embed-bitcode=no`
//!
//! Native ELF `.rlib` outputs from Tiers 2 and 3 skip LTO entirely and remain directly cacheable
//! by `sccache` (chained via `GREPTIME_INNER_WRAPPER`), while Tier 1 bitcode is linked by
//! rustc's bundled `ld.lld` with `--thinlto-cache-dir` for fast incremental relinks.
//!
//! Compile once with:
//!   `rustc --edition 2024 -O scripts/build/rustc_wrapper.rs -o target/rustc-wrapper`
//! Run unit tests with:
//!   `rustc --edition 2024 --test scripts/build/rustc_wrapper.rs -o /tmp/rustc-wrapper-test && /tmp/rustc-wrapper-test`

use std::env;
use std::ffi::OsString;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, ExitCode};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CrateTier {
    /// Core data-plane workspace crates: `-C opt-level=3` (+ ThinLTO bitcode when enabled).
    HotLto,
    /// Hot third-party libraries: `-C opt-level=3`, native ELF (no LTO bitcode).
    HotNative,
    /// Cold control-plane, protocols, SDKs, CLI: `-C opt-level=s`, native ELF (no LTO bitcode).
    ColdNative,
}

/// Workspace crates on the query/storage/ingest hot path that participate in ThinLTO.
const HOT_LTO_CRATES: &[&str] = &[
    "cmd",
    "common_base",
    "common_decimal",
    "common_function",
    "common_query",
    "common_recordbatch",
    "common_sketch",
    "common_time",
    "datatypes",
    "file_engine",
    "flow",
    "index",
    "log_query",
    "log_store",
    "metric_engine",
    "mito2",
    "mito_codec",
    "partition",
    "pipeline",
    "promql",
    "puffin",
    "query",
    "relational_engine",
    "sql",
    "store_api",
    "table",
];

/// Third-party crates on the hot path: compile at `-O3`, emit native ELF (no cross-crate LTO).
const HOT_NATIVE_PREFIXES: &[&str] = &[
    "ahash",
    "aho_corasick",
    "arrow",
    "bincode",
    "bitflags",
    "bytemuck",
    "bytes",
    "chrono",
    "crc32fast",
    "crossbeam",
    "dashmap",
    "datafusion",
    "datasketches",
    "fastbloom",
    "flate2",
    "fst",
    "fxhash",
    "hashbrown",
    "hyperloglogplus",
    "itertools",
    "jsonb",
    "lz4",
    "memchr",
    "miniz_oxide",
    "ordered_float",
    "parking_lot",
    "parquet",
    "postcard",
    "promql_parser",
    "prost",
    "rayon",
    "regex",
    "roaring",
    "rust_decimal",
    "serde_json",
    "simd_json",
    "smallvec",
    "snap",
    "sqlparser",
    "tikv_jemalloc",
    "twox_hash",
    "uddsketch_rs",
    "vrl",
    "zlib",
    "zstd",
];

fn classify_crate(crate_name: &str) -> CrateTier {
    if HOT_LTO_CRATES.contains(&crate_name) {
        return CrateTier::HotLto;
    }
    if HOT_NATIVE_PREFIXES.iter().any(|prefix| {
        crate_name == *prefix
            || crate_name
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('_') || rest.starts_with('-'))
    }) {
        return CrateTier::HotNative;
    }
    CrateTier::ColdNative
}

#[derive(Debug, Default)]
struct ParsedInvocation {
    crate_name: Option<String>,
    is_bin: bool,
    is_proc_macro: bool,
    is_check_only: bool,
    is_probe: bool,
    has_opt_level: bool,
    opt_level_is_zero: bool,
}

fn parse_invocation(args: &[String]) -> ParsedInvocation {
    let mut info = ParsedInvocation::default();
    let mut iter = args.iter().peekable();
    let mut has_emit_link_or_obj = false;
    let mut has_emit_metadata = false;

    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--crate-name" => {
                if let Some(name) = iter.next() {
                    info.crate_name = Some(name.clone());
                }
            }
            "--crate-type" => {
                if let Some(kind) = iter.next() {
                    match kind.as_str() {
                        "bin" => info.is_bin = true,
                        "proc-macro" => info.is_proc_macro = true,
                        _ => {}
                    }
                }
            }
            "-vV" | "--version" | "--print" => {
                info.is_probe = true;
            }
            "-C" => {
                if let Some(val) = iter.next()
                    && let Some(level) = val.strip_prefix("opt-level=")
                {
                    info.has_opt_level = true;
                    info.opt_level_is_zero = level == "0";
                }
            }
            _ => {
                if let Some(val) = arg.strip_prefix("-Copt-level=") {
                    info.has_opt_level = true;
                    info.opt_level_is_zero = val == "0";
                } else if let Some(kind) = arg.strip_prefix("--crate-type=") {
                    match kind {
                        "bin" => info.is_bin = true,
                        "proc-macro" => info.is_proc_macro = true,
                        _ => {}
                    }
                } else if let Some(emits) = arg.strip_prefix("--emit=") {
                    for part in emits.split(',') {
                        match part {
                            "metadata" => has_emit_metadata = true,
                            "link" | "obj" | "llvm-bc" | "llvm-ir" | "asm" => {
                                has_emit_link_or_obj = true;
                            }
                            _ => {}
                        }
                    }
                } else if arg.starts_with("--print=") {
                    info.is_probe = true;
                }
            }
        }
    }

    info.is_check_only = has_emit_metadata && !has_emit_link_or_obj;
    info
}

fn is_codegen_override_flag(flag: &str) -> bool {
    flag.starts_with("opt-level=")
        || flag == "lto"
        || flag.starts_with("lto=")
        || flag.starts_with("embed-bitcode=")
        || flag.starts_with("linker-plugin-lto")
}

fn is_linker_selection_flag(flag: &str) -> bool {
    flag.strip_prefix("link-arg=")
        .is_some_and(|arg| arg.starts_with("-fuse-ld=") || arg.starts_with("--ld-path="))
}

struct WrapperConfig {
    enabled: bool,
    selective_lto: bool,
    lld_path: Option<PathBuf>,
    thinlto_cache_dir: Option<PathBuf>,
    thinlto_jobs: Option<String>,
    cold_opt_level: String,
    lto_bins: Vec<String>,
}

impl WrapperConfig {
    fn from_env() -> Self {
        let enabled = env::var("GREPTIME_TIERED_BUILD")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let selective_lto = env::var("GREPTIME_SELECTIVE_LTO")
            .map(|v| !(v == "0" || v.eq_ignore_ascii_case("false")))
            .unwrap_or(true);
        let lld_path = env::var("GREPTIME_LLD_PATH")
            .ok()
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let thinlto_cache_dir = env::var("GREPTIME_THINLTO_CACHE_DIR")
            .ok()
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let thinlto_jobs = env::var("GREPTIME_THINLTO_JOBS")
            .ok()
            .filter(|v| !v.is_empty());
        let cold_opt_level = env::var("GREPTIME_COLD_OPT_LEVEL")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "s".to_string());
        let lto_bins = env::var("GREPTIME_LTO_BINS")
            .ok()
            .filter(|v| !v.is_empty())
            .map(|v| v.split(',').map(|s| s.trim().to_string()).collect())
            .unwrap_or_else(|| vec!["greptime".to_string()]);

        Self {
            enabled,
            selective_lto,
            lld_path,
            thinlto_cache_dir,
            thinlto_jobs,
            cold_opt_level,
            lto_bins,
        }
    }
}

fn strip_codegen_flags(args: &[String], should_strip: impl Fn(&str) -> bool) -> Vec<String> {
    let mut out = Vec::with_capacity(args.len() + 12);
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == "-C" {
            if let Some(next) = iter.next() {
                if !should_strip(next) {
                    out.push(arg.clone());
                    out.push(next.clone());
                }
            } else {
                out.push(arg.clone());
            }
            continue;
        }
        if arg.strip_prefix("-C").is_some_and(&should_strip) {
            continue;
        }
        out.push(arg.clone());
    }
    out
}

fn append_bin_flags(out: &mut Vec<String>, crate_name: &str, cfg: &WrapperConfig) {
    out.extend(["-C".into(), "opt-level=3".into()]);
    if !cfg.selective_lto {
        out.extend(["-C".into(), "lto=no".into()]);
        return;
    }

    let is_main_lto_bin = cfg.lto_bins.iter().any(|b| b == crate_name);
    out.extend(["-C".into(), "linker-plugin-lto".into()]);
    if let Some(lld_path) = &cfg.lld_path {
        out.push("-C".into());
        out.push(format!("link-arg=--ld-path={}", lld_path.display()));
    } else {
        out.extend(["-C".into(), "link-arg=-fuse-ld=lld".into()]);
    }

    if is_main_lto_bin {
        if let Some(cache_dir) = &cfg.thinlto_cache_dir {
            let _ = fs::create_dir_all(cache_dir);
            out.push("-C".into());
            out.push(format!(
                "link-arg=-Wl,--thinlto-cache-dir={}",
                cache_dir.display()
            ));
        }
        if let Some(jobs) = &cfg.thinlto_jobs {
            out.push("-C".into());
            out.push(format!("link-arg=-Wl,--thinlto-jobs={jobs}"));
        }
    } else {
        // Auxiliary tools linked against the engine do not need full LTO optimization.
        out.push("-C".into());
        out.push("link-arg=-Wl,--lto-O0".into());
    }
}

fn append_lib_tier_flags(out: &mut Vec<String>, tier: CrateTier, cfg: &WrapperConfig) {
    match tier {
        CrateTier::HotLto if cfg.selective_lto => out.extend([
            "-C".into(),
            "opt-level=3".into(),
            "-C".into(),
            "linker-plugin-lto".into(),
            "-C".into(),
            "embed-bitcode=yes".into(),
        ]),
        CrateTier::HotLto | CrateTier::HotNative => out.extend([
            "-C".into(),
            "opt-level=3".into(),
            "-C".into(),
            "lto=no".into(),
            "-C".into(),
            "embed-bitcode=no".into(),
        ]),
        CrateTier::ColdNative => out.extend([
            "-C".into(),
            format!("opt-level={}", cfg.cold_opt_level),
            "-C".into(),
            "lto=no".into(),
            "-C".into(),
            "embed-bitcode=no".into(),
        ]),
    }
}

fn rewrite_args(args: &[String], cfg: &WrapperConfig) -> Vec<String> {
    if !cfg.enabled {
        return args.to_vec();
    }

    let info = parse_invocation(args);
    let Some(crate_name) = info.crate_name.as_deref() else {
        return args.to_vec();
    };

    // Never touch rustc probes, `cargo check`, proc-macros, build scripts, or unoptimized dev builds.
    if info.is_probe
        || info.is_check_only
        || info.is_proc_macro
        || crate_name == "build_script_build"
        || crate_name.starts_with("build_script_")
        || !info.has_opt_level
        || info.opt_level_is_zero
    {
        return args.to_vec();
    }

    let mut out = if info.is_bin && cfg.selective_lto {
        strip_codegen_flags(args, |flag| {
            is_codegen_override_flag(flag) || is_linker_selection_flag(flag)
        })
    } else {
        strip_codegen_flags(args, is_codegen_override_flag)
    };
    if info.is_bin {
        append_bin_flags(&mut out, crate_name, cfg);
    } else {
        append_lib_tier_flags(&mut out, classify_crate(crate_name), cfg);
    }
    out
}

fn main() -> ExitCode {
    let raw_args: Vec<OsString> = env::args_os().skip(1).collect();
    if raw_args.is_empty() {
        eprintln!("usage: rustc-wrapper <rustc> [args...]");
        return ExitCode::from(2);
    }

    let rustc = &raw_args[0];
    let str_args: Vec<String> = raw_args[1..]
        .iter()
        .map(|s| s.to_string_lossy().into_owned())
        .collect();

    let cfg = WrapperConfig::from_env();
    let rewritten = rewrite_args(&str_args, &cfg);

    let mut cmd = if let Ok(inner) = env::var("GREPTIME_INNER_WRAPPER")
        && !inner.is_empty()
    {
        let mut c = Command::new(inner);
        c.arg(rustc);
        c
    } else {
        Command::new(rustc)
    };
    cmd.args(&rewritten);

    match cmd.status() {
        Ok(status) => ExitCode::from(status.code().unwrap_or(1) as u8),
        Err(err) => {
            eprintln!("rustc-wrapper failed to execute {:?}: {err}", rustc);
            ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_cfg() -> WrapperConfig {
        WrapperConfig {
            enabled: true,
            selective_lto: true,
            lld_path: Some(PathBuf::from("/rustlib/gcc-ld/ld.lld")),
            thinlto_cache_dir: Some(PathBuf::from("/tmp/thinlto-cache")),
            thinlto_jobs: Some("8".to_string()),
            cold_opt_level: "s".to_string(),
            lto_bins: vec!["greptime".to_string()],
        }
    }

    #[test]
    fn test_crate_classification() {
        assert_eq!(classify_crate("mito2"), CrateTier::HotLto);
        assert_eq!(classify_crate("query"), CrateTier::HotLto);
        assert_eq!(classify_crate("promql"), CrateTier::HotLto);
        assert_eq!(classify_crate("datatypes"), CrateTier::HotLto);

        assert_eq!(classify_crate("arrow_array"), CrateTier::HotNative);
        assert_eq!(
            classify_crate("datafusion_physical_plan"),
            CrateTier::HotNative
        );
        assert_eq!(classify_crate("parquet"), CrateTier::HotNative);
        assert_eq!(classify_crate("zstd_sys"), CrateTier::HotNative);

        assert_eq!(classify_crate("opendal_core"), CrateTier::ColdNative);
        assert_eq!(classify_crate("tonic"), CrateTier::ColdNative);
        assert_eq!(classify_crate("meta_srv"), CrateTier::ColdNative);
        assert_eq!(classify_crate("servers"), CrateTier::ColdNative);
        assert_eq!(classify_crate("cli"), CrateTier::ColdNative);
    }

    #[test]
    fn test_passthrough_check_and_dev() {
        let cfg = test_cfg();
        let check_args = vec![
            "--crate-name".into(),
            "mito2".into(),
            "--crate-type".into(),
            "lib".into(),
            "--emit=dep-info,metadata".into(),
            "-C".into(),
            "opt-level=3".into(),
        ];
        assert_eq!(rewrite_args(&check_args, &cfg), check_args);

        let dev_args = vec![
            "--crate-name".into(),
            "mito2".into(),
            "--crate-type".into(),
            "lib".into(),
            "--emit=dep-info,metadata,link".into(),
        ];
        assert_eq!(rewrite_args(&dev_args, &cfg), dev_args);
    }

    #[test]
    fn test_tiered_release_rewriting() {
        let cfg = test_cfg();
        let cold = vec![
            "--crate-name".into(),
            "tonic".into(),
            "--crate-type".into(),
            "lib".into(),
            "--emit=dep-info,metadata,link".into(),
            "-C".into(),
            "opt-level=3".into(),
            "-C".into(),
            "embed-bitcode=yes".into(),
        ];
        let cold_out = rewrite_args(&cold, &cfg);
        assert!(cold_out.contains(&"opt-level=s".to_string()));
        assert!(cold_out.contains(&"lto=no".to_string()));
        assert!(cold_out.contains(&"embed-bitcode=no".to_string()));
        assert!(!cold_out.contains(&"opt-level=3".to_string()));

        let hot_lto = vec![
            "--crate-name".into(),
            "mito2".into(),
            "--crate-type".into(),
            "lib".into(),
            "--emit=dep-info,metadata,link".into(),
            "-C".into(),
            "opt-level=3".into(),
        ];
        let hot_out = rewrite_args(&hot_lto, &cfg);
        assert!(hot_out.contains(&"opt-level=3".to_string()));
        assert!(hot_out.contains(&"linker-plugin-lto".to_string()));
        assert!(hot_out.contains(&"embed-bitcode=yes".to_string()));

        let mut no_lto_cfg = test_cfg();
        no_lto_cfg.selective_lto = false;
        let hot_no_lto = rewrite_args(&hot_lto, &no_lto_cfg);
        assert!(hot_no_lto.contains(&"opt-level=3".to_string()));
        assert!(hot_no_lto.contains(&"lto=no".to_string()));
        assert!(!hot_no_lto.contains(&"linker-plugin-lto".to_string()));
    }

    #[test]
    fn test_bin_linking_strips_mold_and_uses_bundled_lld() {
        let cfg = test_cfg();
        let main_bin = vec![
            "--crate-name".into(),
            "greptime".into(),
            "--crate-type".into(),
            "bin".into(),
            "--emit=dep-info,link".into(),
            "-C".into(),
            "opt-level=3".into(),
            "-C".into(),
            "lto=thin".into(),
            "-C".into(),
            "link-arg=--ld-path=/usr/local/bin/mold".into(),
        ];
        let main_out = rewrite_args(&main_bin, &cfg);
        assert!(!main_out.contains(&"link-arg=--ld-path=/usr/local/bin/mold".to_string()));
        assert!(main_out.contains(&"link-arg=--ld-path=/rustlib/gcc-ld/ld.lld".to_string()));
        assert!(
            main_out.contains(&"link-arg=-Wl,--thinlto-cache-dir=/tmp/thinlto-cache".to_string())
        );
        assert!(main_out.contains(&"link-arg=-Wl,--thinlto-jobs=8".to_string()));
        assert!(!main_out.contains(&"link-arg=-Wl,--lto-O0".to_string()));

        let aux_bin = vec![
            "--crate-name".into(),
            "query_perf_fixture".into(),
            "--crate-type".into(),
            "bin".into(),
            "--emit=dep-info,link".into(),
            "-C".into(),
            "opt-level=3".into(),
        ];
        let aux_out = rewrite_args(&aux_bin, &cfg);
        assert!(aux_out.contains(&"link-arg=-Wl,--lto-O0".to_string()));
    }
}
