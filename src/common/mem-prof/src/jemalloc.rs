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

mod error;

use std::ffi::{CString, c_char};
use std::io::BufReader;
use std::path::PathBuf;

use error::{
    ActivateProfSnafu, BuildTempPathSnafu, DeactivateProfSnafu, DumpProfileDataSnafu,
    EnableBackgroundThreadsSnafu, OpenTempFileSnafu, ProfilingNotEnabledSnafu,
    ReadOptBackgroundThreadSnafu, ReadOptProfSnafu, ReadProfActiveSnafu,
};
use jemalloc_pprof_mappings::MAPPINGS;
use jemalloc_pprof_utils::{FlamegraphOptions, StackProfile, parse_jeheap};
use snafu::{ResultExt, ensure};
use tikv_jemalloc_ctl::{background_thread, opt};
use tokio::io::AsyncReadExt;

use crate::error::{FlamegraphSnafu, ParseJeHeapSnafu, Result};

const PROF_DUMP: &[u8] = b"prof.dump\0";
const OPT_PROF: &[u8] = b"opt.prof\0";
const PROF_ACTIVE: &[u8] = b"prof.active\0";
const PROF_GDUMP: &[u8] = b"prof.gdump\0";

pub async fn dump_profile() -> Result<Vec<u8>> {
    ensure!(is_prof_enabled()?, ProfilingNotEnabledSnafu);
    let tmp_path = tempfile::tempdir().map_err(|_| {
        BuildTempPathSnafu {
            path: std::env::temp_dir(),
        }
        .build()
    })?;

    let mut path_buf = PathBuf::from(tmp_path.path());
    path_buf.push("greptimedb.hprof");

    let path = path_buf
        .to_str()
        .ok_or_else(|| BuildTempPathSnafu { path: &path_buf }.build())?
        .to_string();

    let mut bytes = CString::new(path.as_str())
        .map_err(|_| BuildTempPathSnafu { path: &path_buf }.build())?
        .into_bytes_with_nul();

    {
        // #safety: we always expect a valid temp file path to write profiling data to.
        let ptr = bytes.as_mut_ptr() as *mut c_char;
        unsafe {
            tikv_jemalloc_ctl::raw::write(PROF_DUMP, ptr)
                .context(DumpProfileDataSnafu { path: path_buf })?
        }
    }

    let mut f = tokio::fs::File::open(path.as_str())
        .await
        .context(OpenTempFileSnafu { path: &path })?;
    let mut buf = vec![];
    let _ = f
        .read_to_end(&mut buf)
        .await
        .context(OpenTempFileSnafu { path })?;
    Ok(buf)
}

async fn dump_profile_to_stack_profile() -> Result<StackProfile> {
    let profile = dump_profile().await?;
    let profile = BufReader::new(profile.as_slice());
    parse_jeheap(profile, MAPPINGS.as_deref()).context(ParseJeHeapSnafu)
}

pub async fn dump_pprof() -> Result<Vec<u8>> {
    let profile = dump_profile_to_stack_profile().await?;
    let pprof = profile.to_pprof(("inuse_space", "bytes"), ("space", "bytes"), None);
    Ok(pprof)
}

pub async fn dump_flamegraph() -> Result<Vec<u8>> {
    let profile = dump_profile_to_stack_profile().await?;
    let mut opts = FlamegraphOptions::default();
    opts.title = "inuse_space".to_string();
    opts.count_name = "bytes".to_string();
    let flamegraph = profile.to_flamegraph(&mut opts).context(FlamegraphSnafu)?;
    Ok(flamegraph)
}

/// Enables jemalloc background threads unless `MALLOC_CONF` turns them off, and returns
/// whether they are enabled.
///
/// Only a failure to create the first thread is returned as an error. That thread creates
/// the others later, and jemalloc reports their failures on stderr.
///
/// Without them an arena only purges its dirty pages while threads allocate from it, so
/// memory freed into arenas that then go idle stays resident indefinitely.
///
/// Call this after daemonizing: jemalloc disables background threads in a forked child.
pub fn enable_background_threads() -> Result<bool> {
    // jemalloc is built without background thread support on macOS.
    if cfg!(target_os = "macos") {
        return Ok(false);
    }

    let configured = std::env::var("MALLOC_CONF").is_ok_and(|conf| sets_background_thread(&conf));
    if configured && !opt::background_thread::read().context(ReadOptBackgroundThreadSnafu)? {
        return Ok(false);
    }

    let enabled = background_thread::write(true);
    if enabled.is_err() {
        // jemalloc keeps the flag set when it fails to create the thread, and application
        // threads leave decay purging to background threads while the flag is set.
        let _ = background_thread::write(false);
    }
    enabled.context(EnableBackgroundThreadsSnafu)?;
    Ok(true)
}

fn sets_background_thread(malloc_conf: &str) -> bool {
    malloc_conf
        .split(',')
        .any(|option| option.starts_with("background_thread:"))
}

pub fn activate_heap_profile() -> Result<()> {
    ensure!(is_prof_enabled()?, ProfilingNotEnabledSnafu);
    unsafe {
        tikv_jemalloc_ctl::raw::update(PROF_ACTIVE, true).context(ActivateProfSnafu)?;
    }
    Ok(())
}

pub fn deactivate_heap_profile() -> Result<()> {
    ensure!(is_prof_enabled()?, ProfilingNotEnabledSnafu);
    unsafe {
        tikv_jemalloc_ctl::raw::update(PROF_ACTIVE, false).context(DeactivateProfSnafu)?;
    }
    Ok(())
}

pub fn is_heap_profile_active() -> Result<bool> {
    unsafe { Ok(tikv_jemalloc_ctl::raw::read::<bool>(PROF_ACTIVE).context(ReadProfActiveSnafu)?) }
}

fn is_prof_enabled() -> Result<bool> {
    // safety: OPT_PROF variable, if present, is always a boolean value.
    Ok(unsafe { tikv_jemalloc_ctl::raw::read::<bool>(OPT_PROF).context(ReadOptProfSnafu)? })
}

pub fn set_gdump_active(active: bool) -> Result<()> {
    ensure!(is_prof_enabled()?, ProfilingNotEnabledSnafu);
    unsafe {
        tikv_jemalloc_ctl::raw::update(PROF_GDUMP, active).context(error::UpdateGdumpSnafu)?;
    }
    Ok(())
}

pub fn is_gdump_active() -> Result<bool> {
    // safety: PROF_GDUMP, if present, is a boolean value.
    unsafe { Ok(tikv_jemalloc_ctl::raw::read::<bool>(PROF_GDUMP).context(error::ReadGdumpSnafu)?) }
}

/// Symbolicate a jeheap format dump file and return a flamegraph.
///
/// This function takes the raw content of a jemalloc heap dump file,
/// parses it using `parse_jeheap`, and generates a flamegraph SVG.
///
/// The symbolication uses the current process's memory mappings.
pub fn symbolicate_jeheap(dump_content: &[u8]) -> Result<Vec<u8>> {
    let profile = BufReader::new(dump_content);
    let stack_profile = parse_jeheap(profile, MAPPINGS.as_deref()).context(ParseJeHeapSnafu)?;

    let mut opts = FlamegraphOptions::default();
    opts.title = "symbolicated_heap".to_string();
    opts.count_name = "bytes".to_string();
    let flamegraph = stack_profile
        .to_flamegraph(&mut opts)
        .context(FlamegraphSnafu)?;

    Ok(flamegraph)
}
