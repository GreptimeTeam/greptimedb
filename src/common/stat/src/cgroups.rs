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

#![allow(dead_code)]

use std::fs::read_to_string;
use std::path::Path;

#[cfg(target_os = "linux")]
use nix::sys::{statfs, statfs::statfs};
use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{IntGauge, Opts};

const CGROUP_UNIFIED_MOUNTPOINT: &str = "/sys/fs/cgroup";

// cgroup v1 mounts each controller under its own subdirectory. The `cpu` and
// `cpuacct` controllers are usually co-mounted at `/sys/fs/cgroup/cpu,cpuacct`
// (systemd always does this), but they may also be mounted separately at
// `/sys/fs/cgroup/cpu` and `/sys/fs/cgroup/cpuacct` on non-systemd setups.
const CPU_CGROUP_V1_MOUNTPOINTS: [&str; 2] = ["/sys/fs/cgroup/cpu,cpuacct", "/sys/fs/cgroup/cpu"];
const CPUACCT_CGROUP_V1_MOUNTPOINTS: [&str; 2] =
    ["/sys/fs/cgroup/cpu,cpuacct", "/sys/fs/cgroup/cpuacct"];
const MEMORY_CGROUP_V1_MOUNTPOINT: &str = "/sys/fs/cgroup/memory";

const MEMORY_MAX_FILE_CGROUP_V2: &str = "memory.max";
const MEMORY_MAX_FILE_CGROUP_V1: &str = "memory.limit_in_bytes";
const MEMORY_USAGE_FILE_CGROUP_V2: &str = "memory.current";
const MEMORY_USAGE_FILE_CGROUP_V1: &str = "memory.usage_in_bytes";
const CPU_MAX_FILE_CGROUP_V2: &str = "cpu.max";
const CPU_QUOTA_FILE_CGROUP_V1: &str = "cpu.cfs_quota_us";
const CPU_PERIOD_FILE_CGROUP_V1: &str = "cpu.cfs_period_us";
const CPU_USAGE_FILE_CGROUP_V2: &str = "cpu.stat";
const CPUACCT_USAGE_FILE_CGROUP_V1: &str = "cpuacct.usage";

// `MAX_VALUE_CGROUP_V2` string in `/sys/fs/cgroup/cpu.max` and `/sys/fs/cgroup/memory.max` to indicate that the resource is unlimited.
const MAX_VALUE_CGROUP_V2: &str = "max";

// For cgroup v1, if the memory is unlimited, it will return a very large value(different from platform) that close to 2^63.
// For easier comparison, if the memory limit is larger than 1PB we consider it as unlimited.
const MAX_MEMORY_IN_BYTES: i64 = 1125899906842624; // 1PB

// For cgroup v1, `-1` in `cpu.cfs_quota_us` means the cpu quota is unlimited.
const CPU_QUOTA_UNLIMITED_CGROUP_V1: i64 = -1;

/// Get the limit of memory in bytes from cgroups filesystem.
///
/// - If the cgroup total memory is unset, return `None`.
/// - Return `None` if it fails to read the memory limit or not on linux.
pub fn get_memory_limit_from_cgroups() -> Option<i64> {
    #[cfg(target_os = "linux")]
    {
        let memory_limit = if is_cgroup_v2()? {
            // cgroup v2: read `/sys/fs/cgroup/memory.max` to get the memory limit.
            read_value_from_file(
                Path::new(CGROUP_UNIFIED_MOUNTPOINT).join(MEMORY_MAX_FILE_CGROUP_V2),
            )?
        } else {
            // cgroup v1: read `/sys/fs/cgroup/memory/memory.limit_in_bytes` to get the memory limit.
            read_value_from_file(
                Path::new(MEMORY_CGROUP_V1_MOUNTPOINT).join(MEMORY_MAX_FILE_CGROUP_V1),
            )?
        };

        // For cgroup v1, it will return a very large value(different from platform) if the memory is unset.
        // If memory limit exceeds 1PB(cgroup v1), consider it as unset.
        if memory_limit > MAX_MEMORY_IN_BYTES {
            return None;
        }
        Some(memory_limit)
    }

    #[cfg(not(target_os = "linux"))]
    None
}

/// Get the usage of memory in bytes from cgroups filesystem.
///
/// - Return `None` if it fails to read the memory usage or not on linux.
pub fn get_memory_usage_from_cgroups() -> Option<i64> {
    #[cfg(target_os = "linux")]
    {
        let usage = if is_cgroup_v2()? {
            // cgroup v2: read `/sys/fs/cgroup/memory.current` to get the memory usage.
            read_value_from_file(
                Path::new(CGROUP_UNIFIED_MOUNTPOINT).join(MEMORY_USAGE_FILE_CGROUP_V2),
            )?
        } else {
            // cgroup v1: read `/sys/fs/cgroup/memory/memory.usage_in_bytes` to get the memory usage.
            read_value_from_file(
                Path::new(MEMORY_CGROUP_V1_MOUNTPOINT).join(MEMORY_USAGE_FILE_CGROUP_V1),
            )?
        };
        Some(usage)
    }

    #[cfg(not(target_os = "linux"))]
    None
}

/// Get the limit of cpu in millicores from cgroups filesystem.
///
/// - If the cpu limit is unset, return `None`.
/// - Return `None` if it fails to read the cpu limit or not on linux.
pub fn get_cpu_limit_from_cgroups() -> Option<i64> {
    #[cfg(target_os = "linux")]
    if is_cgroup_v2()? {
        // cgroup v2: read `/sys/fs/cgroup/cpu.max` to get the cpu limit.
        get_cgroup_v2_cpu_limit(Path::new(CGROUP_UNIFIED_MOUNTPOINT).join(CPU_MAX_FILE_CGROUP_V2))
    } else {
        // cgroup v1: read `cpu.cfs_quota_us` and `cpu.cfs_period_us` to get the cpu limit.
        CPU_CGROUP_V1_MOUNTPOINTS
            .iter()
            .find_map(|mountpoint| get_cgroup_v1_cpu_limit(Path::new(mountpoint)))
    }

    #[cfg(not(target_os = "linux"))]
    None
}

/// Get the usage of cpu in microseconds from cgroups filesystem.
///
/// - Return `None` if it fails to read the cpu usage or not on linux.
pub fn get_cpu_usage_from_cgroups() -> Option<i64> {
    #[cfg(target_os = "linux")]
    if is_cgroup_v2()? {
        // In certain bare-metal environments, the `/sys/fs/cgroup/cpu.stat` file may be present and reflect system-wide CPU usage rather than container-specific metrics.
        // To ensure accurate collection of container-level CPU usage, verify the existence of the `/sys/fs/cgroup/memory.current` file.
        // The presence of this file typically indicates execution within a containerized environment, thereby validating the relevance of the collected CPU usage data.
        if !Path::new(CGROUP_UNIFIED_MOUNTPOINT)
            .join(MEMORY_USAGE_FILE_CGROUP_V2)
            .exists()
        {
            return None;
        }

        // Read `/sys/fs/cgroup/cpu.stat` to get `usage_usec`.
        let content =
            read_to_string(Path::new(CGROUP_UNIFIED_MOUNTPOINT).join(CPU_USAGE_FILE_CGROUP_V2))
                .ok()?;

        // Read the first line of the content. It will be like this: `usage_usec 447926`.
        let first_line = content.lines().next()?;
        let fields = first_line.split(' ').collect::<Vec<&str>>();
        if fields.len() != 2 {
            return None;
        }

        fields[1].trim().parse::<i64>().ok()
    } else {
        // cgroup v1: read `cpuacct.usage` from the `cpuacct` hierarchy, which is usually
        // co-mounted with `cpu` but may be mounted on its own.
        CPUACCT_CGROUP_V1_MOUNTPOINTS
            .iter()
            .find_map(|mountpoint| get_cgroup_v1_cpu_usage(Path::new(mountpoint)))
    }

    #[cfg(not(target_os = "linux"))]
    None
}

// Calculate the cpu usage in millicores from cgroups filesystem.
//
// - Return `0` if the current cpu usage is equal to the last cpu usage or the interval is 0.
pub(crate) fn calculate_cpu_usage(
    current_cpu_usage_usecs: i64,
    last_cpu_usage_usecs: i64,
    interval_milliseconds: i64,
) -> i64 {
    let diff = current_cpu_usage_usecs - last_cpu_usage_usecs;
    if diff > 0 && interval_milliseconds > 0 {
        ((diff as f64 / interval_milliseconds as f64).round() as i64).max(1)
    } else {
        0
    }
}

// Check whether the cgroup is v2.
// - Return `true` if the cgroup is v2, otherwise return `false`.
// - Return `None` if the detection fails or not on linux.
fn is_cgroup_v2() -> Option<bool> {
    #[cfg(target_os = "linux")]
    {
        let path = Path::new(CGROUP_UNIFIED_MOUNTPOINT);
        let fs_stat = statfs(path).ok()?;
        Some(fs_stat.filesystem_type() == statfs::CGROUP2_SUPER_MAGIC)
    }

    #[cfg(not(target_os = "linux"))]
    None
}

fn read_value_from_file<P: AsRef<Path>>(path: P) -> Option<i64> {
    let content = read_to_string(&path).ok()?;

    // If the content starts with "max", return `None`.
    if content.starts_with(MAX_VALUE_CGROUP_V2) {
        return None;
    }

    content.trim().parse::<i64>().ok()
}

fn get_cgroup_v2_cpu_limit<P: AsRef<Path>>(path: P) -> Option<i64> {
    let content = read_to_string(&path).ok()?;

    let fields = content.trim().split(' ').collect::<Vec<&str>>();
    if fields.len() != 2 {
        return None;
    }

    // If the cgroup cpu limit is unset, return `None`.
    let quota = fields[0].trim();
    if quota == MAX_VALUE_CGROUP_V2 {
        return None;
    }

    let quota = quota.parse::<i64>().ok()?;

    let period = fields[1].trim();
    let period = period.parse::<i64>().ok()?;

    // Return the cpu limit in millicores.
    (quota * 1000).checked_div(period)
}

fn get_cgroup_v1_cpu_limit<P: AsRef<Path>>(mountpoint: P) -> Option<i64> {
    // cgroup v1: read `cpu.cfs_quota_us` to get the cpu quota.
    let quota = read_value_from_file(mountpoint.as_ref().join(CPU_QUOTA_FILE_CGROUP_V1))?;

    // If the cpu quota is -1, it means the cpu limit is unset.
    if quota == CPU_QUOTA_UNLIMITED_CGROUP_V1 {
        return None;
    }

    // cgroup v1: read `cpu.cfs_period_us` to get the cpu period.
    let period = read_value_from_file(mountpoint.as_ref().join(CPU_PERIOD_FILE_CGROUP_V1))?;

    // Return the cpu limit in millicores.
    (quota * 1000).checked_div(period)
}

fn get_cgroup_v1_cpu_usage<P: AsRef<Path>>(mountpoint: P) -> Option<i64> {
    // cgroup v1: read `cpuacct.usage` to get the cpu usage in nanoseconds.
    let usage_ns = read_value_from_file(mountpoint.as_ref().join(CPUACCT_USAGE_FILE_CGROUP_V1))?;

    // `cpuacct.usage` is in nanoseconds; convert it to microseconds to keep it
    // consistent with the cgroup v2 `usage_usec` value.
    Some(usage_ns / 1000)
}

/// A collector that collects cgroups metrics.
#[derive(Debug)]
pub struct CgroupsMetricsCollector {
    descs: Vec<Desc>,
    memory_usage: IntGauge,
    cpu_usage: IntGauge,
}

impl Default for CgroupsMetricsCollector {
    fn default() -> Self {
        let mut descs = vec![];
        let cpu_usage = IntGauge::with_opts(Opts::new(
            "greptime_cgroups_cpu_usage_microseconds",
            "the current cpu usage in microseconds that collected from cgroups filesystem",
        ))
        .unwrap();
        descs.extend(cpu_usage.desc().into_iter().cloned());

        let memory_usage = IntGauge::with_opts(Opts::new(
            "greptime_cgroups_memory_usage_bytes",
            "the current memory usage that collected from cgroups filesystem",
        ))
        .unwrap();
        descs.extend(memory_usage.desc().into_iter().cloned());

        Self {
            descs,
            memory_usage,
            cpu_usage,
        }
    }
}

impl Collector for CgroupsMetricsCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        if let Some(cpu_usage) = get_cpu_usage_from_cgroups() {
            self.cpu_usage.set(cpu_usage);
        }

        if let Some(memory_usage) = get_memory_usage_from_cgroups() {
            self.memory_usage.set(memory_usage);
        }

        let mut mfs = Vec::with_capacity(self.descs.len());
        mfs.extend(self.cpu_usage.collect());
        mfs.extend(self.memory_usage.collect());
        mfs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_read_value_from_file() {
        assert_eq!(
            read_value_from_file(Path::new("testdata").join("memory.max")).unwrap(),
            100000
        );
        assert_eq!(
            read_value_from_file(Path::new("testdata").join("memory.max.unlimited")),
            None
        );
        assert_eq!(read_value_from_file(Path::new("non_existent_file")), None);
    }

    #[test]
    fn test_get_cgroup_v2_cpu_limit() {
        assert_eq!(
            get_cgroup_v2_cpu_limit(Path::new("testdata").join("cpu.max")).unwrap(),
            1500
        );
        assert_eq!(
            get_cgroup_v2_cpu_limit(Path::new("testdata").join("cpu.max.unlimited")),
            None
        );
        assert_eq!(
            get_cgroup_v2_cpu_limit(Path::new("testdata").join("cpu.max.zero_period")),
            None
        );
        assert_eq!(
            get_cgroup_v2_cpu_limit(Path::new("non_existent_file")),
            None
        );
    }

    #[test]
    fn test_get_cgroup_v1_cpu_limit() {
        assert_eq!(
            get_cgroup_v1_cpu_limit(Path::new("testdata").join("cpu.v1")).unwrap(),
            1500
        );
        assert_eq!(
            get_cgroup_v1_cpu_limit(Path::new("testdata").join("cpu.v1.unlimited")),
            None
        );
        assert_eq!(
            get_cgroup_v1_cpu_limit(Path::new("testdata").join("cpu.v1.zero_period")),
            None
        );
    }

    #[test]
    fn test_get_cgroup_v1_cpu_usage() {
        assert_eq!(
            get_cgroup_v1_cpu_usage(Path::new("testdata").join("cpuacct.v1")).unwrap(),
            1500000
        );
    }
}
