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

use common_telemetry::error;
use lazy_static::lazy_static;
use once_cell::sync::Lazy;
use prometheus::*;
use snafu::ResultExt;
use tikv_jemalloc_ctl::stats::{
    active_mib, allocated_mib, mapped_mib, metadata_mib, resident_mib, retained_mib,
};
use tikv_jemalloc_ctl::{epoch, epoch_mib, stats};

use crate::error::UpdateJemallocMetricsSnafu;

lazy_static! {
    pub static ref SYS_JEMALLOC_ALLOCATED: IntGauge = register_int_gauge!(
        "sys_jemalloc_allocated",
        "Total number of bytes allocated by the application."
    )
    .unwrap();
    pub static ref SYS_JEMALLOC_ACTIVE: IntGauge = register_int_gauge!(
        "sys_jemalloc_active",
        "Total number of bytes in active pages allocated by the application."
    )
    .unwrap();
    pub static ref SYS_JEMALLOC_METADATA: IntGauge = register_int_gauge!(
        "sys_jemalloc_metadata",
        "Total number of bytes dedicated to jemalloc metadata."
    )
    .unwrap();
    pub static ref SYS_JEMALLOC_RESIDENT: IntGauge = register_int_gauge!(
        "sys_jemalloc_resident",
        "Maximum number of bytes in physically resident data pages mapped by the allocator. An upper bound: untouched demand-zeroed pages are counted."
    )
    .unwrap();
    pub static ref SYS_JEMALLOC_MAPPED: IntGauge = register_int_gauge!(
        "sys_jemalloc_mapped",
        "Total number of bytes in active extents mapped by the allocator."
    )
    .unwrap();
    pub static ref SYS_JEMALLOC_RETAINED: IntGauge = register_int_gauge!(
        "sys_jemalloc_retained",
        "Total number of bytes in virtual memory mappings retained rather than returned to the operating system."
    )
    .unwrap();
}

pub static JEMALLOC_COLLECTOR: Lazy<Option<JemallocCollector>> = Lazy::new(|| {
    let collector = JemallocCollector::try_new()
        .map_err(|e| {
            error!(e; "Failed to retrieve jemalloc metrics");
            e
        })
        .ok();
    collector.inspect(|c| {
        if let Err(e) = c.update() {
            error!(e; "Failed to update jemalloc metrics");
        };
    })
});

pub struct JemallocCollector {
    epoch: epoch_mib,
    allocated: allocated_mib,
    active: active_mib,
    metadata: metadata_mib,
    resident: resident_mib,
    mapped: mapped_mib,
    retained: retained_mib,
}

impl JemallocCollector {
    pub(crate) fn try_new() -> crate::error::Result<Self> {
        Ok(Self {
            epoch: epoch::mib().context(UpdateJemallocMetricsSnafu)?,
            allocated: stats::allocated::mib().context(UpdateJemallocMetricsSnafu)?,
            active: stats::active::mib().context(UpdateJemallocMetricsSnafu)?,
            metadata: stats::metadata::mib().context(UpdateJemallocMetricsSnafu)?,
            resident: stats::resident::mib().context(UpdateJemallocMetricsSnafu)?,
            mapped: stats::mapped::mib().context(UpdateJemallocMetricsSnafu)?,
            retained: stats::retained::mib().context(UpdateJemallocMetricsSnafu)?,
        })
    }

    pub fn update(&self) -> crate::error::Result<()> {
        let _ = self.epoch.advance().context(UpdateJemallocMetricsSnafu)?;
        let allocated = self.allocated.read().context(UpdateJemallocMetricsSnafu)?;
        let active = self.active.read().context(UpdateJemallocMetricsSnafu)?;
        let metadata = self.metadata.read().context(UpdateJemallocMetricsSnafu)?;
        let resident = self.resident.read().context(UpdateJemallocMetricsSnafu)?;
        let mapped = self.mapped.read().context(UpdateJemallocMetricsSnafu)?;
        let retained = self.retained.read().context(UpdateJemallocMetricsSnafu)?;
        SYS_JEMALLOC_ALLOCATED.set(allocated as i64);
        SYS_JEMALLOC_ACTIVE.set(active as i64);
        SYS_JEMALLOC_METADATA.set(metadata as i64);
        SYS_JEMALLOC_RESIDENT.set(resident as i64);
        SYS_JEMALLOC_MAPPED.set(mapped as i64);
        SYS_JEMALLOC_RETAINED.set(retained as i64);
        Ok(())
    }
}
