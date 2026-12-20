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

//! Per-region compaction progress gauge.

use std::sync::{Arc, Mutex, MutexGuard};

use lazy_static::lazy_static;
use prometheus::{GaugeVec, register_gauge_vec};
use store_api::metrics::REGION_LABEL;
use store_api::storage::RegionId;

/// Label value of the weighted sample and series index progress.
pub(crate) const KIND_OVERALL: &str = "overall";
/// Label value of the sample track progress.
pub(crate) const KIND_SAMPLE: &str = "sample";
/// Label value of the series index track progress.
pub(crate) const KIND_SERIES_INDEX: &str = "series_index";

lazy_static! {
    /// Share of a live region's SST bytes already in the converged layout.
    /// Series without a series index track never publish `kind="series_index"`.
    pub(crate) static ref REGION_COMPACTION_PROGRESS: GaugeVec = register_gauge_vec!(
        "greptime_mito_region_compaction_progress",
        "Share of a mito region's sample and series index bytes already in the converged compaction layout",
        &[REGION_LABEL, "kind"]
    ).unwrap();
}

/// Publication state shared by the clones of one region instance's guard.
#[derive(Debug, Default)]
struct MetricState {
    active: bool,
    /// Label values this instance wrote, so deactivation removes them.
    published: Vec<&'static str>,
}

/// Publishing guard of one region instance's progress gauge.
///
/// Clones share publication rights. Only the instance in the live map may
/// publish; a replacement revokes the old instance's rights before publishing
/// its own progress, so a late sample of a closed region cannot resurrect a
/// time series.
#[derive(Debug, Clone)]
pub(crate) struct RegionCompactionProgressMetric {
    region_id: RegionId,
    state: Arc<Mutex<MetricState>>,
}

impl RegionCompactionProgressMetric {
    pub(crate) fn new(region_id: RegionId) -> Self {
        Self {
            region_id,
            state: Arc::new(Mutex::new(MetricState::default())),
        }
    }

    fn lock(&self) -> MutexGuard<'_, MetricState> {
        // Metrics must keep working after an unrelated panic poisons the lock.
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// Grants publication to this instance. The caller publishes the first
    /// sample, so activation never emits a value the region has not computed.
    pub(crate) fn activate(&self) {
        self.lock().active = true;
    }

    /// Writes the progress of one sample when this instance may publish.
    pub(crate) fn publish(&self, overall: f64, sample: f64, series_index: Option<f64>) {
        let mut state = self.lock();
        if !state.active {
            return;
        }
        let region_id = self.region_id.as_u64().to_string();
        let mut published = Vec::with_capacity(3);
        for (kind, value) in [
            (KIND_OVERALL, Some(overall)),
            (KIND_SAMPLE, Some(sample)),
            (KIND_SERIES_INDEX, series_index),
        ] {
            let Some(value) = value.filter(|value| value.is_finite()) else {
                continue;
            };
            REGION_COMPACTION_PROGRESS
                .with_label_values(&[region_id.as_str(), kind])
                .set(value);
            published.push(kind);
        }
        // A series this sample no longer describes, such as the last series
        // index of a region, must disappear instead of keeping a stale value.
        let stale = std::mem::take(&mut state.published)
            .into_iter()
            .filter(|kind| !published.contains(kind))
            .collect::<Vec<_>>();
        for kind in stale {
            let _ = REGION_COMPACTION_PROGRESS.remove_label_values(&[region_id.as_str(), kind]);
        }
        state.published = published;
    }

    /// Stops publishing and removes every time series this instance wrote.
    /// Idempotent; a later `publish` of this instance becomes a no-op.
    pub(crate) fn deactivate(&self) {
        let mut state = self.lock();
        state.active = false;
        if state.published.is_empty() {
            return;
        }
        let region_id = self.region_id.as_u64().to_string();
        for kind in std::mem::take(&mut state.published) {
            let _ = REGION_COMPACTION_PROGRESS.remove_label_values(&[region_id.as_str(), kind]);
        }
    }
}
