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

use lazy_static::lazy_static;
use prometheus::{GaugeVec, register_gauge_vec};
use store_api::metrics::REGION_LABEL;
use store_api::storage::RegionId;

lazy_static! {
    /// Share of a live region's visible sample SST files that already sit in
    /// level 1. A region without a visible sample file reports 1.
    pub(crate) static ref REGION_COMPACTION_PROGRESS: GaugeVec = register_gauge_vec!(
        "greptime_mito_region_compaction_progress",
        "Share of a mito region's visible sample SST files already at level 1; 1 for an empty region",
        &[REGION_LABEL]
    ).unwrap();
}

/// Publishes the file-count progress of `region_id`.
pub(crate) fn set_region_compaction_progress(region_id: RegionId, progress: f64) {
    let region_id = region_id.as_u64().to_string();
    REGION_COMPACTION_PROGRESS
        .with_label_values(&[region_id.as_str()])
        .set(progress);
}

/// Removes the per-region series. Idempotent.
pub(crate) fn remove_region_compaction_progress(region_id: RegionId) {
    let region_id = region_id.as_u64().to_string();
    let _ = REGION_COMPACTION_PROGRESS.remove_label_values(&[region_id.as_str()]);
}

#[cfg(test)]
pub(crate) mod tests {
    use prometheus::core::Collector;

    use super::*;

    /// Looks up a sample without creating a series. Region ids must be unique per test.
    pub(crate) fn progress_metric_sample(region_id: RegionId) -> Option<f64> {
        let label = region_id.as_u64().to_string();
        let samples: Vec<_> = REGION_COMPACTION_PROGRESS
            .collect()
            .into_iter()
            .flat_map(|family| family.get_metric().to_vec())
            .filter(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|pair| pair.name() == REGION_LABEL && pair.value() == label)
            })
            .collect();
        assert!(samples.len() <= 1);
        samples
            .first()
            .map(|metric| metric.get_gauge().as_ref().unwrap().value())
    }

    #[test]
    fn progress_metric_removal_is_idempotent() {
        let id = RegionId::new(u32::MAX, 60);
        remove_region_compaction_progress(id);
        set_region_compaction_progress(id, 0.5);
        assert_eq!(Some(0.5), progress_metric_sample(id));
        remove_region_compaction_progress(id);
        assert_eq!(None, progress_metric_sample(id));
        remove_region_compaction_progress(id);
        assert_eq!(None, progress_metric_sample(id));
    }
}
