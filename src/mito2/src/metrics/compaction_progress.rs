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

//! Per-region sample SST layout gauges.
//!
//! One gauge carries the derived progress, two carry the raw numbers it is
//! derived from, so an alert can use either a ratio or an absolute backlog
//! without a second scrape path.

use lazy_static::lazy_static;
use prometheus::{GaugeVec, IntGaugeVec, register_gauge_vec, register_int_gauge_vec};
use store_api::metrics::REGION_LABEL;
use store_api::storage::RegionId;

use crate::sst::file::{Level, MAX_LEVEL};

const LEVEL_LABEL: &str = "level";

lazy_static! {
    /// Share of a live region's visible sample SST bytes that already sit in
    /// level 1. A region without a visible sample byte reports 1.
    pub(crate) static ref REGION_COMPACTION_PROGRESS: GaugeVec = register_gauge_vec!(
        "greptime_mito_region_compaction_progress",
        "Share of a mito region's visible sample SST bytes already at level 1; 1 for an empty region",
        &[REGION_LABEL]
    ).unwrap();

    /// Number of visible sample SST files per level.
    pub(crate) static ref REGION_SST_FILES: IntGaugeVec = register_int_gauge_vec!(
        "greptime_mito_region_sst_files",
        "Number of visible sample SST files of a mito region by level",
        &[REGION_LABEL, LEVEL_LABEL]
    ).unwrap();

    /// Total size of the visible sample SST files per level.
    pub(crate) static ref REGION_SST_BYTES: IntGaugeVec = register_int_gauge_vec!(
        "greptime_mito_region_sst_bytes",
        "Total bytes of the visible sample SST files of a mito region by level",
        &[REGION_LABEL, LEVEL_LABEL]
    ).unwrap();
}

/// Publishes the byte progress of `region_id`.
pub(crate) fn set_region_compaction_progress(region_id: RegionId, progress: f64) {
    let region_id = region_id.as_u64().to_string();
    REGION_COMPACTION_PROGRESS
        .with_label_values(&[region_id.as_str()])
        .set(progress);
}

/// Publishes the file count and byte total of one level of `region_id`.
///
/// Both values are whole numbers, so they publish as integers; a count beyond
/// `i64::MAX` saturates rather than wrapping.
pub(crate) fn set_region_sst_layout(region_id: RegionId, level: Level, files: u64, bytes: u64) {
    let region_id = region_id.as_u64().to_string();
    let level = level.to_string();
    let labels = &[region_id.as_str(), level.as_str()];
    REGION_SST_FILES
        .with_label_values(labels)
        .set(saturating_i64(files));
    REGION_SST_BYTES
        .with_label_values(labels)
        .set(saturating_i64(bytes));
}

fn saturating_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// Removes every series these gauges own for the region. Idempotent.
pub(crate) fn remove_region_sst_layout_metrics(region_id: RegionId) {
    let region_id = region_id.as_u64().to_string();
    let _ = REGION_COMPACTION_PROGRESS.remove_label_values(&[region_id.as_str()]);
    for level in 0..MAX_LEVEL {
        let level = level.to_string();
        let labels = &[region_id.as_str(), level.as_str()];
        let _ = REGION_SST_FILES.remove_label_values(labels);
        let _ = REGION_SST_BYTES.remove_label_values(labels);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use prometheus::core::Collector;

    use super::*;

    /// Looks up a progress sample without creating a series.
    ///
    /// Region ids must be unique per test.
    pub(crate) fn progress_metric_sample(region_id: RegionId) -> Option<f64> {
        let label = region_id.as_u64().to_string();
        let samples: Vec<_> = REGION_COMPACTION_PROGRESS
            .collect()
            .into_iter()
            .flat_map(|family| family.get_metric().to_vec())
            .filter(|metric| has_region_label(metric.get_label(), &label))
            .collect();
        assert!(samples.len() <= 1);
        samples
            .first()
            .map(|metric| metric.get_gauge().as_ref().unwrap().value())
    }

    /// Looks up the `(files, bytes)` layout samples of one level without
    /// creating a series.
    pub(crate) fn layout_metric_sample(region_id: RegionId, level: Level) -> Option<(f64, f64)> {
        let region = region_id.as_u64().to_string();
        let level = level.to_string();
        let files = gauge_value(&REGION_SST_FILES, &region, &level);
        let bytes = gauge_value(&REGION_SST_BYTES, &region, &level);
        match (files, bytes) {
            (Some(files), Some(bytes)) => Some((files, bytes)),
            _ => None,
        }
    }

    fn gauge_value(gauge: &IntGaugeVec, region: &str, level: &str) -> Option<f64> {
        let samples: Vec<_> = gauge
            .collect()
            .into_iter()
            .flat_map(|family| family.get_metric().to_vec())
            .filter(|metric| {
                has_region_label(metric.get_label(), region)
                    && metric
                        .get_label()
                        .iter()
                        .any(|pair| pair.name() == LEVEL_LABEL && pair.value() == level)
            })
            .collect();
        assert!(samples.len() <= 1);
        samples
            .first()
            .map(|metric| metric.get_gauge().as_ref().unwrap().value())
    }

    fn has_region_label(labels: &[prometheus::proto::LabelPair], region: &str) -> bool {
        labels
            .iter()
            .any(|pair| pair.name() == REGION_LABEL && pair.value() == region)
    }

    #[test]
    fn layout_values_saturate_instead_of_wrapping() {
        let id = RegionId::new(u32::MAX, 62);
        set_region_sst_layout(id, 0, u64::MAX, u64::MAX);
        assert_eq!(
            Some((i64::MAX as f64, i64::MAX as f64)),
            layout_metric_sample(id, 0)
        );
        remove_region_sst_layout_metrics(id);
    }

    #[test]
    fn layout_metrics_removal_is_idempotent() {
        let id = RegionId::new(u32::MAX, 61);

        remove_region_sst_layout_metrics(id);
        assert_eq!(None, progress_metric_sample(id));
        assert_eq!(None, layout_metric_sample(id, 0));
        assert_eq!(None, layout_metric_sample(id, 1));

        set_region_compaction_progress(id, 0.5);
        set_region_sst_layout(id, 0, 2, 300);
        set_region_sst_layout(id, 1, 1, 100);
        assert_eq!(Some(0.5), progress_metric_sample(id));
        assert_eq!(Some((2.0, 300.0)), layout_metric_sample(id, 0));
        assert_eq!(Some((1.0, 100.0)), layout_metric_sample(id, 1));

        remove_region_sst_layout_metrics(id);
        assert_eq!(None, progress_metric_sample(id));
        assert_eq!(None, layout_metric_sample(id, 0));
        assert_eq!(None, layout_metric_sample(id, 1));

        remove_region_sst_layout_metrics(id);
        assert_eq!(None, progress_metric_sample(id));
    }
}
