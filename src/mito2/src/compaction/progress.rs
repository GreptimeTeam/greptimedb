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

//! Layout progress of the compaction windows and series index buckets.
//!
//! The progress describes how many bytes of the installed SST layout already
//! broke no compaction rule. It is not the progress of a running task: a region
//! whose scheduler is idle can stay below full progress while a single level-0
//! file waits for its trigger.
//!
//! Verdicts come from the same pickers that schedule work
//! ([`crate::compaction::twcs`] and [`crate::series_index::task`]), so the two
//! views cannot drift apart.

use std::time::Duration;

use common_time::{TimeToLive, Timestamp};
use store_api::compaction_progress::{
    CompactionProgressEntry, CompactionProgressKind, PendingReason, WindowState, progress_ratio,
};
use store_api::metadata::RegionMetadata;
use store_api::storage::RegionId;

use crate::error::Result;
use crate::region::options::RegionOptions;
use crate::series_index;
use crate::sst::version::SstVersion;

/// Inputs that decide the layout verdicts.
///
/// `options` carries the effective compaction options, including the ones this
/// region inherits from its database, and `ttl` the effective time to live.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ProgressPolicy {
    /// Effective region options.
    pub(crate) options: RegionOptions,
    /// Effective time to live.
    pub(crate) ttl: TimeToLive,
    /// Window width persisted with the manifest, used when options carry none.
    pub(crate) persisted_window: Option<Duration>,
}

impl ProgressPolicy {
    /// Builds the policy of a version without database-level inheritance.
    pub(crate) fn from_options(
        options: &RegionOptions,
        persisted_window: Option<Duration>,
    ) -> Self {
        Self {
            options: options.clone(),
            ttl: options.ttl.unwrap_or_default(),
            persisted_window,
        }
    }
}

/// Aggregated progress of one track.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub(crate) struct TrackProgress {
    /// Bytes of every file assigned to the track.
    pub(crate) total_bytes: u64,
    /// Bytes of the files a rule selects.
    pub(crate) pending_bytes: u64,
}

impl TrackProgress {
    /// Share of bytes already converged, with an empty track converged.
    pub(crate) fn progress(&self) -> f64 {
        progress_ratio(self.pending_bytes, self.total_bytes)
    }
}

/// Published summary of the layout. The background refresh stores only this.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct ProgressSummary {
    /// Sample track totals.
    pub(crate) sample: TrackProgress,
    /// Series index track totals.
    pub(crate) index: TrackProgress,
    /// Weighted progress of both tracks.
    pub(crate) overall: f64,
}

impl ProgressSummary {
    /// Summary of a region that holds nothing to compact.
    pub(crate) fn converged() -> Self {
        Self {
            sample: TrackProgress::default(),
            index: TrackProgress::default(),
            overall: 1.0,
        }
    }

    /// Series index progress, absent when the region holds no index byte.
    pub(crate) fn series_index(&self) -> Option<f64> {
        (self.index.total_bytes > 0).then(|| self.index.progress())
    }
}

impl Default for ProgressSummary {
    fn default() -> Self {
        Self::converged()
    }
}

/// Layout of one SST version before it is summarized or exposed as rows.
struct LayoutProgress {
    sample_windows: Vec<crate::compaction::twcs::WindowProgress>,
    buckets: Vec<series_index::IndexBucketProgress>,
}

/// Evaluates the layout once; both the summary and the inspection rows read it.
fn evaluate_layout(
    ssts: &SstVersion,
    metadata: &RegionMetadata,
    policy: &ProgressPolicy,
    now: Timestamp,
) -> Result<LayoutProgress> {
    let mapper = ssts.primary_key_mapper();
    let levels = ssts.levels();
    let sample_windows = crate::compaction::twcs::sample_window_progress(
        &policy.options,
        policy.persisted_window,
        levels,
        &mapper,
        policy.ttl,
        now,
    );
    let buckets = series_index::index_bucket_progress(
        levels.iter().flat_map(|level| level.files()),
        ssts.series_indexes().values(),
        metadata.partition_expr.as_deref(),
        policy.ttl,
        now,
    )?;
    Ok(LayoutProgress {
        sample_windows,
        buckets,
    })
}

/// Computes the published summary of one SST version.
///
/// The background refresh uses this entry point: it never builds inspection
/// rows, region role strings or compaction reservations.
pub(crate) fn compute_summary(
    ssts: &SstVersion,
    metadata: &RegionMetadata,
    policy: &ProgressPolicy,
    now: Timestamp,
) -> Result<ProgressSummary> {
    let layout = evaluate_layout(ssts, metadata, policy, now)?;
    let mut sample = TrackProgress::default();
    for window in &layout.sample_windows {
        sample.total_bytes = sample.total_bytes.saturating_add(window.total_bytes);
        sample.pending_bytes = sample.pending_bytes.saturating_add(window.pending_bytes);
    }
    let mut index = TrackProgress::default();
    for bucket in &layout.buckets {
        index.total_bytes = index.total_bytes.saturating_add(bucket.total_bytes);
        index.pending_bytes = index.pending_bytes.saturating_add(bucket.pending_bytes);
    }
    let overall = overall_progress(&sample, &index);
    Ok(ProgressSummary {
        sample,
        index,
        overall,
    })
}

/// Computes the inspection rows of one SST version.
///
/// It also samples the compaction reservations, so a window reports whether a
/// plan currently holds one of its inputs.
#[allow(clippy::too_many_arguments)]
pub(crate) fn compute_entries(
    region_id: RegionId,
    ssts: &SstVersion,
    metadata: &RegionMetadata,
    policy: &ProgressPolicy,
    node_id: Option<u64>,
    region_role: &str,
    now: Timestamp,
) -> Result<Vec<CompactionProgressEntry>> {
    let layout = evaluate_layout(ssts, metadata, policy, now)?;
    let mut entries = Vec::with_capacity(layout.sample_windows.len() + layout.buckets.len());
    for window in layout.sample_windows {
        let reason = if window.expired {
            PendingReason::TtlExpired
        } else if window.pending_l0 {
            PendingReason::L0Merge
        } else if window.pending_reduction {
            PendingReason::FileReduction
        } else if window.pending_overlap {
            PendingReason::OverlapResolution
        } else {
            PendingReason::None
        };
        let state = match window.state {
            crate::compaction::twcs::ProgressWindowState::Active => WindowState::Active,
            crate::compaction::twcs::ProgressWindowState::Settling => WindowState::Settling,
            crate::compaction::twcs::ProgressWindowState::Inactive => WindowState::Inactive,
        };
        entries.push(CompactionProgressEntry {
            region_id,
            table_id: region_id.table_id(),
            node_id,
            kind: CompactionProgressKind::Sample,
            window_start_seconds: window.window,
            window_seconds: window.window_seconds,
            window_state: state,
            total_files: window.total_files,
            total_bytes: window.total_bytes,
            l0_files: window.l0_files,
            l0_bytes: window.l0_bytes,
            l1_files: window.l1_files,
            l1_bytes: window.l1_bytes,
            pending_files: window.pending_files,
            pending_bytes: window.pending_bytes,
            pending_reason: reason,
            is_compacting: Some(window.is_compacting),
            region_role: region_role.into(),
        });
    }
    for bucket in layout.buckets {
        let reason = if bucket.expired {
            PendingReason::TtlExpired
        } else if bucket.pending_merge {
            PendingReason::IndexMerge
        } else {
            PendingReason::None
        };
        entries.push(CompactionProgressEntry {
            region_id,
            table_id: region_id.table_id(),
            node_id,
            kind: CompactionProgressKind::SeriesIndex,
            window_start_seconds: bucket
                .bucket
                .saturating_mul(series_index::INDEX_BUCKET_SECONDS),
            window_seconds: series_index::INDEX_BUCKET_SECONDS,
            window_state: if bucket.active {
                WindowState::Active
            } else {
                WindowState::Inactive
            },
            total_files: bucket.total_files,
            total_bytes: bucket.total_bytes,
            l0_files: 0,
            l0_bytes: 0,
            l1_files: 0,
            l1_bytes: 0,
            pending_files: bucket.pending_files,
            pending_bytes: bucket.pending_bytes,
            pending_reason: reason,
            is_compacting: None,
            region_role: region_role.into(),
        });
    }
    Ok(entries)
}

/// Weighted progress: each non-empty track contributes half its own share.
pub(crate) fn overall_progress(sample: &TrackProgress, index: &TrackProgress) -> f64 {
    match (sample.total_bytes > 0, index.total_bytes > 0) {
        (false, false) => 1.0,
        (true, false) => sample.progress(),
        (false, true) => index.progress(),
        (true, true) => 0.5 * sample.progress() + 0.5 * index.progress(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_overall_weighting() {
        let empty = TrackProgress::default();
        assert_eq!(1.0, overall_progress(&empty, &empty));

        let sample = TrackProgress {
            total_bytes: 100,
            pending_bytes: 20,
        };
        assert!((0.8 - overall_progress(&sample, &empty)).abs() < 1e-9);

        let index = TrackProgress {
            total_bytes: 10,
            pending_bytes: 8,
        };
        // Each non-empty track contributes half of its own share, so a small
        // index track is not diluted by a large sample track.
        assert!((0.5 * 0.8 + 0.5 * 0.2 - overall_progress(&sample, &index)).abs() < 1e-9);
        // With one track empty the other track keeps its own share.
        assert!((0.8 - overall_progress(&sample, &empty)).abs() < 1e-9);
    }

    #[test]
    fn test_progress_ratio_is_clamped() {
        assert_eq!(1.0, progress_ratio(0, 0));
        assert_eq!(0.0, progress_ratio(10, 10));
        assert_eq!(0.5, progress_ratio(5, 10));
        assert_eq!(0.0, progress_ratio(20, 10));
    }
}
