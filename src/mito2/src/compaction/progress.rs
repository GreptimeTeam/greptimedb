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

use common_time::timestamp::TimeUnit;
use common_time::{TimeToLive, Timestamp};
use store_api::compaction_progress::{
    CompactionProgressEntry, CompactionProgressKind, PendingReason, WindowState, progress_ratio,
};
use store_api::metadata::RegionMetadata;
use store_api::storage::RegionId;

use crate::error::Result;
use crate::region::options::RegionOptions;
use crate::series_index;
use crate::sst::version::{LevelMeta, SstVersion};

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

/// Layout progress of one region at one sampling time.
#[derive(Debug)]
pub(crate) struct RegionProgress {
    /// One entry per sample window and series index bucket.
    pub(crate) windows: Vec<CompactionProgressEntry>,
    /// Sample track totals.
    pub(crate) sample: TrackProgress,
    /// Series index track totals.
    pub(crate) index: TrackProgress,
    /// Whether the region holds any series index byte.
    pub(crate) has_series_index: bool,
    /// Weighted progress of both tracks.
    pub(crate) overall: f64,
    /// Earliest instant at which a visible file may expire, in milliseconds.
    pub(crate) expires_at_millis: Option<i64>,
}

/// Computes the progress of one SST version.
///
/// `with_reservations` samples the compaction reservations of sample windows.
/// The heartbeat and gauge paths skip them because the published number only
/// needs the layout, and the extra atomic reads would repeat per region.
#[allow(clippy::too_many_arguments)]
pub(crate) fn compute_progress(
    region_id: RegionId,
    ssts: &SstVersion,
    metadata: &RegionMetadata,
    policy: &ProgressPolicy,
    node_id: Option<u64>,
    region_role: &str,
    now: Timestamp,
    with_reservations: bool,
) -> Result<RegionProgress> {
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

    let mut windows = Vec::with_capacity(sample_windows.len());
    let mut sample = TrackProgress::default();
    for window in sample_windows {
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
        sample.total_bytes = sample.total_bytes.saturating_add(window.total_bytes);
        sample.pending_bytes = sample.pending_bytes.saturating_add(window.pending_bytes);
        windows.push(CompactionProgressEntry {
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
            is_compacting: with_reservations.then_some(window.is_compacting),
            region_role: region_role.into(),
        });
    }
    // Either track can need a recompute when a file expires, and an index also
    // becomes unprotected once the oldest sample advances, so the earliest
    // instant of both tracks schedules the next refresh.
    let expires_at_millis = match (
        next_sample_expiry(levels, policy.ttl, now),
        next_index_expiry(ssts, policy.ttl, now),
    ) {
        (Some(sample), Some(index)) => Some(sample.min(index)),
        (sample, index) => sample.or(index),
    };

    let mut index = TrackProgress::default();
    let mut has_series_index = false;
    let buckets = series_index::index_bucket_progress(
        levels.iter().flat_map(|level| level.files()),
        ssts.series_indexes().values(),
        metadata.partition_expr.as_deref(),
        policy.ttl,
        now,
    )?;
    for bucket in buckets {
        let reason = if bucket.expired {
            PendingReason::TtlExpired
        } else if bucket.pending_merge {
            PendingReason::IndexMerge
        } else {
            PendingReason::None
        };
        index.total_bytes = index.total_bytes.saturating_add(bucket.total_bytes);
        index.pending_bytes = index.pending_bytes.saturating_add(bucket.pending_bytes);
        has_series_index |= bucket.total_bytes > 0;
        windows.push(CompactionProgressEntry {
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

    let overall = overall_progress(&sample, &index);
    Ok(RegionProgress {
        windows,
        sample,
        index,
        has_series_index,
        overall,
        expires_at_millis,
    })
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

/// Earliest instant at which a visible series index may expire.
fn next_index_expiry(ssts: &SstVersion, ttl: TimeToLive, now: Timestamp) -> Option<i64> {
    let TimeToLive::Duration(duration) = ttl else {
        return None;
    };
    let ttl_millis: i64 = duration.as_millis().try_into().ok()?;
    let now_millis = now.convert_to(TimeUnit::Millisecond)?.value();
    ssts.series_indexes()
        .values()
        .filter_map(|file| {
            file.time_range()
                .1
                .convert_to(TimeUnit::Millisecond)
                .map(|end| end.value())
        })
        .map(|end| end.saturating_add(ttl_millis).saturating_add(1))
        .min()
        .map(|next| next.max(now_millis))
}

/// Earliest instant at which a visible sample may expire.
fn next_sample_expiry(levels: &[LevelMeta], ttl: TimeToLive, now: Timestamp) -> Option<i64> {
    let TimeToLive::Duration(duration) = ttl else {
        return None;
    };
    let ttl_millis: i64 = duration.as_millis().try_into().ok()?;
    let now_millis = now.convert_to(TimeUnit::Millisecond)?.value();
    levels
        .iter()
        .flat_map(|level| level.files())
        .filter(|file| !file.is_expired(&now, &ttl))
        .filter_map(|file| {
            file.time_range()
                .1
                .convert_to(TimeUnit::Millisecond)
                .map(|end| end.value())
        })
        .map(|end| end.saturating_add(ttl_millis).saturating_add(1))
        .min()
        .map(|next| next.max(now_millis))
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
