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

use std::collections::HashMap;
use std::time::Instant;

use common_meta::datanode::{RegionManifestInfo, RegionStat};
use common_telemetry::{debug, info};
use ordered_float::OrderedFloat;
use store_api::region_engine::RegionRole;
use store_api::storage::RegionId;
use table::metadata::TableId;

use crate::error::Result;
use crate::gc::options::TICKER_INTERVAL;
use crate::gc::scheduler::GcScheduler;

/// Weight of one tick of age in the GC priority score.
///
/// Selection ranks on `base_score + AGE_WEIGHT * age_ticks`, so this is also the
/// rate at which a region recovers from being ranked below a higher scoring one:
/// `1 / AGE_WEIGHT` ticks per unit of score deficit. See
/// [`GcScheduler::select_gc_candidates`] for what that costs.
const AGE_WEIGHT: f64 = 1.0;

/// Age, in ticks, attributed to a region that has never been dispatched.
///
/// Larger than the age any dispatched region can reach (10^9 ticks is ~9500 years
/// at `TICKER_INTERVAL`), so "never dispatched" is the oldest state there is; small
/// enough that the `base_score` of a never-dispatched region still survives the
/// addition in `f64` and keeps ordering such regions among themselves.
const NEVER_DISPATCHED_AGE_TICKS: f64 = 1.0e9;

/// Represents a region candidate for GC with its priority score.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GcCandidate {
    pub(crate) region_id: RegionId,
    /// Ranking score: `base_score + AGE_WEIGHT * age_ticks`, see
    /// [`GcScheduler::select_gc_candidates`].
    pub(crate) score: OrderedFloat<f64>,
    pub(crate) region_stat: RegionStat,
}

impl GcCandidate {
    fn new(region_id: RegionId, score: f64, region_stat: RegionStat) -> Self {
        Self {
            region_id,
            score: OrderedFloat(score),
            region_stat,
        }
    }

    #[allow(unused)]
    fn score_f64(&self) -> f64 {
        self.score.into_inner()
    }
}

impl GcScheduler {
    /// Calculate GC priority score for a region based on various metrics.
    fn calculate_gc_score(&self, region_stat: &RegionStat) -> f64 {
        let sst_count_score = region_stat.sst_num as f64 * self.config.sst_count_weight;

        let file_remove_cnt_score = match &region_stat.region_manifest {
            RegionManifestInfo::Mito {
                file_removed_cnt, ..
            } => *file_removed_cnt as f64 * self.config.file_removed_count_weight,
            // Metric engine doesn't have file_removal_rate, also this should be unreachable since metrics engine doesn't support gc
            RegionManifestInfo::Metric { .. } => 0.0,
        };

        sst_count_score + file_remove_cnt_score
    }

    /// Filter and score regions that are candidates for GC, grouped by table.
    ///
    /// `regions_per_table_threshold` is documented as the *maximum* number of
    /// regions selected per table, so a table yields at most `N = threshold`
    /// candidates: the eligible regions with the highest **effective score**, highest
    /// first and region id only to make equal scores deterministic. That single
    /// ordering is the whole selection — there is no second list ordered by time.
    ///
    /// ```text
    /// effective_score = base_score + AGE_WEIGHT * age_ticks
    /// base_score      = sst_num * sst_count_weight
    ///                 + file_removed_cnt * file_removed_count_weight
    /// age_ticks       = ticks (TICKER_INTERVAL) since RegionGcInfo::last_gc_time
    /// ```
    ///
    /// `last_gc_time` is the clock behind `age_ticks`: `Self::update_full_listing_time`
    /// moves it forward after every dispatch attempt, fast listing included, so a
    /// dispatched region falls back to age 0 while a region nobody dispatches keeps
    /// gaining `AGE_WEIGHT` per tick. That is what keeps selection bounded: with
    /// `gc_cooldown_period` equal to the ticker interval the bare base score
    /// re-selects the same best scoring regions whenever their cooldown clears, so a
    /// region ranked below them would be starved forever even though its own listing
    /// state is unboundedly stale. Aging lets it catch up and take the slot.
    ///
    /// A region that has never been dispatched is treated as
    /// [`NEVER_DISPATCHED_AGE_TICKS`] old, i.e. older than any region that has ever
    /// been dispatched; age 0 would instead make it look like a region dispatched just
    /// now. A saturating constant rather than a recorded "first seen" instant keeps
    /// selection a pure read of the tracker: the tracker only gains an entry when a
    /// region is dispatched, so a never-dispatched region has no first-seen time to
    /// read, and synthesising one here would also make it look tracked to the cooldown
    /// and cleanup logic.
    ///
    /// **What the single ordering costs.** At `AGE_WEIGHT == 1.0` a region needs
    /// `D / AGE_WEIGHT` ticks of age to catch up with a region whose base score is `D`
    /// higher, so the dispatch bound is no longer independent of the score spread: a
    /// region is dispatched again within `ceil((top_score - score_R) / AGE_WEIGHT) + 1`
    /// ticks of falling to age 0, i.e. one tick of waiting per unit of score deficit.
    /// When one region's `sst_num` is enormous its base score reaches 10^5..10^6, so a
    /// low scoring region of the same table waits 10^5..10^6 ticks (months to years at
    /// `TICKER_INTERVAL`) before the age term lets it in. That is the price of folding
    /// the aging into the score: the bound now scales with the score spread instead of
    /// with the number of ranks.
    ///
    /// The base score alone decides eligibility: the `base_score > 0` gate runs before
    /// the age term is added, so aging can never promote a region with nothing to
    /// collect.
    ///
    /// Eligibility is not the same thing as dispatchability: a region can report
    /// itself as a leader in its statistics while its table route carries no
    /// `leader_peer`, and such a region is dropped at aggregation time. Because the age
    /// term only resets on an actual dispatch, a region that is selected but never
    /// dispatched would keep gaining age and hold a slot forever, so the caller
    /// (`GcScheduler::restrict_to_dispatchable_regions`) removes the regions the route
    /// cannot reach *before* they enter this pool.
    ///
    /// The `region_gc_tracker` is read here rather than passed in: the selector
    /// already locks it to apply the cooldown, so a region's age is available without
    /// widening the signature or adding a second pass over the tracker.
    pub(crate) async fn select_gc_candidates(
        &self,
        table_to_region_stats: &HashMap<TableId, Vec<RegionStat>>,
    ) -> Result<HashMap<TableId, Vec<GcCandidate>>> {
        let mut table_candidates: HashMap<TableId, Vec<GcCandidate>> = HashMap::new();
        let now = Instant::now();
        let threshold = self.config.regions_per_table_threshold;
        let ticker_interval_secs = TICKER_INTERVAL.as_secs_f64();

        for (table_id, region_stats) in table_to_region_stats {
            let tracker = self.region_gc_tracker.lock().await;
            let mut candidates: Vec<GcCandidate> = Vec::with_capacity(region_stats.len());

            for region_stat in region_stats {
                if region_stat.role != RegionRole::Leader {
                    continue;
                }

                // Skip regions that are too small
                if region_stat.approximate_bytes < self.config.min_region_size_threshold {
                    continue;
                }

                let last_dispatch = tracker
                    .get(&region_stat.id)
                    .map(|gc_info| gc_info.last_gc_time);

                // Skip regions that are in cooldown period
                if let Some(last_gc_time) = last_dispatch
                    && now.saturating_duration_since(last_gc_time) < self.config.gc_cooldown_period
                {
                    debug!("Skipping region {} due to cooldown", region_stat.id);
                    continue;
                }

                let base_score = self.calculate_gc_score(region_stat);

                // Only consider regions with a meaningful score. The gate is on the
                // base score so that age alone cannot make a region eligible.
                if base_score <= 0.0 {
                    continue;
                }

                let age_ticks = match last_dispatch {
                    Some(last_gc_time) => {
                        now.saturating_duration_since(last_gc_time).as_secs_f64()
                            / ticker_interval_secs
                    }
                    None => NEVER_DISPATCHED_AGE_TICKS,
                };
                let score = base_score + AGE_WEIGHT * age_ticks;

                debug!(
                    "Region {} (table {}) has GC score {:.4} (base {:.4}, age {:.4} ticks)",
                    region_stat.id, table_id, score, base_score, age_ticks
                );

                candidates.push(GcCandidate::new(region_stat.id, score, region_stat.clone()));
            }
            drop(tracker);

            // The single ordering key: highest effective score first, region id only
            // to make equal scores deterministic.
            candidates.sort_by(|a, b| {
                b.score
                    .cmp(&a.score)
                    .then_with(|| a.region_id.cmp(&b.region_id))
            });
            candidates.truncate(threshold);

            if !candidates.is_empty() {
                info!(
                    "Selected {} of at most {} GC candidates for table {}",
                    candidates.len(),
                    threshold,
                    table_id
                );
                table_candidates.insert(*table_id, candidates);
            }
        }

        info!(
            "Selected GC candidates for {} tables",
            table_candidates.len()
        );
        Ok(table_candidates)
    }
}
