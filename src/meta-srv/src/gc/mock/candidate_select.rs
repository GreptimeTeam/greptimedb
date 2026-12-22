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

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use common_meta::datanode::RegionManifestInfo;
use common_meta::peer::Peer;
use common_telemetry::init_default_ut_logging;
use store_api::region_engine::RegionRole;
use store_api::storage::{GcReport, RegionId};
use table::metadata::TableId;

use crate::gc::mock::{
    MockSchedulerCtx, TEST_REGION_SIZE_200MB, mock_region_stat, new_empty_report_with,
};
use crate::gc::options::TICKER_INTERVAL;
use crate::gc::scheduler::GcJobReport;
use crate::gc::tracker::RegionGcInfo;
use crate::gc::{GcScheduler, GcSchedulerOptions};

/// Candidate Selection Tests
#[tokio::test]
async fn test_gc_candidate_filtering_by_role() {
    init_default_ut_logging();

    let table_id = 1;
    let leader_region = RegionId::new(table_id, 1);
    let follower_region = RegionId::new(table_id, 2);

    let mut leader_stat = mock_region_stat(
        leader_region,
        RegionRole::Leader,
        TEST_REGION_SIZE_200MB,
        10,
    ); // 200MB

    let mut follower_stat = mock_region_stat(
        follower_region,
        RegionRole::Follower,
        TEST_REGION_SIZE_200MB,
        10,
    ); // 200MB

    // Set up manifest info for scoring
    if let RegionManifestInfo::Mito {
        file_removed_cnt, ..
    } = &mut leader_stat.region_manifest
    {
        *file_removed_cnt = 5;
    }
    if let RegionManifestInfo::Mito {
        file_removed_cnt, ..
    } = &mut follower_stat.region_manifest
    {
        *file_removed_cnt = 5;
    }

    let table_stats = HashMap::from([(table_id, vec![leader_stat.clone(), follower_stat.clone()])]);

    let ctx = Arc::new(MockSchedulerCtx {
        table_to_region_stats: Arc::new(Mutex::new(Some(table_stats))),
        ..Default::default()
    });

    let scheduler = GcScheduler {
        ctx: ctx.clone(),
        runtime_switch_manager: crate::gc::scheduler::new_test_runtime_switch_manager(),
        receiver: GcScheduler::channel().1,
        config: GcSchedulerOptions::default(),
        region_gc_tracker: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        last_tracker_cleanup: Arc::new(tokio::sync::Mutex::new(Instant::now())),
    };

    let stats = ctx
        .table_to_region_stats
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_default();

    let candidates = scheduler.select_gc_candidates(&stats).await.unwrap();

    // Should only select leader regions
    assert_eq!(
        candidates.len(),
        1,
        "Expected 1 table with candidates, got {}",
        candidates.len()
    );
    if let Some(table_candidates) = candidates.get(&table_id) {
        assert_eq!(
            table_candidates.len(),
            1,
            "Expected 1 candidate for table {}, got {}",
            table_id,
            table_candidates.len()
        );
        assert_eq!(
            table_candidates[0].region_id, leader_region,
            "Expected leader region {}, got {}",
            leader_region, table_candidates[0].region_id
        );
    } else {
        panic!("Expected table {} to have candidates", table_id);
    }
}

#[tokio::test]
async fn test_gc_candidate_size_threshold() {
    init_default_ut_logging();

    let table_id = 1;
    let small_region = RegionId::new(table_id, 1);
    let large_region = RegionId::new(table_id, 2);

    let small_stat = mock_region_stat(small_region, RegionRole::Leader, 50_000_000, 5); // 50MB

    let mut large_stat =
        mock_region_stat(large_region, RegionRole::Leader, TEST_REGION_SIZE_200MB, 20); // 200MB
    if let RegionManifestInfo::Mito {
        file_removed_cnt, ..
    } = &mut large_stat.region_manifest
    {
        *file_removed_cnt = 5;
    }

    let table_stats = HashMap::from([(table_id, vec![small_stat, large_stat])]);

    let ctx = Arc::new(MockSchedulerCtx {
        table_to_region_stats: Arc::new(Mutex::new(Some(table_stats))),
        ..Default::default()
    });

    let config = GcSchedulerOptions {
        min_region_size_threshold: 100 * 1024 * 1024, // 100MB (default)
        ..Default::default()
    };

    let scheduler = GcScheduler {
        ctx: ctx.clone(),
        runtime_switch_manager: crate::gc::scheduler::new_test_runtime_switch_manager(),
        receiver: GcScheduler::channel().1,
        config,
        region_gc_tracker: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        last_tracker_cleanup: Arc::new(tokio::sync::Mutex::new(Instant::now())),
    };

    let stats = ctx
        .table_to_region_stats
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_default();

    let candidates = scheduler.select_gc_candidates(&stats).await.unwrap();

    // Should only select large region
    assert_eq!(
        candidates.len(),
        1,
        "Expected 1 table with candidates, got {}",
        candidates.len()
    );
    if let Some(table_candidates) = candidates.get(&table_id) {
        assert_eq!(
            table_candidates.len(),
            1,
            "Expected 1 candidate for table {}, got {}",
            table_id,
            table_candidates.len()
        );
        assert_eq!(
            table_candidates[0].region_id, large_region,
            "Expected large region {}, got {}",
            large_region, table_candidates[0].region_id
        );
    } else {
        panic!("Expected table {} to have candidates", table_id);
    }
}

#[tokio::test]
async fn test_gc_candidate_small_region_with_pending_removals() {
    init_default_ut_logging();

    let table_id = 1;
    let pending_region = RegionId::new(table_id, 1);
    let no_pending_region = RegionId::new(table_id, 2);
    let cooled_region = RegionId::new(table_id, 3);

    let mut pending_stat = mock_region_stat(pending_region, RegionRole::Leader, 50_000_000, 0); // 50MB, no active SSTs
    if let RegionManifestInfo::Mito {
        file_removed_cnt, ..
    } = &mut pending_stat.region_manifest
    {
        *file_removed_cnt = 3;
    }

    let no_pending_stat = mock_region_stat(no_pending_region, RegionRole::Leader, 50_000_000, 5); // 50MB

    let mut cooled_stat = mock_region_stat(cooled_region, RegionRole::Leader, 50_000_000, 0); // 50MB
    if let RegionManifestInfo::Mito {
        file_removed_cnt, ..
    } = &mut cooled_stat.region_manifest
    {
        *file_removed_cnt = 10;
    }

    let table_stats = HashMap::from([(table_id, vec![pending_stat, no_pending_stat, cooled_stat])]);

    let ctx = Arc::new(MockSchedulerCtx {
        table_to_region_stats: Arc::new(Mutex::new(Some(table_stats))),
        ..Default::default()
    });

    let tracker = HashMap::from([(
        cooled_region,
        RegionGcInfo {
            last_gc_time: Instant::now(),
            last_full_listing_time: Some(Instant::now()),
        },
    )]);

    let scheduler = GcScheduler {
        ctx: ctx.clone(),
        runtime_switch_manager: crate::gc::scheduler::new_test_runtime_switch_manager(),
        receiver: GcScheduler::channel().1,
        config: GcSchedulerOptions::default(),
        region_gc_tracker: Arc::new(tokio::sync::Mutex::new(tracker)),
        last_tracker_cleanup: Arc::new(tokio::sync::Mutex::new(Instant::now())),
    };

    let stats = ctx
        .table_to_region_stats
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_default();

    let candidates = scheduler.select_gc_candidates(&stats).await.unwrap();

    let table_candidates = candidates
        .get(&table_id)
        .expect("Expected table to have candidates");
    assert_eq!(table_candidates.len(), 1);
    assert_eq!(table_candidates[0].region_id, pending_region);
    // Never dispatched: candidate.rs adds its never-dispatched age bonus
    // (`AGE_WEIGHT * 1.0e9`) on top of the exact base score of 3.
    assert_eq!(
        table_candidates[0].score.into_inner(),
        3.0 + AGE_WEIGHT * 1.0e9
    );
}

#[tokio::test]
async fn test_gc_candidate_scoring() {
    init_default_ut_logging();

    let table_id = 1;
    let low_score_region = RegionId::new(table_id, 1);
    let high_score_region = RegionId::new(table_id, 2);

    let mut low_stat = mock_region_stat(
        low_score_region,
        RegionRole::Leader,
        TEST_REGION_SIZE_200MB,
        5,
    ); // 200MB
    // Set low file removal rate for low_score_region
    if let RegionManifestInfo::Mito {
        file_removed_cnt, ..
    } = &mut low_stat.region_manifest
    {
        *file_removed_cnt = 2;
    }

    let mut high_stat = mock_region_stat(
        high_score_region,
        RegionRole::Leader,
        TEST_REGION_SIZE_200MB,
        50,
    ); // 200MB
    // Set high file removal rate for high_score_region
    if let RegionManifestInfo::Mito {
        file_removed_cnt, ..
    } = &mut high_stat.region_manifest
    {
        *file_removed_cnt = 20;
    }

    let table_stats = HashMap::from([(table_id, vec![low_stat, high_stat])]);

    let ctx = Arc::new(MockSchedulerCtx {
        table_to_region_stats: Arc::new(Mutex::new(Some(table_stats))),
        ..Default::default()
    });

    let config = GcSchedulerOptions {
        sst_count_weight: 1.0,
        file_removed_count_weight: 0.5,
        min_region_size_threshold: 100 * 1024 * 1024, // 100MB (default)
        ..Default::default()
    };

    let scheduler = GcScheduler {
        ctx: ctx.clone(),
        runtime_switch_manager: crate::gc::scheduler::new_test_runtime_switch_manager(),
        receiver: GcScheduler::channel().1,
        config,
        region_gc_tracker: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        last_tracker_cleanup: Arc::new(tokio::sync::Mutex::new(Instant::now())),
    };

    let stats = ctx
        .table_to_region_stats
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_default();

    let candidates = scheduler.select_gc_candidates(&stats).await.unwrap();

    // Should select both regions but high score region should be first
    assert_eq!(
        candidates.len(),
        1,
        "Expected 1 table with candidates, got {}",
        candidates.len()
    );
    if let Some(table_candidates) = candidates.get(&table_id) {
        assert_eq!(
            table_candidates.len(),
            2,
            "Expected 2 candidates for table {}, got {}",
            table_id,
            table_candidates.len()
        );
        // Higher score region should come first (sorted by score descending)
        assert_eq!(
            table_candidates[0].region_id, high_score_region,
            "High score region should be first"
        );
        assert!(
            table_candidates[0].score > table_candidates[1].score,
            "High score region should have higher score: {} > {}",
            table_candidates[0].score,
            table_candidates[1].score
        );
    } else {
        panic!("Expected table {} to have candidates", table_id);
    }
}

#[tokio::test]
async fn test_gc_candidate_regions_per_table_threshold() {
    init_default_ut_logging();

    let table_id = 1;
    // Create 10 regions for the same table
    let mut region_stats = Vec::new();

    for i in 0..10 {
        let region_id = RegionId::new(table_id, i + 1);
        let mut stat = mock_region_stat(region_id, RegionRole::Leader, TEST_REGION_SIZE_200MB, 20); // 200MB

        // Set different file removal rates to create different scores
        // Higher region IDs get higher scores (better GC candidates)
        if let RegionManifestInfo::Mito {
            file_removed_cnt, ..
        } = &mut stat.region_manifest
        {
            *file_removed_cnt = (i as u64 + 1) * 2; // Region 1: 2, Region 2: 4, ..., Region 10: 20
        }

        region_stats.push(stat);
    }

    let table_stats = HashMap::from([(table_id, region_stats)]);

    let ctx = Arc::new(MockSchedulerCtx {
        table_to_region_stats: Arc::new(Mutex::new(Some(table_stats))),
        ..Default::default()
    });

    // Set regions_per_table_threshold to 3
    let config = GcSchedulerOptions {
        regions_per_table_threshold: 3,
        min_region_size_threshold: 100 * 1024 * 1024, // 100MB (default)
        ..Default::default()
    };

    let scheduler = new_scheduler(ctx.clone(), config);

    let stats = ctx
        .table_to_region_stats
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_default();

    let candidates = scheduler.select_gc_candidates(&stats).await.unwrap();

    // Should have 1 table with candidates
    assert_eq!(
        candidates.len(),
        1,
        "Expected 1 table with candidates, got {}",
        candidates.len()
    );

    let table_candidates = candidates
        .get(&table_id)
        .unwrap_or_else(|| panic!("Expected table {table_id} to have candidates"));

    // `regions_per_table_threshold` is an upper bound, so a table of 10 qualified
    // regions yields exactly its 3 best candidates: regions 10, 9 and 8 (scores 30, 28
    // and 26). Nothing else is selected and no region is selected twice.
    assert_eq!(
        table_candidates.len(),
        3,
        "Expected regions_per_table_threshold candidates for table {}, got {}",
        table_id,
        table_candidates.len()
    );
    let selected: Vec<u32> = table_candidates
        .iter()
        .map(|candidate| candidate.region_id.region_number())
        .collect();
    assert_eq!(
        selected,
        vec![10, 9, 8],
        "Expected the 3 highest scores to be selected, got {selected:?}"
    );

    // One ordering only: the candidates come out by descending score.
    for pair in table_candidates.windows(2) {
        assert!(
            pair[0].score > pair[1].score,
            "Candidates must be ordered by descending score: {} > {}",
            pair[0].score,
            pair[1].score
        );
    }
}

// ---------------------------------------------------------------------------
// GC candidate selection: aging inside the score
// ---------------------------------------------------------------------------

/// Weight of one tick of age in the effective score.
///
/// Mirrors `crate::gc::candidate::AGE_WEIGHT`: the contract asserted below is
/// `effective_score = base_score + AGE_WEIGHT * age_ticks`, so changing the weight in
/// the implementation has to be reflected here.
const AGE_WEIGHT: f64 = 1.0;

/// How the wall clock lines up between two consecutive ticks.
///
/// Production ticks fire every [`TICKER_INTERVAL`] while a dispatched region stays in
/// cooldown for `gc_cooldown_period`, and both are 300s. The elapsed time between two
/// ticks therefore jitters around exactly one cooldown period, which yields the two
/// phases a steady-state scheduler has to survive.
#[derive(Debug, Clone, Copy)]
enum TickPhase {
    /// Phase A: the previous round's group finished just before the tick boundary, so
    /// it has cleared its cooldown and its age is exactly one tick.
    PreviousGroupPastCooldown,
    /// Phase B: the previous round finished slightly after the tick boundary, so its
    /// group is still cooling down and the next ranks take the seats.
    PreviousRoundFinishedLate,
}

/// The timestamp the scheduler reads as an age of `age` ticks.
///
/// Age 0 is "just now" (inside the cooldown); age `k >= 1` is exactly
/// `k * TICKER_INTERVAL` in the past, so `elapsed / TICKER_INTERVAL` is exactly `k` and
/// a modelled tick of age really is one tick of age under the score formula.
fn aged_timestamp(now: Instant, age: usize) -> Instant {
    if age == 0 {
        return now;
    }
    now.checked_sub(TICKER_INTERVAL * age as u32).expect(
        "the model needs the process to have been up for `age * TICKER_INTERVAL`; this \
         machine's monotonic clock is too young for the modelled age",
    )
}

/// Logical clock for the gap between two ticks, keeping every region's *relative* age
/// exact.
///
/// A unit test cannot spend [`TICKER_INTERVAL`] of wall time per round, and the
/// scheduler reads the real [`Instant`]. So instead of waiting, this rewrites the
/// in-memory tracker to what the scheduler would observe at the next tick boundary,
/// counting each region's age in ticks since it was last dispatched: age 0 is
/// "dispatched on the previous tick, still inside `gc_cooldown_period`", age `k >= 1` is
/// "dispatched `k` ticks ago, cooldown cleared". Only the *origin* of the timeline is
/// fake — every age is a whole number of real ticker intervals, so the age term the
/// scheduler adds is the modelled one, not an approximation.
struct LogicalClock {
    /// Ticks since each tracked region was last dispatched, as of the current tick
    /// boundary. Untracked regions are absent: they were never dispatched.
    ages: HashMap<RegionId, usize>,
}

impl LogicalClock {
    fn new() -> Self {
        Self {
            ages: HashMap::new(),
        }
    }

    /// Record `region_ids` as dispatched `age` ticks ago, in the tracker the scheduler
    /// reads and in the model; the window starts from that state.
    async fn seed(&mut self, scheduler: &GcScheduler, region_ids: &[RegionId], age: usize) {
        let now = Instant::now();
        let timestamp = aged_timestamp(now, age);
        let mut tracker = scheduler.region_gc_tracker.lock().await;
        for region_id in region_ids {
            self.ages.insert(*region_id, age);
            tracker.insert(
                *region_id,
                RegionGcInfo {
                    last_gc_time: timestamp,
                    last_full_listing_time: Some(timestamp),
                },
            );
        }
    }

    /// Advance to the next tick boundary and publish it into the scheduler.
    ///
    /// `previous` is the group dispatched on the last tick. When
    /// `previous_still_cooling` the group finished just after the boundary and stays
    /// inside its cooldown (age 0), otherwise it cleared it exactly (age 1). Every
    /// other tracked region ages by one tick.
    async fn tick(
        &mut self,
        scheduler: &GcScheduler,
        previous: &HashSet<RegionId>,
        previous_still_cooling: bool,
    ) {
        let now = Instant::now();
        let mut tracker = scheduler.region_gc_tracker.lock().await;
        for (region_id, info) in tracker.iter_mut() {
            let age = if previous.contains(region_id) {
                usize::from(!previous_still_cooling)
            } else {
                self.ages.get(region_id).copied().unwrap_or(0) + 1
            };
            self.ages.insert(*region_id, age);
            info.last_gc_time = aged_timestamp(now, age);
            // `last_full_listing_time` is kept fresh so every region stays on fast
            // listing: a real tick would not reach `full_file_listing_interval` (24h)
            // either, and fast listing keeps one dispatch per tick instead of a
            // fast/full split.
            info.last_full_listing_time = Some(now);
        }
    }
}

/// Effective score the selection contract assigns to `region_id`: its base score plus
/// one [`AGE_WEIGHT`] unit per tick since it was last dispatched.
///
/// A region that has never been dispatched is older than every tracked one. Its exact
/// saturating age is an implementation detail, so the model treats it as unbounded and
/// only relies on the ordering (never-dispatched first, and by base score among
/// themselves).
fn effective_score(region_id: RegionId, base_score: f64, ages: &HashMap<RegionId, usize>) -> f64 {
    match ages.get(&region_id) {
        Some(&age) => base_score + AGE_WEIGHT * age as f64,
        None => f64::INFINITY,
    }
}

/// The regions one tick must dispatch: the `capacity` eligible regions with the highest
/// effective score, region id breaking ties.
fn expected_tick(
    table_id: TableId,
    eligible: &HashSet<RegionId>,
    ages: &HashMap<RegionId, usize>,
    base_of: &dyn Fn(u32) -> f64,
    capacity: usize,
) -> HashSet<RegionId> {
    let mut ranked: Vec<(f64, u32)> = eligible
        .iter()
        .map(|region_id| {
            let rank = region_id.region_number();
            (effective_score(*region_id, base_of(rank), ages), rank)
        })
        .collect();
    ranked.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    ranked.truncate(capacity);
    ranked
        .into_iter()
        .map(|(_, rank)| RegionId::new(table_id, rank))
        .collect()
}

/// A scheduler over the mock ctx: nothing is tracked, so every region starts out
/// never-dispatched.
fn new_scheduler(ctx: Arc<MockSchedulerCtx>, config: GcSchedulerOptions) -> GcScheduler {
    GcScheduler {
        ctx,
        runtime_switch_manager: crate::gc::scheduler::new_test_runtime_switch_manager(),
        receiver: GcScheduler::channel().1,
        config,
        region_gc_tracker: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        last_tracker_cleanup: Arc::new(tokio::sync::Mutex::new(Instant::now())),
    }
}

/// Leader peer of `region_id` as seen through the mock's table route.
fn route_leader(ctx: &MockSchedulerCtx, table_id: TableId, region_id: RegionId) -> Option<Peer> {
    let routes = ctx.table_routes.lock().unwrap();
    let (_physical_table_id, route) = routes.get(&table_id)?;
    route
        .region_routes
        .iter()
        .find(|region_route| region_route.region.id == region_id)
        .and_then(|region_route| region_route.leader_peer.clone())
}

/// Every ranked region is reached on one *specific* steady-state trajectory.
///
/// Scenario: one table with 41 regions that are all equally reachable leaders over
/// `min_region_size_threshold`, with stable, pairwise distinct, positive base scores,
/// and `regions_per_table_threshold == 20`, so each tick dispatches the 20 highest
/// effective scores. Every region is seeded as dispatched one tick before the window, so
/// the window opens on the state this contract is about: nothing is freshly seen, and
/// only the age term can lift a low ranking region into the seats. Because
/// `gc_cooldown_period` equals [`TICKER_INTERVAL`], the elapsed time between ticks lands
/// on either side of exactly one cooldown period; this test walks a fixed six-tick
/// alternation of those two phases.
///
/// The contract it asserts is that every legitimate candidate is dispatched at least
/// once inside the window: a fixed top-N slice must not monopolise the seats forever.
/// Every per-round dispatch is pinned to the exact set the score formula predicts, so
/// the coverage cannot have been bought by weakening the ordering. This trajectory is
/// one instance; one demonstrated bounded wait is pinned by
/// [`test_gc_candidate_selection_low_score_region_waits_score_gap_ticks`].
///
/// The driver is the real `handle_tick` path (candidate selection, route resolution,
/// `process_datanode_gc`, receipt handling); only the stats, routes, per-region reports
/// and the inter-tick elapsed time are injected.
#[tokio::test]
async fn test_gc_candidate_selection_never_starves_ranked_regions() {
    init_default_ut_logging();

    const TABLE_ID: TableId = 1;
    /// Regions that are legitimate candidates for the fairness contract.
    const RANKED: u32 = 41;
    /// `regions_per_table_threshold`, i.e. slots per tick.
    const CAPACITY: usize = 20;
    /// Base score gap between two adjacent ranks. Scaled down from the default
    /// `file_removed_count_weight = 1.0` (one removed file per rank) so the whole 41
    /// rank spread is 5.2 instead of 41: with `AGE_WEIGHT = 1.0` a spread of `D` costs
    /// `D` real ticks of clock (41 ticks is 3.5 hours), while the formula under test —
    /// one tick of waiting per `AGE_WEIGHT` unit of deficit — is the same at any scale.
    const RANK_GAP: f64 = 0.13;

    let peer = Peer::new(1, "127.0.0.1:3001");
    // Rank 1 -> 5.0 + 41 * RANK_GAP, ..., rank 41 -> 5.0 + RANK_GAP: strictly
    // decreasing and pairwise distinct, so the ranking never depends on the tie-break.
    let base_of = |rank: u32| 5.0 + f64::from(RANKED + 1 - rank) * RANK_GAP;

    let mut region_stats = Vec::with_capacity(RANKED as usize + 1);
    let mut region_routes = Vec::with_capacity(RANKED as usize + 1);
    let mut gc_reports = HashMap::new();
    for rank in 1..=RANKED {
        let region_id = RegionId::new(TABLE_ID, rank);
        let mut stat = mock_region_stat(region_id, RegionRole::Leader, TEST_REGION_SIZE_200MB, 10);
        if let RegionManifestInfo::Mito {
            file_removed_cnt, ..
        } = &mut stat.region_manifest
        {
            *file_removed_cnt = u64::from(RANKED + 1 - rank);
        }
        region_stats.push(stat);
        region_routes.push((region_id, peer.clone()));
        gc_reports.insert(region_id, new_empty_report_with([region_id]));
    }

    // Control region below the ranked tail: leader and over the size threshold, but
    // it only holds orphans (no SSTs, nothing ever removed), so its own stats give it
    // a base score of exactly 0.0 and the `base_score > 0.0` gate drops it. It is
    // deliberately *outside* the contract asserted below: aging must never turn a
    // zero score region into a candidate, so it can neither mask nor satisfy the
    // boundedness assertion.
    let control_region = RegionId::new(TABLE_ID, RANKED + 1);
    region_stats.push(mock_region_stat(
        control_region,
        RegionRole::Leader,
        TEST_REGION_SIZE_200MB,
        0,
    ));
    region_routes.push((control_region, peer.clone()));
    gc_reports.insert(control_region, new_empty_report_with([control_region]));

    let ctx = Arc::new(
        MockSchedulerCtx {
            table_to_region_stats: Arc::new(Mutex::new(Some(HashMap::from([(
                TABLE_ID,
                region_stats,
            )])))),
            gc_reports: Arc::new(Mutex::new(gc_reports)),
            ..Default::default()
        }
        .with_table_routes(HashMap::from([(TABLE_ID, (TABLE_ID, region_routes))])),
    );

    let config = GcSchedulerOptions {
        regions_per_table_threshold: CAPACITY,
        file_removed_count_weight: RANK_GAP,
        ..Default::default()
    };
    // The starvation modelled here only exists while the cooldown equals the ticker
    // interval. Assert the premise so a change to either constant is reported here
    // instead of silently turning this model into a no-op.
    assert_eq!(
        config.gc_cooldown_period, TICKER_INTERVAL,
        "the modelled race requires gc_cooldown_period == TICKER_INTERVAL"
    );

    let scheduler = new_scheduler(ctx.clone(), config);

    // Phase A leaves every region eligible and lets the scores plus the ages settle the
    // ranking, phase B leaves out the group still cooling down; the alternation is
    // exactly the steady state the equal cooldown/ticker period produces.
    let phases = [
        TickPhase::PreviousGroupPastCooldown,
        TickPhase::PreviousRoundFinishedLate,
        TickPhase::PreviousGroupPastCooldown,
        TickPhase::PreviousRoundFinishedLate,
        TickPhase::PreviousGroupPastCooldown,
        TickPhase::PreviousRoundFinishedLate,
    ];

    let mut selections: Vec<(TickPhase, HashSet<RegionId>)> = Vec::with_capacity(phases.len());
    let mut previous: HashSet<RegionId> = HashSet::new();
    let mut clock = LogicalClock::new();
    // Seed every region as dispatched one tick before the window, so the window opens in
    // the steady state and no region is never-dispatched: any coverage the assertions see
    // has to come from the age term, not from the never-dispatched ordering.
    let seeded: Vec<RegionId> = (1..=RANKED)
        .map(|rank| RegionId::new(TABLE_ID, rank))
        .collect();
    clock.seed(&scheduler, &seeded, 1).await;

    for (index, phase) in phases.into_iter().enumerate() {
        let round = index + 1;

        // The seeded state is the one the first round starts from; every later round
        // advances the clock to its own boundary.
        if round > 1 {
            clock
                .tick(
                    &scheduler,
                    &previous,
                    matches!(phase, TickPhase::PreviousRoundFinishedLate),
                )
                .await;
        }

        ctx.begin_dispatch_round(round);
        let job_report = scheduler
            .handle_tick()
            .await
            .unwrap_or_else(|e| panic!("round {round} ({phase:?}): gc tick failed: {e:?}"));

        let records = ctx.dispatches_in_round(round);
        let dispatched: HashSet<RegionId> = records
            .iter()
            .flat_map(|record| record.region_ids.iter().copied())
            .collect();

        // Per-round check 1: a tick never hands out more than `regions_per_table_threshold`
        // seats and never dispatches the same region twice within one tick.
        assert!(
            dispatched.len() <= CAPACITY,
            "round {round} ({phase:?}): dispatched {} regions, more than the {CAPACITY} seats \
             a table may contribute",
            dispatched.len()
        );
        assert_eq!(
            dispatched.len(),
            records.iter().map(|r| r.region_ids.len()).sum::<usize>(),
            "round {round} ({phase:?}): a region was dispatched twice in one tick: {records:?}"
        );
        // Steady state stays on fast listing; a full listing must not be triggered
        // by this model (that would instead be the `full_file_listing_interval` path).
        assert!(
            records.iter().all(|record| !record.full),
            "round {round} ({phase:?}): unexpected full-listing dispatch: {records:?}"
        );

        // Per-round check 2: every dispatched region resolves through the table route
        // to the single reachable peer, i.e. no candidate is dropped as unroutable.
        for region_id in &dispatched {
            assert_eq!(
                route_leader(&ctx, TABLE_ID, *region_id),
                Some(peer.clone()),
                "round {round} ({phase:?}): region {region_id} did not resolve to {peer}"
            );
        }

        // Per-round check 3: the datanode receipts are attributed back correctly.
        let (per_datanode_reports, failed_datanodes) = match job_report {
            GcJobReport::PerDatanode {
                per_datanode_reports,
                failed_datanodes,
            } => (per_datanode_reports, failed_datanodes),
            GcJobReport::Combined { .. } => {
                panic!("round {round} ({phase:?}): a scheduled tick reports per datanode")
            }
        };
        assert!(
            failed_datanodes.is_empty(),
            "round {round} ({phase:?}): datanode dispatch failed: {failed_datanodes:?}"
        );
        assert_eq!(
            per_datanode_reports.len(),
            1,
            "round {round} ({phase:?}): every candidate lives on the one reachable peer"
        );
        let mut report = GcReport::default();
        for datanode_report in per_datanode_reports.into_values() {
            report.merge(datanode_report);
        }
        assert!(
            report.need_retry_regions.is_empty(),
            "round {round} ({phase:?}): no region should need a retry, got {:?}",
            report.need_retry_regions
        );
        assert_eq!(
            report.processed_regions, dispatched,
            "round {round} ({phase:?}): receipts must cover exactly the dispatched regions"
        );

        // Per-round check 4: the phase's own expectation, which pins down the model.
        // Eligibility follows the modelled clock: phase A has nothing cooling down, while
        // phase B still has the previous round in cooldown.
        let eligible: HashSet<RegionId> = (1..=RANKED)
            .map(|rank| RegionId::new(TABLE_ID, rank))
            .filter(|region_id| match phase {
                TickPhase::PreviousGroupPastCooldown => true,
                TickPhase::PreviousRoundFinishedLate => !previous.contains(region_id),
            })
            .collect();
        // The tick dispatches the `CAPACITY` eligible regions with the highest effective
        // score, computed from the same ages the model clock just published.
        let expected = expected_tick(TABLE_ID, &eligible, &clock.ages, &base_of, CAPACITY);
        assert_eq!(
            dispatched, expected,
            "round {round} ({phase:?}): expected the {CAPACITY} highest effective scores \
             {expected:?}, but the tick dispatched {dispatched:?} (ages: {:?})",
            clock.ages
        );
        assert!(
            eligible.is_superset(&dispatched),
            "round {round} ({phase:?}): every dispatched region must be eligible (leader, over the \
             size threshold, positive base score, not cooling down); got {:?} outside {eligible:?}",
            dispatched.difference(&eligible).collect::<Vec<_>>()
        );

        previous = dispatched.clone();
        selections.push((phase, dispatched));
    }

    // The zero-score control region passes the role and size gates but fails the base
    // score gate, so it must never be dispatched: it is out of the fairness contract.
    assert!(
        !ctx.dispatched_region_ids().contains(&control_region),
        "the orphan-only control region {control_region} has a base score of 0.0 and must never be dispatched"
    );

    // Core assertion: over the whole window every legitimate candidate got at least
    // one dispatch. Fail loudly with the diagnosis (starved ranks plus each round's
    // selection) instead of just "sets differ".
    let covered = ctx.dispatched_region_ids();
    let starved_ranks: Vec<u32> = (1..=RANKED)
        .filter(|rank| !covered.contains(&RegionId::new(TABLE_ID, *rank)))
        .collect();
    let per_round: Vec<String> = selections
        .iter()
        .map(|(phase, dispatch)| {
            let mut ranks: Vec<u32> = dispatch
                .iter()
                .map(|region_id| region_id.region_number())
                .collect();
            ranks.sort_unstable();
            format!("round -> {phase:?}: ranks {ranks:?}")
        })
        .collect();

    assert!(
        starved_ranks.is_empty(),
        "GC candidate selection starved {} of {RANKED} ranked regions over {} ticks \
         with capacity {CAPACITY} per tick.\n\
         never-dispatched ranks (1 = highest score): {starved_ranks:?}\n\
         per-round dispatch:\n{}\n\
         every ranked region is a leader, over min_region_size_threshold and has a \
         positive base score, so all of them are legitimate GC candidates.",
        starved_ranks.len(),
        selections.len(),
        per_round.join("\n"),
    );

    // The covered set is exactly the 41 ranked ids: no legitimate candidate is left
    // out (the assertion above) and nothing outside the contract leaks in (the
    // zero-score control region is checked separately just above).
    let expected_covered: HashSet<RegionId> = (1..=RANKED)
        .map(|rank| RegionId::new(TABLE_ID, rank))
        .collect();
    assert_eq!(
        covered,
        expected_covered,
        "the union of {} ticks must cover exactly the {RANKED} ranked regions; per-round \
         dispatch:\n{}",
        selections.len(),
        per_round.join("\n"),
    );
}

/// One demonstrated bound: the low score region is reached after as many ticks as its base
/// score gap.
///
/// Scenario: one table, one seat, two regions whose base scores differ by
/// `SPREAD = 2.5` (`sst_num` 20 against 15, so the scores are 10.0 and 7.5). Both were
/// dispatched on the tick before the window, so both enter it at age 1, past the cooldown,
/// and `gc_cooldown_period == TICKER_INTERVAL` so every later tick finds the previous
/// round's group past its cooldown again.
///
/// On that trajectory the top score region is re-selected every tick: it falls back to
/// age 1 on each dispatch, so its effective score stays at 11.0, while the low score
/// region gains one unit of age per tick. It takes the seat on the first tick where
/// `7.5 + age > 11.0`, i.e. on the fourth tick of the window and not earlier. The
/// assertion is on that tick, not on a loose window; it pins this configuration, not a
/// wait bound that holds in general.
#[tokio::test]
async fn test_gc_candidate_selection_low_score_region_waits_score_gap_ticks() {
    init_default_ut_logging();

    const TABLE_ID: TableId = 1;
    /// A single seat, so the top score is the wall every other region has to age past.
    const CAPACITY: usize = 1;
    /// Base score gap between the two regions.
    const SPREAD: f64 = 2.5;

    let hot_region = RegionId::new(TABLE_ID, 1);
    let slow_region = RegionId::new(TABLE_ID, 2);

    // sst_num 20 -> base 10.0; sst_num 15 -> base 7.5.
    let hot_stat = mock_region_stat(hot_region, RegionRole::Leader, TEST_REGION_SIZE_200MB, 20);
    let slow_stat = mock_region_stat(slow_region, RegionRole::Leader, TEST_REGION_SIZE_200MB, 15);
    let base_of = |rank: u32| match rank {
        1 => 10.0,
        2 => 10.0 - SPREAD,
        _ => unreachable!("the scenario has two regions"),
    };
    // The gap in base score is what the low score region has to make up in age, one tick
    // per point at `AGE_WEIGHT = 1.0`, plus the tick it is dispatched on.
    let bound = ((SPREAD / AGE_WEIGHT).ceil() as usize) + 1;

    let table_stats = HashMap::from([(TABLE_ID, vec![hot_stat, slow_stat])]);
    let ctx = Arc::new(MockSchedulerCtx {
        table_to_region_stats: Arc::new(Mutex::new(Some(table_stats.clone()))),
        ..Default::default()
    });
    let config = GcSchedulerOptions {
        regions_per_table_threshold: CAPACITY,
        ..Default::default()
    };
    let scheduler = new_scheduler(ctx.clone(), config);

    // Both regions were dispatched one tick before the window, so both are past the
    // cooldown and enter it at age 1.
    let mut clock = LogicalClock::new();
    let all: HashSet<RegionId> = [hot_region, slow_region].into_iter().collect();
    clock.seed(&scheduler, &[hot_region, slow_region], 1).await;

    let mut previous: HashSet<RegionId> = HashSet::new();
    // First tick each region was dispatched on.
    let mut dispatched_at: HashMap<RegionId, usize> = HashMap::new();

    for round in 1..=bound {
        if round > 1 {
            // Every tick the previous round cleared its cooldown exactly, so both
            // regions are eligible and only the score and the ages decide.
            clock.tick(&scheduler, &previous, false).await;
        }

        let candidates = scheduler
            .select_gc_candidates(&table_stats)
            .await
            .unwrap_or_else(|e| panic!("round {round}: selection failed: {e:?}"));
        let dispatched: HashSet<RegionId> = candidates
            .get(&TABLE_ID)
            .map(|table_candidates| {
                table_candidates
                    .iter()
                    .map(|candidate| candidate.region_id)
                    .collect()
            })
            .unwrap_or_default();

        assert_eq!(
            dispatched.len(),
            CAPACITY,
            "round {round}: both regions are eligible, so the tick must fill its {CAPACITY} \
             seat; it selected {dispatched:?} (ages: {:?})",
            clock.ages
        );
        assert_eq!(
            dispatched,
            expected_tick(TABLE_ID, &all, &clock.ages, &base_of, CAPACITY),
            "round {round}: the tick must select the highest effective score (ages: {:?})",
            clock.ages
        );

        for region_id in &dispatched {
            dispatched_at.entry(*region_id).or_insert(round);
        }
        previous = dispatched;
    }

    // The low score region shows up exactly on the tick the modelled gap predicts, and
    // not earlier.
    assert_eq!(
        dispatched_at.get(&slow_region),
        Some(&bound),
        "the region {SPREAD} points behind must be dispatched on the {bound}-th tick of \
         the window, not earlier and not later: {dispatched_at:?}"
    );
    // ... which by construction means the top score region held the seat until then.
    assert_eq!(
        dispatched_at.get(&hot_region),
        Some(&1),
        "the top score region must take the seat on the first tick: {dispatched_at:?}"
    );
}

/// A region that has never been dispatched counts as the *oldest*, not as age 0.
///
/// Scenario: one seat, two regions. The top score region was dispatched a tick ago, so
/// its age term is 1 and its effective score is 101.0; the other has a base score of
/// 1.0 and no tracker entry at all. Treating "never dispatched" as age 0 would keep
/// `1.0 + 0` behind `100.0 + 1` forever and starve it; the contract is that it is older
/// than any region that has ever been dispatched, so it takes the seat on this tick.
#[tokio::test]
async fn test_gc_candidate_selection_never_dispatched_counts_as_oldest() {
    init_default_ut_logging();

    const TABLE_ID: TableId = 1;
    const CAPACITY: usize = 1;

    let hot_region = RegionId::new(TABLE_ID, 1); // sst_num 200 -> base 100.0
    let cold_region = RegionId::new(TABLE_ID, 2); // sst_num 2 -> base 1.0

    let hot_stat = mock_region_stat(hot_region, RegionRole::Leader, TEST_REGION_SIZE_200MB, 200);
    let cold_stat = mock_region_stat(cold_region, RegionRole::Leader, TEST_REGION_SIZE_200MB, 2);
    let base_of = |rank: u32| match rank {
        1 => 100.0,
        2 => 1.0,
        _ => unreachable!("the scenario has two regions"),
    };

    let table_stats = HashMap::from([(TABLE_ID, vec![hot_stat, cold_stat])]);
    let ctx = Arc::new(MockSchedulerCtx {
        table_to_region_stats: Arc::new(Mutex::new(Some(table_stats.clone()))),
        ..Default::default()
    });
    let config = GcSchedulerOptions {
        regions_per_table_threshold: CAPACITY,
        ..Default::default()
    };
    let scheduler = new_scheduler(ctx.clone(), config);

    // Only the top score region is tracked, and it cleared its cooldown a tick ago.
    let mut clock = LogicalClock::new();
    clock.seed(&scheduler, &[hot_region], 1).await;

    let all: HashSet<RegionId> = [hot_region, cold_region].into_iter().collect();
    let candidates = scheduler.select_gc_candidates(&table_stats).await.unwrap();
    let dispatched: HashSet<RegionId> = candidates
        .get(&TABLE_ID)
        .map(|table_candidates| {
            table_candidates
                .iter()
                .map(|candidate| candidate.region_id)
                .collect()
        })
        .unwrap_or_default();

    assert_eq!(
        dispatched,
        HashSet::from([cold_region]),
        "the never-dispatched region is the oldest candidate and must take the seat; the \
         tracked region is at age 1 (ages: {:?})",
        clock.ages
    );
    assert_eq!(
        dispatched,
        expected_tick(TABLE_ID, &all, &clock.ages, &base_of, CAPACITY),
        "the selection must match the effective score ordering"
    );
}

/// A never-dispatched region takes one of the table's seats, it does not add one.
///
/// One table, `regions_per_table_threshold == 1`, on the real tick path: a table may hand
/// out at most one region per tick however many regions compete for it, including a
/// region that has never been dispatched and therefore carries the maximal age. The
/// rotation still reaches all three regions.
#[tokio::test]
async fn test_gc_candidate_selection_never_exceeds_per_table_budget() {
    init_default_ut_logging();

    const TABLE_ID: TableId = 1;
    /// `regions_per_table_threshold`, i.e. the per-tick budget of the table.
    const CAPACITY: usize = 1;
    const ROUNDS: usize = 3;

    let peer = Peer::new(1, "127.0.0.1:3001");
    let regions = [
        RegionId::new(TABLE_ID, 1), // sst_num 20 -> base 10.0
        RegionId::new(TABLE_ID, 2), // sst_num 10 -> base 5.0
        RegionId::new(TABLE_ID, 3), // sst_num 2  -> base 1.0
    ];

    let mut region_stats = Vec::with_capacity(regions.len());
    let mut region_routes = Vec::with_capacity(regions.len());
    let mut gc_reports = HashMap::new();
    for (region_id, sst_num) in regions.iter().zip([20, 10, 2]) {
        region_stats.push(mock_region_stat(
            *region_id,
            RegionRole::Leader,
            TEST_REGION_SIZE_200MB,
            sst_num,
        ));
        region_routes.push((*region_id, peer.clone()));
        gc_reports.insert(*region_id, new_empty_report_with([*region_id]));
    }

    let ctx = Arc::new(
        MockSchedulerCtx {
            table_to_region_stats: Arc::new(Mutex::new(Some(HashMap::from([(
                TABLE_ID,
                region_stats,
            )])))),
            gc_reports: Arc::new(Mutex::new(gc_reports)),
            ..Default::default()
        }
        .with_table_routes(HashMap::from([(TABLE_ID, (TABLE_ID, region_routes))])),
    );

    let config = GcSchedulerOptions {
        regions_per_table_threshold: CAPACITY,
        ..Default::default()
    };
    let scheduler = new_scheduler(ctx.clone(), config);

    // The two highest ranked regions are already tracked, so the lowest ranked one is the
    // only region without a tracker entry: it is the oldest candidate on the first tick.
    let mut clock = LogicalClock::new();
    clock.seed(&scheduler, &[regions[0], regions[1]], 1).await;

    let mut previous: HashSet<RegionId> = HashSet::new();
    let mut dispatched_per_round: Vec<HashSet<RegionId>> = Vec::with_capacity(ROUNDS);

    for round in 1..=ROUNDS {
        if round > 1 {
            clock.tick(&scheduler, &previous, true).await;
        }

        ctx.begin_dispatch_round(round);
        scheduler
            .handle_tick()
            .await
            .unwrap_or_else(|e| panic!("round {round}: gc tick failed: {e:?}"));

        let records = ctx.dispatches_in_round(round);
        let dispatched: HashSet<RegionId> = records
            .iter()
            .flat_map(|record| record.region_ids.iter().copied())
            .collect();
        assert_eq!(
            dispatched.len(),
            CAPACITY,
            "round {round}: the table must hand out exactly its {CAPACITY} seat(s) and never \
             more, got {records:?} (ages: {:?})",
            clock.ages
        );
        assert_eq!(
            dispatched.len(),
            records.iter().map(|r| r.region_ids.len()).sum::<usize>(),
            "round {round}: a region was dispatched twice in one tick: {records:?}"
        );

        previous = dispatched.clone();
        dispatched_per_round.push(dispatched);
    }

    let covered: HashSet<RegionId> = dispatched_per_round.iter().flatten().copied().collect();
    assert_eq!(
        covered,
        regions.into_iter().collect::<HashSet<_>>(),
        "the one seat must rotate through every region of the table within {ROUNDS} ticks; \
         per-round dispatch: {dispatched_per_round:?}"
    );
}

/// Aging is subject to the same cooldown as everything else: a region dispatched on one
/// tick must not be dispatched again on the next while it is still cooling down, and
/// the rotation the age term produces must still reach every region.
#[tokio::test]
async fn test_gc_candidate_selection_aging_respects_cooldown() {
    init_default_ut_logging();

    const TABLE_ID: TableId = 1;
    /// Two seats per tick.
    const CAPACITY: usize = 2;
    const REGIONS: u32 = 5;
    const ROUNDS: usize = 3;

    let peer = Peer::new(1, "127.0.0.1:3001");

    // Every region shares the same positive base score, so the age term is the only
    // thing that rotates the candidates.
    let mut region_stats = Vec::with_capacity(REGIONS as usize);
    let mut region_routes = Vec::with_capacity(REGIONS as usize);
    let mut gc_reports = HashMap::new();
    for rank in 1..=REGIONS {
        let region_id = RegionId::new(TABLE_ID, rank);
        region_stats.push(mock_region_stat(
            region_id,
            RegionRole::Leader,
            TEST_REGION_SIZE_200MB,
            10,
        ));
        region_routes.push((region_id, peer.clone()));
        gc_reports.insert(region_id, new_empty_report_with([region_id]));
    }

    let ctx = Arc::new(
        MockSchedulerCtx {
            table_to_region_stats: Arc::new(Mutex::new(Some(HashMap::from([(
                TABLE_ID,
                region_stats,
            )])))),
            gc_reports: Arc::new(Mutex::new(gc_reports)),
            ..Default::default()
        }
        .with_table_routes(HashMap::from([(TABLE_ID, (TABLE_ID, region_routes))])),
    );

    let config = GcSchedulerOptions {
        regions_per_table_threshold: CAPACITY,
        ..Default::default()
    };
    let scheduler = new_scheduler(ctx.clone(), config);

    let all: HashSet<RegionId> = (1..=REGIONS)
        .map(|rank| RegionId::new(TABLE_ID, rank))
        .collect();
    let mut previous: HashSet<RegionId> = HashSet::new();
    let mut dispatched_per_round: Vec<HashSet<RegionId>> = Vec::with_capacity(ROUNDS);
    let mut clock = LogicalClock::new();

    for round in 1..=ROUNDS {
        // Nothing is tracked on the first tick; after it, the previous round is exactly
        // the group that is still cooling down at the next tick boundary.
        if round > 1 {
            clock.tick(&scheduler, &previous, true).await;
        }

        ctx.begin_dispatch_round(round);
        scheduler
            .handle_tick()
            .await
            .unwrap_or_else(|e| panic!("round {round}: gc tick failed: {e:?}"));

        let records = ctx.dispatches_in_round(round);
        let dispatched: HashSet<RegionId> = records
            .iter()
            .flat_map(|record| record.region_ids.iter().copied())
            .collect();

        if round == 1 {
            // Nothing is cooling down, so the seat budget fills exactly.
            assert_eq!(
                dispatched.len(),
                CAPACITY,
                "round 1: expected the {CAPACITY} seats to fill, got {dispatched:?}"
            );
        }
        // The cooldown holds for every candidate, including the ones the age term
        // promoted: no region is dispatched twice in a row.
        assert!(
            dispatched.is_disjoint(&previous),
            "round {round}: regions dispatched on the previous tick are still cooling down, but \
             {:?} were dispatched again",
            dispatched.intersection(&previous).collect::<Vec<_>>()
        );
        assert!(
            !dispatched.is_empty(),
            "round {round}: at least one region must be eligible"
        );
        assert!(
            dispatched.len() <= CAPACITY,
            "round {round}: dispatched {} regions, more than the {CAPACITY} seats a table \
             may contribute",
            dispatched.len()
        );
        assert!(
            all.is_superset(&dispatched),
            "round {round}: only the table's own regions may be dispatched, got {:?}",
            dispatched.difference(&all).collect::<Vec<_>>()
        );

        previous = dispatched.clone();
        dispatched_per_round.push(dispatched);
    }

    // The cooldown must rotate instead of blocking: within the window every region is
    // dispatched once.
    let covered: HashSet<RegionId> = dispatched_per_round.iter().flatten().copied().collect();
    assert_eq!(
        covered, all,
        "every region must be dispatched within {ROUNDS} ticks when the age term obeys the \
         cooldown; per-round dispatch: {dispatched_per_round:?}"
    );
}

// ---------------------------------------------------------------------------
// GC candidate selection: a candidate must be dispatchable
// ---------------------------------------------------------------------------

/// A region the table route cannot dispatch to must not hold a candidate seat.
///
/// Counterexample (from review): `regions_per_table_threshold == 1` with
/// `gc_cooldown_period == TICKER_INTERVAL`. One seat means the tick dispatches the
/// highest effective score of the table. A (base 100) is in cooldown, so it is out;
/// B (base 10), C (base 1) and D (base 90) compete. B and C have never been dispatched,
/// so both carry the maximal age and outrank D (age 1); between the two, B wins on base
/// score. B is reported as a leader by the datanode but its route entry carries no
/// leader peer, so `aggregate_candidates_by_datanode` drops it and
/// `process_datanode_gc` never runs for it: `update_full_listing_time` never moves its
/// `last_gc_time`, its age never resets, and it keeps winning the seat forever. C is
/// never dispatched, however long the scheduler runs.
///
/// Selection now drops regions the route cannot dispatch to, i.e. the candidate pool is
/// the dispatchable set, so the seat goes to C first (never dispatched, oldest) and A
/// and D take their turns afterwards. B is never dispatched.
#[tokio::test]
async fn test_gc_candidate_selection_skips_region_without_leader_peer() {
    init_default_ut_logging();

    const TABLE_ID: TableId = 1;
    /// `regions_per_table_threshold`: a single seat.
    const CAPACITY: usize = 1;
    /// Ticks the scenario runs for. The counterexample never dispatches the low score
    /// region, so any finite window is enough to observe the starvation.
    const ROUNDS: usize = 6;
    /// Bound on when the low score region must show up. It is the only region that has
    /// never been dispatched, so it is the oldest candidate and the fix dispatches it on
    /// the very first tick; the bound is loose enough to stay valid for any rotation
    /// based on age instead of pinning the exact round.
    const MAX_TICKS_TO_STARVED_REGION: usize = 3;

    let peer = Peer::new(1, "127.0.0.1:3001");
    let high_region = RegionId::new(TABLE_ID, 1); // A, base 100
    let alternate_region = RegionId::new(TABLE_ID, 2); // D, base 90
    let unroutable_region = RegionId::new(TABLE_ID, 3); // B, base 10, no leader peer
    let starved_region = RegionId::new(TABLE_ID, 4); // C, base 1

    // `sst_num` stays 0, so a region's base score is exactly its `file_removed_cnt`.
    let mut region_stats = Vec::new();
    for (region_id, score) in [
        (high_region, 100),
        (alternate_region, 90),
        (unroutable_region, 10),
        (starved_region, 1),
    ] {
        let mut stat = mock_region_stat(region_id, RegionRole::Leader, TEST_REGION_SIZE_200MB, 0);
        if let RegionManifestInfo::Mito {
            file_removed_cnt, ..
        } = &mut stat.region_manifest
        {
            *file_removed_cnt = score;
        }
        region_stats.push(stat);
    }

    let ctx = Arc::new(
        MockSchedulerCtx {
            table_to_region_stats: Arc::new(Mutex::new(Some(HashMap::from([(
                TABLE_ID,
                region_stats,
            )])))),
            gc_reports: Arc::new(Mutex::new(HashMap::from([
                (high_region, new_empty_report_with([high_region])),
                (alternate_region, new_empty_report_with([alternate_region])),
                (
                    unroutable_region,
                    new_empty_report_with([unroutable_region]),
                ),
                (starved_region, new_empty_report_with([starved_region])),
            ]))),
            ..Default::default()
        }
        .with_region_leaders(HashMap::from([(
            TABLE_ID,
            (
                TABLE_ID,
                vec![
                    (high_region, Some(peer.clone())),
                    (alternate_region, Some(peer.clone())),
                    // The counterexample: a leader region without a leader peer, so the
                    // aggregation step can only drop it.
                    (unroutable_region, None),
                    (starved_region, Some(peer.clone())),
                ],
            ),
        )])),
    );

    let config = GcSchedulerOptions {
        regions_per_table_threshold: CAPACITY,
        ..Default::default()
    };
    // The counterexample needs the cooldown to equal the ticker interval, otherwise the
    // high score regions stay eligible and the alternation below does not happen.
    assert_eq!(
        config.gc_cooldown_period, TICKER_INTERVAL,
        "the modelled starvation requires gc_cooldown_period == TICKER_INTERVAL"
    );

    let scheduler = new_scheduler(ctx.clone(), config);

    // Seed the two high score regions so they take the single seat in turn: A was
    // dispatched inside the current tick (still cooling down), D finished one cooldown
    // ago (eligible again, at age 1). B and C stay untracked, i.e. never dispatched,
    // which outranks every tracked region on age.
    let mut clock = LogicalClock::new();
    clock.seed(&scheduler, &[high_region], 0).await;
    clock.seed(&scheduler, &[alternate_region], 1).await;

    let mut previous: HashSet<RegionId> = HashSet::new();
    // First tick each region was dispatched on.
    let mut dispatched_at: HashMap<RegionId, usize> = HashMap::new();

    for round in 1..=ROUNDS {
        // From the second tick on, the group dispatched by the previous tick is exactly
        // the group still in cooldown at this tick boundary; everything else is past it
        // and keeps its relative age.
        if round > 1 {
            clock.tick(&scheduler, &previous, true).await;
        }

        ctx.begin_dispatch_round(round);
        scheduler
            .handle_tick()
            .await
            .unwrap_or_else(|e| panic!("round {round}: gc tick failed: {e:?}"));

        let records = ctx.dispatches_in_round(round);
        let dispatched: HashSet<RegionId> = records
            .iter()
            .flat_map(|record| record.region_ids.iter().copied())
            .collect();

        // A single seat, and never the same region twice.
        assert!(
            dispatched.len() <= CAPACITY,
            "round {round}: dispatched {} regions, more than the {CAPACITY} seat a table may \
             contribute: {records:?}",
            dispatched.len()
        );
        assert_eq!(
            dispatched.len(),
            records.iter().map(|r| r.region_ids.len()).sum::<usize>(),
            "round {round}: a region was dispatched twice in one tick: {records:?}"
        );
        // Everything that reaches a datanode resolves to the one reachable peer, and the
        // route-less region never does.
        for region_id in &dispatched {
            assert_eq!(
                route_leader(&ctx, TABLE_ID, *region_id),
                Some(peer.clone()),
                "round {round}: region {region_id} was dispatched without a leader peer"
            );
        }
        assert!(
            !dispatched.contains(&unroutable_region),
            "round {round}: {unroutable_region} has no leader peer in its route and cannot be \
             dispatched: {records:?}"
        );

        for region_id in &dispatched {
            dispatched_at.entry(*region_id).or_insert(round);
        }
        previous = dispatched;
    }

    // The high score regions are not dropped by the filter or by the age term: the
    // single seat still comes back around to them, so the starvation below cannot have
    // been fixed by dropping them.
    for region_id in [high_region, alternate_region] {
        assert!(
            dispatched_at.contains_key(&region_id),
            "the seat must keep reaching the high score regions, but {region_id} was never \
             dispatched over {ROUNDS} ticks: {dispatched_at:?}"
        );
    }

    // Core assertion: the low score region gets a dispatch within a bounded number of
    // ticks. Keyed on the counterexample, it holds the seat on every tick and is then
    // dropped as unroutable, so its age never resets.
    let starved_round = dispatched_at.get(&starved_region).copied();
    assert!(
        starved_round.is_some_and(|round| round <= MAX_TICKS_TO_STARVED_REGION),
        "region {starved_region} (base score 1) was not dispatched within \
         {MAX_TICKS_TO_STARVED_REGION} of {ROUNDS} ticks; it was dispatched in {starved_round:?}. \
         The seat always went to the route-less region {unroutable_region}, which \
         aggregation drops, so its last GC never advances and it keeps winning the seat. \
         Dispatches per round: {dispatched_at:?}"
    );
}
