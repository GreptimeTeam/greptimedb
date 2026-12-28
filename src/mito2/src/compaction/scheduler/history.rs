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

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use prometheus::IntCounterVec;

use crate::compaction::twcs::{PickClass, WindowCandidate};
use crate::metrics::TWCS_SELECTED_CANDIDATES;

/// Waiting compensation starts after one minute. This is a promotion threshold,
/// not a deadline: an executing batch is never preempted to run an overdue pick.
/// It is checked at pick time and does not wake the scheduler on its own.
const PROMOTION_DELAY: Duration = Duration::from_secs(60);

/// A work identity survives file replacement and picking epochs, but not a region
/// incarnation. Different classes in the same window retain independent ages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PickKey {
    /// Window identity, independent of the current input files.
    pub(crate) window: i64,
    /// Work category whose waiting age is tracked independently in this window.
    pub(crate) class: PickClass,
}

impl From<&WindowCandidate> for PickKey {
    fn from(candidate: &WindowCandidate) -> Self {
        Self {
            window: candidate.window,
            class: candidate.pick.class,
        }
    }
}

/// Region-resident scheduling metadata. It owns no file handles or reservations.
/// Planning works on a private snapshot; the accepted plan consumes one fairness
/// turn per selected key. Execution success or failure does not rewrite ages.
#[derive(Debug, Clone)]
pub(crate) struct PickHistory {
    /// First observation or last fairness turn for each eligible key.
    /// Repeated picks preserve this timestamp until the key is selected.
    waiting: HashMap<PickKey, Instant>,
    selected_metrics: IntCounterVec,
}

impl Default for PickHistory {
    fn default() -> Self {
        Self {
            waiting: HashMap::new(),
            selected_metrics: TWCS_SELECTED_CANDIDATES.clone(),
        }
    }
}

/// Ascending fairness order: promoted work, oldest age, class, then newest window.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct PickPriority {
    not_promoted: bool,
    since: Option<Instant>,
    class: PickClass,
    window: Reverse<i64>,
}

impl PickHistory {
    /// Refreshes all eligible identities before selection limits hide any work.
    /// Preserves surviving ages and drops absent keys without changing selection.
    fn observe(&mut self, keys: impl Iterator<Item = PickKey>, now: Instant) {
        let live: HashSet<_> = keys.collect();
        self.waiting.retain(|key, _| live.contains(key));
        for key in live {
            self.waiting.entry(key).or_insert(now);
        }
    }

    /// Returns an ascending sort key: promoted work first, oldest waiting first.
    /// Below [`PROMOTION_DELAY`], age does not affect class/newest-window ordering.
    /// One shared `now` keeps the comparator consistent across the entire sort.
    fn priority(&self, key: PickKey, now: Instant) -> PickPriority {
        let overdue = self
            .waiting
            .get(&key)
            .copied()
            .filter(|since| now.saturating_duration_since(*since) >= PROMOTION_DELAY);
        PickPriority {
            not_promoted: overdue.is_none(),
            since: overdue,
            class: key.class,
            window: Reverse(key.window),
        }
    }

    /// Observes all eligible work and ranks one alternative per window without
    /// consuming a fairness turn. The caller acknowledges only attempted work
    /// after applying its output budget and semantic closure policy.
    pub(crate) fn rank_candidates(
        &mut self,
        mut candidates: Vec<WindowCandidate>,
        now: Instant,
    ) -> Vec<WindowCandidate> {
        self.observe(candidates.iter().map(PickKey::from), now);
        candidates.sort_by_key(|candidate| self.priority(PickKey::from(candidate), now));
        // Alternatives may share files or semantic dependencies within a window.
        let mut windows = HashSet::new();
        candidates.retain(|candidate| windows.insert(candidate.window));
        candidates
    }

    /// Consumes turns for attempted seeds, including absorbed or rejected closure
    /// seeds, but not work left behind by the output budget. Only an accepted
    /// plan installs this private snapshot; execution never updates waiting ages.
    pub(crate) fn acknowledge(&mut self, keys: impl Iterator<Item = PickKey>, now: Instant) {
        for key in keys {
            let since = self.waiting.entry(key).or_insert(now);
            // Several groups can serve the same window/class. Count each seed,
            // but only its first acknowledgement consumes the key's waiting age.
            let priority = if now.saturating_duration_since(*since) >= PROMOTION_DELAY {
                "promoted"
            } else {
                "normal"
            };
            *since = now;
            self.selected_metrics
                .with_label_values(&[key.class.as_str(), priority])
                .inc();
        }
    }
}

#[cfg(test)]
impl PickHistory {
    /// Uses isolated metric handles while retaining the production acknowledgement path.
    pub(crate) fn with_selected_metrics_for_test(selected_metrics: IntCounterVec) -> Self {
        Self {
            waiting: HashMap::new(),
            selected_metrics,
        }
    }

    /// Seeds waiting ages for cross-module scheduling tests.
    pub(crate) fn observe_for_test(&mut self, keys: impl Iterator<Item = PickKey>, now: Instant) {
        self.observe(keys, now);
    }

    /// Seeds one waiting age without pruning unrelated keys.
    pub(crate) fn seed_for_test(&mut self, key: PickKey, now: Instant) {
        self.waiting.insert(key, now);
    }

    /// Inspects promoted ages without exposing the private priority representation.
    pub(crate) fn promoted_since_for_test(&self, key: PickKey, now: Instant) -> Option<Instant> {
        self.priority(key, now).since
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(window: i64, class: PickClass) -> PickKey {
        PickKey { window, class }
    }

    #[test]
    fn test_aging_survives_repicks_and_other_service() {
        let start = Instant::now();
        let l0 = key(100, PickClass::L0Merge);
        let old = key(0, PickClass::FileReduction);
        let overlap = key(0, PickClass::OverlapResolution);
        let mut history = PickHistory::default();
        history.observe([l0, old, overlap].into_iter(), start);
        assert!(history.priority(l0, start) < history.priority(old, start));
        for seconds in 1..=60 {
            let now = start + Duration::from_secs(seconds);
            history.observe([l0, old, overlap].into_iter(), now);
            history.seed_for_test(l0, now);
        }
        let now = start + PROMOTION_DELAY;
        assert!(history.priority(old, now) < history.priority(l0, now));
        history.seed_for_test(old, now);
        assert!(history.priority(overlap, now) < history.priority(old, now));
    }

    #[test]
    fn test_multiple_groups_consume_one_promoted_turn() {
        let metrics = IntCounterVec::new(
            prometheus::Opts::new("test_multi_group_turns", "turns"),
            &["class", "priority"],
        )
        .unwrap();
        let mut history = PickHistory::with_selected_metrics_for_test(metrics.clone());
        let start = Instant::now();
        let now = start + PROMOTION_DELAY;
        let l0 = key(1, PickClass::L0Merge);
        let l1 = key(1, PickClass::FileReduction);
        history.observe([l0, l1].into_iter(), start);
        history.acknowledge([l0; 3].into_iter(), now);
        assert_eq!(now, history.waiting[&l0]);
        assert_eq!(start, history.waiting[&l1]);
        assert_eq!(
            1,
            metrics.with_label_values(&["l0_merge", "promoted"]).get()
        );
        assert_eq!(2, metrics.with_label_values(&["l0_merge", "normal"]).get());
    }

    #[test]
    fn test_old_windows_progress_and_obsolete_work_is_pruned() {
        let start = Instant::now();
        let old = key(0, PickClass::L0Merge);
        let new = key(1, PickClass::L0Merge);
        let mut history = PickHistory::default();
        history.observe([old].into_iter(), start);
        let now = start + PROMOTION_DELAY;
        history.observe([old, new].into_iter(), now);
        assert!(history.priority(old, now) < history.priority(new, now));
        history.observe([new].into_iter(), now);
        assert_eq!(1, history.waiting.len());
        assert!(!history.waiting.contains_key(&old));
        history.observe(std::iter::empty(), now);
        assert!(history.waiting.is_empty());
    }
}
