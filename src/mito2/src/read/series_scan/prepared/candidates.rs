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

use std::cmp::Ordering;
use std::ops::Deref;
use std::sync::Arc;

use common_memory_manager::{CollectionInit, MemoryAccount, TrackVec};
use datafusion::execution::memory_pool::MemoryReservation;
use snafu::ResultExt;

use crate::error::{Result, ScanMemoryExhaustedSnafu};
use crate::read::series_scan::prepared::{Candidate, invalid};
use crate::series_index::MetricSeriesId;

/// Distinct series candidates collected from a sequence of readers.
///
/// Each reader appends its fresh keys to one run. Readers yield keys in canonical order, so a
/// finished run is sorted and runs are merged like a binary counter: k readers cost
/// O(N log k) comparisons instead of the O(N log N) of a tree insert per key. Lookups advance
/// one cursor per stacked run. Every stacked run is sorted and disjoint from the others.
///
/// Sorted input is the fast path, not a requirement: a reader whose keys go backwards falls
/// back to binary search, and its run is sorted and deduplicated when it finishes. Such a
/// reader's repeated fresh keys are materialized until then.
///
/// The reservation covers each candidate's heap bytes and every allocated candidate slot,
/// including spare capacity.
pub(crate) struct CandidateRuns {
    stack: Vec<(TrackVec<Candidate>, usize)>,
    run: TrackVec<Candidate>,
    /// The current reader's previous input key, including keys found to be duplicates.
    /// Empty before the reader’s first ID.
    last_input: Option<MetricSeriesId>,
    run_unsorted: bool,
    unsorted_runs: u64,
    account: MemoryAccount,
}

impl Drop for CandidateRuns {
    fn drop(&mut self) {
        let stack = std::mem::take(&mut self.stack);
        let run = std::mem::replace(&mut self.run, TrackVec::new());
        self.account.measure(|| drop((stack, run)));
    }
}

impl Default for CandidateRuns {
    fn default() -> Self {
        Self::new(MemoryAccount::default())
    }
}

pub(super) struct CandidateSet {
    values: TrackVec<Candidate>,
    account: MemoryAccount,
}

impl Drop for CandidateSet {
    fn drop(&mut self) {
        let values = std::mem::replace(&mut self.values, TrackVec::new());
        self.account.measure(|| drop(values));
    }
}

impl Deref for CandidateSet {
    type Target = TrackVec<Candidate>;

    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

impl CandidateRuns {
    pub(super) fn new(account: MemoryAccount) -> Self {
        Self {
            stack: Vec::new(),
            run: TrackVec::new(),
            last_input: None,
            run_unsorted: false,
            unsorted_runs: 0,
            account,
        }
    }

    /// Returns whether `key` is already a candidate.
    ///
    /// Within one reader, a repeated key must be adjacent or the reader is unsorted; fresh keys
    /// of the current reader are not searched until [`Self::finish_run`].
    pub(crate) fn contains(&mut self, key: MetricSeriesId) -> bool {
        if let Some(previous) = self.last_input {
            match key.cmp(&previous) {
                Ordering::Equal => return true,
                Ordering::Less if !self.run_unsorted => {
                    self.run_unsorted = true;
                    self.unsorted_runs += 1;
                }
                _ => {}
            }
        }
        self.last_input = Some(key);
        if self.run_unsorted {
            // Cursors only move forward, so they cannot answer a smaller key.
            return self.stack.iter().any(|(run, _)| {
                run.binary_search_by(|candidate| candidate.key.cmp(&key))
                    .is_ok()
            });
        }
        for (run, cursor) in &mut self.stack {
            *cursor = gallop(run, *cursor, key);
            if run
                .get(*cursor)
                .is_some_and(|candidate| candidate.key == key)
            {
                return true;
            }
        }
        false
    }

    /// Adds a key that [`Self::contains`] did not find, charging it before it is stored.
    pub(crate) fn push(
        &mut self,
        candidate: Candidate,
        reservation: &MemoryReservation,
    ) -> Result<()> {
        let additional = if self.run.len() == self.run.capacity() {
            self.run.capacity().max(16)
        } else {
            0
        };
        let slot_bytes = additional * SLOT_BYTES;
        reservation
            .try_grow(candidate.heap_bytes() + slot_bytes)
            .context(ScanMemoryExhaustedSnafu)?;
        if additional > 0 {
            let before = self.account.requested();
            self.account.measure(|| self.run.reserve_exact(additional));
            self.reconcile(reservation, before + slot_bytes);
        }
        self.run.push(candidate);
        Ok(())
    }

    /// Closes the current reader's run. Call it before each reader starts.
    pub(crate) fn finish_run(&mut self, reservation: &MemoryReservation) -> Result<()> {
        for (_, cursor) in &mut self.stack {
            *cursor = 0;
        }
        self.last_input = None;
        let before = self.account.requested();
        let mut run = std::mem::replace(&mut self.run, TrackVec::new());
        if std::mem::take(&mut self.run_unsorted) {
            run.sort_unstable_by_key(|candidate| candidate.key);
            let mut released = 0;
            run.dedup_by(|dropped, kept| {
                let duplicate = dropped.key == kept.key;
                if duplicate {
                    released += dropped.heap_bytes();
                }
                duplicate
            });
            reservation.shrink(released);
            self.account.measure(|| run.shrink_to_fit());
        }
        if !run.is_empty() {
            self.stack.push((run, 0));
        } else {
            self.account.measure(|| drop(run));
        }
        self.reconcile(reservation, before);
        while let [.., (below, _), (top, _)] = self.stack.as_slice()
            && top.len() * 2 >= below.len()
        {
            self.merge_top(reservation)?;
        }
        Ok(())
    }

    pub(crate) fn len(&self) -> usize {
        self.run.len() + self.stack.iter().map(|(run, _)| run.len()).sum::<usize>()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Readers whose keys went backwards at least once.
    pub(crate) fn unsorted_runs(&self) -> u64 {
        self.unsorted_runs
    }

    /// Snapshots the keys selected so far in key order. The current run must be finished
    /// and the stack collapsed.
    pub(crate) fn keys(&self) -> Arc<[MetricSeriesId]> {
        debug_assert!(self.run.is_empty() && self.stack.len() <= 1);
        self.stack
            .first()
            .map(|(run, _)| run.iter().map(|c| c.key).collect())
            .unwrap_or_else(|| Arc::from([]))
    }

    /// Returns one candidate per ID in strictly increasing order, including in append mode. Their charge stays in `reservation`.
    pub(crate) fn into_sorted(mut self, reservation: &MemoryReservation) -> Result<CandidateSet> {
        self.finish_run(reservation)?;
        self.collapse(reservation)?;
        let before = self.account.requested();
        if let Some((run, _)) = self.stack.last_mut() {
            self.account.measure(|| run.shrink_to_fit());
        }
        self.reconcile(reservation, before);
        let values = match self.stack.pop() {
            Some((run, _)) => run,
            None => std::mem::replace(&mut self.run, TrackVec::new()),
        };
        Ok(CandidateSet {
            values,
            account: self.account.clone(),
        })
    }

    pub(crate) fn collapse(&mut self, reservation: &MemoryReservation) -> Result<()> {
        while self.stack.len() > 1 {
            self.merge_top(reservation)?;
        }
        Ok(())
    }

    /// Merges the two topmost runs. The output buffer is charged before it is allocated,
    /// while both inputs are still held.
    fn merge_top(&mut self, reservation: &MemoryReservation) -> Result<()> {
        let Some((top, _)) = self.stack.pop() else {
            return Err(invalid("merging fewer than two candidate runs"));
        };
        let Some((below, _)) = self.stack.pop() else {
            self.account.measure(|| drop(top));
            return Err(invalid("merging fewer than two candidate runs"));
        };
        let len = top.len() + below.len();
        let before = self.account.requested();
        let precharged = len * SLOT_BYTES;
        if let Err(error) = reservation
            .try_grow(precharged)
            .context(ScanMemoryExhaustedSnafu)
        {
            // The popped runs free here, so the release settles before the error returns.
            self.account.measure(|| drop((top, below)));
            return Err(error);
        }
        let merged = self.account.measure(|| {
            let mut merged = TrackVec::with_capacity(len);
            let mut top = top.into_iter().peekable();
            let mut below = below.into_iter().peekable();
            while let (Some(a), Some(b)) = (below.peek(), top.peek()) {
                let next = if a.key < b.key {
                    below.next()
                } else {
                    top.next()
                };
                merged.extend(next);
            }
            merged.extend(below);
            merged.extend(top);
            merged
        });
        self.stack.push((merged, 0));
        self.reconcile(reservation, before + precharged);
        Ok(())
    }

    /// Reconciles the slot charge with the bytes the shared allocator holds after an
    /// operation whose allocation was charged beforehand.
    fn reconcile(&self, reservation: &MemoryReservation, charged: usize) {
        let actual = self.account.requested();
        reservation.resize(reservation.size() - charged + actual);
    }
}

const SLOT_BYTES: usize = size_of::<Candidate>();

/// Returns the first position at or after `from` whose key is not less than `key`.
///
/// The answer is usually within a few slots of `from`, so probe outward before bisecting;
/// a plain bisection over the remainder touches distant keys on every lookup.
fn gallop(run: &[Candidate], from: usize, key: MetricSeriesId) -> usize {
    let less = |i: usize| run[i].key < key;
    let mut low = from;
    let mut step = 1;
    while low < run.len() && less(low) {
        let next = low + step;
        if next >= run.len() || !less(next) {
            let high = next.min(run.len());
            return low + 1 + run[low + 1..high].partition_point(|c| c.key < key);
        }
        low = next;
        step *= 2;
    }
    low
}
