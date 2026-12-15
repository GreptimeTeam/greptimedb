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
use std::sync::Arc;

use datafusion::execution::memory_pool::MemoryReservation;
use snafu::ResultExt;

use crate::error::{Result, ScanMemoryExhaustedSnafu};
use crate::read::series_scan::prepared::{Candidate, invalid};
use crate::series_index::identity::ExactSeriesKey;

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
/// including spare capacity, so it tracks what the runs hold rather than how many keys are
/// live.
#[derive(Default)]
pub(crate) struct CandidateRuns {
    stack: Vec<(Vec<Candidate>, usize)>,
    run: Vec<Candidate>,
    /// Candidate slots charged to the reservation.
    slots: usize,
    /// The current reader's previous input key, including keys found to be duplicates.
    /// Empty before the reader's first key; a valid key always has a prefix.
    last_input: Vec<u8>,
    run_unsorted: bool,
    unsorted_runs: u64,
}

impl CandidateRuns {
    /// Returns whether `key` is already a candidate.
    ///
    /// Within one reader, a repeated key must be adjacent or the reader is unsorted; fresh keys
    /// of the current reader are not searched until [`Self::finish_run`].
    pub(crate) fn contains(&mut self, key: &[u8]) -> bool {
        if !self.last_input.is_empty() {
            match key.cmp(self.last_input.as_slice()) {
                Ordering::Equal => return true,
                Ordering::Less if !self.run_unsorted => {
                    self.run_unsorted = true;
                    self.unsorted_runs += 1;
                }
                _ => {}
            }
        }
        self.last_input.clear();
        self.last_input.extend_from_slice(key);
        if self.run_unsorted {
            // Cursors only move forward, so they cannot answer a smaller key.
            return self.stack.iter().any(|(run, _)| {
                run.binary_search_by(|candidate| candidate.key.bytes().cmp(key))
                    .is_ok()
            });
        }
        for (run, cursor) in &mut self.stack {
            *cursor = gallop(run, *cursor, key);
            if run
                .get(*cursor)
                .is_some_and(|candidate| candidate.key.bytes() == key)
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
        reservation
            .try_grow(candidate.heap_bytes() + additional * SLOT_BYTES)
            .context(ScanMemoryExhaustedSnafu)?;
        if additional > 0 {
            self.run.reserve_exact(additional);
            self.slots += additional;
            self.settle_slots(reservation);
        }
        self.run.push(candidate);
        Ok(())
    }

    /// Closes the current reader's run. Call it before each reader starts.
    pub(crate) fn finish_run(&mut self, reservation: &MemoryReservation) -> Result<()> {
        for (_, cursor) in &mut self.stack {
            *cursor = 0;
        }
        self.last_input.clear();
        let mut run = std::mem::take(&mut self.run);
        if std::mem::take(&mut self.run_unsorted) {
            run.sort_unstable_by(|a, b| a.key.cmp(&b.key));
            let mut released = 0;
            run.dedup_by(|dropped, kept| {
                let duplicate = dropped.key == kept.key;
                if duplicate {
                    released += dropped.heap_bytes();
                }
                duplicate
            });
            reservation.shrink(released);
            run.shrink_to_fit();
        }
        if !run.is_empty() {
            self.stack.push((run, 0));
        }
        self.settle_slots(reservation);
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
    pub(crate) fn keys(&self) -> Arc<[ExactSeriesKey]> {
        debug_assert!(self.run.is_empty() && self.stack.len() <= 1);
        self.stack
            .first()
            .map(|(run, _)| run.iter().map(|c| c.key.clone()).collect())
            .unwrap_or_else(|| Arc::from([]))
    }

    /// Returns every candidate in key order. Their charge stays in `reservation`.
    pub(crate) fn into_sorted(mut self, reservation: &MemoryReservation) -> Result<Vec<Candidate>> {
        self.finish_run(reservation)?;
        self.collapse(reservation)?;
        if let Some((run, _)) = self.stack.last_mut() {
            run.shrink_to_fit();
        }
        self.settle_slots(reservation);
        Ok(self.stack.pop().map(|(run, _)| run).unwrap_or_default())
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
        let (Some((top, _)), Some((below, _))) = (self.stack.pop(), self.stack.pop()) else {
            return Err(invalid("merging fewer than two candidate runs"));
        };
        let len = top.len() + below.len();
        reservation
            .try_grow(len * SLOT_BYTES)
            .context(ScanMemoryExhaustedSnafu)?;
        self.slots += len;
        let mut merged = Vec::with_capacity(len);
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
        self.stack.push((merged, 0));
        self.settle_slots(reservation);
        Ok(())
    }

    /// Matches the slot charge to the capacity the runs hold. Growth was charged before it
    /// was allocated; this releases freed or shrunk buffers.
    fn settle_slots(&mut self, reservation: &MemoryReservation) {
        let slots = self.run.capacity()
            + self
                .stack
                .iter()
                .map(|(run, _)| run.capacity())
                .sum::<usize>();
        match slots.cmp(&self.slots) {
            Ordering::Greater => reservation.grow((slots - self.slots) * SLOT_BYTES),
            Ordering::Less => reservation.shrink((self.slots - slots) * SLOT_BYTES),
            Ordering::Equal => {}
        }
        self.slots = slots;
    }
}

const SLOT_BYTES: usize = size_of::<Candidate>();

/// Returns the first position at or after `from` whose key is not less than `key`.
///
/// The answer is usually within a few slots of `from`, so probe outward before bisecting;
/// a plain bisection over the remainder touches distant keys on every lookup.
fn gallop(run: &[Candidate], from: usize, key: &[u8]) -> usize {
    let less = |i: usize| run[i].key.bytes() < key;
    let mut low = from;
    let mut step = 1;
    while low < run.len() && less(low) {
        let next = low + step;
        if next >= run.len() || !less(next) {
            let high = next.min(run.len());
            return low + 1 + run[low + 1..high].partition_point(|c| c.key.bytes() < key);
        }
        low = next;
        step *= 2;
    }
    low
}
