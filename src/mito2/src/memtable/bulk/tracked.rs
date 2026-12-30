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

//! Arrow allocations owned by installed parts and pinned by readers.
//! A derived part keeps only the charges of buffers it reused, never its parents.

use std::collections::{HashMap, hash_map::Entry};
use std::sync::{Arc, Mutex, Weak};

use datatypes::arrow::array::{Array, ArrayData};
use datatypes::arrow::record_batch::RecordBatch;

use crate::memtable::bulk::part::{BulkPart, decoded_size};
use crate::memtable::{AllocTracker, MemoryCharge};

/// A buffer slice has the same base pointer and capacity as its allocation.
/// Only compare addresses while the corresponding batches are alive.
type Layout = Vec<(usize, usize)>;

fn collect(data: &ArrayData, layout: &mut Layout) {
    for buffer in data
        .buffers()
        .iter()
        .chain(data.nulls().map(|n| n.buffer()))
    {
        if buffer.capacity() > 0 {
            layout.push((buffer.data_ptr().addr().get(), buffer.capacity()));
        }
    }
    for child in data.child_data() {
        collect(child, layout);
    }
}

fn inspect(batches: &[RecordBatch], decoded: Option<&mut usize>) -> Layout {
    let mut layout = Vec::with_capacity(batches.first().map_or(0, RecordBatch::num_columns));
    let mut decoded = decoded;
    for column in batches.iter().flat_map(RecordBatch::columns) {
        let data = column.to_data();
        collect(&data, &mut layout);
        if let Some(bytes) = decoded.as_deref_mut() {
            *bytes += decoded_size(&data);
        }
    }
    layout.sort_unstable();
    layout.dedup();
    layout
}

pub(super) fn batches_estimated_size(batches: &[RecordBatch]) -> usize {
    inspect(batches, None).iter().map(|e| e.1).sum()
}

/// Ownership begins after WAL and schema conversion. Raw BulkPart stays usable outside Mito.
pub(super) struct TrackedRecordBatch {
    pub(super) part: BulkPart,
    pub(super) memory: Arc<BatchMemory>,
}

impl TrackedRecordBatch {
    pub(super) fn new(
        part: BulkPart,
        tracker: &Arc<AllocTracker>,
        source: &mut Derivation<'_>,
    ) -> Self {
        let memory = source.track(std::slice::from_ref(&part.batch), tracker);
        Self { part, memory }
    }
}

/// The set of shared charges at installation never changes. Promotion of
/// private buffers only affects the lifetime of charges after replacement.
#[derive(Debug)]
pub(crate) struct BatchMemory {
    pub(super) retained: usize,
    pub(super) decoded: usize,
    shared: Vec<(usize, Arc<MemoryCharge>)>,
    partitioned: Vec<(usize, Arc<MemoryCharge>)>,
    private: Mutex<Private>,
}

#[derive(Debug)]
struct Private {
    charge: MemoryCharge,
    promoted: Vec<(usize, Arc<MemoryCharge>)>,
}

impl BatchMemory {
    fn new(
        retained: usize,
        decoded: usize,
        shared: Vec<(usize, Arc<MemoryCharge>)>,
        partitioned: Vec<(usize, Arc<MemoryCharge>)>,
        charge: MemoryCharge,
    ) -> Arc<Self> {
        Arc::new(Self {
            retained,
            decoded,
            shared,
            partitioned,
            private: Mutex::new(Private {
                charge,
                promoted: vec![],
            }),
        })
    }

    pub(super) fn encoded(charge: MemoryCharge) -> Arc<Self> {
        Self::new(charge.bytes(), 0, vec![], vec![], charge)
    }

    fn share(&self, id: usize, bytes: usize) -> Arc<MemoryCharge> {
        if let Ok(i) = self.shared.binary_search_by_key(&id, |e| e.0) {
            return self.shared[i].1.clone();
        }

        // Only a merge promoting previously private storage needs synchronization.
        // Splitting a reservation and publishing its token must be one operation.
        let mut private = self.private.lock().unwrap_or_else(|e| e.into_inner());
        match private.promoted.binary_search_by_key(&id, |e| e.0) {
            Ok(i) => private.promoted[i].1.clone(),
            Err(i) => {
                let charge = Arc::new(private.charge.split(bytes));
                private.promoted.insert(i, (id, charge.clone()));
                charge
            }
        }
    }
}

enum Source<'a> {
    /// The incoming batch is not installed. Charge only what a partition retains.
    Input(Weak<MemoryCharge>),
    Installed(&'a BatchMemory),
}

/// Short-lived index for one split or merge. Separate writes are independent roots,
/// even when an in-process caller resubmits a slice of the same allocation.
#[derive(Default)]
pub struct Derivation<'a> {
    inputs: Vec<(usize, Source<'a>)>,
}

impl<'a> Derivation<'a> {
    pub(in crate::memtable) fn partition(input: &'a RecordBatch) -> Self {
        Self {
            inputs: inspect(std::slice::from_ref(input), None)
                .into_iter()
                .map(|(id, _)| (id, Source::Input(Weak::new())))
                .collect(),
        }
    }

    pub(super) fn merge(
        parents: impl Iterator<Item = (&'a [RecordBatch], &'a BatchMemory)>,
    ) -> Self {
        let mut inputs = Vec::new();
        for (batches, memory) in parents {
            inputs.extend(
                inspect(batches, None)
                    .into_iter()
                    .map(|(id, _)| (id, Source::Installed(memory))),
            );
        }
        inputs.sort_unstable_by_key(|e| e.0);
        inputs.dedup_by_key(|e| e.0);
        Self { inputs }
    }

    pub(super) fn unordered(parts: &'a [TrackedRecordBatch]) -> Self {
        Self::merge(
            parts
                .iter()
                .map(|p| (std::slice::from_ref(&p.part.batch), p.memory.as_ref())),
        )
    }

    /// Multi-part batches are installed together. Deduplicate the entire output,
    /// including slices of buffers that did not exist in any input.
    pub(super) fn track(
        &mut self,
        batches: &[RecordBatch],
        tracker: &Arc<AllocTracker>,
    ) -> Arc<BatchMemory> {
        self.track_with_overhead(batches, tracker, 0)
    }

    pub(super) fn track_with_overhead(
        &mut self,
        batches: &[RecordBatch],
        tracker: &Arc<AllocTracker>,
        overhead: usize,
    ) -> Arc<BatchMemory> {
        let mut decoded = 0;
        let layout = inspect(batches, Some(&mut decoded));
        if self.inputs.is_empty() {
            let retained = overhead + layout.iter().map(|e| e.1).sum::<usize>();
            return BatchMemory::new(retained, decoded, vec![], vec![], tracker.charge(retained));
        }

        let mut shared = Vec::new();
        let mut partitioned = Vec::new();
        let mut retained = overhead;
        let mut private = overhead;
        let mut i = 0;
        for (id, bytes) in layout {
            retained += bytes;
            while i < self.inputs.len() && self.inputs[i].0 < id {
                i += 1;
            }
            if i == self.inputs.len() || self.inputs[i].0 != id {
                private += bytes;
                continue;
            }
            match &mut self.inputs[i].1 {
                Source::Input(slot) => {
                    let token = slot.upgrade().unwrap_or_else(|| {
                        let charge = Arc::new(tracker.charge(bytes));
                        *slot = Arc::downgrade(&charge);
                        charge
                    });
                    partitioned.push((id, token));
                }
                Source::Installed(memory) => {
                    if let Ok(index) = memory.partitioned.binary_search_by_key(&id, |e| e.0) {
                        partitioned.push(memory.partitioned[index].clone());
                    } else {
                        shared.push((id, memory.share(id, bytes)));
                    }
                }
            }
        }
        BatchMemory::new(
            retained,
            decoded,
            shared,
            partitioned,
            tracker.charge(private),
        )
    }
}

/// Installed bytes, independent of readers pinning replaced parts. Each split
/// installs at most one fragment per memtable. Only split tokens can overlap
/// between memtables, even after merges promote private buffers.
#[derive(Default)]
pub struct MemoryUsage {
    pub(crate) bytes: usize,
    // Weak prevents address reuse during a scan without pinning the reservation.
    seen: HashMap<usize, (Weak<MemoryCharge>, usize)>,
}

impl MemoryUsage {
    pub(super) fn add(&mut self, memory: &BatchMemory) {
        self.bytes += memory.retained;
        for (_, token) in &memory.partitioned {
            let old = self.seen.insert(
                Arc::as_ptr(token).addr(),
                (Arc::downgrade(token), token.bytes()),
            );
            debug_assert!(old.is_none());
        }
    }

    pub(super) fn remove(&mut self, memory: &BatchMemory) {
        self.bytes -= memory.retained;
        for (_, token) in &memory.partitioned {
            let old = self.seen.remove(&Arc::as_ptr(token).addr());
            debug_assert!(old.is_some());
        }
    }

    pub(super) fn accumulate(&mut self, installed: &Self) {
        self.bytes += installed.bytes;
        for (&id, token) in &installed.seen {
            match self.seen.entry(id) {
                Entry::Occupied(_) => self.bytes -= token.1,
                Entry::Vacant(slot) => {
                    slot.insert(token.clone());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use datatypes::arrow::array::{ArrayRef, UInt32Array};

    use super::*;

    #[test]
    fn concurrent_promotion_charges_once() -> Result<(), Box<dyn Error>> {
        let tracker = Arc::new(AllocTracker::new(None));
        let parent = BatchMemory::new(96, 96, vec![], vec![], tracker.charge(96));
        let (first, second) = std::thread::scope(|scope| {
            let first = scope.spawn(|| parent.share(1, 64));
            let second = parent.share(1, 64);
            (first.join(), second)
        });
        let first = first.map_err(|_| "promotion failed")?;
        assert!(Arc::ptr_eq(&first, &second));
        let mut current = MemoryUsage::default();
        current.add(&parent);
        assert_eq!(current.bytes, 96);
        drop((first, second));
        assert_eq!(tracker.bytes_allocated(), 96);
        drop(parent);
        assert_eq!(tracker.bytes_allocated(), 0);
        Ok(())
    }

    #[test]
    fn merge_inherits_only_surviving_buffers_across_generations() -> Result<(), Box<dyn Error>> {
        let tracker = Arc::new(AllocTracker::new(None));
        let column = || Arc::new(UInt32Array::from_iter_values(0..64)) as ArrayRef;
        let original = [RecordBatch::try_from_iter([
            ("a", column()),
            ("b", column()),
        ])?];
        let bytes = original[0].column(0).to_data().buffers()[0].capacity();
        let reader = Derivation::default().track(&original, &tracker);
        let middle = [RecordBatch::try_from_iter([
            ("a", original[0].column(0).clone()),
            ("c", column()),
            ("d", column()),
        ])?];
        let parent = Derivation::merge([(&original[..], reader.as_ref())].into_iter())
            .track(&middle, &tracker);
        let output = [middle[0].project(&[0, 1])?];
        let current = Derivation::merge([(&middle[..], parent.as_ref())].into_iter())
            .track(&output, &tracker);

        assert_eq!(4 * bytes, tracker.bytes_allocated());
        drop((middle, parent)); // d belongs only to the intermediate generation.
        assert_eq!(3 * bytes, tracker.bytes_allocated());
        drop((original, reader)); // b was pinned by the reader.
        assert_eq!(2 * bytes, tracker.bytes_allocated());
        assert_eq!(2 * bytes, current.retained);
        drop((output, current));
        assert_eq!(0, tracker.bytes_allocated());
        Ok(())
    }

    #[test]
    fn replacement_reuses_only_one_column() -> Result<(), Box<dyn Error>> {
        let column = || Arc::new(UInt32Array::from_iter_values(0..64)) as ArrayRef;
        let input = RecordBatch::try_from_iter([("a", column()), ("b", column())])?;
        let bytes = input.column(0).to_data().buffers()[0].capacity();
        let tracker = Arc::new(AllocTracker::new(None));
        let parents = std::slice::from_ref(&input);
        let reader = Derivation::default().track(parents, &tracker);
        let output = RecordBatch::try_from_iter([("a", input.column(0).clone()), ("b", column())])?;
        // The two slices also share a new allocation absent from the input.
        let slices = [output.slice(0, 32), output.slice(32, 32)];
        let memory =
            Derivation::merge([(parents, reader.as_ref())].into_iter()).track(&slices, &tracker);
        assert_eq!(memory.retained, 2 * bytes);
        assert_eq!(tracker.bytes_allocated(), 3 * bytes);
        let mut current = MemoryUsage::default();
        current.add(&memory);
        assert_eq!(current.bytes, 2 * bytes);
        assert!(current.seen.is_empty());
        drop(reader);
        assert_eq!(tracker.bytes_allocated(), 2 * bytes);
        drop(memory);
        assert_eq!(tracker.bytes_allocated(), 0);
        Ok(())
    }
}
