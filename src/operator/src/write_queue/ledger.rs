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

use std::fmt;
use std::sync::{Arc, Mutex};

/// Estimated fixed overhead charged for the inline `AdmittedRecord` layout:
/// the inline `Record`, the two `Arc` pointers, the payload `ChargeGuard` and
/// the `Option<CompletionHandle>`. It excludes the heap allocations those
/// pointers refer to; the completion entry and record-slot allocations are
/// charged separately by `PER_COMPLETION_OVERHEAD` and are not counted again
/// here. A layout test pins it to at least `size_of::<AdmittedRecord>()`.
pub(crate) const PER_RECORD_OVERHEAD: u64 = 328;

/// Estimated fixed overhead charged for completion state that can outlive a
/// settled record. It covers the `Arc<CompletionEntry>` allocation and the
/// shared `Arc<ChargeGuard>` record-slot allocation, including both `Arc`
/// headers. A caller-held completion handle keeps both allocations alive
/// after settlement releases the payload charge. A test pins the layout.
const PER_COMPLETION_OVERHEAD: u64 = 144;

/// Why a candidate record was not admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectReason {
    /// The queue is closed.
    Closed,
    /// The queue is draining, so new records are not admitted.
    Unavailable,
    /// The record failed admission validation: its region id and planning-time
    /// table identity disagreed, or its retained request did not target the
    /// record's region.
    InvalidRecord,
    /// The record retained a shared charge owned by another ledger.
    ForeignCharge,
    /// The admission's entry-id counter cannot allocate another id.
    IdExhausted,
    /// The admission cannot compute the absolute retry deadline.
    DeadlineOverflow,
    /// A queue mutex was poisoned by a panicking holder.
    Poisoned,
    /// The record budget is exhausted by already-admitted records.
    FullRecords,
    /// The byte budget is exhausted by already-retained charges.
    FullBytes,
    /// The whole record charge cannot fit the byte budget even in an empty
    /// ledger.
    RecordTooLarge,
    /// The caller reported the record's retained charge as unmeasurable.
    Unmeasurable,
}

/// Tracks the estimated retained charge of the process-local write queue.
///
/// The byte budget bounds an estimate of retained allocations, not process
/// RSS: a record is charged its caller-estimated exclusive dynamic bytes plus
/// fixed per-record and per-completion overheads, and an allocation shared by
/// several records is charged once through the guard they share. The fixed
/// per-record overhead covers the inline `AdmittedRecord` layout, while the
/// per-completion overhead covers the completion allocations it keeps alive.
///
/// The record budget counts an admitted record until its record-slot charge is
/// released, including a record whose payload is already gone while a caller
/// still holds its completion handle. The completion charge is held by the
/// completion entry, released with the last reference to the entry. Clones
/// share one accounting state.
#[derive(Clone)]
pub struct MemoryLedger {
    max_bytes: u64,
    max_records: u64,
    state: Arc<Mutex<LedgerState>>,
}

/// Holds one reservation in a [`MemoryLedger`] and releases it when dropped.
#[derive(Debug)]
pub struct ChargeGuard {
    ledger: Arc<Mutex<LedgerState>>,
    charge: Charge,
}

/// Charges acquired atomically for one record publication.
pub(crate) struct AdmissionCharges {
    /// Exclusive payload bytes plus the per-record overhead.
    pub payload: ChargeGuard,
    /// The per-completion overhead held by the completion entry.
    pub completion: ChargeGuard,
    /// The charge for one admitted record.
    pub record_slot: ChargeGuard,
}

#[derive(Debug)]
struct LedgerState {
    retained_bytes: u64,
    retained_records: u64,
}

#[derive(Debug, Clone, Copy)]
enum Charge {
    Bytes(u64),
    Record,
}

impl MemoryLedger {
    /// Creates a ledger with the given retained-byte and record limits.
    pub fn new(max_bytes: u64, max_records: u64) -> Self {
        Self {
            max_bytes,
            max_records,
            state: Arc::new(Mutex::new(LedgerState {
                retained_bytes: 0,
                retained_records: 0,
            })),
        }
    }

    /// Reserves exactly `bytes` for a shared or already-materialized allocation.
    /// A caller creating a `SharedCharge` must include the shared backing
    /// allocation and the `Arc<ChargeGuard>` wrapper in `bytes`; this method
    /// adds no wrapper overhead.
    pub fn reserve(&self, bytes: u64) -> Result<ChargeGuard, RejectReason> {
        let mut state = self.state.lock().map_err(|_| RejectReason::Poisoned)?;
        let retained_bytes = state
            .retained_bytes
            .checked_add(bytes)
            .ok_or(RejectReason::FullBytes)?;
        if retained_bytes > self.max_bytes {
            return Err(RejectReason::FullBytes);
        }

        state.retained_bytes = retained_bytes;
        Ok(self.charge(Charge::Bytes(bytes)))
    }

    /// Reserves only the completion observer's fixed state. Tests use this to
    /// build completion entries without publishing a record.
    #[cfg(test)]
    pub(crate) fn reserve_completion(&self) -> Result<ChargeGuard, RejectReason> {
        self.reserve(PER_COMPLETION_OVERHEAD)
    }

    /// Reserves payload, completion state and one record slot without
    /// overcommitting. A rejected reservation leaves both counters unchanged.
    pub(crate) fn reserve_admission(
        &self,
        exclusive_bytes: u64,
    ) -> Result<AdmissionCharges, RejectReason> {
        let payload_bytes = exclusive_bytes
            .checked_add(PER_RECORD_OVERHEAD)
            .ok_or(RejectReason::RecordTooLarge)?;
        let total_bytes = payload_bytes
            .checked_add(PER_COMPLETION_OVERHEAD)
            .ok_or(RejectReason::RecordTooLarge)?;
        let mut state = self.state.lock().map_err(|_| RejectReason::Poisoned)?;
        // A record that cannot fit in an empty ledger is too large; a record
        // that fits alone can only be rejected by the current retained usage.
        if total_bytes > self.max_bytes {
            return Err(RejectReason::RecordTooLarge);
        }

        let retained_records = state
            .retained_records
            .checked_add(1)
            .ok_or(RejectReason::FullRecords)?;
        if retained_records > self.max_records {
            return Err(RejectReason::FullRecords);
        }

        let retained_bytes = state
            .retained_bytes
            .checked_add(total_bytes)
            .ok_or(RejectReason::FullBytes)?;
        if retained_bytes > self.max_bytes {
            return Err(RejectReason::FullBytes);
        }

        state.retained_records = retained_records;
        state.retained_bytes = retained_bytes;
        drop(state);

        Ok(AdmissionCharges {
            payload: self.charge(Charge::Bytes(payload_bytes)),
            completion: self.charge(Charge::Bytes(PER_COMPLETION_OVERHEAD)),
            record_slot: self.charge(Charge::Record),
        })
    }

    /// Returns the currently retained byte charge. Tests use this to assert
    /// that every release path returns its charge.
    #[cfg(test)]
    pub(crate) fn retained_bytes(&self) -> u64 {
        self.state.lock().unwrap().retained_bytes
    }

    /// Returns the currently retained record count. Tests use this to assert
    /// that every release path returns its slot.
    #[cfg(test)]
    pub(crate) fn retained_records(&self) -> u64 {
        self.state.lock().unwrap().retained_records
    }

    /// Returns whether `guard` charges this ledger.
    pub(crate) fn owns(&self, guard: &ChargeGuard) -> bool {
        Arc::ptr_eq(&self.state, &guard.ledger)
    }

    fn charge(&self, charge: Charge) -> ChargeGuard {
        ChargeGuard {
            ledger: Arc::clone(&self.state),
            charge,
        }
    }
}

impl Drop for ChargeGuard {
    fn drop(&mut self) {
        // Release cleanup must not panic during unwinding. If a holder panicked
        // while updating the ledger, recover the guard best-effort and use
        // saturating subtraction. This does not clear the poison marker or
        // restore accounting: the counters may remain untrustworthy.
        let (mut state, poisoned) = match self.ledger.lock() {
            Ok(state) => (state, false),
            Err(poisoned) => (poisoned.into_inner(), true),
        };
        // Under the ledger's invariants the counter covers this release, so
        // the subtraction below is exact. `saturating_sub` only prevents an
        // unsigned wrap after an invariant violation; it does not restore
        // accounting, and a broken ledger may remain over- or under-counted.
        // The debug assertion catches a release larger than the counter, not
        // every accounting mismatch. Skip it when recovering from poison so a
        // drop during unwinding cannot panic again.
        match self.charge {
            Charge::Bytes(bytes) => {
                debug_assert!(
                    poisoned || state.retained_bytes >= bytes,
                    "released {bytes} bytes with only {} retained",
                    state.retained_bytes
                );
                state.retained_bytes = state.retained_bytes.saturating_sub(bytes);
            }
            Charge::Record => {
                debug_assert!(
                    poisoned || state.retained_records >= 1,
                    "released a record slot with none retained"
                );
                state.retained_records = state.retained_records.saturating_sub(1);
            }
        }
    }
}

impl fmt::Display for RejectReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let reason = match self {
            Self::Closed => "queue is closed",
            Self::Unavailable => "queue is draining",
            Self::InvalidRecord => "record failed structural admission validation",
            Self::ForeignCharge => "shared charge belongs to another ledger",
            Self::IdExhausted => "entry id space is exhausted",
            Self::DeadlineOverflow => "retry deadline is not representable",
            Self::Poisoned => "queue state is poisoned",
            Self::FullRecords => "record budget is full",
            Self::FullBytes => "byte budget is full",
            Self::RecordTooLarge => "record exceeds the byte budget",
            Self::Unmeasurable => "record charge cannot be measured",
        };
        f.write_str(reason)
    }
}

impl std::error::Error for RejectReason {}

#[cfg(test)]
mod tests {
    use std::mem::size_of;

    use super::*;
    use crate::write_queue::AdmittedRecord;
    use crate::write_queue::completion::CompletionEntry;

    #[test]
    fn test_record_overhead_covers_admitted_record_layout() {
        assert!(
            size_of::<AdmittedRecord>() as u64 <= PER_RECORD_OVERHEAD,
            "AdmittedRecord retains {} bytes, charged {PER_RECORD_OVERHEAD}",
            size_of::<AdmittedRecord>(),
        );
    }

    #[test]
    fn test_reserve_zero_charges_nothing() {
        let ledger = MemoryLedger::new(0, 0);
        let guard = ledger.reserve(0).unwrap();
        assert_eq!(ledger.retained_bytes(), 0);
        drop(guard);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_reserve_max_bytes_round_trips() {
        let ledger = MemoryLedger::new(u64::MAX, 0);
        let guard = ledger.reserve(u64::MAX).unwrap();
        assert_eq!(ledger.retained_bytes(), u64::MAX);
        drop(guard);
        assert_eq!(ledger.retained_bytes(), 0);
    }

    #[test]
    fn test_reserve_overflow_leaves_counters_unchanged() {
        let ledger = MemoryLedger::new(u64::MAX, 0);
        let held = ledger.reserve(1).unwrap();
        assert_eq!(ledger.retained_bytes(), 1);

        assert!(matches!(
            ledger.reserve(u64::MAX),
            Err(RejectReason::FullBytes)
        ));
        assert_eq!(ledger.retained_bytes(), 1);
        assert_eq!(ledger.retained_records(), 0);

        drop(held);
        assert_eq!(ledger.retained_bytes(), 0);
    }

    #[test]
    fn test_reserve_over_budget_leaves_counters_unchanged() {
        let ledger = MemoryLedger::new(10, 0);
        assert!(matches!(ledger.reserve(11), Err(RejectReason::FullBytes)));
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
    }

    #[test]
    fn test_completion_overhead_covers_static_arc_layout_estimate() {
        // Static estimate of the allocations a settled record keeps alive
        // through a live handle: the completion entry, which owns the
        // completion charge guard, and the record-slot guard shared with the
        // handle. Each allocation is assumed to carry a two-word Arc header.
        // This checks the layout assumption behind the fixed overhead; it does
        // not measure the sizes requested from the allocator.
        let arc_header = 2 * size_of::<usize>();
        let entry_allocation = arc_header + size_of::<CompletionEntry>();
        let record_slot_allocation = arc_header + size_of::<ChargeGuard>();
        let retained = entry_allocation + record_slot_allocation;

        assert!(
            retained as u64 <= PER_COMPLETION_OVERHEAD,
            "completion-only state retains {retained} bytes, charged {PER_COMPLETION_OVERHEAD}",
        );
    }

    #[test]
    fn test_poisoned_ledger_rejects_reservations_and_drop_releases_best_effort() {
        let ledger = MemoryLedger::new(u64::MAX, 10);
        let guard = ledger.reserve(100).unwrap();

        let poisoner = ledger.clone();
        let poison = std::thread::spawn(move || {
            let _state = poisoner.state.lock().unwrap();
            panic!("poison ledger state");
        });
        assert!(poison.join().is_err());
        assert!(ledger.state.is_poisoned());

        assert!(matches!(ledger.reserve(1), Err(RejectReason::Poisoned)));
        assert!(matches!(
            ledger.reserve_completion(),
            Err(RejectReason::Poisoned)
        ));
        assert!(matches!(
            ledger.reserve_admission(0),
            Err(RejectReason::Poisoned)
        ));

        // Release cleanup recovers the guard so it cannot panic during
        // unwinding, but it does not clear the poison marker.
        drop(guard);
        let state = ledger
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        assert_eq!(state.retained_bytes, 0);
        assert_eq!(state.retained_records, 0);
        assert!(ledger.state.is_poisoned());
    }
}
