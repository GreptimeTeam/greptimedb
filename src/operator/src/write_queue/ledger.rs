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
use std::sync::Arc;

use parking_lot::Mutex;

/// Why a reservation was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) enum RejectReason {
    /// The record-slot budget is exhausted by already-retained reservations.
    FullRecords,
    /// The byte budget is exhausted by already-retained charges.
    FullBytes,
    /// The reservation cannot fit the byte budget even in an empty budget, or
    /// summing its components overflowed.
    RecordTooLarge,
    /// A release would have underflowed a retained counter. The ledger no
    /// longer trusts its counters and rejects every reservation; the state is
    /// permanent and has no reset.
    LedgerPoisoned,
}

/// Tracks the retained byte and record-slot budget of the process-local write
/// queue.
///
/// The budget bounds conservative estimates, not process RSS. Callers compute
/// the byte amounts themselves and pass them to [`Self::reserve`] or
/// [`Self::reserve_components`]; the budget adds no hidden overhead and does
/// not know which higher-level object owns a charge. Each [`ChargeGuard`]
/// represents one independent ownership charge and releases exactly its
/// amount when dropped. Clones share one accounting state.
///
/// A multi-component reservation checks the whole reservation before mutating
/// either counter, so a rejected reservation leaves both counters unchanged.
/// Reservations are taken in full or not at all within one critical section.
///
/// A release that would underflow a retained counter poisons the ledger: the
/// release leaves the counters unchanged, and every later reservation is
/// rejected with [`RejectReason::LedgerPoisoned`]. Poisoning is permanent;
/// a poisoned ledger stops deducting on later releases because its counters
/// are no longer trusted.
#[derive(Clone)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) struct MemoryBudget {
    max_bytes: u64,
    max_records: u64,
    state: Arc<Mutex<BudgetState>>,
}

/// Holds one reservation in a [`MemoryBudget`] and releases it when dropped.
///
/// Every guard is created for an amount the budget already committed, so the
/// retained counters cover its release. A guard cannot be created outside the
/// budget's reservation paths, so a release that exceeds the retained amount
/// can only follow an already broken invariant. Such a release poisons the
/// ledger instead of underflowing a counter or panicking: the counters are
/// left unchanged, and every later reservation is rejected.
#[derive(Debug)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) struct ChargeGuard {
    budget: Arc<Mutex<BudgetState>>,
    charge: Charge,
}

#[derive(Debug)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
struct BudgetState {
    retained_bytes: u64,
    retained_records: u64,
    /// Set when a release would underflow a counter. Reset is intentionally
    /// impossible: the counters are no longer trusted.
    poisoned: bool,
}

#[derive(Debug, Clone, Copy)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
enum Charge {
    Bytes(u64),
    Record,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
impl MemoryBudget {
    /// Creates a budget with the given retained-byte and record-slot limits.
    pub(crate) fn new(max_bytes: u64, max_records: u64) -> Self {
        Self {
            max_bytes,
            max_records,
            state: Arc::new(Mutex::new(BudgetState {
                retained_bytes: 0,
                retained_records: 0,
                poisoned: false,
            })),
        }
    }

    /// Reserves exactly `bytes` as one independent charge.
    ///
    /// The caller computes `bytes`; the budget adds no hidden overhead and
    /// does not inspect what the amount covers. The returned guard owns the
    /// charge and releases it when dropped. A poisoned ledger rejects the
    /// reservation with [`RejectReason::LedgerPoisoned`].
    pub(crate) fn reserve(&self, bytes: u64) -> Result<ChargeGuard, RejectReason> {
        let mut state = self.state.lock();
        if state.poisoned {
            return Err(RejectReason::LedgerPoisoned);
        }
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

    /// Reserves three caller-computed byte components plus one record slot
    /// without overcommitting.
    ///
    /// The caller owns how the amounts are derived and which object releases
    /// each guard. The budget checks the summed bytes and the record slot
    /// together and returns one guard per independent charge, in the order
    /// `(request, record, completion, record_slot)`.
    ///
    /// A poisoned ledger rejects the reservation with
    /// [`RejectReason::LedgerPoisoned`] before either counter is inspected.
    /// Otherwise a rejected reservation leaves both counters unchanged: every
    /// fallible check runs before either counter is mutated, under one lock.
    /// Overflow in the size arithmetic returns [`RejectReason::RecordTooLarge`]
    /// before a counter is charged.
    pub(crate) fn reserve_components(
        &self,
        request_bytes: u64,
        record_bytes: u64,
        completion_bytes: u64,
    ) -> Result<(ChargeGuard, ChargeGuard, ChargeGuard, ChargeGuard), RejectReason> {
        let mut state = self.state.lock();
        if state.poisoned {
            return Err(RejectReason::LedgerPoisoned);
        }
        let total_bytes = request_bytes
            .checked_add(record_bytes)
            .and_then(|bytes| bytes.checked_add(completion_bytes))
            .ok_or(RejectReason::RecordTooLarge)?;
        // A reservation that cannot fit in an empty budget is too large; one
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

        // Both counters are committed under the same lock after every fallible
        // check, so a rejection cannot leave them partially updated.
        state.retained_records = retained_records;
        state.retained_bytes = retained_bytes;
        drop(state);

        Ok((
            self.charge(Charge::Bytes(request_bytes)),
            self.charge(Charge::Bytes(record_bytes)),
            self.charge(Charge::Bytes(completion_bytes)),
            self.charge(Charge::Record),
        ))
    }

    /// Returns whether `guard` charges this budget.
    pub(crate) fn owns(&self, guard: &ChargeGuard) -> bool {
        Arc::ptr_eq(&self.state, &guard.budget)
    }

    /// Returns the currently retained byte charge. Tests use this to assert
    /// that every release path returns its charge.
    #[cfg(test)]
    pub(crate) fn retained_bytes(&self) -> u64 {
        self.state.lock().retained_bytes
    }

    /// Returns the currently retained record count. Tests use this to assert
    /// that every release path returns its slot.
    #[cfg(test)]
    pub(crate) fn retained_records(&self) -> u64 {
        self.state.lock().retained_records
    }

    fn charge(&self, charge: Charge) -> ChargeGuard {
        ChargeGuard {
            budget: Arc::clone(&self.state),
            charge,
        }
    }
}

impl Drop for ChargeGuard {
    fn drop(&mut self) {
        let mut state = self.budget.lock();
        // The critical section runs no user code and mutates at most one
        // counter. `parking_lot::Mutex` does not poison, so the ledger tracks
        // its own poisoned state. Every guard is created for a charge the
        // budget already committed, so the retained counter covers this
        // release; a shortfall can only follow an already broken invariant.
        // Poison instead of underflowing or panicking, leave the counters
        // unchanged, and let every later reservation fail.
        if state.poisoned {
            return;
        }
        match self.charge {
            Charge::Bytes(bytes) => {
                if state.retained_bytes < bytes {
                    state.poisoned = true;
                    return;
                }
                state.retained_bytes -= bytes;
            }
            Charge::Record => {
                if state.retained_records == 0 {
                    state.poisoned = true;
                    return;
                }
                state.retained_records -= 1;
            }
        }
    }
}

impl fmt::Display for RejectReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let reason = match self {
            Self::FullRecords => "record budget is full",
            Self::FullBytes => "byte budget is full",
            Self::RecordTooLarge => "reservation exceeds the byte budget",
            Self::LedgerPoisoned => "ledger is poisoned by a budget invariant violation",
        };
        f.write_str(reason)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};
    use std::thread;

    use super::*;

    #[test]
    fn test_reserve_zero_charges_nothing() {
        let budget = MemoryBudget::new(0, 0);
        let guard = budget.reserve(0).unwrap();
        assert_eq!(budget.retained_bytes(), 0);
        drop(guard);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_reserve_max_bytes_round_trips() {
        let budget = MemoryBudget::new(u64::MAX, 0);
        let guard = budget.reserve(u64::MAX).unwrap();
        assert_eq!(budget.retained_bytes(), u64::MAX);
        drop(guard);
        assert_eq!(budget.retained_bytes(), 0);
    }

    #[test]
    fn test_reserve_overflow_leaves_counters_unchanged() {
        let budget = MemoryBudget::new(u64::MAX, 0);
        let held = budget.reserve(1).unwrap();
        assert_eq!(budget.retained_bytes(), 1);

        assert!(matches!(
            budget.reserve(u64::MAX),
            Err(RejectReason::FullBytes)
        ));
        assert_eq!(budget.retained_bytes(), 1);
        assert_eq!(budget.retained_records(), 0);

        drop(held);
        assert_eq!(budget.retained_bytes(), 0);
    }

    #[test]
    fn test_reserve_over_budget_leaves_counters_unchanged() {
        let budget = MemoryBudget::new(10, 0);
        assert!(matches!(budget.reserve(11), Err(RejectReason::FullBytes)));
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_reserve_components_charges_sum_and_slot() {
        let budget = MemoryBudget::new(15, 1);
        let (request, record, completion, slot) = budget.reserve_components(3, 5, 7).unwrap();
        assert_eq!(budget.retained_bytes(), 15);
        assert_eq!(budget.retained_records(), 1);

        // Each guard releases only its own component.
        drop(request);
        assert_eq!(budget.retained_bytes(), 12);
        drop(record);
        assert_eq!(budget.retained_bytes(), 7);
        drop(completion);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 1);
        drop(slot);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_reserve_components_rejects_oversized_without_mutation() {
        // The total cannot fit an empty budget, so the reservation is too
        // large rather than merely full.
        let budget = MemoryBudget::new(10, 4);
        assert!(matches!(
            budget.reserve_components(4, 4, 3),
            Err(RejectReason::RecordTooLarge)
        ));
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_reserve_components_component_sum_overflow_is_too_large() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        assert!(matches!(
            budget.reserve_components(u64::MAX, 1, 0),
            Err(RejectReason::RecordTooLarge)
        ));
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_reserve_components_rejects_full_records_without_mutation() {
        let budget = MemoryBudget::new(100, 0);
        assert!(matches!(
            budget.reserve_components(0, 0, 0),
            Err(RejectReason::FullRecords)
        ));
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_reserve_components_rejects_full_bytes_without_mutation() {
        let budget = MemoryBudget::new(10, 4);
        let held = budget.reserve_components(5, 5, 0).unwrap();
        assert_eq!(budget.retained_bytes(), 10);
        assert_eq!(budget.retained_records(), 1);

        assert!(matches!(
            budget.reserve_components(1, 0, 0),
            Err(RejectReason::FullBytes)
        ));
        assert_eq!(budget.retained_bytes(), 10);
        assert_eq!(budget.retained_records(), 1);

        drop(held);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_charge_guard_releases_exactly_once() {
        let budget = MemoryBudget::new(10_000, 10);
        let guard = budget.reserve(100).unwrap();
        let retained = budget.reserve(50).unwrap();
        assert_eq!(budget.retained_bytes(), 150);

        // The second reservation stays charged, so a double release would drop
        // below it and fail the assertion.
        drop(guard);
        assert_eq!(budget.retained_bytes(), 50);
        drop(retained);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_owns_distinguishes_budgets() {
        let budget = MemoryBudget::new(10, 1);
        let other = MemoryBudget::new(10, 1);

        let guard = budget.reserve(1).unwrap();
        assert!(budget.owns(&guard));
        assert!(!other.owns(&guard));
    }

    #[test]
    fn test_concurrent_budget_reservations_never_overcommit() {
        // Two reservations of 100 bytes fit, and nothing else does.
        let budget = MemoryBudget::new(200, 8);
        let barrier = Arc::new(Barrier::new(8));

        let handles = (0..8)
            .map(|_| {
                let budget = budget.clone();
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    barrier.wait();
                    budget.reserve_components(100, 0, 0)
                })
            })
            .collect::<Vec<_>>();

        let mut reserved = Vec::new();
        for handle in handles {
            match handle.join().unwrap() {
                Ok(guards) => reserved.push(guards),
                Err(reason) => assert_eq!(reason, RejectReason::FullBytes),
            }
        }

        assert_eq!(reserved.len(), 2);
        assert_eq!(budget.retained_bytes(), 200);
        assert_eq!(budget.retained_records(), 2);

        drop(reserved);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_concurrent_record_slot_reservations_never_overcommit() {
        // The byte budget is far larger than what the threads can consume, so
        // the record-slot limit is the only reason a reservation may fail.
        // Each reservation charges small non-zero component bytes so it still
        // exercises the byte accounting alongside the slot check.
        let budget = MemoryBudget::new(10_000, 2);
        let barrier = Arc::new(Barrier::new(8));

        let handles = (0..8)
            .map(|_| {
                let budget = budget.clone();
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    barrier.wait();
                    budget.reserve_components(1, 1, 1)
                })
            })
            .collect::<Vec<_>>();

        // Keep every successful reservation's guards alive past the assertions
        // below; dropping them as they arrive would release the slots the test
        // is asserting on.
        let mut reserved = Vec::new();
        let mut rejections = Vec::new();
        for handle in handles {
            match handle.join().unwrap() {
                Ok(guards) => reserved.push(guards),
                Err(reason) => rejections.push(reason),
            }
        }

        assert_eq!(reserved.len(), 2);
        assert_eq!(rejections.len(), 6);
        for reason in rejections {
            assert_eq!(reason, RejectReason::FullRecords);
        }

        // Both slots are retained and exactly their bytes are charged; the
        // byte budget was never the limiting factor.
        assert_eq!(budget.retained_records(), 2);
        assert_eq!(budget.retained_bytes(), 6);

        drop(reserved);
        assert_eq!(budget.retained_records(), 0);
        assert_eq!(budget.retained_bytes(), 0);
    }

    #[test]
    fn test_byte_underflow_poisons_the_ledger() {
        let budget = MemoryBudget::new(100, 10);
        let guard = budget.reserve(10).unwrap();
        // Fault injection: only a broken invariant can make the retained
        // bytes too small for an outstanding guard.
        budget.state.lock().retained_bytes = 5;
        drop(guard);

        assert!(budget.state.lock().poisoned);
        assert_eq!(budget.retained_bytes(), 5);
        assert!(matches!(
            budget.reserve(1),
            Err(RejectReason::LedgerPoisoned)
        ));
    }

    #[test]
    fn test_record_slot_underflow_poisons_the_ledger() {
        let budget = MemoryBudget::new(100, 10);
        let (request, record, completion, slot) = budget.reserve_components(1, 2, 3).unwrap();
        budget.state.lock().retained_records = 0;
        drop(slot);

        assert!(budget.state.lock().poisoned);
        assert_eq!(budget.retained_bytes(), 6);
        assert!(matches!(
            budget.reserve_components(1, 1, 1),
            Err(RejectReason::LedgerPoisoned)
        ));

        // The remaining guards release nothing once the ledger is poisoned,
        // and dropping them neither panics nor clears the poison.
        drop(request);
        drop(record);
        drop(completion);
        assert!(budget.state.lock().poisoned);
        assert_eq!(budget.retained_bytes(), 6);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_poisoned_ledger_rejects_reservations_without_mutation() {
        let budget = MemoryBudget::new(100, 10);
        let guard = budget.reserve(10).unwrap();
        budget.state.lock().retained_bytes = 5;
        drop(guard);
        assert!(budget.state.lock().poisoned);

        let (retained_bytes, retained_records) = {
            let state = budget.state.lock();
            (state.retained_bytes, state.retained_records)
        };

        assert!(matches!(
            budget.reserve(1),
            Err(RejectReason::LedgerPoisoned)
        ));
        // Poisoning takes precedence over the size-arithmetic rejection.
        assert!(matches!(
            budget.reserve_components(u64::MAX, 1, 0),
            Err(RejectReason::LedgerPoisoned)
        ));
        assert!(matches!(
            budget.reserve_components(1, 1, 1),
            Err(RejectReason::LedgerPoisoned)
        ));

        let state = budget.state.lock();
        assert_eq!(state.retained_bytes, retained_bytes);
        assert_eq!(state.retained_records, retained_records);
    }

    #[test]
    fn test_poisoned_state_is_irreversible() {
        let budget = MemoryBudget::new(100, 10);
        let failing = budget.reserve(10).unwrap();
        let later = budget.reserve(20).unwrap();
        budget.state.lock().retained_bytes = 5;

        drop(failing);
        assert!(budget.state.lock().poisoned);

        // A later healthy release neither clears the poison nor mutates the
        // untrusted counters.
        drop(later);
        assert!(budget.state.lock().poisoned);
        assert_eq!(budget.retained_bytes(), 5);
        assert!(matches!(
            budget.reserve(1),
            Err(RejectReason::LedgerPoisoned)
        ));
    }

    #[test]
    fn test_normal_release_keeps_the_ledger_healthy() {
        let budget = MemoryBudget::new(100, 10);
        let guard = budget.reserve(10).unwrap();
        drop(guard);
        assert!(!budget.state.lock().poisoned);
        assert_eq!(budget.retained_bytes(), 0);

        let guard = budget.reserve(10).unwrap();
        drop(guard);
        assert!(!budget.state.lock().poisoned);
        assert_eq!(budget.retained_bytes(), 0);
    }
}
