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
pub(crate) enum RejectReason {
    /// The record-slot budget cannot accommodate one additional record.
    FullRecords,
    /// The byte budget cannot satisfy this charge.
    ///
    /// This covers three cases: already-retained charges leave too little
    /// budget; a single reservation is larger than the total byte capacity;
    /// or adding the amount to the retained total overflows, so the resulting
    /// total is not representable and cannot be satisfied.
    ///
    /// A multi-component reservation whose components exceed the empty budget,
    /// or whose component sum overflows, reports [`Self::RecordTooLarge`]
    /// instead.
    FullBytes,
    /// A multi-component reservation cannot fit the byte budget even in an
    /// empty budget, or summing its components overflowed.
    ///
    /// Only [`MemoryBudget::reserve_components`] returns this reason; a single
    /// [`MemoryBudget::reserve`] that does not fit the byte budget reports
    /// [`Self::FullBytes`] instead.
    RecordTooLarge,
}

/// Tracks the retained byte and record-slot budget of the process-local write
/// queue.
///
/// Callers compute the byte amounts themselves and pass them to
/// [`Self::reserve`] or [`Self::reserve_components`]; the budget does not
/// inspect what a charge covers. Each [`ChargeGuard`] represents one
/// independent charge and releases exactly its amount when dropped. Clones
/// share one accounting state.
///
/// A multi-component reservation checks the whole reservation before mutating
/// either counter, so a rejected reservation leaves both counters unchanged.
/// Reservations are taken in full or not at all within one critical section.
#[derive(Clone)]
pub(crate) struct MemoryBudget {
    max_bytes: u64,
    max_records: u64,
    /// The budget manager's own lock, not a retained-memory charge. It guards
    /// the retained counters, and the critical sections run no user code.
    ///
    /// `parking_lot::Mutex` is chosen over `std::sync::Mutex` to avoid the
    /// latter's poisoning and error-recovery paths. That is not a safety
    /// guarantee by itself: reservation correctness depends on every fallible
    /// check finishing before any counter is committed, all inside this one
    /// critical section.
    state: Arc<Mutex<BudgetState>>,
}

/// Holds one reservation in a [`MemoryBudget`] and releases it when dropped.
///
/// Every guard is created for an amount the budget already committed, so the
/// retained counters cover its release. The ownership invariant is asserted in
/// debug builds. A guard cannot be created outside the budget's reservation
/// paths, so a release that exceeds the retained amount can only follow an
/// already broken invariant.
#[must_use = "dropping this guard immediately releases its charge"]
pub(crate) struct ChargeGuard {
    budget: Arc<Mutex<BudgetState>>,
    charge: Charge,
}

impl fmt::Debug for ChargeGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Formatting the shared budget would lock its mutex while the caller's
        // `fmt::Write` sink runs arbitrary code, which may drop another guard
        // for the same budget and deadlock. Report only this guard's charge.
        f.debug_struct("ChargeGuard")
            .field("charge", &self.charge)
            .finish_non_exhaustive()
    }
}

/// The guards returned by one [`MemoryBudget::reserve_components`] call.
///
/// Each guard owns one independently committed charge. Dropping an individual
/// guard releases only that charge; the other guards remain active until
/// dropped.
#[derive(Debug)]
#[must_use = "dropping this value immediately releases all reservations"]
pub(crate) struct ReservedComponents {
    /// The byte charge for the retained request.
    pub(crate) request: ChargeGuard,
    /// The byte charge for the retained record.
    pub(crate) record: ChargeGuard,
    /// The byte charge for the retained completion.
    pub(crate) completion: ChargeGuard,
    /// The record-slot reservation. It carries no byte charge: dropping it
    /// releases one slot of the record budget, not bytes.
    pub(crate) record_slot: ChargeGuard,
}

#[derive(Debug)]
struct BudgetState {
    retained_bytes: u64,
    retained_records: u64,
}

#[derive(Debug, Clone, Copy)]
enum Charge {
    Bytes(u64),
    RecordSlot,
}

impl MemoryBudget {
    /// Creates a budget with the given retained-byte and record-slot limits.
    pub(crate) fn new(max_bytes: u64, max_records: u64) -> Self {
        Self {
            max_bytes,
            max_records,
            state: Arc::new(Mutex::new(BudgetState {
                retained_bytes: 0,
                retained_records: 0,
            })),
        }
    }

    /// Reserves exactly `bytes` as one independent charge.
    ///
    /// The caller computes `bytes`; the budget adds no hidden overhead and
    /// does not inspect what the amount covers. The returned guard owns the
    /// charge and releases it when dropped.
    pub(crate) fn reserve(&self, bytes: u64) -> Result<ChargeGuard, RejectReason> {
        let mut state = self.state.lock();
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
    /// together and returns one named guard per independent charge through
    /// [`ReservedComponents`], so callers can refer to each charge by name
    /// rather than relying on tuple position.
    ///
    /// A rejected reservation leaves both counters unchanged: every fallible
    /// check runs before either counter is mutated, under one lock. Overflow
    /// while summing the requested components returns
    /// [`RejectReason::RecordTooLarge`] before the budget state is inspected.
    /// Overflow when adding the requested total to retained bytes returns
    /// [`RejectReason::FullBytes`].
    pub(crate) fn reserve_components(
        &self,
        request_bytes: u64,
        record_bytes: u64,
        completion_bytes: u64,
    ) -> Result<ReservedComponents, RejectReason> {
        let total_bytes = request_bytes
            .checked_add(record_bytes)
            .and_then(|bytes| bytes.checked_add(completion_bytes))
            .ok_or(RejectReason::RecordTooLarge)?;
        let mut state = self.state.lock();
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

        Ok(ReservedComponents {
            request: self.charge(Charge::Bytes(request_bytes)),
            record: self.charge(Charge::Bytes(record_bytes)),
            completion: self.charge(Charge::Bytes(completion_bytes)),
            record_slot: self.charge(Charge::RecordSlot),
        })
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
        // The critical section runs no user code and mutates one counter, so it
        // cannot leave a partially updated state. Every guard is created for a
        // charge the budget already committed, so the retained counter covers
        // this release; the assertion documents that invariant. Only a guard
        // constructed outside the reservation paths could violate it.
        match self.charge {
            Charge::Bytes(bytes) => {
                debug_assert!(state.retained_bytes >= bytes);
                state.retained_bytes -= bytes;
            }
            Charge::RecordSlot => {
                debug_assert!(state.retained_records > 0);
                state.retained_records -= 1;
            }
        }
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
    fn test_reserve_rejects_when_retained_charges_leave_too_little() {
        let budget = MemoryBudget::new(10, 0);
        let held = budget.reserve(4).unwrap();
        assert_eq!(budget.retained_bytes(), 4);

        // Seven more bytes fit an empty budget but not this one, so the
        // rejection comes from retained usage rather than from the amount.
        assert!(matches!(budget.reserve(7), Err(RejectReason::FullBytes)));
        assert_eq!(budget.retained_bytes(), 4);
        assert_eq!(budget.retained_records(), 0);

        // Releasing the held charge restores exactly its bytes.
        drop(held);
        assert_eq!(budget.retained_bytes(), 0);

        // The same reservation now succeeds and releases back to zero.
        let guard = budget.reserve(7).unwrap();
        assert_eq!(budget.retained_bytes(), 7);
        drop(guard);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_single_and_multi_component_reservations_share_capacity() {
        // Both reservation paths draw from the same retained counters, so a
        // charge taken through one path limits what the other can take.
        let budget = MemoryBudget::new(10, 4);
        let held = budget.reserve(4).unwrap();
        assert_eq!(budget.retained_bytes(), 4);

        // Seven bytes fit an empty budget; with the four already retained they
        // do not.
        assert!(matches!(
            budget.reserve_components(2, 2, 3),
            Err(RejectReason::FullBytes)
        ));
        assert_eq!(budget.retained_bytes(), 4);
        assert_eq!(budget.retained_records(), 0);

        drop(held);
        assert_eq!(budget.retained_bytes(), 0);

        let reserved = budget.reserve_components(2, 2, 3).unwrap();
        assert_eq!(budget.retained_bytes(), 7);
        assert_eq!(budget.retained_records(), 1);

        // The multi-component charges now limit the single-component path.
        assert!(matches!(budget.reserve(4), Err(RejectReason::FullBytes)));
        assert_eq!(budget.retained_bytes(), 7);
        assert_eq!(budget.retained_records(), 1);

        drop(reserved);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_reserve_components_charges_sum_and_slot() {
        let budget = MemoryBudget::new(15, 1);
        let reserved = budget.reserve_components(3, 5, 7).unwrap();
        assert_eq!(budget.retained_bytes(), 15);
        assert_eq!(budget.retained_records(), 1);

        // Releasing a byte charge leaves the record slot untouched.
        drop(reserved.request);
        assert_eq!(budget.retained_bytes(), 12);
        assert_eq!(budget.retained_records(), 1);

        // Releasing the record slot leaves the remaining byte charges
        // untouched.
        drop(reserved.record_slot);
        assert_eq!(budget.retained_bytes(), 12);
        assert_eq!(budget.retained_records(), 0);

        // Each remaining guard releases only its own byte component.
        drop(reserved.record);
        assert_eq!(budget.retained_bytes(), 7);
        assert_eq!(budget.retained_records(), 0);
        drop(reserved.completion);
        assert_eq!(budget.retained_bytes(), 0);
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
    fn test_reserve_components_retained_total_overflow_is_full_bytes() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let held = budget.reserve(u64::MAX).unwrap();

        assert_eq!(
            budget.reserve_components(1, 0, 0).err(),
            Some(RejectReason::FullBytes)
        );

        assert_eq!(budget.retained_bytes(), u64::MAX);
        assert_eq!(budget.retained_records(), 0);

        drop(held);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_reserve_components_rejects_full_records_without_mutation() {
        // The six component bytes fit an empty budget, so the rejection comes
        // from the empty record-slot capacity alone: a reservation that is
        // otherwise valid must leave both counters untouched.
        let budget = MemoryBudget::new(100, 0);
        let held = budget.reserve(5).unwrap();
        assert_eq!(budget.retained_bytes(), 5);
        assert_eq!(budget.retained_records(), 0);

        assert!(matches!(
            budget.reserve_components(1, 2, 3),
            Err(RejectReason::FullRecords)
        ));
        assert_eq!(budget.retained_bytes(), 5);
        assert_eq!(budget.retained_records(), 0);

        // Releasing the earlier guard restores the accounting completely.
        drop(held);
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
    fn test_charge_guard_releases_its_own_charge() {
        let budget = MemoryBudget::new(10_000, 10);
        let guard = budget.reserve(100).unwrap();
        let retained = budget.reserve(50).unwrap();
        assert_eq!(budget.retained_bytes(), 150);

        // Both reservations stay charged; dropping one guard releases only
        // its own amount and leaves the other charge intact.
        drop(guard);
        assert_eq!(budget.retained_bytes(), 50);
        drop(retained);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_memory_budget_clone_shares_accounting_state() {
        let budget = MemoryBudget::new(10, 0);
        let clone = budget.clone();

        // A reservation taken through the clone is visible on the original.
        let guard = clone.reserve(5).unwrap();
        assert_eq!(budget.retained_bytes(), 5);

        // Releasing the guard through the clone is visible on the original.
        drop(guard);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_charge_guard_debug_does_not_lock_budget() {
        let budget = MemoryBudget::new(10, 1);
        let guard = budget.reserve(5).unwrap();
        let components = budget.reserve_components(1, 1, 1).unwrap();

        // The formatter's write callback runs caller code. It must observe an
        // unlocked budget for the whole formatting pass, otherwise dropping
        // another guard from that callback would deadlock on the same mutex.
        struct LockProbe<'a> {
            budget: &'a MemoryBudget,
            write_calls: usize,
            lock_was_available: bool,
            output: String,
        }

        impl std::fmt::Write for LockProbe<'_> {
            fn write_str(&mut self, s: &str) -> std::fmt::Result {
                self.write_calls += 1;
                self.lock_was_available &= self.budget.state.try_lock().is_some();
                self.output.push_str(s);
                Ok(())
            }
        }

        let mut probe = LockProbe {
            budget: &budget,
            write_calls: 0,
            lock_was_available: true,
            output: String::new(),
        };
        std::fmt::write(&mut probe, format_args!("{guard:?}")).unwrap();

        // The callback must have run, so the lock observation is not vacuous.
        assert!(probe.write_calls > 0);
        assert!(probe.lock_was_available);

        assert!(probe.output.contains("Bytes(5)"));
        assert!(!probe.output.contains("retained_bytes"));
        assert!(!probe.output.contains("retained_records"));
        assert!(!probe.output.contains("BudgetState"));

        // `ReservedComponents` derives `Debug`, which formats each inner
        // `ChargeGuard` through its manual `Debug`; the whole pass must also
        // leave the budget lock available.
        let mut components_probe = LockProbe {
            budget: &budget,
            write_calls: 0,
            lock_was_available: true,
            output: String::new(),
        };
        std::fmt::write(&mut components_probe, format_args!("{components:?}")).unwrap();

        assert!(components_probe.write_calls > 0);
        assert!(components_probe.lock_was_available);

        assert!(components_probe.output.contains("ReservedComponents"));
        assert!(components_probe.output.contains("request"));
        assert!(components_probe.output.contains("record"));
        assert!(components_probe.output.contains("completion"));
        assert!(components_probe.output.contains("record_slot"));
        assert!(components_probe.output.contains("Bytes(1)"));
        assert!(components_probe.output.contains("RecordSlot"));
        assert!(!components_probe.output.contains("BudgetState"));
        assert!(!components_probe.output.contains("retained_bytes"));
        assert!(!components_probe.output.contains("retained_records"));

        drop(guard);
        drop(components);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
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
    fn test_concurrent_single_reservations_never_overcommit() {
        // Two reservations of 100 bytes fit, and nothing else does.
        let budget = MemoryBudget::new(200, 0);
        let barrier = Arc::new(Barrier::new(8));

        let handles = (0..8)
            .map(|_| {
                let budget = budget.clone();
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    barrier.wait();
                    budget.reserve(100)
                })
            })
            .collect::<Vec<_>>();

        // Successful reservations are retained until after the assertions
        // below; dropping them as they arrive would release the bytes being
        // asserted on.
        let mut reserved = Vec::new();
        let mut rejections = Vec::new();
        for handle in handles {
            match handle.join().unwrap() {
                Ok(guard) => reserved.push(guard),
                Err(reason) => rejections.push(reason),
            }
        }

        assert_eq!(reserved.len(), 2);
        assert_eq!(rejections.len(), 6);
        for reason in rejections {
            assert_eq!(reason, RejectReason::FullBytes);
        }

        assert_eq!(budget.retained_bytes(), 200);
        assert_eq!(budget.retained_records(), 0);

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

        // Successful reservations are retained until after the assertions
        // below; dropping them as they arrive would release the slots being
        // asserted on.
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
}
