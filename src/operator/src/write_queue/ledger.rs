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
use std::mem::size_of;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::write_queue::completion::CompletionEntry;
use crate::write_queue::record::RetainedRequest;

/// Conservative retained-allocation estimate for the inline `AdmittedRecord`
/// layout: the inline record, the `Arc` and `Option<Arc>` pointers, and the
/// `Option<CompletionHandle>`. It models the Rust object layout, not the
/// allocator's rounded allocation size.
///
/// It covers no dynamically allocated memory. The retained `RegionRequest` and
/// its nested body, the `first_peer.addr` string buffer, the sidecar's column
/// vector and schema strings, the planned policy's `engine` string, the
/// row-attribution span vector, and the `shared` guard vector's backing buffer
/// must be covered by `RecordCharge::Estimated::exclusive_bytes` or by the
/// `SharedCharge`s. The completion entry (which owns the record-slot charge)
/// and the retained-request allocations are charged separately by
/// `PER_COMPLETION_OVERHEAD` and `PER_REQUEST_OVERHEAD` and are not counted
/// again here. A compile-time assertion pins it to at least
/// `size_of::<AdmittedRecord>()` on every target, but that assertion only
/// proves the inline layout fits; it says nothing about the dynamic
/// allocations above.
///
/// This charge is tied to the record-owned state: it is released when the
/// admitted record is settled and dropped, even while a retained-request
/// handle keeps the request allocation alive.
pub(crate) const PER_RECORD_OVERHEAD: u64 = 328;

/// The billing model for one `Arc<T>` allocation: a control block of two
/// machine-word reference counters followed by the value.
///
/// This is an explicit layout estimate used for memory accounting, not a
/// guarantee about `std::sync::Arc`'s private implementation. It is also not
/// the allocator's actual consumption: allocator metadata, usable-size
/// rounding and any future change in `std`'s internal layout are outside this
/// model. The `#[repr(C)]` struct exists only so the compiler computes this
/// model's layout, including alignment padding between the counters and a
/// highly aligned value; it is never instantiated.
#[repr(C)]
#[allow(dead_code)]
struct ArcControlBlock<T> {
    strong: usize,
    weak: usize,
    data: T,
}

/// Size of the modeled control block plus value for `T`.
///
/// The compiler computes it from [`ArcControlBlock`], so the model's alignment
/// padding is included. It is a layout estimate, not allocator consumption.
const fn modeled_arc_control_block_size<T>() -> u64 {
    size_of::<ArcControlBlock<T>>() as u64
}

/// Conservative retained-allocation estimate for the `Arc<CompletionEntry>`
/// allocation.
///
/// Computed from the modeled control-block layout (two machine-word counters
/// plus the entry, including alignment padding). It models the object layout,
/// not the allocator's rounded allocation size, and is not an exact allocator
/// footprint. The completion entry owns both the completion charge and the
/// record-slot charge. A caller-held completion handle keeps the allocation
/// alive after settlement releases the record-owned charges.
pub(crate) const PER_COMPLETION_OVERHEAD: u64 = modeled_arc_control_block_size::<CompletionEntry>();

/// Conservative retained-allocation estimate for the `Arc<RetainedRequest>`
/// allocation.
///
/// Computed from the modeled control-block layout (two machine-word counters
/// plus the retained request, including alignment padding). It models the
/// object layout, not the allocator's rounded allocation size, and is not an
/// exact allocator footprint. It covers only the `Arc<RetainedRequest>`
/// allocation: the control block and the inline handle, which is a pointer to
/// the `Arc<RegionRequest>`, the shared-guard vector and the charge guard. The
/// `Arc<RegionRequest>` allocation the handle references is a separate
/// allocation covered by the caller's `exclusive_bytes`, not by this constant.
///
/// This charge is owned by the `RetainedRequest` and released only when the
/// last retained-request handle is dropped. It carries the caller's
/// `exclusive_bytes` estimate as well: that aggregate includes the retained
/// request allocation, so it must stay charged while a handle can still reach
/// it.
pub(crate) const PER_REQUEST_OVERHEAD: u64 = modeled_arc_control_block_size::<RetainedRequest>();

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
    /// The record budget is exhausted by already-admitted records.
    FullRecords,
    /// The byte budget is exhausted by already-retained charges.
    FullBytes,
    /// The whole record charge cannot fit the byte budget even in an empty
    /// ledger.
    RecordTooLarge,
    /// The caller reported the record's retained charge as unmeasurable.
    Unmeasurable,
    /// The ledger recorded an invariant violation and refuses all new
    /// reservations. Existing guards still release normally.
    LedgerInvariantViolation,
}

/// Tracks the estimated retained charge of the process-local write queue.
///
/// The byte budget bounds an estimate of retained allocations, not process
/// RSS: a record is charged its caller-estimated exclusive dynamic bytes plus
/// fixed per-record, per-request and per-completion overheads, and an
/// allocation shared by several records is charged once through the guard they
/// share. The fixed per-record overhead covers the inline `AdmittedRecord`
/// layout and is released with the settled record. The caller's exclusive
/// estimate is charged together with the per-request overhead and released
/// with the last retained-request handle, because that estimate includes the
/// retained request allocation a handle can keep alive; record-only portions
/// of the estimate are conservatively retained until then. The per-completion
/// overhead covers the completion allocations its entry keeps alive.
///
/// The record budget counts an admitted record until its record-slot charge is
/// released, including a record whose payload is already gone while a caller
/// still holds its completion handle. The completion entry owns both the
/// completion charge and the record-slot charge, released with the last
/// reference to the entry. Clones share one accounting state.
///
/// The accounting is conservative, not exact. After settlement, exclusive
/// bytes that covered only record-owned allocations (sidecar, attribution
/// spans, the policy string, the `first_peer.addr` buffer) stay charged while
/// a request handle outlives the record, even though that memory is already
/// freed. Allocation sizes are layout estimates and do not model allocator
/// rounding. The ledger can therefore reject with
/// [`RejectReason::FullBytes`] earlier than the actual retained bytes require,
/// reducing usable queue capacity while handles outlive records. The caller
/// supplies one aggregate, so the ledger cannot split it by ownership:
/// releasing part of the aggregate early could release a request-owned charge
/// while the request allocation is still reachable. Shared charges move with
/// the retained-request handle and end with its last reference, so an
/// allocation reachable from the request is never released while a handle can
/// still reach it.
///
/// # Scope of the estimate
///
/// The charge covers the queue core's retained data: the inline
/// [`AdmittedRecord`](crate::write_queue::AdmittedRecord) value, the
/// `Arc<RetainedRequest>` allocation, the `Arc<RegionRequest>` allocation and
/// its caller-estimated nested data, shared allocations represented by a
/// [`SharedCharge`](crate::write_queue::SharedCharge), and the
/// `Arc<CompletionEntry>` allocation with its completion and record-slot
/// charges. It does not cover costs that a queue store, scheduler or worker
/// layer adds later: container capacity and per-node overhead in a `VecDeque`
/// or `HashMap` index, timer-heap entries, channel buffers, and per-task
/// allocations. Those components must account for their own memory when they
/// are added. This ledger must not reserve a fake per-record charge for
/// storage that does not exist yet.
///
/// Accounting failures are permanent. A release that exceeds what the ledger
/// retained records a violation and saturates the affected counter. After
/// that, a reservation or admission that passes its parameter and arithmetic
/// checks and reaches the ledger-state check fails closed with
/// [`RejectReason::LedgerInvariantViolation`]; a call rejected earlier, for
/// example by overflowing size arithmetic, still returns its structural error
/// (such as [`RejectReason::RecordTooLarge`]). The ledger is not repaired or
/// reset, and guards created before the violation still release normally.
#[derive(Clone)]
pub struct MemoryLedger {
    max_bytes: u64,
    max_records: u64,
    state: Arc<Mutex<LedgerState>>,
}

/// Holds one reservation in a [`MemoryLedger`] and releases it when dropped.
///
/// Dropping a guard never panics. A guard can be dropped while unwinding, where
/// a second panic would abort the process, so a release larger than the
/// retained counter is recorded as an invariant violation instead of asserted.
/// Under the ledger's reservation invariants this cannot happen on a normal
/// release path. A violation closes new reservations but does not block
/// releases: a guard created before it still drops normally and does not clear
/// the violation.
#[derive(Debug)]
pub struct ChargeGuard {
    ledger: Arc<Mutex<LedgerState>>,
    charge: Charge,
}

/// Charges acquired atomically for one record admission.
///
/// The guards are split by the ownership domain of the memory they estimate,
/// so each one is released with the object that can still reach that memory:
/// the record-owned state, the retained-request handle, and the completion
/// entry.
pub(crate) struct AdmissionCharges {
    /// Exclusive payload bytes plus the per-request overhead. Owned by the
    /// `RetainedRequest`, so it stays charged while any request handle can
    /// still reach the retained request allocation.
    pub request: ChargeGuard,
    /// The per-record overhead. Owned by the admitted record state and released
    /// when the record is settled and dropped.
    pub record: ChargeGuard,
    /// The per-completion overhead held by the completion entry.
    pub completion: ChargeGuard,
    /// The charge for one admitted record; the completion entry owns it.
    pub record_slot: ChargeGuard,
}

#[derive(Debug)]
struct LedgerState {
    retained_bytes: u64,
    retained_records: u64,
    /// Releases that exceeded what the counter retained. Drop paths cannot
    /// panic, so such a release is recorded here and the counter saturates at
    /// zero; a non-zero value means the ledger was already inconsistent.
    violations: u64,
}

impl LedgerState {
    fn record_violation(&mut self) {
        self.violations = self.violations.saturating_add(1);
    }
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
                violations: 0,
            })),
        }
    }

    /// Reserves exactly `bytes` for a shared or already-materialized allocation.
    /// A caller creating a `SharedCharge` must include the shared backing
    /// allocation and the `Arc<ChargeGuard>` wrapper in `bytes`; this method
    /// adds no wrapper overhead.
    ///
    /// Once the ledger has recorded an invariant violation, this returns
    /// [`RejectReason::LedgerInvariantViolation`] instead of reserving. The
    /// violation check and the counter update share one critical section.
    pub fn reserve(&self, bytes: u64) -> Result<ChargeGuard, RejectReason> {
        let mut state = self.state.lock();
        // Fail closed: an inconsistent ledger must not take on new accounting.
        // A violation is permanent, so no reservation may be committed after
        // it, even if later releases bring the counters back to zero.
        if state.violations != 0 {
            return Err(RejectReason::LedgerInvariantViolation);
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

    /// Reserves only the completion observer's fixed state. Tests use this to
    /// build completion entries without publishing a record.
    ///
    /// This delegates to [`Self::reserve`], so it inherits the same
    /// fail-closed check.
    #[cfg(test)]
    pub(crate) fn reserve_completion(&self) -> Result<ChargeGuard, RejectReason> {
        self.reserve(PER_COMPLETION_OVERHEAD)
    }

    /// Reserves payload, completion state and one record slot without
    /// overcommitting. A rejected reservation leaves both counters unchanged.
    ///
    /// Once the ledger has recorded an invariant violation, an admission
    /// reservation that passes the size arithmetic below and reaches the
    /// ledger-state check fails closed with
    /// [`RejectReason::LedgerInvariantViolation`]. Overflow in that arithmetic
    /// still returns [`RejectReason::RecordTooLarge`] before the ledger state
    /// is inspected.
    pub(crate) fn reserve_admission(
        &self,
        exclusive_bytes: u64,
    ) -> Result<AdmissionCharges, RejectReason> {
        // The exclusive estimate includes the retained request allocation, so
        // it is charged with the request handle that can keep that allocation
        // alive. The per-record overhead has its own, shorter lifetime.
        let request_bytes = exclusive_bytes
            .checked_add(PER_REQUEST_OVERHEAD)
            .ok_or(RejectReason::RecordTooLarge)?;
        let total_bytes = PER_RECORD_OVERHEAD
            .checked_add(request_bytes)
            .and_then(|bytes| bytes.checked_add(PER_COMPLETION_OVERHEAD))
            .ok_or(RejectReason::RecordTooLarge)?;
        let mut state = self.state.lock();
        // Fail closed before any counter is touched. The violation check and
        // the counter commit below share this critical section.
        if state.violations != 0 {
            return Err(RejectReason::LedgerInvariantViolation);
        }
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

        // Both counters are committed under the same lock after every fallible
        // check, so a rejection cannot leave them partially updated.
        state.retained_records = retained_records;
        state.retained_bytes = retained_bytes;
        drop(state);

        Ok(AdmissionCharges {
            request: self.charge(Charge::Bytes(request_bytes)),
            record: self.charge(Charge::Bytes(PER_RECORD_OVERHEAD)),
            completion: self.charge(Charge::Bytes(PER_COMPLETION_OVERHEAD)),
            record_slot: self.charge(Charge::Record),
        })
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

    /// Returns how many guard releases exceeded what the ledger retained.
    ///
    /// Release paths cannot panic, so an over-release is recorded here and the
    /// affected counter saturates at zero. Under the reservation invariants
    /// this stays zero; tests assert it after exercising release paths.
    #[cfg(test)]
    pub(crate) fn invariant_violations(&self) -> u64 {
        self.state.lock().violations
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
        let mut state = self.ledger.lock();
        // The critical section runs no user code and mutates one counter, so it
        // cannot leave a partially updated state. `parking_lot::Mutex` does not
        // poison. This drop must not panic: it may run while unwinding, where a
        // second panic aborts the process. Under the ledger's invariants the
        // counter covers this release; an over-release can only follow an
        // already violated invariant, so it is recorded and the counter
        // saturates at zero instead of being asserted. Saturating does not
        // restore accounting; the violation marks the ledger as inconsistent.
        match self.charge {
            Charge::Bytes(bytes) => {
                if state.retained_bytes < bytes {
                    state.record_violation();
                }
                state.retained_bytes = state.retained_bytes.saturating_sub(bytes);
            }
            Charge::Record => {
                if state.retained_records == 0 {
                    state.record_violation();
                }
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
            Self::FullRecords => "record budget is full",
            Self::FullBytes => "byte budget is full",
            Self::RecordTooLarge => "record exceeds the byte budget",
            Self::Unmeasurable => "record charge cannot be measured",
            Self::LedgerInvariantViolation => {
                "ledger invariant was violated; new reservations are closed"
            }
        };
        f.write_str(reason)
    }
}

impl std::error::Error for RejectReason {}

#[cfg(test)]
mod tests {
    use std::alloc::Layout;
    use std::mem::size_of;
    use std::sync::Arc;

    use super::*;
    use crate::write_queue::tests::record;
    use crate::write_queue::{Admission, AdmittedRecord};

    /// Recomputes the modeled control-block-plus-value allocation with the
    /// standard layout combinators, independently of the production probe
    /// struct.
    ///
    /// The billing model places two machine-word counters before the value.
    /// `Layout::extend` inserts the padding the value's alignment needs and
    /// `pad_to_align` rounds the whole block up. This checks both computations
    /// against the project's declared model; it says nothing about
    /// `std::sync::Arc`'s private layout or the allocator's actual footprint.
    fn test_modeled_arc_control_block_size<T>() -> u64 {
        let (layout, _) = Layout::new::<[usize; 2]>()
            .extend(Layout::new::<T>())
            .expect("control-block layout does not overflow");
        layout.pad_to_align().size() as u64
    }

    #[test]
    fn test_arc_overhead_matches_control_block_model() {
        assert_eq!(
            PER_COMPLETION_OVERHEAD,
            test_modeled_arc_control_block_size::<CompletionEntry>()
        );
        assert_eq!(
            PER_REQUEST_OVERHEAD,
            test_modeled_arc_control_block_size::<RetainedRequest>()
        );
    }

    #[test]
    fn test_arc_overhead_accounts_for_alignment_padding() {
        // A value whose alignment forces padding after the two-word header in
        // the billing model. The naive
        // `size_of::<T>() + 2 * size_of::<usize>()` expression under-counts
        // the modeled allocation on every supported target, which is why the
        // estimate is computed from the effective layout instead.
        #[repr(align(32))]
        #[allow(dead_code)]
        struct Aligned([u8; 32]);

        let naive = size_of::<Aligned>() as u64 + 2 * size_of::<usize>() as u64;
        assert!(modeled_arc_control_block_size::<Aligned>() > naive);
        assert_eq!(
            modeled_arc_control_block_size::<Aligned>(),
            test_modeled_arc_control_block_size::<Aligned>()
        );
    }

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
    fn test_over_release_is_recorded_instead_of_panicking() {
        // A guard whose byte charge was never reserved cannot be covered by
        // the ledger. Dropping it must record a violation instead of
        // panicking, because a guard can be dropped while unwinding.
        let bytes_ledger = MemoryLedger::new(10, 1);
        drop(ChargeGuard {
            ledger: Arc::clone(&bytes_ledger.state),
            charge: Charge::Bytes(1),
        });
        assert_eq!(bytes_ledger.retained_bytes(), 0);
        assert_eq!(bytes_ledger.retained_records(), 0);
        assert_eq!(bytes_ledger.invariant_violations(), 1);

        // The violation closes every reservation entry point.
        assert!(matches!(
            bytes_ledger.reserve(1),
            Err(RejectReason::LedgerInvariantViolation)
        ));
        assert!(matches!(
            bytes_ledger.reserve_admission(0),
            Err(RejectReason::LedgerInvariantViolation)
        ));
        assert!(matches!(
            bytes_ledger.reserve_completion(),
            Err(RejectReason::LedgerInvariantViolation)
        ));

        // A record over-release records a violation and saturates the record
        // counter.
        let ledger = MemoryLedger::new(10, 1);
        let preexisting = ledger.reserve(10).unwrap();
        drop(ChargeGuard {
            ledger: Arc::clone(&ledger.state),
            charge: Charge::Record,
        });
        assert_eq!(ledger.retained_records(), 0);
        assert_eq!(ledger.invariant_violations(), 1);

        // A guard created before the violation still releases without
        // panicking, and its release does not clear the violation.
        drop(preexisting);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
        assert_eq!(ledger.invariant_violations(), 1);
        assert!(matches!(
            ledger.reserve(1),
            Err(RejectReason::LedgerInvariantViolation)
        ));
    }

    #[test]
    fn test_admission_fails_closed_after_ledger_violation() {
        let ledger = MemoryLedger::new(1024, 4);
        drop(ChargeGuard {
            ledger: Arc::clone(&ledger.state),
            charge: Charge::Bytes(1),
        });
        assert_eq!(ledger.invariant_violations(), 1);

        let admission = Admission::new(ledger.clone());
        let before_bytes = ledger.retained_bytes();
        let before_records = ledger.retained_records();
        match admission.admit(record(0)) {
            Err(RejectReason::LedgerInvariantViolation) => {}
            Err(other) => panic!("unexpected rejection: {other}"),
            Ok(_) => panic!("admitted a record while the ledger was inconsistent"),
        }
        assert_eq!(ledger.retained_bytes(), before_bytes);
        assert_eq!(ledger.retained_records(), before_records);
        assert_eq!(ledger.invariant_violations(), 1);
    }

    #[test]
    fn test_healthy_ledger_still_reserves_releases_and_admits() {
        let ledger = MemoryLedger::new(1024, 4);
        let guard = ledger.reserve(4).unwrap();
        assert_eq!(ledger.retained_bytes(), 4);
        drop(guard);
        assert_eq!(ledger.retained_bytes(), 0);

        let admission = Admission::new(ledger.clone());
        let admitted = admission.admit(record(0)).unwrap();
        assert_eq!(ledger.retained_records(), 1);
        drop(admitted);
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);
        assert_eq!(ledger.invariant_violations(), 0);
    }
}
