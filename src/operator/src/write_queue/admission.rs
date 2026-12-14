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
use std::time::Instant;

use parking_lot::Mutex;

use crate::write_queue::completion::{CompletionEntry, CompletionHandle};
use crate::write_queue::ledger::{ChargeGuard, MemoryBudget, RejectReason};
use crate::write_queue::record::{EntryId, Record, RetainedRequest};
use crate::write_queue::settlement::FinalSettlement;
use crate::write_queue::state::{QueueState, QueueStateError};

/// Flat retained-memory allowance charged for the retained-request handle
/// allocation and its `Arc` bookkeeping.
///
/// The record's caller supplies the exclusive estimate; this layer adds a
/// fixed allowance for the handle it creates. The value is a deliberately
/// conservative policy constant, not a layout measurement: it must not be
/// read as the exact size of the allocation, and it has to be revisited if
/// the handle's retained state grows. Under-charging weakens the byte bound,
/// because the budget cannot verify how much memory an allocation really
/// keeps.
pub(crate) const REQUEST_HANDLE_ALLOWANCE: u64 = 256;

/// Flat retained-memory allowance charged while an [`AdmittedRecord`] value
/// exists.
///
/// The admitted record keeps the record, the record charge guard and the
/// completion entry reference alive between acceptance and settlement; this
/// flat amount bounds that inline retained state. Like
/// [`REQUEST_HANDLE_ALLOWANCE`] it is a conservative policy constant, not a
/// layout measurement, and is released when the record is settled or dropped.
pub(crate) const RECORD_STATE_ALLOWANCE: u64 = 512;

/// Flat retained-memory allowance charged for one completion entry.
///
/// The completion entry owns the published settlement and the notification
/// state. This is a conservative policy constant, not a layout measurement;
/// it is released only when the entry's last owner is dropped, so a retained
/// [`CompletionHandle`] keeps both this charge and the record slot accounted
/// after the record itself is settled.
pub(crate) const COMPLETION_STATE_ALLOWANCE: u64 = 256;

/// The admission boundary for the process-local write queue.
///
/// [`Self::admit`] is the only path that accepts a [`Record`] and reserves its
/// budget charges. It is the admission linearization point, not the
/// queue-store publication point: acceptance does not insert the record into
/// the queue store, does not establish FIFO order and does not make the record
/// replay-eligible. Clones share one queue state, budget and entry-id counter.
/// Independently constructed admissions have separate entry-id counters even
/// when they share one budget, so an [`EntryId`] is unique only within one
/// admission and its clones.
///
/// # Queue-store integration
///
/// The component that owns the queue store coordinates admission, store
/// insertion, FIFO ordering and shutdown draining in one ordered path per
/// record:
///
/// - A queue store binds to exactly one [`Admission`] and its clones. If
///   records from independently constructed admissions ever enter one store,
///   the store key must include the admitting admission's namespace, because
///   their entry ids may collide.
/// - No record accepted before the shutdown drain boundary may be inserted
///   after it.
/// - Draining must not observe an empty store and finish while an accepted
///   record is still waiting to be inserted.
/// - [`Admission::transition`] to `Draining` only closes the admission gate.
///   A later `Draining → Closed` transition does not prove the store is empty
///   or drained. The owner must confirm both that the store has drained and
///   that no accepted record is still waiting to be inserted before closing.
/// - FIFO order follows actual store-insertion order, not [`EntryId`]
///   allocation order; entry-id order is not a publication order.
/// - Admission acceptance alone does not make a record replay-eligible.
///   Insertion must succeed first.
/// - If insertion fails or is refused by shutdown, the owner releases the
///   admitted record. Dropping an unsettled record publishes a terminal
///   settlement (see [`AdmittedRecord`]), so no completion observer is left
///   unresolved.
#[derive(Clone)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) struct Admission {
    inner: Arc<AdmissionInner>,
}

/// A record accepted by [`Admission::admit`], plus the charges and observer
/// owned by its caller.
///
/// Acceptance reserves budget charges, allocates the entry id and creates the
/// completion entry. It does not insert the record into the queue store or
/// make it replay-eligible; see [`Admission`].
///
/// # Charge ownership
///
/// The charges reserved by one acceptance have four final owners:
///
/// - the request charge (the caller's exclusive estimate plus
///   [`REQUEST_HANDLE_ALLOWANCE`]) belongs to the retained-request handle and
///   is released only when the last handle is dropped;
/// - the record charge ([`RECORD_STATE_ALLOWANCE`]) belongs to this value and
///   is released when the record is settled or dropped;
/// - the completion charge and the record slot belong to the completion entry
///   and are released only when its last owner — this value or a retained
///   [`CompletionHandle`] — is dropped.
///
/// Shared charges attached to the record move into the retained-request
/// handle, so they stay charged while the request may still reach them and
/// are never released by record settlement.
///
/// # Drop fallback
///
/// Dropping this value publishes [`FinalSettlement::ReplayNotSent`]
/// unconditionally unless [`Self::settle`] already published the owner's
/// outcome; both paths cannot publish.
///
/// That fallback is valid only for this pre-replay core. The queue core
/// starts no replay and tracks no authorization, invocation phase or
/// submission state, and this value exposes no production access to the
/// retained request, so nothing in this change can start a transport from it.
/// The fallback is still a caller contract rather than a type-system
/// guarantee: a future replay integration must keep this owner alive and owned
/// for the whole replay lifecycle and must not let an invocation escape it.
/// Once an invocation may have entered the transport boundary, or a worker
/// panic, cancellation or exit leaves it unprovable whether the invocation
/// started, the final settlement must be [`FinalSettlement::IssueUnknown`].
/// Evidence-based settlement goes through [`FinalSettlement::from_evidence`],
/// which applies the variant precedence, and never relies on this fallback. A
/// future integration that hands out request handles must also design an
/// invocation/evidence guard so an abnormal exit cannot reuse the fallback
/// when it cannot prove that no invocation started.
///
/// The record's first-round disposition describes an earlier stage and never
/// determines the settlement.
#[must_use = "dropping without settling publishes ReplayNotSent; call settle when the outcome is known"]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) struct AdmittedRecord {
    /// The record accepted by admission. Present for as long as this value is
    /// reachable: only the consuming [`Self::settle`] and the drop path
    /// release it.
    record: Record,
    /// Keeps the admitted record's retained state charged until settlement.
    record_charge: ChargeGuard,
    /// The retained-request handle. Dropping it releases this value's request
    /// reference and, with it, the shared guards the handle owns.
    retained_request: Arc<RetainedRequest>,
    /// Publishes the drop fallback. Declared after the fields it must outlive,
    /// so an implicit drop releases the record, its charge and the request
    /// handle before publishing the fallback settlement.
    owner: CompletionOwner,
    /// The observer handed to the caller; it shares the owner's entry.
    completion: Option<CompletionHandle>,
}

/// Publishes the drop fallback for an [`AdmittedRecord`].
///
/// The owner is a field of the admitted value rather than an implementation of
/// [`Drop`] on it. Rust drops struct fields in declaration order, so the
/// sibling fields holding the record, its charge and the request handle are
/// released before this field publishes. [`AdmittedRecord::settle`] takes the
/// entry out of the owner before publishing an explicit settlement, so the two
/// paths cannot both publish.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
struct CompletionOwner {
    entry: Option<Arc<CompletionEntry>>,
}

impl CompletionOwner {
    /// Takes the entry so the caller can publish an explicit settlement.
    fn take(&mut self) -> Option<Arc<CompletionEntry>> {
        self.entry.take()
    }
}

impl Drop for CompletionOwner {
    fn drop(&mut self) {
        let Some(entry) = self.entry.take() else {
            // An explicit settlement already published the terminal state.
            return;
        };
        // This fallback publishes `ReplayNotSent` unconditionally, regardless
        // of the first-round disposition and even when the record is already
        // gone (an interrupted `settle`). It is valid only in this pre-replay
        // core: the core starts no replay and tracks no authorization,
        // invocation phase or submission state, and the request is not
        // exposed to production code here. A future replay path must keep this
        // owner alive across the whole lifecycle and publish `IssueUnknown`
        // once an invocation may have entered the transport boundary or an
        // abnormal exit leaves that unprovable; see the type documentation.
        // The first-round disposition describes an earlier stage and is not
        // replay evidence, so it is not consulted here.
        let _ = entry.settle(FinalSettlement::ReplayNotSent);
    }
}

/// Why an admission call was rejected.
///
/// A rejected call commits none of the charges it would have reserved and
/// leaks no record slot; see [`Admission::admit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
pub(crate) enum AdmissionError {
    /// The admission boundary is closed. It never accepts another record.
    Closed,
    /// This admission's entry-id space is exhausted, so it can never assign an
    /// id or accept another record. The lifecycle boundary itself may still be
    /// open; unlike [`Self::Closed`], no transition caused this rejection.
    EntryIdExhausted,
    /// The queue is draining; new records are not accepted.
    Draining,
    /// The record is structurally inconsistent: its planning-time table id
    /// does not match the table of the region it targets, or its request was
    /// already transferred to a retained-request handle.
    InvalidRecord,
    /// The record cannot be measured, so admission fails closed instead of
    /// charging zero.
    Unmeasurable,
    /// A shared charge attached to the record belongs to a different budget,
    /// so charging it here would under-count this queue's byte bound.
    ForeignCharge,
    /// The budget rejected the reservation.
    Budget(RejectReason),
}

/// The charges one acceptance reserves before any of them is transferred to
/// its final owner.
///
/// A reservation is taken in full or not at all. Dropping it releases every
/// guard it still owns, so every rejection that happens after the reservation
/// rolls the whole reservation back without a manual release. On success the
/// caller moves each guard to its final owner; a reservation never commits
/// twice and never releases a guard it no longer owns.
struct Reservation {
    request: ChargeGuard,
    record: ChargeGuard,
    completion: ChargeGuard,
    record_slot: ChargeGuard,
}

impl Reservation {
    fn new(budget: &MemoryBudget, exclusive_bytes: u64) -> Result<Self, RejectReason> {
        let request_bytes = exclusive_bytes
            .checked_add(REQUEST_HANDLE_ALLOWANCE)
            .ok_or(RejectReason::RecordTooLarge)?;
        let components = budget.reserve_components(
            request_bytes,
            RECORD_STATE_ALLOWANCE,
            COMPLETION_STATE_ALLOWANCE,
        )?;
        Ok(Self {
            request: components.request,
            record: components.record,
            completion: components.completion,
            record_slot: components.record_slot,
        })
    }
}

/// State shared by an admission and its clones.
///
/// Lock order is always admission state → budget, never the reverse. Dropping
/// a [`ChargeGuard`] takes only the budget lock, including on admission error
/// paths that unwind while the admission lock is held, so that order is
/// preserved there too. The critical section in [`Admission::admit`] runs no
/// user callbacks; no fallible step mutates shared admission state, and the
/// entry-id counter is committed last. A lock guard is released on unwind in
/// either mutex implementation; `parking_lot::Mutex` additionally does not
/// poison, so a panic in one caller cannot leave later `admit` or `transition`
/// calls observing a poisoned lock.
struct AdmissionInner {
    state: Mutex<AdmissionState>,
    budget: MemoryBudget,
}

struct AdmissionState {
    queue: QueueState,
    /// The next entry id to assign, unique only within this admission and its
    /// clones; `None` once the id space is exhausted. See [`EntryId`].
    next_entry_id: Option<EntryId>,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
impl Admission {
    /// Creates an open admission boundary over the given budget.
    pub(crate) fn new(budget: MemoryBudget) -> Self {
        Self::with_id_counter(budget, Some(0))
    }

    fn with_id_counter(budget: MemoryBudget, next_entry_id: Option<EntryId>) -> Self {
        Self {
            inner: Arc::new(AdmissionInner {
                state: Mutex::new(AdmissionState {
                    queue: QueueState::Open,
                    next_entry_id,
                }),
                budget,
            }),
        }
    }

    /// Creates an admission whose entry-id counter starts at `next_entry_id`.
    #[cfg(test)]
    pub(crate) fn with_next_entry_id(budget: MemoryBudget, next_entry_id: EntryId) -> Self {
        Self::with_id_counter(budget, Some(next_entry_id))
    }

    /// Applies one queue lifecycle transition to the state shared by all
    /// clones.
    ///
    /// `Draining → Closed` only closes the admission gate. It does not prove
    /// the queue store has drained or that every accepted record reached the
    /// store; the store owner is responsible for that check (see the
    /// queue-store contract on [`Admission`]).
    pub(crate) fn transition(&self, next: QueueState) -> Result<(), QueueStateError> {
        let mut state = self.inner.state.lock();
        let next = state.queue.transition(next)?;
        state.queue = next;
        Ok(())
    }

    /// Atomically charges the budget, allocates the entry id and accepts the
    /// record. Acceptance only reserves resources: the record is not inserted
    /// into the queue store and is not replay-eligible until the queue owner
    /// inserts it under the contract documented on [`Admission`].
    ///
    /// This method performs structural validation and resource accounting; it
    /// does not check whether the write is eligible for the production retry
    /// queue. Eligibility must be determined for the entire write call before
    /// its first write RPC, and only eligible calls may reach admission.
    ///
    /// The retry window starts at acceptance: [`Record::start_admission_window`]
    /// is sampled only after the reservation succeeds, so time spent waiting
    /// for the budget lock does not consume the retry budget. On success, the
    /// completion entry and its observer already exist when this method
    /// returns.
    ///
    /// Admission moves the record's shared charges into the retained-request
    /// handle. It cannot tell which shared allocation a request can still
    /// reach, so a guard that covers only record-owned memory also stays
    /// charged until the last request handle drops. That conservatism can make
    /// the budget reject with [`RejectReason::FullBytes`] earlier than the
    /// actual retained bytes require. An owner outside the queue that can
    /// still reach a shared allocation must hold its own clone of the same
    /// shared charge; admission cannot account for it.
    ///
    /// Rejection is atomic with respect to this admission: a rejected call
    /// commits none of the charges it would have reserved. The reservation is
    /// taken in full or released in full, so a rejected call leaves no
    /// request, record or completion charge counted and leaks no record slot.
    ///
    /// Rejection does not freeze the budget, however. This method consumes the
    /// record and drops it on every rejection path, so when the record holds
    /// the last reference to a shared charge, that earlier reservation is
    /// released and `retained_bytes` decreases. The contract is therefore
    /// "no new charge from this call survives", not "the budget is unchanged".
    pub(crate) fn admit(&self, mut record: Record) -> Result<AdmittedRecord, AdmissionError> {
        // Held across the budget charge: admission must not race a concurrent
        // close, and the budget lock is the only nested lock.
        let mut state = self.inner.state.lock();
        match state.queue {
            QueueState::Open => {}
            QueueState::Draining => return Err(AdmissionError::Draining),
            QueueState::Closed => return Err(AdmissionError::Closed),
        }
        // The planning-time table identity must match the region the record
        // targets; the table version is retained but not compared.
        if record.plan_meta().table.table_id != record.region_id().table_id() {
            return Err(AdmissionError::InvalidRecord);
        }

        let exclusive_bytes = record
            .exclusive_bytes()
            .ok_or(AdmissionError::Unmeasurable)?;
        // Shared guards are charged on their original budget. Admitting one
        // from another budget would under-count this queue's byte bound.
        if !record
            .shared_charges()
            .iter()
            .all(|charge| self.inner.budget.owns(charge))
        {
            return Err(AdmissionError::ForeignCharge);
        }
        // Entry ids are finite: the next id is read without consuming the
        // counter; its successor is committed only after every fallible step
        // succeeds. `u64::MAX` is assignable; its missing successor means this
        // admission can never assign another id. That is a terminal rejection
        // of its own kind, not a closed lifecycle boundary.
        let Some(entry_id) = state.next_entry_id else {
            return Err(AdmissionError::EntryIdExhausted);
        };

        let reservation = Reservation::new(&self.inner.budget, exclusive_bytes)
            .map_err(AdmissionError::Budget)?;
        record.start_admission_window(Instant::now());

        // Prepare the completion state and its observer before the record is
        // returned, so the caller never observes a record whose completion
        // entry is missing. Each guard moves to its final owner exactly once:
        // request to the retained-request handle, record to the admitted
        // record, completion and slot to the entry.
        let Reservation {
            request,
            record: record_charge,
            completion,
            record_slot,
        } = reservation;
        let entry = Arc::new(CompletionEntry::new(completion, record_slot));
        let handle = CompletionHandle::new(Arc::clone(&entry));
        let retained_request = record
            .retain_request(request)
            .map_err(|_| AdmissionError::InvalidRecord)?;
        let retained_request = Arc::new(retained_request);

        record.assign_entry_id(entry_id);
        state.next_entry_id = entry_id.checked_add(1);

        Ok(AdmittedRecord {
            record,
            record_charge,
            retained_request,
            owner: CompletionOwner { entry: Some(entry) },
            completion: Some(handle),
        })
    }
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "write-queue consumer lands in a later PR")
)]
impl AdmittedRecord {
    /// Returns the admitted record.
    ///
    /// The record is present for as long as this value is reachable; release
    /// happens only on the consuming [`Self::settle`] or on drop.
    pub(crate) fn record(&self) -> &Record {
        &self.record
    }

    /// Moves the completion handle out of this value; later calls return
    /// `None`.
    ///
    /// The returned handle shares the completion entry, which owns both the
    /// completion charge and the record-slot charge, so both stay accounted
    /// until this value and the handle are released. It does not take over
    /// settlement: [`Self::settle`] publishes an explicit outcome, and
    /// dropping this value publishes the
    /// [`FinalSettlement::ReplayNotSent`] default unconditionally; the
    /// type-level documentation states when that default is valid.
    pub(crate) fn take_completion(&mut self) -> Option<CompletionHandle> {
        self.completion.take()
    }

    /// Returns a cloneable handle to the retained request and its charges.
    ///
    /// Test-only: lifecycle tests use it to model a future replay integration
    /// holding the request while the record settles. The production
    /// consumption entry belongs to that integration and is not part of this
    /// change, so it is not exposed here.
    #[cfg(test)]
    pub(crate) fn retained_request_for_test(&self) -> Arc<RetainedRequest> {
        Arc::clone(&self.retained_request)
    }

    /// Settles once with the owner's outcome, releasing the record, the
    /// admitted record's retained state and this value's request handle before
    /// publishing the terminal completion state.
    ///
    /// The record is dropped before its charge and this value's request
    /// handle. The request handle owns every shared charge the record carried,
    /// and releases this value's request reference before them. Request
    /// handles cloned by a future integration keep the request allocation, its
    /// shared charges and its request-owned charge alive independently, so
    /// this method does not necessarily release them. The completion entry
    /// owns the completion charge and the record slot, released with its last
    /// reference; a retained completion handle keeps both accounted after
    /// settlement.
    ///
    /// # Publication and panic safety
    ///
    /// The completion entry is taken only after the record-owned resources
    /// have been released. A value dropped without an explicit settlement
    /// releases the same resources through its field drop order before the
    /// owner field publishes the fallback, so both paths keep the
    /// release-before-publication order. Normal cleanup does not leave a
    /// waiter unresolved: dropping owned data and reference counts runs no
    /// user callback, and a charge guard drop only takes the budget lock and
    /// updates one counter.
    ///
    /// Publication itself has two phases: the entry writes the terminal state
    /// under its state lock, then releases the lock and wakes waiters. A panic
    /// in the wake-up phase therefore does not unpublish the terminal state; a
    /// later observer can still read it. `wait` registers for notification
    /// before observing the state, so a settlement published before that
    /// registration is not lost. The publishing critical section allocates
    /// nothing and runs no user callback.
    ///
    /// Extract bounded metadata with [`Self::record`] before calling this
    /// method.
    pub(crate) fn settle(mut self, settlement: FinalSettlement) {
        // Release before taking the entry. The fields are moved out one at a
        // time rather than bound together, so a panic here unwinds the
        // remaining fields in declaration order; the owner field still
        // publishes only after the record, its charge and the request handle
        // are released.
        //
        // The record is dropped before its exclusive estimate and the request
        // handle, and the handle is released last; it owns every shared charge
        // the record carried. A handle cloned by a future integration keeps
        // those alive independently.
        let estimate = self.record.take_exclusive_estimate();
        drop(self.record);
        drop(estimate);
        drop(self.record_charge);
        drop(self.retained_request);
        if let Some(entry) = self.owner.take() {
            // This consuming method is the entry's only explicit settler and
            // completion handles cannot publish, so the entry is still
            // unpublished here. The entry keeps its own guard for the
            // single-publication invariant; the returned value is not a public
            // failure mode.
            let _ = entry.settle(settlement);
        }
        // The retained completion handle and the emptied owner drop after
        // publication, so the handle keeps its own entry reference, and the
        // entry's charges, during the notification.
    }
}

impl fmt::Display for AdmissionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("the admission boundary is closed"),
            Self::EntryIdExhausted => f.write_str("the admission entry-id space is exhausted"),
            Self::Draining => f.write_str("the queue is draining"),
            Self::InvalidRecord => f.write_str("the record is not valid for admission"),
            Self::Unmeasurable => f.write_str("the record charge is not measurable"),
            Self::ForeignCharge => f.write_str("a shared charge belongs to a different budget"),
            Self::Budget(reason) => write!(f, "the budget rejected the reservation: {reason:?}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};
    use std::thread;

    use super::*;
    use crate::write_queue::record::RecordCharge;
    use crate::write_queue::tests::{record, record_with};

    fn admission(max_bytes: u64, max_records: u64) -> (MemoryBudget, Admission) {
        let budget = MemoryBudget::new(max_bytes, max_records);
        let admission = Admission::new(budget.clone());
        (budget, admission)
    }

    /// Bytes one admission of a record with `exclusive_bytes` reserves.
    fn admitted_bytes(exclusive_bytes: u64) -> u64 {
        exclusive_bytes
            + REQUEST_HANDLE_ALLOWANCE
            + RECORD_STATE_ALLOWANCE
            + COMPLETION_STATE_ALLOWANCE
    }

    fn assert_unaccounted(budget: &MemoryBudget) {
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_admission_restarts_retry_window_and_assigns_entry_id() {
        let (budget, admission) = admission(u64::MAX, 4);
        let mut record = record(10);
        record.set_deadline(Instant::now());

        let admitted = admission.admit(record).unwrap();

        // The window was restarted at acceptance, and the record was assigned
        // the first id of this admission.
        assert!(admitted.record().retry_deadline() > Instant::now());
        assert_eq!(admitted.record().entry_id(), Some(0));
        assert_eq!(budget.retained_bytes(), admitted_bytes(10));
        assert_eq!(budget.retained_records(), 1);

        drop(admitted);
        assert_unaccounted(&budget);
    }

    #[test]
    fn test_admission_assigns_increasing_entry_ids() {
        let (_budget, admission) = admission(u64::MAX, 4);

        let first = admission.admit(record(10)).unwrap();
        let second = admission.admit(record(10)).unwrap();

        assert_eq!(first.record().entry_id(), Some(0));
        assert_eq!(second.record().entry_id(), Some(1));
    }

    #[test]
    fn test_admission_rejects_draining_and_closed_without_charging() {
        let (budget, admission) = admission(u64::MAX, 4);
        admission.transition(QueueState::Draining).unwrap();

        assert_eq!(
            admission.admit(record(10)).err().unwrap(),
            AdmissionError::Draining
        );
        assert_unaccounted(&budget);

        admission.transition(QueueState::Closed).unwrap();
        assert_eq!(
            admission.admit(record(10)).err().unwrap(),
            AdmissionError::Closed
        );
        assert_unaccounted(&budget);
    }

    #[test]
    fn test_admission_rejects_unmeasurable_record_without_charging() {
        let (budget, admission) = admission(u64::MAX, 4);

        assert_eq!(
            admission
                .admit(record_with(RecordCharge::Unmeasurable, |_| {}))
                .err()
                .unwrap(),
            AdmissionError::Unmeasurable
        );
        assert_unaccounted(&budget);
    }

    #[test]
    fn test_admission_rejects_record_too_large_for_empty_budget() {
        let (budget, admission) = admission(admitted_bytes(0) - 1, 4);

        assert_eq!(
            admission.admit(record(0)).err().unwrap(),
            AdmissionError::Budget(RejectReason::RecordTooLarge)
        );
        assert_unaccounted(&budget);
    }

    #[test]
    fn test_admission_rejects_request_charge_overflow() {
        // The request charge adds the flat handle allowance to the record's
        // exclusive estimate. With `u64::MAX` the sum is unrepresentable, so
        // admission rejects before reserving anything instead of wrapping
        // around to a small charge.
        let (budget, admission) = admission(u64::MAX, 4);

        assert_eq!(
            admission.admit(record(u64::MAX)).err().unwrap(),
            AdmissionError::Budget(RejectReason::RecordTooLarge)
        );
        assert_unaccounted(&budget);

        // This is not the byte or slot limit: a later normal record is
        // accepted with the first entry id.
        let admitted = admission.admit(record(10)).unwrap();
        assert_eq!(admitted.record().entry_id(), Some(0));
        drop(admitted);
        assert_unaccounted(&budget);
    }

    #[test]
    fn test_invalid_record_display_is_generic() {
        // The same variant also covers a request that was already transferred
        // to a retained-request handle, so the message must not imply that
        // only a table-identity mismatch can produce it.
        let message = AdmissionError::InvalidRecord.to_string();
        assert_eq!(message, "the record is not valid for admission");
        assert!(!message.contains("table identity"));
    }

    #[test]
    fn test_admission_rejects_table_identity_mismatch_without_charging() {
        let (budget, admission) = admission(u64::MAX, 4);
        let record = record_with(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                shared: Vec::new(),
            },
            |init| init.plan_meta.table.table_id += 1,
        );

        assert_eq!(
            admission.admit(record).err().unwrap(),
            AdmissionError::InvalidRecord
        );
        assert_unaccounted(&budget);
    }

    #[test]
    fn test_admission_rejects_foreign_shared_charge_without_charging() {
        let (budget, admission) = admission(u64::MAX, 4);
        let other = MemoryBudget::new(u64::MAX, 4);
        let shared = Arc::new(other.reserve(50).unwrap());
        let record = record_with(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                shared: vec![Arc::clone(&shared)],
            },
            |_| {},
        );

        assert_eq!(
            admission.admit(record).err().unwrap(),
            AdmissionError::ForeignCharge
        );
        // The rejected record was dropped with its clone of the shared guard;
        // the charge remains on the budget that owns it.
        assert_unaccounted(&budget);
        assert_eq!(other.retained_bytes(), 50);

        drop(shared);
        assert_unaccounted(&other);
    }

    #[test]
    fn test_admission_rejection_rolls_back_and_budget_is_reusable() {
        let (budget, admission) = admission(admitted_bytes(10), 4);
        let first = admission.admit(record(10)).unwrap();

        // A second record does not fit, and the failed reservation must leave
        // the exact accounting of the first one untouched.
        assert_eq!(
            admission.admit(record(10)).err().unwrap(),
            AdmissionError::Budget(RejectReason::FullBytes)
        );
        assert_eq!(budget.retained_bytes(), admitted_bytes(10));
        assert_eq!(budget.retained_records(), 1);

        // The budget is reusable once the first record is released.
        drop(first);
        let second = admission.admit(record(10)).unwrap();
        assert_eq!(budget.retained_bytes(), admitted_bytes(10));
        drop(second);
        assert_unaccounted(&budget);
    }

    #[test]
    fn test_admission_rejection_rolls_back_record_slot() {
        let (budget, admission) = admission(u64::MAX, 1);
        let first = admission.admit(record(10)).unwrap();

        assert_eq!(
            admission.admit(record(10)).err().unwrap(),
            AdmissionError::Budget(RejectReason::FullRecords)
        );
        assert_eq!(budget.retained_records(), 1);
        assert_eq!(budget.retained_bytes(), admitted_bytes(10));

        drop(first);
        assert_unaccounted(&budget);
    }

    #[test]
    fn test_entry_id_exhaustion_rejects_terminally_without_leaking_charge() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let admission = Admission::with_next_entry_id(budget.clone(), EntryId::MAX);
        let last = admission.admit(record(10)).unwrap();
        assert_eq!(last.record().entry_id(), Some(EntryId::MAX));
        assert_eq!(budget.retained_records(), 1);

        // The successor of the last id does not exist, so this admission can
        // never assign another id; the call is rejected without reserving
        // anything.
        let error = admission.admit(record(10)).err().unwrap();
        assert_eq!(error, AdmissionError::EntryIdExhausted);
        assert_eq!(
            error.to_string(),
            "the admission entry-id space is exhausted"
        );
        assert_eq!(budget.retained_records(), 1);
        assert_eq!(budget.retained_bytes(), admitted_bytes(10));

        // Only the id space is exhausted; the lifecycle boundary itself is
        // still open and can take its normal transitions.
        admission.transition(QueueState::Draining).unwrap();

        drop(last);
        assert_unaccounted(&budget);
    }

    #[test]
    fn test_entry_ids_are_scoped_to_one_admission() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let first_admission = Admission::new(budget.clone());
        let second_admission = Admission::new(budget.clone());

        let first = first_admission.admit(record(10)).unwrap();
        let second = second_admission.admit(record(10)).unwrap();

        // Independently constructed admissions share the budget but not the
        // id counter, so each starts at zero.
        assert_eq!(first.record().entry_id(), Some(0));
        assert_eq!(second.record().entry_id(), Some(0));
    }

    #[test]
    fn test_admit_is_serialized_with_transition_to_draining() {
        let budget = MemoryBudget::new(u64::MAX, 10);
        let admission = Admission::new(budget.clone());
        let barrier = Arc::new(Barrier::new(2));

        let admitter = {
            let admission = admission.clone();
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                admission.admit(record(10))
            })
        };
        let transitioner = {
            let admission = admission.clone();
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                admission.transition(QueueState::Draining)
            })
        };

        let admit_result = admitter.join().unwrap();
        assert!(transitioner.join().unwrap().is_ok());
        match admit_result {
            Ok(admitted) => {
                // The admission won the race and holds exactly one record.
                assert_eq!(budget.retained_records(), 1);
                drop(admitted);
            }
            Err(error) => {
                // The transition won and the admission committed nothing.
                assert_eq!(error, AdmissionError::Draining);
                assert_unaccounted(&budget);
            }
        }

        // Draining was entered after a successful admit, or won the race;
        // either way it rejects every later admission without charging.
        assert_eq!(
            admission.admit(record(10)).err().unwrap(),
            AdmissionError::Draining
        );
        assert_unaccounted(&budget);
    }

    #[test]
    fn test_concurrent_admission_never_overcommits() {
        let per_record = admitted_bytes(10);
        let budget = MemoryBudget::new(per_record * 2, 2);
        let admission = Admission::new(budget.clone());
        let barrier = Arc::new(Barrier::new(8));

        let threads: Vec<_> = (0..8)
            .map(|_| {
                let admission = admission.clone();
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    barrier.wait();
                    admission.admit(record(10)).ok()
                })
            })
            .collect();
        let mut admitted: Vec<AdmittedRecord> = threads
            .into_iter()
            .filter_map(|thread| thread.join().unwrap())
            .collect();

        // Exactly two records fit the byte and slot budget, and no rejected
        // call left a partial charge behind.
        assert_eq!(admitted.len(), 2);
        assert_eq!(budget.retained_bytes(), per_record * 2);
        assert_eq!(budget.retained_records(), 2);

        let mut ids: Vec<_> = admitted
            .iter()
            .map(|admitted| admitted.record().entry_id().unwrap())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![0, 1]);

        // Releasing the winners restores the full budget.
        admitted.clear();
        assert_unaccounted(&budget);
    }
}
