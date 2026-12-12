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

use std::mem::size_of;
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;

use crate::write_queue::completion::{CompletionEntry, CompletionHandle};
use crate::write_queue::ledger::{
    AdmissionCharges, ChargeGuard, MemoryLedger, PER_RECORD_OVERHEAD, RejectReason,
};
use crate::write_queue::record::{EntryId, Record, RetainedRequest};
use crate::write_queue::settlement::FinalSettlement;
use crate::write_queue::state::{QueueState, QueueStateError};

/// The admission boundary for the process-local write queue.
///
/// [`Self::admit`] is the only path that accepts a [`Record`] and reserves its
/// ledger charges. It is the admission linearization point, not the
/// queue-store publication point: acceptance does not insert the record into
/// the queue store or make it replay-eligible. Clones share one queue state,
/// ledger and entry-id counter. Independently constructed admissions have
/// separate entry-id counters even when they share one ledger, so an
/// [`EntryId`](crate::write_queue::record::EntryId) is unique only within one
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
pub struct Admission {
    inner: Arc<AdmissionInner>,
}

/// A record accepted by [`Admission::admit`], plus the charges and observer
/// owned by its caller.
///
/// Acceptance reserves ledger charges, allocates the entry id and creates the
/// completion entry. It does not insert the record into the queue store or
/// make it replay-eligible; see [`Admission`].
///
/// Dropping this value publishes [`FinalSettlement::ReplayNotSent`]
/// unconditionally unless [`Self::settle`] already published the owner's
/// outcome; both paths cannot publish.
///
/// That fallback is a caller contract, not a type-system guarantee. The queue
/// core itself never starts a replay and tracks no authorization, invocation
/// phase or submission state, but it hands out request access:
/// [`Self::retained_request`] returns a cloneable `Arc<RetainedRequest>` and
/// [`RetainedRequest::request`] borrows the request. Any code holding that
/// value can start a transport or clone the protobuf before this value is
/// dropped, and the types cannot prove otherwise. The fallback therefore says
/// "the queue observed no replay submission", not "no submission happened".
///
/// The contract on callers is:
///
/// - The core does not initiate replay; a write path that queues a record does
///   not retry it yet.
/// - This value is the current and only settlement owner. [`Self::settle`]
///   consumes it and publishes the terminal result; it is not an
///   ownership-acquisition call and must be called only after the outcome is
///   known, never before an RPC starts to "reserve" ownership.
/// - A replay path must keep this owner alive and owned for the entire replay
///   lifecycle, including the RPC, because dropping it publishes the fallback.
///   This core starts no replay from a retained request, and callers must not
///   start one either. A future replay runtime must design an independent
///   invocation/evidence lifecycle guard so a worker panic, cancellation or
///   exit cannot accidentally publish [`FinalSettlement::ReplayNotSent`].
/// - Once an invocation may have entered the transport boundary, or a worker
///   panic/cancel/exit leaves it unprovable whether the invocation started,
///   the final settlement must be [`FinalSettlement::IssueUnknown`]; the owner
///   must not rely on this drop fallback or on a default
///   [`SettlementEvidence`](crate::write_queue::SettlementEvidence).
///
/// Authorization alone would not invalidate the fallback: an attempt reliably
/// cancelled before its transport invocation started is still not submitted.
/// Its validity ends at the first unresolved invocation, which the core cannot
/// observe. [`FinalSettlement`] documents the full contract.
///
/// The record's first-round disposition describes an earlier stage and never
/// determines the settlement; [`FinalSettlement`] documents the distinction.
/// All [`FirstRoundDisposition`](crate::write_queue::FirstRoundDisposition)
/// states stay recorded on the record for replay routing.
///
/// Record-owned resources are released before the terminal state is published;
/// [`Self::settle`] documents the release order and the panic-safety boundary,
/// including the case where completion publication itself panics.
///
/// A request handle cloned from [`Self::retained_request`] keeps the request
/// allocation, the caller's exclusive estimate, the per-request overhead and
/// the record's shared charges charged even after settlement, so the ledger
/// never releases a request-owned charge while a clone still reaches the
/// request; those charges end with the last handle. Admission transfers every
/// [`SharedCharge`](crate::write_queue::SharedCharge) guard attached to the
/// record's charge into that handle, not only guards covering allocations the
/// request can reach: it cannot tell them apart, so a guard covering record-only
/// memory is retained conservatively as well, and may keep the ledger near its
/// byte bound after the record itself is released. A completion handle taken
/// from [`Self::take_completion`] keeps the completion entry alive, and the
/// entry owns both the completion charge and the record-slot charge, so both
/// stay accounted after this value is released.
#[must_use = "dropping without settling unconditionally publishes ReplayNotSent; call settle when the outcome is known"]
pub struct AdmittedRecord {
    record: Option<Record>,
    /// Keeps the per-record overhead charged until the record is released.
    record_charge: Option<ChargeGuard>,
    entry: Option<Arc<CompletionEntry>>,
    payload: Option<Arc<RetainedRequest>>,
    completion: Option<CompletionHandle>,
}

// `PER_RECORD_OVERHEAD` must cover the inline layout of the value returned by
// admission; adding a field here without updating the charge must fail at
// compile time. The layout is checked on every target because it contains no
// platform-dependent mutex.
const _: () = assert!(size_of::<AdmittedRecord>() as u64 <= PER_RECORD_OVERHEAD);

/// State shared by an admission and its clones.
///
/// Lock order is always admission state → ledger, never the reverse. Dropping
/// a [`ChargeGuard`] takes only the ledger lock, including on admission error
/// paths that unwind while the admission lock is held, so that order is
/// preserved there too. The critical section in [`Admission::admit`] runs no
/// user callbacks; every fallible check precedes its mutation and the
/// entry-id counter is committed last, so a panic there cannot leave a
/// partially applied update. `parking_lot::Mutex` has no poisoning, so an
/// unwind still releases both locks.
struct AdmissionInner {
    state: Mutex<AdmissionState>,
    ledger: MemoryLedger,
}

struct AdmissionState {
    queue: QueueState,
    /// The next entry id to assign, unique only within this admission and its
    /// clones; `None` once the id space is exhausted. See
    /// [`EntryId`](crate::write_queue::record::EntryId).
    next_entry_id: Option<EntryId>,
}

impl Admission {
    /// Creates an open admission boundary over the given ledger.
    pub fn new(ledger: MemoryLedger) -> Self {
        Self::with_id_counter(ledger, Some(0))
    }

    fn with_id_counter(ledger: MemoryLedger, next_entry_id: Option<EntryId>) -> Self {
        Self {
            inner: Arc::new(AdmissionInner {
                state: Mutex::new(AdmissionState {
                    queue: QueueState::Open,
                    next_entry_id,
                }),
                ledger,
            }),
        }
    }

    /// Creates an admission whose entry-id counter starts at `next_entry_id`.
    #[cfg(test)]
    pub(crate) fn with_next_entry_id(ledger: MemoryLedger, next_entry_id: EntryId) -> Self {
        Self::with_id_counter(ledger, Some(next_entry_id))
    }

    /// Applies one queue lifecycle transition to the state shared by all
    /// clones.
    ///
    /// `Draining → Closed` only closes the admission gate. It does not prove
    /// the queue store has drained or that every accepted record reached the
    /// store; the store owner is responsible for that check (see the
    /// queue-store contract on [`Admission`]).
    pub fn transition(&self, next: QueueState) -> Result<(), QueueStateError> {
        let mut state = self.inner.state.lock();
        let next = state.queue.transition(next)?;
        state.queue = next;
        Ok(())
    }

    /// Atomically charges the ledger, allocates the entry id and accepts the
    /// record. Acceptance only reserves resources: the record is not inserted
    /// into the queue store and is not replay-eligible until the queue owner
    /// inserts it under the contract documented on [`Admission`].
    ///
    /// This method performs structural validation and resource accounting; it
    /// does not check whether the write is eligible for the production retry
    /// queue. Eligibility must be determined for the entire write call before
    /// its first write RPC, and only eligible calls may reach admission.
    /// Structural acceptance — including of Delete, BulkInsert and tracked or
    /// confirmed writes when their request matches the record — does not imply
    /// production retry eligibility.
    ///
    /// The retry window starts at acceptance, and the completion entry and its
    /// observer already exist when this method returns. See [`Admission`] for
    /// the admission-versus-insertion boundary.
    ///
    /// Admission moves the record's shared charges into the retained-request
    /// handle. It cannot tell which shared allocation a request can still
    /// reach, so a guard that covers only record-owned memory also stays
    /// charged until the last request handle drops. That conservatism can make
    /// the ledger reject with [`RejectReason::FullBytes`] earlier than the
    /// actual retained bytes require. An owner outside the queue that can
    /// still reach a shared allocation must hold its own clone of the same
    /// [`SharedCharge`](crate::write_queue::SharedCharge); admission cannot
    /// account for it.
    ///
    /// Rejection is atomic with respect to this admission: a rejected call
    /// commits none of the charges it would have reserved. A reservation is
    /// taken in full or released in full, so a rejected call leaves no
    /// request, record or completion charge counted and leaks no partial
    /// record slot.
    ///
    /// Rejection does not freeze the ledger, however. This method consumes the
    /// record and drops it on every rejection path, so when the record holds
    /// the last reference to a [`SharedCharge`](crate::write_queue::SharedCharge),
    /// that earlier reservation is released and `retained_bytes` decreases.
    /// The contract is therefore "no new charge from this call survives", not
    /// "the ledger is unchanged": `retained_bytes` may fall, while
    /// `retained_records` never gains a slot.
    ///
    /// The ledger's fail-closed check runs as part of the reservation: once the
    /// ledger has recorded an invariant violation, no structurally valid record
    /// can be admitted and the call returns
    /// [`RejectReason::LedgerInvariantViolation`].
    pub fn admit(&self, mut record: Record) -> Result<AdmittedRecord, RejectReason> {
        // Held across the ledger charge: admission must not race a concurrent
        // close, and the ledger lock is the only nested lock.
        let mut state = self.inner.state.lock();
        match state.queue {
            QueueState::Open => {}
            QueueState::Draining => return Err(RejectReason::Unavailable),
            QueueState::Closed => return Err(RejectReason::Closed),
        }
        if record.region_id().table_id() != record.sidecar().table.table_id {
            return Err(RejectReason::InvalidRecord);
        }
        // The retained request is the replay input. Its own target must match
        // the record so replay cannot send it to a different region.
        if record.request_region_id() != Some(record.region_id()) {
            return Err(RejectReason::InvalidRecord);
        }

        let exclusive_bytes = record.exclusive_bytes().ok_or(RejectReason::Unmeasurable)?;
        // Shared guards are charged on their original ledger. Admitting one
        // from another ledger would under-count this queue's byte bound.
        if !record
            .shared_charges()
            .iter()
            .all(|charge| self.inner.ledger.owns(charge))
        {
            return Err(RejectReason::ForeignCharge);
        }
        // Entry ids are finite: the next id is read without consuming the
        // counter; its successor is committed only after every fallible step
        // succeeds.
        let entry_id = state.next_entry_id.ok_or(RejectReason::IdExhausted)?;

        let charges = self.inner.ledger.reserve_admission(exclusive_bytes)?;
        // Sample the retry window only after the reservation succeeds, so time
        // spent waiting for the ledger lock does not consume the retry budget.
        // Dropping `charges` on the error path releases the reservation.
        record
            .start_admission_window(Instant::now())
            .map_err(|_| RejectReason::DeadlineOverflow)?;

        // Prepare the completion state and its observer before the record is
        // returned, so the caller never observes a record whose completion
        // entry is missing.
        let AdmissionCharges {
            request,
            record: record_charge,
            completion,
            record_slot,
        } = charges;
        let entry = Arc::new(CompletionEntry::new(completion, record_slot));
        let handle = CompletionHandle::new(Arc::clone(&entry));
        // Tie the request-owned charge and every shared charge attached to the
        // record to the retained request allocation: every clone of this handle
        // keeps the request and every charge it covers alive. Admission cannot
        // distinguish request-reachable shared allocations from record-only
        // ones, so it moves them all; the conservative cost is described on
        // [`Admission::admit`]. The record charge has a shorter, record-owned
        // lifetime.
        let payload = Arc::new(record.retain_request(request));

        record.assign_entry_id(entry_id);
        // `u64::MAX` is assignable; its successor is the exhausted state. The
        // counter is committed only after every fallible step has succeeded.
        state.next_entry_id = entry_id.checked_add(1);

        Ok(AdmittedRecord {
            record: Some(record),
            record_charge: Some(record_charge),
            entry: Some(entry),
            payload: Some(payload),
            completion: Some(handle),
        })
    }
}

impl AdmittedRecord {
    /// Returns the admitted record.
    pub fn record(&self) -> &Record {
        self.record
            .as_ref()
            .expect("an admitted record retains its record until settlement")
    }

    /// Moves the completion handle out of this value; later calls return `None`.
    ///
    /// The returned handle shares the completion entry, which owns both the
    /// completion charge and the record-slot charge, so both stay accounted
    /// until this value and the handle are released. It does not take over
    /// settlement: [`Self::settle`] publishes an explicit outcome, and dropping
    /// this value publishes the [`FinalSettlement::ReplayNotSent`] default
    /// unconditionally; the type-level documentation states when that default
    /// is valid.
    pub fn take_completion(&mut self) -> Option<CompletionHandle> {
        self.completion.take()
    }

    /// Returns a cloneable handle to the retained request and its
    /// request-owned charge.
    ///
    /// Replay must obtain the request through this handle rather than through
    /// the record. A clone keeps the request allocation, the caller's exclusive
    /// estimate and the per-request overhead alive after settlement; the
    /// ledger releases that charge only once the last clone is dropped. The
    /// handle also owns every shared charge the record carried, including
    /// guards that cover only record-owned memory, so all of them stay charged
    /// until the last clone drops too. The per-record overhead is not part of
    /// this charge and is released when the record is settled. The transport
    /// contract is documented on
    /// [`RetainedRequest`](crate::write_queue::RetainedRequest).
    pub fn retained_request(&self) -> Arc<RetainedRequest> {
        Arc::clone(
            self.payload
                .as_ref()
                .expect("an admitted record retains its payload until settlement"),
        )
    }

    /// Settles once with the owner's outcome, releasing the record, its
    /// per-record overhead and this value's request handle before publishing
    /// the terminal completion state.
    ///
    /// The record is dropped before its [`RecordCharge`](crate::write_queue::record::RecordCharge)
    /// and this value's request handle. The handle owns every shared charge the
    /// record carried, and releases this value's request reference before them.
    /// This value's request handle is dropped before publication as well;
    /// request handles cloned from [`Self::retained_request`] keep the request
    /// allocation, its shared charges and its request-owned charge alive
    /// independently, so this method does not necessarily release them.
    ///
    /// The completion entry owns both the completion charge and the record-slot
    /// charge, released with its last reference. A retained completion handle
    /// keeps both charges accounted after settlement.
    ///
    /// # Publication and panic safety
    ///
    /// The completion entry is taken only after the record-owned resources have
    /// been released, and [`Drop`] runs the same release-before-publication
    /// order. Normal cleanup does not leave a waiter unresolved:
    ///
    /// - Dropping the record, its charge guards, its
    ///   [`RecordCharge`](crate::write_queue::record::RecordCharge) and the
    ///   request handle runs no user callback; they only drop owned data and
    ///   reference counts.
    /// - A [`ChargeGuard`] drop only takes the ledger lock and updates one
    ///   counter, and it never panics. A guard can be dropped while unwinding,
    ///   where a second panic would abort, so a release larger than the
    ///   retained counter is recorded as a ledger invariant violation instead
    ///   of asserted; the ledger is already inconsistent in that case and the
    ///   normal reservation paths cannot produce it.
    ///
    /// Publication itself has two phases: the entry writes the terminal state
    /// under its state lock, then releases the lock and wakes waiters. A panic
    /// in the wake-up phase therefore does not unpublish the terminal state; a
    /// later observer can still read it. `wait` registers for notification
    /// before observing the state, so a settlement published before that
    /// registration is not lost, and wake-up delivery is best-effort rather
    /// than part of the published-state guarantee. The publishing critical
    /// section allocates nothing and runs no user callback.
    ///
    /// Extract bounded metadata with [`Self::record`] before calling this method.
    pub fn settle(mut self, settlement: FinalSettlement) {
        // Release before taking the entry: if this unwinds, `Drop` still owns
        // the entry and can publish a fallback settlement.
        self.release_retained();
        let entry = self
            .entry
            .take()
            .expect("an admitted record retains its completion entry until settlement");
        // This consuming method is the entry's only explicit settler and
        // completion handles cannot publish, so the entry is still unpublished
        // here. The entry keeps its own guard for the single-publication
        // invariant; the returned value is not a public failure mode.
        let _ = entry.settle(settlement);
    }

    /// Releases the record, its per-record overhead and this value's request
    /// handle.
    ///
    /// The record is dropped first, releasing its request and sidecar
    /// references. The per-record overhead follows the record. The request
    /// handle is released last; admission moved every shared charge the record
    /// carried into it, and its field order releases this value's request
    /// reference before the shared guards and the request-owned charge. A
    /// handle cloned with [`Self::retained_request`] keeps the request
    /// allocation, the shared guards and the request-owned charge alive
    /// independently.
    ///
    /// Every step takes its field out of `self` first, so a second call after
    /// an interrupted first attempt still releases whatever is left. That lets
    /// [`Drop`] keep the "release before publication" order even when the
    /// first attempt unwound.
    fn release_retained(&mut self) {
        if let Some(mut record) = self.record.take() {
            let charge = record.take_charge();
            drop(record);
            drop(charge);
        }
        drop(self.record_charge.take());
        drop(self.payload.take());
    }
}

impl Drop for AdmittedRecord {
    fn drop(&mut self) {
        let Some(entry) = self.entry.take() else {
            // An explicit settlement already published the terminal state.
            return;
        };
        // This fallback publishes `ReplayNotSent` unconditionally, regardless
        // of the first-round disposition and even when the record is already
        // gone (an interrupted `settle`). The core starts no replay and tracks
        // no authorization, invocation phase or submission state, so it observed
        // no submission. That is not a type-system guarantee: the retained
        // request is reachable through `retained_request()`, so an external
        // caller could start a transport before this drop. The fallback relies
        // on the caller contract documented on the type: this core does not
        // replay from a retained request, a future replay path must keep this
        // owner alive across the whole lifecycle, and `settle` publishes the
        // result instead of acquiring ownership. Once an invocation may have
        // entered the may-submit phase, or an abnormal worker exit leaves it
        // unprovable whether the invocation started, the owner must preserve
        // unresolved evidence and settle `IssueUnknown` instead of relying on
        // this path.
        // The first-round disposition describes an earlier stage and is not
        // replay evidence, so it is not consulted here.
        let settlement = Record::implicit_settlement();
        // Record-owned resources are released before the terminal state is
        // published. This path cannot panic under the ledger's invariants: the
        // record and request handle own plain data, and a charge guard records
        // an over-release instead of asserting.
        self.release_retained();
        let _ = entry.settle(settlement);
    }
}
