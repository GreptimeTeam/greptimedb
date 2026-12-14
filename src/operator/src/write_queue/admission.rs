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
/// queue-store publication point: PR1 provides admission primitives only, and
/// acceptance does not insert the record into the queue store or make it
/// replay-eligible. Clones share one queue state, ledger and entry-id counter.
/// Independently constructed admissions have separate entry-id counters even
/// when they share one ledger.
///
/// # PR3a store-insertion contract
///
/// The queue store is added by PR3a. Acceptance and insertion are separate
/// operations in PR1, so PR3a must not insert a record through an independent
/// path after [`Self::admit`] returns. The component that owns the queue store
/// must coordinate, in one ordered path per record, admission acceptance,
/// entry-id/FIFO ordering, store insertion, the shutdown admission barrier and
/// draining. That path must preserve all of the following:
///
/// - Store insertion and the shutdown admission barrier are coordinated so no
///   record accepted before the drain boundary is inserted after it. Draining
///   must not observe an empty store and finish while an accepted record is
///   still waiting to be inserted.
/// - FIFO order follows actual store-insertion order, not [`EntryId`]
///   allocation order; entry-id order is not a publication order.
/// - A record is not replay-eligible until insertion succeeds. Admission
///   acceptance alone only reserves resources and returns an
///   [`AdmittedRecord`].
/// - If insertion fails or is refused by the barrier, the owner releases the
///   admitted record; dropping it publishes
///   [`FinalSettlement::ReplayNotSent`] (PR1 submits no replay), so no waiter
///   is left unresolved.
#[derive(Clone)]
pub struct Admission {
    inner: Arc<AdmissionInner>,
}

/// A record accepted by [`Admission::admit`], plus the charges and observer
/// owned by its caller.
///
/// Acceptance reserves ledger charges, allocates the entry id and creates the
/// completion entry. It does not insert the record into the queue store; see
/// [`Admission`] for the PR3a insertion contract.
///
/// Dropping this value publishes [`FinalSettlement::ReplayNotSent`] unless
/// [`Self::settle`] already published the owner's outcome; both paths cannot
/// publish. PR1 executes and submits no replay, so the replay-stage settlement
/// is always "no replay sent". The record's first-round disposition describes
/// an earlier stage and is never promoted into the replay settlement: an
/// unknown first round does not become [`FinalSettlement::IssueUnknown`], and
/// an observed retryable first-round failure does not become
/// [`FinalSettlement::ObservedFailure`]. All
/// [`FirstRoundDisposition`](crate::write_queue::FirstRoundDisposition) states
/// stay recorded on the record for replay routing.
///
/// Record-owned resources are released before the terminal state is published;
/// [`Self::settle`] documents the release order and the panic-safety boundary,
/// including the case where completion publication itself panics.
///
/// PR4b must derive the drop fallback from replay-submission evidence: a drop
/// settles as [`FinalSettlement::ReplayNotSent`] only when no replay was sent
/// (or is definitely unsubmitted), as [`FinalSettlement::IssueUnknown`] when a
/// replay may have been submitted without a resolved outcome, and as the
/// resolved replay outcome otherwise. It must not settle as
/// [`FinalSettlement::IssueUnknown`] merely because settlement happened
/// through `Drop`, nor derive any replay settlement from first-round evidence.
///
/// A request handle cloned from [`Self::retained_request`] keeps the request
/// allocation, the caller's exclusive estimate and the per-request overhead
/// charged even after settlement, so the ledger never releases a request-owned
/// charge while a clone still reaches the request; the charge ends with the
/// last handle. A completion handle taken from [`Self::take_completion`] keeps
/// the completion entry alive, and the entry owns both the completion charge
/// and the record-slot charge, so both stay accounted after this value is
/// released.
#[must_use = "dropping without settling publishes ReplayNotSent; call settle when the outcome is known"]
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

    /// Applies one queue lifecycle transition to the state shared by all clones.
    pub fn transition(&self, next: QueueState) -> Result<(), QueueStateError> {
        let mut state = self.inner.state.lock();
        let next = state.queue.transition(next)?;
        state.queue = next;
        Ok(())
    }

    /// Atomically charges the ledger, allocates the entry id and accepts the
    /// record. Acceptance only reserves resources: the record is not inserted
    /// into the queue store and is not replay-eligible until PR3a performs
    /// that insertion under the contract documented on [`Admission`].
    ///
    /// This method performs structural validation, resource accounting and
    /// admission acceptance only. It does not decide whether a request is
    /// eligible for the production retry queue under RFC V1: Delete, BulkInsert
    /// and tracked/confirmed writes remain outside that scope even when their
    /// structure is accepted here. The whole-call eligibility preflight is
    /// owned by Task 2 and must run before the first write RPC; only calls that
    /// pass it may reach this boundary.
    ///
    /// The retry window starts at acceptance, and the completion entry and its
    /// observer already exist when this method returns. See [`Admission`] for
    /// the admission-versus-insertion boundary.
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
        // Tie the request-owned charge to the retained request allocation:
        // every clone of this handle keeps both the request and its charge
        // alive. The record charge has a shorter, record-owned lifetime.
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
    /// instead.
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
    /// per-record overhead is not part of this charge and is released when the
    /// record is settled.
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
    /// so its request and sidecar references are released before shared charges.
    /// This value's request handle is dropped before publication as well;
    /// request handles cloned from [`Self::retained_request`] keep the request
    /// allocation and its request-owned charge alive independently, so this
    /// method does not necessarily release the request charge.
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
    /// The completion entry's own publication is outside this guarantee: a
    /// panic inside it would leave the terminal state unpublished. Its critical
    /// section allocates nothing and runs no user callback; executor wake-ups
    /// run after the lock is released.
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

    /// Releases the record, its shared charges, its per-record overhead and
    /// this value's request handle.
    ///
    /// The record is dropped first so its request and sidecar references are
    /// released before shared charges. Shared charges may cover memory still
    /// referenced by the record's request or sidecar, so they are released
    /// after the record. The per-record overhead follows the record. The
    /// request handle is released last; its request-owned charge is released
    /// with the last clone.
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
        // PR1 submits no replay, so the replay-stage settlement is
        // `ReplayNotSent` regardless of the first-round disposition and even
        // when the record is already gone (an interrupted `settle`). The
        // first-round disposition describes an earlier stage and is not replay
        // evidence, so it is not consulted here.
        let settlement = Record::implicit_settlement();
        // Record-owned resources are released before the terminal state is
        // published. This path cannot panic under the ledger's invariants: the
        // record and request handle own plain data, and a charge guard records
        // an over-release instead of asserting.
        self.release_retained();
        let _ = entry.settle(settlement);
    }
}
