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

//! Admission boundary for the process-local write queue.
//!
//! [`Admission::admit`] checks the admission gate, validates the record,
//! reserves its budget charges, allocates an entry id and transfers ownership
//! into an [`AdmittedRecord`]. Acceptance is the admission linearization point
//! with respect to [`Admission::transition`]; it does not insert the record
//! into a queue store, establish FIFO order, make it replay-eligible or mean
//! that the write was enqueued or completed.
//!
//! Transitioning `Open -> Draining` closes the admission gate: later
//! admissions are rejected, but an already returned [`AdmittedRecord`] remains
//! valid. This module does not insert records into a store, drain them in FIFO
//! order or drain a background worker during shutdown.

use std::sync::Arc;

use parking_lot::Mutex;
use tokio::time::Instant;

use crate::write_queue::completion::{CompletionEntry, CompletionHandle};
use crate::write_queue::ledger::{ChargeGuard, MemoryBudget, RejectReason};
use crate::write_queue::record::{Record, RetainedRequest};
use crate::write_queue::settlement::FinalSettlement;
use crate::write_queue::state::{QueueState, QueueStateError};

/// Entry id assigned to one admitted record.
///
/// Entry ids are unique only within one [`Admission`] and its clones. The id
/// belongs to the admission layer; the record does not store it.
pub(crate) type EntryId = u64;

/// Flat retained-memory allowance charged in addition to the caller's
/// request-payload estimate for the retained-request handle and its `Arc`
/// bookkeeping.
///
/// [`Record::exclusive_bytes`] covers the request payload and the shared-guard
/// vector buffer it passes to [`Record::retain_request`]. This layer adds a
/// fixed allowance for the [`RetainedRequest`] value and its outer `Arc`
/// bookkeeping created by admission. The value is a deliberately conservative
/// policy constant, not a layout measurement: it must not be read as the exact
/// size of the allocation, and it has to be revisited if the handle's retained
/// state grows. Under-charging weakens the byte bound, because the budget
/// cannot verify how much memory an allocation really keeps.
pub(crate) const REQUEST_HANDLE_ALLOWANCE: u64 = 256;

/// Flat retained-memory allowance charged in addition to the caller's record
/// metadata estimate while an [`AdmittedRecord`] value exists.
///
/// [`Record::record_bytes`] covers the record metadata allocations listed by
/// [`RecordCharge::Estimated`](crate::write_queue::record::RecordCharge::Estimated).
/// This flat amount separately bounds the fixed inline state of the admitted
/// record, its charge guard and completion-owner bookkeeping. It is not part
/// of `record_bytes()` and must not be read as replacing that estimate. Like
/// [`REQUEST_HANDLE_ALLOWANCE`] it is a conservative policy constant, not a
/// layout measurement, and is released when the admitted record is settled or
/// dropped.
pub(crate) const RECORD_STATE_ALLOWANCE: u64 = 512;

/// Flat retained-memory allowance charged for one completion entry.
///
/// The completion entry owns the published settlement and the notification
/// state. This is a conservative policy constant, not a layout measurement;
/// it is released only when the entry's last owner is dropped, so a retained
/// [`CompletionHandle`] keeps both this charge and the record slot accounted
/// after the record itself is settled.
pub(crate) const COMPLETION_STATE_ALLOWANCE: u64 = 256;

/// The admission gate for the process-local write queue.
///
/// [`Self::admit`] is the only path that accepts a [`Record`] and reserves its
/// budget charges. Clones share one queue state, budget and entry-id counter.
/// Independently constructed admissions have separate entry-id counters even
/// when they share one budget, so an [`EntryId`] is unique only within one
/// admission and its clones.
#[derive(Clone)]
pub(crate) struct Admission {
    inner: Arc<AdmissionInner>,
}

/// A record accepted by [`Admission::admit`], plus the charges and observer
/// owned by its caller.
///
/// Acceptance reserves budget charges, allocates the entry id and creates the
/// completion entry. What acceptance does and does not establish is described
/// in the [module documentation](self).
///
/// # Charge ownership
///
/// The four reserved charge components have three owners:
///
/// - the request charge (the caller's exclusive request-payload estimate plus
///   [`REQUEST_HANDLE_ALLOWANCE`]) belongs to the [`RetainedRequest`] handle
///   and is released only when the last handle is dropped;
/// - the record charge (the caller's record-metadata estimate plus
///   [`RECORD_STATE_ALLOWANCE`]) belongs to this value and is released when it
///   is settled or dropped;
/// - the completion charge and the record slot belong to the
///   [`CompletionEntry`] and are released only when its last owner — this
///   value or a retained [`CompletionHandle`] — is dropped.
///
/// Shared charges are not reserved again here: the record and its
/// [`RetainedRequest`] handle each hold clones of the same guard, so a shared
/// charge stays accounted until the last clone is dropped.
///
/// # Drop fallback
///
/// Dropping this value publishes [`FinalSettlement::ReplayNotSent`]
/// unconditionally unless [`Self::settle`] already published the owner's
/// outcome, so explicit settlement and drop fallback cannot both publish. The
/// fallback runs only after the record, its charge and the retained-request
/// handle have been released: [`CompletionOwner`] is declared after those
/// fields and Rust drops fields in declaration order.
///
/// That fallback is valid only for this replay-free core, which starts no
/// replay and tracks no authorization, invocation phase or submission state.
/// See the settlement contract in [`crate::write_queue`] for when
/// `ReplayNotSent` is valid.
#[must_use = "dropping without settling publishes ReplayNotSent; call settle when the outcome is known"]
pub(crate) struct AdmittedRecord {
    /// The record accepted by admission.
    record: Record,
    /// Keeps the admitted record's retained state charged until settlement.
    record_charge: ChargeGuard,
    /// The retained-request handle and its clones of the shared guards.
    retained_request: Arc<RetainedRequest>,
    /// Entry id assigned by the accepting admission.
    entry_id: EntryId,
    /// Absolute retry deadline sampled immediately before the entry id is
    /// committed, on the Tokio clock.
    retry_deadline: Instant,
    /// Publishes the drop fallback; must remain declared after the resource
    /// fields above.
    owner: CompletionOwner,
    /// The observer handed to the caller; it shares the owner's entry.
    completion: Option<CompletionHandle>,
}

/// Publishes the drop fallback for an [`AdmittedRecord`].
///
/// Declared after the resource fields so implicit drop releases them before
/// this field publishes the fallback.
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
        // Drop fallback for an unsettled record; see the `AdmittedRecord`
        // drop fallback contract.
        let _ = entry.settle(FinalSettlement::ReplayNotSent);
    }
}

/// Why an admission call was rejected.
///
/// A rejected call commits none of the charges it would have reserved and
/// leaks no record slot; see [`Admission::admit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    /// Adding the record's retry budget to the admission instant overflowed
    /// the monotonic clock representation. No resource or entry id is
    /// consumed.
    RetryDeadlineOverflow,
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
    fn new(
        budget: &MemoryBudget,
        exclusive_bytes: u64,
        record_bytes: u64,
    ) -> Result<Self, RejectReason> {
        let request_bytes = exclusive_bytes
            .checked_add(REQUEST_HANDLE_ALLOWANCE)
            .ok_or(RejectReason::RecordTooLarge)?;
        let record_bytes = record_bytes
            .checked_add(RECORD_STATE_ALLOWANCE)
            .ok_or(RejectReason::RecordTooLarge)?;
        let components =
            budget.reserve_components(request_bytes, record_bytes, COMPLETION_STATE_ALLOWANCE)?;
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
/// preserved there too. In production builds the critical section in
/// [`Admission::admit`] runs no user callbacks; test-only hooks compile only
/// under `#[cfg(test)]`. No fallible step mutates shared admission state, and
/// the entry-id counter is committed last. A lock guard is released on unwind
/// in either mutex implementation; `parking_lot::Mutex` additionally does not
/// poison, so a panic in one caller cannot leave later `admit` or `transition`
/// calls observing a poisoned lock.
struct AdmissionInner {
    state: Mutex<AdmissionState>,
    budget: MemoryBudget,
    /// Test-only hook called inside the state-lock critical section after
    /// the entry id is committed.
    #[cfg(test)]
    admit_hook: Option<AdmissionHook>,
    /// Test-only hook called inside the state-lock critical section after
    /// ownership preparation and before the retry deadline is sampled.
    #[cfg(test)]
    before_retry_deadline_hook: Option<BeforeRetryDeadlineHook>,
    /// Test-only hook called before `transition` acquires the state lock.
    #[cfg(test)]
    transition_hook: Option<TransitionHook>,
}

#[cfg(test)]
type AdmissionHook = Box<dyn Fn(Option<EntryId>) + Send + Sync>;

#[cfg(test)]
type BeforeRetryDeadlineHook = Box<dyn Fn() + Send + Sync>;

#[cfg(test)]
type TransitionHook = Box<dyn Fn(&Mutex<AdmissionState>) + Send + Sync>;

struct AdmissionState {
    queue: QueueState,
    /// The next entry id to assign, unique only within this admission and its
    /// clones; `None` once the id space is exhausted. See [`EntryId`].
    next_entry_id: Option<EntryId>,
}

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
                #[cfg(test)]
                admit_hook: None,
                #[cfg(test)]
                before_retry_deadline_hook: None,
                #[cfg(test)]
                transition_hook: None,
            }),
        }
    }

    /// Creates an admission whose entry-id counter starts at `next_entry_id`.
    #[cfg(test)]
    pub(crate) fn with_next_entry_id(budget: MemoryBudget, next_entry_id: EntryId) -> Self {
        Self::with_id_counter(budget, Some(next_entry_id))
    }

    #[cfg(test)]
    fn with_hooks(
        budget: MemoryBudget,
        admit_hook: impl Fn(Option<EntryId>) + Send + Sync + 'static,
        transition_hook: impl Fn(&Mutex<AdmissionState>) + Send + Sync + 'static,
    ) -> Self {
        Self {
            inner: Arc::new(AdmissionInner {
                state: Mutex::new(AdmissionState {
                    queue: QueueState::Open,
                    next_entry_id: Some(0),
                }),
                budget,
                admit_hook: Some(Box::new(admit_hook)),
                before_retry_deadline_hook: None,
                transition_hook: Some(Box::new(transition_hook)),
            }),
        }
    }

    #[cfg(test)]
    fn with_before_retry_deadline_hook(
        budget: MemoryBudget,
        hook: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        Self {
            inner: Arc::new(AdmissionInner {
                state: Mutex::new(AdmissionState {
                    queue: QueueState::Open,
                    next_entry_id: Some(0),
                }),
                budget,
                admit_hook: None,
                before_retry_deadline_hook: Some(Box::new(hook)),
                transition_hook: None,
            }),
        }
    }

    /// Applies one queue lifecycle transition to the state shared by all
    /// clones.
    ///
    /// `Open -> Draining` rejects subsequent admissions; an admission that
    /// already holds the state lock completes before the transition can acquire
    /// it. The transition does not wait for records admitted earlier to be
    /// inserted or drained. `Draining -> Closed` only closes the admission
    /// gate; it does not prove the queue store is empty or drained.
    pub(crate) fn transition(&self, next: QueueState) -> Result<(), QueueStateError> {
        #[cfg(test)]
        if let Some(hook) = &self.inner.transition_hook {
            hook(&self.inner.state);
        }
        let mut state = self.inner.state.lock();
        let next = state.queue.transition(next)?;
        state.queue = next;
        Ok(())
    }

    /// Atomically validates the record, reserves its budget charges, allocates
    /// the entry id and accepts it if the admission gate is `Open`.
    ///
    /// The state lock is held from the gate check through structural
    /// validation, budget reservation, ownership preparation, retry deadline
    /// sampling and entry-id allocation. A concurrent transition to
    /// `Draining` therefore either completes before this call and rejects it
    /// with [`AdmissionError::Draining`], or waits until the accepted record
    /// has been committed.
    ///
    /// This method performs structural validation and resource accounting.
    ///
    /// The retry window starts at acceptance: the absolute
    /// [`tokio::time::Instant`] deadline is sampled from the record's relative
    /// retry budget after the reservation, completion entry and retained
    /// request ownership are prepared, immediately before the entry id is
    /// committed. Time spent waiting for the budget lock or preparing those
    /// owners therefore does not consume the retry budget. The deadline is
    /// stored on the returned [`AdmittedRecord`]; retries must compare against
    /// that stored instant rather than recomputing a relative budget. A
    /// checked-clock overflow rejects admission, rolls back the reservation and
    /// consumes no entry id. On success, the completion entry and its observer
    /// already exist when this method returns. The charges reserved by this
    /// call and their owners are documented on [`AdmittedRecord`].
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
        let record_bytes = record.record_bytes().ok_or(AdmissionError::Unmeasurable)?;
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

        let reservation = Reservation::new(&self.inner.budget, exclusive_bytes, record_bytes)
            .map_err(AdmissionError::Budget)?;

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

        #[cfg(test)]
        if let Some(hook) = &self.inner.before_retry_deadline_hook {
            hook();
        }

        // Ownership preparation is complete, so the retry window starts
        // immediately before the entry-id commit. On overflow, returning here
        // drops the prepared owners and leaves the entry id unconsumed.
        let retry_deadline = Instant::now()
            .checked_add(record.retry_budget())
            .ok_or(AdmissionError::RetryDeadlineOverflow)?;

        state.next_entry_id = entry_id.checked_add(1);

        #[cfg(test)]
        if let Some(hook) = &self.inner.admit_hook {
            hook(state.next_entry_id);
        }

        Ok(AdmittedRecord {
            record,
            record_charge,
            retained_request,
            entry_id,
            retry_deadline,
            owner: CompletionOwner { entry: Some(entry) },
            completion: Some(handle),
        })
    }
}

impl AdmittedRecord {
    /// Returns the admitted record.
    ///
    /// The record is present for as long as this value is reachable; release
    /// happens only on the consuming [`Self::settle`] or on drop.
    pub(crate) fn record(&self) -> &Record {
        &self.record
    }

    /// Returns the entry id assigned at admission.
    pub(crate) fn entry_id(&self) -> EntryId {
        self.entry_id
    }

    /// Returns the absolute retry deadline computed at admission.
    pub(crate) fn retry_deadline(&self) -> Instant {
        self.retry_deadline
    }

    /// Returns whether `at` is strictly before the stored retry deadline.
    ///
    /// A zero retry budget leaves no open interval: the deadline equals the
    /// admission instant, so this returns `false` at or after acceptance.
    pub(crate) fn is_before_retry_deadline_at(&self, at: Instant) -> bool {
        at < self.retry_deadline
    }

    /// Moves the completion handle out of this value; later calls return
    /// `None`.
    ///
    /// The handle shares the completion entry and does not take over
    /// settlement. Charge ownership and the drop fallback are documented on
    /// [`AdmittedRecord`].
    pub(crate) fn take_completion(&mut self) -> Option<CompletionHandle> {
        self.completion.take()
    }

    /// Returns a cloneable handle to the retained request and its charges.
    ///
    /// Test-only: lifecycle tests use it to hold the retained request and its
    /// charges independently of the admitted record's lifetime.
    #[cfg(test)]
    pub(crate) fn retained_request_for_test(&self) -> Arc<RetainedRequest> {
        Arc::clone(&self.retained_request)
    }

    /// Consumes this value and publishes `settlement` after releasing the
    /// record and this value's resource references.
    ///
    /// Those releases happen before the completion entry is taken and the
    /// explicit settlement is published. External retained-request clones and
    /// retained completion handles may hold their own resources independently.
    /// Publication does not depend on the drop fallback.
    ///
    /// Extract bounded metadata with [`Self::record`] before settlement.
    pub(crate) fn settle(mut self, settlement: FinalSettlement) {
        // Release before taking the entry. Moving the fields out one at a
        // time lets a panic here unwind the remaining fields in declaration
        // order before the owner publishes. The record's shared-guard clones
        // are separate from the request handle's, so dropping the record does
        // not release a charge that a retained handle can still reach.
        drop(self.record);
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

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::Duration;

    use super::*;
    use crate::write_queue::record::RecordCharge;
    use crate::write_queue::tests::{record, record_with};

    fn admission(max_bytes: u64, max_records: u64) -> (MemoryBudget, Admission) {
        let budget = MemoryBudget::new(max_bytes, max_records);
        let admission = Admission::new(budget.clone());
        (budget, admission)
    }

    /// Bytes one admission with the given estimates reserves.
    fn admitted_bytes_with_record(exclusive_bytes: u64, record_bytes: u64) -> u64 {
        exclusive_bytes
            + REQUEST_HANDLE_ALLOWANCE
            + record_bytes
            + RECORD_STATE_ALLOWANCE
            + COMPLETION_STATE_ALLOWANCE
    }

    /// Bytes one admission of a record with `exclusive_bytes` and zero record
    /// metadata estimate reserves.
    fn admitted_bytes(exclusive_bytes: u64) -> u64 {
        admitted_bytes_with_record(exclusive_bytes, 0)
    }

    fn assert_unaccounted(budget: &MemoryBudget) {
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn test_admission_assigns_entry_id_and_retry_deadline() {
        let (budget, admission) = admission(u64::MAX, 4);
        let before = Instant::now();

        let admitted = admission.admit(record(10)).unwrap();
        let after = Instant::now();

        // The deadline is the absolute admission instant plus the record's
        // relative retry budget, sampled after ownership preparation and
        // immediately before the entry id is committed.
        let deadline = admitted.retry_deadline();
        assert!(deadline >= before.checked_add(Duration::from_secs(60)).unwrap());
        assert!(deadline <= after.checked_add(Duration::from_secs(60)).unwrap());
        assert_eq!(admitted.retry_deadline(), deadline);
        assert!(admitted.is_before_retry_deadline_at(before));
        assert_eq!(admitted.entry_id(), 0);
        assert_eq!(budget.retained_bytes(), admitted_bytes(10));
        assert_eq!(budget.retained_records(), 1);

        drop(admitted);
        assert_unaccounted(&budget);
    }

    #[tokio::test(start_paused = true)]
    async fn test_retry_deadline_is_sampled_after_ownership_preparation() {
        const RETRY_BUDGET: Duration = Duration::from_secs(60);
        const PAUSE_ADVANCE: Duration = Duration::from_secs(10);

        let budget = MemoryBudget::new(u64::MAX, 4);
        let offered = record_with(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                record_bytes: 0,
                shared: Vec::new(),
            },
            |init| init.retry_budget = RETRY_BUDGET,
        );
        let (hook_entered_tx, mut hook_entered_rx) = tokio::sync::mpsc::unbounded_channel();
        let (release_admit_tx, release_admit_rx) = mpsc::channel();
        let hook_entered_tx = Mutex::new(hook_entered_tx);
        let release_admit_rx = Mutex::new(release_admit_rx);

        let admission = Admission::with_before_retry_deadline_hook(budget.clone(), move || {
            hook_entered_tx.lock().send(()).unwrap();
            release_admit_rx.lock().recv().unwrap();
        });
        let admitter = tokio::task::spawn_blocking(move || admission.admit(offered));
        hook_entered_rx.recv().await.unwrap();

        // The blocking admission is paused after ownership preparation but
        // before deadline sampling. Advancing paused time while it is paused
        // separates the sampling instant from the ownership-preparation path.
        tokio::time::advance(PAUSE_ADVANCE).await;
        let expected_start = Instant::now();
        release_admit_tx.send(()).unwrap();

        let admitted = admitter.await.unwrap().unwrap();
        assert_eq!(admitted.retry_deadline(), expected_start + RETRY_BUDGET);
        assert_eq!(admitted.entry_id(), 0);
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

        assert_eq!(first.entry_id(), 0);
        assert_eq!(second.entry_id(), 1);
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
        assert_eq!(admitted.entry_id(), 0);
        drop(admitted);
        assert_unaccounted(&budget);
    }

    #[test]
    fn test_admission_rejects_record_bytes_overflow_and_rolls_back() {
        let (budget, admission) = admission(u64::MAX, 4);
        let offered = record_with(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                record_bytes: u64::MAX,
                shared: Vec::new(),
            },
            |_| {},
        );

        assert_eq!(
            admission.admit(offered).err().unwrap(),
            AdmissionError::Budget(RejectReason::RecordTooLarge)
        );
        assert_unaccounted(&budget);

        let admitted = admission.admit(record(10)).unwrap();
        assert_eq!(admitted.entry_id(), 0);
        drop(admitted);
        assert_unaccounted(&budget);
    }

    #[test]
    fn test_admission_counts_record_metadata_bytes() {
        let exclusive_bytes = 10;
        let record_bytes = 300;
        let budget =
            MemoryBudget::new(admitted_bytes_with_record(exclusive_bytes, record_bytes), 4);
        let admission = Admission::new(budget.clone());
        let record = record_with(
            RecordCharge::Estimated {
                exclusive_bytes,
                record_bytes,
                shared: Vec::new(),
            },
            |_| {},
        );

        let admitted = admission.admit(record).unwrap();
        assert_eq!(
            budget.retained_bytes(),
            admitted_bytes_with_record(exclusive_bytes, record_bytes)
        );
        drop(admitted);
        assert_unaccounted(&budget);

        let too_small = MemoryBudget::new(
            admitted_bytes_with_record(exclusive_bytes, record_bytes) - 1,
            4,
        );
        let admission = Admission::new(too_small.clone());
        let record = record_with(
            RecordCharge::Estimated {
                exclusive_bytes,
                record_bytes,
                shared: Vec::new(),
            },
            |_| {},
        );
        assert_eq!(
            admission.admit(record).err().unwrap(),
            AdmissionError::Budget(RejectReason::RecordTooLarge)
        );
        assert_unaccounted(&too_small);
    }

    #[test]
    fn test_admission_rejects_retry_deadline_overflow_and_rolls_back() {
        let (budget, admission) = admission(u64::MAX, 4);
        let offered = record_with(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                record_bytes: 20,
                shared: Vec::new(),
            },
            |init| init.retry_budget = Duration::MAX,
        );

        assert_eq!(
            admission.admit(offered).err().unwrap(),
            AdmissionError::RetryDeadlineOverflow
        );
        assert_unaccounted(&budget);

        // The failed admission consumed neither budget nor an entry id.
        let admitted = admission.admit(record(10)).unwrap();
        assert_eq!(admitted.entry_id(), 0);
        drop(admitted);
        assert_unaccounted(&budget);
    }

    #[test]
    fn test_admission_rejects_table_identity_mismatch_without_charging() {
        let (budget, admission) = admission(u64::MAX, 4);
        let record = record_with(
            RecordCharge::Estimated {
                exclusive_bytes: 10,
                record_bytes: 0,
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
                record_bytes: 0,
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
        assert_eq!(last.entry_id(), EntryId::MAX);
        assert_eq!(budget.retained_records(), 1);

        // The successor of the last id does not exist, so this admission can
        // never assign another id; the call is rejected without reserving
        // anything.
        assert_eq!(
            admission.admit(record(10)).err().unwrap(),
            AdmissionError::EntryIdExhausted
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
        assert_eq!(first.entry_id(), 0);
        assert_eq!(second.entry_id(), 0);
    }

    #[test]
    fn test_admit_is_serialized_with_transition_to_draining() {
        let budget = MemoryBudget::new(u64::MAX, 10);
        let (admit_paused_next_entry_id_tx, admit_paused_next_entry_id_rx) = mpsc::channel();
        let (release_admit_tx, release_admit_rx) = mpsc::channel();
        let (transition_probe_tx, transition_probe_rx) = mpsc::channel();
        let release_admit_rx = Mutex::new(release_admit_rx);
        let transition_probe_tx = Mutex::new(transition_probe_tx);

        let admission = Admission::with_hooks(
            budget.clone(),
            move |paused_next_entry_id: Option<EntryId>| {
                admit_paused_next_entry_id_tx
                    .send(paused_next_entry_id)
                    .unwrap();
                release_admit_rx.lock().recv().unwrap();
            },
            move |state: &Mutex<AdmissionState>| {
                let lock_was_held = state.try_lock().is_none();
                transition_probe_tx.lock().send(lock_was_held).unwrap();
            },
        );

        let admitter = {
            let admission = admission.clone();
            thread::spawn(move || admission.admit(record(10)))
        };
        // The admission hook runs inside the state-lock critical section,
        // after validation, reservation, ownership transfer and the entry-id
        // commit. It reports the committed `next_entry_id` while admission is
        // paused, then blocks until the main thread releases it.
        let paused_next_entry_id = admit_paused_next_entry_id_rx.recv().unwrap();
        let paused_bytes = budget.retained_bytes();
        let paused_records = budget.retained_records();

        let transitioner = {
            let admission = admission.clone();
            thread::spawn(move || admission.transition(QueueState::Draining))
        };
        // The probe runs before `transition` acquires the state lock. In the
        // serialized implementation it observes the admission's lock held.
        let lock_was_held = transition_probe_rx.recv().unwrap();
        // Release admission and reap both threads before asserting, so a
        // failed assertion cannot leave a thread blocked on the hook.
        release_admit_tx.send(()).unwrap();
        let admit_result = admitter.join().unwrap();
        let transition_result = transitioner.join().unwrap();

        // The hook observed the committed `next_entry_id` while admission
        // still held the state lock; transition could not acquire that lock
        // while admission was paused.
        assert_eq!(paused_next_entry_id, Some(1));
        assert!(
            lock_was_held,
            "transition could acquire the admission state lock while admit was paused"
        );
        assert_eq!(paused_bytes, admitted_bytes(10));
        assert_eq!(paused_records, 1);
        assert!(transition_result.is_ok());
        assert_eq!(admission.inner.state.lock().queue, QueueState::Draining);

        let admitted = admit_result.unwrap();
        assert_eq!(admitted.entry_id(), 0);
        assert_eq!(admission.inner.state.lock().next_entry_id, Some(1));
        assert_eq!(budget.retained_bytes(), admitted_bytes(10));
        assert_eq!(budget.retained_records(), 1);

        // The transition committed after admission, so another admission is
        // rejected without consuming an id, budget or record slot.
        assert_eq!(
            admission.admit(record(10)).err().unwrap(),
            AdmissionError::Draining
        );
        assert_eq!(admission.inner.state.lock().next_entry_id, Some(1));
        assert_eq!(budget.retained_bytes(), admitted_bytes(10));
        assert_eq!(budget.retained_records(), 1);

        drop(admitted);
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
                    admission.admit(record(10))
                })
            })
            .collect();
        let mut admitted = Vec::new();
        let mut rejected = 0;
        for result in threads.into_iter().map(|thread| thread.join().unwrap()) {
            match result {
                Ok(record) => admitted.push(record),
                Err(AdmissionError::Budget(
                    RejectReason::FullBytes | RejectReason::FullRecords,
                )) => rejected += 1,
                Err(error) => panic!("unexpected admission rejection: {error:?}"),
            }
        }

        // Exactly two records fit the byte and slot budget, and the remaining
        // candidates were rejected for capacity rather than another error.
        assert_eq!(admitted.len(), 2);
        assert_eq!(rejected, 6);
        assert_eq!(budget.retained_bytes(), per_record * 2);
        assert_eq!(budget.retained_records(), 2);

        let mut ids: Vec<_> = admitted
            .iter()
            .map(|admitted| admitted.entry_id())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![0, 1]);

        // Releasing the winners restores the full budget.
        admitted.clear();
        assert_unaccounted(&budget);
    }
}
