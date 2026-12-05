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
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::write_queue::completion::{CompletionEntry, CompletionError, CompletionHandle};
use crate::write_queue::ledger::{
    AdmissionCharges, ChargeGuard, MemoryLedger, PER_RECORD_OVERHEAD, RejectReason,
};
use crate::write_queue::record::{EntryId, Record};
use crate::write_queue::settlement::FinalSettlement;
use crate::write_queue::state::{QueueState, QueueStateError, RecordState};

/// The admission boundary for the process-local write queue.
///
/// [`Self::publish`] is the only path that admits a [`Record`] and makes it
/// eligible for replay. Clones share one queue state, ledger and entry-id
/// counter. Independently constructed admissions have separate entry-id
/// counters even when they share one ledger.
#[derive(Clone)]
pub struct Admission {
    inner: Arc<AdmissionInner>,
}

/// A published record plus the charges and observer owned by its caller.
///
/// Dropping this value releases its payload charge, but it does not settle the
/// completion entry. If the completion handle was taken, it keeps the
/// completion entry and the record slot alive, so both charges stay accounted
/// until this value and that handle are released; otherwise dropping this value
/// releases both charges.
///
/// Settlement is the queue owner's responsibility through this value and is
/// not transferred with the handle. If the handle was taken, dropping this
/// value without calling [`Self::settle`] leaves the entry unsettled, and every
/// waiter observes `Timeout` once its deadline passes. Without a replay
/// outcome, the owner settles with [`FinalSettlement::IssueUnknown`].
#[must_use = "an admitted record must be settled or explicitly transferred to its owner"]
pub struct AdmittedRecord {
    record: Record,
    entry: Arc<CompletionEntry>,
    record_slot: Arc<ChargeGuard>,
    payload: ChargeGuard,
    completion: Option<CompletionHandle>,
}

// `PER_RECORD_OVERHEAD` must cover the inline layout of the value returned by
// publication; adding a field here without updating the charge must fail at
// compile time.
const _: () = assert!(size_of::<AdmittedRecord>() as u64 <= PER_RECORD_OVERHEAD);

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
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| QueueStateError::Poisoned)?;
        let next = state.queue.transition(next)?;
        state.queue = next;
        Ok(())
    }

    /// Atomically charges the ledger, allocates the entry id and admits the
    /// record in the `Runnable` state. Publication only makes the record
    /// eligible for replay; it does not start replay execution.
    ///
    /// This method performs structural validation, resource accounting and
    /// lifecycle publication only. It does not decide whether a request is
    /// eligible for the production retry queue under RFC V1: Delete, BulkInsert
    /// and tracked/confirmed writes remain outside that scope even when their
    /// structure is accepted here. The whole-call eligibility preflight is
    /// owned by Task 2 and must run before the first write RPC; only calls that
    /// pass it may reach this boundary.
    ///
    /// The transition to `Runnable` is the publication linearization point.
    /// The retry window starts immediately before it, and the completion
    /// entry and its observer already exist when the record becomes
    /// `Runnable`.
    ///
    /// A record whose region id and planning-time sidecar disagree on the
    /// owning table is rejected before any charge is taken, and every
    /// rejection path leaves the ledger unchanged. A poisoned admission state
    /// or ledger fails closed instead of reading or mutating possibly
    /// inconsistent state.
    pub fn publish(&self, mut record: Record) -> Result<AdmittedRecord, RejectReason> {
        // Held across the ledger charge: publication must not race a concurrent
        // close, and the ledger lock is the only nested lock.
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| RejectReason::Poisoned)?;
        match state.queue {
            QueueState::Open => {}
            QueueState::Draining => return Err(RejectReason::Unavailable),
            QueueState::Closed => return Err(RejectReason::Closed),
        }
        if record.state() != RecordState::Admitted {
            return Err(RejectReason::InvalidRecord);
        }
        if record.region_id.table_id() != record.sidecar.table.table_id {
            return Err(RejectReason::InvalidRecord);
        }
        // The retained request is the replay input. Its own target must match
        // the record so replay cannot send it to a different region.
        if record.request_region_id() != Some(record.region_id) {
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

        // Prepare the completion state and its observer before the record
        // becomes `Runnable`, so publication never exposes a record whose
        // completion entry is missing.
        let AdmissionCharges {
            payload,
            completion,
            record_slot,
        } = charges;
        let entry = Arc::new(CompletionEntry::new(completion));
        let record_slot = Arc::new(record_slot);
        let handle = CompletionHandle::new(Arc::clone(&entry), Arc::clone(&record_slot));

        record.assign_entry_id(entry_id);
        // This transition is the publication linearization point: the retry
        // window starts immediately before it, and the completion entry and
        // handle above already exist.
        record
            .transition(RecordState::Runnable)
            .expect("admitted record must become runnable");
        // `u64::MAX` is assignable; its successor is the exhausted state. The
        // counter is committed only after every fallible step has succeeded.
        state.next_entry_id = entry_id.checked_add(1);

        Ok(AdmittedRecord {
            record,
            entry,
            record_slot,
            payload,
            completion: Some(handle),
        })
    }
}

impl AdmittedRecord {
    /// Returns the published record.
    pub fn record(&self) -> &Record {
        &self.record
    }

    /// Moves the completion handle out of this value; later calls return `None`.
    ///
    /// The returned handle shares the completion entry and the record slot, so
    /// both charges stay accounted until this value and the handle are released.
    /// It does not take over settlement: only [`Self::settle`] records the
    /// outcome, and dropping this value without calling it leaves the entry
    /// unsettled for every waiter.
    pub fn take_completion(&mut self) -> Option<CompletionHandle> {
        self.completion.take()
    }

    /// Settles once, notifies waiters, releases the payload charge, and drops the
    /// record (including its retained request and sidecar). If
    /// [`Self::take_completion`] moved the handle out, the handle keeps the
    /// remaining references, so both charges stay accounted until it is
    /// dropped; otherwise both charges are released here.
    ///
    /// Extract bounded metadata with [`Self::record`] before calling this method.
    /// The `Result` is defensive under the current publication contract: the
    /// record is `Runnable` and this consuming method is its only settler. Any
    /// path that mutates a published record must preserve a single terminal
    /// completion outcome.
    pub fn settle(self, settlement: FinalSettlement) -> Result<(), CompletionError> {
        let mut this = self;
        // The record was checked as `Runnable` at publication and this
        // consuming method is its only later state change.
        this.record
            .transition(RecordState::Settled)
            .expect("published record must be runnable before settlement");
        this.entry.settle(settlement)?;
        let charge = this.record.take_charge();

        let AdmittedRecord {
            record,
            entry: _,
            record_slot,
            payload,
            completion,
        } = this;
        // Shared charges may cover memory still referenced by the record's
        // request or sidecar, so they are released after the record is
        // dropped.
        drop(record);
        drop(charge);
        drop(payload);
        drop(record_slot);
        drop(completion);

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use api::v1::region::RegionRequest;
    use common_error::ext::RetryHint;
    use common_meta::peer::Peer;
    use store_api::codec::PrimaryKeyEncoding;
    use store_api::storage::RegionId;
    use table::metadata::TableIdent;

    use super::*;
    use crate::write_queue::record::{
        CompatibilitySidecar, FirstRoundDisposition, FlowDecision, RecordCharge, RecordInit,
        ReplayPolicy,
    };

    fn record() -> Record {
        let region_id = RegionId::new(1024, 1);
        Record::new(RecordInit {
            region_id,
            first_peer: Peer {
                id: 1,
                addr: "127.0.0.1:4001".to_string(),
            },
            first_round_ordinal: 0,
            peer_batch_slot: 0,
            disposition: FirstRoundDisposition::FirstRoundNotSubmitted,
            retry_hint: RetryHint::Retryable,
            attribution: Default::default(),
            request: Arc::new(RegionRequest::default()),
            sidecar: CompatibilitySidecar {
                table: TableIdent {
                    table_id: 1024,
                    version: 0,
                },
                route_version: 0,
                partition_expr_version: 0,
                columns: BTreeMap::new(),
            },
            planned_policy: ReplayPolicy {
                engine: "mito".to_string(),
                append_mode: false,
                instant_ttl: false,
                primary_key_encoding: PrimaryKeyEncoding::Dense,
                flow_decision: FlowDecision::NonFlow,
            },
            retry_budget: Duration::from_secs(60),
            charge: RecordCharge::Unmeasurable,
        })
        .unwrap()
    }

    #[test]
    fn test_poisoned_admission_fails_closed_without_mutating_state() {
        let ledger = MemoryLedger::new(u64::MAX, 10);
        let admission = Admission::new(ledger.clone());

        let poisoner = admission.clone();
        let poison = std::thread::spawn(move || {
            let _state = poisoner.inner.state.lock().unwrap();
            panic!("poison admission state");
        });
        assert!(poison.join().is_err());
        assert!(admission.inner.state.is_poisoned());

        assert!(matches!(
            admission.publish(record()),
            Err(RejectReason::Poisoned)
        ));
        assert_eq!(
            admission.transition(QueueState::Draining),
            Err(QueueStateError::Poisoned)
        );
        assert_eq!(ledger.retained_bytes(), 0);
        assert_eq!(ledger.retained_records(), 0);

        let state = admission
            .inner
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        // Inspect the guarded value without clearing the poison marker.
        assert_eq!(state.queue, QueueState::Open);
        assert_eq!(state.next_entry_id, Some(0));
        drop(state);
        assert!(admission.inner.state.is_poisoned());
    }
}
