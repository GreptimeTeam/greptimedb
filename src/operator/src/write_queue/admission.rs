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

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::write_queue::completion::{CompletionEntry, CompletionError, CompletionHandle};
use crate::write_queue::ledger::{AdmissionCharges, ChargeGuard, MemoryLedger, RejectReason};
use crate::write_queue::lock;
use crate::write_queue::record::Record;
use crate::write_queue::settlement::FinalSettlement;
use crate::write_queue::state::{QueueState, QueueStateError, RecordState};

/// The admission boundary for the process-local write queue.
///
/// [`Self::publish`] is the only path that admits a [`Record`] and makes it
/// eligible for replay. Clones share one queue state, ledger and entry-id
/// counter.
#[derive(Clone)]
pub struct Admission {
    inner: Arc<AdmissionInner>,
}

/// A published record plus the charges and observer owned by its caller.
///
/// Dropping this value releases its payload charge, but it does not settle the
/// completion entry. The completion and record-slot charges stay accounted
/// until the completion entry and the record slot have no remaining owner or
/// observer; a handle moved out with [`Self::take_completion`] holds one
/// reference to each. Waiters observe `Timeout` once their deadline passes
/// without a settlement. The queue owner must call [`Self::settle`]; without a
/// replay outcome, the settlement is [`FinalSettlement::IssueUnknown`].
pub struct AdmittedRecord {
    record: Record,
    entry: Arc<CompletionEntry>,
    record_slot: Arc<ChargeGuard>,
    payload: ChargeGuard,
    completion: Option<CompletionHandle>,
}

struct AdmissionInner {
    state: Mutex<QueueState>,
    ledger: MemoryLedger,
    /// Unique only within this admission and its clones; see
    /// [`EntryId`](crate::write_queue::record::EntryId).
    next_entry_id: AtomicU64,
}

impl Admission {
    /// Creates an open admission boundary over the given ledger.
    pub fn new(ledger: MemoryLedger) -> Self {
        Self {
            inner: Arc::new(AdmissionInner {
                state: Mutex::new(QueueState::Open),
                ledger,
                next_entry_id: AtomicU64::new(0),
            }),
        }
    }

    /// Applies one queue lifecycle transition to the state shared by all clones.
    pub fn transition(&self, next: QueueState) -> Result<(), QueueStateError> {
        let mut state = lock(&self.inner.state);
        let next = state.transition(next)?;
        *state = next;
        Ok(())
    }

    /// Atomically charges the ledger, allocates the entry id and admits the
    /// record in the `Runnable` state. Publication only makes the record
    /// eligible for replay; it does not start replay execution.
    ///
    /// A record whose region id and planning-time sidecar disagree on the
    /// owning table is rejected before any charge is taken, and every
    /// rejection path returns before the ledger is charged.
    pub fn publish(&self, mut record: Record) -> Result<AdmittedRecord, RejectReason> {
        // Held across the ledger charge: publication must not race a concurrent
        // close, and the ledger lock is the only nested lock.
        let state = lock(&self.inner.state);
        match *state {
            QueueState::Open => {}
            QueueState::Draining => return Err(RejectReason::Unavailable),
            QueueState::Closed => return Err(RejectReason::Closed),
        }
        if record.state() != RecordState::Admitted {
            return Err(RejectReason::Unavailable);
        }
        if record.region_id.table_id() != record.sidecar.table.table_id {
            return Err(RejectReason::Unavailable);
        }
        record.start_admission_window(Instant::now());

        let exclusive_bytes = record.exclusive_bytes().ok_or(RejectReason::Unmeasurable)?;
        // Shared guards are charged on their original ledger. Admitting one
        // from another ledger would under-count this queue's byte bound.
        if !record
            .shared_charges()
            .iter()
            .all(|charge| self.inner.ledger.owns(charge))
        {
            return Err(RejectReason::Unavailable);
        }
        let charges = self.inner.ledger.reserve_admission(exclusive_bytes)?;
        let entry_id = self.inner.next_entry_id.fetch_add(1, Ordering::Relaxed);

        record.assign_entry_id(entry_id);
        if record.transition(RecordState::Runnable).is_err() {
            return Err(RejectReason::Unavailable);
        }

        let AdmissionCharges {
            payload,
            completion,
            record_slot,
        } = charges;
        let entry = Arc::new(CompletionEntry::new(completion));
        let record_slot = Arc::new(record_slot);
        let handle = CompletionHandle::new(Arc::clone(&entry), Arc::clone(&record_slot));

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
    /// The returned handle holds one reference to the completion entry and to
    /// the record slot, so both stay charged until this value and the handle
    /// have been released.
    pub fn take_completion(&mut self) -> Option<CompletionHandle> {
        self.completion.take()
    }

    /// Settles once, notifies waiters, releases the charges still held by this
    /// value, and drops the record (including its retained request and sidecar).
    /// This releases the payload charge and this value's references to the
    /// completion entry and record slot. If [`Self::take_completion`] moved the
    /// handle out, the handle keeps its references, so the completion charge
    /// stays with the entry and the record slot stays charged until that handle
    /// is dropped or detached. If the handle is still attached, this value holds
    /// the only remaining references and both charges are released here.
    ///
    /// Extract bounded metadata with [`Self::record`] before calling this method.
    /// The `Result` is defensive under the current publication contract: the
    /// record is `Runnable` and this consuming method is its only settler. Any
    /// path that mutates a published record must preserve a single terminal
    /// completion outcome.
    pub fn settle(self, settlement: FinalSettlement) -> Result<(), CompletionError> {
        let mut this = self;
        this.record.transition(RecordState::Settled)?;
        this.entry.settle(settlement)?;
        let _ = this.record.take_charge();

        let AdmittedRecord {
            record,
            entry: _,
            record_slot,
            payload,
            completion,
        } = this;
        drop(record);
        drop(payload);
        drop(record_slot);
        drop(completion);

        Ok(())
    }
}
