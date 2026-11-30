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

//! Core of the process-local retry queue for failed region write requests.
//!
//! An admitted record retains its original region request and the planning-time
//! state needed to replay it. [`Admission::publish`] charges the retained
//! footprint against a [`MemoryLedger`] before the record becomes eligible for
//! replay, and each charge is released when its last holder drops it.
//!
//! Mutex poison recovery is an availability policy, not a state-repair
//! mechanism: it keeps a lock usable after a panic but does not reconcile state
//! left inconsistent by that panic.

mod admission;
mod completion;
mod ledger;
mod record;
mod settlement;
mod state;
#[cfg(test)]
mod tests;

use std::sync::{Mutex, MutexGuard, PoisonError};

pub use admission::{Admission, AdmittedRecord};
pub use completion::{CompletionError, CompletionHandle, CompletionWait};
pub use ledger::{ChargeGuard, MemoryLedger, RejectReason};
pub use record::{
    ColumnCompatibility, CompatibilitySidecar, EntryId, FirstRoundDisposition, FlowDecision,
    Record, RecordCharge, RecordInit, RecordInitError, ReplayPolicy, SharedCharge,
};
pub use settlement::{FinalSettlement, SettlementEvidence, final_settlement};
pub use state::{QueueState, QueueStateError, RecordState, RecordStateError};

/// Locks a queue mutex, recovering from poison.
///
/// Recovery is an availability policy, not a state-repair mechanism: a
/// recovered guard may expose state left inconsistent by the panic. In
/// particular, recovering a ledger lock does not reconcile its counters.
///
/// The guarded values are lifecycle states and counters; a panic in one lock
/// holder must not make the queue permanently unusable for every later caller.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
