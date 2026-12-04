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
//! A poisoned mutex means a previous holder panicked while mutating the guarded
//! state. Ordinary queue paths fail closed instead of reading or mutating that
//! possibly inconsistent state. Only the [`ChargeGuard`] drop path performs a
//! best-effort recovery so release cleanup cannot panic during unwinding.

mod admission;
mod completion;
mod ledger;
mod record;
mod settlement;
mod state;
#[cfg(test)]
mod tests;

use std::sync::{LockResult, Mutex, MutexGuard};

pub use admission::{Admission, AdmittedRecord};
pub use completion::{CompletionError, CompletionHandle, CompletionWait};
pub use ledger::{ChargeGuard, MemoryLedger, RejectReason};
pub use record::{
    ColumnCompatibility, CompatibilitySidecar, EntryId, FirstRoundDisposition, FlowDecision,
    Record, RecordCharge, RecordInit, RecordInitError, ReplayPolicy, SharedCharge,
};
pub use settlement::{FinalSettlement, SettlementEvidence, final_settlement};
pub use state::{QueueState, QueueStateError, RecordState, RecordStateError};

/// Locks a queue mutex without recovering from poison.
///
/// A poisoned lock reports the panic through the returned error. Normal
/// admission, ledger, transition and completion paths must fail closed and
/// leave the poison marker in place; only release cleanup in [`ChargeGuard`]
/// may recover a guard best-effort.
fn lock<T>(mutex: &Mutex<T>) -> LockResult<MutexGuard<'_, T>> {
    mutex.lock()
}
