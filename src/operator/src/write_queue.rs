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
//! state needed to replay it. [`Admission::admit`] charges the retained
//! footprint against a [`MemoryLedger`] and reserves the resources needed to
//! observe the outcome. The charges follow three ownership domains: record
//! state, the request handle, and the completion entry. Each is released with
//! its last owner; the owning types document the exact lifetimes.
//!
//! Admission acceptance is distinct from queue-store insertion. Acceptance
//! reserves resources and returns an [`AdmittedRecord`]; a record becomes part
//! of the queue and replay-eligible only when the component that owns the
//! queue store inserts it under the contract documented on [`Admission`].
//!
//! Dropping an admitted record publishes [`FinalSettlement::ReplayNotSent`],
//! which describes the replay stage only; the record's first-round disposition
//! is separate evidence. Byte accounting is a conservative estimate; see
//! [`RecordCharge`].

mod admission;
mod completion;
mod ledger;
mod record;
mod settlement;
mod state;
#[cfg(test)]
pub(crate) mod tests;

pub use admission::{Admission, AdmittedRecord};
pub use completion::{CompletionHandle, CompletionWait};
pub use ledger::{ChargeGuard, MemoryLedger, RejectReason};
pub use record::{
    ColumnCompatibility, CompatibilitySidecar, EntryId, FirstRoundDisposition, FlowDecision,
    Record, RecordCharge, RecordInit, RecordInitError, ReplayPolicy, RetainedRequest, SharedCharge,
};
pub use settlement::{FinalSettlement, SettlementEvidence, final_settlement};
pub use state::{QueueState, QueueStateError};
