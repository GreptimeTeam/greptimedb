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
//! Settlement separates four facts about the replay stage:
//!
//! - **Authorization**: the queue or coordinator allowed a worker to attempt
//!   one replay.
//! - **Invocation started**: the worker entered the transport call boundary.
//! - **Submission uncertainty**: whether the request may have reached the
//!   server.
//! - **Outcome**: the server confirmed the request as applied, the replay
//!   failed observably, or the result is unresolved.
//!
//! Authorization does not mean the request was submitted.
//! [`FinalSettlement::ReplayNotSent`] is valid when the queue can prove that
//! no replay was submitted and that no submission uncertainty remains
//! unresolved; an authorized attempt that was reliably cancelled before its
//! transport invocation started still qualifies. Once the invocation may have
//! entered the may-submit phase and no definite result exists, the settlement
//! is [`FinalSettlement::IssueUnknown`]: the absence of a confirmed submission
//! result does not prove that nothing was sent. If a worker panics, is
//! cancelled, or exits after authorization and the coordinator cannot prove
//! whether the invocation started, it must retain unresolved evidence instead
//! of defaulting to [`FinalSettlement::ReplayNotSent`].
//!
//! This core implements neither replay authorization nor a replay coordinator,
//! and tracks no invocation phase. It never starts a replay itself, but it
//! exposes retained-request access ([`AdmittedRecord::retained_request`] and
//! [`RetainedRequest::request`]), so an external caller can start a transport
//! before the record is dropped. Dropping an admitted record therefore
//! publishes [`FinalSettlement::ReplayNotSent`] unconditionally as a caller
//! contract, not as a type-system guarantee: the fallback means the queue
//! observed no replay submission. This core starts no replay from a retained
//! request, and callers must not start one. [`AdmittedRecord`] is the
//! settlement owner; `settle` publishes the
//! terminal result and consumes it, which is not ownership acquisition. A
//! future replay path must keep that owner alive across the whole lifecycle and
//! design an independent invocation/evidence guard so panic, cancellation or
//! worker exit cannot publish [`FinalSettlement::ReplayNotSent`] when it cannot
//! prove that no invocation started. That is a temporary boundary of the
//! current core, not behavior a future replay runtime may reuse. The record's
//! first-round disposition is separate evidence and never determines the
//! settlement. Byte accounting is a conservative estimate; see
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
