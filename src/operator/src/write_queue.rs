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

//! Foundation of the process-local write retry queue.
//!
//! The queue is built in layers, each depending only on the layers below it:
//!
//! - `ledger` tracks the retained-memory budget and hands out charge guards.
//! - `state` models the one-way queue lifecycle transitions.
//! - `settlement` defines the terminal replay settlement and the evidence used
//!   to derive it.
//! - `record` holds the retry record, its retained request handle and the
//!   planning metadata replay needs.
//! - `completion` publishes a record's terminal settlement once and lets
//!   observers wait for it.
//! - `admission` accepts a record, reserves its budget charges and returns the
//!   admitted record with its completion observer.
//!
//! The dependency direction is one-way: `record` depends on `ledger` and on
//! the shared `write_request` row attribution, while record-specific request
//! and Arrow IPC header validation stays in `record`; `completion` depends on
//! `ledger` and `settlement`; `admission` depends on `record`, `completion`,
//! `ledger`, `state` and `settlement`. `write_queue` does not depend on
//! `write_dispatcher`; request facts shared by the queue and the dispatcher
//! live in `write_request`. The lower layers never depend on the layers above
//! them. This foundation provides no queue store, replay runtime, worker,
//! transport submission or frontend integration, and the queue is not
//! operational yet.
//!
//! # Completion
//!
//! The completion entry publishes a record's terminal settlement exactly once
//! and makes it observable to every waiter. A completion handle only observes
//! settlement: waiting never settles, cancels or changes the record, and a
//! deadline that expires before publication reports a timeout without altering
//! the entry.
//!
//! A settlement published strictly before a waiter's completion deadline is
//! observed as [`CompletionWait::Settled`](completion::CompletionWait::Settled).
//! A settlement published at or after that deadline, or a deadline that
//! expires with no settlement, yields
//! [`CompletionWait::Timeout`](completion::CompletionWait::Timeout). The
//! deadline classifies settlement publication time and is independent of the
//! record's retry deadline.
//!
//! The completion entry owns the completion charge and the record-slot charge
//! passed when it is created, and releases them when its last owner is
//! dropped. A retained [`CompletionHandle`](completion::CompletionHandle) keeps
//! both accounted after the record itself is settled.
//!
//! # Admission
//!
//! Admission acceptance reserves the budget charges, assigns the entry id and
//! creates the completion entry. It is the admission linearization point, not
//! insertion into a queue store, not FIFO ordering and not replay
//! authorization; a later store owner must insert the admitted record before it
//! is replay-eligible.
//!
//! The charges reserved by one acceptance have separate owners and separate
//! lifetimes: the request charge belongs to the retained-request handle, the
//! admitted record's own charge belongs to the admitted value, and the
//! completion charge and record slot belong to the completion entry. The entry
//! keeps its two charges accounted until its last owner is dropped, so a
//! completion handle still holds completion accounting after the record is
//! settled. Shared charges move with the request handle and are never released
//! by record settlement.
//!
//! Dropping an admitted record without an explicit settlement publishes
//! [`FinalSettlement::ReplayNotSent`](settlement::FinalSettlement::ReplayNotSent).
//! That fallback is valid only for this
//! pre-replay core, which starts no replay and tracks no authorization or
//! invocation state; a future replay integration must keep the settlement
//! owner alive across the whole lifecycle and settle
//! [`FinalSettlement::IssueUnknown`](settlement::FinalSettlement::IssueUnknown)
//! from evidence once an invocation may have entered the transport boundary.
//!
//! # Memory accounting
//!
//! The budget tracks caller-supplied estimates of retained memory;
//! it does not measure process RSS. Callers compute the byte amounts and pass
//! them to [`MemoryBudget`](ledger::MemoryBudget); the budget adds no hidden
//! overhead and does not inspect what an amount covers. This keeps ownership
//! knowledge in the layer that owns the allocation.
//!
//! The configured limit applies only to caller-supplied estimates. An omitted
//! or underestimated retained allocation is not detected by the ledger and
//! can cause actual retained memory to exceed the configured limit.
//!
//! Allocator metadata, usable-size and size-class rounding, container spare
//! capacity, and timer-heap entries, channel buffers and per-task allocations
//! added by a later scheduler or worker are outside the estimate: components
//! that add those costs account for their own memory when they are added, and
//! the budget reserves no placeholder for storage that does not exist yet.
//! Callers must size retained buffers by capacity and estimate conservatively,
//! because admission cannot verify them.
//!
//! An allocation shared by several owners is charged once through one guard
//! that all owners share. The charge is not rebilled when the guard is cloned,
//! and it is released when the last owner drops the guard. Every owner able to
//! reach the shared allocation must hold a clone for as long as it can reach
//! it; an owner outside the queue is invisible to admission and must retain
//! its own clone. An allocation reachable from several records but charged as
//! if exclusive is over-accounted, whereas an allocation reachable through a
//! clone without a matching guard is under-reported.
//!
//! # Settlement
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
//! [`FinalSettlement`](settlement::FinalSettlement) has one variant per
//! terminal result, listed in precedence order:
//!
//! - `Applied`: a replay attempt was confirmed applied by the server. This is
//!   evidence that the write was applied, not proof of exactly-once.
//! - `IssueUnknown`: at least one replay attempt may have reached the server
//!   without a resolved outcome, so whether the write was applied is unknown.
//!   This does not mean the write definitely failed.
//! - `StaleTarget`: replay was refused because the retained planning state no
//!   longer matches the current write target. It records why replay stopped,
//!   not what an earlier attempt wrote.
//! - `ObservedFailure`: a replay attempt was observed to fail and no replay
//!   attempt has an unresolved outcome. It records the failure the queue saw,
//!   not proof that an earlier attempt left no side effects.
//! - `ReplayNotSent`: no replay was submitted and no submission uncertainty
//!   remains unresolved.
//!
//! The completion layer is responsible for publishing exactly one settlement
//! per record and making that settlement observable to every waiter. When
//! several facts hold at once, the earliest variant in this order is the
//! settlement.
//!
//! [`SettlementEvidence`](settlement::SettlementEvidence) stores the
//! terminal-result evidence used by this precedence in four typed fields;
//! [`FinalSettlement::from_evidence`](settlement::FinalSettlement::from_evidence)
//! returns the settlement of the first set field. Authorization and
//! invocation-start remain caller-side execution facts, not evidence fields:
//! the caller uses them to decide which terminal evidence is valid to record.
//! There is deliberately no default evidence value: a caller must construct
//! the fields it actually means, and an evidence value with every fact unset
//! asserts `ReplayNotSent`. This foundation neither executes nor submits a
//! replay, so `ReplayNotSent` is the only settlement the queue derives on
//! its own; the other variants are published by an explicit owner settlement.
//!
//! Authorization does not mean the request was submitted. `ReplayNotSent` is
//! valid when the queue can prove that no replay was submitted and that no
//! submission uncertainty remains unresolved; an authorized attempt that was
//! reliably cancelled before its transport invocation started still qualifies.
//! Once the invocation may have entered the may-submit phase and no definite
//! result exists, the settlement is `IssueUnknown`: the absence of a confirmed
//! submission result does not prove that nothing was sent. If a worker panics,
//! is cancelled, or exits after authorization and the coordinator cannot prove
//! whether the invocation started, it must record `issue_unknown` instead of
//! leaving the evidence unset. `ReplayNotSent` also describes only the replay
//! stage: it does not mean the original first-round attempt was unsubmitted or
//! not applied, and the record's first-round outcome never determines the
//! settlement.
//!
//! The settlement owner's drop fallback and its limitations are documented on
//! [`AdmittedRecord`](admission::AdmittedRecord).

mod admission;
mod completion;
mod ledger;
mod record;
mod settlement;
mod state;

#[cfg(test)]
pub(crate) mod tests;
