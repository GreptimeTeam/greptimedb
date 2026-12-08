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
//! This module contains only the layers that do not depend on record,
//! completion or admission ownership:
//!
//! - `ledger` tracks the retained-memory budget and hands out charge guards.
//! - `state` models the one-way queue lifecycle transitions.
//! - `settlement` defines the terminal replay settlement and the evidence used
//!   to derive it.
//!
//! The dependency direction is one-way: the record, completion and admission
//! layers depend on these primitives; the primitives never depend on them.
//! This foundation provides no queue store, replay runtime, worker, transport
//! submission or frontend integration, and the queue is not operational yet.
//!
//! # Memory accounting
//!
//! The budget is a conservative estimate of retained memory, not a measurement
//! of process RSS. Callers compute the byte amounts and pass them to
//! [`MemoryBudget`](ledger::MemoryBudget); the budget adds no hidden overhead
//! and does not inspect what an amount covers. This keeps ownership knowledge
//! in the layer that owns the allocation.
//!
//! The following costs are outside the budget's estimate:
//!
//! - allocator metadata and usable-size or size-class rounding;
//! - container capacity and per-node overhead in a queue store's `VecDeque` or
//!   `HashMap` index;
//! - timer-heap entries, channel buffers and per-task allocations added by a
//!   later scheduler or worker.
//!
//! Components that add those costs account for their own memory when they are
//! added; the budget does not reserve a placeholder charge for storage that
//! does not exist yet. An allocation shared by several owners is charged once
//! through one guard the owners share, and that charge is released when the
//! last owner drops the guard. Because sizes are layout estimates, the budget
//! can reject earlier than the actual retained bytes require.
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
//! Authorization does not mean the request was submitted.
//! `FinalSettlement::ReplayNotSent` is valid when the queue can prove that no
//! replay was submitted and that no submission uncertainty remains unresolved;
//! an authorized attempt that was reliably cancelled before its transport
//! invocation started still qualifies. Once the invocation may have entered
//! the may-submit phase and no definite result exists, the settlement is
//! `FinalSettlement::IssueUnknown`: the absence of a confirmed submission
//! result does not prove that nothing was sent. If a worker panics, is
//! cancelled, or exits after authorization and the coordinator cannot prove
//! whether the invocation started, it must retain unresolved evidence instead
//! of deriving `ReplayNotSent`. The record's first-round disposition is
//! separate evidence and never determines the settlement.
//!
//! The settlement owner's drop fallback and its limitations belong to the
//! admission layer, which is not part of this foundation.

mod ledger;
mod settlement;
mod state;
