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

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::sync::Notify;

use crate::write_queue::ledger::ChargeGuard;
use crate::write_queue::lock;
use crate::write_queue::settlement::FinalSettlement;
use crate::write_queue::state::{RecordState, RecordStateError};

/// A failure while settling a record or observing its completion state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionError {
    AlreadySettled,
    InvalidRecordState { from: RecordState, to: RecordState },
}

/// The result of waiting for a record settlement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionWait {
    Applied,
    /// The recorded settlement is not [`FinalSettlement::Applied`].
    ///
    /// [`FinalSettlement::IssueUnknown`] does not mean the write definitely
    /// failed: the outcome is unknown, so this variant must not be used to
    /// conclude that the write was not applied.
    NonApplied(FinalSettlement),
    /// The deadline passed without a settlement recorded before it. The record
    /// is not cancelled.
    Timeout,
}

/// The single terminal settlement observed by all waiters for one entry.
///
/// The time at which the settlement was recorded decides whether it counts as
/// observed before a waiter's deadline; the time at which a waiter happens to
/// be scheduled does not. The instant is sampled while the entry's state lock
/// is held, so it is the logical linearization point of the settlement.
#[derive(Debug, Clone, Copy)]
struct CompletionState {
    settlement: FinalSettlement,
    settled_at: Instant,
}

/// The completion state shared by the queue owner and every observer of one
/// record.
///
/// Settlement is published once; waiters only observe it. The entry owns its
/// completion charge, so the charge is released exactly when the last owner or
/// observer drops the entry; the record-slot charge is shared with
/// [`CompletionHandle`].
pub(crate) struct CompletionEntry {
    state: Mutex<Option<CompletionState>>,
    notify: Notify,
    /// Charged for this entry; released when the entry is dropped.
    _completion_charge: ChargeGuard,
}

/// Keeps one observer attached to a record's completion state.
///
/// Settlement is published once by the queue owner; a handle only observes it
/// and never cancels the record.
pub struct CompletionHandle {
    entry: Arc<CompletionEntry>,
    /// Keeps the record slot charged until the handle is dropped.
    _record_slot: Arc<ChargeGuard>,
}

impl CompletionEntry {
    pub(crate) fn new(completion_charge: ChargeGuard) -> Self {
        Self {
            state: Mutex::new(None),
            notify: Notify::new(),
            _completion_charge: completion_charge,
        }
    }

    pub(crate) fn settle(&self, settlement: FinalSettlement) -> Result<(), CompletionError> {
        self.store(settlement, None)
    }

    /// Records a settlement at an explicit time. Tests use this to model
    /// settlements that were recorded before or after a waiter's deadline
    /// without sleeping.
    #[cfg(test)]
    pub(crate) fn settle_at(
        &self,
        settlement: FinalSettlement,
        settled_at: Instant,
    ) -> Result<(), CompletionError> {
        self.store(settlement, Some(settled_at))
    }

    /// Publishes the single terminal state. The settlement instant is sampled
    /// while the state lock is held, so the recorded time and the published
    /// settlement become visible to waiters together. A second call returns
    /// [`CompletionError::AlreadySettled`] and leaves the original state
    /// unchanged.
    fn store(
        &self,
        settlement: FinalSettlement,
        settled_at: Option<Instant>,
    ) -> Result<(), CompletionError> {
        let mut state = lock(&self.state);
        if state.is_some() {
            return Err(CompletionError::AlreadySettled);
        }
        let settled_at = settled_at.unwrap_or_else(Instant::now);
        *state = Some(CompletionState {
            settlement,
            settled_at,
        });
        drop(state);
        // Notify after releasing the lock so a woken waiter can take the lock
        // in `observe` without waiting on the publishing thread.
        self.notify.notify_waiters();
        Ok(())
    }

    /// Classifies the entry against `deadline`, or returns `None` while the
    /// caller should keep waiting.
    ///
    /// The state read and the deadline check happen under the same lock that
    /// serializes settlement publication. A settlement visible to this read is
    /// classified by its recorded time; a settlement published later samples
    /// its time after this check, so it cannot be mistaken for a timely one.
    fn observe(&self, deadline: Instant) -> Option<CompletionWait> {
        let state = lock(&self.state);
        if let Some(settled) = *state {
            return Some(if settled.settled_at < deadline {
                match settled.settlement {
                    FinalSettlement::Applied => CompletionWait::Applied,
                    other => CompletionWait::NonApplied(other),
                }
            } else {
                CompletionWait::Timeout
            });
        }

        // Still holding the lock: no settlement exists at this instant, so any
        // later one is recorded after this clock reading.
        if Instant::now() >= deadline {
            return Some(CompletionWait::Timeout);
        }
        None
    }
}

impl CompletionHandle {
    pub(crate) fn new(entry: Arc<CompletionEntry>, record_slot: Arc<ChargeGuard>) -> Self {
        Self {
            entry,
            _record_slot: record_slot,
        }
    }

    /// Waits for the record's settlement without cancelling the record.
    ///
    /// A settlement counts as observed only if it was recorded strictly before
    /// `deadline`. Both the notification and the timer arm re-check the entry,
    /// so whichever arm wakes first cannot discard an already recorded
    /// settlement.
    pub async fn wait(&self, deadline: Instant) -> CompletionWait {
        loop {
            let notified = self.entry.notify.notified();
            tokio::pin!(notified);
            // Register before reading the state: a settlement published after
            // the read but before the select would otherwise notify a waiter
            // that is not yet registered, and the wake-up would be lost.
            notified.as_mut().enable();

            if let Some(wait) = self.entry.observe(deadline) {
                return wait;
            }

            let sleep = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline));
            tokio::select! {
                _ = notified.as_mut() => {}
                _ = sleep => {}
            }
        }
    }

    /// Detaches only this observer, leaving the record eligible for replay.
    ///
    /// Dropping the handle releases its record-slot reference and its reference
    /// to the completion entry; the record is not cancelled. The completion
    /// charge remains accounted while another reference to the entry exists.
    pub fn detach(self) {}
}

impl fmt::Display for CompletionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadySettled => f.write_str("record was already settled"),
            Self::InvalidRecordState { from, to } => {
                write!(f, "cannot settle record in state {from:?} for {to:?}")
            }
        }
    }
}

impl std::error::Error for CompletionError {}

impl From<RecordStateError> for CompletionError {
    fn from(error: RecordStateError) -> Self {
        Self::InvalidRecordState {
            from: error.from,
            to: error.to,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::write_queue::ledger::MemoryLedger;

    #[test]
    fn test_completion_entry_settles_once() {
        let ledger = MemoryLedger::new(u64::MAX, 1);
        let entry = Arc::new(CompletionEntry::new(ledger.reserve_completion().unwrap()));

        entry.settle(FinalSettlement::Applied).unwrap();
        assert_eq!(
            entry.settle(FinalSettlement::IssueUnknown),
            Err(CompletionError::AlreadySettled)
        );
    }
}
