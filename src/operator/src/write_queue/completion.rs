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
use crate::write_queue::settlement::FinalSettlement;

/// A failure while settling a record or observing its completion state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionError {
    /// A settlement was already published for the record; the published
    /// settlement is unchanged.
    AlreadySettled,
    /// The completion state lock was poisoned by a panicking holder.
    Poisoned,
}

/// The result of waiting for a record settlement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionWait {
    /// [`FinalSettlement::Applied`] was published before the completion
    /// deadline.
    ///
    /// A published [`FinalSettlement::Applied`] is always reported as this
    /// variant, never as [`Self::Settled`].
    Applied,
    /// A terminal settlement was published before the completion deadline.
    ///
    /// The actual outcome must be read from the contained settlement.
    /// [`FinalSettlement::IssueUnknown`] does not mean the write was
    /// definitely not applied.
    Settled(FinalSettlement),
    /// The completion deadline passed without a settlement published before it.
    /// The record is not cancelled or settled by this result.
    Timeout,
    /// The completion state lock was poisoned, so no terminal outcome can be
    /// read safely. The record is not cancelled.
    Poisoned,
}

/// Keeps one observer attached to a record's completion state.
///
/// Settlement is published once by the queue owner; a handle only observes it.
/// It never cancels or settles the record. The handle is not `Clone`: multiple
/// concurrent waiters share one handle by reference, or through an `Arc`.
///
/// The handle retains the completion entry and a shared reference to the
/// record-slot charge. It does not retain the record or its payload charge.
pub struct CompletionHandle {
    entry: Arc<CompletionEntry>,
    /// Keeps the record slot charged until the handle is dropped.
    _record_slot: Arc<ChargeGuard>,
}

/// The completion state shared by the queue owner and every observer of one
/// record.
///
/// Settlement is published once; waiters only observe it. The queue owner
/// publishes it after dropping the settled record and releasing its payload
/// charge. The entry owns the completion charge, while the record-slot charge
/// is shared by the admitted record and [`CompletionHandle`].
pub(crate) struct CompletionEntry {
    state: Mutex<Option<CompletionState>>,
    notify: Notify,
    /// Keeps the completion charge held until the entry is dropped.
    _completion_charge: ChargeGuard,
}

/// The single terminal settlement observed by all waiters for one entry.
///
/// The time at which the settlement was published decides whether it counts as
/// observed before a waiter's deadline; the time at which a waiter happens to
/// be scheduled does not. The instant is sampled while the entry's state lock
/// is held, so it is the logical linearization point of the settlement.
#[derive(Debug, Clone, Copy)]
struct CompletionState {
    settlement: FinalSettlement,
    settled_at: Instant,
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

    /// Publishes a settlement at an explicit time. Tests use this to model
    /// settlements published before or after a waiter's deadline without
    /// sleeping.
    #[cfg(test)]
    pub(crate) fn settle_at(
        &self,
        settlement: FinalSettlement,
        settled_at: Instant,
    ) -> Result<(), CompletionError> {
        self.store(settlement, Some(settled_at))
    }

    /// Publishes the single terminal state. The settlement instant is sampled
    /// while the state lock is held, so the publication time and the settlement
    /// become visible to waiters together. A second call returns
    /// [`CompletionError::AlreadySettled`] and leaves the original state
    /// unchanged. A poisoned lock returns [`CompletionError::Poisoned`] and is
    /// not cleared.
    fn store(
        &self,
        settlement: FinalSettlement,
        settled_at: Option<Instant>,
    ) -> Result<(), CompletionError> {
        let mut state = self.state.lock().map_err(|_| CompletionError::Poisoned)?;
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

    /// Classifies the entry against `completion_deadline`, or returns `None`
    /// while the caller should keep waiting. A poisoned lock returns
    /// [`CompletionWait::Poisoned`] instead of treating the observation as
    /// pending or settled.
    ///
    /// The state read and the deadline check happen under the same lock that
    /// serializes settlement publication. A settlement visible to this read is
    /// classified by its publication time; a settlement published later samples
    /// its time after this check, so it cannot be mistaken for a timely one.
    fn observe(&self, completion_deadline: Instant) -> Option<CompletionWait> {
        let state = match self.state.lock() {
            Ok(state) => state,
            Err(_) => return Some(CompletionWait::Poisoned),
        };
        if let Some(settled) = *state {
            return Some(if settled.settled_at < completion_deadline {
                match settled.settlement {
                    FinalSettlement::Applied => CompletionWait::Applied,
                    other => CompletionWait::Settled(other),
                }
            } else {
                CompletionWait::Timeout
            });
        }

        // Still holding the lock: no settlement exists at this instant, so any
        // later one is published after this clock reading.
        if Instant::now() >= completion_deadline {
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
    /// `completion_deadline` is judged by settlement publication time, not by
    /// RPC response arrival. A terminal [`FinalSettlement`] becomes visible to
    /// waiters only once it is published in the record's completion entry; an
    /// RPC response that returned earlier does not complete this wait. Only a
    /// settlement published strictly before `completion_deadline` counts as
    /// timely.
    ///
    /// This deadline is independent of the record's retry deadline. The retry
    /// deadline only gates authorization of new replay attempts: crossing it
    /// does not cancel the record, invalidate an already-authorized RPC, or
    /// stop this wait. This deadline only classifies observation of the
    /// terminal settlement.
    ///
    /// Both the notification and the timer arm re-check the entry, so whichever
    /// arm wakes first cannot discard an already published settlement.
    /// [`CompletionWait::Timeout`] does not cancel or settle the record; a
    /// later wait can still observe its settlement.
    pub async fn wait(&self, completion_deadline: Instant) -> CompletionWait {
        loop {
            let notified = self.entry.notify.notified();
            tokio::pin!(notified);
            // Register before reading the state: a settlement published after
            // the read but before the select would otherwise notify a waiter
            // that is not yet registered, and the wake-up would be lost.
            notified.as_mut().enable();

            if let Some(wait) = self.entry.observe(completion_deadline) {
                return wait;
            }

            let sleep =
                tokio::time::sleep_until(tokio::time::Instant::from_std(completion_deadline));
            tokio::select! {
                _ = notified.as_mut() => {}
                _ = sleep => {}
            }
        }
    }
}

impl fmt::Display for CompletionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadySettled => f.write_str("record was already settled"),
            Self::Poisoned => f.write_str("completion state lock is poisoned"),
        }
    }
}

impl std::error::Error for CompletionError {}

#[cfg(test)]
mod tests {
    use std::time::Duration;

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

    #[tokio::test]
    async fn test_poisoned_completion_fails_closed() {
        let ledger = MemoryLedger::new(u64::MAX, 1);
        let entry = Arc::new(CompletionEntry::new(ledger.reserve_completion().unwrap()));
        let record_slot = Arc::new(ledger.reserve(1).unwrap());
        let handle = CompletionHandle::new(Arc::clone(&entry), record_slot);

        let poisoner = Arc::clone(&entry);
        let poison = std::thread::spawn(move || {
            let _state = poisoner.state.lock().unwrap();
            panic!("poison completion state");
        });
        assert!(poison.join().is_err());
        assert!(entry.state.is_poisoned());

        assert_eq!(
            entry.settle(FinalSettlement::Applied),
            Err(CompletionError::Poisoned)
        );
        assert_eq!(
            entry.settle_at(FinalSettlement::ObservedFailure, Instant::now()),
            Err(CompletionError::Poisoned)
        );
        assert_eq!(
            handle.wait(Instant::now() + Duration::from_secs(60)).await,
            CompletionWait::Poisoned
        );
        assert!(entry.state.is_poisoned());
    }
}
