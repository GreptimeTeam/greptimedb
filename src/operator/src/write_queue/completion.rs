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

use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::write_queue::ledger::ChargeGuard;
use crate::write_queue::settlement::FinalSettlement;

/// Returned when a settlement has already been published for the entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AlreadySettled;

/// The result of waiting for a record settlement.
///
/// The [completion contract](crate::write_queue#completion) defines how a
/// settlement is classified against a wait's completion deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "the completion result must be handled"]
pub(crate) enum CompletionWait {
    /// This wait observed a terminal settlement published before its completion
    /// deadline.
    Settled(FinalSettlement),
    /// This wait ended without observing a timely settlement.
    Timeout,
}

/// Keeps one observer attached to a record's completion state.
///
/// A handle only observes settlement and never publishes, cancels or changes the
/// record. It is not `Clone`: multiple concurrent waiters share one handle by
/// reference, or through an `Arc`. The handle retains the entry through
/// `Arc<CompletionEntry>`; it does not retain the record or its payload charge.
pub(crate) struct CompletionHandle {
    entry: Arc<CompletionEntry>,
}

/// The completion state shared by the queue owner and every observer of one
/// record.
///
/// The entry owns the completion charge and the record-slot charge and releases
/// them when its last owner is dropped.
pub(crate) struct CompletionEntry {
    state: Mutex<Option<CompletionState>>,
    notify: Notify,
    /// Keeps the completion charge held until the entry is dropped.
    _completion_charge: ChargeGuard,
    /// Keeps the record slot charged until the entry is dropped. Every owner
    /// of this entry shares it, so the slot stays counted exactly as long as
    /// the completion state they share.
    _record_slot: ChargeGuard,
    /// Runs once after an unsettled observation releases the state lock and
    /// before `observe` returns `None`. Tests use it to interleave a
    /// settlement between the state check and waiting on the notification.
    #[cfg(test)]
    after_observe_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// The single terminal settlement observed by all waiters for one entry.
///
/// The instant is sampled while the entry's state lock is held, so it is the
/// logical linearization point of the settlement.
#[derive(Debug, Clone, Copy)]
struct CompletionState {
    settlement: FinalSettlement,
    settled_at: Instant,
}

impl CompletionEntry {
    /// Creates an unsettled entry that owns `completion_charge` and
    /// `record_slot`.
    pub(crate) fn new(completion_charge: ChargeGuard, record_slot: ChargeGuard) -> Self {
        Self {
            state: Mutex::new(None),
            notify: Notify::new(),
            _completion_charge: completion_charge,
            _record_slot: record_slot,
            #[cfg(test)]
            after_observe_hook: Mutex::new(None),
        }
    }

    /// Attempts to publish the entry's terminal settlement.
    ///
    /// Only the first call publishes; a later call returns [`AlreadySettled`]
    /// and leaves the published settlement visible to observers.
    pub(crate) fn settle(&self, settlement: FinalSettlement) -> Result<(), AlreadySettled> {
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
    ) -> Result<(), AlreadySettled> {
        self.store(settlement, Some(settled_at))
    }

    /// Publishes the single terminal state. The settlement instant is sampled
    /// while the state lock is held, so the publication time and the settlement
    /// become visible to waiters together. A second call returns
    /// [`AlreadySettled`] and leaves the original state unchanged.
    ///
    /// The critical section only reads the clock and replaces one `Option`
    /// value; it allocates nothing and runs no user callback. Notification
    /// happens after the lock is released, so a waiting task can take the lock
    /// while the publisher returns.
    fn store(
        &self,
        settlement: FinalSettlement,
        settled_at: Option<Instant>,
    ) -> Result<(), AlreadySettled> {
        let mut state = self.state.lock();
        if state.is_some() {
            return Err(AlreadySettled);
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

    /// Installs a one-shot hook that runs after an unsettled observation
    /// releases the state lock and before `observe` returns `None`.
    #[cfg(test)]
    fn set_after_observe_hook(&self, hook: impl FnOnce() + Send + 'static) {
        *self.after_observe_hook.lock() = Some(Box::new(hook));
    }

    /// Runs and clears the hook installed by [`Self::set_after_observe_hook`].
    #[cfg(test)]
    fn run_after_observe_hook(&self) {
        let hook = self.after_observe_hook.lock().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    /// Classifies the entry against `completion_deadline`, or returns `None`
    /// while the caller should keep waiting.
    ///
    /// The state read and the deadline check happen under the same lock that
    /// serializes settlement publication. A settlement visible to this read is
    /// classified by its publication time. A settlement published later records
    /// its own publication instant, so a later observation classifies it against
    /// the deadline rather than this earlier clock reading.
    fn observe(&self, completion_deadline: Instant) -> Option<CompletionWait> {
        let state = self.state.lock();
        if let Some(settled) = *state {
            return Some(if settled.settled_at < completion_deadline {
                CompletionWait::Settled(settled.settlement)
            } else {
                CompletionWait::Timeout
            });
        }

        // Still holding the lock: no settlement exists at this instant. Any
        // settlement published after this check samples its publication time
        // after this clock reading, so it is classified by when it was
        // actually published rather than this earlier reading.
        if Instant::now() >= completion_deadline {
            return Some(CompletionWait::Timeout);
        }

        #[cfg(test)]
        {
            // Drop the lock first so a test publisher can settle while the
            // waiter is between the state check and waiting on the
            // notification.
            drop(state);
            self.run_after_observe_hook();
        }
        None
    }
}

impl CompletionHandle {
    /// Creates an observer handle sharing `entry`.
    ///
    /// The handle can wait for the settlement but cannot publish one.
    pub(crate) fn new(entry: Arc<CompletionEntry>) -> Self {
        Self { entry }
    }

    /// Waits for the record's terminal settlement without publishing or changing
    /// it.
    ///
    /// `completion_deadline` is this wait's completion deadline, and the
    /// returned [`CompletionWait`] follows the
    /// [completion contract](crate::write_queue#completion).
    ///
    /// Both the notification and the timer arm re-check the entry, so whichever
    /// arm wakes first cannot discard an already published settlement.
    pub(crate) async fn wait(&self, completion_deadline: Instant) -> CompletionWait {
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

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake, Waker};
    use std::time::Duration;

    use super::*;
    use crate::write_queue::ledger::{MemoryBudget, ReservedComponents};

    struct WakeFlag(AtomicBool);

    impl Wake for WakeFlag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// Builds a completion entry charged against `budget` and one observer.
    fn completion_entry(budget: &MemoryBudget) -> (Arc<CompletionEntry>, CompletionHandle) {
        let components = budget.reserve_components(0, 0, 0).unwrap();
        let entry = Arc::new(CompletionEntry::new(
            components.completion,
            components.record_slot,
        ));
        let handle = CompletionHandle::new(Arc::clone(&entry));
        (entry, handle)
    }

    fn poll_wait(
        wait: std::pin::Pin<&mut impl std::future::Future<Output = CompletionWait>>,
        waker: &Waker,
    ) -> Poll<CompletionWait> {
        wait.poll(&mut Context::from_waker(waker))
    }

    #[tokio::test]
    async fn test_completion_entry_settles_once() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, handle) = completion_entry(&budget);

        entry.settle(FinalSettlement::Applied).unwrap();
        assert_eq!(
            entry.settle(FinalSettlement::IssueUnknown),
            Err(AlreadySettled)
        );

        // The refused second publication did not replace the first one:
        // observers still read `Applied`, not only the return codes above.
        assert_eq!(
            handle.wait(Instant::now() + Duration::from_secs(60)).await,
            CompletionWait::Settled(FinalSettlement::Applied)
        );
    }

    #[test]
    fn test_completion_entry_keeps_charges_until_last_handle_drops() {
        let budget = MemoryBudget::new(100, 4);
        let ReservedComponents {
            request,
            record,
            completion,
            record_slot,
        } = budget.reserve_components(11, 13, 17).unwrap();
        assert_eq!(budget.retained_bytes(), 41);
        assert_eq!(budget.retained_records(), 1);

        let entry = Arc::new(CompletionEntry::new(completion, record_slot));
        drop(request);
        drop(record);
        assert_eq!(budget.retained_bytes(), 17);
        assert_eq!(budget.retained_records(), 1);

        let first_handle = CompletionHandle::new(Arc::clone(&entry));
        let second_handle = CompletionHandle::new(Arc::clone(&entry));
        entry.settle(FinalSettlement::Applied).unwrap();

        drop(entry);
        assert_eq!(budget.retained_bytes(), 17);
        assert_eq!(budget.retained_records(), 1);

        drop(first_handle);
        assert_eq!(budget.retained_bytes(), 17);
        assert_eq!(budget.retained_records(), 1);

        drop(second_handle);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[test]
    fn test_unsettled_completion_entry_keeps_charges_until_last_handle_drops() {
        let budget = MemoryBudget::new(100, 4);
        let ReservedComponents {
            request,
            record,
            completion,
            record_slot,
        } = budget.reserve_components(11, 13, 17).unwrap();
        assert_eq!(budget.retained_bytes(), 41);
        assert_eq!(budget.retained_records(), 1);

        let entry = Arc::new(CompletionEntry::new(completion, record_slot));
        drop(request);
        drop(record);
        assert_eq!(budget.retained_bytes(), 17);
        assert_eq!(budget.retained_records(), 1);

        let first_handle = CompletionHandle::new(Arc::clone(&entry));
        let second_handle = CompletionHandle::new(Arc::clone(&entry));

        // The entry is still unsettled. Dropping its direct owner must not
        // release the charges while a handle keeps it alive.
        drop(entry);
        assert_eq!(budget.retained_bytes(), 17);
        assert_eq!(budget.retained_records(), 1);

        drop(first_handle);
        assert_eq!(budget.retained_bytes(), 17);
        assert_eq!(budget.retained_records(), 1);

        drop(second_handle);
        assert_eq!(budget.retained_bytes(), 0);
        assert_eq!(budget.retained_records(), 0);
    }

    #[tokio::test]
    async fn test_concurrent_settlement_publishers_publish_exactly_once() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, handle) = completion_entry(&budget);
        let barrier = Arc::new(Barrier::new(2));
        let settlements = [FinalSettlement::Applied, FinalSettlement::IssueUnknown];

        let publishers: Vec<_> = settlements
            .into_iter()
            .map(|settlement| {
                let entry = Arc::clone(&entry);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    (settlement, entry.settle(settlement))
                })
            })
            .collect();

        let mut published = None;
        let mut refused = 0;
        for publisher in publishers {
            let (settlement, result) = publisher.join().expect("publisher thread joined");
            match result {
                Ok(()) => {
                    assert!(
                        published.replace(settlement).is_none(),
                        "more than one publisher succeeded"
                    );
                }
                Err(AlreadySettled) => refused += 1,
            }
        }

        assert_eq!(refused, 1);
        let published = published.expect("exactly one publisher succeeds");
        assert_eq!(
            handle.wait(Instant::now() + Duration::from_secs(60)).await,
            CompletionWait::Settled(published)
        );
    }

    #[tokio::test]
    async fn test_wait_calls_with_different_deadlines_classify_the_same_settlement_independently() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, handle) = completion_entry(&budget);
        let base = Instant::now();
        let early_deadline = base + Duration::from_secs(1);
        let settled_at = base + Duration::from_secs(2);
        let late_deadline = base + Duration::from_secs(3);
        assert!(early_deadline < settled_at && settled_at < late_deadline);

        let settlement = FinalSettlement::ObservedFailure;
        entry
            .settle_at(settlement, settled_at)
            .expect("entry is unpublished");

        assert_eq!(handle.wait(early_deadline).await, CompletionWait::Timeout);
        assert_eq!(
            handle.wait(late_deadline).await,
            CompletionWait::Settled(settlement)
        );
    }

    #[tokio::test]
    async fn test_wait_observes_settlement_published_before_deadline() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, handle) = completion_entry(&budget);
        let now = Instant::now();
        let deadline = now + Duration::from_secs(60);

        entry
            .settle_at(FinalSettlement::Applied, now)
            .expect("entry is unpublished");

        assert_eq!(
            handle.wait(deadline).await,
            CompletionWait::Settled(FinalSettlement::Applied)
        );
    }

    #[tokio::test]
    async fn test_wait_observes_on_time_settlement_after_deadline() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, handle) = completion_entry(&budget);

        let now = Instant::now();
        let settled_at = now
            .checked_sub(Duration::from_secs(2))
            .expect("test instant should have sufficient history");
        let deadline = now
            .checked_sub(Duration::from_secs(1))
            .expect("test instant should have sufficient history");

        entry
            .settle_at(FinalSettlement::Applied, settled_at)
            .expect("entry is unpublished");

        assert_eq!(
            handle.wait(deadline).await,
            CompletionWait::Settled(FinalSettlement::Applied)
        );
    }

    #[tokio::test]
    async fn test_wait_times_out_for_settlement_published_at_or_after_deadline() {
        let budget = MemoryBudget::new(u64::MAX, 8);
        let deadline = Instant::now() + Duration::from_secs(60);

        // A settlement published exactly at the deadline is not strictly
        // before it, so it is not timely.
        let (entry, handle) = completion_entry(&budget);
        entry
            .settle_at(FinalSettlement::Applied, deadline)
            .expect("entry is unpublished");
        assert_eq!(handle.wait(deadline).await, CompletionWait::Timeout);

        // The same holds for a settlement published after the deadline.
        let (entry, handle) = completion_entry(&budget);
        entry
            .settle_at(FinalSettlement::Applied, deadline + Duration::from_nanos(1))
            .expect("entry is unpublished");
        assert_eq!(handle.wait(deadline).await, CompletionWait::Timeout);
    }

    #[tokio::test]
    async fn test_wait_times_out_when_deadline_expires_without_settlement() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, handle) = completion_entry(&budget);
        // Far enough ahead that the first poll cannot see an already-passed
        // deadline, and short enough to keep the test fast.
        let deadline = Instant::now() + Duration::from_secs(1);
        let wake_flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&wake_flag));

        // Nothing is settled and the deadline is still in the future, so the
        // wait parks on its timer arm.
        let mut wait = Box::pin(handle.wait(deadline));
        assert_eq!(poll_wait(wait.as_mut(), &waker), Poll::Pending);

        // No settlement is published while the wait is parked, so only the
        // `sleep_until` arm can resume it. The outer timeout guards the test
        // against a lost wake-up instead of hanging.
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(30), wait.as_mut()).await,
            Ok(CompletionWait::Timeout)
        );

        // The timeout neither cancels nor settles the record: an explicit
        // settlement still succeeds and a later wait observes it.
        assert!(entry.settle(FinalSettlement::Applied).is_ok());
        assert_eq!(
            handle.wait(Instant::now() + Duration::from_secs(60)).await,
            CompletionWait::Settled(FinalSettlement::Applied)
        );
    }

    #[tokio::test]
    async fn test_wait_times_out_immediately_without_settlement() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (_entry, handle) = completion_entry(&budget);
        let deadline = Instant::now();

        // The deadline has already passed and no settlement exists, so the
        // wait reports a timeout without sleeping.
        assert_eq!(handle.wait(deadline).await, CompletionWait::Timeout);
    }

    #[tokio::test]
    async fn test_wait_observes_settlement_published_between_observe_and_wait() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, handle) = completion_entry(&budget);
        let deadline = Instant::now() + Duration::from_secs(60);

        // The hook pauses the waiter after `observe` has checked the entry as
        // unsettled and released its lock, before `wait` starts awaiting
        // `notified`. The publisher settles only after that check and releases
        // the waiter only after the notification has been sent. Blocking
        // channels release the other side on panic instead of deadlocking the
        // test like a barrier. Both receive timeouts only guard failure paths,
        // such as the hook not running or the publisher failing; they do not
        // order the normal path.
        let (observed_tx, observed_rx) = std::sync::mpsc::channel();
        let (settled_tx, settled_rx) = std::sync::mpsc::channel();
        // Record hook errors instead of panicking inside `poll_wait`, so the
        // test still joins the publisher and propagates its panic, if any.
        let hook_result = Arc::new(Mutex::new(None::<Result<(), String>>));
        let hook_result_writer = Arc::clone(&hook_result);
        entry.set_after_observe_hook(move || {
            let result = observed_tx
                .send(())
                .map_err(|_| "publisher stopped before receiving the observation".to_owned())
                .and_then(|()| {
                    settled_rx
                        .recv_timeout(Duration::from_secs(5))
                        .map_err(|err| {
                            format!("publisher did not publish the settlement notification: {err}")
                        })
                });
            *hook_result_writer.lock() = Some(result);
        });

        let publisher_entry = Arc::clone(&entry);
        let publisher = std::thread::spawn(move || {
            observed_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("waiter reported an unsettled observation");
            publisher_entry
                .settle(FinalSettlement::Applied)
                .expect("entry is unpublished");
            settled_tx.send(()).expect("waiter is waiting");
        });

        let wake_flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&wake_flag));
        let mut wait = Box::pin(handle.wait(deadline));

        // `notified` was enabled before `observe`, so the notification sent
        // while the waiter was paused is not lost: the first poll observes the
        // settlement instead of parking until the deadline.
        let result = poll_wait(wait.as_mut(), &waker);
        publisher.join().expect("publisher thread failed");
        hook_result
            .lock()
            .take()
            .expect("after-observe hook did not run")
            .expect("publisher did not publish the settlement notification");
        assert_eq!(
            result,
            Poll::Ready(CompletionWait::Settled(FinalSettlement::Applied))
        );
    }

    #[tokio::test]
    async fn test_wait_wakes_a_registered_waiter_and_rechecks_state() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, handle) = completion_entry(&budget);
        let deadline = Instant::now() + Duration::from_secs(60);
        let wake_flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&wake_flag));

        let mut wait = Box::pin(handle.wait(deadline));
        assert_eq!(poll_wait(wait.as_mut(), &waker), Poll::Pending);
        assert!(!wake_flag.0.load(Ordering::SeqCst));

        // The settlement is published while the waiter is parked; the wake-up
        // must reach the registered waker rather than being lost.
        entry.settle(FinalSettlement::IssueUnknown).unwrap();
        assert!(wake_flag.0.load(Ordering::SeqCst));
        assert_eq!(
            poll_wait(wait.as_mut(), &waker),
            Poll::Ready(CompletionWait::Settled(FinalSettlement::IssueUnknown))
        );
    }

    #[tokio::test]
    async fn test_dropping_a_pending_wait_deregisters_without_cancelling() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, handle) = completion_entry(&budget);
        let deadline = Instant::now() + Duration::from_secs(60);
        let wake_flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&wake_flag));

        let mut wait = Box::pin(handle.wait(deadline));
        assert_eq!(poll_wait(wait.as_mut(), &waker), Poll::Pending);

        // Cancelling the wait removes its registration; the later settlement
        // must not wake a waiter that no longer exists.
        drop(wait);
        entry.settle(FinalSettlement::Applied).unwrap();
        assert!(!wake_flag.0.load(Ordering::SeqCst));

        // The record was not cancelled or settled by the dropped wait, so a
        // new wait observes the published settlement.
        assert_eq!(
            handle.wait(deadline).await,
            CompletionWait::Settled(FinalSettlement::Applied)
        );
    }

    #[tokio::test]
    async fn test_multiple_waiters_share_one_settlement() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, first_handle) = completion_entry(&budget);
        let second_handle = CompletionHandle::new(Arc::clone(&entry));
        let deadline = Instant::now() + Duration::from_secs(60);

        let first_flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let second_flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let first_waker = Waker::from(Arc::clone(&first_flag));
        let second_waker = Waker::from(Arc::clone(&second_flag));

        let mut first = Box::pin(first_handle.wait(deadline));
        let mut second = Box::pin(second_handle.wait(deadline));
        assert_eq!(poll_wait(first.as_mut(), &first_waker), Poll::Pending);
        assert_eq!(poll_wait(second.as_mut(), &second_waker), Poll::Pending);

        entry.settle(FinalSettlement::StaleTarget).unwrap();

        assert!(first_flag.0.load(Ordering::SeqCst));
        assert!(second_flag.0.load(Ordering::SeqCst));
        assert_eq!(
            poll_wait(first.as_mut(), &first_waker),
            Poll::Ready(CompletionWait::Settled(FinalSettlement::StaleTarget))
        );
        assert_eq!(
            poll_wait(second.as_mut(), &second_waker),
            Poll::Ready(CompletionWait::Settled(FinalSettlement::StaleTarget))
        );
    }

    #[tokio::test]
    async fn test_same_task_wait_and_settlement_interleaving_does_not_lose_the_wakeup() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, handle) = completion_entry(&budget);
        let deadline = Instant::now() + Duration::from_secs(60);

        // `join!` polls the wait first, which parks it, then polls the
        // settlement, which wakes the parked waiter in the same task.
        let (result, ()) = tokio::join!(handle.wait(deadline), async {
            entry.settle(FinalSettlement::Applied).unwrap();
        });

        assert_eq!(result, CompletionWait::Settled(FinalSettlement::Applied));
    }

    #[tokio::test]
    async fn test_wait_is_woken_by_settlement_from_another_thread() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, handle) = completion_entry(&budget);
        let deadline = Instant::now() + Duration::from_secs(60);
        let wake_flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&wake_flag));

        let mut wait = Box::pin(handle.wait(deadline));
        // A `Pending` result is returned only after the `Notified` waiter has
        // been enabled and the entry has been observed unsettled, so the
        // publisher thread starts only after this registration is complete.
        assert_eq!(poll_wait(wait.as_mut(), &waker), Poll::Pending);
        assert!(!wake_flag.0.load(Ordering::SeqCst));

        let publisher = std::thread::spawn(move || {
            entry.settle(FinalSettlement::Applied).unwrap();
        });
        publisher.join().expect("publisher thread joined");

        assert!(wake_flag.0.load(Ordering::SeqCst));
        assert_eq!(
            poll_wait(wait.as_mut(), &waker),
            Poll::Ready(CompletionWait::Settled(FinalSettlement::Applied))
        );
    }
}
