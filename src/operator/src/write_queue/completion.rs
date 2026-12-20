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

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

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

/// An observer of one record's completion state.
///
/// A handle is not `Clone`; concurrent waiters share one handle by reference or
/// through an `Arc`.
pub(crate) struct CompletionHandle {
    entry: Arc<CompletionEntry>,
}

/// The completion state of one record, shared by its owner and every observer.
pub(crate) struct CompletionEntry {
    state: Mutex<Option<CompletionState>>,
    notify: Notify,
    /// The retained completion charge.
    _completion_charge: ChargeGuard,
    /// The retained record-slot charge.
    _record_slot: ChargeGuard,
    /// Runs once after an unsettled observation releases the state lock and
    /// before `observe` returns `None`. Tests use it to interleave a
    /// settlement between the state check and waiting on the notification.
    #[cfg(test)]
    after_observe_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// The published settlement and its publication instant.
#[derive(Debug, Clone, Copy)]
struct CompletionState {
    settlement: FinalSettlement,
    settled_at: Instant,
}

impl CompletionEntry {
    /// Creates an unsettled entry that takes ownership of the given charge
    /// guards.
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

    /// Publishes `settlement` as the entry's terminal settlement.
    ///
    /// Returns [`AlreadySettled`] if a settlement was already published.
    pub(crate) fn settle(&self, settlement: FinalSettlement) -> Result<(), AlreadySettled> {
        self.store(settlement, None)
    }

    /// Publishes a settlement at an explicitly provided publication instant
    /// without re-sampling the clock. Tests use this to model settlements
    /// published before or after a waiter's deadline without sleeping.
    #[cfg(test)]
    pub(crate) fn settle_at(
        &self,
        settlement: FinalSettlement,
        settled_at: Instant,
    ) -> Result<(), AlreadySettled> {
        self.store(settlement, Some(settled_at))
    }

    /// Publishes the single terminal state.
    ///
    /// When `settled_at` is `None`, the publication instant is sampled inside
    /// the state-lock critical section. The critical section only replaces the
    /// `Option` value; it allocates nothing and runs no user callback.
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
    /// The state read and deadline check run in one state-lock critical
    /// section. An unsettled observation that later races with publication is
    /// classified by the settlement's recorded publication instant on the next
    /// observation.
    fn observe(&self, completion_deadline: Instant) -> Option<CompletionWait> {
        let state = self.state.lock();
        if let Some(settled) = *state {
            return Some(if settled.settled_at < completion_deadline {
                CompletionWait::Settled(settled.settlement)
            } else {
                CompletionWait::Timeout
            });
        }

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
    pub(crate) fn new(entry: Arc<CompletionEntry>) -> Self {
        Self { entry }
    }

    /// Waits for the entry's terminal settlement or until `completion_deadline`
    /// expires.
    ///
    /// Returns the [`CompletionWait`] result defined by the
    /// [completion contract](crate::write_queue#completion).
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

            let sleep = tokio::time::sleep_until(completion_deadline);
            // Both arms resume the loop so the next iteration observes and
            // classifies the entry again.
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
        let early_deadline = base
            .checked_sub(Duration::from_secs(2))
            .expect("test instant should have sufficient history");
        let settled_at = base
            .checked_sub(Duration::from_secs(1))
            .expect("test instant should have sufficient history");
        let late_deadline = base + Duration::from_secs(1);
        assert!(early_deadline < settled_at && settled_at <= base && base < late_deadline);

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
    async fn test_wait_observes_settlement_published_before_deadline_even_if_wait_starts_late() {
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
        let now = Instant::now();
        let deadline = now
            .checked_sub(Duration::from_secs(2))
            .expect("test instant should have sufficient history");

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

    #[tokio::test(start_paused = true)]
    async fn test_wait_times_out_when_deadline_expires_without_settlement() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, handle) = completion_entry(&budget);
        let deadline = Instant::now() + Duration::from_secs(1);
        let wake_flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&wake_flag));

        // Nothing is settled and the deadline is still in the future, so the
        // wait parks on its timer arm.
        let mut wait = Box::pin(handle.wait(deadline));
        assert_eq!(poll_wait(wait.as_mut(), &waker), Poll::Pending);

        // No settlement is published while the wait is parked, so only the
        // timer arm can resume it when the paused clock reaches the deadline.
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(
            wake_flag.0.load(Ordering::SeqCst),
            "deadline timer did not wake the waiter"
        );
        assert_eq!(
            poll_wait(wait.as_mut(), &waker),
            Poll::Ready(CompletionWait::Timeout)
        );

        // The timeout neither cancels nor settles the record: an explicit
        // settlement still succeeds and a later wait observes it.
        assert!(entry.settle(FinalSettlement::Applied).is_ok());
        assert_eq!(
            handle.wait(Instant::now() + Duration::from_secs(60)).await,
            CompletionWait::Settled(FinalSettlement::Applied)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_wait_times_out_when_settlement_published_after_deadline_notifies_it() {
        let time_to_deadline = Duration::from_secs(1);

        // A settlement whose publication instant is exactly at the deadline is
        // not timely, as is one whose publication instant is later. In both
        // cases the wait is pending when time reaches the deadline, and
        // publication wakes it through notification.
        for settled_after_deadline in [Duration::ZERO, Duration::from_nanos(1)] {
            let budget = MemoryBudget::new(u64::MAX, 4);
            let (entry, handle) = completion_entry(&budget);
            let deadline = Instant::now() + time_to_deadline;
            let settled_at = deadline + settled_after_deadline;
            let wake_flag = Arc::new(WakeFlag(AtomicBool::new(false)));
            let waker = Waker::from(Arc::clone(&wake_flag));

            let mut wait = Box::pin(handle.wait(deadline));
            assert_eq!(poll_wait(wait.as_mut(), &waker), Poll::Pending);

            tokio::time::advance(time_to_deadline).await;
            // The first wake-up must come from the deadline timer.
            assert!(
                wake_flag.0.load(Ordering::SeqCst),
                "deadline timer did not wake the waiter"
            );
            // Reset the flag so the subsequent wake-up is attributable only to
            // the settlement notification.
            wake_flag.0.store(false, Ordering::SeqCst);

            // The publisher runs on another thread and uses `settle_at` to
            // supply the logical publication instant. This checks deadline
            // classification of that instant, not when the OS thread runs.
            let publisher = std::thread::spawn(move || {
                entry
                    .settle_at(FinalSettlement::Applied, settled_at)
                    .expect("entry is unpublished");
            });
            publisher.join().expect("publisher thread failed");
            // The notification wakes the registered waiter even though it has
            // not been polled since the deadline wake-up.
            assert!(
                wake_flag.0.load(Ordering::SeqCst),
                "settlement notification did not wake the waiter"
            );
            assert_eq!(
                poll_wait(wait.as_mut(), &waker),
                Poll::Ready(CompletionWait::Timeout)
            );
        }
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
    async fn test_cancelling_wait_does_not_change_completion_state() {
        let budget = MemoryBudget::new(u64::MAX, 4);
        let (entry, handle) = completion_entry(&budget);
        let deadline = Instant::now() + Duration::from_secs(60);
        let wake_flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&wake_flag));

        let mut wait = Box::pin(handle.wait(deadline));
        assert_eq!(poll_wait(wait.as_mut(), &waker), Poll::Pending);
        drop(wait);

        entry
            .settle(FinalSettlement::Applied)
            .expect("cancelled wait must not settle the entry");
        assert_eq!(
            handle.wait(deadline).await,
            CompletionWait::Settled(FinalSettlement::Applied)
        );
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
}
