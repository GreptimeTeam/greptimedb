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

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use store_api::logstore::ObjectStoreWalIoPermit;
use store_api::storage::RegionId;
use tokio::sync::Notify;

/// The instant lease deadlines count from, so that a deadline fits in an [AtomicU64].
static LEASE_EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);

pub(crate) fn lease_nanos(instant: Instant) -> u64 {
    instant.saturating_duration_since(*LEASE_EPOCH).as_nanos() as u64
}

/// A lease deadline in nanoseconds since [LEASE_EPOCH]. It only moves forward; 0 means none.
#[derive(Debug, Default)]
pub(crate) struct Deadline(AtomicU64);

impl Deadline {
    pub(crate) fn extend(&self, deadline: Instant) {
        self.0.fetch_max(lease_nanos(deadline), Ordering::Relaxed);
    }

    pub(crate) fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Lease of this node: the latest deadline of the heartbeat responses that carry region leases.
#[derive(Debug, Default)]
pub(crate) struct NodeLease {
    /// Whether writes need a lease. Only a datanode the metasrv controls sets it.
    enabled: AtomicBool,
    deadline: Deadline,
    /// The time of the lease checks while a test freezes it, in the unit of [Deadline]; 0 when
    /// it is not frozen.
    #[cfg(any(test, feature = "test"))]
    frozen_now: AtomicU64,
}

impl NodeLease {
    pub(crate) fn enable(&self) {
        self.enabled.store(true, Ordering::Relaxed);
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    pub(crate) fn renew(&self, deadline: Instant) {
        self.deadline.extend(deadline);
    }

    /// Returns whether the deadline of this node has passed.
    pub(crate) fn is_expired(&self) -> bool {
        self.now() >= self.deadline.get()
    }

    /// Returns the current time in the unit of [Deadline].
    pub(crate) fn now(&self) -> u64 {
        #[cfg(any(test, feature = "test"))]
        {
            let frozen_now = self.frozen_now.load(Ordering::Relaxed);
            if frozen_now != 0 {
                return frozen_now;
            }
        }
        lease_nanos(Instant::now())
    }

    #[cfg(any(test, feature = "test"))]
    pub(crate) fn freeze_clock(&self, at: Instant) {
        self.frozen_now
            .store(lease_nanos(at).max(1), Ordering::Relaxed);
    }

    /// Lets a region created or upgraded on this node write until the node's deadline. The
    /// metasrv granted that deadline before the creation or upgrade, so a later migration of the
    /// region waits past it. Later responses do not extend it; the region's Leader grants do.
    pub(crate) fn seed(&self, leader_deadline: &Deadline) {
        leader_deadline
            .0
            .fetch_max(self.deadline.get(), Ordering::Relaxed);
    }
}

/// A region lease the metasrv granted for a heartbeat sent at `sent_at`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GrantedLease {
    pub(crate) candidate_lease_id: Option<u64>,
    /// When the heartbeat request for which this lease was granted was sent.
    pub(crate) sent_at: Instant,
}

impl GrantedLease {
    /// Returns, for a lease of a heartbeat sent after `after`, whether it is the lease of
    /// candidate `candidate_lease_id`, with the reason if not; None for an earlier lease.
    pub(crate) fn of_candidate_after(
        &self,
        candidate_lease_id: u64,
        after: Instant,
    ) -> Option<Result<(), String>> {
        (self.sent_at > after).then(|| {
            if self.candidate_lease_id == Some(candidate_lease_id) {
                Ok(())
            } else {
                Err(format!(
                    "a lease sent after the catchup began carries candidate lease id {:?}",
                    self.candidate_lease_id
                ))
            }
        })
    }
}

/// The lease of the latest heartbeat each region received, whether or not the region applied it.
/// It is kept apart from the region instance, so a reopen during catchup keeps it.
#[derive(Debug, Default)]
pub(crate) struct GrantedLeases(Mutex<GrantedLeasesInner>);

#[derive(Debug, Default)]
struct GrantedLeasesInner {
    leases: HashMap<RegionId, GrantedLease>,
    /// Wakes the waiter of a region's candidate lease when its lease is recorded or removed. It
    /// is empty unless a catchup waits; a lookup in an empty map returns before hashing, so a
    /// record then costs one more length check. A region has one waiter, as the worker runs one
    /// catchup of a region at a time.
    waiters: HashMap<RegionId, Arc<Notify>>,
}

impl GrantedLeasesInner {
    fn wake(&self, region_id: RegionId) {
        if let Some(waiter) = self.waiters.get(&region_id) {
            waiter.notify_one();
        }
    }
}

/// Removes the waiter of a region from [GrantedLeases] when dropped.
struct LeaseWaiter<'a> {
    leases: &'a GrantedLeases,
    region_id: RegionId,
    notify: Arc<Notify>,
}

impl Drop for LeaseWaiter<'_> {
    fn drop(&mut self) {
        self.leases
            .0
            .lock()
            .unwrap()
            .waiters
            .remove(&self.region_id);
    }
}

impl GrantedLeases {
    /// Records the lease if `region_is_open` holds. The check runs under the same lock as
    /// [Self::remove], which a worker calls after it removes the region, so a lease recorded
    /// concurrently with the removal does not outlive it.
    pub(crate) fn record(
        &self,
        region_id: RegionId,
        sent_at: Instant,
        candidate_lease_id: Option<u64>,
        region_is_open: impl FnOnce() -> bool,
    ) {
        let lease = GrantedLease {
            candidate_lease_id,
            sent_at,
        };
        let mut inner = self.0.lock().unwrap();
        if !region_is_open() {
            return;
        }
        inner
            .leases
            .entry(region_id)
            .and_modify(|latest| {
                if sent_at > latest.sent_at {
                    *latest = lease;
                }
            })
            .or_insert(lease);
        inner.wake(region_id);
    }

    pub(crate) fn remove(&self, region_id: RegionId) {
        let mut inner = self.0.lock().unwrap();
        inner.leases.remove(&region_id);
        inner.wake(region_id);
    }

    pub(crate) fn get(&self, region_id: RegionId) -> Option<GrantedLease> {
        self.0.lock().unwrap().leases.get(&region_id).copied()
    }

    /// Returns whether a catchup waits for the candidate lease of the region.
    #[cfg(test)]
    pub(crate) fn is_waiting(&self, region_id: RegionId) -> bool {
        self.0.lock().unwrap().waiters.contains_key(&region_id)
    }

    fn register(&self, region_id: RegionId) -> LeaseWaiter<'_> {
        let notify = Arc::new(Notify::new());
        self.0
            .lock()
            .unwrap()
            .waiters
            .insert(region_id, notify.clone());
        LeaseWaiter {
            leases: self,
            region_id,
            notify,
        }
    }

    /// Waits until region `region_id` records the lease of a heartbeat sent after `after`; send
    /// times have millisecond precision. Returns `Ok(())` only if that lease carries
    /// `candidate_lease_id`, and fails with the reason as soon as a lease sent after `after`
    /// carries another candidate lease id or none. Also fails with the reason if `is_stopped`
    /// holds, or if the lease of this node, `node_lease`, expires before such a lease is recorded.
    ///
    /// The wait has no bound of its own: every reply to a heartbeat sent after `after` records a
    /// lease of the region, or, once the migration ends, the metasrv closes the region, and a node
    /// cut off from the metasrv loses its lease.
    pub(crate) async fn wait_for_candidate_lease(
        &self,
        node_lease: &NodeLease,
        region_id: RegionId,
        candidate_lease_id: u64,
        after: Instant,
        is_stopped: impl Fn() -> bool,
    ) -> Result<(), String> {
        // Registered before the lease is read, so a lease recorded meanwhile wakes the wait.
        let waiter = self.register(region_id);
        loop {
            if is_stopped() {
                return Err("the region was closed".to_string());
            }
            if let Some(result) = self
                .get(region_id)
                .and_then(|lease| lease.of_candidate_after(candidate_lease_id, after))
            {
                return result;
            }
            let (now, deadline) = (node_lease.now(), node_lease.deadline.get());
            if now >= deadline {
                return Err("the lease of this node expired".to_string());
            }
            tokio::select! {
                _ = waiter.notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_nanos(deadline - now)) => {}
            }
        }
    }
}

impl ObjectStoreWalIoPermit for NodeLease {
    fn allows_object_store_io(&self) -> bool {
        !self.is_enabled() || self.now() < self.deadline.get()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// Waits until a wait for a candidate lease of `region_id` registered its waiter, so a
    /// lease recorded or removed afterwards must wake it.
    async fn wait_until_waiting(leases: &GrantedLeases, region_id: RegionId) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !leases.is_waiting(region_id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn test_object_store_permission_follows_node_lease() {
        let lease = NodeLease::default();
        assert!(lease.allows_object_store_io());
        lease.enable();
        assert!(!lease.allows_object_store_io());
        let deadline = Instant::now() + Duration::from_secs(10);
        lease.renew(deadline);
        lease.freeze_clock(deadline - Duration::from_secs(1));
        assert!(lease.allows_object_store_io());
        lease.freeze_clock(deadline);
        assert!(!lease.allows_object_store_io());
        lease.renew(deadline + Duration::from_secs(1));
        assert!(lease.allows_object_store_io());
        lease.renew(deadline - Duration::from_secs(1));
        assert!(lease.allows_object_store_io());
    }

    #[test]
    fn test_record_checks_region_under_removal_lock() {
        let leases = GrantedLeases::default();
        let region_id = RegionId::new(1, 1);
        leases.record(region_id, Instant::now(), Some(1), || {
            // A concurrent `remove` waits until the record is done.
            assert!(leases.0.try_lock().is_err());
            true
        });
        assert_eq!(leases.get(region_id).unwrap().candidate_lease_id, Some(1));

        leases.remove(region_id);
        leases.record(region_id, Instant::now(), Some(2), || false);
        assert_eq!(leases.get(region_id), None);
    }

    /// A node lease that lasts, on a frozen clock, and the instant the wait counts from.
    fn lasting_node_lease() -> (NodeLease, Instant) {
        let lease = NodeLease::default();
        lease.enable();
        let now = Instant::now();
        lease.renew(now + Duration::from_secs(60));
        lease.freeze_clock(now);
        (lease, now)
    }

    #[tokio::test]
    async fn test_candidate_lease_wait_takes_only_a_later_lease() {
        let (node_lease, after) = lasting_node_lease();
        let leases = Arc::new(GrantedLeases::default());
        let region_id = RegionId::new(1, 1);
        // A lease of a heartbeat sent before the wait began does not count.
        leases.record(region_id, after, Some(7), || true);
        let wait = {
            let leases = leases.clone();
            tokio::spawn(async move {
                leases
                    .wait_for_candidate_lease(&node_lease, region_id, 7, after, || false)
                    .await
            })
        };
        wait_until_waiting(&leases, region_id).await;
        assert!(!wait.is_finished());

        leases.record(region_id, after + Duration::from_millis(1), Some(7), || {
            true
        });
        tokio::time::timeout(Duration::from_secs(10), wait)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        // The waiter is gone once the wait ends.
        assert!(leases.0.lock().unwrap().waiters.is_empty());
    }

    #[tokio::test]
    async fn test_candidate_lease_wait_fails_on_another_candidate() {
        let (node_lease, after) = lasting_node_lease();
        let leases = GrantedLeases::default();
        let region_id = RegionId::new(1, 1);
        let later = after + Duration::from_millis(1);
        for candidate_lease_id in [None, Some(8)] {
            leases.record(region_id, later, candidate_lease_id, || true);
            let reason = leases
                .wait_for_candidate_lease(&node_lease, region_id, 7, after, || false)
                .await
                .unwrap_err();
            assert!(reason.contains("candidate lease id"), "{reason}");
            leases.remove(region_id);
        }
    }

    #[tokio::test]
    async fn test_candidate_lease_wait_ends_when_region_is_removed() {
        let (node_lease, after) = lasting_node_lease();
        let leases = Arc::new(GrantedLeases::default());
        let region_id = RegionId::new(1, 1);
        let stopped = Arc::new(AtomicBool::new(false));
        let wait = {
            let (leases, stopped) = (leases.clone(), stopped.clone());
            tokio::spawn(async move {
                leases
                    .wait_for_candidate_lease(&node_lease, region_id, 7, after, || {
                        stopped.load(Ordering::Relaxed)
                    })
                    .await
            })
        };
        wait_until_waiting(&leases, region_id).await;
        assert!(!wait.is_finished());

        // A close stops the region, then removes it.
        stopped.store(true, Ordering::Relaxed);
        leases.remove(region_id);
        let reason = tokio::time::timeout(Duration::from_secs(10), wait)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(reason.contains("closed"), "{reason}");
    }

    #[tokio::test]
    async fn test_candidate_lease_wait_fails_without_node_lease() {
        let (node_lease, after) = lasting_node_lease();
        node_lease.freeze_clock(after + Duration::from_secs(60));
        let reason = GrantedLeases::default()
            .wait_for_candidate_lease(&node_lease, RegionId::new(1, 1), 7, after, || false)
            .await
            .unwrap_err();
        assert!(reason.contains("expired"), "{reason}");
    }
}
