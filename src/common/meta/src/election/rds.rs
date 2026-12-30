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

#[cfg(feature = "mysql_kvbackend")]
pub mod mysql;
#[cfg(feature = "pg_kvbackend")]
pub mod postgres;

use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use common_telemetry::warn;
use common_time::Timestamp;
use itertools::Itertools;
use snafu::OptionExt;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::election::LeaderKey;
use crate::error::{Result, UnexpectedSnafu};

// Separator between value and expire time in the lease string.
// A lease is put into rds election in the format:
// <node_info> || __metadata_lease_sep || <expire_time>
const LEASE_SEP: &str = r#"||__metadata_lease_sep||"#;

/// Parses the value and expire time from the given string retrieved from rds.
fn parse_value_and_expire_time(value: &str) -> Result<(String, Timestamp)> {
    let (value, expire_time) =
        value
            .split(LEASE_SEP)
            .collect_tuple()
            .with_context(|| UnexpectedSnafu {
                err_msg: format!(
                    "Invalid value {}, expect node info || {} || expire time",
                    value, LEASE_SEP
                ),
            })?;
    // Given expire_time is in the format 'YYYY-MM-DD HH24:MI:SS.MS'
    let expire_time = match Timestamp::from_str(expire_time, None) {
        Ok(ts) => ts,
        Err(_) => UnexpectedSnafu {
            err_msg: format!("Invalid timestamp: {}", expire_time),
        }
        .fail()?,
    };
    Ok((value.to_string(), expire_time))
}

/// LeaderKey used for [LeaderChangeMessage] in rds election components.
#[derive(Debug, Clone, Default)]
struct RdsLeaderKey {
    name: Vec<u8>,
    key: Vec<u8>,
    rev: i64,
    lease: i64,
}

impl LeaderKey for RdsLeaderKey {
    fn name(&self) -> &[u8] {
        &self.name
    }

    fn key(&self) -> &[u8] {
        &self.key
    }

    fn revision(&self) -> i64 {
        self.rev
    }

    fn lease_id(&self) -> i64 {
        self.lease
    }
}

/// Lease information for rds election.
#[derive(Default, Clone, Debug)]
struct Lease {
    leader_value: String,
    expire_time: Timestamp,
    current: Timestamp,
    // `origin` is the original value of the lease, used for CAS.
    origin: String,
}

/// Taken off the leader deadline to cover the truncated expire time stored in the
/// database and the clock rate difference between this node and the database.
const LEADER_DEADLINE_MARGIN: Duration = Duration::from_millis(100);

/// The latest time this node may act as the leader without another successful lease write.
///
/// The database computes the expire time of a lease from its own clock when it runs the
/// write, which is no earlier than when this node sent it. Counting from the send time ends
/// the deadline before another candidate can see the lease expire and take over, even
/// while this node cannot reach the database to learn that.
///
/// The leader flag and leader change events are written only by the campaign task: the
/// campaign rounds, [watch_leader_deadline] polled next to them, and `reset_campaign` after
/// them. Readers use [LeaderDeadline::holds], which has no side effects.
///
/// A renewal sent before the deadline and finished after it continues the term: the write
/// compares against the previous lease value, so no other candidate took over meanwhile.
/// Readers see `holds` return false until the renewal is recorded, and subscribers may or
/// may not see a `StepDown` and `Elected` pair for that interval.
struct LeaderDeadline {
    base: Instant,
    /// Nanoseconds after `base`.
    deadline: AtomicU64,
    renewed: Notify,
}

impl LeaderDeadline {
    fn new() -> Self {
        Self {
            base: Instant::now(),
            deadline: AtomicU64::new(0),
            renewed: Notify::new(),
        }
    }

    /// Returns whether this node may act as the leader.
    fn holds(&self, is_leader: &AtomicBool) -> bool {
        is_leader.load(Ordering::Acquire) && !self.expired()
    }

    /// Moves the deadline after a lease write sent at `sent_at` with `lease_ttl_secs`
    /// succeeded, and calls `elect` if this node is not the leader yet.
    ///
    /// Returns false for a write that finished after its own deadline. Such a write elects
    /// nobody, since the lease may expire before this node could act on it, and the caller
    /// must leave the campaign for [late_lease_write_backoff].
    #[must_use]
    fn record_lease_write(
        &self,
        sent_at: Instant,
        lease_ttl_secs: u64,
        is_leader: &AtomicBool,
        elect: impl FnOnce(),
    ) -> bool {
        let deadline = (sent_at.saturating_duration_since(self.base)
            + Duration::from_secs(lease_ttl_secs))
        .saturating_sub(LEADER_DEADLINE_MARGIN);
        self.deadline
            .store(deadline.as_nanos() as u64, Ordering::Release);
        // The watcher runs on this task, so it sees the flag `elect` sets below.
        self.renewed.notify_one();
        if self.expired() {
            warn!("The lease write finished after the leader deadline");
            return false;
        }
        if !is_leader.load(Ordering::Acquire) {
            elect();
        }
        true
    }

    fn expired(&self) -> bool {
        self.base.elapsed().as_nanos() as u64 >= self.deadline.load(Ordering::Acquire)
    }

    fn remaining(&self) -> Duration {
        Duration::from_nanos(self.deadline.load(Ordering::Acquire))
            .saturating_sub(self.base.elapsed())
    }
}

/// How long a node stays out of the campaign after a late lease write. Its last lease
/// expires within one TTL, and the other candidates, polling every half TTL, get at least
/// two rounds after that.
///
/// A node whose writes keep finishing late never acts as the leader, but its valid lease
/// (and the PostgreSQL lock) would keep a healthy candidate from taking over.
fn late_lease_write_backoff(meta_lease_ttl: Duration) -> Duration {
    meta_lease_ttl * 2
}

/// Calls `step_down` when the leader deadline passes, even while the campaign round is
/// blocked on the database. Must be polled by the campaign task, next to the campaign rounds.
async fn watch_leader_deadline(
    deadline: &LeaderDeadline,
    is_leader: &AtomicBool,
    step_down: impl Fn(),
) -> Infallible {
    loop {
        let renewed = deadline.renewed.notified();
        if !is_leader.load(Ordering::Acquire) {
            renewed.await;
            continue;
        }
        if deadline.expired() {
            warn!("Leader lease was not renewed before the local deadline, stepping down");
            step_down();
            continue;
        }
        tokio::select! {
            _ = tokio::time::sleep(deadline.remaining()) => {}
            _ = renewed => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn test_leader_deadline_ends_before_the_lease_without_side_effects() {
        let deadline = LeaderDeadline::new();
        let is_leader = AtomicBool::new(false);
        assert!(
            deadline.record_lease_write(Instant::now(), 2, &is_leader, || {
                is_leader.store(true, Ordering::Release)
            })
        );
        assert!(deadline.holds(&is_leader));

        tokio::time::advance(Duration::from_millis(1899)).await;
        assert!(deadline.holds(&is_leader));
        // The database lease expires at 2s.
        tokio::time::advance(Duration::from_millis(2)).await;
        assert!(!deadline.holds(&is_leader));
        assert!(is_leader.load(Ordering::Acquire));
    }

    #[tokio::test(start_paused = true)]
    async fn test_watcher_steps_down_at_the_deadline_of_a_new_term() {
        let deadline = LeaderDeadline::new();
        let is_leader = AtomicBool::new(false);
        let step_downs = AtomicUsize::new(0);
        let watch = watch_leader_deadline(&deadline, &is_leader, || {
            is_leader.store(false, Ordering::Release);
            step_downs.fetch_add(1, Ordering::Relaxed);
        });
        tokio::pin!(watch);
        let _ = tokio::time::timeout(Duration::from_millis(5100), &mut watch).await;

        // A write sent 4s ago with a 5s lease leaves 900ms of the new term, less than
        // half a TTL.
        assert!(deadline.record_lease_write(
            Instant::now() - Duration::from_secs(4),
            5,
            &is_leader,
            || is_leader.store(true, Ordering::Release),
        ));
        let _ = tokio::time::timeout(Duration::from_millis(899), &mut watch).await;
        assert_eq!(step_downs.load(Ordering::Relaxed), 0);
        let _ = tokio::time::timeout(Duration::from_millis(2), &mut watch).await;
        assert_eq!(step_downs.load(Ordering::Relaxed), 1);
        assert!(!is_leader.load(Ordering::Acquire));
    }

    #[tokio::test(start_paused = true)]
    async fn test_lease_write_finished_after_its_deadline_does_not_elect() {
        let deadline = LeaderDeadline::new();
        let is_leader = AtomicBool::new(false);
        tokio::time::advance(Duration::from_secs(5)).await;
        let sent_at = Instant::now();
        tokio::time::advance(Duration::from_millis(4950)).await;

        assert!(!deadline.record_lease_write(sent_at, 5, &is_leader, || {
            panic!("a late lease write must not elect")
        }));
        assert!(!deadline.holds(&is_leader));
    }
}
