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
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use common_time::Timestamp;
use itertools::Itertools;
use snafu::OptionExt;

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
struct LeaderDeadline {
    base: Instant,
    /// Nanoseconds after `base`.
    deadline: AtomicU64,
}

impl LeaderDeadline {
    fn new() -> Self {
        Self {
            base: Instant::now(),
            deadline: AtomicU64::new(0),
        }
    }

    /// Moves the deadline after a lease write sent at `sent_at` with `lease_ttl_secs` succeeded.
    fn renewed(&self, sent_at: Instant, lease_ttl_secs: u64) {
        let deadline = (sent_at.saturating_duration_since(self.base)
            + Duration::from_secs(lease_ttl_secs))
        .saturating_sub(LEADER_DEADLINE_MARGIN);
        self.deadline
            .store(deadline.as_nanos() as u64, Ordering::Release);
    }

    fn expired(&self) -> bool {
        self.base.elapsed().as_nanos() as u64 >= self.deadline.load(Ordering::Acquire)
    }

    fn remaining(&self) -> Duration {
        Duration::from_nanos(self.deadline.load(Ordering::Acquire))
            .saturating_sub(self.base.elapsed())
    }
}

/// Calls `is_leader` when the leader deadline passes, so that the step-down is announced
/// even while the campaign round is blocked on the database and no other task asks.
///
/// `idle` is how often to look again while not the leader. It must be shorter than a
/// lease TTL so that the deadline of a new term is not missed.
async fn watch_leader_deadline(
    deadline: &LeaderDeadline,
    is_leader: impl Fn() -> bool,
    idle: Duration,
) -> Infallible {
    loop {
        let wait = if is_leader() {
            deadline.remaining()
        } else {
            idle
        };
        tokio::time::sleep(wait).await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;

    #[tokio::test]
    async fn test_watch_leader_deadline_steps_down_without_callers() {
        let deadline = LeaderDeadline::new();
        let flag = AtomicBool::new(true);
        deadline.renewed(Instant::now(), 1);
        let is_leader = || {
            if flag.load(Ordering::Acquire) && deadline.expired() {
                flag.store(false, Ordering::Release);
            }
            flag.load(Ordering::Acquire)
        };

        let watch = watch_leader_deadline(&deadline, is_leader, Duration::from_secs(10));
        let _ = tokio::time::timeout(Duration::from_millis(1500), watch).await;
        assert!(!flag.load(Ordering::Acquire));
    }
}
