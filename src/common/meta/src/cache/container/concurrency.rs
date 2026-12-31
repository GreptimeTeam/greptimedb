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

//! Admission policy for single-key probes when batch dispatch stalls.

use std::num::NonZeroU16;
use std::time::Duration;

use tokio::time::Instant;

/// Base worker limits for cross-request metadata reads.
pub(crate) enum BatchConcurrency {
    Fixed(NonZeroU16),
    Progressive(NonZeroU16),
}

impl BatchConcurrency {
    /// Returns the normal worker count and optional policy for overflow reads.
    pub(super) fn split(self) -> (usize, Option<Expansion>) {
        match self {
            Self::Fixed(n) => (usize::from(n.get()), None),
            Self::Progressive(n) => {
                let base = usize::from(n.get());
                (base, Some(Expansion::new(base)))
            }
        }
    }
}

/// Next step for the single queue watcher.
pub(super) enum Action {
    Stop,
    SleepUntil(Instant),
    Probe,
}

/// One timer per saturated queue. Progress restarts the interval, whereas
/// arrivals behind an existing waiter must not postpone the next probe.
pub(super) struct Expansion {
    base: usize,
    limit: usize,
    interval: Duration,
    since: Option<Instant>,
    retry_after: Option<Instant>,
    watching: bool,
}

impl Expansion {
    fn new(base: usize) -> Self {
        Self {
            base,
            limit: base * 2,
            interval: Duration::from_millis(25),
            since: None,
            retry_after: None,
            watching: false,
        }
    }

    /// Starts monitoring on the first pending miss below the ceiling.
    pub(super) fn enqueue(&mut self, workers: usize, now: Instant) -> bool {
        if workers >= self.limit {
            return false;
        }
        self.since.get_or_insert(now);
        !std::mem::replace(&mut self.watching, true)
    }

    /// Restarts the stall interval only when there is more work.
    pub(super) fn dispatched(&mut self, pending: bool, now: Instant) {
        self.since = pending.then_some(now);
    }

    /// Backs off after an unsuccessful or abandoned probe.
    pub(super) fn failed(&mut self, now: Instant) {
        self.retry_after = Some(now + Duration::from_secs(1));
    }

    /// Doubles the interval twice, then permits at most one probe per 100 ms.
    pub(super) fn poll(&mut self, workers: usize, now: Instant) -> Action {
        let Some(start) = self
            .since
            .filter(|_| workers >= self.base && workers < self.limit)
        else {
            self.watching = false;
            return Action::Stop;
        };
        let extra = (workers - self.base).min(2);
        let deadline = start + self.interval * (1 << extra);
        let deadline = self.retry_after.map_or(deadline, |t| t.max(deadline));
        if now < deadline {
            return Action::SleepUntil(deadline);
        }
        self.since = Some(now);
        Action::Probe
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_probe_backoff_and_limit() {
        let mut policy = Expansion::new(8);
        policy.limit = 11;
        let mut now = Instant::now();
        assert!(policy.enqueue(8, now));
        assert!(!policy.enqueue(8, now + Duration::from_millis(1)));
        for (workers, factor) in [(8, 1), (9, 2), (10, 4)] {
            let due = now + policy.interval * factor;
            assert!(matches!(policy.poll(workers, now), Action::SleepUntil(t) if t == due));
            assert!(matches!(policy.poll(workers, due), Action::Probe));
            now = due;
        }
        assert!(matches!(policy.poll(11, now), Action::Stop));
        assert!(!policy.enqueue(11, now));
        policy.failed(now);
        assert!(policy.enqueue(10, now));
        let retry = now + Duration::from_secs(1);
        assert!(matches!(policy.poll(10, now), Action::SleepUntil(t) if t == retry));
        assert!(matches!(policy.poll(10, retry), Action::Probe));
    }

    #[test]
    fn test_progress_cooldown_and_idle_reset() {
        let mut policy = Expansion::new(8);
        let now = Instant::now();
        assert!(policy.enqueue(8, now));
        let next = now + policy.interval;
        policy.dispatched(true, next);
        assert!(
            matches!(policy.poll(8, next), Action::SleepUntil(t) if t == next + policy.interval)
        );
        policy.failed(next);
        let end = next + Duration::from_secs(1);
        assert!(matches!(policy.poll(8, next), Action::SleepUntil(t) if t == end));
        policy.dispatched(false, next);
        assert!(matches!(policy.poll(8, end), Action::Stop));
        assert!(policy.enqueue(8, end));
        assert!(matches!(
            policy.poll(8, end + policy.interval),
            Action::Probe
        ));
    }
}
