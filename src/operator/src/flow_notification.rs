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

//! Best-effort Flow delivery. Each write path controls when it submits dirty windows.

use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use ahash::HashSet;
use api::v1::flow::{DirtyWindowRequest, DirtyWindowRequests};
use arrow::buffer::ScalarBuffer;
use common_meta::cache::TableFlownodeSetCacheRef;
use common_meta::node_manager::NodeManagerRef;
use common_meta::peer::Peer;
use common_telemetry::error;
use store_api::storage::TableId;

/// One source table's dirty timestamps in their native time unit.
#[derive(Clone)]
pub struct FlowNotification {
    /// Logical or ordinary source table.
    pub table_id: TableId,
    /// Time index values selected by the write path.
    pub timestamps: ScalarBuffer<i64>,
}

impl FlowNotification {
    /// Keeps all RPCs within the batch worker's concurrency limit.
    pub async fn send(self, cache: &TableFlownodeSetCacheRef, node_manager: &NodeManagerRef) {
        let peers = resolve_peers(cache, self.table_id).await;
        for (peer, requests) in self.into_peer_requests(peers) {
            send_to_peer(node_manager, &peer, requests).await;
        }
    }

    /// Materializes one payload at a time, moving the last buffer when uniquely owned.
    pub(crate) fn into_peer_requests(
        self,
        peers: Vec<Peer>,
    ) -> impl Iterator<Item = (Peer, DirtyWindowRequests)> {
        let notifications = std::iter::repeat_n(self, peers.len());
        peers
            .into_iter()
            .zip(notifications)
            .map(|(peer, notification)| {
                (
                    peer,
                    DirtyWindowRequests {
                        requests: vec![DirtyWindowRequest {
                            table_id: notification.table_id,
                            timestamps: notification.timestamps.into(),
                            time_ranges: Vec::new(),
                        }],
                    },
                )
            })
    }
}

/// Counts suppressed Flow events independently for each diagnostic.
pub struct NotificationLog {
    last_log_millis: AtomicU64,
    events: AtomicU64,
}

impl NotificationLog {
    pub(crate) const fn new() -> Self {
        Self {
            last_log_millis: AtomicU64::new(NOTIFICATION_LOG_NEVER_REPORTED),
            events: AtomicU64::new(0),
        }
    }

    /// Returns the number of events to report at most once every ten seconds.
    pub fn claim(&self) -> Option<u64> {
        self.claim_report(notification_log_millis())
    }

    /// Returns the count since the previous report, including this event, to
    /// the single caller that claims the interval.
    fn claim_report(&self, now_millis: u64) -> Option<u64> {
        self.events.fetch_add(1, Ordering::Relaxed);
        let last = self.last_log_millis.load(Ordering::Relaxed);
        if last != NOTIFICATION_LOG_NEVER_REPORTED
            && now_millis.saturating_sub(last) < NOTIFICATION_LOG_INTERVAL.as_millis() as u64
        {
            return None;
        }
        if self
            .last_log_millis
            .compare_exchange(last, now_millis, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return None;
        }
        Some(self.events.swap(0, Ordering::Relaxed))
    }
}

impl Default for NotificationLog {
    fn default() -> Self {
        Self::new()
    }
}

/// How often at most each notification event is reported.
const NOTIFICATION_LOG_INTERVAL: Duration = Duration::from_secs(10);
const NOTIFICATION_LOG_NEVER_REPORTED: u64 = u64::MAX;

/// Resolves one target per flownode, even when it hosts several partitions.
pub(crate) async fn resolve_peers(
    cache: &TableFlownodeSetCacheRef,
    table_id: TableId,
) -> Vec<Peer> {
    try_resolve_peers(cache, table_id).await.unwrap_or_default()
}

/// Only a successful empty lookup establishes that the table has no subscribers.
pub(crate) async fn try_resolve_peers(
    cache: &TableFlownodeSetCacheRef,
    table_id: TableId,
) -> Option<Vec<Peer>> {
    match cache.get(table_id).await {
        Ok(Some(peers)) => Some(
            peers
                .values()
                .collect::<HashSet<_>>()
                .into_iter()
                .cloned()
                .collect(),
        ),
        Ok(None) => Some(Vec::new()),
        Err(err) => {
            report_notification_failure(|| {
                format!("failed to look up the flows of table {table_id}: {err}")
            });
            None
        }
    }
}

/// Returns whether the peer acknowledged the notification.
pub(crate) async fn send_to_peer(
    node_manager: &NodeManagerRef,
    peer: &Peer,
    requests: DirtyWindowRequests,
) -> bool {
    let sample_table_id = requests.requests.first().map(|request| request.table_id);
    let request_count = requests.requests.len();
    if let Err(err) = node_manager
        .flownode(peer)
        .await
        .handle_mark_window_dirty(requests)
        .await
    {
        if let Some(events) = NOTIFICATION_FAILURE_LOG.claim() {
            error!(
                err;
                sample_table_id,
                request_count,
                "Failed to mark flow windows dirty on flownode {} ({}), {} notification failures since last report",
                peer.id, peer.addr, events
            );
        }
        return false;
    }
    true
}

static NOTIFICATION_FAILURE_LOG: NotificationLog = NotificationLog::new();

/// Milliseconds since the first call, so the drop log is rate limited on a
/// monotonic clock instead of the wall clock, which can jump.
fn notification_log_millis() -> u64 {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    START.elapsed().as_millis() as u64
}

/// Reports a failed best-effort flow notification at most once per interval.
pub(crate) fn report_notification_failure(message: impl FnOnce() -> String) {
    if let Some(events) = NOTIFICATION_FAILURE_LOG.claim() {
        error!(
            "Failed to mark flow windows dirty: {} ({events} notification failures since last report)",
            message()
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use super::NotificationLog;

    #[test]
    fn notification_logs_are_rate_limited() {
        let log = Arc::new(NotificationLog::new());
        assert_eq!(Some(1), log.claim_report(1_000));
        assert_eq!(None, log.claim_report(1_500));
        assert_eq!(None, log.claim_report(10_999));
        assert_eq!(Some(3), log.claim_report(11_000));
        assert_eq!(None, log.claim_report(11_001));
        assert_eq!(Some(2), log.claim_report(21_000));

        let concurrent = Arc::new(NotificationLog::new());
        assert_eq!(Some(1), concurrent.claim_report(50_000));
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let threads = (0..8)
            .map(|_| {
                let log = concurrent.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    log.claim_report(60_000)
                })
            })
            .collect::<Vec<_>>();
        let winners = threads
            .into_iter()
            .filter_map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(winners.len(), 1);
        assert!(concurrent.events.swap(0, Ordering::Relaxed) + winners[0] == 8);
    }
}
