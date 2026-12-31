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

use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow::buffer::ScalarBuffer;
use common_batcher::notifier::{Notifier, run_notifier};
use common_meta::cache::TableFlownodeSetCacheRef;
use common_meta::node_manager::NodeManagerRef;
use common_runtime::spawn_global;
use common_telemetry::{error, warn};
use operator::flow_notification::{FlowNotification, NotificationLog};
use prometheus::IntCounterVec;
use store_api::storage::TableId;
use tokio::sync::mpsc::Receiver;
use tokio::sync::mpsc::error::TrySendError;

/// Best-effort queue admission and diagnostics, independent of payload extraction.
#[derive(Clone)]
pub(in crate::batcher) struct FlowNotifier {
    notifier: Notifier<FlowNotification>,
    dropped: IntCounterVec,
    full_log: Arc<NotificationLog>,
    closed_log: Arc<NotificationLog>,
    cache: Option<TableFlownodeSetCacheRef>,
}

impl FlowNotifier {
    /// Each construction creates an independent queue with caller-owned metrics.
    pub fn try_new(
        capacity: usize,
        dropped: IntCounterVec,
    ) -> Option<(Self, Receiver<FlowNotification>)> {
        let (notifier, receiver) = Notifier::try_new(capacity)?;
        Some((
            Self {
                notifier,
                dropped,
                full_log: Arc::default(),
                closed_log: Arc::default(),
                cache: None,
            },
            receiver,
        ))
    }

    /// Attaches a table-flownode cache so [`Self::may_have_flow`] skips tables
    /// with a warm empty entry instead of always returning `true`.
    pub fn with_cache(mut self, cache: TableFlownodeSetCacheRef) -> Self {
        self.cache = Some(cache);
        self
    }

    /// Only a warm empty entry rules out delivery. Cold loads belong to the worker.
    pub async fn may_have_flow(&self, table_id: TableId) -> bool {
        let Some(cache) = &self.cache else {
            return true;
        };
        cache
            .get_cached(&table_id)
            .await
            .is_none_or(|flows| !flows.is_empty())
    }

    /// Extracts timestamps only after reserving a slot without waiting.
    pub fn try_notify(
        &self,
        table_id: TableId,
        extract: impl FnOnce() -> ScalarBuffer<i64>,
    ) -> bool {
        match self.notifier.try_reserve() {
            Ok(permit) => {
                let timestamps = extract();
                if timestamps.is_empty() {
                    return false;
                }
                permit.send(FlowNotification {
                    table_id,
                    timestamps,
                });
                true
            }
            Err(TrySendError::Full(())) => {
                self.dropped.with_label_values(&["full"]).inc();
                if let Some(events) = self.full_log.claim() {
                    warn!(
                        "Dropping flow notification because queue is full, table_id: {}, queue_capacity: {}, {} drops since last report",
                        table_id,
                        self.notifier.max_capacity(),
                        events
                    );
                }
                false
            }
            Err(TrySendError::Closed(())) => {
                self.dropped.with_label_values(&["closed"]).inc();
                if let Some(events) = self.closed_log.claim() {
                    error!(
                        "Dropping flow notification because queue is closed, table_id: {}, queue_capacity: {}, {} drops since last report",
                        table_id,
                        self.notifier.max_capacity(),
                        events
                    );
                }
                false
            }
        }
    }
}

/// Composes queue consumption and delivery without giving the notifier task ownership.
pub(in crate::batcher) fn start_flow_notification_worker(
    receiver: Receiver<FlowNotification>,
    cache: TableFlownodeSetCacheRef,
    node_manager: NodeManagerRef,
) {
    let concurrency = NonZeroUsize::new(8).unwrap();
    spawn_global(run_notifier(receiver, concurrency, move |notification| {
        let cache = cache.clone();
        let node_manager = node_manager.clone();
        async move { notification.send(&cache, &node_manager).await }
    }));
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use api::v1::flow::{DirtyWindowRequest, DirtyWindowRequests, FlowRequest, FlowResponse};
    use api::v1::region::InsertRequests;
    use arrow::buffer::ScalarBuffer;
    use async_trait::async_trait;
    use common_meta::error::{Result as MetaResult, UnexpectedSnafu};
    use common_meta::instruction::{CacheIdent, CreateFlow, DropFlow};
    use common_meta::node_manager::{
        DatanodeManager, DatanodeRef, Flownode, FlownodeManager, FlownodeRef, NodeManagerRef,
    };
    use common_meta::peer::Peer;
    use common_telemetry::{tracing, tracing_subscriber};
    use operator::flow_notification::FlowNotification;
    use prometheus::{IntCounterVec, Opts};

    use crate::batcher::flow_notifier::FlowNotifier;
    use crate::batcher::test_util::mock_table_flownode_cache;

    fn dropped_counter() -> IntCounterVec {
        // Unregistered collectors remain independent even with identical names.
        IntCounterVec::new(
            Opts::new("test_flow_dropped", "Dropped notifications"),
            &["reason"],
        )
        .unwrap()
    }

    fn timestamps() -> ScalarBuffer<i64> {
        vec![-1, 42, 1_700_000_000_000_000_001, 42].into()
    }

    fn dropped_counts(counter: &IntCounterVec) -> (u64, u64) {
        (
            counter.with_label_values(&["full"]).get(),
            counter.with_label_values(&["closed"]).get(),
        )
    }

    #[test]
    fn test_queues_and_metrics_are_independent() {
        let first_dropped = dropped_counter();
        let second_dropped = dropped_counter();
        let (first, mut first_rx) = FlowNotifier::try_new(1, first_dropped.clone()).unwrap();
        let (second, mut second_rx) = FlowNotifier::try_new(2, second_dropped.clone()).unwrap();

        assert!(first.try_notify(1, timestamps));
        assert!(!first.try_notify(2, || panic!("full queue extracted timestamps")));
        assert_eq!(dropped_counts(&first_dropped), (1, 0));
        assert_eq!(dropped_counts(&second_dropped), (0, 0));
        assert!(second.try_notify(3, timestamps));
        assert!(second.try_notify(4, timestamps));
        assert!(!second.try_notify(5, timestamps));
        assert_eq!(dropped_counts(&second_dropped), (1, 0));

        let payload = first_rx.try_recv().unwrap();
        assert_eq!(payload.table_id, 1);
        assert_eq!(payload.timestamps, timestamps());
        assert!(first_rx.try_recv().is_err());
        for table_id in [3, 4] {
            let payload = second_rx.try_recv().unwrap();
            assert_eq!(payload.table_id, table_id);
            assert_eq!(payload.timestamps, timestamps());
        }
        assert!(second_rx.try_recv().is_err());

        drop(first_rx);
        assert!(!first.try_notify(6, || panic!("closed queue extracted timestamps")));
        assert_eq!(dropped_counts(&first_dropped), (1, 1));
        assert_eq!(dropped_counts(&second_dropped), (1, 0));
        assert!(second.try_notify(7, timestamps));
        assert_eq!(second_rx.try_recv().unwrap().table_id, 7);
        drop(second_rx);
        assert!(!second.try_notify(8, timestamps));
        assert_eq!(dropped_counts(&second_dropped), (1, 1));
    }

    #[test]
    fn test_drop_logs_are_bounded_but_counters_are_exact() {
        let logs = tempfile::NamedTempFile::new().unwrap();
        let writer = logs.reopen().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.try_clone().unwrap())
            .finish();
        let dropped = dropped_counter();
        let (notifier, receiver) = FlowNotifier::try_new(1, dropped.clone()).unwrap();
        assert!(!notifier.try_notify(1, || Vec::new().into()));
        assert!(notifier.try_notify(1, timestamps));
        let clone = notifier.clone();
        tracing::subscriber::with_default(subscriber, || {
            for table_id in 1..=100 {
                assert!(!notifier.try_notify(table_id, timestamps));
                assert!(!clone.try_notify(table_id, timestamps));
            }
            drop(receiver);
            assert!(!notifier.try_notify(1, timestamps));
            assert!(!clone.try_notify(2, timestamps));
        });
        let diagnostics = std::fs::read_to_string(logs.path()).unwrap();
        assert_eq!(diagnostics.matches("queue is full").count(), 1);
        assert_eq!(diagnostics.matches("queue is closed").count(), 1);
        assert_eq!(dropped_counts(&dropped), (200, 2));
    }

    #[test]
    fn test_clones_share_queue_and_drop_metrics() {
        let dropped = dropped_counter();
        let (notifier, mut receiver) = FlowNotifier::try_new(1, dropped.clone()).unwrap();
        let clone = notifier.clone();
        assert!(notifier.try_notify(1, timestamps));
        assert!(!clone.try_notify(2, timestamps));
        assert_eq!(dropped_counts(&dropped), (1, 0));
        assert_eq!(receiver.try_recv().unwrap().table_id, 1);
        drop(notifier);
        assert!(clone.try_notify(3, timestamps));
        let payload = receiver.try_recv().unwrap();
        assert_eq!(payload.table_id, 3);
        assert_eq!(payload.timestamps, timestamps());
        drop(receiver);
        assert!(!clone.try_notify(4, timestamps));
        assert_eq!(dropped_counts(&dropped), (1, 1));
    }

    #[derive(Default)]
    struct RecordingNodeManager {
        requests: Arc<Mutex<Vec<(u64, DirtyWindowRequests)>>>,
        fail_first: bool,
    }

    struct RecordingFlownode {
        peer_id: u64,
        requests: Arc<Mutex<Vec<(u64, DirtyWindowRequests)>>>,
        fail_first: bool,
    }

    #[async_trait]
    impl Flownode for RecordingFlownode {
        async fn handle(&self, _: FlowRequest) -> MetaResult<FlowResponse> {
            unreachable!("notifications must use the dirty-window RPC")
        }

        async fn handle_inserts(&self, _: InsertRequests) -> MetaResult<FlowResponse> {
            unreachable!("notifications must not mirror row inserts")
        }

        async fn handle_mark_window_dirty(
            &self,
            request: DirtyWindowRequests,
        ) -> MetaResult<FlowResponse> {
            let mut requests = self.requests.lock().unwrap();
            requests.push((self.peer_id, request));
            if self.fail_first && requests.len() == 1 {
                return UnexpectedSnafu {
                    err_msg: "injected first notification failure",
                }
                .fail();
            }
            Ok(FlowResponse::default())
        }
    }

    #[async_trait]
    impl DatanodeManager for RecordingNodeManager {
        async fn datanode(&self, _: &Peer) -> DatanodeRef {
            unreachable!("flow notifications must not contact datanodes")
        }
    }

    #[async_trait]
    impl FlownodeManager for RecordingNodeManager {
        async fn flownode(&self, peer: &Peer) -> FlownodeRef {
            Arc::new(RecordingFlownode {
                peer_id: peer.id,
                requests: self.requests.clone(),
                fail_first: self.fail_first,
            })
        }
    }

    #[tokio::test]
    async fn test_deduplicated_delivery_preserves_payload_and_continues_after_error() {
        // HashSet peer order is unspecified, so fail the first attempted RPC rather
        // than a chosen peer. The second peer must still receive the notification.
        for fail_first in [false, true] {
            let first = Peer {
                id: 1,
                addr: "flow-1".to_string(),
            };
            let second = Peer {
                id: 2,
                addr: "flow-2".to_string(),
            };
            let cache =
                mock_table_flownode_cache(42, vec![(0, first.clone()), (1, first), (2, second)])
                    .await;
            let manager = Arc::new(RecordingNodeManager {
                fail_first,
                ..Default::default()
            });
            let manager_ref: NodeManagerRef = manager.clone();
            let timestamps = vec![-1, 42, 1_700_000_000_000_000_001, 42];
            FlowNotification {
                table_id: 42,
                timestamps: timestamps.clone().into(),
            }
            .send(&cache, &manager_ref)
            .await;
            let expected = DirtyWindowRequests {
                requests: vec![DirtyWindowRequest {
                    table_id: 42,
                    timestamps,
                    time_ranges: vec![],
                }],
            };
            let mut actual = manager.requests.lock().unwrap().clone();
            actual.sort_by_key(|(peer, _)| *peer);
            assert_eq!(actual, vec![(1, expected.clone()), (2, expected)]);
        }
    }

    #[tokio::test]
    async fn test_delivery_tracks_flow_creation_and_removal() {
        let cache = mock_table_flownode_cache(42, vec![]).await;
        let manager = Arc::new(RecordingNodeManager::default());
        let manager_ref: NodeManagerRef = manager.clone();
        let notification = FlowNotification {
            table_id: 42,
            timestamps: vec![42].into(),
        };
        notification.clone().send(&cache, &manager_ref).await;
        assert!(manager.requests.lock().unwrap().is_empty());

        cache
            .invalidate(&[CacheIdent::CreateFlow(CreateFlow {
                flow_id: 1,
                source_table_ids: vec![42],
                partition_to_peer_mapping: vec![(0, Peer::empty(7))],
            })])
            .await
            .unwrap();
        notification.clone().send(&cache, &manager_ref).await;
        assert_eq!(manager.requests.lock().unwrap().len(), 1);

        cache
            .invalidate(&[CacheIdent::DropFlow(DropFlow {
                flow_id: 1,
                source_table_ids: vec![42],
                flow_part2node_id: vec![(0, 7)],
            })])
            .await
            .unwrap();
        notification.send(&cache, &manager_ref).await;
        assert_eq!(manager.requests.lock().unwrap().len(), 1);
    }
}
