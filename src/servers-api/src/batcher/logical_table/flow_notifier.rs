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

use arrow::array::Array;
use arrow::buffer::ScalarBuffer;
use common_telemetry::error;
use datatypes::timestamp::{append_timestamps, timestamp_array_to_primitive};

use crate::batcher::flow_notifier::FlowNotifier;
use crate::batcher::logical_table::batch_convert::TableBatch;

pub(in crate::batcher::logical_table) fn extract_timestamps(
    table_batch: &TableBatch,
) -> ScalarBuffer<i64> {
    // Keep only a compact, null-free time index. A slice can otherwise pin an entire RPC buffer.
    if let [batch] = table_batch.batches.as_slice()
        && let Some((values, _)) =
            timestamp_array_to_primitive(batch.batch.column(batch.timestamp_index))
        && values.null_count() == 0
        && values.values().inner().capacity() == values.values().inner().len()
    {
        return values.into_parts().1;
    }
    let mut timestamps = Vec::with_capacity(table_batch.row_count);
    for batch in &table_batch.batches {
        let timestamp_column = batch.batch.column(batch.timestamp_index);
        let Some(()) = append_timestamps(timestamp_column, &mut timestamps) else {
            error!(
                "Failed to extract timestamps from record batch, table_id: {}, timestamp_index: {}",
                table_batch.table_id, batch.timestamp_index
            );
            continue;
        };
    }
    timestamps.into()
}

pub(in crate::batcher::logical_table) async fn enqueue_flow_notifications(
    table_batches: Vec<TableBatch>,
    successful: &[bool],
    tx: &FlowNotifier,
) {
    for mut table_batch in table_batches {
        if !tx.may_have_flow(table_batch.table_id).await {
            continue;
        }
        table_batch
            .batches
            .retain(|batch| successful.get(batch.owner) == Some(&true));
        if table_batch.batches.is_empty() {
            continue;
        }
        // An empty payload is not a drop, even if the queue is full.
        if table_batch.batches.iter().any(|batch| {
            let column = batch.batch.column(batch.timestamp_index);
            column.null_count() < column.len()
        }) {
            table_batch.row_count = table_batch
                .batches
                .iter()
                .map(|batch| batch.batch.num_rows())
                .sum();
            tx.try_notify(table_batch.table_id, || extract_timestamps(&table_batch));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use api::v1::meta::Peer;
    use async_trait::async_trait;
    use common_meta::cache::{TableFlownodeSetCacheRef, new_table_flownode_set_cache};
    use common_meta::error::Result as MetaResult;
    use common_meta::instruction::{CacheIdent, CreateFlow};
    use common_meta::kv_backend::{KvBackend, TxnService};
    use common_meta::node_manager::NodeManagerRef;
    use common_meta::rpc::store::{
        BatchDeleteRequest, BatchDeleteResponse, BatchGetRequest, BatchGetResponse,
        BatchPutRequest, BatchPutResponse, DeleteRangeRequest, DeleteRangeResponse, PutRequest,
        PutResponse, RangeRequest, RangeResponse,
    };
    use datatypes::timestamp::timestamp_array_to_primitive;
    use moka::future::CacheBuilder;
    use tokio::sync::{Notify, mpsc, oneshot};

    use crate::batcher::flow_notifier::{FlowNotifier, start_flow_notification_worker};
    use crate::batcher::logical_table::batch_convert::TableBatch;
    use crate::batcher::logical_table::flow_notifier::{
        enqueue_flow_notifications, extract_timestamps,
    };
    use crate::batcher::logical_table::test_util::{
        FlowNotificationMockNodeManager, RecordingFlownode, mock_aligned_tag_batch,
    };
    use crate::batcher::test_util::mock_table_flownode_cache;
    use crate::metrics::FLOW_NOTIFICATION_DROPPED;

    #[test]
    fn test_notification_shares_only_compact_timestamp_buffers() {
        let mut batch = mock_aligned_tag_batch("tag", "value", 42, 1.0);
        let column = batch.batch.column(batch.timestamp_index);
        let (values, _) = timestamp_array_to_primitive(column).unwrap();
        let mut table = TableBatch {
            table_name: "cpu".to_string(),
            table_id: 42,
            batches: vec![batch.clone()],
            row_count: 1,
        };
        assert!(extract_timestamps(&table).ptr_eq(values.values()));

        let combined =
            arrow::compute::concat_batches(&batch.batch.schema(), [&batch.batch, &batch.batch])
                .unwrap();
        batch.batch = combined.slice(1, 1);
        table.batches = vec![batch];
        let timestamps = extract_timestamps(&table);
        assert_eq!(timestamps, [42]);
        assert_eq!(timestamps.inner().capacity(), size_of::<i64>());
    }

    async fn notify_flow_dirty_windows_after_flush(
        table_batches: Vec<TableBatch>,
        table_flownode_set_cache: TableFlownodeSetCacheRef,
        node_manager: NodeManagerRef,
    ) {
        let (tx, rx) = FlowNotifier::try_new(
            table_batches.len().max(1),
            FLOW_NOTIFICATION_DROPPED.clone(),
        )
        .unwrap();
        let tx = tx.with_cache(table_flownode_set_cache.clone());
        start_flow_notification_worker(rx, table_flownode_set_cache, node_manager);
        enqueue_flow_notifications(table_batches, &[true], &tx).await;
    }

    #[tokio::test]
    async fn test_warm_empty_tables_leave_queue_free_for_new_flow() {
        use common_meta::kv_backend::memory::MemoryKvBackend;
        use prometheus::{IntCounterVec, Opts};

        let cache = Arc::new(new_table_flownode_set_cache(
            "test".to_string(),
            CacheBuilder::new(2048).build(),
            Arc::new(MemoryKvBackend::default()),
        ));
        let dropped = IntCounterVec::new(
            Opts::new("test_dropped", "Dropped notifications"),
            &["reason"],
        )
        .unwrap();
        let (tx, mut rx) = FlowNotifier::try_new(1, dropped.clone()).unwrap();
        let tx = tx.with_cache(cache.clone());
        let batch = mock_aligned_tag_batch("host", "host-1", 1000, 1.0);
        let mut tables = Vec::new();
        for table_id in 1..=1026 {
            cache.get(table_id).await.unwrap();
            tables.push(TableBatch {
                table_name: format!("metric_{table_id}"),
                table_id,
                batches: vec![batch.clone()],
                row_count: 1,
            });
        }
        enqueue_flow_notifications(vec![tables.last().unwrap().clone()], &[true], &tx).await;
        assert!(rx.is_empty());
        cache
            .invalidate(&[CacheIdent::CreateFlow(CreateFlow {
                flow_id: 1,
                source_table_ids: vec![1026],
                partition_to_peer_mapping: vec![(0, Peer::default())],
            })])
            .await
            .unwrap();
        enqueue_flow_notifications(tables, &[true], &tx).await;
        let notification = rx.try_recv().unwrap();
        assert_eq!(notification.table_id, 1026);
        assert_eq!(notification.timestamps, [1000]);
        assert_eq!(dropped.with_label_values(&["full"]).get(), 0);
        assert!(rx.is_empty());
    }

    #[tokio::test]
    async fn test_flow_notifications_do_not_block_on_previous_table_cache_lookup() {
        let blocked_table_id = 41;
        let cached_table_id = 42;
        let peer = Peer {
            id: 7,
            addr: "flow-7".to_string(),
        };
        let (range_started_tx, range_started_rx) = oneshot::channel();
        let range_release = Arc::new(Notify::new());
        let backend = Arc::new(BlockingRangeKvBackend {
            range_started: Mutex::new(None),
            range_release: range_release.clone(),
        });
        let cache = Arc::new(new_table_flownode_set_cache(
            "test".to_string(),
            CacheBuilder::new(2).build(),
            backend.clone(),
        ));
        cache.get(cached_table_id).await.unwrap();
        *backend.range_started.lock().unwrap() = Some(range_started_tx);
        cache
            .invalidate(&[CacheIdent::CreateFlow(CreateFlow {
                flow_id: 1,
                source_table_ids: vec![cached_table_id],
                partition_to_peer_mapping: vec![(0, peer)],
            })])
            .await
            .unwrap();
        let (requests_tx, mut requests_rx) = mpsc::unbounded_channel();
        let _requests_tx = requests_tx.clone();
        let node_manager: NodeManagerRef = Arc::new(FlowNotificationMockNodeManager {
            flownode: Arc::new(RecordingFlownode { requests_tx }),
        });
        let table_batches = vec![
            TableBatch {
                table_name: "blocked".to_string(),
                table_id: blocked_table_id,
                batches: vec![mock_aligned_tag_batch("tag1", "host-1", 1000, 1.0)],
                row_count: 1,
            },
            TableBatch {
                table_name: "cached".to_string(),
                table_id: cached_table_id,
                batches: vec![mock_aligned_tag_batch("tag1", "host-2", 2000, 2.0)],
                row_count: 1,
            },
        ];

        notify_flow_dirty_windows_after_flush(table_batches, cache, node_manager).await;

        tokio::time::timeout(Duration::from_secs(1), range_started_rx)
            .await
            .unwrap()
            .unwrap();
        let requests = tokio::time::timeout(Duration::from_secs(1), requests_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cached_table_id, requests.requests[0].table_id);
        range_release.notify_one();
    }

    #[tokio::test]
    async fn test_successful_flush_coalesces_logical_batches_per_flownode() {
        let table_id = 42;
        let peer = Peer {
            id: 7,
            addr: "flow-7".to_string(),
        };
        let cache = mock_table_flownode_cache(table_id, vec![(0, peer.clone()), (1, peer)]).await;
        let (requests_tx, mut requests_rx) = mpsc::unbounded_channel();
        let _requests_tx = requests_tx.clone();
        let node_manager: NodeManagerRef = Arc::new(FlowNotificationMockNodeManager {
            flownode: Arc::new(RecordingFlownode { requests_tx }),
        });
        let table_batches = vec![TableBatch {
            table_name: "cpu".to_string(),
            table_id,
            batches: vec![
                mock_aligned_tag_batch("tag1", "host-1", 1000, 1.0),
                mock_aligned_tag_batch("tag1", "host-1", 2000, 2.0),
            ],
            row_count: 2,
        }];

        notify_flow_dirty_windows_after_flush(table_batches, cache, node_manager).await;

        let requests = tokio::time::timeout(Duration::from_secs(1), requests_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            vec![api::v1::flow::DirtyWindowRequest {
                table_id,
                timestamps: vec![1000, 2000],
                time_ranges: Vec::new(),
            }],
            requests.requests
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), requests_rx.recv())
                .await
                .is_err()
        );
    }

    struct BlockingRangeKvBackend {
        range_started: Mutex<Option<oneshot::Sender<()>>>,
        range_release: Arc<Notify>,
    }

    impl TxnService for BlockingRangeKvBackend {
        type Error = common_meta::error::Error;
    }

    #[async_trait]
    impl KvBackend for BlockingRangeKvBackend {
        fn name(&self) -> &str {
            "blocking_range"
        }

        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn range(&self, _req: RangeRequest) -> MetaResult<RangeResponse> {
            let range_started = self.range_started.lock().unwrap().take();
            if let Some(range_started) = range_started {
                let _ = range_started.send(());
                self.range_release.notified().await;
            }
            Ok(RangeResponse {
                kvs: Vec::new(),
                more: false,
            })
        }

        async fn put(&self, _req: PutRequest) -> MetaResult<PutResponse> {
            unimplemented!()
        }

        async fn batch_put(&self, _req: BatchPutRequest) -> MetaResult<BatchPutResponse> {
            unimplemented!()
        }

        async fn batch_get(&self, _req: BatchGetRequest) -> MetaResult<BatchGetResponse> {
            unimplemented!()
        }

        async fn delete_range(&self, _req: DeleteRangeRequest) -> MetaResult<DeleteRangeResponse> {
            unimplemented!()
        }

        async fn batch_delete(&self, _req: BatchDeleteRequest) -> MetaResult<BatchDeleteResponse> {
            unimplemented!()
        }
    }
}
