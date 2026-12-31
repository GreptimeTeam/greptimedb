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

use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll, ready};

use common_recordbatch::adapter::RecordBatchMetrics;
use common_recordbatch::error::Result as RecordBatchResult;
use common_recordbatch::{OrderOption, RecordBatch, RecordBatchStream};
use common_runtime::JoinHandle;
use datatypes::schema::SchemaRef;
use futures_util::Stream;
use tokio::sync::mpsc;

/// A batch, and the table watermark of the source right after it.
pub type QueryRuntimeBatch = (RecordBatchResult<RecordBatch>, Option<u32>);
pub type QueryRuntimeSender = mpsc::Sender<QueryRuntimeBatch>;
pub type QueryRuntimeMetrics = Arc<RwLock<Option<RecordBatchMetrics>>>;

/// A record batch stream backed by batches produced on the datanode query runtime.
pub struct QueryRuntimeStream {
    schema: SchemaRef,
    receiver: mpsc::Receiver<QueryRuntimeBatch>,
    output_ordering: Option<Vec<OrderOption>>,
    metrics: QueryRuntimeMetrics,
    /// The source reads ahead, so its own watermark may be past the batches in the channel.
    table_watermark: Option<u32>,
    producer_handle: Option<JoinHandle<()>>,
}

impl QueryRuntimeStream {
    pub fn new(schema: SchemaRef, receiver: mpsc::Receiver<QueryRuntimeBatch>) -> Self {
        Self {
            schema,
            receiver,
            output_ordering: None,
            metrics: Default::default(),
            table_watermark: None,
            producer_handle: None,
        }
    }

    pub fn with_output_ordering(mut self, output_ordering: Option<Vec<OrderOption>>) -> Self {
        self.output_ordering = output_ordering;
        self
    }

    pub fn with_metrics(self, metrics: Option<RecordBatchMetrics>) -> Self {
        *self.metrics.write().unwrap() = metrics;
        self
    }

    pub fn with_metrics_store(mut self, metrics: QueryRuntimeMetrics) -> Self {
        self.metrics = metrics;
        self
    }

    pub fn with_producer_handle(mut self, handle: JoinHandle<()>) -> Self {
        self.producer_handle = Some(handle);
        self
    }

    pub fn metrics_store() -> QueryRuntimeMetrics {
        Default::default()
    }
}

impl Stream for QueryRuntimeStream {
    type Item = RecordBatchResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = ready!(self.receiver.poll_recv(cx));
        let (batch, table_watermark) = item.unzip();
        self.table_watermark = table_watermark.flatten();
        Poll::Ready(batch)
    }
}

impl Drop for QueryRuntimeStream {
    fn drop(&mut self) {
        if let Some(handle) = self.producer_handle.take() {
            handle.abort();
        }
    }
}

impl RecordBatchStream for QueryRuntimeStream {
    fn name(&self) -> &str {
        "QueryRuntimeStream"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        self.output_ordering.as_deref()
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        let mut metrics = self.metrics.read().unwrap().clone()?;
        metrics.table_watermark = self.table_watermark;
        Some(metrics)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common_recordbatch::error::CreateRecordBatchesSnafu;
    use datatypes::prelude::{ConcreteDataType, VectorRef};
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::Int32Vector;
    use futures_util::StreamExt;

    use super::*;

    fn test_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "v",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let values: VectorRef = Arc::new(Int32Vector::from_slice([1]));
        RecordBatch::new(schema, vec![values]).unwrap()
    }

    #[tokio::test]
    async fn test_query_runtime_stream_receives_batches() {
        let batch = test_batch();
        let schema = batch.schema.clone();
        let (tx, rx) = mpsc::channel(1);
        tx.send((Ok(batch), None)).await.unwrap();
        drop(tx);

        let mut stream = QueryRuntimeStream::new(schema, rx);
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(1, batch.num_rows());
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn test_query_runtime_stream_forwards_errors() {
        let schema = test_batch().schema.clone();
        let (tx, rx) = mpsc::channel(1);
        let error = CreateRecordBatchesSnafu {
            reason: "test error",
        };
        tx.send((error.fail(), None)).await.unwrap();
        drop(tx);

        let mut stream = QueryRuntimeStream::new(schema, rx);
        assert!(stream.next().await.unwrap().is_err());
    }

    #[tokio::test]
    async fn test_query_runtime_stream_reads_shared_metrics() {
        let schema = test_batch().schema.clone();
        let (tx, rx) = mpsc::channel(1);
        drop(tx);
        let metrics = QueryRuntimeStream::metrics_store();
        let stream = QueryRuntimeStream::new(schema, rx).with_metrics_store(metrics.clone());

        assert!(stream.metrics().is_none());
        *metrics.write().unwrap() = Some(RecordBatchMetrics {
            elapsed_compute: 42,
            ..Default::default()
        });

        assert_eq!(42, stream.metrics().unwrap().elapsed_compute);
    }

    #[tokio::test]
    async fn test_query_runtime_stream_reports_table_watermark_of_returned_batches() {
        let (tx, rx) = mpsc::channel(2);
        let metrics = QueryRuntimeStream::metrics_store();
        let mut stream = QueryRuntimeStream::new(test_batch().schema.clone(), rx)
            .with_metrics_store(metrics.clone());
        for table in [3, 5] {
            tx.send((Ok(test_batch()), Some(table))).await.unwrap();
            *metrics.write().unwrap() = Some(RecordBatchMetrics {
                table_watermark: Some(table),
                ..Default::default()
            });
        }
        drop(tx);

        for table in [None, Some(3), Some(5), None] {
            assert_eq!(table, stream.metrics().unwrap().table_watermark);
            stream.next().await;
        }
    }

    #[tokio::test]
    async fn test_query_runtime_stream_drop_aborts_producer() {
        struct AbortGuard(Option<tokio::sync::oneshot::Sender<()>>);

        impl Drop for AbortGuard {
            fn drop(&mut self) {
                let _ = self.0.take().unwrap().send(());
            }
        }

        let schema = test_batch().schema.clone();
        let (_tx, rx) = mpsc::channel(1);
        let (abort_tx, abort_rx) = tokio::sync::oneshot::channel();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            let _guard = AbortGuard(Some(abort_tx));
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
        });
        started_rx.await.unwrap();

        let stream = QueryRuntimeStream::new(schema, rx).with_producer_handle(handle);
        drop(stream);

        tokio::time::timeout(std::time::Duration::from_secs(1), abort_rx)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn test_query_runtime_stream_close_stops_sender() {
        let schema = test_batch().schema.clone();
        let (tx, rx) = mpsc::channel(1);
        let stream = QueryRuntimeStream::new(schema, rx);
        drop(stream);

        assert!(tx.send((Ok(test_batch()), None)).await.is_err());
    }
}
