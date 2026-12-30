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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use api::helper::vectors_to_rows;
use api::v1::helper::{field_column_schema, row, tag_column_schema, time_index_column_schema};
use api::v1::region::{RemoteDynFilterUnregister, RemoteDynFilterUpdate};
use api::v1::value::ValueData;
use api::v1::{ColumnDataType, Rows};
use async_trait::async_trait;
use common_base::Plugins;
use common_base::readable_size::ReadableSize;
use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
use common_error::ext::BoxedError;
use common_error::snafu::ResultExt;
use common_meta::node_manager::NodeManagerRef;
use common_query::request::{BatchScanBoundsRequest, BatchScanBoundsResponse, QueryRequest};
use common_recordbatch::adapter::{RecordBatchMetrics, region_scan_output_bytes};
use common_recordbatch::error::Result as RecordBatchResult;
use common_recordbatch::{OrderOption, RecordBatch, RecordBatchStream, SendableRecordBatchStream};
use common_telemetry::dump_metrics;
use datatypes::schema::SchemaRef;
use frontend::instance::Instance;
use futures::Stream;
use futures::stream::BoxStream;
use mito2::config::MitoConfig;
use mito2::test_util::put_rows;
use partition::manager::PartitionRuleManagerRef;
use prost::Message;
use query::error::{RegionQuerySnafu, Result as QueryResult, UnimplementedSnafu};
use query::options::QueryOptions;
use query::region_query::{
    RegionQueryHandler, RegionQueryHandlerFactory, RegionQueryHandlerFactoryRef, RegionQueryTarget,
};
use session::ReadPreference;
use store_api::region_engine::RegionEngine;
use store_api::storage::RegionId;
use tests_integration::standalone::GreptimeDbStandaloneBuilder;
use tests_integration::test_util::{disabled_event_recorder_options, execute_sql, try_execute_sql};
use tokio::sync::{Notify, oneshot};
use tokio::time::timeout;

// One batch consumed, QUERY_RUNTIME_STREAM_BUFFER_SIZE queued, and one waiting to be sent.
const BATCHES_UNTIL_BLOCKED: usize = 1 + 8 + 1;
const SMALL_BATCH_ROWS: usize = 2_048;
const LARGE_BATCH_ROWS: usize = 65_536;
const WAIT_TIMEOUT: Duration = Duration::from_secs(10);

/// Pauses the first batch from the source region before the DML loop can submit it.
#[derive(Default)]
struct ScanBarrier {
    target: Mutex<Option<(RegionId, oneshot::Sender<RecordBatch>)>>,
    resume: Notify,
    stream: Mutex<Option<SendableRecordBatchStream>>,
    consumed: AtomicUsize,
}

impl ScanBarrier {
    fn arm(&self, region: RegionId) -> oneshot::Receiver<RecordBatch> {
        let (tx, rx) = oneshot::channel();
        *self.target.lock().unwrap() = Some((region, tx));
        rx
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        self.stream.lock().unwrap().as_ref()?.metrics()
    }

    fn scanned_bytes(&self) -> Option<usize> {
        self.metrics().as_ref().map(region_scan_output_bytes)
    }
}

struct BarrierStream {
    schema: SchemaRef,
    output_ordering: Option<Vec<OrderOption>>,
    barrier: Arc<ScanBarrier>,
    inner: BoxStream<'static, RecordBatchResult<RecordBatch>>,
}

// The observer must not keep the Datanode stream alive when the statement is cancelled.
impl Drop for BarrierStream {
    fn drop(&mut self) {
        self.barrier.stream.lock().unwrap().take();
    }
}

impl Stream for BarrierStream {
    type Item = RecordBatchResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl RecordBatchStream for BarrierStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        self.output_ordering.as_deref()
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        self.barrier.metrics()
    }
}

struct BarrierRegionQueryHandlerFactory {
    barrier: Arc<ScanBarrier>,
}

impl RegionQueryHandlerFactory for BarrierRegionQueryHandlerFactory {
    fn build(
        &self,
        partition_manager: PartitionRuleManagerRef,
        node_manager: NodeManagerRef,
    ) -> Arc<dyn RegionQueryHandler> {
        Arc::new(BarrierRegionQueryHandler {
            partition_manager,
            node_manager,
            barrier: self.barrier.clone(),
        })
    }
}

struct BarrierRegionQueryHandler {
    partition_manager: PartitionRuleManagerRef,
    node_manager: NodeManagerRef,
    barrier: Arc<ScanBarrier>,
}

#[async_trait]
impl RegionQueryHandler for BarrierRegionQueryHandler {
    async fn select_target(
        &self,
        _read_preference: ReadPreference,
        region_id: RegionId,
    ) -> QueryResult<RegionQueryTarget> {
        let peer = self
            .partition_manager
            .find_region_leader(region_id)
            .await
            .map_err(BoxedError::new)
            .context(RegionQuerySnafu)?;
        Ok(RegionQueryTarget::new(peer))
    }

    async fn do_get(
        &self,
        target: &RegionQueryTarget,
        request: QueryRequest,
    ) -> QueryResult<SendableRecordBatchStream> {
        let region_id = request.region_id;
        let stream = self
            .node_manager
            .datanode(target.peer())
            .await
            .handle_query(request)
            .await
            .map_err(BoxedError::new)
            .context(RegionQuerySnafu)?;

        let barrier = self.barrier.clone();
        let Some((_, paused)) = barrier
            .target
            .lock()
            .unwrap()
            .take_if(|(id, _)| *id == region_id)
        else {
            return Ok(stream);
        };
        let schema = stream.schema();
        let output_ordering = stream.output_ordering().map(|ordering| ordering.to_vec());
        *barrier.stream.lock().unwrap() = Some(stream);

        let gated = futures::stream::unfold(
            (barrier.clone(), Some(paused)),
            |(barrier, paused)| async move {
                let item = std::future::poll_fn(|cx| {
                    let mut stream = barrier.stream.lock().unwrap();
                    stream.as_mut().unwrap().as_mut().poll_next(cx)
                })
                .await?;
                if let Ok(batch) = &item {
                    barrier.consumed.fetch_add(1, Ordering::Relaxed);
                    if let Some(paused) = paused {
                        paused.send(batch.clone()).unwrap();
                        barrier.resume.notified().await;
                    }
                }
                Some((item, (barrier, None)))
            },
        );

        Ok(Box::pin(BarrierStream {
            schema,
            output_ordering,
            barrier,
            inner: Box::pin(gated),
        }))
    }

    async fn handle_remote_dyn_filter_update(
        &self,
        _target: &RegionQueryTarget,
        _query_id: String,
        _update: RemoteDynFilterUpdate,
    ) -> QueryResult<()> {
        UnimplementedSnafu {
            operation: "remote dynamic filter update in barrier test",
        }
        .fail()
    }

    async fn handle_remote_dyn_filter_unregister(
        &self,
        _target: &RegionQueryTarget,
        _query_id: String,
        _unregister: RemoteDynFilterUnregister,
    ) -> QueryResult<()> {
        UnimplementedSnafu {
            operation: "remote dynamic filter unregister in barrier test",
        }
        .fail()
    }

    async fn do_get_scan_bounds(
        &self,
        target: &RegionQueryTarget,
        request: BatchScanBoundsRequest,
    ) -> Option<BatchScanBoundsResponse> {
        self.node_manager
            .datanode(target.peer())
            .await
            .handle_scan_bounds(request)
            .await
            .ok()
    }
}

async fn populate_source(engine: &mito2::engine::MitoEngine, region: RegionId) {
    let schema = vec![
        tag_column_schema("k", ColumnDataType::String),
        field_column_schema("v", ColumnDataType::Float64),
        time_index_column_schema("ts", ColumnDataType::TimestampMillisecond),
    ];
    // Equal-width keys make the small batches comparable by scan output bytes.
    // Only the last write crosses the stall threshold. Its part remains unread when the channel fills.
    let mut start = 0;
    for count in
        std::iter::repeat_n(SMALL_BATCH_ROWS, BATCHES_UNTIL_BLOCKED).chain([LARGE_BATCH_ROWS])
    {
        let rows = (start..start + count)
            .map(|i| {
                row(vec![
                    ValueData::StringValue(format!("k{i:08}")),
                    ValueData::F64Value(i as f64),
                    ValueData::TimestampMillisecondValue(i as i64),
                ])
            })
            .collect();
        put_rows(
            engine,
            region,
            Rows {
                schema: schema.clone(),
                rows,
            },
        )
        .await;
        start += count;
    }
}

// For this single-region SELECT *, Mito estimates the request from the first encoded row.
fn pending_write_bytes(batch: &RecordBatch) -> usize {
    let columns = batch.column_vectors("dst", batch.schema.clone()).unwrap();
    vectors_to_rows(columns.values(), 1)[0].encoded_len() * batch.num_rows()
}

fn gauge(name: &str) -> usize {
    let metrics = dump_metrics().unwrap();
    let prefix = format!("{name} ");
    metrics
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("missing gauge {name}"))
        .parse()
        .unwrap()
}

fn write_buffer_bytes() -> usize {
    gauge("greptime_mito_write_buffer_bytes")
}

fn worker_stalling_count() -> usize {
    gauge(r#"greptime_mito_write_stalling_count{worker="0"}"#)
}

async fn table_region_id(instance: &Instance, table_name: &str) -> RegionId {
    let table_id = instance
        .catalog_manager()
        .table(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, table_name, None)
        .await
        .unwrap()
        .unwrap()
        .table_info()
        .table_id();
    RegionId::new(table_id, 0)
}

async fn wait_until(description: &str, mut predicate: impl FnMut() -> bool) {
    timeout(WAIT_TIMEOUT, async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {description}"));
}

#[tokio::test(flavor = "multi_thread")]
async fn test_insert_select_stalls_on_memory_retained_by_flushed_scan() {
    common_telemetry::init_default_ut_logging();

    const STALL_THRESHOLD: usize = 4 * 1024 * 1024;
    const REJECT_THRESHOLD: usize = 8 * 1024 * 1024;

    let barrier = Arc::new(ScanBarrier::default());
    let plugins = Plugins::new();
    plugins.insert::<RegionQueryHandlerFactoryRef>(Arc::new(BarrierRegionQueryHandlerFactory {
        barrier: barrier.clone(),
    }));

    let mut standalone = GreptimeDbStandaloneBuilder::new("insert_select_flushed_scan_stall")
        .with_mito_config(MitoConfig {
            num_workers: 1,
            global_write_buffer_size: ReadableSize(STALL_THRESHOLD as u64),
            global_write_buffer_reject_size: ReadableSize(REJECT_THRESHOLD as u64),
            ..Default::default()
        })
        .with_query_options(QueryOptions {
            parallelism: 1,
            ..Default::default()
        })
        .with_slow_query_threshold(Duration::from_secs(3600))
        .with_event_recorder_options(disabled_event_recorder_options())
        .with_plugin(plugins)
        .build()
        .await;
    let frontend = standalone.fe_instance().clone();

    execute_sql(
        &frontend,
        "CREATE TABLE src ( \
             k STRING PRIMARY KEY, \
             v DOUBLE, \
             ts TIMESTAMP TIME INDEX \
         ) WITH ( \
             'memtable.type' = 'bulk', \
             'memtable.bulk.max_merge_groups' = '0' \
         )",
    )
    .await;
    execute_sql(
        &frontend,
        "CREATE TABLE dst ( \
             k STRING PRIMARY KEY, \
             v DOUBLE, \
             ts TIMESTAMP TIME INDEX \
         )",
    )
    .await;

    let src_region = table_region_id(&frontend, "src").await;
    let dst_region = table_region_id(&frontend, "dst").await;
    let engine = &standalone.mito_engine;
    populate_source(engine, src_region).await;
    assert_eq!(
        0,
        engine.region_statistic(src_region).unwrap().sst_num,
        "src flushed before the scan started"
    );

    let paused = barrier.arm(src_region);
    let frontend_for_dml = frontend.clone();
    let mut dml_handle = tokio::spawn(async move {
        try_execute_sql(&frontend_for_dml, "INSERT INTO dst SELECT * FROM src").await
    });

    let first = timeout(WAIT_TIMEOUT, paused)
        .await
        .expect("INSERT INTO ... SELECT did not reach the first-batch barrier")
        .expect("source scan ended before the first batch");
    assert_eq!(SMALL_BATCH_ROWS, first.num_rows());
    let expected_blocked_scan_bytes = BATCHES_UNTIL_BLOCKED * first.logical_slice_memory_size();
    let pending_bytes = pending_write_bytes(&first);
    drop(first);

    // The producer publishes scan metrics before awaiting each send.
    wait_until("Datanode scan producer to fill the bounded channel", || {
        barrier.scanned_bytes() == Some(expected_blocked_scan_bytes)
    })
    .await;

    // Flush `src` synchronously so the Mito worker processes the flush completion notification
    // before `exec_dml_statement` submits the destination write.
    execute_sql(&frontend, "ADMIN FLUSH_TABLE('src')").await;
    let src_stat = engine.region_statistic(src_region).unwrap();
    assert_eq!(
        0, src_stat.memtable_size,
        "src still has unflushed memtable data"
    );
    assert!(src_stat.sst_num >= 1, "src did not produce an SST on flush");

    let retained_bytes = write_buffer_bytes();
    assert!(
        retained_bytes >= STALL_THRESHOLD,
        "open SQL scan retained only {retained_bytes} bytes (< {STALL_THRESHOLD})"
    );
    assert!(
        retained_bytes + pending_bytes < REJECT_THRESHOLD,
        "retained bytes ({retained_bytes}) + pending batch ({pending_bytes}) >= reject threshold ({REJECT_THRESHOLD})"
    );
    assert_eq!(0, worker_stalling_count());
    barrier.resume.notify_one();
    wait_until("destination write to stall in Mito", || {
        worker_stalling_count() == 1
    })
    .await;

    // Confirm the circular wait holds: the DML statement does not finish, `dst` applies no
    // rows, and the Datanode scan producer stays blocked on the full channel.
    assert!(
        timeout(Duration::from_millis(200), &mut dml_handle)
            .await
            .is_err(),
        "INSERT INTO ... SELECT unexpectedly finished while stalled on its own scan memory"
    );
    let dst_stat = engine.region_statistic(dst_region).unwrap();
    assert_eq!(
        0, dst_stat.num_rows,
        "stalled destination write reached dst"
    );
    assert_eq!(1, worker_stalling_count());
    assert_eq!(1, barrier.consumed.load(Ordering::Relaxed));
    assert_eq!(Some(expected_blocked_scan_bytes), barrier.scanned_bytes());

    // Cancelling the statement releases the scan. The submitted write may still run.
    dml_handle.abort();
    assert!(dml_handle.await.unwrap_err().is_cancelled());
    wait_until("scan memory release and stalled write dequeue", || {
        write_buffer_bytes() < STALL_THRESHOLD && worker_stalling_count() == 0
    })
    .await;

    standalone.datanode.shutdown().await.unwrap();
}
