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

//! Table-scoped RecordBatch accumulation before bulk routing and encoding.

mod batch;
mod flow_notifier;
mod metrics;
mod pending_batch;
mod pending_worker;

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use common_batcher::flush_limiter::FlushLimiter;
use common_batcher::flush_policy::timing::TimingFlushPolicy;
use common_batcher::request_limiter::RequestLimiter;
use common_batcher::worker_registry::WorkerRegistry;
use common_error::ext::BoxedError;
use common_query::{Output, WriteProgress};
use operator::batcher::{PendingRowsBatcher, PendingRowsPermit};
use operator::error::{ExternalSnafu, Result, UnexpectedSnafu};
use operator::insert::Inserter;
use session::context::QueryContextRef;
use snafu::ResultExt;
use table::metadata::TableInfoRef;
use tokio::sync::{Semaphore, broadcast, oneshot};

use crate::batcher::table::flow_notifier::FlowNotifier;
use crate::batcher::table::metrics::PENDING_WORKERS;
use crate::batcher::table::pending_batch::PendingBatch;
use crate::batcher::table::pending_worker::{WorkerCommand, start_worker};
use crate::batcher::{pending_rows_batch_sync_enabled, submission_output, worker_idle_timeout};
use crate::request_memory_limiter::ServerMemoryLimiter;

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct BatchKey {
    catalog: String,
    schema: String,
    table_name: String,
    skip_wal: bool,
}

// Match Prom batching: group by table name and keep WAL policies separate.
fn batch_key_from_ctx(table_name: &str, ctx: &QueryContextRef) -> BatchKey {
    BatchKey {
        catalog: ctx.current_catalog().to_string(),
        schema: ctx.current_schema().clone(),
        table_name: table_name.to_string(),
        skip_wal: ctx.skip_wal(),
    }
}

type PendingWorkers = WorkerRegistry<BatchKey, WorkerCommand>;

/// Admission and worker lookup for table-scoped bulk writes.
pub struct TablePendingRowsBatcher {
    workers: Arc<PendingWorkers>,
    flush_policy: TimingFlushPolicy,
    flush_limiter: FlushLimiter,
    request_limiter: RequestLimiter,
    memory_limiter: ServerMemoryLimiter,
    worker_channel_capacity: usize,
    pending_rows_batch_sync: bool,
    worker_idle_timeout: Duration,
    inserter: Arc<Inserter>,
    flow_notifier: FlowNotifier,
    shutdown: broadcast::Sender<()>,
}

impl TablePendingRowsBatcher {
    /// Creates a shared timing batcher, rejecting disabled or unsupported limits.
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        flush_interval: Duration,
        max_batch_rows: usize,
        max_concurrent_flushes: usize,
        worker_channel_capacity: usize,
        max_inflight_requests: usize,
        flow_notification_queue_capacity: NonZeroUsize,
        memory_limiter: ServerMemoryLimiter,
        inserter: Arc<Inserter>,
    ) -> Option<Arc<Self>> {
        if worker_channel_capacity == 0
            || worker_channel_capacity > Semaphore::MAX_PERMITS
            || max_inflight_requests == 0
            || max_inflight_requests > Semaphore::MAX_PERMITS
        {
            return None;
        }
        let flush_policy = TimingFlushPolicy::try_new(flush_interval, max_batch_rows)?;
        let flush_limiter = FlushLimiter::try_new(max_concurrent_flushes)?;
        let request_limiter = RequestLimiter::try_new(max_inflight_requests)?;
        let flow_notifier = FlowNotifier::new(
            inserter.table_flownode_set_cache().clone(),
            inserter.node_manager().clone(),
            flow_notification_queue_capacity,
        )?;
        let (shutdown, _) = broadcast::channel(1);
        PENDING_WORKERS.set(0);
        Some(Arc::new(Self {
            workers: Arc::new(WorkerRegistry::new()),
            flush_policy,
            flush_limiter,
            request_limiter,
            memory_limiter,
            worker_channel_capacity,
            pending_rows_batch_sync: pending_rows_batch_sync_enabled(),
            worker_idle_timeout: worker_idle_timeout(flush_interval),
            inserter,
            flow_notifier,
            shutdown,
        }))
    }

    async fn send_to_worker(&self, key: &BatchKey, command: WorkerCommand) {
        let mut started = false;
        self.workers
            .submit(key, self.worker_channel_capacity, command, |tx, rx| {
                start_worker(
                    key.clone(),
                    tx,
                    self.workers.clone(),
                    rx,
                    self.shutdown.clone(),
                    self.flush_policy,
                    self.flush_limiter.clone(),
                    self.inserter.clone(),
                    self.flow_notifier.clone(),
                    self.worker_idle_timeout,
                );
                started = true;
            })
            .await;
        if started {
            PENDING_WORKERS.set(self.workers.len().await as i64);
        }
    }
}

impl Drop for TablePendingRowsBatcher {
    fn drop(&mut self) {
        let _ = self.shutdown.send(());
    }
}

#[async_trait]
impl PendingRowsBatcher for TablePendingRowsBatcher {
    fn memory_limit_bytes(&self) -> u64 {
        self.memory_limiter.limit_bytes()
    }

    /// Acquires once per original request, before submitting any of its tables.
    /// Retain a clone in every submission until its flush has completed.
    async fn acquire(&self, estimated_bytes: usize, held_bytes: u64) -> Result<PendingRowsPermit> {
        let permit = self.request_limiter.acquire().await.map_err(|_| {
            UnexpectedSnafu {
                violated: "batcher admission closed".to_string(),
            }
            .build()
        })?;
        let memory = self
            .memory_limiter
            .reserve_conversion_memory(estimated_bytes, held_bytes)
            .map_err(BoxedError::new)
            .context(ExternalSnafu)?;
        Ok(Arc::new((permit, memory)))
    }

    /// Acknowledges according to the global batching policy. Cancellation does
    /// not retract an admitted submission. Flush failures may be partial writes.
    async fn submit(
        &self,
        table_info: TableInfoRef,
        batch: RecordBatch,
        ctx: QueryContextRef,
        permit: PendingRowsPermit,
    ) -> Result<Output> {
        let total_rows = batch.num_rows();
        let confirmed = ctx.confirmed_writes();
        if total_rows == 0 {
            return Ok(Output::new_with_affected_rows(0));
        }
        if table_info.catalog_name != ctx.current_catalog()
            || table_info.schema_name != ctx.current_schema()
        {
            return UnexpectedSnafu {
                violated: "batch table and request database differ".to_string(),
            }
            .fail();
        }
        let key = batch_key_from_ctx(&table_info.name, &ctx);
        let (response_tx, response_rx) = oneshot::channel();
        let progress = ctx.write_progress().cloned();
        let pending = PendingBatch {
            _completion: progress.as_ref().map(|progress| progress.start()),
            table_info,
            batch,
            ctx,
            response_tx,
            _permit: permit,
        };
        self.send_to_worker(&key, WorkerCommand::Submit(pending))
            .await;
        let completion = async move {
            response_rx.await.unwrap_or_else(|_| WriteProgress::failed(BoxedError::new(
                UnexpectedSnafu { violated: "batch worker stopped before acknowledging its write; storage outcome unknown".to_string() }.build()
            )))
        };
        submission_output(
            total_rows,
            completion,
            progress,
            self.pending_rows_batch_sync && !confirmed,
        )
        .await
        .context(ExternalSnafu)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use api::region::RegionResponse;
    use api::v1::helper::{tag_column_schema, time_index_column_schema};
    use api::v1::region::{RegionRequest, bulk_insert_request, region_request};
    use api::v1::value::ValueData;
    use api::v1::{ColumnDataType, Row, Rows, Value};
    use arrow::array::{ArrayRef, Int32Array, TimestampMillisecondArray};
    use arrow::datatypes::Schema as ArrowSchema;
    use arrow::record_batch::RecordBatch;
    use catalog::memory::MemoryCatalogManager;
    use common_batcher::flush_limiter::FlushLimiter;
    use common_batcher::flush_policy::timing::TimingFlushPolicy;
    use common_batcher::request_limiter::RequestLimiter;
    use common_batcher::worker_registry::WorkerRegistry;
    use common_catalog::consts::default_engine;
    use common_grpc::flight::FlightDecoder;
    use common_memory_manager::OnExhaustedPolicy;
    use common_meta::error::Result as MetaResult;
    use common_meta::peer::Peer;
    use common_meta::test_util::{MockDatanodeHandler, MockDatanodeManager};
    use common_query::OutputData;
    use common_query::request::QueryRequest;
    use common_recordbatch::SendableRecordBatchStream;
    use common_telemetry::info;
    use datatypes::schema::{ColumnDefaultConstraint, SchemaBuilder};
    use datatypes::value::Value as DtValue;
    use datatypes::vectors::{Int32Vector, TimestampMillisecondVector, VectorRef};
    use operator::batcher::PendingRowsBatcher;
    use operator::insert::Inserter;
    use operator::metrics::DIST_INGEST_ROW_COUNT;
    use operator::req_convert::insert::rows_to_record_batch;
    use operator::test_util::{
        create_partition_rule_manager, new_test_table_info, prepare_mocked_backend,
    };
    use session::context::{Channel, QueryContext};
    use store_api::storage::RegionId;
    use table::dist_table::DistTable;
    use table::metadata::TableInfoRef;
    use table::requests::InsertRequest;
    use tokio::sync::{broadcast, mpsc, oneshot};
    use tokio::time::timeout;

    use crate::batcher::table::flow_notifier::FlowNotifier;
    use crate::batcher::table::pending_batch::PendingBatch;
    use crate::batcher::table::pending_worker::{WorkerCommand, start_worker};
    use crate::batcher::table::{PendingWorkers, TablePendingRowsBatcher, batch_key_from_ctx};
    use crate::batcher::test_util::mock_table_flownode_cache;
    use crate::request_memory_limiter::ServerMemoryLimiter;

    #[derive(Clone)]
    struct BulkHandler {
        requests: Arc<Mutex<Vec<RecordBatch>>>,
        report_missing_row: bool,
        expected_skip_wal: bool,
        expected_schema: String,
    }

    #[async_trait::async_trait]
    impl MockDatanodeHandler for BulkHandler {
        async fn handle(&self, peer: &Peer, request: RegionRequest) -> MetaResult<RegionResponse> {
            assert_eq!(3, peer.id);
            assert_eq!(self.expected_schema, request.header.unwrap().dbname);
            let Some(region_request::Body::BulkInsert(request)) = request.body else {
                panic!("expected bulk insert")
            };
            assert_eq!(RegionId::new(1, 3).as_u64(), request.region_id);
            assert_eq!(self.expected_skip_wal, request.skip_wal);
            assert!(request.partition_expr_version.is_some());
            let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = request.body else {
                panic!("expected Arrow IPC")
            };
            let batch = FlightDecoder::try_from_schema_bytes(&ipc.schema)
                .unwrap()
                .try_decode_record_batch(&ipc.data_header, &ipc.payload)
                .unwrap();
            let rows = batch.num_rows();
            self.requests.lock().unwrap().push(batch);
            Ok(RegionResponse::new(
                rows - usize::from(self.report_missing_row),
            ))
        }

        async fn handle_query(
            &self,
            _: &Peer,
            _: QueryRequest,
        ) -> MetaResult<SendableRecordBatchStream> {
            panic!("batching must not query the datanode")
        }
    }

    #[tokio::test]
    async fn test_acknowledgement_preserves_admission() {
        use common_error::ext::ErrorExt;
        use common_error::status_code::StatusCode;
        use operator::error::UnexpectedSnafu;

        use crate::batcher::pending_rows_batch_sync_enabled;
        use crate::batcher::table::batch_key_from_ctx;
        use crate::batcher::table::pending_batch::notify_batches;

        for sync in [false, true] {
            for outcome in ["success", "failure", "cancel"] {
                let fail = outcome == "failure";
                let backend = prepare_mocked_backend().await;
                let nodes = Arc::new(MockDatanodeManager::new(BulkHandler {
                    requests: Arc::new(Mutex::new(Vec::new())),
                    report_missing_row: false,
                    expected_skip_wal: false,
                    expected_schema: "public".to_string(),
                }));
                let inserter = Arc::new(Inserter::new(
                    MemoryCatalogManager::new(),
                    create_partition_rule_manager(backend).await,
                    nodes,
                    mock_table_flownode_cache(1, vec![]).await,
                    true,
                ));
                let policy = if sync {
                    OnExhaustedPolicy::default()
                } else {
                    OnExhaustedPolicy::Fail
                };
                let memory = ServerMemoryLimiter::new(4096, policy);
                let mut batcher = TablePendingRowsBatcher::try_new(
                    Duration::from_secs(3600),
                    1,
                    1,
                    1,
                    1,
                    NonZeroUsize::new(1).unwrap(),
                    memory.clone(),
                    inserter,
                )
                .unwrap();
                assert_eq!(
                    batcher.pending_rows_batch_sync,
                    pending_rows_batch_sync_enabled()
                );
                Arc::get_mut(&mut batcher).unwrap().pending_rows_batch_sync = sync;
                assert!(batcher.acquire(4097, 0).await.is_err());
                let held = memory.try_acquire(3072).unwrap();
                let Err(error) = batcher.acquire(2048, held.granted_bytes()).await else {
                    panic!("body and conversion together exceed the entire quota");
                };
                assert_eq!(error.status_code(), StatusCode::RateLimited);
                let additional = batcher.acquire(1024, held.granted_bytes()).await.unwrap();
                assert_eq!(memory.used_bytes(), 4096);
                drop(additional);
                // The same occupied quota belongs to another request and can be released.
                let acquire = batcher.acquire(2048, 0);
                tokio::pin!(acquire);
                let std::task::Poll::Ready(Err(error)) = futures::poll!(acquire.as_mut()) else {
                    panic!("conversion memory must not wait while a request holds other permits");
                };
                assert_eq!(
                    error.status_code(),
                    if sync {
                        StatusCode::RuntimeResourcesExhausted
                    } else {
                        StatusCode::RateLimited
                    }
                );
                drop(held);
                assert_eq!(memory.used_bytes(), 0);
                let table = Arc::new(new_test_table_info(1, "ack", [0].into_iter()));
                let progress = Arc::new(session::write_progress::WriteProgress::default());
                let mut ctx = QueryContext::with("greptime", "public");
                ctx.set_write_progress(progress.clone());
                let ctx = Arc::new(ctx);
                let key = batch_key_from_ctx(&table.name, &ctx);
                // Hold the worker command to control completion independently of scheduling.
                let (_, receiver) = batcher.workers.get_or_create(key, 1).await;
                let mut receiver = receiver.unwrap();
                let batch = RecordBatch::try_from_iter(vec![(
                    "a",
                    Arc::new(Int32Array::from(vec![1])) as ArrayRef,
                )])
                .unwrap();
                let permit = batcher.acquire(2048, 0).await.unwrap();
                let submitter = batcher.clone();
                let submitted =
                    tokio::spawn(async move { submitter.submit(table, batch, ctx, permit).await });
                let WorkerCommand::Submit(pending) =
                    timeout(Duration::from_secs(5), receiver.recv())
                        .await
                        .unwrap()
                        .unwrap();
                let mut submitted = Some(submitted);
                let mut completion = None;
                if sync {
                    assert!(!submitted.as_ref().unwrap().is_finished());
                } else {
                    let mut output = timeout(Duration::from_secs(5), submitted.take().unwrap())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                    assert_eq!(output.extract_rows_and_cost().0, 1);
                    assert_eq!(output.meta.write_completions.len(), 1);
                    let mut pending = Box::pin(output.meta.write_completions.pop().unwrap().wait());
                    assert!(futures::poll!(pending.as_mut()).is_pending());
                    completion = Some(pending);
                }
                assert_eq!(progress.accepted(), !sync);
                assert_eq!(progress.written(), 0);
                if outcome == "cancel" {
                    if let Some(submitted) = submitted.take() {
                        submitted.abort();
                        assert!(submitted.await.unwrap_err().is_cancelled());
                    }
                    drop(completion.take());
                }
                assert_eq!(memory.used_bytes(), 2048);
                // Early acknowledgement must not release capacity before completion.
                let acquire = batcher.acquire(0, 0);
                tokio::pin!(acquire);
                assert!(futures::poll!(acquire.as_mut()).is_pending());
                let result = if fail {
                    Err(Arc::new(
                        UnexpectedSnafu {
                            violated: "flush failed".to_string(),
                        }
                        .build(),
                    ))
                } else {
                    Ok(())
                };
                notify_batches(vec![pending], result);
                assert_eq!(memory.used_bytes(), 0);
                if let Some(submitted) = submitted {
                    let result = timeout(Duration::from_secs(5), submitted)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(result.is_err(), fail);
                    if !fail {
                        let output = result.unwrap();
                        assert_eq!(output.extract_rows_and_cost().0, 1);
                        assert!(output.meta.write_completions.is_empty());
                    }
                }
                if let Some(completion) = completion {
                    let result = timeout(Duration::from_secs(5), completion).await.unwrap();
                    assert_eq!(result.is_err(), fail);
                }
                timeout(Duration::from_secs(5), acquire)
                    .await
                    .unwrap()
                    .unwrap();
            }
        }
    }

    fn rows(value: i32) -> Rows {
        Rows {
            schema: vec![
                tag_column_schema("a", ColumnDataType::Int32),
                time_index_column_schema("ts", ColumnDataType::TimestampMillisecond),
            ],
            rows: vec![Row {
                values: vec![
                    Value {
                        value_data: Some(ValueData::I32Value(value)),
                    },
                    Value {
                        value_data: Some(ValueData::TimestampMillisecondValue(
                            1000 + i64::from(value),
                        )),
                    },
                ],
            }],
        }
    }

    async fn run_bulk_case(
        max_batch_rows: usize,
        report_missing_row: bool,
        shared_request: bool,
    ) -> usize {
        run_bulk_case_with_wal(max_batch_rows, report_missing_row, shared_request, false).await
    }

    async fn run_bulk_case_with_wal(
        max_batch_rows: usize,
        report_missing_row: bool,
        shared_request: bool,
        skip_wal: bool,
    ) -> usize {
        let backend = prepare_mocked_backend().await;
        let partitions = create_partition_rule_manager(backend.clone()).await;
        let captured = Arc::new(Mutex::new(Vec::new()));
        // Isolate the database counter across concurrent test cases.
        static NEXT_DATABASE: AtomicUsize = AtomicUsize::new(0);
        let schema_name = format!(
            "ingest_count_{}",
            NEXT_DATABASE.fetch_add(1, Ordering::Relaxed)
        );
        let nodes = Arc::new(MockDatanodeManager::new(BulkHandler {
            requests: captured.clone(),
            report_missing_row,
            expected_skip_wal: skip_wal,
            expected_schema: schema_name.clone(),
        }));
        let inserter = Arc::new(Inserter::new(
            MemoryCatalogManager::new(),
            partitions.clone(),
            nodes.clone(),
            mock_table_flownode_cache(1, vec![]).await,
            true,
        ));
        let mut table = new_test_table_info(1, "table_1", [1, 2, 3].into_iter());
        table.schema_name = schema_name;
        table.meta.engine = default_engine().to_string();
        let mut columns = table.meta.schema.column_schemas().to_vec();
        columns[2] = columns[2]
            .clone()
            .with_default_constraint(Some(ColumnDefaultConstraint::Value(DtValue::Int32(7))))
            .unwrap();
        table.meta.schema = Arc::new(
            SchemaBuilder::try_from(columns)
                .unwrap()
                .version(123)
                .build()
                .unwrap(),
        );
        let table = Arc::new(table);
        let first = rows_to_record_batch(&rows(1), &table).unwrap();
        let second = rows_to_record_batch(&rows(2), &table).unwrap();
        // Keep timer/concurrency/workload fixed; only the supplied row threshold
        // determines whether these two submissions share a bulk request.
        let batcher: Arc<dyn PendingRowsBatcher> = TablePendingRowsBatcher::try_new(
            Duration::from_secs(3600),
            max_batch_rows,
            1,
            4,
            if shared_request { 1 } else { 4 },
            NonZeroUsize::new(16).unwrap(),
            ServerMemoryLimiter::default(),
            inserter,
        )
        .unwrap();
        let context = |channel| {
            let mut ctx = QueryContext::with_channel("greptime", &table.schema_name, channel);
            ctx.set_batching_enabled(true);
            Arc::new(ctx)
        };
        let influx_ctx = context(Channel::Influx);
        let opentsdb_ctx = context(Channel::Opentsdb);
        let ingest_count =
            DIST_INGEST_ROW_COUNT.with_label_values(&[influx_ctx.get_db_string().as_str()]);
        assert_eq!(0, ingest_count.get());
        let (first_result, second_result) = timeout(Duration::from_secs(5), async {
            if shared_request {
                influx_ctx.set_skip_wal(skip_wal);
                opentsdb_ctx.set_skip_wal(skip_wal);
                let permit = batcher.acquire(0, 0).await.unwrap();
                let (first, second) = tokio::join!(
                    batcher.submit(table.clone(), first, influx_ctx, permit.clone()),
                    batcher.submit(table.clone(), second, opentsdb_ctx, permit),
                );
                (
                    first.map(|output| output.extract_rows_and_cost().0),
                    second.map(|output| output.extract_rows_and_cost().0),
                )
            } else {
                // TableInsertRequest owns the WAL policy even when its context disagrees.
                influx_ctx.set_skip_wal(!skip_wal);
                opentsdb_ctx.set_skip_wal(!skip_wal);
                let inserter = Inserter::new(
                    MemoryCatalogManager::new_with_table(DistTable::table(table.clone())),
                    partitions,
                    nodes,
                    mock_table_flownode_cache(1, vec![]).await,
                    true,
                )
                .with_pending_rows_batcher(Some(batcher));
                let request = |value: i32| InsertRequest {
                    catalog_name: table.catalog_name.clone(),
                    schema_name: table.schema_name.clone(),
                    table_name: table.name.clone(),
                    columns_values: HashMap::from([
                        (
                            "a".to_string(),
                            Arc::new(Int32Vector::from_slice([value])) as VectorRef,
                        ),
                        (
                            "ts".to_string(),
                            Arc::new(TimestampMillisecondVector::from_slice([
                                1000 + i64::from(value)
                            ])) as VectorRef,
                        ),
                    ]),
                    skip_wal,
                };
                let (first, second) = tokio::join!(
                    inserter.handle_table_insert(request(1), influx_ctx),
                    inserter.handle_table_insert(request(2), opentsdb_ctx),
                );
                (
                    first.map(|output| match output.data {
                        OutputData::AffectedRows(rows) => rows,
                        _ => panic!("expected affected rows"),
                    }),
                    second.map(|output| match output.data {
                        OutputData::AffectedRows(rows) => rows,
                        _ => panic!("expected affected rows"),
                    }),
                )
            }
        })
        .await
        .expect("the row threshold did not dispatch the combined bulk insert");
        if report_missing_row {
            assert!(first_result.is_err());
            assert!(second_result.is_err());
        } else {
            assert_eq!(1, first_result.unwrap());
            assert_eq!(1, second_result.unwrap());
        }
        assert_eq!(if report_missing_row { 0 } else { 2 }, ingest_count.get());
        let requests = captured.lock().unwrap();
        let mut actual_rows = Vec::new();
        for batch in requests.iter() {
            assert_eq!(
                vec!["a", "ts", "b"],
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>()
            );
            let a = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let ts = batch
                .column(1)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            let b = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            actual_rows.extend(
                (0..batch.num_rows())
                    .map(|index| (a.value(index), ts.value(index), b.value(index))),
            );
        }
        actual_rows.sort_unstable();
        assert_eq!(vec![(1, 1001, 7), (2, 1002, 7)], actual_rows);
        requests.len()
    }

    #[tokio::test]
    async fn test_inserter_counts_batched_rows_once() {
        for report_missing_row in [false, true] {
            assert_eq!(1, run_bulk_case(2, report_missing_row, false).await);
        }
    }

    #[tokio::test]
    async fn test_row_threshold_ablation_reduces_bulk_requests() {
        for repetition in 0..2 {
            let direct_count = run_bulk_case(1, false, false).await;
            let combined_count = run_bulk_case(2, false, false).await;
            assert_eq!(2, direct_count);
            assert_eq!(1, combined_count);
            info!(
                "repetition={repetition} rows=2 threshold=1 bulk_requests={direct_count}; threshold=2 bulk_requests={combined_count}"
            );
        }
    }

    #[tokio::test]
    async fn test_original_request_shares_one_admission_slot() {
        assert_eq!(1, run_bulk_case(2, false, true).await);
    }

    #[tokio::test]
    async fn test_bulk_preserves_skip_wal() {
        for skip_wal in [false, true] {
            assert_eq!(1, run_bulk_case_with_wal(2, false, false, skip_wal).await);
        }
    }

    #[tokio::test]
    async fn test_exemplar_coalesced_table_flush_retains_each_requests_progress() {
        #[derive(Clone)]
        struct PartialHandler;
        #[async_trait::async_trait]
        impl MockDatanodeHandler for PartialHandler {
            async fn handle(&self, _: &Peer, request: RegionRequest) -> MetaResult<RegionResponse> {
                let Some(region_request::Body::BulkInsert(request)) = request.body else {
                    panic!("expected bulk")
                };
                let Some(bulk_insert_request::Body::ArrowIpc(ipc)) = request.body else {
                    panic!("expected Arrow")
                };
                let batch = FlightDecoder::try_from_schema_bytes(&ipc.schema)
                    .unwrap()
                    .try_decode_record_batch(&ipc.data_header, &ipc.payload)
                    .unwrap();
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                if values.values().contains(&20) {
                    return common_meta::error::UnexpectedSnafu {
                        err_msg: "lost acknowledgement",
                    }
                    .fail();
                }
                Ok(RegionResponse::new(batch.num_rows()))
            }
            async fn handle_query(
                &self,
                _: &Peer,
                _: QueryRequest,
            ) -> MetaResult<SendableRecordBatchStream> {
                unreachable!()
            }
        }
        for sync in [false, true] {
            let partitions = create_partition_rule_manager(prepare_mocked_backend().await).await;
            let inserter = Arc::new(Inserter::new(
                MemoryCatalogManager::new(),
                partitions,
                Arc::new(MockDatanodeManager::new(PartialHandler)),
                mock_table_flownode_cache(1, vec![]).await,
                true,
            ));
            let mut batcher = TablePendingRowsBatcher::try_new(
                Duration::from_secs(3600),
                3,
                1,
                4,
                4,
                NonZeroUsize::new(16).unwrap(),
                ServerMemoryLimiter::default(),
                inserter,
            )
            .unwrap();
            Arc::get_mut(&mut batcher).unwrap().pending_rows_batch_sync = sync;
            let table = Arc::new(new_test_table_info(1, "table_1", [1, 2, 3].into_iter()));
            let mut first = rows(1);
            first.rows.extend(rows(20).rows);
            let first = rows_to_record_batch(&first, &table).unwrap();
            let second = rows_to_record_batch(&rows(2), &table).unwrap();
            let counters =
                [0, 1].map(|_| Arc::new(session::write_progress::WriteProgress::default()));
            let contexts = counters.each_ref().map(|counter| {
                let mut ctx = QueryContext::arc().with_confirmed_writes();
                ctx.set_write_progress(counter.clone());
                Arc::new(ctx)
            });
            let first_permit = batcher.acquire(0, 0).await.unwrap();
            let second_permit = batcher.acquire(0, 0).await.unwrap();
            let (first, second) = tokio::join!(
                batcher.submit(table.clone(), first, contexts[0].clone(), first_permit),
                batcher.submit(table, second, contexts[1].clone(), second_permit),
            );
            let first = timeout(Duration::from_secs(5), first.unwrap().write_progress())
                .await
                .unwrap();
            let second = timeout(Duration::from_secs(5), second.unwrap().write_progress())
                .await
                .unwrap();
            assert_eq!(first.affected_rows, 1);
            assert!(first.error.is_some());
            assert_eq!(second.affected_rows, 1);
            assert!(second.error.is_none());
            for counter in counters {
                counter.wait().await;
                assert_eq!(counter.written(), 1);
            }
        }
    }

    #[test]
    fn test_batch_key_uses_name_and_wal_policy() {
        let ctx = QueryContext::arc();
        let table = new_test_table_info(1, "table_1", [1, 2, 3].into_iter());
        let key = batch_key_from_ctx(&table.name, &ctx);
        assert_ne!(key, batch_key_from_ctx("table_2", &ctx));
        for (catalog, schema) in [("other", "public"), ("greptime", "other")] {
            let other = Arc::new(QueryContext::with_channel(catalog, schema, Channel::Influx));
            assert_ne!(key, batch_key_from_ctx(&table.name, &other));
        }
        ctx.set_skip_wal(true);
        assert_ne!(key, batch_key_from_ctx(&table.name, &ctx));
    }

    const WORKER_TIMEOUT: Duration = Duration::from_secs(5);

    #[derive(Clone)]
    struct GatedHandler {
        inner: BulkHandler,
        entered: mpsc::UnboundedSender<oneshot::Sender<()>>,
    }

    #[async_trait::async_trait]
    impl MockDatanodeHandler for GatedHandler {
        async fn handle(&self, peer: &Peer, request: RegionRequest) -> MetaResult<RegionResponse> {
            let response = self.inner.handle(peer, request).await?;
            let (release_tx, release_rx) = oneshot::channel();
            self.entered.send(release_tx).unwrap();
            release_rx.await.unwrap();
            Ok(response)
        }

        async fn handle_query(
            &self,
            _: &Peer,
            _: QueryRequest,
        ) -> MetaResult<SendableRecordBatchStream> {
            panic!("worker must not query the datanode")
        }
    }

    struct WorkerTest {
        tx: mpsc::Sender<WorkerCommand>,
        shutdown: broadcast::Sender<()>,
        workers: Arc<PendingWorkers>,
        table: TableInfoRef,
        entered: mpsc::UnboundedReceiver<oneshot::Sender<()>>,
        flush_limiter: FlushLimiter,
    }

    impl Drop for WorkerTest {
        fn drop(&mut self) {
            let _ = self.shutdown.send(());
        }
    }

    impl WorkerTest {
        async fn new(max_rows: usize, max_flushes: usize) -> Self {
            Self::with_capacity(max_rows, max_flushes, 1).await
        }

        async fn with_capacity(max_rows: usize, max_flushes: usize, capacity: usize) -> Self {
            Self::start(max_rows, max_flushes, capacity, Duration::from_secs(10800)).await
        }

        async fn start(
            max_rows: usize,
            max_flushes: usize,
            capacity: usize,
            idle_timeout: Duration,
        ) -> Self {
            let backend = prepare_mocked_backend().await;
            let partitions = create_partition_rule_manager(backend.clone()).await;
            let (entered_tx, entered) = mpsc::unbounded_channel();
            let nodes = Arc::new(MockDatanodeManager::new(GatedHandler {
                inner: BulkHandler {
                    requests: Arc::new(Mutex::new(Vec::new())),
                    report_missing_row: false,
                    expected_skip_wal: false,
                    expected_schema: "public".to_string(),
                },
                entered: entered_tx,
            }));
            let cache = mock_table_flownode_cache(1, vec![]).await;
            let notifier =
                FlowNotifier::new(cache.clone(), nodes.clone(), NonZeroUsize::new(16).unwrap())
                    .unwrap();
            let inserter = Arc::new(Inserter::new(
                MemoryCatalogManager::new(),
                partitions,
                nodes,
                cache,
                true,
            ));
            let table = Arc::new(new_test_table_info(1, "table_1", [1, 2, 3].into_iter()));
            let key = batch_key_from_ctx(&table.name, &QueryContext::arc());
            let workers = Arc::new(WorkerRegistry::new());
            let (tx, rx) = mpsc::channel(capacity);
            workers.get_or_insert_with(key.clone(), || tx.clone()).await;
            let (shutdown, _) = broadcast::channel(1);
            let flush_limiter = FlushLimiter::try_new(max_flushes).unwrap();
            start_worker(
                key,
                tx.clone(),
                workers.clone(),
                rx,
                shutdown.clone(),
                TimingFlushPolicy::try_new(Duration::from_secs(3600), max_rows).unwrap(),
                flush_limiter.clone(),
                inserter,
                notifier,
                idle_timeout,
            );
            Self {
                tx,
                shutdown,
                workers,
                table,
                entered,
                flush_limiter,
            }
        }

        async fn submit(
            &self,
            count: usize,
            changed_schema: bool,
        ) -> oneshot::Receiver<common_query::WriteProgress> {
            self.submit_with_table(count, changed_schema, self.table.clone())
                .await
        }

        async fn submit_with_table(
            &self,
            count: usize,
            changed_schema: bool,
            table_info: TableInfoRef,
        ) -> oneshot::Receiver<common_query::WriteProgress> {
            let response_rx = self.enqueue(count, changed_schema, table_info).await;
            // With capacity one, this proves the submitted command was dequeued.
            drop(
                timeout(WORKER_TIMEOUT, self.tx.reserve())
                    .await
                    .unwrap()
                    .unwrap(),
            );
            response_rx
        }

        async fn enqueue(
            &self,
            count: usize,
            changed_schema: bool,
            table_info: TableInfoRef,
        ) -> oneshot::Receiver<common_query::WriteProgress> {
            let (command, response_rx) = self.command(count, changed_schema, table_info).await;
            self.tx.send(command).await.unwrap();
            response_rx
        }

        async fn command(
            &self,
            count: usize,
            changed_schema: bool,
            table_info: TableInfoRef,
        ) -> (
            WorkerCommand,
            oneshot::Receiver<common_query::WriteProgress>,
        ) {
            let mut input = rows(1);
            input.rows = vec![input.rows[0].clone(); count];
            let mut batch = rows_to_record_batch(&input, &self.table).unwrap();
            if changed_schema {
                let schema = ArrowSchema::new_with_metadata(
                    batch.schema().fields().clone(),
                    [("test_version".to_string(), "2".to_string())]
                        .into_iter()
                        .collect(),
                );
                batch = RecordBatch::try_new(Arc::new(schema), batch.columns().to_vec()).unwrap();
            }
            let limiter = RequestLimiter::try_new(1).unwrap();
            let (response_tx, response_rx) = oneshot::channel();
            let command = WorkerCommand::Submit(PendingBatch {
                _completion: None,
                table_info,
                batch,
                ctx: QueryContext::arc(),
                response_tx,
                _permit: limiter.acquire().await.unwrap(),
            });
            (command, response_rx)
        }

        async fn entered(&mut self) -> oneshot::Sender<()> {
            timeout(WORKER_TIMEOUT, self.entered.recv())
                .await
                .expect("flush did not reach datanode")
                .unwrap()
        }

        async fn stopped(&self) {
            timeout(WORKER_TIMEOUT, async {
                while !self.workers.is_empty().await {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("worker did not remove its registry entry");
        }
    }

    #[tokio::test]
    async fn test_same_schema_flushes_overlap() {
        let mut worker = WorkerTest::new(1, 2).await;
        let first = worker.submit(1, false).await;
        let first_release = worker.entered().await;
        let second = worker.submit(1, false).await;
        let second_release = worker.entered().await;
        // Both RPCs reached the datanode before either was allowed to complete.
        first_release.send(()).unwrap();
        second_release.send(()).unwrap();
        timeout(WORKER_TIMEOUT, first)
            .await
            .unwrap()
            .unwrap()
            .into_result()
            .unwrap();
        timeout(WORKER_TIMEOUT, second)
            .await
            .unwrap()
            .unwrap()
            .into_result()
            .unwrap();
        worker.shutdown.send(()).unwrap();
        worker.stopped().await;
    }

    #[tokio::test]
    async fn test_schema_change_waits_for_prior_flush() {
        let mut worker = WorkerTest::new(1, 2).await;
        let first = worker.submit(1, false).await;
        let first_release = worker.entered().await;
        let second = worker.submit(1, true).await;
        // A second flush permit is free, but the schema barrier must withhold the RPC.
        assert!(
            timeout(Duration::from_millis(100), worker.entered.recv())
                .await
                .is_err()
        );
        first_release.send(()).unwrap();
        let second_release = worker.entered().await;
        second_release.send(()).unwrap();
        timeout(WORKER_TIMEOUT, first)
            .await
            .unwrap()
            .unwrap()
            .into_result()
            .unwrap();
        timeout(WORKER_TIMEOUT, second)
            .await
            .unwrap()
            .unwrap()
            .into_result()
            .unwrap();
        worker.shutdown.send(()).unwrap();
        worker.stopped().await;
    }

    #[tokio::test]
    async fn test_table_identity_change_flushes_pending_rows_before_switching() {
        for recreated in [false, true] {
            let mut worker = WorkerTest::new(2, 2).await;
            let first = worker.submit(1, false).await;
            let mut changed = (*worker.table).clone();
            if recreated {
                changed.ident.table_id = 2;
            } else {
                changed.ident.version += 1;
            }
            let mut second = worker.submit_with_table(2, false, Arc::new(changed)).await;
            // The first batch is below max_rows but must be flushed on identity change.
            let first_release = worker.entered().await;
            assert!(
                timeout(Duration::from_millis(100), worker.entered.recv())
                    .await
                    .is_err()
            );
            assert!(
                timeout(Duration::from_millis(100), &mut second)
                    .await
                    .is_err()
            );
            first_release.send(()).unwrap();
            timeout(WORKER_TIMEOUT, first)
                .await
                .unwrap()
                .unwrap()
                .into_result()
                .unwrap();
            if recreated {
                // The recreated table has no route in this fixture; its error belongs only to it.
                assert!(
                    timeout(WORKER_TIMEOUT, second)
                        .await
                        .unwrap()
                        .unwrap()
                        .into_result()
                        .is_err()
                );
            } else {
                let second_release = worker.entered().await;
                second_release.send(()).unwrap();
                timeout(WORKER_TIMEOUT, second)
                    .await
                    .unwrap()
                    .unwrap()
                    .into_result()
                    .unwrap();
            }
            worker.shutdown.send(()).unwrap();
            worker.stopped().await;
        }
    }

    #[tokio::test]
    async fn test_shutdown_flushes_inline_without_joining_inflight() {
        let mut worker = WorkerTest::new(2, 1).await;
        let mut first = worker.submit(2, false).await;
        let first_release = worker.entered().await;
        let pending = worker.submit(1, false).await;
        worker.shutdown.send(()).unwrap();
        // The normal flush owns the sole permit. Shutdown must still start pending inline.
        let pending_release = worker.entered().await;
        pending_release.send(()).unwrap();
        timeout(WORKER_TIMEOUT, pending)
            .await
            .unwrap()
            .unwrap()
            .into_result()
            .unwrap();
        worker.stopped().await;
        assert!(matches!(
            first.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        first_release.send(()).unwrap();
        timeout(WORKER_TIMEOUT, first)
            .await
            .unwrap()
            .unwrap()
            .into_result()
            .unwrap();
    }

    #[tokio::test]
    async fn test_shutdown_drains_queued_submissions() {
        const QUEUED: usize = 16;
        const MAX_ROWS: usize = QUEUED + 2;
        let mut worker = WorkerTest::with_capacity(MAX_ROWS, 2, QUEUED + 1).await;
        let first = worker.enqueue(MAX_ROWS, false, worker.table.clone()).await;
        let first_release = worker.entered().await;
        // The schema change parks the worker on the in-flight flush, so later
        // submissions stay queued until shutdown is already pending.
        let mut receivers = vec![worker.enqueue(1, true, worker.table.clone()).await];
        timeout(WORKER_TIMEOUT, async {
            while worker.tx.capacity() != worker.tx.max_capacity() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        for _ in 0..QUEUED {
            receivers.push(worker.enqueue(1, true, worker.table.clone()).await);
        }
        worker.shutdown.send(()).unwrap();
        first_release.send(()).unwrap();
        worker.entered().await.send(()).unwrap();
        timeout(WORKER_TIMEOUT, first)
            .await
            .unwrap()
            .unwrap()
            .into_result()
            .unwrap();
        for receiver in receivers {
            let progress = timeout(WORKER_TIMEOUT, receiver)
                .await
                .unwrap()
                .expect("queued submission was dropped on shutdown");
            assert_eq!(1, progress.into_result().unwrap());
        }
        worker.stopped().await;
    }

    #[tokio::test]
    async fn test_idle_close_flushes_late_submission_under_the_limiter() {
        // Long enough that the reservation below is taken before the idle close.
        let mut worker = WorkerTest::start(2, 1, 1, Duration::from_secs(1)).await;
        let held = worker.flush_limiter.acquire().await.unwrap();
        // A send permit taken before the idle close can still deliver afterwards.
        let reserved = worker.tx.reserve().await.unwrap();
        timeout(WORKER_TIMEOUT, worker.tx.closed()).await.unwrap();
        let (command, response) = worker.command(1, false, worker.table.clone()).await;
        reserved.send(command);
        assert!(
            timeout(Duration::from_millis(300), worker.entered.recv())
                .await
                .is_err(),
            "the final flush of an idle worker bypassed the flush limiter"
        );
        drop(held);
        worker.entered().await.send(()).unwrap();
        timeout(WORKER_TIMEOUT, response)
            .await
            .unwrap()
            .unwrap()
            .into_result()
            .unwrap();
        worker.stopped().await;
    }

    #[tokio::test]
    async fn test_shutdown_stops_waiting_for_a_flush_permit() {
        let mut worker = WorkerTest::new(1, 1).await;
        let first = worker.submit(1, false).await;
        let first_release = worker.entered().await;
        // The only permit is held by the first flush, so the worker waits for it here.
        let second = worker.submit(1, false).await;
        worker.shutdown.send(()).unwrap();
        // Shutdown flushes inline instead of waiting behind the held permit.
        let second_release = worker.entered().await;
        second_release.send(()).unwrap();
        timeout(WORKER_TIMEOUT, second)
            .await
            .unwrap()
            .unwrap()
            .into_result()
            .unwrap();
        first_release.send(()).unwrap();
        timeout(WORKER_TIMEOUT, first)
            .await
            .unwrap()
            .unwrap()
            .into_result()
            .unwrap();
        worker.stopped().await;
    }
}
