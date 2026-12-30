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

mod batch;
mod batch_convert;
mod ddl;
mod flow_notifier;
mod pending_worker;
mod region_write;
#[cfg(any(test, feature = "testing"))]
pub mod submission;
mod tables;
#[cfg(test)]
pub(crate) mod test_util;

use std::collections::HashMap;
use std::future::{Future, ready};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use api::v1::RowInsertRequests;
use catalog::CatalogManagerRef;
use common_batcher::flush_limiter::FlushLimiter;
use common_batcher::flush_policy::timing::TimingFlushPolicy;
use common_batcher::request_limiter::RequestLimiter;
use common_batcher::worker_registry::WorkerRegistry;
use common_error::ext::BoxedError;
use common_meta::cache::TableFlownodeSetCacheRef;
use common_meta::node_manager::NodeManagerRef;
use common_query::{Output, WriteCompletion, WriteProgress};
use common_time::TimeToLive;
use common_time::timestamp::TimeUnit;
use meter_core::data::MeterRecord;
use meter_macros::write_meter;
use operator::batcher::DdlBatcher;
use operator::insert::is_bulk_logical_table;
use operator::write_dispatcher::WriteDispatcherRef;
use partition::manager::PartitionRuleManagerRef;
use session::context::QueryContextRef;
use snafu::ResultExt;
use store_api::mito_engine_options::TTL_KEY;
use table::table_name::TableName;
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::batcher::flow_notifier::{FlowNotifier, start_flow_notification_worker};
pub use crate::batcher::logical_table::batch::flush_batch_physical;
pub use crate::batcher::logical_table::batch_convert::{RecordBatchWithTsIdx, TableBatch};
use crate::batcher::logical_table::ddl::LogicalTableDdlHandler;
use crate::batcher::logical_table::pending_worker::{
    PendingWorker, WorkerCommand, remove_worker_if_same_channel, start_worker,
};
pub use crate::batcher::logical_table::region_write::{
    PhysicalFlushCatalogProvider, PhysicalFlushPartitionProvider, PhysicalFlushWriteDispatcher,
    PhysicalTableMetadata,
};
pub use crate::batcher::logical_table::tables::{
    PendingRowsSchemaAlterer, PendingRowsSchemaAltererRef,
};
use crate::batcher::pending_rows_batch_sync_enabled;
use crate::error;
use crate::error::{Error, Result};
use crate::http::prom_store::physical_table_name;
use crate::metrics::{
    FLOW_NOTIFICATION_DROPPED, PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED, PENDING_WORKERS,
};

const WORKER_IDLE_TIMEOUT_MULTIPLIER: u32 = 3;

#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub(crate) struct BatchKey {
    pub(crate) catalog: String,
    pub(crate) schema: String,
    pub(crate) physical_table: String,
    pub(crate) skip_wal: bool,
}

// Requests can share a batch only when their write target and WAL policy match.
pub(crate) fn batch_key_from_ctx(ctx: &QueryContextRef) -> BatchKey {
    BatchKey {
        catalog: ctx.current_catalog().to_string(),
        schema: ctx.current_schema(),
        physical_table: physical_table_name(ctx).to_string(),
        skip_wal: ctx.skip_wal(),
    }
}

/// Shared pending rows batcher for Prometheus and OTLP logical tables.
pub struct LogicalTablePendingRowsBatcher {
    workers: Arc<WorkerRegistry<BatchKey, WorkerCommand>>,
    ddl_batcher: DdlBatcher<LogicalTableDdlHandler>,
    flush_interval: Duration,
    flush_policy: TimingFlushPolicy,
    partition_manager: PartitionRuleManagerRef,
    write_dispatcher: WriteDispatcherRef,
    catalog_manager: CatalogManagerRef,
    flow_notification_tx: FlowNotifier,
    flush_limiter: FlushLimiter,
    request_limiter: RequestLimiter,
    worker_channel_capacity: usize,
    schema_alterer: PendingRowsSchemaAltererRef,
    /// Time index unit the schema alterer uses when auto-creating a missing
    /// physical metric table; keeps the batcher's logical-create alignment
    /// consistent with the created physical table.
    auto_create_physical_table_timestamp_unit: TimeUnit,
    pending_rows_batch_sync: bool,
    shutdown: broadcast::Sender<()>,
}

impl LogicalTablePendingRowsBatcher {
    /// Creates the batcher when metric-engine batching is enabled.
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        partition_manager: PartitionRuleManagerRef,
        node_manager: NodeManagerRef,
        write_dispatcher: WriteDispatcherRef,
        catalog_manager: CatalogManagerRef,
        table_flownode_set_cache: TableFlownodeSetCacheRef,
        schema_alterer: PendingRowsSchemaAltererRef,
        auto_create_physical_table_timestamp_unit: TimeUnit,
        flush_interval: Duration,
        max_batch_rows: usize,
        max_concurrent_flushes: usize,
        worker_channel_capacity: usize,
        max_inflight_requests: usize,
        flow_notification_queue_capacity: NonZeroUsize,
    ) -> Option<Arc<Self>> {
        let (shutdown, _) = broadcast::channel(1);
        let ddl_batcher = DdlBatcher::try_new(
            LogicalTableDdlHandler::new(catalog_manager.clone(), schema_alterer.clone()),
            worker_channel_capacity,
            worker_idle_timeout(flush_interval),
            shutdown.clone(),
        )?;
        let flush_policy = TimingFlushPolicy::try_new(flush_interval, max_batch_rows)?;
        let flush_limiter = FlushLimiter::try_new(max_concurrent_flushes)?;

        let request_limiter = RequestLimiter::try_new(max_inflight_requests)?;
        let (flow_notification_tx, flow_notification_rx) = FlowNotifier::try_new(
            flow_notification_queue_capacity.get(),
            FLOW_NOTIFICATION_DROPPED.clone(),
        )?;

        let pending_rows_batch_sync = pending_rows_batch_sync_enabled();
        let workers = Arc::new(WorkerRegistry::new());
        PENDING_WORKERS.set(0);
        start_flow_notification_worker(
            flow_notification_rx,
            table_flownode_set_cache,
            node_manager.clone(),
        );

        Some(Arc::new(Self {
            workers,
            ddl_batcher,
            flush_interval,
            flush_policy,
            partition_manager,
            write_dispatcher,
            catalog_manager,
            flow_notification_tx,
            schema_alterer,
            auto_create_physical_table_timestamp_unit,
            flush_limiter,
            request_limiter,
            worker_channel_capacity,
            pending_rows_batch_sync,
            shutdown,
        }))
    }
}

impl LogicalTablePendingRowsBatcher {
    pub fn is_synchronous(&self) -> bool {
        self.pending_rows_batch_sync
    }

    pub async fn submit(&self, requests: RowInsertRequests, ctx: QueryContextRef) -> Result<u64> {
        self.submit_with(requests, ctx, |_| ready(Ok(())))
            .await
            .map(|(rows, ())| rows)
    }

    /// Returns the physical metric table's time index unit resolved from
    /// `ctx`, falling back to the configured auto-create unit when the table
    /// does not exist yet (the schema alterer auto-creates it with that unit).
    async fn physical_time_index_unit_or_default(&self, ctx: &QueryContextRef) -> TimeUnit {
        let key = batch_key_from_ctx(ctx);
        let Ok(Some(table)) = self
            .catalog_manager
            .table(&key.catalog, &key.schema, &key.physical_table, None)
            .await
        else {
            return self.auto_create_physical_table_timestamp_unit;
        };
        table
            .table_info()
            .meta
            .schema
            .timestamp_column()
            .and_then(|col| col.data_type.as_timestamp().map(|ts| ts.unit()))
            .unwrap_or(TimeUnit::Millisecond)
    }

    /// Returns whether the bulk path can accept `batches`: every existing
    /// destination table must be a metric logical table bound to the
    /// physical table selected by its context. A destination bound to
    /// another physical table would be flushed through the selected
    /// physical's regions, silently misplacing its rows, so such requests
    /// must stay on the ordinary insert path (which routes per destination).
    /// New tables are always fine: they are created on the selected physical
    /// table. Time index units need no check here — the bulk encode converts
    /// each request to its destination's unit. Destinations are resolved
    /// once per fully qualified logical table across the prepared batches.
    pub async fn accepts_bulk_destinations<'a>(
        &self,
        batches: impl Iterator<Item = (&'a QueryContextRef, &'a RowInsertRequests)>,
    ) -> bool {
        let mut destinations = HashMap::new();
        let mut single = None;
        // Consume the caller's iterator before awaiting the catalog lookup.
        for (ctx, requests) in batches {
            if !self.schema_alterer.auto_create_enabled(ctx)
                || ctx.extension(TTL_KEY).is_some_and(|ttl| {
                    !TimeToLive::from_humantime_or_str(ttl).is_ok_and(|ttl| !ttl.is_instant())
                })
            {
                return false;
            }
            let physical = physical_table_name(ctx);
            let schema = ctx.current_schema();
            if let Some((name, parent)) = single.take() {
                destinations.insert(name, parent);
            }
            if destinations.is_empty()
                && let [request] = requests.inserts.as_slice()
            {
                let name = TableName::new(ctx.current_catalog(), &schema, &request.table_name);
                single = Some((name, physical));
                continue;
            }
            for request in &requests.inserts {
                let name = TableName::new(ctx.current_catalog(), &schema, &request.table_name);
                // An existing logical table can have just one parent. A missing
                // table must also have one unambiguous creation target.
                if destinations
                    .insert(name, physical)
                    .is_some_and(|previous| previous != physical)
                {
                    return false;
                }
            }
        }
        if let Some((name, parent)) = single {
            return self.check_bulk_destinations(&[name], &[parent]).await;
        }
        if destinations.is_empty() {
            return true;
        }
        let (names, parents): (Vec<_>, Vec<_>) = destinations.into_iter().unzip();
        self.check_bulk_destinations(&names, &parents).await
    }

    async fn check_bulk_destinations(&self, names: &[TableName], parents: &[&str]) -> bool {
        let Ok(tables) = self.catalog_manager.tables_by_names(names, None).await else {
            return false;
        };
        tables.into_iter().zip(parents).all(|(table, parent)| {
            table.is_none_or(|table| is_bulk_logical_table(&table.table_info(), parent))
        })
    }

    /// Submits with request-level accounting after schema preparation and before
    /// queue admission. Acknowledgement follows the global batching policy.
    /// In synchronous mode, waits for storage even when confirmed writes are enabled.
    /// Use [`Self::submit_output_with`] with confirmed writes to retain partial row
    /// counts on failure.
    pub async fn submit_with<T, F>(
        &self,
        requests: RowInsertRequests,
        ctx: QueryContextRef,
        after_prepare: impl FnOnce(RowInsertRequests) -> F,
    ) -> Result<(u64, T)>
    where
        F: Future<Output = Result<T>> + Send,
    {
        let (output, prepared) = self
            .submit_output_with(requests, ctx, after_prepare)
            .await?;
        let rows = output.extract_rows_and_cost().0 as u64;
        if self.pending_rows_batch_sync {
            output
                .write_progress()
                .await
                .into_result()
                .context(error::ExecuteGrpcQuerySnafu)?;
        }
        Ok((rows, prepared))
    }

    /// Retains completion even when the batching policy acknowledges queue admission.
    /// With confirmed writes, callers must await [`Output::write_progress`] to observe
    /// storage errors and acknowledged rows, including in synchronous batching mode.
    pub async fn submit_output_with<T, F>(
        &self,
        requests: RowInsertRequests,
        ctx: QueryContextRef,
        after_prepare: impl FnOnce(RowInsertRequests) -> F,
    ) -> Result<(Output, T)>
    where
        F: Future<Output = Result<T>> + Send,
    {
        let confirmed = ctx.confirmed_writes();
        let (table_batches, total_rows) = {
            let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
                .with_label_values(&["submit_build_and_align"])
                .start_timer();
            self.build_and_align_table_batches(&requests, &ctx).await?
        };
        let prepared = after_prepare(requests).await?;
        if total_rows == 0 {
            return Ok((Output::new_with_affected_rows(0), prepared));
        }

        // Flushes dispatch directly to datanodes, so admit once before enqueueing.
        write_meter!(MeterRecord::new(
            ctx.current_catalog().to_string(),
            ctx.current_schema(),
            0,
            ctx.write_rows_to_admit(
                ctx.current_catalog(),
                &ctx.current_schema(),
                total_rows as u64
            ),
            ctx.channel() as u8,
        ))
        .await
        .context(error::WriteRejectedSnafu)?;

        let permit = {
            let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
                .with_label_values(&["submit_acquire_inflight_permit"])
                .start_timer();
            self.request_limiter
                .acquire()
                .await
                .map_err(|_| error::BatcherChannelClosedSnafu.build())?
        };

        let (response_tx, response_rx) = oneshot::channel();
        let progress = ctx.write_progress().cloned();

        let batch_key = batch_key_from_ctx(&ctx);
        let mut cmd = Some(WorkerCommand::Submit {
            _completion: progress.as_ref().map(|progress| progress.start()),
            table_batches,
            total_rows,
            ctx,
            response_tx,
            _permit: permit,
        });

        {
            let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
                .with_label_values(&["submit_send_to_worker"])
                .start_timer();

            for _ in 0..2 {
                let worker = self.get_or_spawn_worker(batch_key.clone()).await;
                let Some(worker_cmd) = cmd.take() else {
                    break;
                };

                match worker.tx.send(worker_cmd).await {
                    Ok(()) => break,
                    Err(err) => {
                        cmd = Some(err.0);
                        remove_worker_if_same_channel(
                            self.workers.as_ref(),
                            &batch_key,
                            &worker.tx,
                        )
                        .await;
                    }
                }
            }

            if cmd.is_some() {
                return Err(Error::BatcherChannelClosed);
            }
        }

        let completion = async move {
            let _timer = PENDING_ROWS_BATCH_INGEST_STAGE_ELAPSED
                .with_label_values(&["submit_wait_flush_result"])
                .start_timer();
            response_rx.await.unwrap_or_else(|_| {
                WriteProgress::failed(BoxedError::new(error::BatcherChannelClosedSnafu.build()))
            })
        };
        let mut output = Output::new_with_affected_rows(total_rows);
        if self.pending_rows_batch_sync && !confirmed {
            completion
                .await
                .into_result()
                .context(error::ExecuteGrpcQuerySnafu)?;
        } else {
            if let Some(progress) = progress {
                progress.mark_accepted();
            }
            output
                .meta
                .write_completions
                .push(WriteCompletion::with_progress(completion));
        }
        Ok((output, prepared))
    }
}

impl LogicalTablePendingRowsBatcher {
    async fn get_or_spawn_worker(&self, key: BatchKey) -> PendingWorker {
        let (tx, receiver) = self
            .workers
            .get_or_create(key.clone(), self.worker_channel_capacity)
            .await;
        if let Some(rx) = receiver {
            self.spawn_worker(key, tx.clone(), rx);
            PENDING_WORKERS.set(self.workers.len().await as i64);
        }
        PendingWorker { tx }
    }
}

impl LogicalTablePendingRowsBatcher {
    fn spawn_worker(
        &self,
        key: BatchKey,
        tx: mpsc::Sender<WorkerCommand>,
        rx: mpsc::Receiver<WorkerCommand>,
    ) {
        start_worker(
            key,
            tx,
            self.workers.clone(),
            rx,
            self.shutdown.clone(),
            self.partition_manager.clone(),
            self.write_dispatcher.clone(),
            self.catalog_manager.clone(),
            self.flow_notification_tx.clone(),
            worker_idle_timeout(self.flush_interval),
            self.flush_policy,
            self.flush_limiter.clone(),
        );
    }
}

fn worker_idle_timeout(flush_interval: Duration) -> Duration {
    flush_interval
        .checked_mul(WORKER_IDLE_TIMEOUT_MULTIPLIER)
        .unwrap_or(flush_interval)
}

impl Drop for LogicalTablePendingRowsBatcher {
    fn drop(&mut self) {
        let _ = self.shutdown.send(());
    }
}

#[cfg(test)]
mod tests {
    use std::future::ready;
    use std::sync::Arc;

    use api::v1::value::ValueData;
    use api::v1::{
        ColumnDataType, ColumnSchema, Row, RowInsertRequest, RowInsertRequests, Rows, SemanticType,
        Value,
    };
    use arrow::array::{StringArray, TimestampMillisecondArray};
    use arrow::datatypes::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
    use arrow::record_batch::RecordBatch;
    use common_error::ext::{BoxedError, ErrorExt};
    use common_error::status_code::StatusCode;
    use common_query::WriteProgress;
    use common_query::prelude::greptime_timestamp;
    use session::context::QueryContext;

    use crate::batcher::flow_notifier::FlowNotifier;
    use crate::batcher::logical_table::batch_convert::{RecordBatchWithTsIdx, TableBatch};
    use crate::batcher::logical_table::flow_notifier::{
        enqueue_flow_notifications, extract_timestamps,
    };
    use crate::batcher::logical_table::pending_worker::WorkerCommand;
    use crate::batcher::logical_table::test_util::{mock_tag_batch, submission_batcher};
    use crate::error;

    fn submission_requests() -> RowInsertRequests {
        RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: "cpu".to_string(),
                rows: Some(Rows {
                    schema: vec![ColumnSchema {
                        column_name: "greptime_timestamp".to_string(),
                        datatype: ColumnDataType::TimestampMillisecond as i32,
                        semantic_type: SemanticType::Timestamp as i32,
                        ..Default::default()
                    }],
                    rows: [1000, 2000]
                        .into_iter()
                        .map(|ts| Row {
                            values: vec![Value {
                                value_data: Some(ValueData::TimestampMillisecondValue(ts)),
                            }],
                        })
                        .collect(),
                }),
            }],
        }
    }

    fn flush_progress(affected_rows: usize) -> WriteProgress {
        WriteProgress {
            affected_rows,
            error: (affected_rows < 2).then(|| {
                Arc::new(BoxedError::new(
                    error::InvalidQuerySnafu {
                        reason: "storage write failed",
                    }
                    .build(),
                ))
            }),
        }
    }

    #[tokio::test]
    async fn test_submit_with_preserves_sync_acknowledgement() {
        for confirmed in [false, true] {
            for sync in [false, true] {
                for affected_rows in [0, 1, 2] {
                    let (batcher, mut receiver) = submission_batcher(sync).await;
                    let ctx = QueryContext::arc();
                    let ctx = if confirmed {
                        Arc::new(ctx.with_confirmed_writes())
                    } else {
                        ctx
                    };
                    let submit = batcher.submit_with(submission_requests(), ctx, |_| ready(Ok(7)));
                    tokio::pin!(submit);
                    let mut early_result = None;
                    // Poll submission first to detect early acknowledgement without timing assumptions.
                    let command = tokio::select! {
                        biased;
                        result = &mut submit => {
                            assert!(result.is_ok(), "{result:?}");
                            early_result = Some(result);
                            receiver.try_recv().unwrap()
                        }
                        command = receiver.recv() => command.unwrap(),
                    };
                    assert_eq!(early_result.is_none(), sync);
                    let WorkerCommand::Submit { response_tx, .. } = command else {
                        panic!("expected submission")
                    };
                    assert_eq!(
                        response_tx.send(flush_progress(affected_rows)).is_ok(),
                        sync
                    );
                    let result = match early_result {
                        Some(result) => result,
                        None => submit.await,
                    };
                    if sync && affected_rows < 2 {
                        assert_eq!(
                            result.unwrap_err().status_code(),
                            StatusCode::InvalidArguments
                        );
                    } else {
                        assert_eq!(result.unwrap(), (2, 7));
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn test_submit_output_with_preserves_confirmed_partial_progress() {
        for sync in [false, true] {
            let (batcher, mut receiver) = submission_batcher(sync).await;
            let ctx = Arc::new(QueryContext::arc().with_confirmed_writes());
            let (output, prepared) = batcher
                .submit_output_with(submission_requests(), ctx, |_| ready(Ok(7)))
                .await
                .unwrap();
            assert_eq!(prepared, 7);
            assert_eq!(output.meta.write_completions.len(), 1);
            let WorkerCommand::Submit { response_tx, .. } = receiver.try_recv().unwrap() else {
                panic!("expected submission")
            };
            let progress = output.write_progress();
            tokio::pin!(progress);
            assert!(futures::poll!(progress.as_mut()).is_pending());
            response_tx.send(flush_progress(1)).unwrap();
            let progress = progress.await;
            assert_eq!(progress.affected_rows, 1);
            assert_eq!(
                progress.error.unwrap().status_code(),
                StatusCode::InvalidArguments
            );
        }
    }

    #[test]
    fn test_full_queue_does_not_count_null_timestamps_as_drops() {
        let dropped = prometheus::IntCounterVec::new(
            prometheus::Opts::new("test_drops", "Dropped notifications"),
            &["reason"],
        )
        .unwrap();
        let (tx, rx) = FlowNotifier::try_new(1, dropped.clone()).unwrap();
        let batch = mock_timestamp_batch(vec![Some(42)]);
        let table = |batch| TableBatch {
            table_name: "cpu".to_string(),
            table_id: 42,
            batches: vec![batch],
            row_count: 1,
        };
        let accepted = table(batch.clone());
        let rejected = table(batch);
        let batch = mock_timestamp_batch(vec![None]);
        enqueue_flow_notifications(vec![accepted, table(batch), rejected], &tx);
        assert_eq!(rx.len(), 1);
        assert_eq!(dropped.with_label_values(&["full"]).get(), 1);
    }

    #[test]
    fn test_extract_timestamps_omits_nulls_and_retains_order() {
        let table_batch = TableBatch {
            table_name: "cpu".to_string(),
            table_id: 42,
            batches: vec![
                mock_timestamp_batch(vec![Some(1000), None, Some(3000)]),
                mock_timestamp_batch(vec![None, Some(5000)]),
            ],
            row_count: 5,
        };

        assert_eq!(vec![1000, 3000, 5000], extract_timestamps(&table_batch));

        let single = TableBatch {
            batches: vec![mock_timestamp_batch(vec![
                Some(1),
                None,
                Some(3),
                Some(4),
                Some(5),
                Some(6),
                Some(7),
                Some(8),
            ])],
            row_count: 8,
            ..table_batch
        };
        assert_eq!(extract_timestamps(&single), [1, 3, 4, 5, 6, 7, 8]);
    }

    #[test]
    fn test_record_batch_with_ts_idx_rejects_out_of_bounds_index() {
        let batch = mock_tag_batch("tag1", "host-1", 1000, 1.0);

        assert!(RecordBatchWithTsIdx::try_new(batch, 3).is_err());
    }

    #[test]
    fn test_record_batch_with_ts_idx_rejects_non_timestamp_column() {
        let batch = mock_tag_batch("tag1", "host-1", 1000, 1.0);

        assert!(RecordBatchWithTsIdx::try_new(batch, 1).is_err());
    }

    #[test]
    fn test_extract_timestamps_supports_per_batch_timestamp_indices() {
        let timestamp_first = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new(
                    "ts",
                    ArrowDataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                    false,
                ),
                Field::new("host", ArrowDataType::Utf8, true),
            ])),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![1000, 2000])),
                Arc::new(StringArray::from(vec!["host-1", "host-2"])),
            ],
        )
        .unwrap();
        let timestamp_second = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("host", ArrowDataType::Utf8, true),
                Field::new(
                    "timestamp",
                    ArrowDataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                    false,
                ),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["host-3", "host-4"])),
                Arc::new(TimestampMillisecondArray::from(vec![3000, 4000])),
            ],
        )
        .unwrap();
        let table_batch = TableBatch {
            table_name: "cpu".to_string(),
            table_id: 42,
            batches: vec![
                RecordBatchWithTsIdx::try_new(timestamp_first, 0).unwrap(),
                RecordBatchWithTsIdx::try_new(timestamp_second, 1).unwrap(),
            ],
            row_count: 4,
        };

        assert_eq!(
            vec![1000, 2000, 3000, 4000],
            extract_timestamps(&table_batch)
        );
    }

    fn mock_timestamp_batch(timestamps: Vec<Option<i64>>) -> RecordBatchWithTsIdx {
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                greptime_timestamp(),
                ArrowDataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                true,
            )])),
            vec![Arc::new(TimestampMillisecondArray::from(timestamps))],
        )
        .unwrap();
        RecordBatchWithTsIdx::try_new(batch, 0).unwrap()
    }
    #[test]
    fn test_batch_key_groups_by_skip_wal() {
        use session::context::QueryContext;

        use crate::batcher::logical_table::batch_key_from_ctx;

        let wal_ctx = QueryContext::arc();
        let skip_wal_ctx = QueryContext::arc();
        skip_wal_ctx.set_skip_wal(true);
        let key = batch_key_from_ctx(&wal_ctx);
        assert_eq!(key, batch_key_from_ctx(&QueryContext::arc()));
        assert_ne!(key, batch_key_from_ctx(&skip_wal_ctx));
    }

    #[test]
    fn test_batch_key_uses_selected_physical_table() {
        use common_query::prelude::GREPTIME_PHYSICAL_TABLE;

        use super::batch_key_from_ctx;
        use crate::http::prom_store::PHYSICAL_TABLE_PARAM;

        let mut ctx = QueryContext::with("greptime", "public");
        assert_eq!(
            batch_key_from_ctx(&Arc::new(ctx.clone())).physical_table,
            GREPTIME_PHYSICAL_TABLE
        );
        ctx.set_extension(PHYSICAL_TABLE_PARAM, "custom_metrics");
        assert_eq!(
            batch_key_from_ctx(&Arc::new(ctx)).physical_table,
            "custom_metrics"
        );
    }

    #[tokio::test]
    async fn test_missing_destination_is_scoped_to_catalog_and_schema() {
        use crate::http::prom_store::PHYSICAL_TABLE_PARAM;

        let (batcher, _rx) = submission_batcher(false).await;
        let requests = RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: "cpu".into(),
                rows: None,
            }],
        };
        let first = QueryContext::arc();
        for (catalog, schema, allowed) in [
            ("greptime", "public", false),
            ("greptime", "other", true),
            ("other", "public", true),
        ] {
            let mut second = QueryContext::with(catalog, schema);
            second.set_extension(PHYSICAL_TABLE_PARAM, "other_metrics");
            let second = Arc::new(second);
            assert_eq!(
                allowed,
                batcher
                    .accepts_bulk_destinations(
                        [(&first, &requests), (&second, &requests)].into_iter()
                    )
                    .await
            );
        }
    }

    #[tokio::test]
    async fn test_bulk_lookup_failure_falls_back_without_single_table_retries() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use catalog::information_schema::NoopInformationExtension;
        use catalog::kvbackend::KvBackendCatalogManagerBuilder;
        use common_meta::error::UnsupportedSnafu;
        use common_meta::kv_backend::test_util::MockKvBackendBuilder;

        let reads = Arc::new(AtomicUsize::new(0));
        let single = reads.clone();
        let batch = reads.clone();
        let backend = MockKvBackendBuilder::default()
            .range_fn(Arc::new(move |_| {
                single.fetch_add(1, Ordering::Relaxed);
                UnsupportedSnafu { operation: "range" }.fail()
            }))
            .batch_get_fn(Arc::new(move |request| {
                assert_eq!(request.keys.len(), 48);
                batch.fetch_add(1, Ordering::Relaxed);
                UnsupportedSnafu {
                    operation: "batch_get",
                }
                .fail()
            }))
            .max_txn_ops(128)
            .build()
            .unwrap();
        let backend = Arc::new(backend);
        let registry = cache::build_datanode_layered_cache_registry(backend.clone());
        let (mut batcher, _rx) = submission_batcher(false).await;
        Arc::get_mut(&mut batcher).unwrap().catalog_manager = KvBackendCatalogManagerBuilder::new(
            Arc::new(NoopInformationExtension),
            backend,
            Arc::new(registry),
        )
        .build();
        let requests = |start| RowInsertRequests {
            inserts: (start..start + 32)
                .map(|i| RowInsertRequest {
                    table_name: format!("cpu_{i}"),
                    rows: None,
                })
                .collect(),
        };
        // Overlapping requests share one lookup, including on the fallback path.
        let ctx = QueryContext::arc();
        let accepted = batcher
            .accepts_bulk_destinations([(&ctx, &requests(0)), (&ctx, &requests(16))].into_iter())
            .await;
        assert_eq!((false, 1), (accepted, reads.load(Ordering::Relaxed)));
    }

    #[tokio::test]
    async fn test_accepts_bulk_destinations_rejects_instant_and_invalid_ttl() {
        use catalog::RegisterTableRequest;
        use catalog::memory::MemoryCatalogManager;
        use common_query::prelude::GREPTIME_PHYSICAL_TABLE;
        use common_time::TimeToLive;
        use datatypes::prelude::ConcreteDataType;
        use datatypes::schema::{ColumnSchema as DtColumnSchema, Schema as DtSchema};
        use store_api::metric_engine_consts::{LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME};
        use store_api::mito_engine_options::TTL_KEY;
        use table::dist_table::DistTable;
        use table::test_util::table_info::test_table_info;

        let (batcher, _receiver) = submission_batcher(false).await;
        let schema = DtSchema::try_new(vec![
            DtColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            DtColumnSchema::new("greptime_value", ConcreteDataType::float64_datatype(), true),
        ])
        .unwrap();
        let mut instant_table =
            test_table_info(2, "cpu_instant", "public", "greptime", Arc::new(schema));
        instant_table.meta.engine = METRIC_ENGINE_NAME.into();
        instant_table.meta.options.ttl = Some(TimeToLive::Instant);
        instant_table.meta.options.extra_options.insert(
            LOGICAL_TABLE_METADATA_KEY.into(),
            GREPTIME_PHYSICAL_TABLE.into(),
        );
        batcher
            .catalog_manager
            .as_any()
            .downcast_ref::<MemoryCatalogManager>()
            .unwrap()
            .register_table_sync(RegisterTableRequest {
                catalog: "greptime".to_string(),
                schema: "public".to_string(),
                table_name: "cpu_instant".to_string(),
                table_id: 2,
                table: DistTable::table(Arc::new(instant_table)),
            })
            .unwrap();

        let requests_for = |table_name: &str| RowInsertRequests {
            inserts: vec![RowInsertRequest {
                table_name: table_name.to_string(),
                rows: None,
            }],
        };

        let ctx_with_ttl = |ttl: Option<&str>| {
            let mut ctx = QueryContext::with("greptime", "public");
            if let Some(ttl) = ttl {
                ctx.set_extension(TTL_KEY, ttl);
            }
            Arc::new(ctx)
        };

        let normal_ctx = ctx_with_ttl(None);
        let retention_ctx = ctx_with_ttl(Some("30d"));
        let instant_ctx = ctx_with_ttl(Some("instant"));
        let invalid_ctx = ctx_with_ttl(Some("not-a-ttl"));

        let normal_req = requests_for("cpu");
        let instant_req = requests_for("cpu_instant");

        assert!(
            !batcher
                .accepts_bulk_destinations(
                    [
                        (&normal_ctx, &normal_req),
                        (&invalid_ctx, &RowInsertRequests::default())
                    ]
                    .into_iter()
                )
                .await
        );

        assert!(
            batcher
                .accepts_bulk_destinations(std::iter::once((&normal_ctx, &normal_req)))
                .await
        );
        assert!(
            batcher
                .accepts_bulk_destinations(std::iter::once((&retention_ctx, &normal_req)))
                .await
        );
        assert!(
            !batcher
                .accepts_bulk_destinations(std::iter::once((&instant_ctx, &normal_req)))
                .await
        );
        assert!(
            !batcher
                .accepts_bulk_destinations(std::iter::once((&invalid_ctx, &normal_req)))
                .await
        );
        assert!(
            !batcher
                .accepts_bulk_destinations(std::iter::once((&normal_ctx, &instant_req)))
                .await
        );
    }
}
