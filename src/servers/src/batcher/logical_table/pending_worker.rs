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

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use catalog::CatalogManagerRef;
use common_batcher::flush_limiter::FlushLimiter;
use common_batcher::flush_policy::FlushTrigger;
use common_batcher::flush_policy::timing::TimingFlushPolicy;
use common_batcher::pending_worker::PendingWorker as PendingCore;
use common_batcher::worker_registry::WorkerRegistry;
use common_query::WriteProgress;
use common_telemetry::{debug, warn};
use operator::write_dispatcher::WriteDispatcherRef;
use partition::manager::PartitionRuleManagerRef;
use session::context::QueryContextRef;
use table::metadata::TableId;
use tokio::sync::{OwnedSemaphorePermit, broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::batcher::flow_notifier::FlowNotifier;
use crate::batcher::logical_table::BatchKey;
use crate::batcher::logical_table::batch::{self, Batch};
use crate::batcher::logical_table::batch_convert::{RecordBatchWithTsIdx, TableBatch};
use crate::metrics::{PENDING_BATCHES, PENDING_ROWS, PENDING_WORKERS};

pub(in crate::batcher::logical_table) struct PendingBatch {
    inputs: usize,
    pub(in crate::batcher::logical_table) tables: HashMap<TableId, TableBatch>,
    pub(in crate::batcher::logical_table) db_string: String,
    pub(in crate::batcher::logical_table) ctx: QueryContextRef,
}

pub(in crate::batcher::logical_table) struct FlushWaiter {
    pub(in crate::batcher::logical_table) _completion:
        Option<session::write_progress::PendingWrite>,
    pub(in crate::batcher::logical_table) response_tx: oneshot::Sender<WriteProgress>,
    pub(in crate::batcher::logical_table) _permit: Arc<OwnedSemaphorePermit>,
}

#[derive(Clone)]
pub(in crate::batcher::logical_table) struct PendingWorker {
    pub(in crate::batcher::logical_table) tx: mpsc::Sender<WorkerCommand>,
}

/// Commands accepted by a logical-table batching worker.
pub(crate) enum WorkerCommand {
    Submit {
        _completion: Option<session::write_progress::PendingWrite>,
        table_batches: Vec<(String, u32, RecordBatchWithTsIdx)>,
        total_rows: usize,
        ctx: QueryContextRef,
        response_tx: oneshot::Sender<WriteProgress>,
        _permit: Arc<OwnedSemaphorePermit>,
    },
    #[cfg(test)]
    Ack { ack_tx: oneshot::Sender<()> },
}

impl PendingBatch {
    pub(in crate::batcher::logical_table) fn new(ctx: QueryContextRef) -> Self {
        let db_string = ctx.get_db_string();
        Self {
            inputs: 0,
            tables: HashMap::new(),
            db_string,
            ctx,
        }
    }

    pub(in crate::batcher::logical_table) fn add_table_batch(
        &mut self,
        table_name: String,
        table_id: TableId,
        record_batch: RecordBatchWithTsIdx,
    ) {
        let entry = self.tables.entry(table_id).or_insert_with(|| TableBatch {
            table_name,
            table_id,
            batches: Vec::new(),
            row_count: 0,
        });
        entry.row_count += record_batch.batch.num_rows();
        entry.batches.push(record_batch);
    }
}

/// Starts a worker that accumulates logical rows and dispatches physical flushes.
#[allow(clippy::too_many_arguments)]
pub(crate) fn start_worker(
    key: BatchKey,
    worker_tx: mpsc::Sender<WorkerCommand>,
    workers: Arc<WorkerRegistry<BatchKey, WorkerCommand>>,
    mut rx: mpsc::Receiver<WorkerCommand>,
    shutdown: broadcast::Sender<()>,
    partition_manager: PartitionRuleManagerRef,
    write_dispatcher: WriteDispatcherRef,
    catalog_manager: CatalogManagerRef,
    flow_notification_tx: FlowNotifier,
    worker_idle_timeout: Duration,
    flush_policy: TimingFlushPolicy,
    flush_limiter: FlushLimiter,
) -> JoinHandle<()> {
    // Subscribe synchronously before spawning so a shutdown broadcast sent
    // before the worker's first poll is never missed.
    let mut shutdown_rx = shutdown.subscribe();

    tokio::spawn(async move {
        // The business batch and pending flush are populated and drained together.
        let mut batch = None;
        let mut pending_flush = PendingCore::new(flush_policy);
        let mut shutting_down = false;
        let idle_deadline = tokio::time::Instant::now() + worker_idle_timeout;
        let idle_timer = tokio::time::sleep_until(idle_deadline);
        tokio::pin!(idle_timer);

        loop {
            tokio::select! {
                cmd = rx.recv() => {
                    match cmd {
                        Some(WorkerCommand::Submit { table_batches, total_rows, ctx, response_tx, _permit, _completion }) => {
                            let submitted_at = tokio::time::Instant::now();
                            idle_timer.as_mut().reset(submitted_at + worker_idle_timeout);

                            pending_flush.submit(
                                FlushWaiter { response_tx, _permit, _completion },
                                total_rows,
                            );
                            let progress = ctx.write_progress().cloned();
                            let pending_batch = batch.get_or_insert_with(||{
                                PENDING_BATCHES.inc();
                                PendingBatch::new(ctx)
                            });

                            for (table_name, table_id, mut record_batch) in table_batches {
                                record_batch.progress = progress.clone();
                                record_batch.owner = pending_batch.inputs;
                                pending_batch.add_table_batch(table_name, table_id, record_batch);
                            }

                            pending_batch.inputs += 1;
                            PENDING_ROWS.add(total_rows as i64);

                            if let Some(flush) = drain_batch(&mut batch, &mut pending_flush, Some(FlushTrigger::Submission)) {
                                dispatch_flush(
                                    flush,
                                    &mut shutting_down,
                                    &mut rx,
                                    &mut shutdown_rx,
                                    &partition_manager,
                                    &write_dispatcher,
                                    &catalog_manager,
                                    &flow_notification_tx,
                                    &flush_limiter,
                                )
                                .await;
                            }
                        }
                        None => {
                            if let Some(flush) = drain_batch(&mut batch, &mut pending_flush, None) {
                                dispatch_flush(
                                    flush,
                                    &mut shutting_down,
                                    &mut rx,
                                    &mut shutdown_rx,
                                    &partition_manager,
                                    &write_dispatcher,
                                    &catalog_manager,
                                    &flow_notification_tx,
                                    &flush_limiter,
                                )
                                .await;
                            }
                            break;
                        }
                        #[cfg(test)]
                        Some(WorkerCommand::Ack { ack_tx }) => {
                            let _ = ack_tx.send(());
                        }
                    }
                }
                _ = &mut idle_timer, if !worker_tx.is_closed() => {
                    if !should_close_worker_on_idle_timeout(
                        pending_flush.total_rows(),
                        rx.len(),
                    ) {
                        idle_timer
                            .as_mut()
                            .reset(tokio::time::Instant::now() + worker_idle_timeout);
                        continue;
                    }

                    debug!(
                        "Closing idle pending rows worker due to timeout: catalog={}, schema={}, physical_table={}",
                        key.catalog,
                        key.schema,
                        key.physical_table
                    );
                    // Reject new sends immediately while continuing to drain any already-queued
                    // or previously reserved submissions until `rx.recv()` returns `None`.
                    rx.close();
                }
                _ = pending_flush.wait_flush(), if !shutting_down => {
                    if let Some(flush) = drain_batch(&mut batch, &mut pending_flush, Some(FlushTrigger::Deadline)) {
                        dispatch_flush(
                            flush,
                            &mut shutting_down,
                            &mut rx,
                            &mut shutdown_rx,
                            &partition_manager,
                            &write_dispatcher,
                            &catalog_manager,
                            &flow_notification_tx,
                            &flush_limiter,
                        )
                        .await;
                    }
                }
                _ = shutdown_rx.recv(), if !shutting_down => {
                    rx.close();
                    shutting_down = true;
                }
            }
        }

        remove_worker_if_same_channel(workers.as_ref(), &key, &worker_tx).await;
    })
}

/// Spawns a flush under `flush_limiter`, or flushes inline if shutdown is active
/// or arrives while waiting for a permit (closing `rx` before flushing inline).
#[allow(clippy::too_many_arguments)]
async fn dispatch_flush(
    flush: Batch,
    shutting_down: &mut bool,
    rx: &mut mpsc::Receiver<WorkerCommand>,
    shutdown_rx: &mut broadcast::Receiver<()>,
    partition_manager: &PartitionRuleManagerRef,
    write_dispatcher: &WriteDispatcherRef,
    catalog_manager: &CatalogManagerRef,
    flow_notification_tx: &FlowNotifier,
    flush_limiter: &FlushLimiter,
) {
    if *shutting_down {
        batch::flush_batch_with_managers(
            flush,
            partition_manager.clone(),
            write_dispatcher.clone(),
            catalog_manager.clone(),
            flow_notification_tx.clone(),
        )
        .await;
        return;
    }

    let permit = tokio::select! {
        biased;
        _ = shutdown_rx.recv() => {
            rx.close();
            *shutting_down = true;
            None
        }
        permit = flush_limiter.acquire() => match permit {
            Ok(permit) => Some(permit),
            Err(err) => {
                warn!(err; "Flush semaphore closed, flushing inline");
                None
            }
        }
    };

    match permit {
        Some(permit) => {
            let partition_manager = partition_manager.clone();
            let write_dispatcher = write_dispatcher.clone();
            let catalog_manager = catalog_manager.clone();
            let flow_notification_tx = flow_notification_tx.clone();
            tokio::spawn(async move {
                let _permit = permit;
                batch::flush_batch_with_managers(
                    flush,
                    partition_manager,
                    write_dispatcher,
                    catalog_manager,
                    flow_notification_tx,
                )
                .await;
            });
        }
        None => {
            batch::flush_batch_with_managers(
                flush,
                partition_manager.clone(),
                write_dispatcher.clone(),
                catalog_manager.clone(),
                flow_notification_tx.clone(),
            )
            .await;
        }
    }
}

pub(in crate::batcher::logical_table) async fn remove_worker_if_same_channel(
    workers: &WorkerRegistry<BatchKey, WorkerCommand>,
    key: &BatchKey,
    worker_tx: &mpsc::Sender<WorkerCommand>,
) -> bool {
    if workers.remove_if_same(key, worker_tx).await {
        PENDING_WORKERS.set(workers.len().await as i64);
        true
    } else {
        false
    }
}

pub(in crate::batcher::logical_table) fn should_close_worker_on_idle_timeout(
    total_row_count: usize,
    queued_requests: usize,
) -> bool {
    total_row_count == 0 && queued_requests == 0
}

/// Transfers the ready batch, or drains unconditionally when no trigger is given.
/// Execution and flush permits remain owned by the caller.
pub(in crate::batcher::logical_table) fn drain_batch(
    batch: &mut Option<PendingBatch>,
    pending_flush: &mut PendingCore<FlushWaiter, TimingFlushPolicy>,
    trigger: Option<FlushTrigger>,
) -> Option<Batch> {
    let total_row_count = pending_flush.total_rows();
    let waiters = match trigger {
        Some(trigger) => pending_flush.take_ready(trigger)?,
        None => pending_flush.take_pending()?,
    };
    let batch = batch.take()?;

    if total_row_count == 0 {
        return None;
    }

    let table_batches = batch.tables.into_values().collect();

    PENDING_ROWS.sub(total_row_count as i64);
    PENDING_BATCHES.dec();

    Some(Batch {
        table_batches,
        total_row_count,
        db_string: batch.db_string,
        ctx: batch.ctx,
        waiters,
    })
}

#[cfg(test)]
mod tests {
    use common_query::WriteProgress;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use catalog::memory::MemoryCatalogManager;
    use common_batcher::flush_limiter::FlushLimiter;
    use common_batcher::flush_policy::FlushTrigger;
    use common_batcher::flush_policy::timing::TimingFlushPolicy;
    use common_batcher::pending_worker::PendingWorker as PendingCore;
    use common_batcher::worker_registry::WorkerRegistry;
    use common_meta::cache::new_table_route_cache;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::node_manager::NodeManagerRef;
    use moka::future::CacheBuilder;
    use operator::write_dispatcher::WriteDispatcher;
    use partition::cache::new_partition_info_cache;
    use partition::manager::PartitionRuleManager;
    use tokio::sync::{Semaphore, broadcast, mpsc, oneshot};
    use tokio::task::JoinHandle;
    use tokio::time::advance;

    use crate::batcher::flow_notifier::FlowNotifier;
    use crate::batcher::logical_table::BatchKey;
    use crate::batcher::logical_table::batch_convert::TableBatch;
    use crate::batcher::logical_table::pending_worker::{
        FlushWaiter, PendingBatch, WorkerCommand, drain_batch, remove_worker_if_same_channel,
        should_close_worker_on_idle_timeout, start_worker,
    };
    use crate::batcher::logical_table::test_util::{
        ConcurrentMockNodeManager, mock_aligned_tag_batch,
    };
    use crate::metrics::FLOW_NOTIFICATION_DROPPED;

    #[tokio::test]
    async fn test_drain_batch_takes_initialized_pending_batch_from_option() {
        let ctx = session::context::QueryContext::arc();
        let (response_tx, _response_rx) = oneshot::channel();
        let permit = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        let mut pending_flush =
            PendingCore::new(TimingFlushPolicy::try_new(Duration::from_secs(10), 1).unwrap());
        pending_flush.submit(
            FlushWaiter {
                _completion: None,
                response_tx,
                _permit: Arc::new(permit),
            },
            1,
        );
        let mut batch = Some(PendingBatch {
            inputs: 1,
            tables: HashMap::from([(
                42,
                TableBatch {
                    table_name: "cpu".to_string(),
                    table_id: 42,
                    batches: vec![mock_aligned_tag_batch("tag1", "host-1", 1000, 1.0)],
                    row_count: 1,
                },
            )]),
            db_string: ctx.get_db_string(),
            ctx: ctx.clone(),
        });

        let flush = drain_batch(
            &mut batch,
            &mut pending_flush,
            Some(FlushTrigger::Submission),
        )
        .unwrap();

        assert!(batch.is_none());
        assert!(pending_flush.is_empty());
        assert_eq!(0, pending_flush.total_rows());
        assert_eq!(1, flush.waiters.len());
        assert_eq!(1, flush.total_row_count);
        assert_eq!(1, flush.table_batches.len());
        assert_eq!(ctx.get_db_string(), flush.db_string);
        assert_eq!(ctx.current_catalog(), flush.ctx.current_catalog());
    }

    #[tokio::test]
    async fn test_drain_batch_preserves_unready_state_and_clears_zero_rows() {
        for total_rows in [0, 1] {
            let mut pending_flush =
                PendingCore::new(TimingFlushPolicy::try_new(Duration::from_secs(10), 2).unwrap());
            let mut batch = Some(PendingBatch::new(session::context::QueryContext::arc()));
            let semaphore = Arc::new(Semaphore::new(1));
            let (response_tx, mut response_rx) = oneshot::channel();
            pending_flush.submit(
                FlushWaiter {
                    _completion: None,
                    response_tx,
                    _permit: Arc::new(semaphore.clone().acquire_owned().await.unwrap()),
                },
                total_rows,
            );
            assert!(
                drain_batch(
                    &mut batch,
                    &mut pending_flush,
                    Some(FlushTrigger::Submission)
                )
                .is_none()
            );
            assert!(batch.is_some());
            assert!(!pending_flush.is_empty());
            assert_eq!(total_rows, pending_flush.total_rows());
            assert_eq!(0, semaphore.available_permits());

            let drained = drain_batch(&mut batch, &mut pending_flush, None);
            assert!(batch.is_none());
            assert!(pending_flush.is_empty());
            assert_eq!(0, pending_flush.total_rows());
            if total_rows == 0 {
                assert!(drained.is_none());
                assert_eq!(1, semaphore.available_permits());
                assert!(matches!(
                    response_rx.try_recv(),
                    Err(oneshot::error::TryRecvError::Closed)
                ));
            } else {
                let drained = drained.unwrap();
                assert_eq!(1, drained.total_row_count);
                assert_eq!(1, drained.waiters.len());
                assert_eq!(0, semaphore.available_permits());
                drop(drained);
                assert_eq!(1, semaphore.available_permits());
            }
        }
    }

    #[test]
    fn test_pending_batch_keeps_same_name_batches_with_distinct_table_ids() {
        let ctx = session::context::QueryContext::arc();
        let mut pending_batch = PendingBatch::new(ctx);

        pending_batch.add_table_batch(
            "cpu".to_string(),
            42,
            mock_aligned_tag_batch("tag1", "host-1", 1000, 1.0),
        );
        pending_batch.add_table_batch(
            "cpu".to_string(),
            43,
            mock_aligned_tag_batch("tag1", "host-1", 2000, 2.0),
        );

        assert_eq!(2, pending_batch.tables.len());
        assert_eq!(42, pending_batch.tables[&42].table_id);
        assert_eq!(43, pending_batch.tables[&43].table_id);
        assert_eq!("cpu", pending_batch.tables[&42].table_name);
        assert_eq!("cpu", pending_batch.tables[&43].table_name);
    }

    #[tokio::test]
    async fn test_remove_worker_if_same_channel_removes_matching_entry() {
        let workers = WorkerRegistry::new();
        let key = BatchKey {
            catalog: "greptime".to_string(),
            schema: "public".to_string(),
            physical_table: "phy".to_string(),
            skip_wal: false,
        };

        let (tx, _rx) = mpsc::channel::<WorkerCommand>(1);
        workers.get_or_insert_with(key.clone(), || tx.clone()).await;

        assert!(remove_worker_if_same_channel(&workers, &key, &tx).await);
        assert!(workers.is_empty().await);
    }

    #[tokio::test]
    async fn test_remove_worker_if_same_channel_keeps_newer_entry() {
        let workers = WorkerRegistry::new();
        let key = BatchKey {
            catalog: "greptime".to_string(),
            schema: "public".to_string(),
            physical_table: "phy".to_string(),
            skip_wal: false,
        };

        let (stale_tx, _stale_rx) = mpsc::channel::<WorkerCommand>(1);
        let (fresh_tx, _fresh_rx) = mpsc::channel::<WorkerCommand>(1);
        workers
            .get_or_insert_with(key.clone(), || fresh_tx.clone())
            .await;

        assert!(!remove_worker_if_same_channel(&workers, &key, &stale_tx).await);
        assert!(workers.get(&key).await.is_some());
        assert!(workers.get(&key).await.unwrap().same_channel(&fresh_tx));
    }

    #[test]
    fn test_worker_idle_timeout_close_decision() {
        assert!(should_close_worker_on_idle_timeout(0, 0));
        assert!(!should_close_worker_on_idle_timeout(1, 0));
        assert!(!should_close_worker_on_idle_timeout(0, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn test_worker_preserves_first_deadline_and_inline_shutdown() {
        let flush_interval = Duration::from_secs(10);
        let worker_idle_timeout = Duration::from_secs(30);
        let (_key, workers, worker_tx, shutdown, flush_limiter, worker_handle) =
            spawn_test_worker(flush_interval, worker_idle_timeout, 3, 1).await;

        // Start the worker, then size-flush a batch halfway to the first
        // worker-aligned interval boundary. This arms the reusable timer and
        // drains the batch before that deadline is reached.
        tokio::task::yield_now().await;
        advance(flush_interval / 2).await;
        let size_flush_rx = submit_mock_worker_batch(&worker_tx, 3, 1000).await;
        let size_flush_result =
            receive_mock_flush_result(size_flush_rx, "row threshold did not flush the first batch")
                .await;
        assert_missing_physical_table(size_flush_result);

        // Submit a low-volume batch before the first batch's old timer would
        // expire. It must receive a fresh full interval.
        advance(flush_interval / 5).await;
        let mut timed_flush_rx = submit_mock_worker_batch(&worker_tx, 1, 2000).await;

        let first_submission = tokio::time::Instant::now();
        advance(flush_interval / 2).await;
        let later_flush_rx = submit_mock_worker_batch(&worker_tx, 1, 3000).await;
        advance(flush_interval / 2 - Duration::from_millis(1)).await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(matches!(
            timed_flush_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        advance(Duration::from_millis(1)).await;
        let timed_flush_result = receive_mock_flush_result(
            timed_flush_rx,
            "batch was not flushed one interval after its creation",
        )
        .await;
        assert_missing_physical_table(timed_flush_result);

        assert_eq!(
            first_submission + flush_interval,
            tokio::time::Instant::now()
        );
        assert_missing_physical_table(
            receive_mock_flush_result(
                later_flush_rx,
                "later submission was not included in the timed flush",
            )
            .await,
        );

        // Shutdown retains the existing inline path even with no flush permits.
        let _held_permit = flush_limiter.acquire().await.unwrap();
        let shutdown_flush_rx = submit_mock_worker_batch(&worker_tx, 1, 4000).await;
        let shutdown_at = tokio::time::Instant::now();
        let _ = shutdown.send(());
        assert_missing_physical_table(
            receive_mock_flush_result(
                shutdown_flush_rx,
                "shutdown incorrectly waited for a flush permit",
            )
            .await,
        );
        assert_eq!(shutdown_at, tokio::time::Instant::now());
        tokio::time::timeout(WORKER_TEST_TIMEOUT, worker_handle)
            .await
            .expect("worker did not exit after shutdown")
            .unwrap();
        assert!(
            workers.is_empty().await,
            "worker did not remove itself after shutdown"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_worker_drains_reserved_submission_on_idle_timeout() {
        let flush_interval = Duration::from_secs(10);
        let worker_idle_timeout = Duration::from_secs(30);

        for replace_during_drain in [false, true] {
            let (key, workers, worker_tx, _shutdown, flush_limiter, worker_handle) =
                spawn_test_worker(flush_interval, worker_idle_timeout, 3, 1).await;

            tokio::task::yield_now().await;

            let held_permit = flush_limiter.acquire().await.unwrap();
            // Simulate a concurrent `send()` that reserved a channel slot before
            // the idle timeout fired (`rx.len() == 0` while the permit is held).
            let permit = worker_tx.reserve().await.unwrap();

            advance(worker_idle_timeout).await;
            tokio::time::timeout(Duration::from_secs(1), worker_tx.closed())
                .await
                .expect("idle timeout should close the worker channel");

            assert!(
                workers.get(&key).await.is_none(),
                "closed worker channel should not be returned for new submissions"
            );

            let replacement = if replace_during_drain {
                let (replacement_tx, replacement_rx) = workers.get_or_create(key.clone(), 1).await;
                assert!(
                    replacement_rx.is_some(),
                    "closing worker entry should be replaced immediately"
                );
                assert!(!worker_tx.same_channel(&replacement_tx));
                Some((replacement_tx, replacement_rx))
            } else {
                None
            };

            let (cmd, mut response_rx) = mock_submit_command(1, 1000);
            permit.send(cmd);
            drop(worker_tx);

            // Final flush on idle retirement must honor `flush_limiter`.
            assert!(
                tokio::time::timeout(Duration::from_secs(1), &mut response_rx)
                    .await
                    .is_err(),
                "idle worker final flush bypassed the flush concurrency limit"
            );

            drop(held_permit);
            let result = receive_mock_flush_result(
                response_rx,
                "idle-closing worker dropped an accepted submission",
            )
            .await;
            assert_missing_physical_table(result);

            tokio::time::timeout(WORKER_TEST_TIMEOUT, worker_handle)
                .await
                .expect("worker did not exit after draining on idle timeout")
                .unwrap();

            if let Some((replacement_tx, _replacement_rx)) = replacement {
                let registered = workers
                    .get(&key)
                    .await
                    .expect("exiting worker removed replacement entry");
                assert!(registered.same_channel(&replacement_tx));
            } else {
                assert!(
                    workers.is_empty().await,
                    "worker did not remove itself after draining and exiting on idle timeout"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_worker_drains_reserved_submission_on_shutdown() {
        let flush_interval = Duration::from_secs(10);
        let worker_idle_timeout = Duration::from_secs(30);

        // Threshold-sized submission flushes inline while another reserved slot
        // keeps `rx.recv()` from returning `None`.
        {
            let (_key, workers, worker_tx, shutdown, flush_limiter, worker_handle) =
                spawn_test_worker(flush_interval, worker_idle_timeout, 1, 2).await;

            tokio::task::yield_now().await;

            let _held_permit = flush_limiter.acquire().await.unwrap();
            let permit1 = worker_tx.reserve().await.unwrap();
            let permit2 = worker_tx.reserve().await.unwrap();

            let _ = shutdown.send(());
            tokio::time::timeout(Duration::from_secs(1), worker_tx.closed())
                .await
                .expect("shutdown should close the worker channel before idle timeout");

            let (cmd, response_rx) = mock_submit_command(1, 1000);
            permit1.send(cmd);

            let result = tokio::time::timeout(Duration::from_secs(1), response_rx)
                .await
                .expect("shutdown threshold submission waited for channel drain or flush permit")
                .expect("flush result channel closed without a result");
            assert_missing_physical_table(result);

            drop(permit2);
            drop(worker_tx);
            tokio::time::timeout(WORKER_TEST_TIMEOUT, worker_handle)
                .await
                .expect("worker did not exit after shutdown drain")
                .unwrap();
            assert!(
                workers.is_empty().await,
                "worker did not remove itself after draining and exiting on shutdown"
            );
        }

        // Sub-threshold submission held across its flush deadline stays pending
        // while draining (deadline flush disabled during shutdown), then flushes
        // inline on `recv(None)` without waiting for a flush permit.
        {
            let (_key, workers, worker_tx, shutdown, flush_limiter, worker_handle) =
                spawn_test_worker(flush_interval, worker_idle_timeout, 2, 2).await;

            tokio::task::yield_now().await;

            let _held_permit = flush_limiter.acquire().await.unwrap();
            let permit1 = worker_tx.reserve().await.unwrap();
            let permit2 = worker_tx.reserve().await.unwrap();

            let _ = shutdown.send(());
            tokio::time::timeout(Duration::from_secs(1), worker_tx.closed())
                .await
                .expect("shutdown should close the worker channel before idle timeout");

            let (cmd, mut response_rx) = mock_submit_command(1, 1000);
            permit1.send(cmd);

            assert!(
                tokio::time::timeout(flush_interval + Duration::from_secs(1), &mut response_rx)
                    .await
                    .is_err(),
                "shutdown should not run deadline flushes while draining"
            );

            drop(permit2);
            drop(worker_tx);
            let result = receive_mock_flush_result(
                response_rx,
                "shutting-down worker dropped a sub-threshold submission",
            )
            .await;
            assert_missing_physical_table(result);

            tokio::time::timeout(WORKER_TEST_TIMEOUT, worker_handle)
                .await
                .expect("worker did not exit after shutdown drain")
                .unwrap();
            assert!(
                workers.is_empty().await,
                "worker did not remove itself after draining and exiting on shutdown"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_worker_observes_shutdown_sent_before_first_poll() {
        let flush_interval = Duration::from_secs(10);
        let worker_idle_timeout = Duration::from_secs(30);
        let (cmd, response_rx) = mock_submit_command(1, 1000);
        let (_key, workers, worker_tx, shutdown, flush_limiter, worker_handle) =
            spawn_test_worker(flush_interval, worker_idle_timeout, 2, 1).await;

        let _held_permit = flush_limiter.acquire().await.unwrap();
        worker_tx.try_send(cmd).unwrap();
        let shutdown_at = tokio::time::Instant::now();
        let _ = shutdown.send(());
        drop(worker_tx);

        let result = receive_mock_flush_result(
            response_rx,
            "worker missed shutdown broadcast sent before its first poll",
        )
        .await;
        assert_missing_physical_table(result);
        assert_eq!(shutdown_at, tokio::time::Instant::now());

        tokio::time::timeout(WORKER_TEST_TIMEOUT, worker_handle)
            .await
            .expect("worker did not exit after early shutdown")
            .unwrap();
        assert!(
            workers.is_empty().await,
            "worker did not remove itself after early shutdown"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_worker_flushes_inline_on_shutdown_while_waiting_for_flush_permit() {
        let flush_interval = Duration::from_secs(10);
        let worker_idle_timeout = Duration::from_secs(30);
        let (_key, workers, worker_tx, shutdown, flush_limiter, worker_handle) =
            spawn_test_worker(flush_interval, worker_idle_timeout, 1, 1).await;

        tokio::task::yield_now().await;

        let _held_permit = flush_limiter.acquire().await.unwrap();
        let (cmd, mut response_rx) = mock_submit_command(1, 1000);
        worker_tx.send(cmd).await.unwrap();

        // With capacity 1, reserving again proves the worker dequeued `cmd`.
        drop(
            tokio::time::timeout(Duration::from_secs(1), worker_tx.reserve())
                .await
                .expect("worker did not dequeue threshold submission")
                .unwrap(),
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(1), &mut response_rx)
                .await
                .is_err(),
            "threshold flush did not wait for the held flush permit"
        );

        let _ = shutdown.send(());
        tokio::time::timeout(Duration::from_secs(1), worker_tx.closed())
            .await
            .expect("shutdown should close the worker channel while waiting for flush capacity");
        drop(worker_tx);

        let result = receive_mock_flush_result(
            response_rx,
            "shutdown did not flush the pending batch inline while flush permit was held",
        )
        .await;
        assert_missing_physical_table(result);

        tokio::time::timeout(WORKER_TEST_TIMEOUT, worker_handle)
            .await
            .expect("worker did not exit after shutdown while waiting for flush permit")
            .unwrap();
        assert!(
            workers.is_empty().await,
            "worker did not remove itself after shutdown"
        );
    }

    const WORKER_TEST_TIMEOUT: Duration = Duration::from_secs(30);

    async fn spawn_test_worker(
        flush_interval: Duration,
        worker_idle_timeout: Duration,
        max_batch_rows: usize,
        channel_capacity: usize,
    ) -> (
        BatchKey,
        Arc<WorkerRegistry<BatchKey, WorkerCommand>>,
        mpsc::Sender<WorkerCommand>,
        broadcast::Sender<()>,
        FlushLimiter,
        JoinHandle<()>,
    ) {
        let key = BatchKey {
            catalog: "greptime".to_string(),
            schema: "public".to_string(),
            physical_table: "phy".to_string(),
            skip_wal: false,
        };
        let workers = Arc::new(WorkerRegistry::new());
        let (worker_tx, worker_rx) = mpsc::channel(channel_capacity);
        workers
            .get_or_insert_with(key.clone(), || worker_tx.clone())
            .await;

        let backend = Arc::new(MemoryKvBackend::default());
        let table_route_cache = Arc::new(new_table_route_cache(
            "pending-rows-flush-deadline-routes".to_string(),
            CacheBuilder::new(1).build(),
            backend.clone(),
        ));
        let partition_info_cache = Arc::new(new_partition_info_cache(
            "pending-rows-flush-deadline-partitions".to_string(),
            CacheBuilder::new(1).build(),
            table_route_cache.clone(),
        ));
        let partition_manager = Arc::new(PartitionRuleManager::new(
            backend,
            table_route_cache,
            partition_info_cache,
        ));
        let node_manager: NodeManagerRef = Arc::new(ConcurrentMockNodeManager {
            datanodes: Arc::new(HashMap::new()),
        });
        let write_dispatcher = Arc::new(WriteDispatcher::new(
            node_manager,
            partition_manager.clone(),
        ));
        let catalog_manager = MemoryCatalogManager::with_default_setup();
        let (flow_notification_tx, _flow_notification_rx) =
            FlowNotifier::try_new(1, FLOW_NOTIFICATION_DROPPED.clone()).unwrap();
        let (shutdown, _) = broadcast::channel(1);

        let flush_limiter = FlushLimiter::try_new(1).unwrap();
        let worker_handle = start_worker(
            key.clone(),
            worker_tx.clone(),
            workers.clone(),
            worker_rx,
            shutdown.clone(),
            partition_manager,
            write_dispatcher,
            catalog_manager,
            flow_notification_tx,
            worker_idle_timeout,
            TimingFlushPolicy::try_new(flush_interval, max_batch_rows).unwrap(),
            flush_limiter.clone(),
        );

        (
            key,
            workers,
            worker_tx,
            shutdown,
            flush_limiter,
            worker_handle,
        )
    }

    fn mock_submit_command(
        total_rows: usize,
        timestamp: i64,
    ) -> (WorkerCommand, oneshot::Receiver<WriteProgress>) {
        let (response_tx, response_rx) = oneshot::channel();
        let permit = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        let table_batches = (0..total_rows)
            .map(|offset| {
                (
                    "cpu".to_string(),
                    42,
                    mock_aligned_tag_batch("tag1", "host-1", timestamp + offset as i64, 1.0),
                )
            })
            .collect();
        let cmd = WorkerCommand::Submit {
            _completion: None,
            table_batches,
            total_rows,
            ctx: session::context::QueryContext::arc(),
            response_tx,
            _permit: Arc::new(permit),
        };
        (cmd, response_rx)
    }

    async fn submit_mock_worker_batch(
        worker_tx: &mpsc::Sender<WorkerCommand>,
        total_rows: usize,
        timestamp: i64,
    ) -> oneshot::Receiver<WriteProgress> {
        let (cmd, response_rx) = mock_submit_command(total_rows, timestamp);
        worker_tx.send(cmd).await.unwrap();

        // The channel is FIFO, so the ack proves the worker has dequeued and
        // processed the submission (anchoring the flush deadline) before the
        // caller advances virtual time.
        let (ack_tx, ack_rx) = oneshot::channel();
        worker_tx.send(WorkerCommand::Ack { ack_tx }).await.unwrap();
        ack_rx
            .await
            .expect("worker exited before acking the submitted batch");

        response_rx
    }

    async fn receive_mock_flush_result(
        response_rx: oneshot::Receiver<WriteProgress>,
        context: &str,
    ) -> WriteProgress {
        // Under paused time the timeout auto-advances the clock and fires
        // deterministically if the flush never completes.
        tokio::time::timeout(WORKER_TEST_TIMEOUT, response_rx)
            .await
            .unwrap_or_else(|_| panic!("{context}"))
            .expect("flush result channel closed without a result")
    }

    fn assert_missing_physical_table(result: WriteProgress) {
        let err = result
            .error
            .expect("the empty catalog should make the flush fail");
        assert!(
            err.to_string().contains("not found during pending flush"),
            "unexpected flush error: {err}"
        );
    }
}
