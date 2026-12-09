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

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use catalog::memory::MemoryCatalogManager;
use catalog::{DeregisterTableRequest, RegisterTableRequest};
use client::OutputWithMetrics;
use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
use common_error::ext::BoxedError;
use common_error::mock::MockError;
use common_error::status_code::StatusCode;
#[cfg(feature = "enterprise")]
use common_meta::ddl::create_flow::FLOW_MAX_MEMORY_OPTION_KEY;
use common_query::Output;
use common_recordbatch::RecordBatch;
use common_recordbatch::adapter::{PieceWatermark, RecordBatchMetrics};
use common_time::{TimeToLive, Timestamp};
use datatypes::data_type::ConcreteDataType as CDT;
use datatypes::schema::{ColumnSchema, Schema};
use datatypes::vectors::{
    TimestampMillisecondVector, TimestampNanosecondVector, UInt32Vector, VectorRef,
};
use pretty_assertions::assert_eq;
use prost::Message;
use query::options::{
    FLOW_ID, FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE,
    FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY, FLOW_MAX_MEMORY_BYTES, FLOW_READ_ROW_SEQUENCE,
    FLOW_SCHEDULED_TIME_MILLIS, FLOW_SINK_TABLE_ID, QueryOptions,
};
use session::context::QueryContext;
use snafu::ResultExt;
use substrait::substrait_proto_df::proto::Plan;
use table::Table;
use table::metadata::FilterPushDownType;
use table::test_util::MemTable;

use super::*;
use crate::batching_mode::checkpoint::{
    CHECKPOINT_DECISION_ADVANCE, CHECKPOINT_DECISION_FALLBACK, CHECKPOINT_REASON_NONE,
    FlowCheckpointDecision, FlowQueryFallbackReason,
};
#[cfg(feature = "enterprise")]
use crate::batching_mode::engine::BatchingEngine;
use crate::batching_mode::eval_schedule::{FlowMissedTickPolicy, FlowScheduleConfig};
use crate::batching_mode::state::CheckpointMode;
use crate::batching_mode::time_window::find_time_window_expr;
use crate::test_utils::create_test_query_engine;

fn incremental_batch_opts() -> Arc<BatchingModeOptions> {
    Arc::new(BatchingModeOptions {
        experimental_enable_incremental_read: true,
        ..Default::default()
    })
}

struct CountingExecution {
    calls: std::sync::atomic::AtomicUsize,
    active: std::sync::atomic::AtomicUsize,
    max_active: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl crate::BatchingExecution for CountingExecution {
    async fn execute_once(
        self: Arc<Self>,
        _guard: BatchingExecutionGuard,
        _task: &BatchingTask,
        _engine: &QueryEngineRef,
        _frontend: &Arc<FrontendClient>,
        _max_window_cnt: Option<usize>,
    ) -> ExecuteOnceOutcome {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let active = self
            .active
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        self.max_active
            .fetch_max(active, std::sync::atomic::Ordering::SeqCst);
        tokio::task::yield_now().await;
        self.active
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        ExecuteOnceOutcome {
            new_query: None,
            result: Ok(None),
        }
    }
}

struct RetainingExecution {
    calls: std::sync::atomic::AtomicUsize,
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    finished: Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl crate::BatchingExecution for RetainingExecution {
    async fn execute_once(
        self: Arc<Self>,
        guard: BatchingExecutionGuard,
        _task: &BatchingTask,
        _engine: &QueryEngineRef,
        _frontend: &Arc<FrontendClient>,
        _max_window_cnt: Option<usize>,
    ) -> ExecuteOnceOutcome {
        if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) != 0 {
            return ExecuteOnceOutcome {
                new_query: None,
                result: Ok(None),
            };
        }

        let started = self.started.clone();
        let release = self.release.clone();
        let finished = self.finished.clone();
        let child = tokio::spawn(async move {
            started.notify_one();
            release.notified().await;
            drop(guard);
            finished.notify_one();
            ExecuteOnceOutcome {
                new_query: None,
                result: Ok(None),
            }
        });
        match child.await {
            Ok(outcome) => outcome,
            Err(err) => ExecuteOnceOutcome {
                new_query: None,
                result: Err(Error::Unexpected {
                    reason: format!("retaining test child failed: {err}"),
                    location: snafu::location!(),
                }),
            },
        }
    }
}

/// Records the completed plan handed to it by the task.
#[derive(Default)]
struct PlanRecordingExecution {
    plans: std::sync::Mutex<Vec<LogicalPlan>>,
}

#[async_trait::async_trait]
impl crate::BatchingExecution for PlanRecordingExecution {
    async fn execute_once(
        self: Arc<Self>,
        _guard: BatchingExecutionGuard,
        _task: &BatchingTask,
        _engine: &QueryEngineRef,
        _frontend: &Arc<FrontendClient>,
        _max_window_cnt: Option<usize>,
    ) -> ExecuteOnceOutcome {
        ExecuteOnceOutcome {
            new_query: None,
            result: Ok(None),
        }
    }

    fn rewrite_plan(&self, _task: &BatchingTask, plan: LogicalPlan) -> crate::Result<LogicalPlan> {
        self.plans.lock().unwrap().push(plan.clone());
        Ok(plan)
    }
}

#[tokio::test]
async fn test_sequence_range_producer_keeps_memtable_only_for_non_mito_source() {
    let parts = new_test_task_engine_and_plan_with_query_and_opts(
        "SELECT number, ts FROM numbers_with_ts",
        "numbers_with_ts",
        incremental_batch_opts(),
    )
    .await;
    configure_source_capability(&parts.query_engine, "file", true).await;
    let task = parts.task;
    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1024_u64, 10_u64)]));

    let extensions = task.build_flow_query_extensions(true, true).await.unwrap();

    assert_eq!(
        extensions,
        vec![
            ("flow.return_region_seq", "true".to_string()),
            (FLOW_SINK_TABLE_ID, "1".to_string()),
            (
                FLOW_INCREMENTAL_MODE,
                FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY.to_string(),
            ),
            (
                FLOW_INCREMENTAL_AFTER_SEQS,
                serde_json::json!({"1024": 10}).to_string(),
            ),
        ]
    );
}

#[tokio::test]
async fn test_execution_hook_receives_the_completed_incremental_plan() {
    let sink_table = "hook_sink";
    let query = "SELECT max(number) AS number, ts FROM numbers_with_ts GROUP BY ts";
    let TestTaskParts {
        task, query_engine, ..
    } = new_test_task_engine_and_plan_with_query(query, sink_table).await;
    register_auto_created_aggregate_sink(&query_engine, sink_table);

    let ctx = task.state.read().unwrap().query_ctx.clone();
    let plan = sql_to_df_plan(ctx, query_engine.clone(), query, true)
        .await
        .unwrap();
    let (sink, _) = get_table_info_df_schema(
        query_engine.engine_state().catalog_manager().clone(),
        [
            "greptime".to_string(),
            "public".to_string(),
            sink_table.to_string(),
        ],
    )
    .await
    .unwrap();
    let table_provider = Arc::new(DfTableProviderAdapter::new(sink));
    let table_source = Arc::new(DefaultTableSource::new(table_provider));
    let dml_plan = LogicalPlan::Dml(DmlStatement::new(
        datafusion_common::TableReference::bare("test"),
        table_source,
        WriteOp::Insert(datafusion_expr::dml::InsertOp::Append),
        Arc::new(plan),
    ));

    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));

    let execution = Arc::new(PlanRecordingExecution::default());
    let task = task.with_execution(Some(execution.clone()));
    let (frontend_client, _handler) =
        FrontendClient::from_empty_grpc_handler(QueryOptions::default());
    let frontend = Arc::new(frontend_client);
    let dirty_restore = DirtyRestore::Unscoped(dirty_range(10, 15));

    let _ = task
        .execute_plan_unlocked(
            &query_engine,
            &frontend,
            &dml_plan,
            &dirty_restore,
            &QueryCoverage::IncrementalDelta,
        )
        .await;

    let recorded = execution.plans.lock().unwrap();
    let plan = recorded
        .first()
        .expect("the execution hook must see the plan that is dispatched");
    let plan_text = plan.to_string();
    assert!(
        plan_text.contains("Left Join"),
        "the hook must receive the completed delta-sink merge plan, got:\n{plan_text}"
    );
}

#[tokio::test]
async fn test_execution_delegate_dispatch_is_serialized() {
    let TestTaskParts {
        task, query_engine, ..
    } = new_test_task_engine_and_plan_with_query("SELECT number, ts FROM numbers_with_ts", "sink")
        .await;
    let execution = Arc::new(CountingExecution {
        calls: Default::default(),
        active: Default::default(),
        max_active: Default::default(),
    });
    let task = task.with_execution(Some(execution.clone()));
    let (frontend, _handler) = FrontendClient::from_empty_grpc_handler(QueryOptions::default());
    let frontend = Arc::new(frontend);

    let first = task.execute_once_serialized(&query_engine, &frontend, None);
    let second = task.execute_once_serialized(&query_engine, &frontend, None);
    let (first, second) = tokio::join!(first, second);
    assert_eq!(first.unwrap(), None);
    assert_eq!(second.unwrap(), None);
    assert_eq!(execution.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(
        execution
            .max_active
            .load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the existing execution_lock must span delegate execution"
    );
}

#[tokio::test]
async fn test_delegate_guard_survives_caller_cancellation_until_child_finishes() {
    let TestTaskParts {
        task, query_engine, ..
    } = new_test_task_engine_and_plan_with_query("SELECT number, ts FROM numbers_with_ts", "sink")
        .await;
    let execution = Arc::new(RetainingExecution {
        calls: Default::default(),
        started: Arc::new(tokio::sync::Notify::new()),
        release: Arc::new(tokio::sync::Notify::new()),
        finished: Arc::new(tokio::sync::Notify::new()),
    });
    let task = task.with_execution(Some(execution.clone()));
    let (frontend, _handler) = FrontendClient::from_empty_grpc_handler(QueryOptions::default());
    let frontend = Arc::new(frontend);

    let first_task = task.clone();
    let first_engine = query_engine.clone();
    let first_frontend = frontend.clone();
    let first = tokio::spawn(async move {
        first_task
            .execute_once_serialized(&first_engine, &first_frontend, None)
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), execution.started.notified())
        .await
        .expect("delegate child did not retain the guard");
    first.abort();
    assert!(
        first
            .await
            .expect_err("caller cancellation should abort")
            .is_cancelled()
    );

    let second = task.execute_once_serialized(&query_engine, &frontend, None);
    futures::pin_mut!(second);
    assert!(
        matches!(futures::poll!(second.as_mut()), Poll::Pending),
        "the next round must remain pending while the retained guard is held"
    );
    assert_eq!(
        execution.calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the pending waiter must not enter the collaborator"
    );
    execution.release.notify_one();
    tokio::time::timeout(Duration::from_secs(1), execution.finished.notified())
        .await
        .expect("delegate child did not release its guard");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), second)
            .await
            .expect("next round should proceed after child release")
            .unwrap(),
        None
    );
    assert_eq!(execution.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[tokio::test]
async fn test_scheduled_context_is_retained_until_delegate_child_releases_guard() {
    let TestTaskParts {
        task, query_engine, ..
    } = new_test_task_engine_and_plan_with_query("SELECT number, ts FROM numbers_with_ts", "sink")
        .await;
    let execution = Arc::new(RetainingExecution {
        calls: Default::default(),
        started: Arc::new(tokio::sync::Notify::new()),
        release: Arc::new(tokio::sync::Notify::new()),
        finished: Arc::new(tokio::sync::Notify::new()),
    });
    let task = task.with_execution(Some(execution.clone()));
    let (frontend, _handler) = FrontendClient::from_empty_grpc_handler(QueryOptions::default());
    let frontend = Arc::new(frontend);
    let scheduled = 1_700_000_000;

    let task_to_run = task.clone();
    let engine_to_run = query_engine.clone();
    let frontend_to_run = frontend.clone();
    let execution_call = tokio::spawn(async move {
        task_to_run
            .execute_once_serialized_at_scheduled_time(&engine_to_run, &frontend_to_run, scheduled)
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), execution.started.notified())
        .await
        .expect("scheduled delegate child did not start");
    assert_eq!(
        task.state
            .read()
            .unwrap()
            .query_ctx
            .extension(FLOW_SCHEDULED_TIME_MILLIS),
        Some("1700000000000"),
        "scheduled context restored before the delegate child released the guard"
    );
    execution_call.abort();
    match execution_call.await {
        Err(error) => assert!(error.is_cancelled()),
        Ok(_) => panic!("scheduled caller cancellation should abort"),
    }
    assert_eq!(
        task.state
            .read()
            .unwrap()
            .query_ctx
            .extension(FLOW_SCHEDULED_TIME_MILLIS),
        Some("1700000000000"),
        "scheduled context restored after caller cancellation but before child release"
    );

    execution.release.notify_one();
    tokio::time::timeout(Duration::from_secs(1), execution.finished.notified())
        .await
        .expect("scheduled delegate child did not release its guard");
    assert_eq!(
        task.state
            .read()
            .unwrap()
            .query_ctx
            .extension(FLOW_SCHEDULED_TIME_MILLIS),
        None,
        "scheduled context was not restored when child released guard"
    );
}

struct BlockingDefaultExecutionHandler {
    entered: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    dropped: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

struct DropAck(Option<tokio::sync::oneshot::Sender<()>>);

impl Drop for DropAck {
    fn drop(&mut self) {
        if let Some(dropped) = self.0.take() {
            let _ = dropped.send(());
        }
    }
}

#[async_trait::async_trait]
impl crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError
    for BlockingDefaultExecutionHandler
{
    async fn do_query(
        &self,
        _query: api::v1::greptime_request::Request,
        _ctx: QueryContextRef,
    ) -> std::result::Result<Output, BoxedError> {
        let _ack = DropAck(self.dropped.lock().unwrap().take());
        if let Some(entered) = self.entered.lock().unwrap().take() {
            let _ = entered.send(());
        }
        std::future::pending().await
    }
}

#[tokio::test]
async fn test_default_execution_remains_inline_and_cancellable() {
    let query = "SELECT number, date_bin(INTERVAL '5 second', ts) AS time_window \
                 FROM numbers_with_ts GROUP BY time_window, number";
    let TestTaskParts {
        task, query_engine, ..
    } = new_time_window_test_task_with_query(query).await;
    register_twe_sink(&query_engine, "missing_sink", 9200);
    task.mark_all_windows_as_dirty().unwrap();

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
    let handler: Arc<dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError> =
        Arc::new(BlockingDefaultExecutionHandler {
            entered: std::sync::Mutex::new(Some(entered_tx)),
            dropped: std::sync::Mutex::new(Some(dropped_tx)),
        });
    let frontend = Arc::new(FrontendClient::from_grpc_handler(
        Arc::downgrade(&handler),
        QueryOptions::default(),
    ));

    let task_to_cancel = task.clone();
    let engine_to_cancel = query_engine.clone();
    let frontend_to_cancel = frontend.clone();
    let caller = tokio::spawn(async move {
        task_to_cancel
            .execute_once_serialized(&engine_to_cancel, &frontend_to_cancel, None)
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), entered_rx)
        .await
        .expect("default execution did not dispatch a frontend query")
        .expect("default execution handler entry notification dropped");
    caller.abort();
    match caller.await {
        Err(error) => assert!(error.is_cancelled()),
        Ok(_) => panic!("default caller cancellation should abort"),
    }
    tokio::time::timeout(Duration::from_secs(1), dropped_rx)
        .await
        .expect("cancelling default execution did not drop the active frontend future")
        .expect("default execution drop acknowledgement was not sent");
    tokio::time::timeout(
        Duration::from_secs(1),
        task.execution_lock.clone().lock_owned(),
    )
    .await
    .expect("default execution must not leave an owned child holding the lock");
}

async fn new_test_task_and_plan_with_missing_sink() -> (BatchingTask, LogicalPlan) {
    new_test_task_engine_and_plan_with_query(
        "SELECT number, ts FROM numbers_with_ts",
        "missing_sink",
    )
    .await
    .into_task_and_plan()
}

struct TestTaskParts {
    task: BatchingTask,
    query_engine: QueryEngineRef,
    plan: LogicalPlan,
}

impl TestTaskParts {
    fn into_task_and_plan(self) -> (BatchingTask, LogicalPlan) {
        (self.task, self.plan)
    }
}

async fn new_test_task_engine_and_plan_with_query(query: &str, sink_table: &str) -> TestTaskParts {
    new_test_task_engine_and_plan_with_query_and_opts(query, sink_table, incremental_batch_opts())
        .await
}

async fn new_test_task_engine_and_plan_with_query_and_opts(
    query: &str,
    sink_table: &str,
    batch_opts: Arc<BatchingModeOptions>,
) -> TestTaskParts {
    new_test_task_engine_and_plan_with_query_and_opts_and_required(
        query, sink_table, batch_opts, false,
    )
    .await
}

async fn new_test_task_engine_and_plan_with_query_and_opts_and_required(
    query: &str,
    sink_table: &str,
    batch_opts: Arc<BatchingModeOptions>,
    exact_sequence_range_required: bool,
) -> TestTaskParts {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let plan = sql_to_df_plan(
        ctx.clone(),
        query_engine.clone(),
        "SELECT number, ts FROM numbers_with_ts",
        true,
    )
    .await
    .unwrap();
    let (_tx, rx) = tokio::sync::oneshot::channel();

    let task = BatchingTask::try_new_with_exact_sequence_range_required(
        TaskArgs {
            flow_id: 1,
            query,
            plan: plan.clone(),
            time_window_expr: None,
            expire_after: None,
            sink_table_name: [
                "greptime".to_string(),
                "public".to_string(),
                sink_table.to_string(),
            ],
            source_table_names: vec![[
                "greptime".to_string(),
                "public".to_string(),
                "numbers_with_ts".to_string(),
            ]],
            query_ctx: ctx,
            catalog_manager: query_engine.engine_state().catalog_manager().clone(),
            shutdown_rx: rx,
            batch_opts,
            flow_eval_interval: None,
            eval_schedule: None,
            max_memory_bytes: None,
        },
        exact_sequence_range_required,
    )
    .unwrap();

    TestTaskParts {
        task,
        query_engine,
        plan,
    }
}

#[tokio::test]
async fn test_incremental_read_is_disabled_by_default() {
    let task = new_test_task_engine_and_plan_with_query_and_opts(
        "SELECT number, ts FROM numbers_with_ts",
        "numbers_with_ts",
        Arc::new(BatchingModeOptions::default()),
    )
    .await
    .task;

    assert!(task.state.read().unwrap().is_incremental_disabled());
}

#[tokio::test]
async fn test_non_aggregate_scheduled_sql_honors_eval_offset_phase() {
    // A non-aggregate SQL flow with `EVAL INTERVAL` runs as an explicit
    // full-query flow on the batching scheduler. The typed schedule must reach
    // the task config unchanged and the offset must not be silently ignored:
    // due scheduled times follow the `anchor + k * interval` phase.
    let query = "SELECT number, ts FROM numbers_with_ts";
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), query, true)
        .await
        .unwrap();
    let (_tx, rx) = tokio::sync::oneshot::channel();

    let schedule = EvalSchedule::from_config(
        Some(3600),
        Some(&FlowScheduleConfig {
            anchor_secs: 120, // `EVAL OFFSET '2 minutes'`
            start_secs: 3720, // 120 + 1 * 3600
            missed_tick_policy: FlowMissedTickPolicy::BoundedCatchUp,
            catchup_max_runs: 3,
            catchup_max_lag_secs: 3600,
        }),
    )
    .unwrap()
    .unwrap();

    let task = BatchingTask::try_new(TaskArgs {
        flow_id: 1,
        query,
        plan,
        time_window_expr: None,
        expire_after: None,
        sink_table_name: [
            "greptime".to_string(),
            "public".to_string(),
            "scheduled_non_aggr_sink".to_string(),
        ],
        source_table_names: vec![[
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ]],
        query_ctx: ctx,
        catalog_manager: query_engine.engine_state().catalog_manager().clone(),
        shutdown_rx: rx,
        batch_opts: Arc::new(BatchingModeOptions::default()),
        flow_eval_interval: Some(Duration::from_secs(3600)),
        eval_schedule: Some(schedule),
        max_memory_bytes: None,
    })
    .unwrap();

    let stored = task.config.eval_schedule.as_ref().unwrap();
    assert_eq!(stored.anchor_secs, 120);
    assert_eq!(stored.start_secs, 3720);
    assert_eq!(stored.interval_secs, 3600);

    // Due-time selection proves the offset is honored: the first due time is
    // on the `:02` phase (120 + k * 3600), never 0 or 3600.
    let due = select_due_scheduled_times(stored, 0, 3720).unwrap();
    assert_eq!(due.scheduled_times_secs, vec![3720]);
    for t in &due.scheduled_times_secs {
        assert_eq!((t - 120) % 3600, 0);
    }
    let due = select_due_scheduled_times(stored, 3720, 7320).unwrap();
    assert_eq!(due.scheduled_times_secs, vec![7320]);
    for t in &due.scheduled_times_secs {
        assert_eq!((t - 120) % 3600, 0);
    }
}

#[tokio::test]
async fn test_dirty_time_windows_uses_batch_opts() {
    let task = new_test_task_engine_and_plan_with_query_and_opts(
        "SELECT number, ts FROM numbers_with_ts",
        "numbers_with_ts",
        Arc::new(BatchingModeOptions {
            experimental_max_filter_num_per_query: 7,
            experimental_time_window_merge_threshold: 11,
            ..Default::default()
        }),
    )
    .await
    .task;

    let state = task.state.read().unwrap();
    assert_eq!(7, state.dirty_time_windows.max_filter_num_per_query());
    assert_eq!(11, state.dirty_time_windows.time_window_merge_threshold());
}

#[tokio::test]
async fn test_execute_once_serialized_waits_for_execution_lock() {
    let TestTaskParts {
        task, query_engine, ..
    } = new_test_task_engine_and_plan_with_query(
        "SELECT number, ts FROM numbers_with_ts",
        "missing_sink",
    )
    .await;
    let (frontend_client, _handler) =
        FrontendClient::from_empty_grpc_handler(QueryOptions::default());
    let frontend_client = Arc::new(frontend_client);

    let guard = task.execution_lock.clone().lock_owned().await;
    let task_to_run = task.clone();
    let query_engine_to_run = query_engine.clone();
    let frontend_client_to_run = frontend_client.clone();
    let exec = tokio::spawn(async move {
        task_to_run
            .execute_once_serialized(&query_engine_to_run, &frontend_client_to_run, None)
            .await
    });

    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !exec.is_finished(),
        "execute_once_serialized should wait for execution_lock"
    );

    drop(guard);
    tokio::time::timeout(Duration::from_secs(1), exec)
        .await
        .expect("execute_once_serialized should finish once execution_lock is released")
        .expect("execute_once_serialized task should not panic")
        .expect_err("missing sink should fail after acquiring execution_lock");
}

async fn new_time_window_test_task_with_query(query: &str) -> TestTaskParts {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let plan_query = "SELECT number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window, number";
    let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), plan_query, true)
        .await
        .unwrap();
    let (column_name, time_window_expr, _, df_schema) = find_time_window_expr(
        &plan,
        query_engine.engine_state().catalog_manager().clone(),
        ctx.clone(),
    )
    .await
    .unwrap();
    let time_window_expr = time_window_expr.map(|expr| {
        TimeWindowExpr::from_expr(
            &expr,
            &column_name,
            &df_schema,
            &query_engine.engine_state().session_state(),
        )
        .unwrap()
    });
    let (_tx, rx) = tokio::sync::oneshot::channel();

    let task = BatchingTask::try_new(TaskArgs {
        flow_id: 1,
        query,
        plan: plan.clone(),
        time_window_expr,
        expire_after: None,
        sink_table_name: [
            "greptime".to_string(),
            "public".to_string(),
            "missing_sink".to_string(),
        ],
        source_table_names: vec![[
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ]],
        query_ctx: ctx,
        catalog_manager: query_engine.engine_state().catalog_manager().clone(),
        shutdown_rx: rx,
        batch_opts: incremental_batch_opts(),
        flow_eval_interval: None,
        eval_schedule: None,
        max_memory_bytes: None,
    })
    .unwrap();

    TestTaskParts {
        task,
        query_engine,
        plan,
    }
}

fn register_number_only_sink(query_engine: &QueryEngineRef, table_name: &str) {
    let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
        "number",
        CDT::uint32_datatype(),
        false,
    )]));
    let columns: Vec<VectorRef> = vec![Arc::new(UInt32Vector::from_slice([1_u32]))];
    let recordbatch = RecordBatch::new(schema, columns).unwrap();
    let table = MemTable::table(table_name, recordbatch);
    let request = RegisterTableRequest {
        catalog: DEFAULT_CATALOG_NAME.to_string(),
        schema: DEFAULT_SCHEMA_NAME.to_string(),
        table_name: table_name.to_string(),
        table_id: 9001,
        table,
    };
    let catalog_manager = query_engine.engine_state().catalog_manager();
    let memory_catalog = catalog_manager
        .as_any()
        .downcast_ref::<MemoryCatalogManager>()
        .unwrap();
    memory_catalog.register_table_sync(request).unwrap();
}

fn register_auto_created_aggregate_sink(query_engine: &QueryEngineRef, table_name: &str) {
    let schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", CDT::uint32_datatype(), true),
        ColumnSchema::new("ts", CDT::timestamp_millisecond_datatype(), false).with_time_index(true),
        ColumnSchema::new("update_at", CDT::timestamp_millisecond_datatype(), true),
    ]));
    let columns: Vec<VectorRef> = vec![
        Arc::new(UInt32Vector::from_slice([1_u32])),
        Arc::new(TimestampMillisecondVector::from_slice([0_i64])),
        Arc::new(TimestampMillisecondVector::from_slice([0_i64])),
    ];
    let recordbatch = RecordBatch::new(schema, columns).unwrap();
    let table = MemTable::table(table_name, recordbatch);
    let request = RegisterTableRequest {
        catalog: DEFAULT_CATALOG_NAME.to_string(),
        schema: DEFAULT_SCHEMA_NAME.to_string(),
        table_name: table_name.to_string(),
        table_id: 9002,
        table,
    };
    let catalog_manager = query_engine.engine_state().catalog_manager();
    let memory_catalog = catalog_manager
        .as_any()
        .downcast_ref::<MemoryCatalogManager>()
        .unwrap();
    memory_catalog.register_table_sync(request).unwrap();
}

async fn configure_source_ttl(query_engine: &QueryEngineRef, ttl: Option<TimeToLive>) {
    let catalog_manager = query_engine.engine_state().catalog_manager();
    let source = catalog_manager
        .table(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            "numbers_with_ts",
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let mut info = (*source.table_info()).clone();
    info.meta.options.ttl = ttl;
    let source = Arc::new(Table::new(
        Arc::new(info),
        FilterPushDownType::Unsupported,
        source.data_source(),
    ));
    let memory_catalog = catalog_manager
        .as_any()
        .downcast_ref::<MemoryCatalogManager>()
        .unwrap();
    memory_catalog
        .deregister_table_sync(DeregisterTableRequest {
            catalog: DEFAULT_CATALOG_NAME.to_string(),
            schema: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: "numbers_with_ts".to_string(),
        })
        .unwrap();
    memory_catalog
        .register_table_sync(RegisterTableRequest {
            catalog: DEFAULT_CATALOG_NAME.to_string(),
            schema: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: "numbers_with_ts".to_string(),
            table_id: source.table_info().table_id(),
            table: source,
        })
        .unwrap();
}

async fn configure_source_capability(
    query_engine: &QueryEngineRef,
    engine: &str,
    preserve_row_sequence: bool,
) {
    let catalog_manager = query_engine.engine_state().catalog_manager();
    let source = catalog_manager
        .table(
            DEFAULT_CATALOG_NAME,
            DEFAULT_SCHEMA_NAME,
            "numbers_with_ts",
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let mut info = (*source.table_info()).clone();
    info.meta.engine = engine.to_string();
    if preserve_row_sequence {
        info.meta
            .options
            .extra_options
            .insert("preserve_row_sequence".to_string(), "true".to_string());
    } else {
        info.meta
            .options
            .extra_options
            .remove("preserve_row_sequence");
    }
    let source = Arc::new(Table::new(
        Arc::new(info),
        FilterPushDownType::Unsupported,
        source.data_source(),
    ));
    let memory_catalog = catalog_manager
        .as_any()
        .downcast_ref::<MemoryCatalogManager>()
        .unwrap();
    memory_catalog
        .deregister_table_sync(DeregisterTableRequest {
            catalog: DEFAULT_CATALOG_NAME.to_string(),
            schema: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: "numbers_with_ts".to_string(),
        })
        .unwrap();
    memory_catalog
        .register_table_sync(RegisterTableRequest {
            catalog: DEFAULT_CATALOG_NAME.to_string(),
            schema: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: "numbers_with_ts".to_string(),
            table_id: source.table_info().table_id(),
            table: source,
        })
        .unwrap();
}

#[tokio::test]
async fn test_validate_recovery_retention_explicit_source_ttls() {
    struct Case {
        name: &'static str,
        ttl: Option<TimeToLive>,
        expire_after: Option<i64>,
        retention_age: Option<Duration>,
        window_age: Option<Duration>,
        should_pass: bool,
    }

    let cases = [
        Case {
            name: "finite TTL exceeding expire_after is admissible",
            ttl: Some(TimeToLive::Duration(Duration::from_secs(2 * 60 * 60))),
            expire_after: Some(60 * 60),
            retention_age: Some(Duration::from_secs(10 * 60)),
            window_age: None,
            should_pass: true,
        },
        Case {
            name: "TTL equal to expire_after is rejected",
            ttl: Some(TimeToLive::Duration(Duration::from_secs(60 * 60))),
            expire_after: Some(60 * 60),
            retention_age: Some(Duration::from_secs(10 * 60)),
            window_age: None,
            should_pass: false,
        },
        Case {
            name: "TTL shorter than expire_after is rejected",
            ttl: Some(TimeToLive::Duration(Duration::from_secs(59 * 60))),
            expire_after: Some(60 * 60),
            retention_age: Some(Duration::from_secs(10 * 60)),
            window_age: None,
            should_pass: false,
        },
        Case {
            name: "aligned window older than TTL is rejected",
            ttl: Some(TimeToLive::Duration(Duration::from_secs(2 * 60 * 60))),
            expire_after: Some(60 * 60),
            retention_age: Some(Duration::from_secs(10 * 60)),
            window_age: Some(Duration::from_secs(3 * 60 * 60)),
            should_pass: false,
        },
        Case {
            name: "old retention cutoff is rejected even without windows",
            ttl: Some(TimeToLive::Duration(Duration::from_secs(2 * 60 * 60))),
            expire_after: Some(60 * 60),
            retention_age: Some(Duration::from_secs(3 * 60 * 60)),
            window_age: None,
            should_pass: false,
        },
        Case {
            name: "explicit forever is admissible",
            ttl: Some(TimeToLive::Forever),
            expire_after: None,
            retention_age: None,
            window_age: None,
            should_pass: true,
        },
        Case {
            name: "instant TTL is rejected",
            ttl: Some(TimeToLive::Instant),
            expire_after: Some(60 * 60),
            retention_age: Some(Duration::from_secs(10 * 60)),
            window_age: None,
            should_pass: false,
        },
    ];

    for case in cases {
        let TestTaskParts {
            mut task,
            query_engine,
            ..
        } = new_test_task_engine_and_plan_with_query(
            "SELECT number, ts FROM numbers_with_ts",
            "sink",
        )
        .await;
        Arc::get_mut(&mut task.config).unwrap().expire_after = case.expire_after;
        configure_source_ttl(&query_engine, case.ttl).await;

        let now = Timestamp::current_millis();
        let retention_lower = case.retention_age.map(|age| now.sub_duration(age).unwrap());
        let windows = case
            .window_age
            .map(|age| {
                let start = now.sub_duration(age).unwrap();
                vec![(start, now)]
            })
            .unwrap_or_default();
        assert_eq!(
            task.validate_recovery_retention(retention_lower, &windows)
                .await
                .is_ok(),
            case.should_pass,
            "{}",
            case.name
        );
    }
}

#[tokio::test]
async fn test_validate_recovery_retention_rejects_unknown_inherited_ttl() {
    let TestTaskParts {
        mut task,
        query_engine,
        ..
    } = new_test_task_engine_and_plan_with_query("SELECT number, ts FROM numbers_with_ts", "sink")
        .await;
    Arc::get_mut(&mut task.config).unwrap().expire_after = Some(60 * 60);
    configure_source_ttl(&query_engine, None).await;

    assert!(
        task.validate_recovery_retention(Some(Timestamp::current_millis()), &[],)
            .await
            .is_err()
    );
}

fn dirty_marker() -> DirtyTimeWindows {
    let mut dirty = DirtyTimeWindows::default();
    dirty.set_dirty();
    dirty
}

fn flow_error_with_status(status_code: StatusCode) -> Error {
    Err::<(), _>(BoxedError::new(MockError::new(status_code)))
        .context(crate::error::ExternalSnafu)
        .unwrap_err()
}

fn dirty_range(start: i64, end: i64) -> DirtyTimeWindows {
    let mut dirty = DirtyTimeWindows::default();
    dirty.add_window(
        Timestamp::new_second(start),
        Some(Timestamp::new_second(end)),
    );
    dirty
}

fn expire_after_for_retention_filter_test() -> i64 {
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Time went backwards")
        .as_secs();
    (now_secs - 10) as i64
}

fn aggregate_time_window_sink_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        ColumnSchema::new("number", CDT::uint32_datatype(), false),
        ColumnSchema::new("time_window", CDT::timestamp_millisecond_datatype(), false)
            .with_time_index(true),
    ]))
}

async fn assert_unscoped_failure_restore(
    consumed_dirty_windows: DirtyTimeWindows,
    current_dirty_windows: DirtyTimeWindows,
    expected_len: usize,
    expected_window_size_secs: u64,
) {
    let (task, plan) = new_test_task_and_plan_with_missing_sink().await;
    {
        let mut state = task.state.write().unwrap();
        state.dirty_time_windows.clean();
        state
            .dirty_time_windows
            .add_dirty_windows(&current_dirty_windows);
    }
    let unscoped_query = PlanInfo {
        plan,
        dirty_restore: DirtyRestore::Unscoped(consumed_dirty_windows),
        coverage: QueryCoverage::UnfilteredFull,
    };

    task.handle_executed_query_failure(Some(&unscoped_query));

    let state = task.state.read().unwrap();
    assert_eq!(state.dirty_time_windows.len(), expected_len);
    assert_eq!(
        state.dirty_time_windows.window_size(),
        std::time::Duration::from_secs(expected_window_size_secs)
    );
}

// --- scheduled-time QueryContext restore regression tests ---

/// Register a sink table whose schema matches the output of a `date_bin`
/// time-window-expression query (columns: `number` uint32, `time_window` timestamp).
fn register_twe_sink(query_engine: &QueryEngineRef, table_name: &str, table_id: u32) {
    let schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", CDT::uint32_datatype(), false),
        ColumnSchema::new("time_window", CDT::timestamp_millisecond_datatype(), false)
            .with_time_index(true),
    ]));
    let columns: Vec<VectorRef> = vec![
        Arc::new(UInt32Vector::from_slice([1_u32])),
        Arc::new(TimestampMillisecondVector::from_slice([0_i64])),
    ];
    let recordbatch = RecordBatch::new(schema, columns).unwrap();
    let table = MemTable::table(table_name, recordbatch);
    let request = RegisterTableRequest {
        catalog: DEFAULT_CATALOG_NAME.to_string(),
        schema: DEFAULT_SCHEMA_NAME.to_string(),
        table_name: table_name.to_string(),
        table_id,
        table,
    };
    let catalog_manager = query_engine.engine_state().catalog_manager();
    let memory_catalog = catalog_manager
        .as_any()
        .downcast_ref::<MemoryCatalogManager>()
        .unwrap();
    memory_catalog.register_table_sync(request).unwrap();
}

fn register_scheduled_now_sink(query_engine: &QueryEngineRef, table_name: &str, table_id: u32) {
    let schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("ts", CDT::timestamp_nanosecond_datatype(), false).with_time_index(true),
        ColumnSchema::new("number", CDT::uint32_datatype(), false),
    ]));
    let columns: Vec<VectorRef> = vec![
        Arc::new(TimestampNanosecondVector::from_slice([0_i64])),
        Arc::new(UInt32Vector::from_slice([1_u32])),
    ];
    let recordbatch = RecordBatch::new(schema, columns).unwrap();
    let table = MemTable::table(table_name, recordbatch);
    let request = RegisterTableRequest {
        catalog: DEFAULT_CATALOG_NAME.to_string(),
        schema: DEFAULT_SCHEMA_NAME.to_string(),
        table_name: table_name.to_string(),
        table_id,
        table,
    };
    let catalog_manager = query_engine.engine_state().catalog_manager();
    let memory_catalog = catalog_manager
        .as_any()
        .downcast_ref::<MemoryCatalogManager>()
        .unwrap();
    memory_catalog.register_table_sync(request).unwrap();
}

struct ExactDeltaFailureHandler {
    invoked: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError
    for ExactDeltaFailureHandler
{
    async fn do_query(
        &self,
        _query: api::v1::greptime_request::Request,
        ctx: QueryContextRef,
    ) -> std::result::Result<Output, BoxedError> {
        self.invoked.store(true, Ordering::SeqCst);
        assert_eq!(ctx.extension(FLOW_INCREMENTAL_MODE), Some("sequence_range"));
        assert_eq!(
            ctx.extension(FLOW_INCREMENTAL_AFTER_SEQS),
            Some("{\"1\":10}")
        );
        Err(BoxedError::new(MockError::new(StatusCode::RequestOutdated)))
    }
}

struct RecoveryCaptureHandler {
    output: std::sync::Mutex<Option<Output>>,
    lower: String,
    expire_after: Option<i64>,
    expiry_lower: std::sync::Mutex<Option<Timestamp>>,
}

struct RecoveryMetricsStream {
    schema: Arc<Schema>,
    batches: Vec<RecordBatch>,
    metrics: Option<RecordBatchMetrics>,
    fail: bool,
}

impl futures::Stream for RecoveryMetricsStream {
    type Item = common_recordbatch::error::Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.fail {
            self.fail = false;
            return Poll::Ready(Some(Err(common_recordbatch::error::Error::External {
                source: BoxedError::new(MockError::new(StatusCode::Unexpected)),
                location: snafu::Location::new(file!(), line!(), column!()),
            })));
        }
        Poll::Ready(self.batches.pop().map(Ok))
    }
}

impl common_recordbatch::RecordBatchStream for RecoveryMetricsStream {
    fn name(&self) -> &str {
        "RecoveryMetricsStream"
    }

    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }

    fn output_ordering(&self) -> Option<&[common_recordbatch::OrderOption]> {
        None
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        self.batches
            .is_empty()
            .then(|| self.metrics.clone())
            .flatten()
    }
}

fn field_selection(expr: &substrait::substrait_proto_df::proto::Expression) -> Option<i32> {
    use substrait::substrait_proto_df::proto::expression::RexType;
    use substrait::substrait_proto_df::proto::expression::field_reference::ReferenceType;
    use substrait::substrait_proto_df::proto::expression::reference_segment::ReferenceType as Segment;

    let RexType::Selection(field) = expr.rex_type.as_ref()? else {
        return None;
    };
    let ReferenceType::DirectReference(reference) = field.reference_type.as_ref()? else {
        return None;
    };
    let Segment::StructField(field) = reference.reference_type.as_ref()? else {
        return None;
    };
    Some(field.field)
}

fn timestamp_literal(expr: &substrait::substrait_proto_df::proto::Expression) -> Option<Timestamp> {
    use substrait::substrait_proto_df::proto::expression::RexType;
    use substrait::substrait_proto_df::proto::expression::literal::LiteralType;

    let RexType::Literal(literal) = expr.rex_type.as_ref()? else {
        return None;
    };
    let LiteralType::PrecisionTimestamp(timestamp) = literal.literal_type.as_ref()? else {
        return None;
    };
    match timestamp.precision {
        0 => Some(Timestamp::new_second(timestamp.value)),
        3 => Some(Timestamp::new_millisecond(timestamp.value)),
        6 => Some(Timestamp::new_microsecond(timestamp.value)),
        9 => Some(Timestamp::new_nanosecond(timestamp.value)),
        _ => None,
    }
}

fn assert_recovery_timestamp_plan(plan: &Plan, expire_after: Option<i64>) -> Option<Timestamp> {
    use substrait::substrait_proto_df::proto::plan_rel::RelType as PlanRelType;
    use substrait::substrait_proto_df::proto::rel::RelType;

    let function_names = plan
        .extensions
        .iter()
        .filter_map(|extension| match extension.mapping_type.as_ref()? {
            substrait::substrait_proto_df::proto::extensions::simple_extension_declaration::MappingType::ExtensionFunction(function) => {
                Some((function.function_anchor, function.name.as_str()))
            }
            _ => None,
        })
        .collect::<HashMap<_, _>>();
    let [root] = plan.relations.as_slice() else {
        panic!("recovery capture must encode exactly one relation");
    };
    let Some(PlanRelType::Root(root)) = root.rel_type.as_ref() else {
        panic!("recovery capture must encode a root relation");
    };
    assert_eq!(root.names, ["ts"]);
    let Some(RelType::Project(project)) = root.input.as_ref().and_then(|rel| rel.rel_type.as_ref())
    else {
        panic!("recovery capture must project the raw timestamp");
    };
    assert_eq!(project.expressions.len(), 1);
    assert_eq!(field_selection(&project.expressions[0]), Some(1));

    fn visit(
        rel: &substrait::substrait_proto_df::proto::Rel,
        function_names: &HashMap<u32, &str>,
        scans: &mut Vec<Vec<String>>,
        has_number_filter: &mut bool,
        expiry_lower: &mut Option<Timestamp>,
    ) {
        use substrait::substrait_proto_df::proto::expression::RexType;
        use substrait::substrait_proto_df::proto::expression::literal::LiteralType;
        use substrait::substrait_proto_df::proto::function_argument::ArgType;
        use substrait::substrait_proto_df::proto::read_rel::ReadType;
        use substrait::substrait_proto_df::proto::rel::RelType;

        match rel.rel_type.as_ref().expect("recovery relation type") {
            RelType::Aggregate(_) | RelType::Write(_) | RelType::Ddl(_) | RelType::Update(_) => {
                panic!("recovery capture must not aggregate or write")
            }
            RelType::Read(read) => match read.read_type.as_ref() {
                Some(ReadType::NamedTable(table)) => scans.push(table.names.clone()),
                _ => panic!("recovery capture must read a named source table"),
            },
            RelType::Filter(filter) => {
                let condition = filter
                    .condition
                    .as_ref()
                    .expect("recovery filter condition");
                let RexType::ScalarFunction(function) = condition
                    .rex_type
                    .as_ref()
                    .expect("recovery filter expression")
                else {
                    panic!("recovery filter must be a scalar function");
                };
                let args = function
                    .arguments
                    .iter()
                    .map(|arg| match arg.arg_type.as_ref() {
                        Some(ArgType::Value(expr)) => expr,
                        _ => panic!("recovery filter must use value arguments"),
                    })
                    .collect::<Vec<_>>();
                match function_names.get(&function.function_reference) {
                    Some(&"equal")
                        if args.len() == 2
                            && field_selection(args[0]) == Some(0)
                            && matches!(
                                args[1].rex_type.as_ref(),
                                Some(RexType::Literal(literal))
                                    if matches!(literal.literal_type, Some(LiteralType::I64(42)))
                            ) =>
                    {
                        *has_number_filter = true
                    }
                    Some(&"gte") if args.len() == 2 && field_selection(args[0]) == Some(1) => {
                        *expiry_lower = timestamp_literal(args[1]);
                    }
                    _ => panic!("unexpected recovery filter"),
                }
                visit(
                    filter.input.as_ref().expect("recovery filter input"),
                    function_names,
                    scans,
                    has_number_filter,
                    expiry_lower,
                );
            }
            RelType::Project(project) => visit(
                project.input.as_ref().expect("recovery project input"),
                function_names,
                scans,
                has_number_filter,
                expiry_lower,
            ),
            _ => panic!("unexpected recovery relation"),
        }
    }

    let mut scans = Vec::new();
    let mut has_number_filter = false;
    let mut expiry_lower = None;
    visit(
        project.input.as_ref().expect("recovery projection input"),
        &function_names,
        &mut scans,
        &mut has_number_filter,
        &mut expiry_lower,
    );
    assert_eq!(
        scans,
        vec![vec![
            DEFAULT_CATALOG_NAME.to_string(),
            DEFAULT_SCHEMA_NAME.to_string(),
            "numbers_with_ts".to_string(),
        ]]
    );
    assert!(has_number_filter, "recovery capture lost WHERE number = 42");
    assert_eq!(expiry_lower.is_some(), expire_after.is_some());
    expiry_lower
}

#[async_trait::async_trait]
impl crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError
    for RecoveryCaptureHandler
{
    async fn do_query(
        &self,
        query: api::v1::greptime_request::Request,
        ctx: QueryContextRef,
    ) -> std::result::Result<Output, BoxedError> {
        assert_eq!(ctx.extension(FLOW_INCREMENTAL_MODE), Some("sequence_range"));
        assert_eq!(
            ctx.extension(FLOW_INCREMENTAL_AFTER_SEQS),
            Some(self.lower.as_str())
        );
        assert_eq!(
            ctx.extension(query::options::FLOW_RETURN_REGION_SEQ),
            Some("true")
        );
        let api::v1::greptime_request::Request::Query(request) = query else {
            panic!("recovery capture must issue a query request");
        };
        let Some(api::v1::query_request::Query::LogicalPlan(plan)) = request.query else {
            panic!("recovery capture must issue a logical plan read");
        };
        let plan = Plan::decode(plan.as_slice()).unwrap();
        *self.expiry_lower.lock().unwrap() =
            assert_recovery_timestamp_plan(&plan, self.expire_after);
        Ok(self.output.lock().unwrap().take().unwrap())
    }
}

/// Asserts that recovery window capture carries the fixed sequence-range
/// extensions plus exactly the per-flow memory budget extensions it expects:
/// `flow.max_memory_bytes` and `flow.flow_id` when the flow declares
/// `max_memory`, and neither of them otherwise.
struct RecoveryBudgetCaptureHandler {
    lower: String,
    max_memory_bytes: Option<u64>,
    flow_id: crate::FlowId,
}

#[async_trait::async_trait]
impl crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError
    for RecoveryBudgetCaptureHandler
{
    async fn do_query(
        &self,
        query: api::v1::greptime_request::Request,
        ctx: QueryContextRef,
    ) -> std::result::Result<Output, BoxedError> {
        // The three fixed extensions are unchanged.
        assert_eq!(ctx.extension(FLOW_INCREMENTAL_MODE), Some("sequence_range"));
        assert_eq!(
            ctx.extension(FLOW_INCREMENTAL_AFTER_SEQS),
            Some(self.lower.as_str())
        );
        assert_eq!(
            ctx.extension(query::options::FLOW_RETURN_REGION_SEQ),
            Some("true")
        );

        match self.max_memory_bytes {
            Some(max_memory_bytes) => {
                let expected_max_memory = max_memory_bytes.to_string();
                let expected_flow_id = self.flow_id.to_string();
                assert_eq!(
                    ctx.extension(FLOW_MAX_MEMORY_BYTES),
                    Some(expected_max_memory.as_str())
                );
                assert_eq!(ctx.extension(FLOW_ID), Some(expected_flow_id.as_str()));
            }
            None => {
                assert_eq!(ctx.extension(FLOW_MAX_MEMORY_BYTES), None);
                assert_eq!(ctx.extension(FLOW_ID), None);
            }
        }

        let api::v1::greptime_request::Request::Query(request) = query else {
            panic!("recovery capture must issue a query request");
        };
        let Some(api::v1::query_request::Query::LogicalPlan(_plan)) = request.query else {
            panic!("recovery capture must issue a logical plan read");
        };
        // Terminal proof that the requested bounds are already complete.
        Ok(recovery_stream_output(
            vec![],
            Some(vec![(1, Some(10))]),
            false,
        ))
    }
}

fn recovery_timestamp_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        ColumnSchema::new("ts", CDT::timestamp_millisecond_datatype(), true).with_time_index(true),
    ]))
}

fn recovery_stream_output(
    batches: Vec<RecordBatch>,
    watermarks: Option<Vec<(u64, Option<u64>)>>,
    fail: bool,
) -> Output {
    Output::new_with_stream(Box::pin(RecoveryMetricsStream {
        schema: recovery_timestamp_schema(),
        batches,
        metrics: watermarks.map(|watermarks| RecordBatchMetrics {
            piece_watermarks: watermarks
                .into_iter()
                .filter_map(|(region_id, watermark)| {
                    Some(PieceWatermark {
                        scanned_region: region_id,
                        creator: region_id,
                        partition_expr: None,
                        seq_h: watermark?,
                    })
                })
                .collect(),
            ..Default::default()
        }),
        fail,
    }))
}

fn recovery_timestamp_batch(values: Vec<Option<i64>>) -> RecordBatch {
    RecordBatch::new(
        recovery_timestamp_schema(),
        vec![Arc::new(TimestampMillisecondVector::from(values)) as VectorRef],
    )
    .unwrap()
}

fn seed_recovery_state(
    task: &BatchingTask,
    lower: &BTreeMap<u64, u64>,
) -> (BTreeMap<u64, u64>, String) {
    let mut state = task.state.write().unwrap();
    state.advance_checkpoints(lower.iter().map(|(region, seq)| (*region, *seq)).collect());
    state.dirty_time_windows.add_window(
        Timestamp::new_millisecond(20_000),
        Some(Timestamp::new_millisecond(25_000)),
    );
    (
        state.checkpoints().clone(),
        format!("{:?}", state.dirty_time_windows),
    )
}

fn assert_recovery_state_unchanged(
    task: &BatchingTask,
    checkpoints: &BTreeMap<u64, u64>,
    dirty: &str,
) {
    let state = task.state.read().unwrap();
    assert_eq!(state.checkpoints(), checkpoints);
    assert_eq!(format!("{:?}", state.dirty_time_windows), dirty);
}

struct CaptureScheduledNowHandler {
    expected_extension: String,
    captured_sql: Arc<std::sync::Mutex<Option<String>>>,
    query_engine: QueryEngineRef,
}

#[async_trait::async_trait]
impl crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError
    for CaptureScheduledNowHandler
{
    async fn do_query(
        &self,
        query: api::v1::greptime_request::Request,
        ctx: QueryContextRef,
    ) -> std::result::Result<Output, BoxedError> {
        assert_eq!(
            ctx.extension(FLOW_SCHEDULED_TIME_MILLIS),
            Some(self.expected_extension.as_str())
        );

        let api::v1::greptime_request::Request::Query(api::v1::QueryRequest {
            query: Some(api::v1::query_request::Query::Sql(sql)),
            ..
        }) = query
        else {
            panic!("expected scheduled SQL flow to send a SQL query, got {query:?}");
        };

        let planned = sql_to_df_plan(ctx, self.query_engine.clone(), &sql, true)
            .await
            .unwrap();
        assert_sql_uses_scheduled_time(&planned.to_string());

        *self.captured_sql.lock().unwrap() = Some(sql);
        Ok(Output::new_with_affected_rows(1))
    }
}

fn assert_sql_uses_scheduled_time(sql: &str) {
    let lower = sql.to_ascii_lowercase();
    assert!(!lower.contains("now()"), "SQL still contains now(): {sql}");
    assert!(
        sql.contains("2023-11-14") || sql.contains("1700000000"),
        "SQL does not contain the scheduled date or epoch value: {sql}"
    );
    assert!(
        sql.contains("22:13:20") || sql.contains("1700000000"),
        "SQL does not contain the scheduled time or epoch value: {sql}"
    );
}

/// After a scheduled-time attempt fails (missing sink), the
/// `FLOW_SCHEDULED_TIME_MILLIS` extension must not leak into
/// `TaskState.query_ctx` or `frontend_extensions()`.
#[tokio::test]
async fn test_scheduled_time_ctx_restored_on_error() {
    let TestTaskParts {
        task, query_engine, ..
    } = new_test_task_engine_and_plan_with_query(
        "SELECT number, ts FROM numbers_with_ts",
        "missing_sink",
    )
    .await;
    let (frontend_client, _handler) =
        FrontendClient::from_empty_grpc_handler(QueryOptions::default());
    let frontend_client = Arc::new(frontend_client);

    // Before: no scheduled time extension
    assert_eq!(
        task.state
            .read()
            .unwrap()
            .query_ctx
            .extension(FLOW_SCHEDULED_TIME_MILLIS),
        None
    );
    assert!(
        !task
            .frontend_extensions()
            .contains_key(FLOW_SCHEDULED_TIME_MILLIS)
    );

    let scheduled_time_secs = 1700000000i64;
    let outcome = task
        .execute_once_serialized_at_scheduled_time(
            &query_engine,
            &frontend_client,
            scheduled_time_secs,
        )
        .await;

    // Missing sink table → gen_insert_plan_unlocked should fail.
    assert!(
        outcome.result.is_err(),
        "Expected an error (missing sink), got {:?}",
        outcome.result
    );

    // After: extension must be restored to absent.
    assert_eq!(
        task.state
            .read()
            .unwrap()
            .query_ctx
            .extension(FLOW_SCHEDULED_TIME_MILLIS),
        None,
        "FLOW_SCHEDULED_TIME_MILLIS leaked into query_ctx after error"
    );
    assert!(
        !task
            .frontend_extensions()
            .contains_key(FLOW_SCHEDULED_TIME_MILLIS),
        "FLOW_SCHEDULED_TIME_MILLIS leaked into frontend_extensions after error"
    );
}

/// After a scheduled-time attempt returns `Ok(None)` (no dirty windows),
/// the `FLOW_SCHEDULED_TIME_MILLIS` extension must not leak into
/// `TaskState.query_ctx`.
#[tokio::test]
async fn test_scheduled_time_ctx_restored_on_no_dirty_windows() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let plan_query = "SELECT number, date_bin(INTERVAL '5 second', ts) AS time_window \
                      FROM numbers_with_ts GROUP BY time_window, number";
    let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), plan_query, true)
        .await
        .unwrap();
    let (column_name, time_window_expr, _, df_schema) = find_time_window_expr(
        &plan,
        query_engine.engine_state().catalog_manager().clone(),
        ctx.clone(),
    )
    .await
    .unwrap();
    let time_window_expr = time_window_expr
        .map(|expr| {
            TimeWindowExpr::from_expr(
                &expr,
                &column_name,
                &df_schema,
                &query_engine.engine_state().session_state(),
            )
        })
        .transpose()
        .unwrap();

    let sink_table_name = "twe_sink_for_ctx_restore";
    register_twe_sink(&query_engine, sink_table_name, 9101);

    let (_tx, rx) = tokio::sync::oneshot::channel();
    let task = BatchingTask::try_new(TaskArgs {
        flow_id: 1,
        query: plan_query,
        plan: plan.clone(),
        time_window_expr,
        expire_after: None,
        sink_table_name: [
            "greptime".to_string(),
            "public".to_string(),
            sink_table_name.to_string(),
        ],
        source_table_names: vec![[
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ]],
        query_ctx: ctx,
        catalog_manager: query_engine.engine_state().catalog_manager().clone(),
        shutdown_rx: rx,
        batch_opts: incremental_batch_opts(),
        flow_eval_interval: None,
        eval_schedule: None,
        max_memory_bytes: None,
    })
    .unwrap();

    let (frontend_client, _handler) =
        FrontendClient::from_empty_grpc_handler(QueryOptions::default());
    let frontend_client = Arc::new(frontend_client);

    // Before: no scheduled time extension
    assert_eq!(
        task.state
            .read()
            .unwrap()
            .query_ctx
            .extension(FLOW_SCHEDULED_TIME_MILLIS),
        None
    );

    let scheduled_time_secs = 1700000000i64;
    let outcome = task
        .execute_once_serialized_at_scheduled_time(
            &query_engine,
            &frontend_client,
            scheduled_time_secs,
        )
        .await;

    // No dirty windows → scoped repair returns None → outcome is Ok(None).
    assert!(
        matches!(outcome.result, Ok(None)),
        "Expected Ok(None) (no dirty windows), got {:?}",
        outcome.result
    );

    // After: extension must be restored to absent.
    assert_eq!(
        task.state
            .read()
            .unwrap()
            .query_ctx
            .extension(FLOW_SCHEDULED_TIME_MILLIS),
        None,
        "FLOW_SCHEDULED_TIME_MILLIS leaked into query_ctx after Ok(None)"
    );
}

/// The resolved per-flow memory budget (`max_memory` flow option) and the flow
/// identity are forwarded to the frontend as the `flow.max_memory_bytes` /
/// `flow.flow_id` extensions, and both are absent when the flow was created
/// without that option.
#[tokio::test]
async fn test_frontend_extensions_carry_max_memory_bytes() {
    let TestTaskParts { mut task, .. } = new_test_task_engine_and_plan_with_query(
        "SELECT number, ts FROM numbers_with_ts",
        "max_memory_sink",
    )
    .await;

    // No `max_memory` option: nothing memory-related is forwarded, not even the
    // flow identity.
    assert_eq!(task.config.max_memory_bytes, None);
    let extensions = task.frontend_extensions();
    assert!(
        !extensions.contains_key(FLOW_MAX_MEMORY_BYTES),
        "flow.max_memory_bytes must not be forwarded without the max_memory option"
    );
    assert!(
        !extensions.contains_key(FLOW_ID),
        "flow.flow_id must not be forwarded without the max_memory option"
    );

    // `max_memory = '512MB'` as resolved by the batching engine, which is an
    // enterprise-only step: a default build refuses the option itself (see
    // `max_memory_bytes_for_flow_options`), so the resolved budget is set
    // directly there. Forwarding it stays part of the mechanism in both builds.
    #[cfg(feature = "enterprise")]
    let max_memory_bytes = BatchingEngine::max_memory_bytes_for_flow_options(&HashMap::from([(
        FLOW_MAX_MEMORY_OPTION_KEY.to_string(),
        "512MB".to_string(),
    )]))
    .unwrap();
    #[cfg(not(feature = "enterprise"))]
    let max_memory_bytes = Some(536_870_912_u64);
    assert_eq!(max_memory_bytes, Some(536_870_912));
    Arc::get_mut(&mut task.config).unwrap().max_memory_bytes = max_memory_bytes;

    let expected_flow_id = task.config.flow_id.to_string();
    let extensions = task.frontend_extensions();
    assert_eq!(
        extensions.get(FLOW_MAX_MEMORY_BYTES).map(String::as_str),
        Some("536870912")
    );
    assert_eq!(
        extensions.get(FLOW_ID).map(String::as_str),
        Some(expected_flow_id.as_str())
    );
}

#[tokio::test]
async fn test_scheduled_time_now_is_bound_to_selected_attempt() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let query = "SELECT date_trunc('second', now()) AS ts, number FROM numbers_with_ts";
    let plan = sql_to_df_plan(ctx.clone(), query_engine.clone(), query, true)
        .await
        .unwrap();
    let sink_table_name = "scheduled_now_sink";
    register_scheduled_now_sink(&query_engine, sink_table_name, 9102);
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let task = BatchingTask::try_new(TaskArgs {
        flow_id: 1,
        query,
        plan,
        time_window_expr: None,
        expire_after: None,
        sink_table_name: [
            "greptime".to_string(),
            "public".to_string(),
            sink_table_name.to_string(),
        ],
        source_table_names: vec![[
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ]],
        query_ctx: ctx,
        catalog_manager: query_engine.engine_state().catalog_manager().clone(),
        shutdown_rx: rx,
        batch_opts: incremental_batch_opts(),
        flow_eval_interval: Some(Duration::from_secs(1)),
        eval_schedule: None,
        max_memory_bytes: None,
    })
    .unwrap();

    let scheduled_time_secs = 1_700_000_000_i64;
    let expected_extension = (scheduled_time_secs * 1000).to_string();
    let captured_sql = Arc::new(std::sync::Mutex::new(None));
    let handler: Arc<dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError> =
        Arc::new(CaptureScheduledNowHandler {
            expected_extension,
            captured_sql: captured_sql.clone(),
            query_engine: query_engine.clone(),
        });
    let frontend_client = Arc::new(FrontendClient::from_grpc_handler(
        Arc::downgrade(&handler),
        QueryOptions::default(),
    ));

    let outcome = task
        .execute_once_serialized_at_scheduled_time(
            &query_engine,
            &frontend_client,
            scheduled_time_secs,
        )
        .await;

    assert!(
        matches!(outcome.result, Ok(Some((1, _)))),
        "scheduled attempt should execute once, got {:?}",
        outcome.result
    );
    let sent_sql = captured_sql
        .lock()
        .unwrap()
        .clone()
        .expect("frontend handler should capture generated SQL");
    assert!(!sent_sql.is_empty());
}

/// The scheduled-loop logical-time arithmetic must never clamp, wrap, or
/// panic near the `i64` boundaries: unrepresentable values are explicit
/// errors, representable values are exact.
#[test]
fn test_scheduled_loop_arithmetic_near_i64_boundary() {
    assert_eq!(initial_schedule_cursor(3720, 3600).unwrap(), 120);
    assert_eq!(
        initial_schedule_cursor(i64::MAX, 3600).unwrap(),
        i64::MAX - 3600
    );
    // start == i64::MIN cannot go one interval earlier: explicit error, never
    // a saturated cursor equal to start that would silently skip the first
    // scheduled tick.
    assert!(initial_schedule_cursor(i64::MIN, 3600).is_err());
    assert_eq!(
        initial_schedule_cursor(i64::MIN + 3600, 3600).unwrap(),
        i64::MIN
    );

    assert_eq!(
        scheduled_time_millis(1_700_000_000).unwrap(),
        1_700_000_000_000
    );
    // Largest seconds value whose millisecond product still fits in i64.
    let max_secs = i64::MAX / 1000;
    assert_eq!(scheduled_time_millis(max_secs).unwrap(), max_secs * 1000);
    // One more second overflows: explicit error, never a saturated i64::MAX.
    let err = scheduled_time_millis(max_secs + 1).unwrap_err();
    assert!(err.to_string().contains("milliseconds"), "{err}");
    assert!(scheduled_time_millis(i64::MAX).is_err());

    // The widest representable gap (i64::MIN..=i64::MAX) is exactly u64::MAX;
    // subtracting in i64 would panic in debug and wrap in release, so the
    // i128 path must return the exact u64 value.
    assert_eq!(
        sleep_delta_secs(i64::MAX, i64::MIN).unwrap(),
        u64::MAX,
        "i64::MAX - i64::MIN must be exactly u64::MAX, not a wrapped value"
    );
    assert_eq!(sleep_delta_secs(7320, 3720).unwrap(), 3600);
    // A negative delta (next <= wall_now, violating the caller's guard) is an
    // explicit error instead of a wrapped huge `as u64` sleep.
    assert!(sleep_delta_secs(100, 200).is_err());
}

/// One round's terminal metrics as a frontend that states its plan sends them: the regions the
/// plan asked for a scan of, and what each region that reported delivered of its own numbering.
fn output_with_plan_regions(
    plan_regions: Vec<u64>,
    watermarks: impl IntoIterator<Item = (u64, u64)>,
) -> OutputWithMetrics {
    let result = OutputWithMetrics::from_output(Output::new_with_affected_rows(0));
    result.metrics.update(Some(RecordBatchMetrics {
        piece_watermarks: watermarks
            .into_iter()
            .map(|(region_id, seq_h)| PieceWatermark {
                scanned_region: region_id,
                creator: region_id,
                partition_expr: None,
                seq_h,
            })
            .collect(),
        scanned_regions: Some(plan_regions),
        ..Default::default()
    }));
    result.metrics.mark_ready();
    result
}

/// One round's terminal metrics over the regions `watermarks` names, as a frontend that states
/// only region-keyed reports sends them: the regions listed are the ones the round was over, and a
/// region whose watermark is `None` stated nothing — it has no entry at all, so no number stands in
/// for the delivery it never proved.
fn output_with_region_watermarks(
    watermarks: impl IntoIterator<Item = (u64, Option<u64>)>,
) -> OutputWithMetrics {
    let watermarks = watermarks.into_iter().collect::<Vec<_>>();
    let result = OutputWithMetrics::from_output(Output::new_with_affected_rows(0));
    result.metrics.update(Some(RecordBatchMetrics {
        piece_watermarks: watermarks
            .iter()
            .filter_map(|(region_id, watermark)| {
                Some(PieceWatermark {
                    scanned_region: *region_id,
                    creator: *region_id,
                    partition_expr: None,
                    seq_h: (*watermark)?,
                })
            })
            .collect(),
        scanned_regions: Some(watermarks.iter().map(|(region_id, _)| *region_id).collect()),
        ..Default::default()
    }));
    result.metrics.mark_ready();
    result
}

#[tokio::test]
async fn test_capture_recovery_windows_decodes_raw_timestamp_projection_with_where_and_expiry() {
    let TestTaskParts {
        mut task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT max(src.number) AS output_value, date_bin(INTERVAL '5 second', src.ts) AS output_window FROM numbers_with_ts AS src WHERE src.number = 42 GROUP BY output_window",
    )
    .await;
    configure_source_capability(&query_engine, "mito", true).await;
    let expire_after = 5;
    Arc::get_mut(&mut task.config)
        .expect("test task config should be uniquely owned")
        .expire_after = Some(expire_after);
    let lower = BTreeMap::from([(1, 10)]);
    let handler = Arc::new(RecoveryCaptureHandler {
        output: std::sync::Mutex::new(Some(recovery_stream_output(
            vec![],
            Some(vec![(1, Some(10))]),
            false,
        ))),
        lower: serde_json::to_string(&lower).unwrap(),
        expire_after: Some(expire_after),
        expiry_lower: std::sync::Mutex::new(None),
    });
    let frontend = FrontendClient::from_grpc_handler(
        Arc::downgrade(
            &(handler.clone()
                as Arc<dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError>),
        ),
        QueryOptions::default(),
    );
    let (before_checkpoints, before_dirty) = seed_recovery_state(&task, &lower);
    let before = Timestamp::new_second(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64,
    );

    let (high, windows) = task
        .capture_recovery_windows(&query_engine, &frontend, &lower)
        .await
        .unwrap();
    let after = Timestamp::new_second(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64,
    );

    assert_eq!(high, lower);
    assert!(windows.is_empty());
    let expiry_lower = handler.expiry_lower.lock().unwrap().unwrap();
    let time_window_expr = task.config.time_window_expr.as_ref().unwrap();
    // The helper and samples may straddle a window boundary.
    let aligned_expiry = |now: Timestamp| {
        time_window_expr
            .eval(
                now.sub_duration(Duration::from_secs(expire_after as u64))
                    .unwrap(),
            )
            .unwrap()
            .0
            .unwrap()
    };
    assert!(aligned_expiry(before) <= expiry_lower && expiry_lower <= aligned_expiry(after));
    assert_eq!(
        time_window_expr.eval(expiry_lower).unwrap().0,
        Some(expiry_lower)
    );
    assert_recovery_state_unchanged(&task, &before_checkpoints, &before_dirty);
}

#[tokio::test]
async fn test_capture_recovery_windows_since_uses_supplied_retention_lower() {
    let TestTaskParts {
        task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT max(number) AS output_value, date_bin(INTERVAL '5 second', ts) AS output_window FROM numbers_with_ts WHERE number = 42 GROUP BY output_window",
    )
    .await;
    configure_source_capability(&query_engine, "mito", true).await;
    let lower = BTreeMap::from([(1, 10)]);
    let retention_lower = Timestamp::new_second(-10);
    let handler = Arc::new(RecoveryCaptureHandler {
        output: std::sync::Mutex::new(Some(recovery_stream_output(
            vec![],
            Some(vec![(1, Some(10))]),
            false,
        ))),
        lower: serde_json::to_string(&lower).unwrap(),
        expire_after: Some(1),
        expiry_lower: std::sync::Mutex::new(None),
    });
    let frontend = FrontendClient::from_grpc_handler(
        Arc::downgrade(
            &(handler.clone()
                as Arc<dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError>),
        ),
        QueryOptions::default(),
    );

    let (high, windows) = task
        .capture_recovery_windows_since(&query_engine, &frontend, &lower, Some(retention_lower))
        .await
        .unwrap();

    assert_eq!(high, lower);
    assert!(windows.is_empty());
    assert_eq!(*handler.expiry_lower.lock().unwrap(), Some(retention_lower));
}

/// Recovery window capture is a Flow-owned query: when the flow declares
/// `max_memory` it must carry `flow.max_memory_bytes` and `flow.flow_id`, and
/// when it does not, the extension set must stay exactly as before.
#[tokio::test]
async fn test_capture_recovery_windows_carries_max_memory_budget_extensions() {
    for max_memory_bytes in [Some(536_870_912_u64), None] {
        let TestTaskParts {
            mut task,
            query_engine,
            ..
        } = new_time_window_test_task_with_query(
            "SELECT max(number) AS output_value, date_bin(INTERVAL '5 second', ts) AS output_window FROM numbers_with_ts WHERE number = 42 GROUP BY output_window",
        )
        .await;
        configure_source_capability(&query_engine, "mito", true).await;
        let flow_id = task.config.flow_id;
        Arc::get_mut(&mut task.config)
            .expect("test task config should be uniquely owned")
            .max_memory_bytes = max_memory_bytes;

        let lower = BTreeMap::from([(1, 10)]);
        let handler = Arc::new(RecoveryBudgetCaptureHandler {
            lower: serde_json::to_string(&lower).unwrap(),
            max_memory_bytes,
            flow_id,
        });
        let frontend = FrontendClient::from_grpc_handler(
            Arc::downgrade(
                &(handler.clone()
                    as Arc<
                        dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError,
                    >),
            ),
            QueryOptions::default(),
        );

        let (high, windows) = task
            .capture_recovery_windows_since(&query_engine, &frontend, &lower, None)
            .await
            .unwrap();

        assert_eq!(high, lower);
        assert!(windows.is_empty());
    }
}

#[tokio::test]
async fn test_capture_recovery_windows_terminal_proof_cases_leave_state_unchanged() {
    struct Case {
        name: &'static str,
        lower: BTreeMap<u64, u64>,
        watermarks: Option<Vec<(u64, Option<u64>)>>,
        succeeds: bool,
    }

    let cases = vec![
        Case {
            name: "empty_stream_complete_proof_h_equals_c",
            lower: BTreeMap::from([(1, 10)]),
            watermarks: Some(vec![(1, Some(10))]),
            succeeds: true,
        },
        Case {
            name: "missing_metrics",
            lower: BTreeMap::from([(1, 10)]),
            watermarks: None,
            succeeds: false,
        },
        Case {
            name: "missing_c_region",
            lower: BTreeMap::from([(1, 10), (2, 20)]),
            watermarks: Some(vec![(1, Some(10))]),
            succeeds: false,
        },
        Case {
            name: "unstated_region_watermark",
            lower: BTreeMap::from([(1, 10), (2, 20)]),
            watermarks: Some(vec![(1, Some(10)), (2, None)]),
            succeeds: false,
        },
        Case {
            name: "unexpected_region",
            lower: BTreeMap::from([(1, 10)]),
            watermarks: Some(vec![(1, Some(10)), (2, Some(20))]),
            succeeds: false,
        },
        Case {
            name: "regressing_h",
            lower: BTreeMap::from([(1, 10)]),
            watermarks: Some(vec![(1, Some(9))]),
            succeeds: false,
        },
    ];

    for case in cases {
        let TestTaskParts {
            task, query_engine, ..
        } = new_time_window_test_task_with_query(
            "SELECT max(number) AS output_value, date_bin(INTERVAL '5 second', ts) AS output_window FROM numbers_with_ts WHERE number = 42 GROUP BY output_window",
        )
        .await;
        configure_source_capability(&query_engine, "mito", true).await;
        let handler = Arc::new(RecoveryCaptureHandler {
            output: std::sync::Mutex::new(Some(recovery_stream_output(
                vec![],
                case.watermarks,
                false,
            ))),
            lower: serde_json::to_string(&case.lower).unwrap(),
            expire_after: None,
            expiry_lower: std::sync::Mutex::new(None),
        });
        let handler_dyn: Arc<
            dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError,
        > = handler.clone();
        let frontend = FrontendClient::from_grpc_handler(
            Arc::downgrade(&handler_dyn),
            QueryOptions::default(),
        );
        let (before_checkpoints, before_dirty) = seed_recovery_state(&task, &case.lower);

        let result = task
            .capture_recovery_windows(&query_engine, &frontend, &case.lower)
            .await;
        assert_eq!(result.is_ok(), case.succeeds, "{}: {result:?}", case.name);
        if case.succeeds {
            assert_eq!(
                result.unwrap(),
                (case.lower.clone(), vec![]),
                "{}",
                case.name
            );
        }
        assert_recovery_state_unchanged(&task, &before_checkpoints, &before_dirty);
    }
}

#[tokio::test]
async fn test_capture_recovery_windows_streams_sorted_unique_windows() {
    let TestTaskParts {
        task, query_engine, ..
    } = new_time_window_test_task_with_query(
        "SELECT max(number) AS output_value, date_bin(INTERVAL '5 second', ts) AS output_window FROM numbers_with_ts WHERE number = 42 GROUP BY output_window",
    )
    .await;
    configure_source_capability(&query_engine, "mito", true).await;
    let lower = BTreeMap::from([(1, 10)]);
    let handler = Arc::new(RecoveryCaptureHandler {
        output: std::sync::Mutex::new(Some(recovery_stream_output(
            vec![
                recovery_timestamp_batch(vec![Some(10_000), Some(-1), Some(1_000)]),
                recovery_timestamp_batch(vec![Some(11_000), Some(1_000), Some(-5_000)]),
            ],
            Some(vec![(1, Some(10))]),
            false,
        ))),
        lower: serde_json::to_string(&lower).unwrap(),
        expire_after: None,
        expiry_lower: std::sync::Mutex::new(None),
    });
    let handler_dyn: Arc<
        dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError,
    > = handler.clone();
    let frontend =
        FrontendClient::from_grpc_handler(Arc::downgrade(&handler_dyn), QueryOptions::default());

    let (_, windows) = task
        .capture_recovery_windows(&query_engine, &frontend, &lower)
        .await
        .unwrap();
    assert_eq!(
        windows,
        vec![
            (
                Timestamp::new_millisecond(-5_000),
                Timestamp::new_millisecond(0)
            ),
            (
                Timestamp::new_millisecond(0),
                Timestamp::new_millisecond(5_000)
            ),
            (
                Timestamp::new_millisecond(10_000),
                Timestamp::new_millisecond(15_000)
            ),
        ]
    );
}

#[tokio::test]
async fn test_capture_recovery_windows_rejects_stream_error() {
    let TestTaskParts {
        task, query_engine, ..
    } = new_time_window_test_task_with_query(
        "SELECT max(number) AS output_value, date_bin(INTERVAL '5 second', ts) AS output_window FROM numbers_with_ts WHERE number = 42 GROUP BY output_window",
    )
    .await;
    configure_source_capability(&query_engine, "mito", true).await;
    let lower = BTreeMap::from([(1, 10)]);
    let handler = Arc::new(RecoveryCaptureHandler {
        output: std::sync::Mutex::new(Some(recovery_stream_output(
            vec![],
            Some(vec![(1, Some(10))]),
            true,
        ))),
        lower: serde_json::to_string(&lower).unwrap(),
        expire_after: None,
        expiry_lower: std::sync::Mutex::new(None),
    });
    let handler_dyn: Arc<
        dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError,
    > = handler.clone();
    let frontend =
        FrontendClient::from_grpc_handler(Arc::downgrade(&handler_dyn), QueryOptions::default());

    assert!(
        task.capture_recovery_windows(&query_engine, &frontend, &lower)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn test_capture_recovery_windows_rejects_null_timestamp() {
    let TestTaskParts {
        task, query_engine, ..
    } = new_time_window_test_task_with_query(
        "SELECT max(number) AS output_value, date_bin(INTERVAL '5 second', ts) AS output_window FROM numbers_with_ts WHERE number = 42 GROUP BY output_window",
    )
    .await;
    configure_source_capability(&query_engine, "mito", true).await;
    let lower = BTreeMap::from([(1, 10)]);
    let handler = Arc::new(RecoveryCaptureHandler {
        output: std::sync::Mutex::new(Some(recovery_stream_output(
            vec![recovery_timestamp_batch(vec![None])],
            Some(vec![(1, Some(10))]),
            false,
        ))),
        lower: serde_json::to_string(&lower).unwrap(),
        expire_after: None,
        expiry_lower: std::sync::Mutex::new(None),
    });
    let handler_dyn: Arc<
        dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError,
    > = handler.clone();
    let frontend =
        FrontendClient::from_grpc_handler(Arc::downgrade(&handler_dyn), QueryOptions::default());

    assert!(
        task.capture_recovery_windows(&query_engine, &frontend, &lower)
            .await
            .is_err()
    );
}

#[test]
fn test_apply_query_result_to_state_advances_full_snapshot_to_incremental() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    let result = output_with_region_watermarks([(1_u64, Some(10_u64)), (2_u64, Some(20_u64))]);

    let decision = BatchingTask::apply_query_result_to_state(
        &mut state,
        &result,
        std::time::Duration::from_millis(1),
        &QueryCoverage::UnfilteredFull,
    );

    assert_eq!(
        decision,
        FlowCheckpointDecision::AdvancedFromFullSnapshot {
            participating_regions: 2,
            watermarks: 2,
        }
    );
    assert_eq!(state.checkpoint_mode(), CheckpointMode::Incremental);
    assert_eq!(
        state.checkpoints(),
        &BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)])
    );
}

/// The round this check exists for: the plan read regions 1 and 2, region 1 reported its own
/// delivery up to 10, and region 2 reported nothing at all because its datanode answers in the
/// pre-upgrade shape. The plan's region set is what keeps region 2 visible, so the round falls
/// back to a full snapshot instead of advancing a checkpoint past a region it never heard from.
#[test]
fn test_apply_query_result_to_state_refuses_a_planned_region_that_reported_nothing() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    let result = output_with_plan_regions(vec![1, 2], [(1_u64, 10_u64)]);

    let decision = BatchingTask::apply_query_result_to_state(
        &mut state,
        &result,
        std::time::Duration::from_millis(1),
        &QueryCoverage::UnfilteredFull,
    );

    assert_eq!(
        decision,
        FlowCheckpointDecision::FallbackToFullSnapshot {
            previous_mode: CheckpointMode::FullSnapshot,
            reason: FlowQueryFallbackReason::IncompleteRegionWatermark,
        }
    );
    assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
    assert!(state.checkpoints().is_empty());
}

/// The same round in incremental mode: the region that reported is not older than its stored
/// checkpoint, yet the region that never reported keeps the advance from happening.
#[test]
fn test_apply_query_result_to_state_refuses_a_planned_region_that_reported_nothing_incrementally() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    state.advance_checkpoints(HashMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]));
    assert_eq!(state.checkpoint_mode(), CheckpointMode::Incremental);
    let result = output_with_plan_regions(vec![1, 2], [(1_u64, 11_u64)]);

    let decision = BatchingTask::apply_query_result_to_state(
        &mut state,
        &result,
        std::time::Duration::from_millis(1),
        &QueryCoverage::IncrementalDelta,
    );

    assert_eq!(
        decision,
        FlowCheckpointDecision::FallbackToFullSnapshot {
            previous_mode: CheckpointMode::Incremental,
            reason: FlowQueryFallbackReason::IncompleteRegionWatermark,
        }
    );
    assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
    assert_eq!(
        state.checkpoints(),
        &BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]),
        "an incomplete round advances no checkpoint"
    );
}

/// Every region the plan read reported, so the round is complete and does advance.
#[test]
fn test_apply_query_result_to_state_advances_when_every_planned_region_reports() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    let result = output_with_plan_regions(vec![1, 2], [(1_u64, 10_u64), (2_u64, 20_u64)]);

    let decision = BatchingTask::apply_query_result_to_state(
        &mut state,
        &result,
        std::time::Duration::from_millis(1),
        &QueryCoverage::UnfilteredFull,
    );

    assert_eq!(
        decision,
        FlowCheckpointDecision::AdvancedFromFullSnapshot {
            participating_regions: 2,
            watermarks: 2,
        }
    );
    assert_eq!(state.checkpoint_mode(), CheckpointMode::Incremental);
    assert_eq!(
        state.checkpoints(),
        &BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)])
    );
}

#[test]
fn test_apply_query_result_to_state_stays_full_snapshot_when_incremental_disabled() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    state.disable_incremental();
    assert!(state.is_incremental_disabled());
    assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);

    let result = output_with_region_watermarks([(1_u64, Some(10_u64)), (2_u64, Some(20_u64))]);
    let decision = BatchingTask::apply_query_result_to_state(
        &mut state,
        &result,
        std::time::Duration::from_millis(1),
        &QueryCoverage::UnfilteredFull,
    );

    // Should NOT claim advancement to incremental; should fallback with correct reason.
    assert_eq!(
        decision,
        FlowCheckpointDecision::FallbackToFullSnapshot {
            previous_mode: CheckpointMode::FullSnapshot,
            reason: FlowQueryFallbackReason::IncrementalDisabled,
        }
    );
    assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
    assert!(state.is_incremental_disabled());
    // Checkpoints are still updated even if mode doesn't advance.
    assert_eq!(
        state.checkpoints(),
        &BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)])
    );
}

#[test]
fn test_apply_query_result_to_state_rejects_unproved_watermark() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    // Region 2 is one the round was over and states no watermark of its own: it delivered nothing
    // it could prove, so no checkpoint may advance past what it left unproved.
    let result = output_with_region_watermarks([(1_u64, Some(10_u64)), (2_u64, None)]);

    let decision = BatchingTask::apply_query_result_to_state(
        &mut state,
        &result,
        std::time::Duration::from_millis(1),
        &QueryCoverage::UnfilteredFull,
    );

    assert_eq!(
        decision,
        FlowCheckpointDecision::FallbackToFullSnapshot {
            previous_mode: CheckpointMode::FullSnapshot,
            reason: FlowQueryFallbackReason::IncompleteRegionWatermark,
        }
    );
    assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
    assert!(state.checkpoints().is_empty());
}

#[test]
fn test_apply_query_result_to_state_reports_missing_watermark() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    let result = OutputWithMetrics::from_output(Output::new_with_affected_rows(0));

    let decision = BatchingTask::apply_query_result_to_state(
        &mut state,
        &result,
        std::time::Duration::from_millis(1),
        &QueryCoverage::UnfilteredFull,
    );

    assert_eq!(
        decision,
        FlowCheckpointDecision::FallbackToFullSnapshot {
            previous_mode: CheckpointMode::FullSnapshot,
            reason: FlowQueryFallbackReason::MissingRegionWatermark,
        }
    );
    assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
    assert!(state.checkpoints().is_empty());
}

#[test]
fn test_apply_query_result_to_state_advances_incremental_subset() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    state.advance_checkpoints(HashMap::from([
        (1_u64, 10_u64),
        (2_u64, 20_u64),
        (3_u64, 30_u64),
    ]));
    let result = output_with_region_watermarks([(1_u64, Some(12_u64)), (3_u64, Some(35_u64))]);

    let decision = BatchingTask::apply_query_result_to_state(
        &mut state,
        &result,
        std::time::Duration::from_millis(1),
        &QueryCoverage::IncrementalDelta,
    );

    assert_eq!(
        decision,
        FlowCheckpointDecision::AdvancedIncremental {
            participating_regions: 2,
            watermarks: 2,
        }
    );
    assert_eq!(state.checkpoint_mode(), CheckpointMode::Incremental);
    assert_eq!(
        state.checkpoints(),
        &BTreeMap::from([(1_u64, 12_u64), (2_u64, 20_u64), (3_u64, 35_u64)])
    );
}

#[test]
fn test_scoped_base_repair_with_dirty_backlog_starts_fenced_repair_from_full_snapshot() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    // Set a dirty window so that ScopedBaseRepair enters fenced repair instead
    // of advancing directly; coverage type plus live dirty-window presence now
    // determines this transition.
    state
        .dirty_time_windows
        .add_window(Timestamp::new_second(10), Some(Timestamp::new_second(20)));
    let high = BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]);
    let result = output_with_region_watermarks([(1_u64, Some(10_u64)), (2_u64, Some(20_u64))]);

    let decision = BatchingTask::apply_query_result_to_state(
        &mut state,
        &result,
        std::time::Duration::from_millis(1),
        &QueryCoverage::ScopedBaseRepair,
    );

    assert_eq!(
        decision,
        FlowCheckpointDecision::ContinuedFencedRepair {
            pending_windows: 1,
            watermarks: 2,
        }
    );
    assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
    assert!(state.dirty_time_windows.is_empty());
    let repair = state.pending_fenced_repair().unwrap();
    assert_eq!(repair.high(), &high);
    assert_eq!(repair.pending_windows().len(), 1);
}

fn next_fenced_repair_filter(state: &mut TaskState, window_cnt: usize) -> FilterExprInfo {
    state
        .gen_scoped_filter_exprs(
            "ts",
            None,
            chrono::Duration::seconds(10),
            window_cnt,
            1,
            None,
        )
        .unwrap()
        .unwrap()
}

#[test]
fn test_fenced_repair_chunk_with_pending_windows_stays_full_snapshot() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    state
        .dirty_time_windows
        .add_window(Timestamp::new_second(10), Some(Timestamp::new_second(20)));
    state
        .dirty_time_windows
        .add_window(Timestamp::new_second(100), Some(Timestamp::new_second(110)));

    let high = BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]);
    state.start_fenced_repair(high.clone()).unwrap();
    let _filter = next_fenced_repair_filter(&mut state, 1);
    assert_eq!(
        state
            .pending_fenced_repair()
            .unwrap()
            .pending_windows()
            .len(),
        1
    );

    let decision = BatchingTask::apply_query_result_to_state(
        &mut state,
        &output_with_region_watermarks([(1_u64, Some(10_u64)), (2_u64, Some(20_u64))]),
        std::time::Duration::from_millis(1),
        &QueryCoverage::FencedRepairChunk { high },
    );

    assert_eq!(
        decision,
        FlowCheckpointDecision::ContinuedFencedRepair {
            pending_windows: 1,
            watermarks: 2,
        }
    );
    assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
    assert!(state.checkpoints().is_empty());
    assert_eq!(
        state
            .pending_fenced_repair()
            .unwrap()
            .pending_windows()
            .len(),
        1
    );
    assert!(state.dirty_time_windows.is_empty());
}

#[test]
fn test_continued_fenced_repair_uses_pending_snapshot_not_later_live_dirty() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    state
        .dirty_time_windows
        .add_window(Timestamp::new_second(10), Some(Timestamp::new_second(15)));
    state
        .dirty_time_windows
        .add_window(Timestamp::new_second(100), Some(Timestamp::new_second(105)));

    let high = BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]);
    state.start_fenced_repair(high.clone()).unwrap();

    // Make the two queues distinguishable: the fenced repair should keep using
    // the moved pending backlog captured above, not this later live dirty window.
    state.dirty_time_windows.add_window(
        Timestamp::new_second(1000),
        Some(Timestamp::new_second(1005)),
    );
    assert_eq!(state.dirty_time_windows.len(), 1);

    let first_filter = next_fenced_repair_filter(&mut state, 1);
    assert_eq!(
        first_filter.time_ranges,
        vec![(Timestamp::new_second(10), Timestamp::new_second(15))]
    );

    let decision = BatchingTask::apply_query_result_to_state(
        &mut state,
        &output_with_region_watermarks([(1_u64, Some(10_u64)), (2_u64, Some(20_u64))]),
        std::time::Duration::from_millis(1),
        &QueryCoverage::FencedRepairChunk { high },
    );
    assert_eq!(
        decision,
        FlowCheckpointDecision::ContinuedFencedRepair {
            pending_windows: 1,
            watermarks: 2,
        }
    );

    let second_filter = next_fenced_repair_filter(&mut state, 1);
    assert_eq!(
        second_filter.time_ranges,
        vec![(Timestamp::new_second(100), Timestamp::new_second(105))]
    );
    assert!(state.fenced_repair_pending_is_empty());
    assert_eq!(state.dirty_time_windows.len(), 1);
}

#[test]
fn test_final_fenced_repair_chunk_advances_to_high() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    state
        .dirty_time_windows
        .add_window(Timestamp::new_second(10), Some(Timestamp::new_second(20)));

    let high = BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]);
    state.start_fenced_repair(high.clone()).unwrap();
    let _filter = next_fenced_repair_filter(&mut state, 1);
    assert!(state.fenced_repair_pending_is_empty());

    let decision = BatchingTask::apply_query_result_to_state(
        &mut state,
        &output_with_region_watermarks([(1_u64, Some(10_u64)), (2_u64, Some(20_u64))]),
        std::time::Duration::from_millis(1),
        &QueryCoverage::FencedRepairChunk { high: high.clone() },
    );

    assert_eq!(
        decision,
        FlowCheckpointDecision::AdvancedFromFullSnapshot {
            participating_regions: 2,
            watermarks: 2,
        }
    );
    assert_eq!(state.checkpoint_mode(), CheckpointMode::Incremental);
    assert_eq!(state.checkpoints(), &high);
    assert!(state.pending_fenced_repair().is_none());
    assert!(state.dirty_time_windows.is_empty());
}

#[test]
fn test_fenced_repair_watermarks_require_exact_high() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    state
        .dirty_time_windows
        .add_window(Timestamp::new_second(10), Some(Timestamp::new_second(20)));

    state
        .start_fenced_repair(BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]))
        .unwrap();
    let participating_regions = BTreeSet::from([1_u64, 2_u64]);

    assert!(state.fenced_repair_watermarks_match_high(
        &participating_regions,
        &HashMap::from([(1_u64, 10_u64), (2_u64, 20_u64)])
    ));
    assert!(!state.fenced_repair_watermarks_match_high(
        &participating_regions,
        &HashMap::from([(1_u64, 11_u64), (2_u64, 20_u64)])
    ));
    assert!(!state.fenced_repair_watermarks_match_high(
        &participating_regions,
        &HashMap::from([(1_u64, 10_u64)])
    ));
}

#[test]
fn test_fenced_repair_chunk_watermark_mismatch_restores_pending_but_consumes_inflight() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    state
        .dirty_time_windows
        .add_window(Timestamp::new_second(10), Some(Timestamp::new_second(15)));
    state
        .dirty_time_windows
        .add_window(Timestamp::new_second(100), Some(Timestamp::new_second(105)));

    let high = BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]);
    state.start_fenced_repair(high.clone()).unwrap();

    let _filter = next_fenced_repair_filter(&mut state, 1);
    assert_eq!(
        state
            .pending_fenced_repair()
            .unwrap()
            .pending_windows()
            .len(),
        1
    );
    assert!(state.dirty_time_windows.is_empty());

    let decision = BatchingTask::apply_query_result_to_state(
        &mut state,
        &output_with_region_watermarks([(1_u64, Some(11_u64)), (2_u64, Some(20_u64))]),
        std::time::Duration::from_millis(1),
        &QueryCoverage::FencedRepairChunk { high },
    );

    assert_eq!(
        decision,
        FlowCheckpointDecision::FallbackToFullSnapshot {
            previous_mode: CheckpointMode::FullSnapshot,
            reason: FlowQueryFallbackReason::IncompleteRegionWatermark,
        }
    );
    assert!(state.pending_fenced_repair().is_none());
    assert_eq!(state.dirty_time_windows.len(), 1);
}

#[tokio::test]
async fn test_fenced_repair_mismatch_next_plan_is_scoped_base_repair() {
    let TestTaskParts {
        task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window, number",
    )
    .await;
    let high = BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]);
    let _filter = {
        let mut state = task.state.write().unwrap();
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(10), Some(Timestamp::new_second(15)));
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(100), Some(Timestamp::new_second(105)));
        state.start_fenced_repair(high.clone()).unwrap();
        next_fenced_repair_filter(&mut state, 1)
    };

    {
        let mut state = task.state.write().unwrap();
        let decision = BatchingTask::apply_query_result_to_state(
            &mut state,
            &output_with_region_watermarks([(1_u64, Some(11_u64)), (2_u64, Some(20_u64))]),
            std::time::Duration::from_millis(1),
            &QueryCoverage::FencedRepairChunk { high },
        );
        assert_eq!(
            decision,
            FlowCheckpointDecision::FallbackToFullSnapshot {
                previous_mode: CheckpointMode::FullSnapshot,
                reason: FlowQueryFallbackReason::IncompleteRegionWatermark,
            }
        );
        assert!(state.pending_fenced_repair().is_none());
    }

    let plan = task
        .gen_query_with_time_window(
            query_engine,
            &aggregate_time_window_sink_schema(),
            &[],
            false,
            Some(1),
        )
        .await
        .unwrap()
        .expect("mismatch should keep live dirty backlog for a fresh scoped repair");
    assert!(matches!(plan.coverage, QueryCoverage::ScopedBaseRepair));
    let DirtyRestore::Scoped(filter) = &plan.dirty_restore else {
        panic!("scoped base repair should carry scoped dirty restore info");
    };
    assert_eq!(
        filter.time_ranges,
        vec![(Timestamp::new_second(100), Timestamp::new_second(105))],
        "executed pre-H repair item should not be requeued; only remaining pending window is retried"
    );
}

#[test]
fn test_apply_query_failure_to_state_falls_back_from_incremental() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    state.advance_checkpoints(HashMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]));
    assert_eq!(state.checkpoint_mode(), CheckpointMode::Incremental);

    let decision = BatchingTask::apply_query_failure_to_state(
        &mut state,
        std::time::Duration::from_millis(1),
        &QueryCoverage::IncrementalDelta,
        FlowQueryFallbackReason::IncrementalQueryFailure,
    );

    assert_eq!(
        decision,
        Some(FlowCheckpointDecision::FallbackToFullSnapshot {
            previous_mode: CheckpointMode::Incremental,
            reason: FlowQueryFallbackReason::IncrementalQueryFailure,
        })
    );
    assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
    assert_eq!(
        state.checkpoints(),
        &BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)])
    );
}

#[test]
fn test_apply_query_failure_to_state_records_full_snapshot_failure() {
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);

    let decision = BatchingTask::apply_query_failure_to_state(
        &mut state,
        std::time::Duration::from_millis(1),
        &QueryCoverage::UnfilteredFull,
        FlowQueryFallbackReason::QueryFailure,
    );

    assert_eq!(
        decision,
        Some(FlowCheckpointDecision::FallbackToFullSnapshot {
            previous_mode: CheckpointMode::FullSnapshot,
            reason: FlowQueryFallbackReason::QueryFailure,
        })
    );
    assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
    assert!(state.checkpoints().is_empty());
}

#[test]
fn test_query_failure_reason_distinguishes_fenced_repair_stale_fence() {
    let err = flow_error_with_status(StatusCode::RequestOutdated);

    assert_eq!(
        BatchingTask::query_failure_reason(
            &err,
            &QueryCoverage::FencedRepairChunk {
                high: BTreeMap::new(),
            },
        ),
        FlowQueryFallbackReason::SnapshotFenceExpired
    );
    assert_eq!(
        BatchingTask::query_failure_reason(&err, &QueryCoverage::IncrementalDelta),
        FlowQueryFallbackReason::StaleCursor
    );

    let generic_err = flow_error_with_status(StatusCode::Unexpected);
    assert_eq!(
        BatchingTask::query_failure_reason(&generic_err, &QueryCoverage::ScopedBaseRepair),
        FlowQueryFallbackReason::QueryFailure
    );
    assert_eq!(
        BatchingTask::query_failure_reason(&generic_err, &QueryCoverage::IncrementalDelta),
        FlowQueryFallbackReason::IncrementalQueryFailure
    );
}

#[test]
fn test_fenced_repair_coverage_produces_snapshot_seq_map_for_distributed_metadata_path() {
    // Covers the metadata boundary between QueryCoverage and the
    // frontend/distributed client API: only the fenced variants carry a
    // non-empty snapshot_seqs map so the datanode can bind per-region
    // snapshot upper bounds against the frozen fence. Other coverage
    // variants must produce an empty map.
    let high = BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]);
    let coverage = QueryCoverage::FencedRepairChunk { high: high.clone() };
    assert_eq!(
        coverage.snapshot_seqs(),
        HashMap::from([(1_u64, 10_u64), (2_u64, 20_u64)])
    );

    assert!(QueryCoverage::UnfilteredFull.snapshot_seqs().is_empty());
    assert!(QueryCoverage::ScopedBaseRepair.snapshot_seqs().is_empty());
    assert!(QueryCoverage::IncrementalDelta.snapshot_seqs().is_empty());

    // A caller-fenced incremental delta binds its fence as the same per-region
    // snapshot upper bounds and counts as an incremental delta.
    let fenced = QueryCoverage::FencedIncrementalDelta { high: high.clone() };
    assert_eq!(
        fenced.snapshot_seqs(),
        HashMap::from([(1_u64, 10_u64), (2_u64, 20_u64)])
    );
    assert!(fenced.is_incremental_delta());
    assert!(QueryCoverage::IncrementalDelta.is_incremental_delta());
    assert!(!QueryCoverage::FencedRepairChunk { high }.is_incremental_delta());
}

#[tokio::test]
async fn test_fenced_repair_stale_fence_next_plan_is_scoped_base_repair() {
    let TestTaskParts {
        task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window, number",
    )
    .await;
    let high = BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]);
    let filter = {
        let mut state = task.state.write().unwrap();
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(10), Some(Timestamp::new_second(15)));
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(100), Some(Timestamp::new_second(105)));
        state.start_fenced_repair(high.clone()).unwrap();
        next_fenced_repair_filter(&mut state, 1)
    };

    {
        let mut state = task.state.write().unwrap();
        let error = Err::<(), _>(BoxedError::new(
            common_recordbatch::error::Error::PollStream {
                error: datafusion::error::DataFusionError::Shared(Arc::new(
                    datafusion::error::DataFusionError::External(Box::new(BoxedError::new(
                        MockError::new(StatusCode::RequestOutdated),
                    ))),
                )),
                location: snafu::Location::default(),
            },
        ))
        .context(crate::error::ExternalSnafu)
        .unwrap_err();
        let reason = BatchingTask::query_failure_reason(
            &error,
            &QueryCoverage::FencedRepairChunk { high: high.clone() },
        );
        assert_eq!(reason, FlowQueryFallbackReason::SnapshotFenceExpired);
        let decision = BatchingTask::apply_query_failure_to_state(
            &mut state,
            std::time::Duration::from_millis(1),
            &QueryCoverage::FencedRepairChunk { high },
            reason,
        );
        assert_eq!(
            decision,
            Some(FlowCheckpointDecision::FallbackToFullSnapshot {
                previous_mode: CheckpointMode::FullSnapshot,
                reason: FlowQueryFallbackReason::SnapshotFenceExpired,
            })
        );
        assert!(state.pending_fenced_repair().is_none());
        assert_eq!(state.dirty_time_windows.len(), 1);

        // Simulate the outer execution failure restore for the in-flight chunk.
        state.restore_scoped_windows(&filter);
        assert_eq!(state.dirty_time_windows.len(), 2);
    }

    let plan = task
        .gen_query_with_time_window(
            query_engine,
            &aggregate_time_window_sink_schema(),
            &[],
            false,
            Some(1),
        )
        .await
        .unwrap()
        .expect("stale fence should restore dirty windows for a fresh scoped repair");
    assert!(matches!(plan.coverage, QueryCoverage::ScopedBaseRepair));
}

#[test]
fn test_fenced_repair_transient_non_stale_failure_retries_same_high() {
    // Opposite of stale-fence abandon: a non-RequestOutdated failure on a
    // fenced repair chunk should NOT abandon the pending repair. The same
    // high H is retained, the failed in-flight window goes back into
    // pending_windows (not live dirty_time_windows), and the next execution
    // can re-attempt the same fenced repair chunk.
    let query_ctx = QueryContext::arc();
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut state = TaskState::new(query_ctx, rx);
    state
        .dirty_time_windows
        .add_window(Timestamp::new_second(10), Some(Timestamp::new_second(15)));
    state
        .dirty_time_windows
        .add_window(Timestamp::new_second(100), Some(Timestamp::new_second(105)));

    let high = BTreeMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]);
    state.start_fenced_repair(high.clone()).unwrap();
    let filter = next_fenced_repair_filter(&mut state, 1);
    assert_eq!(
        state
            .pending_fenced_repair()
            .unwrap()
            .pending_windows()
            .len(),
        1
    );

    let decision = BatchingTask::apply_query_failure_to_state(
        &mut state,
        std::time::Duration::from_millis(1),
        &QueryCoverage::FencedRepairChunk { high: high.clone() },
        FlowQueryFallbackReason::QueryFailure,
    );

    assert_eq!(
        decision,
        Some(FlowCheckpointDecision::FallbackToFullSnapshot {
            previous_mode: CheckpointMode::FullSnapshot,
            reason: FlowQueryFallbackReason::QueryFailure,
        })
    );
    // Pending repair is NOT abandoned: high H is unchanged.
    let repair = state.pending_fenced_repair().unwrap();
    assert_eq!(repair.high(), &high);
    assert_eq!(repair.pending_windows().len(), 1);

    // Simulate the outer execution failure restore for the in-flight chunk.
    state.restore_scoped_windows(&filter);

    // After restore, the in-flight chunk goes back into pending_windows
    // (because pending_fenced_repair is still Some), NOT into live
    // dirty_time_windows.
    assert_eq!(
        state
            .pending_fenced_repair()
            .unwrap()
            .pending_windows()
            .len(),
        2,
        "in-flight window restored into pending_windows"
    );
    assert_eq!(
        state.dirty_time_windows.len(),
        0,
        "live dirty windows unchanged (not where in-flight was restored)"
    );
}

#[test]
fn test_checkpoint_decision_labels_are_stable() {
    let advance = FlowCheckpointDecision::AdvancedIncremental {
        participating_regions: 1,
        watermarks: 1,
    };
    let fallback = FlowCheckpointDecision::FallbackToFullSnapshot {
        previous_mode: CheckpointMode::Incremental,
        reason: FlowQueryFallbackReason::StaleCursor,
    };

    assert_eq!(advance.mode_label(), "incremental");
    assert_eq!(advance.decision_label(), CHECKPOINT_DECISION_ADVANCE);
    assert_eq!(advance.reason_label(), CHECKPOINT_REASON_NONE);
    assert_eq!(fallback.mode_label(), "incremental");
    assert_eq!(fallback.decision_label(), CHECKPOINT_DECISION_FALLBACK);
    assert_eq!(fallback.reason_label(), "stale_cursor");
    assert_eq!(
        FlowQueryFallbackReason::SnapshotFenceExpired.as_label(),
        "snapshot_fence_expired"
    );
    assert_eq!(
        FlowQueryFallbackReason::DirtyBacklogPending.as_label(),
        "dirty_backlog_pending"
    );
    assert_eq!(
        FlowQueryFallbackReason::QueryFailure.as_label(),
        "query_failure"
    );
}

#[tokio::test]
async fn test_exact_required_attempt_rejects_revoked_capability_without_extensions() {
    let task = new_test_task_engine_and_plan_with_query_and_opts_and_required(
        "SELECT number, ts FROM numbers_with_ts",
        "exact_required_revoked",
        incremental_batch_opts(),
        true,
    )
    .await
    .into_task_and_plan()
    .0;

    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));
    let checkpoints_before = task.state.read().unwrap().checkpoints().clone();

    let err = task
        .build_flow_query_extensions(true, true)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("requires exact sequence-range"));
    assert_eq!(
        task.state.read().unwrap().checkpoints(),
        &checkpoints_before
    );
}

#[tokio::test]
async fn test_sequence_range_producer_emits_capable_source_extensions() {
    let parts = new_test_task_engine_and_plan_with_query_and_opts_and_required(
        "SELECT number, ts FROM numbers_with_ts",
        "numbers_with_ts",
        incremental_batch_opts(),
        true,
    )
    .await;
    configure_source_capability(&parts.query_engine, "mito", true).await;
    let task = parts.task;
    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1024_u64, 10_u64), (2048_u64, 20_u64)]));

    let extensions = task.build_flow_query_extensions(true, true).await.unwrap();

    assert_eq!(
        extensions,
        vec![
            ("flow.return_region_seq", "true".to_string()),
            (FLOW_SINK_TABLE_ID, "1".to_string()),
            (FLOW_INCREMENTAL_MODE, "sequence_range".to_string()),
            (
                FLOW_INCREMENTAL_AFTER_SEQS,
                serde_json::json!({"1024": 10, "2048": 20}).to_string(),
            ),
        ]
    );
}

/// States fixed piece watermarks for the next delta.
struct PieceWatermarkExecution {
    watermarks: Vec<PieceWatermark>,
}

#[async_trait::async_trait]
impl crate::BatchingExecution for PieceWatermarkExecution {
    async fn execute_once(
        self: Arc<Self>,
        _guard: BatchingExecutionGuard,
        _task: &BatchingTask,
        _engine: &QueryEngineRef,
        _frontend: &Arc<FrontendClient>,
        _max_window_cnt: Option<usize>,
    ) -> ExecuteOnceOutcome {
        ExecuteOnceOutcome {
            new_query: None,
            result: Ok(None),
        }
    }

    fn piece_watermarks(&self, _task: &BatchingTask) -> Option<Vec<PieceWatermark>> {
        Some(self.watermarks.clone())
    }
}

fn piece(holder: u64, creator: u64, partition_expr: Option<&str>, seq_h: u64) -> PieceWatermark {
    PieceWatermark {
        scanned_region: holder,
        creator,
        partition_expr: partition_expr.map(str::to_string),
        seq_h,
    }
}

/// The pieces the execution reports are dispatched per holder: each entry names the region whose
/// numbers it bounds, so one holder's own numbering and the numbering of every region whose file
/// it adopted are read side by side, and two holders holding copies of one creator's rows keep
/// their own cursors instead of one folded figure that would skip the rows only the lagging one
/// still owes.
#[tokio::test]
async fn test_sequence_range_producer_emits_the_pieces_the_execution_states() {
    let parts = new_test_task_engine_and_plan_with_query_and_opts_and_required(
        "SELECT number, ts FROM numbers_with_ts",
        "numbers_with_ts",
        incremental_batch_opts(),
        true,
    )
    .await;
    configure_source_capability(&parts.query_engine, "mito", true).await;
    let low = "k0 >= 0 AND k0 < 50";
    let task = parts
        .task
        .with_execution(Some(Arc::new(PieceWatermarkExecution {
            watermarks: vec![
                piece(1024, 1024, None, 10),
                // One piece of creator 512 held by two holders: each reads its own copy from the
                // boundary it proved, so the two cursors are dispatched side by side.
                piece(1024, 512, Some(low), 7),
                piece(2048, 512, Some(low), 9),
            ],
        })));
    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1024_u64, 10_u64), (2048_u64, 20_u64)]));

    let extensions = task.build_flow_query_extensions(true, true).await.unwrap();

    assert_eq!(
        extensions,
        vec![
            ("flow.return_region_seq", "true".to_string()),
            (FLOW_SINK_TABLE_ID, "1".to_string()),
            (FLOW_INCREMENTAL_MODE, "sequence_range".to_string()),
            (FLOW_READ_ROW_SEQUENCE, "true".to_string()),
            (
                FLOW_INCREMENTAL_AFTER_SEQS,
                format!(
                    r#"{{"1024":{{"version":3,"pieces":[{{"creator":1024,"expr":null,"seq":10}},{{"creator":512,"expr":{},"seq":7}}]}},"2048":{{"version":3,"pieces":[{{"creator":512,"expr":{},"seq":9}},{{"creator":2048,"expr":null,"seq":20}}]}}}}"#,
                    serde_json::to_string(low).unwrap(),
                    serde_json::to_string(low).unwrap()
                ),
            ),
        ]
    );
}

/// One holder stating two boundaries for the same piece of the same creator is a disagreement
/// about one range with nothing to fold it by: the greater would skip the rows only the other
/// statement proves unconsumed, and the lesser would replay rows already delivered. The round is
/// refused instead of dispatched with either.
#[tokio::test]
async fn test_sequence_range_producer_refuses_a_divergent_piece_of_one_holder() {
    let parts = new_test_task_engine_and_plan_with_query_and_opts_and_required(
        "SELECT number, ts FROM numbers_with_ts",
        "numbers_with_ts",
        incremental_batch_opts(),
        true,
    )
    .await;
    configure_source_capability(&parts.query_engine, "mito", true).await;
    let low = "k0 >= 0 AND k0 < 50";
    let task = parts
        .task
        .with_execution(Some(Arc::new(PieceWatermarkExecution {
            watermarks: vec![
                piece(1024, 512, Some(low), 7),
                piece(1024, 512, Some(low), 9),
            ],
        })));
    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1024_u64, 10_u64)]));

    let err = task
        .build_flow_query_extensions(true, true)
        .await
        .unwrap_err();
    let message = err.to_string();
    assert!(
        message.contains("two different cursors"),
        "the round names the disagreement: {message}"
    );
    assert!(message.contains("512"), "and the piece: {message}");
}

/// A source read without physical row sequences cannot compare a row against the piece its
/// creator numbered, so the round keeps its region-keyed cursors whatever the execution reports.
#[tokio::test]
async fn test_memtable_only_producer_keeps_region_cursors_despite_piece_watermarks() {
    let parts = new_test_task_engine_and_plan_with_query_and_opts(
        "SELECT number, ts FROM numbers_with_ts",
        "numbers_with_ts",
        incremental_batch_opts(),
    )
    .await;
    configure_source_capability(&parts.query_engine, "file", true).await;
    let task = parts
        .task
        .with_execution(Some(Arc::new(PieceWatermarkExecution {
            watermarks: vec![piece(1024, 1024, None, 10)],
        })));
    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1024_u64, 10_u64)]));

    let extensions = task.build_flow_query_extensions(true, true).await.unwrap();

    assert_eq!(
        extensions,
        vec![
            ("flow.return_region_seq", "true".to_string()),
            (FLOW_SINK_TABLE_ID, "1".to_string()),
            (
                FLOW_INCREMENTAL_MODE,
                FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY.to_string(),
            ),
            (
                FLOW_INCREMENTAL_AFTER_SEQS,
                serde_json::json!({"1024": 10}).to_string(),
            ),
        ]
    );
}

/// A full or bootstrap round reads every row its windows select, so it states no cursor: the
/// pieces the execution reports are stated so that every row it delivers — the rows of a creator
/// it only reaches through an adopted file included — is reported under the piece it belongs to.
#[tokio::test]
async fn test_full_round_states_the_pieces_the_execution_reports() {
    let parts = new_test_task_engine_and_plan_with_query_and_opts_and_required(
        "SELECT number, ts FROM numbers_with_ts",
        "numbers_with_ts",
        incremental_batch_opts(),
        true,
    )
    .await;
    configure_source_capability(&parts.query_engine, "mito", true).await;
    let low = "k0 >= 0 AND k0 < 50";
    let task = parts
        .task
        .with_execution(Some(Arc::new(PieceWatermarkExecution {
            watermarks: vec![piece(1024, 1024, None, 10), piece(1024, 512, Some(low), 7)],
        })));

    let extensions = task
        .build_flow_query_extensions(false, false)
        .await
        .unwrap();

    assert_eq!(
        extensions,
        vec![
            ("flow.return_region_seq", "true".to_string()),
            (FLOW_READ_ROW_SEQUENCE, "true".to_string()),
            (
                FLOW_INCREMENTAL_AFTER_SEQS,
                format!(
                    r#"{{"1024":{{"version":3,"pieces":[{{"creator":1024,"expr":null,"seq":10}},{{"creator":512,"expr":{},"seq":7}}]}}}}"#,
                    serde_json::to_string(low).unwrap()
                ),
            ),
        ],
        "a full round states the pieces of the map and no incremental mode beside them"
    );
}

/// A holder the report names only by a creator it adopted a file from still states its own domain:
/// every piece read is checked against the domains the holder reads before a row is, and the round
/// bounds no row, so the figure it states for itself is where it starts reading.
#[tokio::test]
async fn test_full_round_states_each_holders_own_domain_beside_the_foreign_pieces() {
    let parts = new_test_task_engine_and_plan_with_query_and_opts_and_required(
        "SELECT number, ts FROM numbers_with_ts",
        "numbers_with_ts",
        incremental_batch_opts(),
        true,
    )
    .await;
    configure_source_capability(&parts.query_engine, "mito", true).await;
    let task = parts
        .task
        .with_execution(Some(Arc::new(PieceWatermarkExecution {
            watermarks: vec![piece(1024, 512, None, 7)],
        })));

    let extensions = task
        .build_flow_query_extensions(false, false)
        .await
        .unwrap();

    assert_eq!(
        extensions,
        vec![
            ("flow.return_region_seq", "true".to_string()),
            (FLOW_READ_ROW_SEQUENCE, "true".to_string()),
            (
                FLOW_INCREMENTAL_AFTER_SEQS,
                r#"{"1024":{"version":3,"pieces":[{"creator":512,"expr":null,"seq":7},{"creator":1024,"expr":null,"seq":0}]}}"#
                    .to_string(),
            ),
        ],
        "the holder states its own domain from 0 beside the piece of the adopted file"
    );
}

/// The round a flow starts a task with, and the round it comes back to when the previous one
/// reported nothing: there is no piece to name a row by, so the round states no cursor. A capable
/// source is still read by its row sequences, so the boundaries this round covers reach the next
/// delta instead of the one after it.
#[tokio::test]
async fn test_full_round_without_reported_pieces_reads_the_physical_sequence() {
    let parts = new_test_task_engine_and_plan_with_query_and_opts_and_required(
        "SELECT number, ts FROM numbers_with_ts",
        "numbers_with_ts",
        incremental_batch_opts(),
        true,
    )
    .await;
    configure_source_capability(&parts.query_engine, "mito", true).await;
    let task = parts
        .task
        .with_execution(Some(Arc::new(PieceWatermarkExecution {
            watermarks: Vec::new(),
        })));

    assert_eq!(
        vec![
            ("flow.return_region_seq", "true".to_string()),
            (FLOW_READ_ROW_SEQUENCE, "true".to_string()),
        ],
        task.build_flow_query_extensions(false, false)
            .await
            .unwrap(),
        "a full round with no piece to name is still read by its row sequences"
    );
}

/// A source that cannot prove a physical-sequence read keeps the round it has: the pieces are not
/// stated, and the round is read exactly as it was before any of them existed.
#[tokio::test]
async fn test_full_round_states_no_pieces_when_the_source_cannot_prove_a_physical_read() {
    let parts = new_test_task_engine_and_plan_with_query_and_opts(
        "SELECT number, ts FROM numbers_with_ts",
        "numbers_with_ts",
        incremental_batch_opts(),
    )
    .await;
    configure_source_capability(&parts.query_engine, "file", true).await;
    let task = parts
        .task
        .with_execution(Some(Arc::new(PieceWatermarkExecution {
            watermarks: vec![piece(1024, 1024, None, 10)],
        })));

    assert_eq!(
        vec![("flow.return_region_seq", "true".to_string())],
        task.build_flow_query_extensions(false, false)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn test_build_flow_query_extensions_switches_with_checkpoint_mode() {
    let (task, _) = new_test_task_engine_and_plan_with_query(
        "SELECT number, ts FROM numbers_with_ts",
        "numbers_with_ts",
    )
    .await
    .into_task_and_plan();

    let extensions = task.build_flow_query_extensions(false, true).await.unwrap();
    assert_eq!(
        extensions,
        vec![("flow.return_region_seq", "true".to_string())]
    );

    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]));

    let extensions = task.build_flow_query_extensions(false, true).await.unwrap();
    assert!(extensions.contains(&("flow.return_region_seq", "true".to_string())));
    assert!(
        !extensions
            .iter()
            .any(|(key, _)| *key == FLOW_INCREMENTAL_MODE)
    );
    assert!(
        !extensions
            .iter()
            .any(|(key, _)| *key == FLOW_INCREMENTAL_AFTER_SEQS)
    );

    let extensions = task.build_flow_query_extensions(true, true).await.unwrap();

    assert!(extensions.contains(&("flow.return_region_seq", "true".to_string())));
    assert!(extensions.contains(&(
        FLOW_INCREMENTAL_MODE,
        FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY.to_string()
    )));
    assert!(extensions.contains(&(
        FLOW_INCREMENTAL_AFTER_SEQS,
        serde_json::json!({"1": 10, "2": 20}).to_string(),
    )));

    let extensions = task.build_flow_query_extensions(true, false).await.unwrap();
    assert!(extensions.contains(&("flow.return_region_seq", "true".to_string())));
    assert!(
        !extensions
            .iter()
            .any(|(key, _)| *key == FLOW_INCREMENTAL_MODE)
    );
    assert!(
        !extensions
            .iter()
            .any(|(key, _)| *key == FLOW_INCREMENTAL_AFTER_SEQS)
    );

    task.state.write().unwrap().disable_incremental();
    let extensions = task.build_flow_query_extensions(true, true).await.unwrap();
    assert!(extensions.contains(&("flow.return_region_seq", "true".to_string())));
    assert!(
        !extensions
            .iter()
            .any(|(key, _)| *key == FLOW_INCREMENTAL_MODE)
    );
    assert!(
        !extensions
            .iter()
            .any(|(key, _)| *key == FLOW_INCREMENTAL_AFTER_SEQS)
    );
}

#[tokio::test]
async fn test_full_snapshot_scoped_plan_marks_checkpoint_advance_safe_only_after_backlog_drained() {
    let TestTaskParts {
        task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window, number",
    )
    .await;
    {
        let mut state = task.state.write().unwrap();
        state.disable_incremental();
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(0), Some(Timestamp::new_second(5)));
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(30), Some(Timestamp::new_second(35)));
    }
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", CDT::uint32_datatype(), false),
        ColumnSchema::new("time_window", CDT::timestamp_millisecond_datatype(), false)
            .with_time_index(true),
    ]));

    let first = task
        .gen_query_with_time_window(query_engine.clone(), &sink_schema, &[], false, Some(1))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(first.coverage, QueryCoverage::ScopedBaseRepair));
    assert_eq!(task.state.read().unwrap().dirty_time_windows.len(), 1);

    let second = task
        .gen_query_with_time_window(query_engine, &sink_schema, &[], false, Some(1))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(second.coverage, QueryCoverage::ScopedBaseRepair));
    assert!(task.state.read().unwrap().dirty_time_windows.is_empty());
}

#[tokio::test]
async fn test_expired_fenced_repair_uses_frozen_scope() {
    let TestTaskParts {
        mut task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window, number",
    )
    .await;
    Arc::get_mut(&mut task.config)
        .expect("test task config should be uniquely owned")
        .expire_after = Some(expire_after_for_retention_filter_test());

    {
        let mut state = task.state.write().unwrap();
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(0), Some(Timestamp::new_second(5)));
        state
            .start_fenced_repair(BTreeMap::from([(1_u64, 10_u64)]))
            .unwrap();

        state.dirty_time_windows.clean();
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(100), Some(Timestamp::new_second(105)));
    }

    let plan = task
        .gen_query_with_time_window(
            query_engine,
            &aggregate_time_window_sink_schema(),
            &[],
            false,
            Some(1),
        )
        .await
        .unwrap()
        .unwrap();

    // A fenced repair is a frozen explicit scope: expiry cannot discard its
    // old window or make this query consume the live post-fence signal.
    assert!(matches!(
        plan.coverage,
        QueryCoverage::FencedRepairChunk { .. }
    ));
    let state = task.state.read().unwrap();
    assert!(state.pending_fenced_repair().is_some());
    assert!(state.fenced_repair_pending_is_empty());
    assert_eq!(state.dirty_time_windows.len(), 1);
}

#[tokio::test]
async fn test_incremental_plan_consumes_dirty_signal_for_checkpoint_safety() {
    let TestTaskParts {
        task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window, number",
    )
    .await;
    {
        let mut state = task.state.write().unwrap();
        state.advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(0), Some(Timestamp::new_second(5)));
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(30), Some(Timestamp::new_second(35)));
    }
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", CDT::uint32_datatype(), false),
        ColumnSchema::new("time_window", CDT::timestamp_millisecond_datatype(), false)
            .with_time_index(true),
    ]));

    let plan = task
        .gen_query_with_time_window(query_engine, &sink_schema, &[], false, Some(1))
        .await
        .unwrap()
        .unwrap();

    assert!(matches!(plan.coverage, QueryCoverage::IncrementalDelta));
    assert!(task.state.read().unwrap().dirty_time_windows.is_empty());
}

#[tokio::test]
async fn test_scoped_base_repair_plan_applies_dirty_window_filter() {
    let TestTaskParts {
        task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT max(number) AS number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window",
    )
    .await;
    {
        let mut state = task.state.write().unwrap();
        assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
        assert!(!state.is_incremental_disabled());
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(0), Some(Timestamp::new_second(5)));
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(30), Some(Timestamp::new_second(35)));
    }
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", CDT::uint32_datatype(), false),
        ColumnSchema::new("time_window", CDT::timestamp_millisecond_datatype(), false)
            .with_time_index(true),
    ]));

    let plan = task
        .gen_query_with_time_window(query_engine, &sink_schema, &[], false, Some(1))
        .await
        .unwrap()
        .unwrap();

    let plan_text = plan.plan.to_string();
    assert!(matches!(plan.coverage, QueryCoverage::ScopedBaseRepair));
    assert_eq!(task.state.read().unwrap().dirty_time_windows.len(), 1);
    assert!(plan_text.contains("Filter:"), "{plan_text}");
}

#[tokio::test]
async fn test_full_snapshot_seeding_applies_expire_after_retention_filter() {
    let TestTaskParts {
        mut task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT max(number) AS number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window",
    )
    .await;
    {
        let mut state = task.state.write().unwrap();
        assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
        assert!(!state.is_incremental_disabled());
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(100), Some(Timestamp::new_second(105)));
    }
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", CDT::uint32_datatype(), false),
        ColumnSchema::new("time_window", CDT::timestamp_millisecond_datatype(), false)
            .with_time_index(true),
    ]));

    Arc::get_mut(&mut task.config)
        .expect("test task config should be uniquely owned")
        .expire_after = Some(expire_after_for_retention_filter_test());
    let plan = task
        .gen_query_with_time_window(query_engine, &sink_schema, &[], false, Some(1))
        .await
        .unwrap()
        .unwrap();

    assert!(matches!(plan.coverage, QueryCoverage::ScopedBaseRepair));
    assert!(task.state.read().unwrap().dirty_time_windows.is_empty());
    let plan_text = plan.plan.to_string();
    assert!(
        plan_text.contains("Filter: ts >= TimestampMillisecond("),
        "{plan_text}"
    );
}

#[tokio::test]
async fn test_force_full_snapshot_retains_expiration_and_reversible_dirty_capture() {
    let TestTaskParts {
        mut task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT max(number) AS number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window",
    )
    .await;
    {
        let mut state = task.state.write().unwrap();
        state.advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(0), Some(Timestamp::new_second(5)));
    }
    register_twe_sink(&query_engine, "missing_sink", 9201);
    Arc::get_mut(&mut task.config)
        .expect("test task config should be uniquely owned")
        .expire_after = Some(expire_after_for_retention_filter_test());

    let plan = task
        .gen_insert_plan_with_values_unlocked(&query_engine, Some(1), &BTreeMap::new(), true)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(plan.coverage, QueryCoverage::UnfilteredFull));
    assert!(
        plan.plan
            .to_string()
            .contains("Filter: ts >= TimestampMillisecond(")
    );
    assert!(task.state.read().unwrap().dirty_time_windows.is_empty());

    task.restore_dirty_windows(&plan.dirty_restore);
    assert_eq!(task.state.read().unwrap().dirty_time_windows.len(), 1);

    task.state.write().unwrap().dirty_time_windows.clean();
    let no_dirty_plan = task
        .gen_insert_plan_with_values_unlocked(&query_engine, Some(1), &BTreeMap::new(), true)
        .await
        .unwrap()
        .expect("forced full snapshot must bypass the dirty-window notification gate");
    assert!(matches!(
        no_dirty_plan.coverage,
        QueryCoverage::UnfilteredFull
    ));
    assert!(
        no_dirty_plan
            .plan
            .to_string()
            .contains("Filter: ts >= TimestampMillisecond(")
    );
}

#[tokio::test]
async fn test_incremental_plan_does_not_add_dirty_window_filter() {
    let TestTaskParts {
        task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT max(number) AS number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window",
    )
    .await;
    {
        let mut state = task.state.write().unwrap();
        state.advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(0), Some(Timestamp::new_second(5)));
    }
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", CDT::uint32_datatype(), false),
        ColumnSchema::new("time_window", CDT::timestamp_millisecond_datatype(), false)
            .with_time_index(true),
    ]));

    let plan = task
        .gen_query_with_time_window(query_engine, &sink_schema, &[], false, Some(1))
        .await
        .unwrap()
        .unwrap();

    let plan_text = plan.plan.to_string();
    assert!(matches!(plan.coverage, QueryCoverage::IncrementalDelta));
    assert!(!plan_text.contains("Filter:"), "{plan_text}");
}

#[tokio::test]
async fn test_incremental_delta_applies_expire_after_retention_filter() {
    let TestTaskParts {
        mut task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT max(number) AS number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window",
    )
    .await;
    {
        let mut state = task.state.write().unwrap();
        state.advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(0), Some(Timestamp::new_second(5)));
    }
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", CDT::uint32_datatype(), false),
        ColumnSchema::new("time_window", CDT::timestamp_millisecond_datatype(), false)
            .with_time_index(true),
    ]));

    Arc::get_mut(&mut task.config)
        .expect("test task config should be uniquely owned")
        .expire_after = Some(expire_after_for_retention_filter_test());
    let plan = task
        .gen_query_with_time_window(query_engine, &sink_schema, &[], false, Some(1))
        .await
        .unwrap()
        .unwrap();

    assert!(matches!(plan.coverage, QueryCoverage::IncrementalDelta));
    assert!(task.state.read().unwrap().dirty_time_windows.is_empty());
    let plan_text = plan.plan.to_string();
    assert!(
        plan_text.contains("Filter: ts >= TimestampMillisecond("),
        "{plan_text}"
    );
}

#[tokio::test]
async fn test_exact_required_executed_failure_selects_full_snapshot_repair() {
    let TestTaskParts {
        mut task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT max(number) AS number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window",
    )
    .await;
    configure_source_capability(&query_engine, "mito", true).await;
    register_twe_sink(&query_engine, "missing_sink", 9201);
    Arc::get_mut(&mut task.config)
        .expect("test task config should be uniquely owned")
        .exact_sequence_range_required = true;
    {
        let mut state = task.state.write().unwrap();
        state.advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(0), Some(Timestamp::new_second(5)));
    }
    let sink_schema = aggregate_time_window_sink_schema();
    let plan_info = task
        .gen_insert_plan_unlocked(&query_engine, Some(1))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        plan_info.coverage,
        QueryCoverage::IncrementalDelta
    ));

    let handler_invoked = Arc::new(AtomicBool::new(false));
    let handler: Arc<dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError> =
        Arc::new(ExactDeltaFailureHandler {
            invoked: handler_invoked.clone(),
        });
    let frontend_client = Arc::new(FrontendClient::from_grpc_handler(
        Arc::downgrade(&handler),
        QueryOptions::default(),
    ));
    let raw = task
        .execute_plan_unlocked(
            &query_engine,
            &frontend_client,
            &plan_info.plan,
            &plan_info.dirty_restore,
            &plan_info.coverage,
        )
        .await
        .expect("raw executor should return the dispatched execution result")
        .expect("raw executor should dispatch the exact delta");
    assert!(
        raw.0.is_err(),
        "the dispatched exact delta must fail through the injected frontend handler"
    );
    assert!(
        handler_invoked.load(Ordering::SeqCst),
        "the injected frontend handler must receive the exact delta"
    );
    // The raw executor is a delegate-safe primitive: it logs failures but does not change
    // checkpoint state. Restore the consumed work, then let the default wrapper make its one
    // failure transition and restore it again.
    {
        let state = task.state.read().unwrap();
        assert_eq!(state.checkpoint_mode(), CheckpointMode::Incremental);
        assert_eq!(state.checkpoints(), &BTreeMap::from([(1_u64, 10_u64)]));
    }
    task.restore_dirty_windows(&plan_info.dirty_restore);
    let outcome = task
        .execute_once_default_unlocked(&query_engine, &frontend_client, Some(1))
        .await;
    assert!(outcome.result.is_err());

    {
        let state = task.state.read().unwrap();
        assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
        assert_eq!(state.checkpoints(), &BTreeMap::from([(1_u64, 10_u64)]));
        assert_eq!(state.dirty_time_windows.len(), 1);
        assert_eq!(
            state.dirty_time_windows.window_size(),
            std::time::Duration::from_secs(5)
        );
    }

    let repair = task
        .gen_query_with_time_window(query_engine, &sink_schema, &[], false, Some(1))
        .await
        .unwrap()
        .expect("failed exact delta must retry through existing base repair");
    assert!(matches!(repair.coverage, QueryCoverage::ScopedBaseRepair));
    assert!(repair.plan.to_string().contains("Filter:"));
    assert!(!repair.plan.to_string().contains("Left Join"));
}

#[tokio::test]
async fn test_exact_required_incomplete_proof_selects_base_recomputation() {
    let TestTaskParts {
        mut task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT max(number) AS number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window",
    )
    .await;
    configure_source_capability(&query_engine, "mito", true).await;
    Arc::get_mut(&mut task.config)
        .expect("test task config should be uniquely owned")
        .exact_sequence_range_required = true;
    {
        let mut state = task.state.write().unwrap();
        state.advance_checkpoints(HashMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]));
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(0), Some(Timestamp::new_second(5)));
    }
    let sink_schema = aggregate_time_window_sink_schema();

    let plan_info = task
        .gen_query_with_time_window(query_engine.clone(), &sink_schema, &[], false, Some(1))
        .await
        .unwrap()
        .unwrap();

    assert!(matches!(
        plan_info.coverage,
        QueryCoverage::IncrementalDelta
    ));
    assert!(matches!(
        &plan_info.dirty_restore,
        DirtyRestore::Unscoped(_)
    ));
    assert!(task.state.read().unwrap().dirty_time_windows.is_empty());

    let result = output_with_region_watermarks([(1_u64, Some(12_u64)), (2_u64, None)]);
    let decision = {
        let mut state = task.state.write().unwrap();
        BatchingTask::apply_query_result_to_state(
            &mut state,
            &result,
            std::time::Duration::from_millis(1),
            &plan_info.coverage,
        )
    };
    assert_eq!(
        decision,
        FlowCheckpointDecision::FallbackToFullSnapshot {
            previous_mode: CheckpointMode::Incremental,
            reason: FlowQueryFallbackReason::IncompleteRegionWatermark,
        }
    );

    {
        let state = task.state.read().unwrap();
        assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
        assert!(state.dirty_time_windows.is_empty());
    }

    task.state
        .write()
        .unwrap()
        .dirty_time_windows
        .add_window(Timestamp::new_second(5), Some(Timestamp::new_second(10)));
    let followup = task
        .gen_query_with_time_window(query_engine, &sink_schema, &[], false, Some(1))
        .await
        .unwrap()
        .expect("new dirty work must use base recomputation after incomplete delta proof");
    assert!(matches!(followup.coverage, QueryCoverage::ScopedBaseRepair));
    assert!(
        followup.plan.to_string().contains("Filter:"),
        "base recomputation must retain its dirty-window filter"
    );
    assert!(
        !followup.plan.to_string().contains("Left Join"),
        "base recomputation must not replay the additive incremental sink merge"
    );
}

#[tokio::test]
async fn test_explicit_full_query_paths_generate_unfiltered_full() {
    for (case_name, query_type, flow_eval_interval) in [
        ("TQL", QueryType::Tql, None),
        (
            "eval-interval SQL",
            QueryType::Sql,
            Some(Duration::from_secs(60)),
        ),
    ] {
        let TestTaskParts {
            mut task,
            query_engine,
            ..
        } = new_test_task_engine_and_plan_with_query(
            "SELECT number, ts FROM numbers_with_ts",
            "missing_sink",
        )
        .await;
        {
            let config =
                Arc::get_mut(&mut task.config).expect("test task config should be uniquely owned");
            config.query_type = query_type;
            config.flow_eval_interval = flow_eval_interval;
        }
        task.state.write().unwrap().dirty_time_windows.set_dirty();
        let sink_schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("number", CDT::uint32_datatype(), false),
            ColumnSchema::new("ts", CDT::timestamp_millisecond_datatype(), false)
                .with_time_index(true),
        ]));

        let plan = task
            .gen_query_with_time_window(query_engine, &sink_schema, &[], false, None)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("{case_name} full-query path should generate a plan"));

        assert!(
            matches!(plan.coverage, QueryCoverage::UnfilteredFull),
            "{case_name} should use UnfilteredFull"
        );
        assert!(
            task.state.read().unwrap().dirty_time_windows.is_empty(),
            "{case_name} should consume the dirty signal"
        );
    }
}

#[tokio::test]
async fn test_executed_query_failure_restores_scoped_dirty_windows_for_flush_path() {
    let (task, plan) = new_test_task_and_plan_with_missing_sink().await;
    {
        let mut state = task.state.write().unwrap();
        state.dirty_time_windows.clean();
    }
    let scoped_query = PlanInfo {
        plan,
        dirty_restore: DirtyRestore::Scoped(FilterExprInfo {
            expr: datafusion_expr::lit(true),
            col_name: "ts".to_string(),
            time_ranges: vec![(Timestamp::new_second(10), Timestamp::new_second(20))],
            window_size: chrono::Duration::seconds(10),
        }),
        coverage: QueryCoverage::ScopedBaseRepair,
    };

    task.handle_executed_query_failure(Some(&scoped_query));

    let state = task.state.read().unwrap();
    assert_eq!(state.dirty_time_windows.len(), 1);
    assert_eq!(
        state.dirty_time_windows.window_size(),
        std::time::Duration::from_secs(10)
    );
}

#[tokio::test]
async fn test_exact_required_unsupported_plan_keeps_exact_retry_state() {
    let query_engine = create_test_query_engine();
    configure_source_capability(&query_engine, "mito", true).await;
    let ctx = QueryContext::arc();
    let plan = sql_to_df_plan(
        ctx.clone(),
        query_engine.clone(),
        "SELECT number, ts FROM numbers_with_ts",
        true,
    )
    .await
    .unwrap();
    let (sink_table, _) = get_table_info_df_schema(
        query_engine.engine_state().catalog_manager().clone(),
        [
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ],
    )
    .await
    .unwrap();
    let dml_plan = LogicalPlan::Dml(DmlStatement::new(
        datafusion_common::TableReference::bare("test"),
        Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(sink_table),
        ))),
        WriteOp::Insert(datafusion_expr::dml::InsertOp::Append),
        Arc::new(plan),
    ));
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let task = BatchingTask::try_new_with_exact_sequence_range_required(
        TaskArgs {
            flow_id: 1,
            query: "SELECT number, ts FROM numbers_with_ts",
            plan: dml_plan.clone(),
            time_window_expr: None,
            expire_after: None,
            sink_table_name: [
                "greptime".to_string(),
                "public".to_string(),
                "numbers_with_ts".to_string(),
            ],
            source_table_names: vec![[
                "greptime".to_string(),
                "public".to_string(),
                "numbers_with_ts".to_string(),
            ]],
            query_ctx: ctx,
            catalog_manager: query_engine.engine_state().catalog_manager().clone(),
            shutdown_rx: rx,
            batch_opts: incremental_batch_opts(),
            flow_eval_interval: None,
            eval_schedule: None,
            max_memory_bytes: None,
        },
        true,
    )
    .unwrap();
    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));
    task.state
        .write()
        .unwrap()
        .dirty_time_windows
        .add_window(Timestamp::new_second(10), Some(Timestamp::new_second(15)));

    let (frontend_client, _) = FrontendClient::from_empty_grpc_handler(QueryOptions::default());
    let frontend_client = Arc::new(frontend_client);
    for _ in 0..2 {
        let err = task
            .execute_logical_plan_unlocked(
                &query_engine,
                &frontend_client,
                &dml_plan,
                &DirtyRestore::Unscoped(dirty_range(10, 15)),
                &QueryCoverage::IncrementalDelta,
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("requires exact sequence-range"));

        let state = task.state.read().unwrap();
        assert_eq!(state.checkpoint_mode(), CheckpointMode::Incremental);
        assert_eq!(state.checkpoints(), &BTreeMap::from([(1_u64, 10_u64)]));
        assert_eq!(state.dirty_time_windows.len(), 1);
    }
}

#[tokio::test]
async fn test_prepare_plan_for_incremental_disables_on_non_aggregate() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let plan = sql_to_df_plan(
        ctx.clone(),
        query_engine.clone(),
        "SELECT number, ts FROM numbers_with_ts",
        true,
    )
    .await
    .unwrap();

    // Build a DML wrapper using a real sink table from the test engine.
    let (sink_table, _) = get_table_info_df_schema(
        query_engine.engine_state().catalog_manager().clone(),
        [
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ],
    )
    .await
    .unwrap();
    let table_provider = Arc::new(DfTableProviderAdapter::new(sink_table));
    let table_source = Arc::new(DefaultTableSource::new(table_provider));
    let dml_plan = LogicalPlan::Dml(DmlStatement::new(
        datafusion_common::TableReference::bare("test"),
        table_source,
        WriteOp::Insert(datafusion_expr::dml::InsertOp::Append),
        Arc::new(plan),
    ));

    let (_tx, rx) = tokio::sync::oneshot::channel();
    let task = BatchingTask::try_new(TaskArgs {
        flow_id: 1,
        query: "SELECT number, ts FROM numbers_with_ts",
        plan: dml_plan.clone(),
        time_window_expr: None,
        expire_after: None,
        sink_table_name: [
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ],
        source_table_names: vec![[
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ]],
        query_ctx: ctx,
        catalog_manager: query_engine.engine_state().catalog_manager().clone(),
        shutdown_rx: rx,
        batch_opts: incremental_batch_opts(),
        flow_eval_interval: None,
        eval_schedule: None,
        max_memory_bytes: None,
    })
    .unwrap();

    // Put the state into Incremental mode with checkpoints.
    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));
    assert_eq!(
        task.state.read().unwrap().checkpoint_mode(),
        CheckpointMode::Incremental
    );

    let incremental_plan = task
        .prepare_plan_for_incremental(&query_engine, &dml_plan)
        .await
        .unwrap();
    assert!(incremental_plan.is_none());
    let state = task.state.read().unwrap();
    assert!(state.is_incremental_disabled());
    assert_eq!(state.checkpoint_mode(), CheckpointMode::FullSnapshot);
}

#[tokio::test]
async fn test_unsafe_incremental_plan_skip_restores_dirty_without_query() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let plan = sql_to_df_plan(
        ctx.clone(),
        query_engine.clone(),
        "SELECT sum(number) AS total, ts FROM numbers_with_ts GROUP BY ts",
        true,
    )
    .await
    .unwrap();

    let (sink_table, _) = get_table_info_df_schema(
        query_engine.engine_state().catalog_manager().clone(),
        [
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ],
    )
    .await
    .unwrap();
    let table_provider = Arc::new(DfTableProviderAdapter::new(sink_table));
    let table_source = Arc::new(DefaultTableSource::new(table_provider));
    let dml_plan = LogicalPlan::Dml(DmlStatement::new(
        datafusion_common::TableReference::bare("test"),
        table_source,
        WriteOp::Insert(datafusion_expr::dml::InsertOp::Append),
        Arc::new(plan),
    ));

    let (_tx, rx) = tokio::sync::oneshot::channel();
    let task = BatchingTask::try_new(TaskArgs {
        flow_id: 1,
        query: "SELECT sum(number) AS total, ts FROM numbers_with_ts GROUP BY ts",
        plan: dml_plan.clone(),
        time_window_expr: None,
        expire_after: None,
        // The sink table exists, but does not have the rewritten aggregate
        // output column `total`, so incremental rewrite fails before any
        // frontend query should be sent.
        sink_table_name: [
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ],
        source_table_names: vec![[
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ]],
        query_ctx: ctx,
        catalog_manager: query_engine.engine_state().catalog_manager().clone(),
        shutdown_rx: rx,
        batch_opts: incremental_batch_opts(),
        flow_eval_interval: None,
        eval_schedule: None,
        max_memory_bytes: None,
    })
    .unwrap();

    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));
    let dirty_restore = DirtyRestore::Unscoped(dirty_range(10, 15));
    let (frontend_client, _) = FrontendClient::from_empty_grpc_handler(QueryOptions::default());

    let result = task
        .execute_logical_plan_unlocked(
            &query_engine,
            &Arc::new(frontend_client),
            &dml_plan,
            &dirty_restore,
            &QueryCoverage::IncrementalDelta,
        )
        .await
        .unwrap();

    assert!(
        result.is_none(),
        "unsafe incremental fallback must skip query"
    );
    let state = task.state.read().unwrap();
    assert_eq!(state.checkpoint_mode(), CheckpointMode::Incremental);
    assert!(!state.is_incremental_disabled());
    assert_eq!(state.dirty_time_windows.len(), 1);
    assert_eq!(
        state.dirty_time_windows.window_size(),
        std::time::Duration::from_secs(5)
    );
}

#[tokio::test]
async fn test_prepare_plan_for_incremental_group_by_without_merge_columns_uses_original_plan() {
    let query_engine = create_test_query_engine();
    let ctx = QueryContext::arc();
    let plan = sql_to_df_plan(
        ctx.clone(),
        query_engine.clone(),
        "SELECT ts FROM numbers_with_ts GROUP BY ts",
        true,
    )
    .await
    .unwrap();

    let (sink_table, _) = get_table_info_df_schema(
        query_engine.engine_state().catalog_manager().clone(),
        [
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ],
    )
    .await
    .unwrap();
    let table_provider = Arc::new(DfTableProviderAdapter::new(sink_table));
    let table_source = Arc::new(DefaultTableSource::new(table_provider));
    let dml_plan = LogicalPlan::Dml(DmlStatement::new(
        datafusion_common::TableReference::bare("test"),
        table_source,
        WriteOp::Insert(datafusion_expr::dml::InsertOp::Append),
        Arc::new(plan),
    ));

    let (_tx, rx) = tokio::sync::oneshot::channel();
    let task = BatchingTask::try_new(TaskArgs {
        flow_id: 1,
        query: "SELECT ts FROM numbers_with_ts GROUP BY ts",
        plan: dml_plan.clone(),
        time_window_expr: None,
        expire_after: None,
        sink_table_name: [
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ],
        source_table_names: vec![[
            "greptime".to_string(),
            "public".to_string(),
            "numbers_with_ts".to_string(),
        ]],
        query_ctx: ctx,
        catalog_manager: query_engine.engine_state().catalog_manager().clone(),
        shutdown_rx: rx,
        batch_opts: incremental_batch_opts(),
        flow_eval_interval: None,
        eval_schedule: None,
        max_memory_bytes: None,
    })
    .unwrap();

    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));

    let incremental_plan = task
        .prepare_plan_for_incremental(&query_engine, &dml_plan)
        .await
        .unwrap()
        .expect("plain GROUP BY is incremental-safe without a rewrite");

    assert_eq!(format!("{incremental_plan}"), format!("{dml_plan}"));
    assert!(!task.state.read().unwrap().is_incremental_disabled());
}

#[tokio::test]
async fn test_auto_created_sql_aggregate_sink_reaches_incremental_safe() {
    let sink_table = "auto_created_aggregate_sink";
    let query = "SELECT max(number) AS number, ts FROM numbers_with_ts GROUP BY ts";
    let TestTaskParts {
        task, query_engine, ..
    } = new_test_task_engine_and_plan_with_query(query, sink_table).await;
    register_auto_created_aggregate_sink(&query_engine, sink_table);

    let ctx = task.state.read().unwrap().query_ctx.clone();
    let plan = sql_to_df_plan(ctx, query_engine.clone(), query, true)
        .await
        .unwrap();
    let (sink_table, _) = get_table_info_df_schema(
        query_engine.engine_state().catalog_manager().clone(),
        [
            "greptime".to_string(),
            "public".to_string(),
            sink_table.to_string(),
        ],
    )
    .await
    .unwrap();
    let table_provider = Arc::new(DfTableProviderAdapter::new(sink_table));
    let table_source = Arc::new(DefaultTableSource::new(table_provider));
    let dml_plan = LogicalPlan::Dml(DmlStatement::new(
        datafusion_common::TableReference::bare("test"),
        table_source,
        WriteOp::Insert(datafusion_expr::dml::InsertOp::Append),
        Arc::new(plan),
    ));

    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));
    let incremental_plan = task
        .prepare_plan_for_incremental(&query_engine, &dml_plan)
        .await
        .unwrap();
    let incremental_safe = incremental_plan.is_some();

    assert!(incremental_safe);
    assert!(!task.state.read().unwrap().is_incremental_disabled());

    let extensions = task
        .build_flow_query_extensions(incremental_safe, true)
        .await
        .unwrap();
    assert!(extensions.contains(&(
        FLOW_INCREMENTAL_MODE,
        FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY.to_string()
    )));
    assert!(
        extensions
            .iter()
            .any(|(key, _)| *key == FLOW_INCREMENTAL_AFTER_SEQS)
    );
}

#[tokio::test]
async fn test_unscoped_failure_restores_consumed_dirty_signal() {
    assert_unscoped_failure_restore(dirty_marker(), DirtyTimeWindows::default(), 1, 0).await;
    assert_unscoped_failure_restore(dirty_range(30, 40), dirty_range(10, 20), 2, 20).await;
    assert_unscoped_failure_restore(dirty_range(30, 40), dirty_range(30, 50), 1, 20).await;
}

#[tokio::test]
async fn test_unscoped_execution_invariant_error_preserves_dirty_signal() {
    let TestTaskParts {
        task, query_engine, ..
    } = new_test_task_engine_and_plan_with_query(
        "SELECT missing_column FROM numbers_with_ts",
        "missing_sink",
    )
    .await;
    task.state.write().unwrap().dirty_time_windows.set_dirty();
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", CDT::uint32_datatype(), false),
        ColumnSchema::new("ts", CDT::timestamp_millisecond_datatype(), false).with_time_index(true),
    ]));

    let result = task
        .gen_query_with_time_window(query_engine, &sink_schema, &[], false, None)
        .await;

    let err = match result {
        Err(err) => err,
        Ok(_) => panic!("execution should reject SQL without TWE or EVAL INTERVAL"),
    };
    assert!(matches!(err, Error::Unexpected { .. }), "{err}");
    assert!(
        err.to_string()
            .contains("create-flow validation should have rejected it"),
        "{err}"
    );
    let state = task.state.read().unwrap();
    assert_eq!(state.dirty_time_windows.len(), 1);
    assert_eq!(
        state.dirty_time_windows.window_size(),
        std::time::Duration::from_secs(0)
    );
}

#[tokio::test]
async fn test_scoped_plan_generation_failure_restores_consumed_dirty_windows() {
    let TestTaskParts {
        task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT missing_column, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window, missing_column",
    )
    .await;
    task.state
        .write()
        .unwrap()
        .dirty_time_windows
        .add_window(Timestamp::new_second(10), Some(Timestamp::new_second(15)));
    let sink_schema = Arc::new(Schema::new(vec![
        ColumnSchema::new("number", CDT::uint32_datatype(), false),
        ColumnSchema::new("time_window", CDT::timestamp_millisecond_datatype(), false)
            .with_time_index(true),
    ]));

    let result = task
        .gen_query_with_time_window(query_engine, &sink_schema, &[], false, None)
        .await;

    assert!(result.is_err());
    let state = task.state.read().unwrap();
    assert_eq!(state.dirty_time_windows.len(), 1);
    assert_eq!(
        state.dirty_time_windows.window_size(),
        std::time::Duration::from_secs(5)
    );
}

#[tokio::test]
async fn test_insert_plan_matching_failure_restores_consumed_dirty_marker() {
    let sink_table = "partial_sink";
    let TestTaskParts {
        mut task,
        query_engine,
        ..
    } = new_time_window_test_task_with_query(
        "SELECT number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window, number",
    )
    .await;
    Arc::get_mut(&mut task.config)
        .expect("test task config should be uniquely owned")
        .sink_table_name[2] = sink_table.to_string();
    register_number_only_sink(&query_engine, sink_table);
    task.state.write().unwrap().dirty_time_windows.set_dirty();

    let result = task.gen_insert_plan_unlocked(&query_engine, None).await;

    assert!(result.is_err());
    let _err = match result {
        Ok(_) => panic!("gen_insert_plan_unlocked should fail with a sink column mismatch"),
        Err(err) => err,
    };
    let state = task.state.read().unwrap();
    assert_eq!(state.dirty_time_windows.len(), 1);
    assert_eq!(
        state.dirty_time_windows.window_size(),
        std::time::Duration::from_secs(5)
    );
}

/// Task that can dispatch a fenced incremental delta: sequence-range-capable
/// source and a registered sink table.
async fn new_fenced_incremental_test_task() -> TestTaskParts {
    let parts = new_time_window_test_task_with_query(
        "SELECT max(number) AS number, date_bin(INTERVAL '5 second', ts) AS time_window FROM numbers_with_ts GROUP BY time_window",
    )
    .await;
    configure_source_capability(&parts.query_engine, "mito", true).await;
    register_twe_sink(&parts.query_engine, "missing_sink", 9210);
    parts
}

/// Seeds incremental checkpoints plus a dirty signal and returns the insert plan
/// of an ordinary incremental-delta round.
async fn seed_fenced_incremental_plan(
    task: &BatchingTask,
    engine: &QueryEngineRef,
    checkpoints: HashMap<u64, u64>,
) -> PlanInfo {
    {
        let mut state = task.state.write().unwrap();
        state.advance_checkpoints(checkpoints);
        state
            .dirty_time_windows
            .add_window(Timestamp::new_second(0), Some(Timestamp::new_second(5)));
    }
    let plan = task
        .gen_insert_plan_unlocked(engine, Some(1))
        .await
        .expect("the dirty signal must generate an insert plan")
        .expect("the dirty signal must produce a plan");
    assert!(matches!(plan.coverage, QueryCoverage::IncrementalDelta));
    plan
}

/// Records the real frontend request of a fenced incremental delta and succeeds
/// with an affected-rows output.
#[derive(Default)]
struct FencedIncrementalHandler {
    calls: std::sync::atomic::AtomicUsize,
    mode: std::sync::Mutex<Option<String>>,
    lower: std::sync::Mutex<Option<String>>,
    upper: std::sync::Mutex<Option<HashMap<u64, u64>>>,
}

#[async_trait::async_trait]
impl crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError
    for FencedIncrementalHandler
{
    async fn do_query(
        &self,
        query: api::v1::greptime_request::Request,
        ctx: QueryContextRef,
    ) -> std::result::Result<Output, BoxedError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.mode.lock().unwrap() = ctx.extension(FLOW_INCREMENTAL_MODE).map(str::to_string);
        *self.lower.lock().unwrap() = ctx
            .extension(FLOW_INCREMENTAL_AFTER_SEQS)
            .map(str::to_string);
        *self.upper.lock().unwrap() = Some(ctx.snapshots());
        let api::v1::greptime_request::Request::Query(request) = query else {
            panic!("fenced incremental delta must issue a query request");
        };
        assert!(
            matches!(
                request.query,
                Some(api::v1::query_request::Query::InsertIntoPlan(_))
            ),
            "the rewritten delta-sink merge must dispatch as an insert plan"
        );
        Ok(Output::new_with_affected_rows(0))
    }
}

fn fenced_incremental_frontend(
    recorded: &Arc<FencedIncrementalHandler>,
) -> (
    Arc<FrontendClient>,
    Arc<dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError>,
) {
    let handler: Arc<dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError> =
        recorded.clone();
    let frontend = Arc::new(FrontendClient::from_grpc_handler(
        Arc::downgrade(&handler),
        QueryOptions::default(),
    ));
    (frontend, handler)
}

/// A valid caller-fenced delta dispatches the rewritten delta-sink merge with
/// the checkpoint map as lower cursor and the fence as per-region snapshot
/// upper bound, and the raw executor never advances checkpoints for it. Both a
/// strictly advancing fence `F < C` and an equal fence `F == C` are dispatched.
#[tokio::test]
async fn test_fenced_incremental_delta_raw_dispatch_never_advances_checkpoints() {
    let checkpoints = [(1_u64, 10_u64), (2_u64, 20_u64)];
    for (case, high) in [
        (
            "advancing fence",
            BTreeMap::from([(1_u64, 20_u64), (2_u64, 20_u64)]),
        ),
        ("equal fence", BTreeMap::from(checkpoints)),
    ] {
        let TestTaskParts {
            task, query_engine, ..
        } = new_fenced_incremental_test_task().await;
        let plan_info =
            seed_fenced_incremental_plan(&task, &query_engine, HashMap::from(checkpoints)).await;

        let recording = Arc::new(PlanRecordingExecution::default());
        let task = task.with_execution(Some(recording.clone()));
        let recorded = Arc::new(FencedIncrementalHandler::default());
        let (frontend, _handler) = fenced_incremental_frontend(&recorded);

        let raw = task
            .execute_plan_unlocked(
                &query_engine,
                &frontend,
                &plan_info.plan,
                &plan_info.dirty_restore,
                &QueryCoverage::FencedIncrementalDelta { high: high.clone() },
            )
            .await
            .unwrap()
            .expect("the raw executor must dispatch the fenced incremental delta");
        assert!(raw.0.is_ok(), "{case}: the dispatched query must succeed");

        assert_eq!(recorded.calls.load(Ordering::SeqCst), 1, "{case}");
        assert_eq!(
            *recorded.mode.lock().unwrap(),
            Some(FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE.to_string()),
            "{case}: the request must carry the exact sequence_range mode"
        );
        assert_eq!(
            *recorded.lower.lock().unwrap(),
            Some(serde_json::json!({"1": 10, "2": 20}).to_string()),
            "{case}: the request must read from the checkpoint map"
        );
        assert_eq!(
            *recorded.upper.lock().unwrap(),
            Some(
                high.iter()
                    .map(|(region, seq)| (*region, *seq))
                    .collect::<HashMap<_, _>>()
            ),
            "{case}: the request must bind the fence as snapshot upper bounds"
        );

        let recorded_plans = recording.plans.lock().unwrap();
        let merge_plan = recorded_plans
            .first()
            .expect("the execution hook must see the dispatched plan")
            .to_string();
        assert!(
            merge_plan.contains("Left Join"),
            "{case}: the dispatched plan must be the delta-sink merge rewrite:\n{merge_plan}"
        );

        let state = task.state.read().unwrap();
        assert_eq!(
            state.checkpoints(),
            &BTreeMap::from(checkpoints),
            "{case}: the raw executor must leave checkpoint advancement to its caller"
        );
        assert_eq!(
            state.checkpoint_mode(),
            CheckpointMode::Incremental,
            "{case}: the raw executor must not change the checkpoint mode"
        );
    }
}

/// Invalid flow state and invalid lower/upper cursors are rejected as invalid
/// queries before any dispatch or state write.
#[tokio::test]
async fn test_fenced_incremental_delta_rejects_invalid_state_or_bounds() {
    struct Case {
        name: &'static str,
        reason: &'static str,
        setup: fn(&mut TaskState),
        high: BTreeMap<u64, u64>,
    }

    let cases = [
        Case {
            name: "full snapshot mode",
            reason: "requires an enabled incremental flow",
            setup: |state| {
                state.advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));
                state.mark_full_snapshot();
            },
            high: BTreeMap::from([(1_u64, 20_u64)]),
        },
        Case {
            name: "incremental disabled",
            reason: "requires an enabled incremental flow",
            setup: |state| {
                state.advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));
                state.disable_incremental();
            },
            high: BTreeMap::from([(1_u64, 20_u64)]),
        },
        Case {
            name: "empty checkpoints",
            reason: "must extend the checkpoint bounds",
            setup: |state| state.advance_checkpoints(HashMap::new()),
            high: BTreeMap::from([(1_u64, 10_u64)]),
        },
        Case {
            name: "empty high",
            reason: "must extend the checkpoint bounds",
            setup: |state| state.advance_checkpoints(HashMap::from([(1_u64, 10_u64)])),
            high: BTreeMap::new(),
        },
        Case {
            name: "missing region",
            reason: "must extend the checkpoint bounds",
            setup: |state| {
                state.advance_checkpoints(HashMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]))
            },
            high: BTreeMap::from([(1_u64, 20_u64)]),
        },
        Case {
            name: "extra region",
            reason: "must extend the checkpoint bounds",
            setup: |state| state.advance_checkpoints(HashMap::from([(1_u64, 10_u64)])),
            high: BTreeMap::from([(1_u64, 20_u64), (2_u64, 20_u64)]),
        },
        Case {
            name: "backward high",
            reason: "must extend the checkpoint bounds",
            setup: |state| {
                state.advance_checkpoints(HashMap::from([(1_u64, 10_u64), (2_u64, 20_u64)]))
            },
            high: BTreeMap::from([(1_u64, 9_u64), (2_u64, 20_u64)]),
        },
    ];

    for case in cases {
        let TestTaskParts {
            task,
            query_engine,
            plan,
            ..
        } = new_fenced_incremental_test_task().await;
        (case.setup)(&mut task.state.write().unwrap());
        let checkpoints_before = task.state.read().unwrap().checkpoints().clone();
        let mode_before = task.state.read().unwrap().checkpoint_mode();

        let recorded = Arc::new(FencedIncrementalHandler::default());
        let (frontend, _handler) = fenced_incremental_frontend(&recorded);
        let result = task
            .execute_plan_unlocked(
                &query_engine,
                &frontend,
                &plan,
                &DirtyRestore::Unscoped(dirty_marker()),
                &QueryCoverage::FencedIncrementalDelta {
                    high: case.high.clone(),
                },
            )
            .await;
        let err = match result {
            Ok(_) => panic!(
                "{}: an invalid fence must be rejected before dispatch",
                case.name
            ),
            Err(err) => err,
        };

        assert!(
            matches!(err, Error::InvalidQuery { .. }),
            "{}: expected an invalid query, got {err:?}",
            case.name
        );
        assert!(
            err.to_string().contains(case.reason),
            "{}: expected {:?} in {err}",
            case.name,
            case.reason
        );
        assert_eq!(
            recorded.calls.load(Ordering::SeqCst),
            0,
            "{}: an invalid fence must not dispatch a query",
            case.name
        );
        let state = task.state.read().unwrap();
        assert_eq!(
            state.checkpoints(),
            &checkpoints_before,
            "{}: an invalid fence must not write checkpoints",
            case.name
        );
        assert_eq!(
            state.checkpoint_mode(),
            mode_before,
            "{}: an invalid fence must not change the checkpoint mode",
            case.name
        );
    }
}

/// Sources that cannot prove an exact sequence range — present but incapable, or
/// not resolvable at all — never fall back to `memtable_only`: the emitted
/// extensions fail the exact-mode guard and nothing is dispatched. Each case
/// degrades exactly one source, so no capability-loop ordering can mask it.
#[tokio::test]
async fn test_fenced_incremental_delta_requires_sequence_range_mode_before_dispatch() {
    for (case, incapable_source, missing_source) in [
        ("incapable source", true, false),
        ("unresolvable source", false, true),
    ] {
        let TestTaskParts {
            mut task,
            query_engine,
            ..
        } = new_fenced_incremental_test_task().await;
        assert!(
            !task.config.exact_sequence_range_required,
            "{case}: the exact read requirement must not depend on the config flag"
        );
        let plan_info =
            seed_fenced_incremental_plan(&task, &query_engine, HashMap::from([(1_u64, 10_u64)]))
                .await;

        if incapable_source {
            // A present but non-mito source cannot prove `preserve_row_sequence`.
            configure_source_capability(&query_engine, "file", true).await;
        }
        if missing_source {
            // An unresolvable source makes the capability lookup fail, which the
            // builder treats as incapable when exact reads are not required.
            Arc::get_mut(&mut task.config)
                .expect("test task config should be uniquely owned")
                .source_table_names
                .insert([
                    DEFAULT_CATALOG_NAME.to_string(),
                    DEFAULT_SCHEMA_NAME.to_string(),
                    "missing_source".to_string(),
                ]);
        }

        let recorded = Arc::new(FencedIncrementalHandler::default());
        let (frontend, _handler) = fenced_incremental_frontend(&recorded);
        let result = task
            .execute_plan_unlocked(
                &query_engine,
                &frontend,
                &plan_info.plan,
                &plan_info.dirty_restore,
                &QueryCoverage::FencedIncrementalDelta {
                    high: BTreeMap::from([(1_u64, 20_u64)]),
                },
            )
            .await;
        let err = match result {
            Ok(_) => panic!("{case}: a non-capable source must not dispatch a fenced delta"),
            Err(err) => err,
        };
        assert!(matches!(err, Error::InvalidQuery { .. }), "{case}: {err:?}");
        assert!(err.to_string().contains("sequence_range"), "{case}: {err}");
        assert_eq!(
            recorded.calls.load(Ordering::SeqCst),
            0,
            "{case}: a non-capable source must not dispatch a query"
        );
        let state = task.state.read().unwrap();
        assert_eq!(
            state.checkpoints(),
            &BTreeMap::from([(1_u64, 10_u64)]),
            "{case}: a rejected fence must not write checkpoints"
        );
        assert_eq!(
            state.checkpoint_mode(),
            CheckpointMode::Incremental,
            "{case}: a rejected fence must not change the checkpoint mode"
        );
    }
}

/// An incremental-unsafe plan is skipped instead of degrading to an unfiltered
/// full snapshot, and the pre-existing permanent incremental disable stays.
#[tokio::test]
async fn test_fenced_incremental_delta_unsafe_plan_skips_without_full_fallback() {
    let TestTaskParts {
        task, query_engine, ..
    } = new_time_window_test_task_with_query("SELECT number FROM numbers_with_ts").await;
    configure_source_capability(&query_engine, "mito", true).await;
    register_number_only_sink(&query_engine, "missing_sink");
    let plan_info =
        seed_fenced_incremental_plan(&task, &query_engine, HashMap::from([(1_u64, 10_u64)])).await;

    let recorded = Arc::new(FencedIncrementalHandler::default());
    let (frontend, _handler) = fenced_incremental_frontend(&recorded);
    let result = task
        .execute_plan_unlocked(
            &query_engine,
            &frontend,
            &plan_info.plan,
            &plan_info.dirty_restore,
            &QueryCoverage::FencedIncrementalDelta {
                high: BTreeMap::from([(1_u64, 20_u64)]),
            },
        )
        .await
        .expect("an unsafe incremental plan must skip the round");

    assert!(
        result.is_none(),
        "an unsafe incremental plan must not dispatch anything"
    );
    assert_eq!(recorded.calls.load(Ordering::SeqCst), 0);
    let state = task.state.read().unwrap();
    assert_eq!(state.checkpoints(), &BTreeMap::from([(1_u64, 10_u64)]));
    assert_eq!(state.dirty_time_windows.len(), 1);
    // Existing behavior: an unsafe plan permanently disables incremental reads.
    assert!(state.is_incremental_disabled());
}

/// The default execution wrapper rejects a fenced incremental delta before the
/// raw executor runs, so it can neither dispatch a query nor touch checkpoints.
#[tokio::test]
async fn test_fenced_incremental_delta_default_wrapper_rejects_before_dispatch() {
    let TestTaskParts {
        task,
        query_engine,
        plan,
        ..
    } = new_fenced_incremental_test_task().await;
    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));

    let recorded = Arc::new(FencedIncrementalHandler::default());
    let (frontend, _handler) = fenced_incremental_frontend(&recorded);
    let result = task
        .execute_logical_plan_unlocked(
            &query_engine,
            &frontend,
            &plan,
            &DirtyRestore::Unscoped(dirty_marker()),
            &QueryCoverage::FencedIncrementalDelta {
                high: BTreeMap::from([(1_u64, 20_u64)]),
            },
        )
        .await;
    let err = match result {
        Ok(_) => panic!("the default wrapper must reject a fenced incremental delta"),
        Err(err) => err,
    };
    assert!(matches!(err, Error::InvalidQuery { .. }), "{err:?}");
    assert!(err.to_string().contains("raw-only"), "{err}");
    assert_eq!(
        recorded.calls.load(Ordering::SeqCst),
        0,
        "the default wrapper must reject before dispatch"
    );
    let state = task.state.read().unwrap();
    assert_eq!(state.checkpoints(), &BTreeMap::from([(1_u64, 10_u64)]));
    assert_eq!(state.checkpoint_mode(), CheckpointMode::Incremental);
}

/// A dispatched frontend error is returned to the caller without touching
/// checkpoints.
#[tokio::test]
async fn test_fenced_incremental_delta_frontend_error_leaves_checkpoints_unchanged() {
    let TestTaskParts {
        task, query_engine, ..
    } = new_fenced_incremental_test_task().await;
    let plan_info =
        seed_fenced_incremental_plan(&task, &query_engine, HashMap::from([(1_u64, 10_u64)])).await;

    let handler_invoked = Arc::new(AtomicBool::new(false));
    let handler: Arc<dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError> =
        Arc::new(ExactDeltaFailureHandler {
            invoked: handler_invoked.clone(),
        });
    let frontend_client = Arc::new(FrontendClient::from_grpc_handler(
        Arc::downgrade(&handler),
        QueryOptions::default(),
    ));

    let raw = task
        .execute_plan_unlocked(
            &query_engine,
            &frontend_client,
            &plan_info.plan,
            &plan_info.dirty_restore,
            &QueryCoverage::FencedIncrementalDelta {
                high: BTreeMap::from([(1_u64, 20_u64)]),
            },
        )
        .await
        .expect("the raw executor must return the dispatched execution result")
        .expect("the raw executor must dispatch the fenced incremental delta");
    assert!(
        raw.0.is_err(),
        "the dispatched exact delta must fail through the injected frontend handler"
    );
    assert!(handler_invoked.load(Ordering::SeqCst));

    let state = task.state.read().unwrap();
    assert_eq!(state.checkpoints(), &BTreeMap::from([(1_u64, 10_u64)]));
    assert_eq!(state.checkpoint_mode(), CheckpointMode::Incremental);
}

/// Records the request of a piece-fenced round: the extensions it carries and
/// the snapshots it states.
#[derive(Default)]
struct PieceFencedHandler {
    calls: std::sync::atomic::AtomicUsize,
    mode: std::sync::Mutex<Option<String>>,
    read_row_sequence: std::sync::Mutex<Option<String>>,
    after_seqs: std::sync::Mutex<Option<String>>,
    snapshots: std::sync::Mutex<Option<HashMap<u64, u64>>>,
}

#[async_trait::async_trait]
impl crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError for PieceFencedHandler {
    async fn do_query(
        &self,
        query: api::v1::greptime_request::Request,
        ctx: QueryContextRef,
    ) -> std::result::Result<Output, BoxedError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.mode.lock().unwrap() = ctx.extension(FLOW_INCREMENTAL_MODE).map(str::to_string);
        *self.read_row_sequence.lock().unwrap() =
            ctx.extension(FLOW_READ_ROW_SEQUENCE).map(str::to_string);
        *self.after_seqs.lock().unwrap() = ctx
            .extension(FLOW_INCREMENTAL_AFTER_SEQS)
            .map(str::to_string);
        *self.snapshots.lock().unwrap() = Some(ctx.snapshots());
        let api::v1::greptime_request::Request::Query(request) = query else {
            panic!("a piece-fenced round must issue a query request");
        };
        assert!(
            matches!(
                request.query,
                Some(api::v1::query_request::Query::InsertIntoPlan(_))
            ),
            "the rewritten delta-sink merge must dispatch as an insert plan"
        );
        Ok(Output::new_with_affected_rows(0))
    }
}

fn piece_fenced_frontend(
    recorded: &Arc<PieceFencedHandler>,
) -> (
    Arc<FrontendClient>,
    Arc<dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError>,
) {
    let handler: Arc<dyn crate::batching_mode::frontend_client::GrpcQueryHandlerWithBoxedError> =
        recorded.clone();
    let frontend = Arc::new(FrontendClient::from_grpc_handler(
        Arc::downgrade(&handler),
        QueryOptions::default(),
    ));
    (frontend, handler)
}

fn fenced_piece(
    holder: u64,
    creator: u64,
    partition_expr: Option<&str>,
    after: u64,
    until: u64,
) -> FencedPiece {
    FencedPiece {
        scanned_region: holder,
        creator,
        partition_expr: partition_expr.map(str::to_string),
        after,
        until,
    }
}

/// A fenced round dispatches the rewritten delta-sink merge under the exact sequence-range mode
/// and the pieces it froze; it states no holder snapshot and never advances the task's
/// checkpoints, and a round whose holders reported nothing is returned as a failure rather than a
/// success.
#[tokio::test]
async fn test_piece_fenced_round_dispatches_its_manifest_and_proves_nothing_alone() {
    let TestTaskParts {
        task, query_engine, ..
    } = new_fenced_incremental_test_task().await;
    let plan_info =
        seed_fenced_incremental_plan(&task, &query_engine, HashMap::from([(1_u64, 10_u64)])).await;
    let task = task.with_execution(Some(Arc::new(PlanRecordingExecution::default())));
    let recorded = Arc::new(PieceFencedHandler::default());
    let (frontend, _handler) = piece_fenced_frontend(&recorded);
    let pieces = vec![
        fenced_piece(1, 1, None, 4, 7),
        fenced_piece(2, 2, None, 0, 5),
    ];

    let raw = task
        .execute_plan_unlocked(
            &query_engine,
            &frontend,
            &plan_info.plan,
            &plan_info.dirty_restore,
            &QueryCoverage::PieceFencedIncrementalDelta {
                pieces: pieces.clone(),
            },
        )
        .await
        .expect("the raw executor must return the dispatched result");

    assert_eq!(recorded.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        recorded.mode.lock().unwrap().as_deref(),
        Some(FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE)
    );
    assert_eq!(
        recorded.read_row_sequence.lock().unwrap().as_deref(),
        Some("true")
    );
    assert_eq!(
        recorded.snapshots.lock().unwrap().clone(),
        Some(HashMap::new()),
        "a piece-fenced round states no holder snapshot: its fence is the pieces themselves"
    );
    let after_seqs: serde_json::Value =
        serde_json::from_str(recorded.after_seqs.lock().unwrap().as_deref().unwrap()).unwrap();
    assert_eq!(
        after_seqs,
        serde_json::json!({
            "1": {"version": 3, "pieces": [{"creator": 1, "expr": null, "seq": 4, "until": 7}]},
            "2": {"version": 3, "pieces": [{"creator": 2, "expr": null, "seq": 0, "until": 5}]},
        }),
        "every fenced piece is stated under the holder that reads it, with its own bounds"
    );

    let (result, _) = raw.expect("a valid manifest must be dispatched");
    let err = result.expect_err("a round whose pieces reported nothing is not a success");
    assert!(
        err.to_string()
            .contains("did not read every piece it fenced"),
        "the round must state the pieces it could not account for: {err}"
    );

    let state = task.state.read().unwrap();
    assert_eq!(state.checkpoints(), &BTreeMap::from([(1_u64, 10_u64)]));
    assert_eq!(state.checkpoint_mode(), CheckpointMode::Incremental);
}

/// The manifest a round states files each piece under the holder that reads it, with the range
/// fenced for it. Two holders of one piece each state their own entry, and an empty piece keeps
/// `until == after` instead of becoming an open scan.
#[tokio::test]
async fn test_piece_fenced_extensions_state_each_holders_pieces() {
    let TestTaskParts { task, .. } = new_fenced_incremental_test_task().await;
    let pieces = vec![
        fenced_piece(1, 9, Some("lo"), 10, 20),
        fenced_piece(2, 9, Some("lo"), 10, 20),
        fenced_piece(1, 9, Some("hi"), 20, 45),
        fenced_piece(3, 8, None, 7, 7),
    ];

    let extensions = task
        .build_piece_fenced_extensions(&pieces)
        .await
        .unwrap()
        .expect("a fenced manifest with a capable source must be built");

    let by_key = extensions
        .iter()
        .map(|(key, value)| (*key, value.as_str()))
        .collect::<HashMap<_, _>>();
    assert_eq!(
        by_key.get(FLOW_INCREMENTAL_MODE).copied(),
        Some(FLOW_INCREMENTAL_MODE_SEQUENCE_RANGE)
    );
    assert_eq!(by_key.get(FLOW_READ_ROW_SEQUENCE).copied(), Some("true"));
    assert!(by_key.contains_key(FLOW_INCREMENTAL_AFTER_SEQS));
    let after_seqs: serde_json::Value =
        serde_json::from_str(by_key[FLOW_INCREMENTAL_AFTER_SEQS]).unwrap();
    assert_eq!(
        after_seqs["1"]["pieces"],
        serde_json::json!([
            {"creator": 9, "expr": "lo", "seq": 10, "until": 20},
            {"creator": 9, "expr": "hi", "seq": 20, "until": 45},
        ]),
        "the first holder states the two pieces of creator 9 it is fenced to, once each"
    );
    assert_eq!(
        after_seqs["2"]["pieces"],
        serde_json::json!([{"creator": 9, "expr": "lo", "seq": 10, "until": 20}]),
        "the second holder states its own copy of the piece, under its own entry"
    );
    assert_eq!(
        after_seqs["3"]["pieces"],
        serde_json::json!([{"creator": 8, "expr": null, "seq": 7, "until": 7}]),
        "an empty piece keeps its empty range"
    );
}

/// A piece stated with two different ranges, and a whole-domain piece beside a finer one of the
/// same creator, cannot be read without dropping rows: both are refused before dispatch.
#[tokio::test]
async fn test_piece_fenced_extensions_refuse_conflicting_manifests() {
    let TestTaskParts { task, .. } = new_fenced_incremental_test_task().await;

    let different_ranges = vec![
        fenced_piece(1, 9, Some("lo"), 10, 20),
        fenced_piece(2, 9, Some("lo"), 10, 25),
    ];
    let err = task
        .build_piece_fenced_extensions(&different_ranges)
        .await
        .expect_err("two ranges of one piece must be refused");
    assert!(err.to_string().contains("two different ranges"), "{err}");

    let whole_and_fine = vec![
        fenced_piece(1, 9, None, 0, 20),
        fenced_piece(2, 9, Some("lo"), 10, 20),
    ];
    let err = task
        .build_piece_fenced_extensions(&whole_and_fine)
        .await
        .expect_err("a whole-domain piece beside a finer one must be refused");
    assert!(err.to_string().contains("whole domain"), "{err}");

    assert!(
        task.build_piece_fenced_extensions(&[])
            .await
            .unwrap()
            .is_none(),
        "an empty manifest states nothing to read"
    );
}

/// A fenced round states its own pieces only: neither the checkpoints nor the previous round's
/// reported deliveries add a piece to it, and no region-level cursor replaces them.
#[tokio::test]
async fn test_piece_fenced_extensions_never_supplement_from_watermarks_or_checkpoints() {
    struct ReportedExecution(Vec<PieceWatermark>);

    #[async_trait::async_trait]
    impl crate::BatchingExecution for ReportedExecution {
        async fn execute_once(
            self: Arc<Self>,
            _guard: BatchingExecutionGuard,
            _task: &BatchingTask,
            _engine: &QueryEngineRef,
            _frontend: &Arc<FrontendClient>,
            _max_window_cnt: Option<usize>,
        ) -> ExecuteOnceOutcome {
            ExecuteOnceOutcome {
                new_query: None,
                result: Ok(None),
            }
        }

        fn piece_watermarks(&self, _task: &BatchingTask) -> Option<Vec<PieceWatermark>> {
            Some(self.0.clone())
        }
    }

    let TestTaskParts { task, .. } = new_fenced_incremental_test_task().await;
    let execution = Arc::new(ReportedExecution(vec![piece(1, 7, None, 99)]));
    let task = task.with_execution(Some(execution));
    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(7_u64, 99_u64)]));

    let pieces = vec![fenced_piece(1, 3, None, 1, 2)];
    let extensions = task
        .build_piece_fenced_extensions(&pieces)
        .await
        .unwrap()
        .expect("a capable source must build the fence");
    let by_key = extensions
        .iter()
        .map(|(key, value)| (*key, value.as_str()))
        .collect::<HashMap<_, _>>();
    let after_seqs: serde_json::Value =
        serde_json::from_str(by_key[FLOW_INCREMENTAL_AFTER_SEQS]).unwrap();
    assert_eq!(
        after_seqs,
        serde_json::json!({"1": {"version": 3, "pieces": [{"creator": 3, "expr": null, "seq": 1, "until": 2}]}}),
        "only the fenced piece is stated, under the holder that reads it, with its own bounds"
    );
    assert!(
        !by_key[FLOW_INCREMENTAL_AFTER_SEQS].contains("99"),
        "a checkpoint of another region must not reach the fenced payload"
    );
}

/// A fenced round is a success only when every piece it fenced is reported read to the very bound
/// it was fenced with, and its terminal metrics are final. What a piece returned does not decide
/// it: a piece that found no row still states its bound, while a piece reported at another
/// boundary, under another expression, or by nobody leaves the round unproved however far another
/// piece went.
#[tokio::test]
async fn test_piece_fenced_round_needs_every_piece_at_its_own_bound() {
    fn ready(pieces: Vec<PieceWatermark>) -> OutputWithMetrics {
        let output = OutputWithMetrics::from_output(Output::new_with_affected_rows(0));
        output.metrics.update(Some(RecordBatchMetrics {
            piece_watermarks: pieces,
            ..Default::default()
        }));
        output.metrics.mark_ready();
        output
    }
    // One piece of the holder's own numbering and one empty piece of a foreign creator.
    let pieces = vec![
        fenced_piece(1, 1, None, 1, 4),
        fenced_piece(2, 2, Some("piece"), 0, 0),
    ];

    assert_eq!(
        BatchingTask::piece_round_failure(
            &ready(vec![piece(1, 1, None, 4), piece(2, 2, Some("piece"), 0)]),
            &pieces
        ),
        None,
        "a round that read every fenced piece to its bound is complete, even though the empty \
         piece returned no row"
    );

    let unproved =
        |reason: Option<String>| reason.expect("a round that did not prove its fence must fail");
    let missing = unproved(BatchingTask::piece_round_failure(
        &ready(vec![piece(1, 1, None, 4)]),
        &pieces,
    ));
    assert!(missing.contains("fenced with"), "{missing}");
    assert!(missing.contains("scanned_region: 2"), "{missing}");

    // A piece of the holder's own numbering that took part says nothing about its own piece of
    // another creator, and a piece below its fenced bound did not read the range above it.
    let below = unproved(BatchingTask::piece_round_failure(
        &ready(vec![piece(1, 1, None, 2), piece(2, 2, Some("piece"), 0)]),
        &pieces,
    ));
    assert!(below.contains("fenced with"), "{below}");

    // The same holder under another expression is another piece.
    let other_expression = unproved(BatchingTask::piece_round_failure(
        &ready(vec![
            piece(1, 1, Some("piece"), 4),
            piece(2, 2, Some("piece"), 0),
        ]),
        &pieces,
    ));
    assert!(
        other_expression.contains("fenced with"),
        "{other_expression}"
    );

    let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
        "number",
        CDT::uint32_datatype(),
        false,
    )]));
    let not_ready = OutputWithMetrics::from_output(Output::new_with_stream(Box::pin(
        common_recordbatch::EmptyRecordBatchStream::new(schema),
    )));
    assert_eq!(
        BatchingTask::piece_round_failure(&not_ready, &pieces),
        Some(
            "the fenced query's terminal metrics are not final, so a snapshot taken while it runs \
             cannot state that it completed"
                .to_string()
        ),
        "a heartbeat snapshot whose metrics are not final cannot state that the round completed"
    );
}

/// A manifest that states nothing, and one whose piece claims an upper bound below its own
/// cursor, dispatch nothing at all.
#[tokio::test]
async fn test_piece_fenced_round_dispatches_nothing_for_an_empty_or_backwards_manifest() {
    let TestTaskParts {
        task, query_engine, ..
    } = new_fenced_incremental_test_task().await;
    let plan_info =
        seed_fenced_incremental_plan(&task, &query_engine, HashMap::from([(1_u64, 10_u64)])).await;
    let recorded = Arc::new(PieceFencedHandler::default());
    let (frontend, _handler) = piece_fenced_frontend(&recorded);

    let empty = task
        .execute_plan_unlocked(
            &query_engine,
            &frontend,
            &plan_info.plan,
            &plan_info.dirty_restore,
            &QueryCoverage::PieceFencedIncrementalDelta { pieces: vec![] },
        )
        .await
        .expect("an empty manifest is not an error");
    assert!(empty.is_none(), "an empty manifest must execute nothing");

    let backwards = task
        .execute_plan_unlocked(
            &query_engine,
            &frontend,
            &plan_info.plan,
            &plan_info.dirty_restore,
            &QueryCoverage::PieceFencedIncrementalDelta {
                pieces: vec![fenced_piece(1, 1, None, 7, 6)],
            },
        )
        .await;
    let err = match backwards {
        Ok(_) => panic!("a backwards piece must be refused before dispatch"),
        Err(err) => err,
    };
    assert!(matches!(err, Error::InvalidQuery { .. }), "{err:?}");
    assert_eq!(
        recorded.calls.load(Ordering::SeqCst),
        0,
        "neither manifest may dispatch"
    );
}

/// The default execution wrapper rejects a piece-fenced round before the raw executor runs.
#[tokio::test]
async fn test_piece_fenced_round_default_wrapper_rejects_before_dispatch() {
    let TestTaskParts {
        task,
        query_engine,
        plan,
        ..
    } = new_fenced_incremental_test_task().await;
    task.state
        .write()
        .unwrap()
        .advance_checkpoints(HashMap::from([(1_u64, 10_u64)]));
    let recorded = Arc::new(PieceFencedHandler::default());
    let (frontend, _handler) = piece_fenced_frontend(&recorded);

    let err = task
        .execute_logical_plan_unlocked(
            &query_engine,
            &frontend,
            &plan,
            &DirtyRestore::Unscoped(dirty_marker()),
            &QueryCoverage::PieceFencedIncrementalDelta {
                pieces: vec![fenced_piece(1, 1, None, 4, 7)],
            },
        )
        .await
        .expect_err("the default wrapper must reject a raw-only fenced round");
    assert!(matches!(err, Error::InvalidQuery { .. }), "{err:?}");
    assert!(err.to_string().contains("raw-only"), "{err}");
    assert_eq!(recorded.calls.load(Ordering::SeqCst), 0);
}

/// A plan that can stop before draining every source it reads is never dispatched as a fenced
/// round: the round would otherwise succeed with a holder that was never read.
#[test]
fn test_piece_fenced_round_rejects_a_plan_that_can_stop_early() {
    use datafusion_expr::LogicalPlanBuilder;

    let empty = LogicalPlanBuilder::empty(false).build().unwrap();
    assert!(!plan_can_stop_early(&empty));

    let plan = LogicalPlanBuilder::from(empty)
        .limit(0, Some(1))
        .unwrap()
        .build()
        .unwrap();
    assert!(
        plan_can_stop_early(&plan),
        "a limit can end the plan before a source is drained"
    );
}
