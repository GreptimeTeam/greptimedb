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

use std::sync::Arc;
use std::time::Duration;

use api::v1::Rows;
use api::v1::region::{CancelCompactionRequest, region_request};
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::MemTable;
use datafusion::prelude::SessionContext;
use mito2::config::MitoConfig;
use mito2::engine::listener::EventListener;
use mito2::test_util::{
    CreateRequestBuilder, TestEnv, build_rows_for_key, flush_region, put_rows, rows_schema,
};
use servers_api::grpc::region_server::RegionServerHandler;
use store_api::compaction_task::CompactionTaskEntry;
use store_api::region_engine::RegionEngine;
use store_api::region_request::{RegionCompactRequest, RegionRequest};
use store_api::storage::RegionId;
use tokio::sync::Semaphore;

use crate::region_server::catalog::inspect::{CompactionTasksSource, InspectTable};
use crate::tests::mock_region_server;

struct MergeGate {
    entered: Semaphore,
    resume: Semaphore,
}

#[async_trait::async_trait]
impl EventListener for MergeGate {
    async fn on_compaction_unit_merge_begin(&self, _: RegionId, _: u64) {
        self.entered.add_permits(1);
        if let Ok(permit) = self.resume.acquire().await {
            permit.forget();
        }
    }
}

struct ReleaseGate(Arc<MergeGate>);
impl Drop for ReleaseGate {
    fn drop(&mut self) {
        self.0.resume.close();
    }
}

async fn query(context: &SessionContext, sql: &str) -> RecordBatch {
    let frame = context.sql(sql).await.unwrap();
    let schema = Arc::new(frame.schema().as_arrow().clone());
    let batches = frame.collect().await.unwrap();
    concat_batches(&schema, &batches).unwrap()
}

/// Ablates lazy inspection against eager snapshots under the same gated workload.
#[tokio::test]
async fn test_compaction_tasks_live_scan_and_pushdown() {
    let gate = Arc::new(MergeGate {
        entered: Semaphore::new(0),
        resume: Semaphore::new(0),
    });
    let guard = ReleaseGate(gate.clone());
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine_with(
            MitoConfig {
                max_background_compactions: 2,
                min_compaction_interval: Duration::from_secs(3600),
                ..Default::default()
            },
            None,
            Some(gate.clone()),
            None,
        )
        .await;
    let mut jobs = Vec::new();
    for table_id in [11, 12] {
        let region_id = RegionId::new(table_id, 1);
        let create = CreateRequestBuilder::new()
            .insert_option("compaction.type", "twcs")
            .insert_option("compaction.twcs.trigger_file_num", "100")
            .build();
        let schema = rows_schema(&create);
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        for _ in 0..2 {
            put_rows(
                &engine,
                region_id,
                Rows {
                    schema: schema.clone(),
                    rows: build_rows_for_key("a", 0, 10, 0),
                },
            )
            .await;
            flush_region(&engine, region_id, None).await;
        }
        let engine = engine.clone();
        jobs.push(tokio::spawn(async move {
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Compact(RegionCompactRequest {
                        options: api::v1::region::compact_request::Options::StrictWindow(
                            api::v1::region::StrictWindow {
                                window_seconds: 3600,
                            },
                        ),
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();
        }));
    }
    tokio::time::timeout(Duration::from_secs(20), gate.entered.acquire_many(2))
        .await
        .unwrap()
        .unwrap()
        .forget();
    let entries = engine.inspect_compaction_tasks(&[]).await.unwrap();
    assert_eq!(entries.len(), 2);
    for entry in &entries {
        assert_eq!(entry.state.as_ref(), "running");
        assert_eq!(entry.trigger_type.as_ref(), "manual");
        assert_eq!(entry.input_files, Some(2));
        let options: serde_json::Value = serde_json::from_str(&entry.request_options).unwrap();
        assert_eq!(options["window_seconds"], 3600);
        assert!(entry.effective_options.is_some());
    }
    let lazy = SessionContext::new();
    lazy.register_table(
        "tasks",
        Arc::new(InspectTable::new(Arc::new(CompactionTasksSource::new(
            engine.clone(),
        )))),
    )
    .unwrap();
    let eager = SessionContext::new();
    let batch = CompactionTaskEntry::to_record_batch(&entries).unwrap();
    eager
        .register_table(
            "tasks",
            Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap()),
        )
        .unwrap();
    // Repeat with identical state and workload; only the scan implementation differs.
    for _ in 0..3 {
        for sql in [
            "SELECT task_id, request_options, effective_options FROM tasks ORDER BY task_id",
            "SELECT task_id, input_time_start, input_time_end, output_time_start, output_time_end FROM tasks ORDER BY task_id",
            "SELECT task_id FROM tasks WHERE input_time_start <= CAST('1970-01-01T00:00:01Z' AS TIMESTAMP(9)) AND output_time_end > CAST('1970-01-01T00:00:01Z' AS TIMESTAMP(9)) ORDER BY task_id",
            "SELECT task_id FROM tasks WHERE output_time_end IS NULL ORDER BY task_id",
            "SELECT task_id FROM tasks WHERE table_id = 12 AND state = 'running' LIMIT 1",
            "SELECT count(*) FROM tasks WHERE table_id = 12",
            "SELECT task_id FROM tasks WHERE table_id = 99 LIMIT 1",
            "SELECT task_id FROM tasks WHERE table_id = 99 OR trigger_type = 'manual' ORDER BY task_id",
            "SELECT task_id FROM tasks WHERE length(request_options) > 2 ORDER BY task_id LIMIT 1",
            "SELECT task_id FROM tasks WHERE table_id = 12 AND length(request_options) < 2 LIMIT 1",
            "SELECT task_id FROM tasks WHERE table_id = 99 OR length(request_options) > 2 ORDER BY task_id LIMIT 1",
            "SELECT table_id FROM tasks ORDER BY table_id DESC LIMIT 1",
            "SELECT task_id FROM tasks WHERE node_id IS NULL ORDER BY task_id",
            "SELECT task_id FROM tasks LIMIT 0",
        ] {
            assert_eq!(query(&lazy, sql).await, query(&eager, sql).await, "{sql}");
        }
    }
    drop(guard);
    for job in jobs {
        tokio::time::timeout(Duration::from_secs(20), job)
            .await
            .unwrap()
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if engine
                .inspect_compaction_tasks(&[])
                .await
                .unwrap()
                .is_empty()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        query(&lazy, "SELECT task_id FROM tasks").await.num_rows(),
        0
    );
}

/// Cancels the exact observed cycle through the datanode handler and engine routing.
#[tokio::test]
async fn test_cancel_compaction_live_task() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let gate = Arc::new(MergeGate {
            entered: Semaphore::new(0),
            resume: Semaphore::new(0),
        });
        let release = ReleaseGate(gate.clone());
        let mut env = TestEnv::new().await;
        let engine = env
            .create_engine_with(
                MitoConfig {
                    min_compaction_interval: Duration::from_secs(3600),
                    ..Default::default()
                },
                None,
                Some(gate.clone()),
                None,
            )
            .await;
        let mut server = mock_region_server();
        server.register_engine(Arc::new(engine.clone()));
        let region_id = RegionId::new(13, 1);
        let create = CreateRequestBuilder::new()
            .insert_option("compaction.type", "twcs")
            .insert_option("compaction.twcs.trigger_file_num", "100")
            .build();
        let schema = rows_schema(&create);
        server
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        for _ in 0..2 {
            put_rows(
                &engine,
                region_id,
                Rows {
                    schema: schema.clone(),
                    rows: build_rows_for_key("a", 0, 10, 0),
                },
            )
            .await;
            flush_region(&engine, region_id, None).await;
        }
        let compact = {
            let engine = engine.clone();
            tokio::spawn(async move {
                engine
                    .handle_request(
                        region_id,
                        RegionRequest::Compact(RegionCompactRequest {
                            options: api::v1::region::compact_request::Options::StrictWindow(
                                api::v1::region::StrictWindow {
                                    window_seconds: 3600,
                                },
                            ),
                            ..Default::default()
                        }),
                    )
                    .await
            })
        };
        gate.entered.acquire().await.unwrap().forget();
        let tasks = engine.inspect_compaction_tasks(&[]).await.unwrap();
        assert_eq!(tasks.len(), 1);
        let task_id = tasks[0].task_id.to_string();
        for (id, expected) in [
            ("stale-task-id", 0),
            (task_id.as_str(), 1),
            (task_id.as_str(), 1),
        ] {
            let response = RegionServerHandler::handle(
                &server,
                region_request::Body::CancelCompaction(CancelCompactionRequest {
                    region_id: region_id.as_u64(),
                    task_id: id.into(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(response.affected_rows, expected);
            assert_eq!(
                response.header.unwrap().status.unwrap().status_code,
                StatusCode::Success as u32
            );
            let tasks = engine.inspect_compaction_tasks(&[]).await.unwrap();
            assert_eq!(tasks.len(), 1);
            assert_eq!(tasks[0].task_id.as_ref(), task_id);
            assert_eq!(
                tasks[0].state.as_ref(),
                if id == "stale-task-id" {
                    "running"
                } else {
                    "cancelling"
                }
            );
        }
        drop(release);
        assert!(compact.await.unwrap().is_err());
        while !engine
            .inspect_compaction_tasks(&[])
            .await
            .unwrap()
            .is_empty()
        {
            tokio::task::yield_now().await;
        }
        let response = RegionServerHandler::handle(
            &server,
            region_request::Body::CancelCompaction(CancelCompactionRequest {
                region_id: region_id.as_u64(),
                task_id,
            }),
        )
        .await
        .unwrap();
        assert_eq!(response.affected_rows, 0);
        engine.stop().await.unwrap();
    })
    .await
    .expect("datanode cancellation lifecycle did not complete");
}

#[tokio::test]
async fn test_cancel_compaction_routing_errors() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let server = mock_region_server();
        let region_id = RegionId::new(14, 1);
        let request = CancelCompactionRequest {
            region_id: region_id.as_u64(),
            task_id: "cycle-id".into(),
        };
        let error = RegionServerHandler::handle(
            &server,
            region_request::Body::CancelCompaction(request.clone()),
        )
        .await
        .unwrap_err();
        assert_eq!(error.status_code(), StatusCode::RegionNotFound);
        let error = RegionServerHandler::handle(
            &server,
            region_request::Body::CancelCompaction(CancelCompactionRequest {
                task_id: " \t".into(),
                ..request
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(error.status_code(), StatusCode::InvalidArguments);
    })
    .await
    .expect("datanode cancellation routing did not complete");
}

/// Reads the layout progress of a flushed region and its convergence after a merge.
#[tokio::test]
async fn test_compaction_progress_scan_and_pushdown() {
    use futures::StreamExt;
    use store_api::compaction_progress::{
        CompactionProgressBatchBuilder, CompactionProgressEntry, CompactionProgressKind,
        PendingReason, WindowState,
    };

    use crate::region_server::catalog::inspect::CompactionProgressSource;

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(31, 1);
    let create = CreateRequestBuilder::new()
        .insert_option("compaction.type", "twcs")
        .insert_option("compaction.twcs.trigger_file_num", "100")
        .build();
    let schema = rows_schema(&create);
    engine
        .handle_request(region_id, RegionRequest::Create(create))
        .await
        .unwrap();
    for _ in 0..2 {
        put_rows(
            &engine,
            region_id,
            Rows {
                schema: schema.clone(),
                rows: build_rows_for_key("a", 0, 10, 0),
            },
        )
        .await;
        flush_region(&engine, region_id, None).await;
    }

    let collect = |engine: &mito2::engine::MitoEngine| {
        let engine = engine.clone();
        async move {
            engine
                .scan_compaction_progress_projected(&[], 1024, None)
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
                .into_iter()
                .flatten()
                .collect::<Vec<CompactionProgressEntry>>()
        }
    };

    // Level-0 files of one window are pending until they are merged.
    let entries = collect(&engine).await;
    let samples = entries
        .iter()
        .filter(|entry| entry.kind == CompactionProgressKind::Sample)
        .collect::<Vec<_>>();
    assert_eq!(1, samples.len());
    let window = samples[0];
    assert_eq!(WindowState::Active, window.window_state);
    assert_eq!(2, window.total_files);
    assert_eq!(2, window.l0_files);
    assert_eq!(2, window.pending_files);
    assert_eq!(PendingReason::L0Merge, window.pending_reason);
    assert!(!window.converged());
    assert_eq!(0.0, window.compaction_progress());
    // A test engine has no reporting node identity.
    assert_eq!(None, window.node_id);

    engine
        .handle_request(
            region_id,
            RegionRequest::Compact(RegionCompactRequest {
                options: api::v1::region::compact_request::Options::StrictWindow(
                    api::v1::region::StrictWindow {
                        window_seconds: 3600,
                    },
                ),
                ..Default::default()
            }),
        )
        .await
        .unwrap();

    // The merged window holds one level-1 file and needs no further work.
    let entries = collect(&engine).await;
    let samples = entries
        .iter()
        .filter(|entry| entry.kind == CompactionProgressKind::Sample)
        .collect::<Vec<_>>();
    assert_eq!(1, samples.len());
    let window = samples[0];
    assert_eq!(0, window.l0_files);
    assert_eq!(0, window.pending_files);
    assert_eq!(PendingReason::None, window.pending_reason);
    assert!(window.converged());
    assert_eq!(1.0, window.compaction_progress());

    // The lazy table matches an eager snapshot of the same entries.
    let lazy = SessionContext::new();
    lazy.register_table(
        "progress",
        Arc::new(InspectTable::new(Arc::new(CompactionProgressSource::new(
            engine.clone(),
        )))),
    )
    .unwrap();
    let eager = SessionContext::new();
    let schema = CompactionProgressEntry::schema().arrow_schema().clone();
    let mut batches = Vec::new();
    let mut offset = 0;
    while offset < entries.len() {
        let end = (offset + 2).min(entries.len());
        batches.push(
            CompactionProgressBatchBuilder::new(schema.clone())
                .build(&entries[offset..end])
                .unwrap(),
        );
        offset = end;
    }
    let batch = concat_batches(&schema, &batches).unwrap();
    eager
        .register_table(
            "progress",
            Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap()),
        )
        .unwrap();
    for sql in [
        "SELECT kind, window_state, pending_reason, converged FROM progress ORDER BY kind",
        "SELECT count(*) FROM progress WHERE NOT converged",
        "SELECT kind FROM progress WHERE window_start_seconds > 0 LIMIT 1",
        "SELECT kind FROM progress WHERE window_start IS NOT NULL ORDER BY kind",
        "SELECT count(*) FROM progress LIMIT 0",
        "SELECT 1 FROM progress WHERE region_id = 0",
    ] {
        // The residual filter of a bare boolean runs after the inexact pushdown.
        let actual = query(&lazy, sql).await;
        if sql.starts_with("SELECT 1 FROM progress WHERE region_id = 0") {
            assert_eq!(0, actual.num_rows(), "{sql}");
            continue;
        }
        assert_eq!(query(&eager, sql).await, actual, "{sql}");
    }
}
