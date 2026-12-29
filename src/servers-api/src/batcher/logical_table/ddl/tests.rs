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

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use api::v1::value::ValueData;
use api::v1::{
    ColumnDataType, ColumnSchema, Row, RowInsertRequest, RowInsertRequests, Rows, SemanticType,
    Value,
};
use catalog::memory::MemoryCatalogManager;
use catalog::{CatalogManager, DeregisterTableRequest, RegisterTableRequest};
use common_error::ext::{ErrorExt, RetryHint};
use common_query::prelude::GREPTIME_PHYSICAL_TABLE;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnSchema as TableColumn, Schema};
use operator::batcher::DdlBatcher;

use session::context::QueryContext;
use store_api::metric_engine_consts::{LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME};
use table::dist_table::DistTable;
use table::requests::SEMANTIC_METRIC_TYPE;
use table::test_util::table_info::test_table_info;
use tokio::sync::{Notify, broadcast};

use super::*;
use crate::batcher::logical_table::PendingRowsSchemaAlterer;
use crate::batcher::logical_table::submission::submission_batcher;

type Changes = BTreeMap<String, Vec<String>>;

struct RecordingAlterer {
    catalog: Arc<MemoryCatalogManager>,
    started: Notify,
    release: Notify,
    semantics: Mutex<BTreeMap<String, String>>,
    creates: Mutex<Vec<Changes>>,
    alters: Mutex<Vec<Changes>>,
}

impl RecordingAlterer {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            catalog: MemoryCatalogManager::with_default_setup(),
            started: Notify::new(),
            release: Notify::new(),
            semantics: Mutex::default(),
            creates: Mutex::default(),
            alters: Mutex::default(),
        })
    }

    fn handler(self: &Arc<Self>) -> LogicalTableDdlHandler {
        LogicalTableDdlHandler::new(self.catalog.clone(), self.clone())
    }

    fn record(
        &self,
        calls: &Mutex<Vec<Changes>>,
        changes: Changes,
        failure: &'static str,
    ) -> Result<()> {
        let rejected = changes.values().flatten().any(|tag| tag == "rejected");
        if !rejected {
            for (name, tags) in &changes {
                self.install(name, tags);
            }
        }
        calls.lock().unwrap().push(changes);
        if rejected {
            return error::InvalidPromRemoteRequestSnafu { msg: failure }.fail();
        }
        Ok(())
    }

    fn install(&self, name: &str, tags: &[String]) {
        self.install_on(name, tags, GREPTIME_PHYSICAL_TABLE);
    }

    fn install_on(&self, name: &str, tags: &[String], physical: &str) {
        let mut columns = vec![
            TableColumn::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            TableColumn::new("greptime_value", ConcreteDataType::float64_datatype(), true),
        ];
        columns.extend(
            tags.iter()
                .map(|tag| TableColumn::new(tag, ConcreteDataType::string_datatype(), true)),
        );
        let id = match name {
            "cpu" => 1,
            "disk" => 2,
            _ => 3,
        };
        let schema = Arc::new(Schema::try_new(columns).unwrap());
        let mut info = test_table_info(id, name, "public", "greptime", schema);
        info.meta.engine = METRIC_ENGINE_NAME.into();
        info.meta
            .options
            .extra_options
            .insert(LOGICAL_TABLE_METADATA_KEY.into(), physical.into());
        self.catalog
            .deregister_table_sync(DeregisterTableRequest {
                catalog: "greptime".into(),
                schema: "public".into(),
                table_name: name.into(),
            })
            .unwrap();
        self.catalog
            .register_table_sync(RegisterTableRequest {
                catalog: "greptime".into(),
                schema: "public".into(),
                table_name: name.into(),
                table_id: id,
                table: DistTable::table(Arc::new(info)),
            })
            .unwrap();
    }
}

#[async_trait]
impl PendingRowsSchemaAlterer for RecordingAlterer {
    fn auto_create_enabled(&self, _: &QueryContextRef) -> bool {
        true
    }

    async fn create_tables_if_missing_batch(
        &self,
        _: &str,
        _: &str,
        tables: &[LogicalTableCreate],
        ctx: QueryContextRef,
    ) -> Result<()> {
        assert!(ctx.extension(SEMANTIC_PER_TABLE_INDEX_KEY).is_none());
        let mut changes = Changes::new();
        for table in tables {
            let name = table.name.as_str();
            let columns = &table.columns;
            if name == "first" {
                self.started.notify_one();
                self.release.notified().await;
                if self
                    .catalog
                    .table("greptime", "public", name, None)
                    .await?
                    .is_some()
                {
                    continue;
                }
            }
            if let Some(kind) = table.semantic_options.get(SEMANTIC_METRIC_TYPE) {
                self.semantics
                    .lock()
                    .unwrap()
                    .insert(name.into(), kind.clone());
            }
            let tags = columns
                .iter()
                .filter(|c| c.semantic_type == SemanticType::Tag as i32)
                .map(|c| c.column_name.clone())
                .collect::<Vec<_>>();
            assert!(changes.insert(name.into(), tags).is_none());
        }
        self.record(&self.creates, changes, "CREATE failed")
    }

    async fn add_missing_prom_tag_columns_batch(
        &self,
        _: &str,
        _: &str,
        tables: &[LogicalTableAlter],
        ctx: QueryContextRef,
    ) -> Result<()> {
        assert!(ctx.extension(SEMANTIC_PER_TABLE_INDEX_KEY).is_none());
        let mut changes = Changes::new();
        for table in tables {
            let name = table.name.as_str();
            let columns = &table.columns;
            assert!(changes.insert(name.into(), columns.clone()).is_none());
        }
        self.record(&self.alters, changes, "ALTER failed")
    }
}

fn creates(tables: Vec<LogicalTableCreate>) -> LogicalTableChanges {
    LogicalTableChanges {
        creates: tables,
        ..Default::default()
    }
}

fn alters(tables: Vec<LogicalTableAlter>) -> LogicalTableChanges {
    LogicalTableChanges {
        alters: tables,
        ..Default::default()
    }
}

fn create_table(name: &str, columns: Vec<ColumnSchema>) -> LogicalTableCreate {
    LogicalTableCreate {
        name: name.into(),
        columns,
        ..Default::default()
    }
}

fn alter_table(name: &str, table_id: u32, tag: &str) -> LogicalTableAlter {
    LogicalTableAlter {
        name: name.into(),
        table_id,
        columns: vec![tag.into()],
    }
}

fn columns(tag: &str) -> Vec<ColumnSchema> {
    [
        (
            "greptime_timestamp",
            ColumnDataType::TimestampMillisecond,
            SemanticType::Timestamp,
        ),
        (
            "greptime_value",
            ColumnDataType::Float64,
            SemanticType::Field,
        ),
        (tag, ColumnDataType::String, SemanticType::Tag),
    ]
    .into_iter()
    .map(|(name, datatype, semantic_type)| ColumnSchema {
        column_name: name.to_string(),
        datatype: datatype as i32,
        semantic_type: semantic_type as i32,
        ..Default::default()
    })
    .collect()
}

fn request(name: &str, tag: &str) -> RowInsertRequests {
    let schema = columns(tag);
    let values = [
        ValueData::TimestampMillisecondValue(1),
        ValueData::F64Value(2.0),
        ValueData::StringValue(tag.into()),
    ]
    .into_iter()
    .map(|value| Value {
        value_data: Some(value),
    })
    .collect();
    RowInsertRequests {
        inserts: vec![RowInsertRequest {
            table_name: name.into(),
            rows: Some(Rows {
                schema,
                rows: vec![Row { values }],
            }),
        }],
    }
}

async fn recording_batcher(
    recorder: &Arc<RecordingAlterer>,
) -> Arc<LogicalTablePendingRowsBatcher> {
    let (mut shared, _rx) = submission_batcher(true).await;
    let batcher = Arc::get_mut(&mut shared).unwrap();
    batcher.catalog_manager = recorder.catalog.clone();
    batcher.ddl_batcher = DdlBatcher::try_new(
        recorder.handler(),
        16,
        Duration::from_secs(1),
        batcher.shutdown.clone(),
    )
    .unwrap();

    shared
}

#[tokio::test]
async fn test_create_race_with_another_physical_table() {
    let recorder = RecordingAlterer::new();
    let batcher = recording_batcher(&recorder).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        let input = request("first", "zone");
        let ctx = QueryContext::arc();
        let mut submit = Box::pin(batcher.build_and_align_table_batches(&input, &ctx));
        assert!(futures::poll!(&mut submit).is_pending());
        recorder.started.notified().await;
        recorder.install_on("first", &["zone".into()], "other");
        recorder.release.notify_one();
        assert_eq!(
            submit.await.err().unwrap().retry_hint(),
            RetryHint::Retryable
        );
        assert!(recorder.alters.lock().unwrap().is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn test_cross_request_create_and_alter() {
    let recorder = RecordingAlterer::new();
    recorder.install("disk", &[]);
    let batcher = recording_batcher(&recorder).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        // Poll through admission and drop the first caller while its DDL is blocked.
        {
            let first = request("first", "host");
            let ctx = QueryContext::arc();
            let mut submit = Box::pin(batcher.build_and_align_table_batches(&first, &ctx));
            assert!(futures::poll!(&mut submit).is_pending());
            recorder.started.notified().await;
        }
        let inputs = [
            ("cpu", "host"),
            ("cpu", "zone"),
            ("cpu", "host"),
            ("mem", "env"),
            ("disk", "env"),
            ("disk", "zone"),
            ("disk", "env"),
        ];
        let pending = inputs.map(|(name, tag)| {
            let kind = if name == "cpu" { "counter" } else { "gauge" };
            let mut ctx = QueryContext::with("greptime", "public");
            ctx.set_extension(
                SEMANTIC_PER_TABLE_INDEX_KEY,
                format!(r#"{{"public":{{"{name}":{{"{SEMANTIC_METRIC_TYPE}":"{kind}"}}}}}}"#),
            );
            (request(name, tag), Arc::new(ctx))
        });
        let mut submissions = pending
            .iter()
            .map(|(req, ctx)| Box::pin(batcher.build_and_align_table_batches(req, ctx)))
            .collect::<Vec<_>>();
        for submission in &mut submissions {
            assert!(futures::poll!(submission).is_pending());
        }
        recorder.release.notify_one();
        for ((name, tag), submission) in inputs.into_iter().zip(submissions) {
            let (batches, rows) = submission.await.unwrap();
            assert_eq!(1, rows);
            assert_eq!(1, batches.len());
            assert_eq!(name, batches[0].0);
            let batch = &batches[0].2.batch;
            assert_eq!(1, batch.num_rows());
            assert_eq!(0, batch.column_by_name(tag).unwrap().null_count());
        }
        // The column already exists by the time this queued ALTER runs.
        batcher
            .submit_ddl(
                &QueryContext::arc(),
                alters(vec![alter_table("disk", 2, "env")]),
            )
            .await
            .unwrap();
    })
    .await
    .unwrap();
    assert_eq!(
        *recorder.semantics.lock().unwrap(),
        BTreeMap::from([
            ("cpu".into(), "counter".into()),
            ("mem".into(), "gauge".into())
        ])
    );
    assert_eq!(
        vec![
            Changes::from([("first".into(), vec!["host".into()])]),
            Changes::from([
                ("cpu".into(), vec!["host".into(), "zone".into()]),
                ("mem".into(), vec!["env".into()])
            ]),
        ],
        *recorder.creates.lock().unwrap()
    );
    assert_eq!(
        vec![Changes::from([(
            "disk".into(),
            vec!["env".into(), "zone".into()]
        )])],
        *recorder.alters.lock().unwrap()
    );
}

// Keep scheduling, input and catalog access identical. Only vary whether
// the handler can merge requests that were queued during the first DDL.
struct AblationHandler {
    handler: LogicalTableDdlHandler,
    merge: bool,
}

#[async_trait]
impl DdlBatchHandler for AblationHandler {
    type Request = DdlRequest;

    async fn execute(&self, ctx: QueryContextRef, requests: Vec<DdlRequest>) {
        if self.merge {
            self.handler.execute(ctx, requests).await;
        } else {
            for request in requests {
                self.handler.execute(ctx.clone(), vec![request]).await;
            }
        }
    }
}

#[tokio::test]
async fn test_ddl_batching_ablation() {
    const TABLES: usize = 32;
    for merge in [false, true] {
        let recorder = RecordingAlterer::new();
        let handler = AblationHandler {
            handler: recorder.handler(),
            merge,
        };
        let batcher = DdlBatcher::try_new(
            handler,
            2 * TABLES,
            Duration::from_secs(1),
            broadcast::Sender::new(1),
        )
        .unwrap();
        let mut changes = vec![creates(vec![create_table("first", vec![])])];
        for i in 0..TABLES {
            let name = format!("new_{i}");
            changes.push(creates(vec![create_table(&name, columns("host"))]));
            let name = format!("existing_{i}");
            recorder.install(&name, &[]);
            changes.push(alters(vec![alter_table(&name, 3, "zone")]));
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut receivers = Vec::new();
            for (idx, change) in changes.into_iter().enumerate() {
                let (request, rx) = DdlRequest::new(change);
                batcher
                    .submit("metrics", QueryContext::arc(), request)
                    .await;
                receivers.push(rx);
                if idx == 0 {
                    recorder.started.notified().await;
                }
            }
            recorder.release.notify_one();
            for rx in receivers {
                rx.await.unwrap().unwrap();
            }
        })
        .await
        .unwrap();
        let creates = recorder.creates.lock().unwrap();
        let alters = recorder.alters.lock().unwrap();
        assert_eq!(if merge { 2 } else { TABLES + 1 }, creates.len());
        assert_eq!(if merge { 1 } else { TABLES }, alters.len());
        assert_eq!(TABLES + 1, creates.iter().map(Changes::len).sum::<usize>());
        assert_eq!(TABLES, alters.iter().map(Changes::len).sum::<usize>());
    }
}

#[tokio::test]
async fn test_execute_separates_conflicting_creates_and_notifies_each_batch() {
    let recorder = RecordingAlterer::new();
    recorder.install("disk", &[]);
    let handler = recorder.handler();
    let create = |columns| creates(vec![create_table("cpu", columns)]);
    let alter = |tag: &str| alters(vec![alter_table("disk", 2, tag)]);
    let mut conflicting = columns("zone");
    conflicting[1].column_name = "other_value".into();

    let mut requests = Vec::new();
    let mut enqueue = |change| {
        let (request, rx) = DdlRequest::new(change);
        requests.push(request);
        rx
    };
    drop(enqueue(create(columns("host"))));
    let first = enqueue(create(columns("host")));
    let second = enqueue(create(columns("rejected")));
    let third = enqueue(create(conflicting));
    let fourth = enqueue(alter("env"));
    let fifth = enqueue(alter("rejected"));

    handler.execute(QueryContext::arc(), requests).await;
    assert_eq!(
        vec![
            Changes::from([("cpu".into(), vec!["host".into(), "rejected".into()])]),
            Changes::from([("cpu".into(), vec!["zone".into()])]),
        ],
        *recorder.creates.lock().unwrap()
    );
    assert_eq!(
        vec![Changes::from([(
            "disk".into(),
            vec!["env".into(), "rejected".into()]
        )])],
        *recorder.alters.lock().unwrap()
    );
    third.await.unwrap().unwrap();
    for (waiters, msg) in [
        ([first, second], "CREATE failed"),
        ([fourth, fifth], "ALTER failed"),
    ] {
        let expected = error::InvalidPromRemoteRequestSnafu { msg }.build();
        for rx in waiters {
            let err = rx
                .await
                .unwrap()
                .context(error::LogicalTableDdlSnafu)
                .unwrap_err();
            assert_eq!(expected.status_code(), err.status_code());
            assert_eq!(expected.retry_hint(), err.retry_hint());
            assert!(err.to_string().contains(msg));
        }
    }
}

async fn assert_invalid_submission_isolated(
    recorder: &Arc<RecordingAlterer>,
    valid: LogicalTableChanges,
    invalid: LogicalTableChanges,
    invalid_name: &str,
    invalid_first: bool,
) {
    use common_error::status_code::StatusCode;

    let (valid, valid_result) = DdlRequest::new(valid);
    let (invalid, invalid_result) = DdlRequest::new(invalid);
    let mut requests = vec![valid, invalid];
    if invalid_first {
        requests.reverse();
    }
    recorder
        .handler()
        .execute(QueryContext::arc(), requests)
        .await;
    valid_result.await.unwrap().unwrap();
    let err = invalid_result.await.unwrap().unwrap_err();
    assert_eq!(StatusCode::InvalidArguments, err.status_code());
    assert!(err.to_string().contains(invalid_name));
}

#[tokio::test]
async fn test_invalid_create_only_rejects_its_submission() {
    for (first_table, table, tag, invalid_name) in [
        ("cpu", "bad/name", "host", "bad/name"),
        ("disk", "cpu", "__tsid", "__tsid"),
        ("disk", "cpu", "__table_id", "__table_id"),
    ] {
        for invalid_first in [false, true] {
            let recorder = RecordingAlterer::new();
            let valid = creates(vec![create_table("cpu", columns("host"))]);
            let invalid = creates(vec![
                create_table(first_table, columns("zone")),
                create_table(table, columns(tag)),
            ]);
            assert_invalid_submission_isolated(
                &recorder,
                valid,
                invalid,
                invalid_name,
                invalid_first,
            )
            .await;
            assert_eq!(
                *recorder.creates.lock().unwrap(),
                [Changes::from([("cpu".into(), vec!["host".into()])])]
            );
        }
    }
}

#[tokio::test]
async fn test_reserved_tag_only_rejects_its_alter_submission() {
    for tag in ["__tsid", "__table_id"] {
        for invalid_first in [false, true] {
            let recorder = RecordingAlterer::new();
            recorder.install("cpu", &[]);
            recorder.install("disk", &[]);
            let valid = alters(vec![alter_table("cpu", 1, "zone")]);
            let invalid = alters(vec![
                alter_table("disk", 2, "host"),
                alter_table("cpu", 1, tag),
            ]);
            assert_invalid_submission_isolated(&recorder, valid, invalid, tag, invalid_first).await;
            assert_eq!(
                *recorder.alters.lock().unwrap(),
                [Changes::from([("cpu".into(), vec!["zone".into()])])]
            );
        }
    }
}

#[tokio::test]
async fn test_stale_alter_rejects_only_its_submission() {
    let recorder = RecordingAlterer::new();
    recorder.install("disk", &[]);
    recorder.install("cpu", &[]);
    recorder.install_on("other", &[], "another_physical_table");
    let handler = recorder.handler();
    let (valid, result) = DdlRequest::new(alters(vec![alter_table("disk", 2, "host")]));
    let mut requests = vec![valid];
    let mut rejected = Vec::new();
    for (name, id) in [("missing", 3), ("cpu", 42), ("other", 3)] {
        let (request, rx) = DdlRequest::new(alters(vec![
            alter_table("disk", 2, "unrelated"),
            alter_table(name, id, "zone"),
        ]));
        requests.push(request);
        rejected.push(rx);
    }
    handler.execute(QueryContext::arc(), requests).await;
    result.await.unwrap().unwrap();
    for rx in rejected {
        let err = rx.await.unwrap().unwrap_err();
        assert_eq!(err.retry_hint(), RetryHint::Retryable);
    }
    assert_eq!(
        *recorder.alters.lock().unwrap(),
        [Changes::from([("disk".into(), vec!["host".into()])])]
    );
}

#[tokio::test]
async fn test_same_table_conflicting_semantics_split_creates() {
    let recorder = RecordingAlterer::new();
    let handler = recorder.handler();
    let mut submissions = Vec::new();
    let mut replies = Vec::new();
    for kind in ["counter", "counter", "gauge"] {
        let mut table = create_table("cpu", columns("host"));
        table
            .semantic_options
            .insert(SEMANTIC_METRIC_TYPE.into(), kind.into());
        let (request, rx) = DdlRequest::new(creates(vec![table]));
        submissions.push(request);
        replies.push(rx);
    }
    handler.execute(QueryContext::arc(), submissions).await;
    for rx in replies {
        rx.await.unwrap().unwrap();
    }
    assert_eq!(recorder.creates.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn test_alignment_rejects_stale_schema_and_wrong_physical_table() {
    let recorder = RecordingAlterer::new();
    recorder.install("cpu", &[]);
    let table = recorder
        .catalog
        .table("greptime", "public", "cpu", None)
        .await
        .unwrap()
        .unwrap();
    let input = request("cpu", "zone");
    let rows = input.inserts[0].rows.as_ref().unwrap();
    let schemas = HashMap::from([("cpu".into(), table.table_info().into())]);
    let result = LogicalTablePendingRowsBatcher::build_aligned_batches(&[("cpu", rows)], &schemas);
    assert_eq!(result.err().unwrap().retry_hint(), RetryHint::Retryable);

    let (mut batcher, _rx) = submission_batcher(true).await;
    let batcher = Arc::get_mut(&mut batcher).unwrap();
    batcher.catalog_manager = recorder.catalog.clone();
    let ctx = QueryContext::arc();
    assert!(
        batcher
            .accepts_bulk_destinations(std::iter::once((&ctx, &input)))
            .await
    );
    recorder.install_on("cpu", &["zone".into()], "other");
    assert!(
        !batcher
            .accepts_bulk_destinations(std::iter::once((&ctx, &input)))
            .await
    );
    let result = batcher.build_and_align_table_batches(&input, &ctx).await;
    assert_eq!(result.err().unwrap().retry_hint(), RetryHint::Retryable);
}

#[tokio::test]
async fn test_create_winner_reconciles_tags_after_caller_cancellation() {
    let recorder = RecordingAlterer::new();
    recorder.install("disk", &[]);
    let handler = recorder.handler();
    let (cancelled, rx) = DdlRequest::new(LogicalTableChanges {
        creates: vec![create_table("first", columns("zone"))],
        alters: vec![alter_table("disk", 2, "env")],
    });
    drop(rx);
    let (ready, ready_rx) = DdlRequest::new(creates(vec![create_table("first", columns("host"))]));
    let (other, other_rx) = DdlRequest::new(creates(vec![create_table("cpu", columns("host"))]));

    // A concurrent creator only installed host. The cancelled submission still
    // owns its follow-up ALTER and its pre-existing disk requirement.
    recorder.install("first", &["host".into()]);
    recorder.release.notify_one();
    handler
        .execute(QueryContext::arc(), vec![cancelled, ready, other])
        .await;

    assert_eq!(
        *recorder.alters.lock().unwrap(),
        [Changes::from([
            ("disk".into(), vec!["env".into()]),
            ("first".into(), vec!["zone".into()]),
        ])]
    );
    for (rx, name) in [(ready_rx, "first"), (other_rx, "cpu")] {
        let tables = rx.await.unwrap().unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0].name, name);
    }
}

#[tokio::test]
async fn test_wrong_parent_does_not_contribute_deferred_alters() {
    let recorder = RecordingAlterer::new();
    recorder.install_on("first", &[], "other");
    recorder.install("disk", &[]);
    recorder.release.notify_one();
    let (stale, stale_rx) = DdlRequest::new(LogicalTableChanges {
        creates: vec![create_table("first", columns("zone"))],
        alters: vec![alter_table("disk", 2, "unrelated")],
    });
    let (valid, valid_rx) = DdlRequest::new(LogicalTableChanges {
        creates: vec![create_table("cpu", columns("host"))],
        alters: vec![alter_table("disk", 2, "env")],
    });
    recorder
        .handler()
        .execute(QueryContext::arc(), vec![stale, valid])
        .await;

    assert_eq!(
        stale_rx.await.unwrap().unwrap_err().retry_hint(),
        RetryHint::Retryable
    );
    let tables = valid_rx.await.unwrap().unwrap();
    assert_eq!(
        tables.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        ["cpu", "disk"]
    );
    assert_eq!(
        *recorder.alters.lock().unwrap(),
        [Changes::from([("disk".into(), vec!["env".into()])])]
    );
}

#[tokio::test]
async fn test_failed_create_keeps_unrelated_alters_independent() {
    let recorder = RecordingAlterer::new();
    recorder.install("disk", &[]);
    let (failed, failed_rx) = DdlRequest::new(LogicalTableChanges {
        creates: vec![create_table("cpu", columns("rejected"))],
        alters: vec![alter_table("disk", 2, "unrelated")],
    });
    let (valid, valid_rx) = DdlRequest::new(alters(vec![alter_table("disk", 2, "env")]));
    recorder
        .handler()
        .execute(QueryContext::arc(), vec![failed, valid])
        .await;
    assert!(
        failed_rx
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("CREATE failed")
    );
    let tables = valid_rx.await.unwrap().unwrap();
    assert_eq!(tables.len(), 1);
    assert!(tables[0].meta.schema.contains_column("env"));
    assert_eq!(
        *recorder.alters.lock().unwrap(),
        [Changes::from([("disk".into(), vec!["env".into()])])]
    );
}

#[tokio::test]
async fn test_direct_and_follow_up_alters_fail_independently() {
    for fail_direct in [true, false] {
        let recorder = RecordingAlterer::new();
        recorder.install("cpu", &[]);
        recorder.install("disk", &[]);
        let batcher = recording_batcher(&recorder).await;
        let ctx = QueryContext::arc();
        let first = request("first", "host");
        let direct = request("disk", if fail_direct { "rejected" } else { "host" });
        let mut mixed = request("mem", "host");
        mixed
            .inserts
            .extend(request("cpu", if fail_direct { "zone" } else { "rejected" }).inserts);
        tokio::time::timeout(Duration::from_secs(5), async {
            let gate = batcher.build_and_align_table_batches(&first, &ctx);
            let direct = batcher.build_and_align_table_batches(&direct, &ctx);
            let mixed = batcher.build_and_align_table_batches(&mixed, &ctx);
            tokio::pin!(gate, direct, mixed);
            assert!(futures::poll!(&mut gate).is_pending());
            recorder.started.notified().await;
            assert!(futures::poll!(&mut direct).is_pending());
            assert!(futures::poll!(&mut mixed).is_pending());
            recorder.release.notify_one();
            let (gate, direct, mixed) = tokio::join!(gate, direct, mixed);
            gate.unwrap();
            assert_eq!(direct.is_err(), fail_direct);
            assert_eq!(mixed.is_err(), !fail_direct);
            let (success, failed) = if fail_direct {
                (mixed, direct)
            } else {
                (direct, mixed)
            };
            let (_, rows) = success.unwrap();
            assert_eq!(rows, if fail_direct { 2 } else { 1 });
            assert!(failed.err().unwrap().to_string().contains("ALTER failed"));
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn test_duplicate_table_rejected_before_ddl() {
    let recorder = RecordingAlterer::new();
    let batcher = recording_batcher(&recorder).await;
    let mut input = request("cpu", "host");
    input.inserts.extend(request("cpu", "zone").inserts);
    let result = batcher
        .build_and_align_table_batches(&input, &QueryContext::arc())
        .await;
    assert!(matches!(
        result,
        Err(Error::InvalidPromRemoteRequest { .. })
    ));
    assert!(recorder.creates.lock().unwrap().is_empty());
    assert!(recorder.alters.lock().unwrap().is_empty());
}
