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
use std::sync::Mutex;
use std::time::Duration;

use api::v1::value::ValueData;
use api::v1::{ColumnDataType, Row, RowInsertRequest, RowInsertRequests, Rows, Value};
use catalog::memory::MemoryCatalogManager;
use catalog::{DeregisterTableRequest, RegisterTableRequest};
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnSchema as TableColumn, Schema};
use operator::batcher::DdlBatcher;
use session::context::QueryContext;
use table::dist_table::DistTable;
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
    creates: Mutex<Vec<Changes>>,
    alters: Mutex<Vec<Changes>>,
}

impl RecordingAlterer {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            catalog: MemoryCatalogManager::with_default_setup(),
            started: Notify::new(),
            release: Notify::new(),
            creates: Mutex::default(),
            alters: Mutex::default(),
        })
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
        let info = test_table_info(id, name, "public", "greptime", schema);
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
        tables: &[(&str, &[ColumnSchema])],
        _: QueryContextRef,
    ) -> Result<()> {
        let mut changes = Changes::new();
        for &(name, columns) in tables {
            if name == "first" {
                self.started.notify_one();
                self.release.notified().await;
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
        tables: &[(&str, &[String])],
        _: QueryContextRef,
    ) -> Result<()> {
        let mut changes = Changes::new();
        for &(name, columns) in tables {
            assert!(changes.insert(name.into(), columns.to_vec()).is_none());
        }
        self.record(&self.alters, changes, "ALTER failed")
    }
}

fn request(name: &str, tag: &str) -> RowInsertRequests {
    let schema = [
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
    .collect();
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

#[tokio::test]
async fn test_cross_request_create_and_alter() {
    let recorder = RecordingAlterer::new();
    recorder.install("disk", &[]);
    let (mut batcher, _rx) = submission_batcher(true).await;
    let batcher = Arc::get_mut(&mut batcher).unwrap();
    batcher.catalog_manager = recorder.catalog.clone();
    batcher.ddl_batcher = DdlBatcher::try_new(
        LogicalTableDdlHandler::new(recorder.catalog.clone(), recorder.clone()),
        16,
        Duration::from_secs(1),
        batcher.shutdown.clone(),
    )
    .unwrap();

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
        let pending = inputs.map(|(name, tag)| (request(name, tag), QueryContext::arc()));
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
                SchemaChange::Alter(vec![("disk".into(), vec!["env".into()])]),
            )
            .await
            .unwrap();
    })
    .await
    .unwrap();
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
    common_telemetry::init_default_ut_logging();
    const TABLES: usize = 32;
    for merge in [false, true] {
        let recorder = RecordingAlterer::new();
        let handler = AblationHandler {
            handler: LogicalTableDdlHandler::new(recorder.catalog.clone(), recorder.clone()),
            merge,
        };
        let batcher = DdlBatcher::try_new(
            handler,
            2 * TABLES,
            Duration::from_secs(1),
            broadcast::Sender::new(1),
        )
        .unwrap();
        let mut changes = vec![SchemaChange::Create(vec![("first".into(), vec![])])];
        for i in 0..TABLES {
            let name = format!("new_{i}");
            let schema = request(&name, "host")
                .inserts
                .pop()
                .unwrap()
                .rows
                .unwrap()
                .schema;
            changes.push(SchemaChange::Create(vec![(name, schema)]));
            let name = format!("existing_{i}");
            recorder.install(&name, &[]);
            changes.push(SchemaChange::Alter(vec![(name, vec!["zone".into()])]));
        }
        let start = std::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut receivers = Vec::new();
            for (idx, change) in changes.into_iter().enumerate() {
                let (response, rx) = oneshot::channel();
                batcher
                    .submit(
                        "metrics",
                        QueryContext::arc(),
                        DdlRequest { change, response },
                    )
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
        let elapsed = start.elapsed();
        let creates = recorder.creates.lock().unwrap();
        let alters = recorder.alters.lock().unwrap();
        common_telemetry::info!(
            "merge={merge} requests={} creates={} alters={} elapsed={elapsed:?}",
            2 * TABLES + 1,
            creates.len(),
            alters.len()
        );
        assert_eq!(if merge { 2 } else { TABLES + 1 }, creates.len());
        assert_eq!(if merge { 1 } else { TABLES }, alters.len());
        assert_eq!(TABLES + 1, creates.iter().map(Changes::len).sum::<usize>());
        assert_eq!(TABLES, alters.iter().map(Changes::len).sum::<usize>());
    }
}

fn columns(tag: &str) -> Vec<ColumnSchema> {
    request("cpu", tag)
        .inserts
        .pop()
        .unwrap()
        .rows
        .unwrap()
        .schema
}

#[test]
fn test_merge_only_compatible_tags() {
    let mut schema = LogicalTableSchema::new(columns("host"));
    let zone = columns("zone");
    assert!(schema.compatible(&zone));
    schema.merge(zone);
    schema.merge(columns("host"));
    let mut expected = columns("host");
    expected.push(columns("zone").pop().unwrap());
    assert_eq!(expected, schema.columns);

    let mut different_field = columns("host");
    different_field[1].column_name = "other_value".into();
    assert!(!schema.compatible(&different_field));
    assert!(!schema.compatible(&columns("greptime_value")));
}

#[tokio::test]
async fn test_execute_separates_conflicting_creates_and_notifies_each_batch() {
    use common_error::ext::ErrorExt;

    let recorder = RecordingAlterer::new();
    recorder.install("disk", &[]);
    let handler = LogicalTableDdlHandler::new(recorder.catalog.clone(), recorder.clone());
    let create = |columns| SchemaChange::Create(vec![("cpu".into(), columns)]);
    let alter = |tag: &str| SchemaChange::Alter(vec![("disk".into(), vec![tag.into()])]);
    let mut conflicting = columns("zone");
    conflicting[1].column_name = "other_value".into();

    let mut requests = Vec::new();
    let mut enqueue = |change| {
        let (response, rx) = oneshot::channel();
        requests.push(DdlRequest { change, response });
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

#[tokio::test]
async fn test_invalid_create_name_only_rejects_its_submission() {
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;

    for invalid_first in [false, true] {
        let recorder = RecordingAlterer::new();
        let handler = LogicalTableDdlHandler::new(recorder.catalog.clone(), recorder.clone());
        let (valid, valid_result) = oneshot::channel();
        let (invalid, invalid_result) = oneshot::channel();
        let mut requests = vec![
            DdlRequest {
                change: SchemaChange::Create(vec![("cpu".into(), columns("host"))]),
                response: valid,
            },
            DdlRequest {
                change: SchemaChange::Create(vec![
                    ("cpu".into(), columns("zone")),
                    ("bad/name".into(), columns("host")),
                ]),
                response: invalid,
            },
        ];
        if invalid_first {
            requests.reverse();
        }
        handler.execute(QueryContext::arc(), requests).await;
        valid_result.await.unwrap().unwrap();
        let err = invalid_result.await.unwrap().unwrap_err();
        assert_eq!(StatusCode::InvalidArguments, err.status_code());
        assert!(err.to_string().contains("bad/name"));
        assert_eq!(
            vec![Changes::from([("cpu".into(), vec!["host".into()])])],
            *recorder.creates.lock().unwrap()
        );
    }
}
