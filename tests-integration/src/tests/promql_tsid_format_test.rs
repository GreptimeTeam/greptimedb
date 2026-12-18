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

//! Narthex series ids as the query and the write paths name them.
//!
//! A Narthex physical table hashes its series ids with XXH3-128 while every other format keeps
//! FxHash, so two label sets whose ids collide under one hash stay two series under the other.
//! A statement over a Narthex table takes the native route unless legacy is explicitly requested.

use std::sync::Arc;
use std::time::Duration;

use common_query::OutputData;
use common_recordbatch::util::collect_batches;
use datatypes::arrow::array::{
    Array, ArrayRef, Float64Array, StringArray, TimestampMillisecondArray, UInt64Array,
};
use datatypes::arrow::compute::cast;
use datatypes::arrow::datatypes::DataType;
use datatypes::arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use datatypes::arrow::record_batch::RecordBatch;
use frontend::instance::Instance;
use futures::SinkExt;
use query::promql::planner::NATIVE_PROMQL_EXTENSION_KEY;
use servers::query_handler::sql::SqlQueryHandler;
use session::context::QueryContext;
use tokio_postgres::NoTls;

use crate::standalone::GreptimeDbStandaloneBuilder;
use crate::test_util::{StorageType, setup_pg_server};

async fn run_sql(instance: &Arc<Instance>, sql: &str) {
    for output in instance.do_query(sql, QueryContext::arc()).await {
        output.unwrap();
    }
}

/// Creates a physical metric table whose data regions store `sst_format`.
async fn create_physical_table(instance: &Arc<Instance>, physical: &str, sst_format: Option<&str>) {
    let format = sst_format
        .map(|format| format!(", 'sst_format' = '{format}'"))
        .unwrap_or_default();
    run_sql(
        instance,
        &format!(
            "CREATE TABLE {physical} (ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE=metric \
             WITH ('physical_metric_table' = 'true'{format})"
        ),
    )
    .await;
}

/// Creates one logical metric table with the `host` label and one float value over `physical`.
async fn create_logical_table(instance: &Arc<Instance>, physical: &str, logical: &str) {
    run_sql(
        instance,
        &format!(
            "CREATE TABLE {logical} (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING, \
             PRIMARY KEY(host)) ENGINE=metric WITH ('on_physical_table' = '{physical}')"
        ),
    )
    .await;
}

/// The record batches a single SQL statement answers.
async fn query_batches(
    instance: &Arc<Instance>,
    sql: &str,
    context: Arc<QueryContext>,
) -> common_recordbatch::RecordBatches {
    let mut outputs = instance.do_query(sql, context).await;
    assert_eq!(1, outputs.len(), "{sql}");
    match outputs.remove(0).unwrap().data {
        OutputData::Stream(stream) => collect_batches(stream).await.unwrap(),
        OutputData::RecordBatches(batches) => batches,
        _ => panic!("{sql}: answers record batches"),
    }
}

/// The context of a `TQL EVAL` on the route `native` selects, or the default route when `None`.
fn tql_context(native: Option<bool>) -> Arc<QueryContext> {
    let mut context = QueryContext::with_db_name(None);
    if let Some(native) = native {
        context.set_extension(NATIVE_PROMQL_EXTENSION_KEY, native.to_string());
    }
    Arc::new(context)
}

/// The `(host, value)` samples a `TQL EVAL` of `expr` on the route `native` selects, or on the
/// default route when `None`, sorted by `host`.
async fn eval_series(
    instance: &Arc<Instance>,
    expr: &str,
    native: Option<bool>,
) -> Vec<(String, f64)> {
    let sql = format!("TQL EVAL (0, 0, '1s') {expr}");
    let batches = query_batches(instance, &sql, tql_context(native)).await;
    let mut rows = Vec::new();
    for batch in batches.iter() {
        let values = batch
            .columns()
            .iter()
            .filter(|column| column.data_type() == &DataType::Float64)
            .collect::<Vec<_>>();
        assert_eq!(
            1,
            values.len(),
            "{expr}: expected one Float64 value column, got {:?}",
            batch.schema
        );
        let values = values[0].as_any().downcast_ref::<Float64Array>().unwrap();
        let host = batch
            .column_by_name("host")
            .unwrap_or_else(|| panic!("{expr}: the answer carries the label it matched on"));
        let host = cast(host.as_ref(), &DataType::Utf8).unwrap();
        let host = host.as_any().downcast_ref::<StringArray>().unwrap();
        for row in 0..batch.num_rows() {
            rows.push((host.value(row).to_string(), values.value(row)));
        }
    }
    rows.sort_by(|left, right| left.0.cmp(&right.0));
    rows
}

/// The text `TQL EXPLAIN (0, 0, '1s') {expr}` prints on the default route.
async fn eval_explain(instance: &Arc<Instance>, expr: &str) -> String {
    let sql = format!("TQL EXPLAIN (0, 0, '1s') {expr}");
    query_batches(instance, &sql, QueryContext::arc())
        .await
        .pretty_print()
        .unwrap()
}

/// The error `expr` reports on the route `native` selects, or on the default route when `None`.
async fn eval_error(instance: &Arc<Instance>, expr: &str, native: Option<bool>) -> String {
    let sql = format!("TQL EVAL (0, 0, '1s') {expr}");
    let mut outputs = instance.do_query(&sql, tql_context(native)).await;
    assert_eq!(1, outputs.len(), "{expr}");
    match outputs.remove(0) {
        Ok(output) => match output.data {
            OutputData::Stream(stream) => match collect_batches(stream).await {
                Ok(_) => panic!("{expr}: expected an error, got an answer"),
                Err(error) => error.to_string(),
            },
            OutputData::RecordBatches(_) => panic!("{expr}: expected an error, got an answer"),
            _ => panic!("{expr}: TQL EVAL answers record batches"),
        },
        Err(error) => format!("{error:?}"),
    }
}

/// Asserts direct and mixed TQL refuses `narthex_guard` on the explicit legacy route.
async fn assert_narthex_guard_refuses(instance: &Arc<Instance>, stage: &str) {
    for expr in [
        "narthex_guard",
        "narthex_guard + flat_guard",
        "flat_guard + narthex_guard",
    ] {
        let error = eval_error(instance, expr, Some(false)).await;
        let lower = error.to_lowercase();
        assert!(
            lower.contains("narthex") && lower.contains("native promql"),
            "{stage}: {expr} (explicit legacy): expected the error to name Narthex and Native \
             PromQL, got: {error}"
        );
    }
}

/// Asserts the default route answers `narthex_guard` alone and beside `flat_guard` in either
/// order, plans a pure Narthex metric natively, and leaves a pure flat metric unupgraded.
async fn assert_default_route_answers_narthex(instance: &Arc<Instance>, stage: &str) {
    assert_eq!(
        vec![("host1".to_string(), 1.0)],
        eval_series(instance, "narthex_guard", None).await,
        "{stage}: the default route must answer a pure Narthex metric"
    );
    for expr in ["narthex_guard + flat_guard", "flat_guard + narthex_guard"] {
        assert_eq!(
            vec![("host1".to_string(), 3.0)],
            eval_series(instance, expr, None).await,
            "{stage}: {expr} on the default route must answer both values under the host label"
        );
    }
    assert!(
        eval_explain(instance, "narthex_guard")
            .await
            .contains("FusedSeries"),
        "{stage}: the default route must plan a pure Narthex metric natively"
    );
    assert!(
        !eval_explain(instance, "flat_guard")
            .await
            .contains("FusedSeries"),
        "{stage}: the default route must not upgrade a pure flat metric"
    );
}

/// Asserts the routes, SQL, explicit native, and default alias over `narthex_guard` and
/// `flat_guard`.
async fn assert_guard_routes(instance: &Arc<Instance>, stage: &str) {
    assert_narthex_guard_refuses(instance, stage).await;
    assert_default_route_answers_narthex(instance, stage).await;
    for (native, route) in [(None, "default"), (Some(false), "legacy")] {
        assert_eq!(
            vec![("host1".to_string(), 2.0)],
            eval_series(instance, "flat_guard", native).await,
            "{stage}: {route} TQL must read a plain metric"
        );
    }
    for (table, value) in [("narthex_guard", 1.0), ("flat_guard", 2.0)] {
        assert_eq!(
            vec![("host1".to_string(), value)],
            eval_series(instance, table, Some(true)).await,
            "{stage}: native TQL must read {table}"
        );
    }
    assert_eq!(
        vec![("host1".to_string(), 1.0)],
        eval_series(instance, "narthex_guard AS v", None).await,
        "{stage}: the default route must answer an aliased Narthex metric"
    );
    assert_eq!(
        vec![("host1".to_string(), 1.0)],
        sql_host_val_rows(instance, "narthex_guard").await,
        "{stage}: ordinary SQL must read a Narthex metric"
    );
}

/// The `(host, val)` rows of `SELECT host, val FROM {table}`.
async fn sql_host_val_rows(instance: &Arc<Instance>, table: &str) -> Vec<(String, f64)> {
    let sql = format!("SELECT host, val FROM {table}");
    let batches = query_batches(instance, &sql, QueryContext::arc()).await;
    let mut rows = Vec::new();
    for batch in batches.iter() {
        let values = batch
            .column_by_name("val")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let hosts = cast(
            batch.column_by_name("host").unwrap().as_ref(),
            &DataType::Utf8,
        )
        .unwrap();
        let hosts = hosts.as_any().downcast_ref::<StringArray>().unwrap();
        for row in 0..batch.num_rows() {
            rows.push((hosts.value(row).to_string(), values.value(row)));
        }
    }
    rows
}

/// The default route answers a Narthex logical metric on the native route, alone or beside a plain
/// metric in arithmetic in either order. Explicitly requesting the legacy route refuses the
/// Narthex side with an error that names both Narthex and Native PromQL. Both hold after the
/// physical backing table is renamed. Legacy reads a plain metric, native PromQL reads both
/// formats, and ordinary SQL still reads Narthex.
#[tokio::test(flavor = "multi_thread")]
async fn legacy_tql_over_a_narthex_metric_requires_native_promql() {
    common_telemetry::init_default_ut_logging();
    let standalone = GreptimeDbStandaloneBuilder::new("promql_narthex_legacy_guard")
        .build()
        .await;
    let instance = standalone.fe_instance();
    create_physical_table(instance, "phy_narthex_guard", Some("narthex")).await;
    create_physical_table(instance, "phy_flat_guard", None).await;
    create_logical_table(instance, "phy_narthex_guard", "narthex_guard").await;
    create_logical_table(instance, "phy_flat_guard", "flat_guard").await;
    for (table, value) in [("narthex_guard", 1), ("flat_guard", 2)] {
        run_sql(
            instance,
            &format!("INSERT INTO {table} (host, ts, val) VALUES ('host1', 0, {value})"),
        )
        .await;
    }

    assert_guard_routes(instance, "before rename").await;

    run_sql(
        instance,
        "ALTER TABLE phy_narthex_guard RENAME phy_narthex_guard_renamed",
    )
    .await;

    assert_guard_routes(instance, "after rename").await;
}

/// Two label sets whose FxHash ids collide stay two series in a Narthex table, because its ids
/// come from XXH3. The ids the table stores are what separates the hashes: the labels share one
/// `__tsid` in the flat table and hold one each in the Narthex table. The `TQL EVAL` at the end
/// covers what a client reads back, not which hash stored the ids, and takes the default route.
#[tokio::test(flavor = "multi_thread")]
async fn colliding_fxhash_labels_stay_two_series_in_a_narthex_table() {
    common_telemetry::init_default_ut_logging();
    let standalone = GreptimeDbStandaloneBuilder::new("promql_tsid_format_collision")
        .build()
        .await;
    let instance = standalone.fe_instance();
    create_physical_table(instance, "phy_narthex", Some("narthex")).await;
    create_physical_table(instance, "phy_flat", None).await;
    create_logical_table(instance, "phy_narthex", "narthex_coll").await;
    create_logical_table(instance, "phy_flat", "flat_coll").await;
    for table in ["narthex_coll", "flat_coll"] {
        run_sql(
            instance,
            &format!(
                "INSERT INTO {table} (host, ts, val) VALUES \
                 ('host_000480', 0, 1), ('host_002100', 0, 2)"
            ),
        )
        .await;
    }

    assert_eq!(
        vec![
            ("host_000480".to_string(), 1.0),
            ("host_002100".to_string(), 2.0)
        ],
        eval_series(
            instance,
            "narthex_coll{host=~\"host_000480|host_002100\"}",
            None
        )
        .await,
    );

    let mut narthex_tsids = stored_tsids(instance, "phy_narthex").await;
    narthex_tsids.sort_unstable();
    narthex_tsids.dedup();
    assert_eq!(2, narthex_tsids.len(), "{narthex_tsids:?}");

    // The same two labels collide under FxHash, so the flat table holds them under one id.
    let mut flat_tsids = stored_tsids(instance, "phy_flat").await;
    flat_tsids.sort_unstable();
    flat_tsids.dedup();
    assert_eq!(1, flat_tsids.len(), "{flat_tsids:?}");
}

async fn pg_connect(port: u16) -> tokio_postgres::Client {
    let url = format!("host=127.0.0.1 port={port} dbname=public connect_timeout=5");
    let (client, connection) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    let _handle = tokio::spawn(connection);
    client
}

async fn pg_exec(client: &tokio_postgres::Client, sql: &str) {
    client.simple_query(sql).await.unwrap();
}

async fn pg_rows(client: &tokio_postgres::Client, sql: &str) -> Vec<Vec<String>> {
    client
        .simple_query(sql)
        .await
        .unwrap()
        .iter()
        .filter_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|index| row.get(index).unwrap_or_default().to_string())
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

/// One row of `host`, `val`, `ts`, encoded the way a client sends a bulk batch.
fn arrow_copy_payload(host: &str, ts: i64, value: f64) -> Vec<u8> {
    let batch = RecordBatch::try_from_iter(vec![
        ("host", Arc::new(StringArray::from(vec![host])) as ArrayRef),
        ("val", Arc::new(Float64Array::from(vec![value])) as ArrayRef),
        (
            "ts",
            Arc::new(TimestampMillisecondArray::from(vec![ts])) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut writer =
        StreamWriter::try_new_with_options(Vec::new(), &batch.schema(), IpcWriteOptions::default())
            .unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    writer.into_inner().unwrap()
}

async fn pg_copy_in(client: &tokio_postgres::Client, sql: &str, payload: Vec<u8>) -> u64 {
    let mut sink = Box::pin(client.copy_in(sql).await.unwrap());
    sink.as_mut()
        .send(bytes::Bytes::from(payload))
        .await
        .unwrap();
    sink.as_mut().finish().await.unwrap()
}

/// Every path that names a Narthex series agrees on its id: a row written through SQL, the same
/// timestamp overwritten by a pre-encoded bulk batch, and the `DELETE` that removes it. A batch
/// hashed another way lands as a second series, and a `DELETE` that recomputes another id removes
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_overwrite_and_delete_agree_on_a_narthex_series_id() {
    common_telemetry::init_default_ut_logging();
    let (_guard, server) =
        setup_pg_server(StorageType::File, "pg_tsid_narthex_write_sequence").await;
    let client = pg_connect(server.bind_addr().unwrap().port()).await;

    pg_exec(
        &client,
        "CREATE TABLE phy_narthex (ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE=metric \
         WITH ('physical_metric_table' = 'true', 'sst_format' = 'narthex')",
    )
    .await;
    pg_exec(
        &client,
        "CREATE TABLE narthex_write (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING PRIMARY KEY) \
         ENGINE=metric WITH ('on_physical_table' = 'phy_narthex')",
    )
    .await;
    pg_exec(
        &client,
        "INSERT INTO narthex_write (host, ts, val) VALUES ('host1', 0, 8)",
    )
    .await;
    pg_exec(&client, "ADMIN FLUSH_TABLE('narthex_write')").await;

    let rows = pg_copy_in(
        &client,
        "COPY narthex_write FROM STDIN WITH (FORMAT arrow)",
        arrow_copy_payload("host1", 0, 2.0),
    )
    .await;
    assert_eq!(1, rows);

    let values = pg_rows(&client, "SELECT val FROM narthex_write").await;
    assert_eq!(1, values.len(), "{values:?}");
    assert_eq!(2.0, values[0][0].parse::<f64>().unwrap());

    pg_exec(&client, "DELETE FROM narthex_write WHERE host = 'host1'").await;
    let left = pg_rows(&client, "SELECT val FROM narthex_write").await;
    assert!(left.is_empty(), "{left:?}");

    server.shutdown().await.unwrap();
}

/// The `__tsid` of every row `physical` stores.
async fn stored_tsids(instance: &Arc<Instance>, physical: &str) -> Vec<u64> {
    let sql = format!("SELECT __tsid FROM {physical}");
    let batches = query_batches(instance, &sql, QueryContext::arc()).await;
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

/// The pending-rows batcher chooses the `__tsid` hash itself, from the physical table's
/// `sst_format`, and nothing downstream re-derives it. A label set written through the batcher
/// and through SQL therefore has to land on one id, or the table stores two series for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batched_and_sql_writes_share_one_narthex_tsid() {
    use api::prom_store::remote::{Label, Sample, TimeSeries, WriteRequest};
    use axum::body::Body;
    use http::Request;
    use prost::Message;
    use servers::prom_store::snappy_compress;
    use tower::ServiceExt;

    use crate::test_util::build_test_prom_server;

    common_telemetry::init_default_ut_logging();
    let standalone = GreptimeDbStandaloneBuilder::new("promql_tsid_batched_write")
        .build()
        .await;
    let instance = standalone.fe_instance();
    // Remote write stores samples under the Prometheus column names, so the tables carry those
    // rather than the `ts`/`val` the other cases in this file use.
    run_sql(
        instance,
        "CREATE TABLE phy_narthex (greptime_timestamp TIMESTAMP TIME INDEX, greptime_value DOUBLE) \
         ENGINE=metric WITH ('physical_metric_table' = 'true', 'sst_format' = 'narthex')",
    )
    .await;
    run_sql(
        instance,
        "CREATE TABLE narthex_batched (greptime_timestamp TIMESTAMP TIME INDEX, \
         greptime_value DOUBLE, host STRING, PRIMARY KEY(host)) \
         ENGINE=metric WITH ('on_physical_table' = 'phy_narthex')",
    )
    .await;

    // Batched: a Prometheus remote write flushed by the pending-rows batcher.
    let server = build_test_prom_server(instance.clone(), true, None).build();
    let app = server.build(server.make_app()).unwrap();
    let write = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "narthex_batched".into(),
                },
                Label {
                    name: "host".into(),
                    value: "host1".into(),
                },
            ],
            samples: vec![Sample {
                timestamp: 1000,
                value: 1.0,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let response = app
        .oneshot(
            Request::post("/v1/prometheus/write?physical_table=phy_narthex")
                .header("Content-Encoding", "snappy")
                .header("Content-Type", "application/x-protobuf")
                .body(Body::from(snappy_compress(&write.encode_to_vec()).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 204);

    // Unbatched: the same label set through the ordinary insert path.
    run_sql(
        instance,
        "INSERT INTO narthex_batched (greptime_timestamp, greptime_value, host) \
         VALUES (2000, 2, 'host1')",
    )
    .await;

    let mut tsids = stored_tsids(instance, "phy_narthex").await;
    for _ in 0..100 {
        if tsids.len() >= 2 {
            break;
        }
        // The batcher flushes on its own interval, and its pending rows are invisible to a query.
        tokio::time::sleep(Duration::from_millis(50)).await;
        tsids = stored_tsids(instance, "phy_narthex").await;
    }
    tsids.sort_unstable();
    assert_eq!(
        vec![15516872822302840535, 15516872822302840535],
        tsids,
        "both writes must store the series under the Narthex id"
    );
}
