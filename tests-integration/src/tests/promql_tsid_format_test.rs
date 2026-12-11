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

//! PromQL over series whose `__tsid` comes from different storage formats.
//!
//! A Narthex physical table hashes its series ids with XXH3-128 while every other format keeps
//! FxHash, so the same label set carries two unrelated ids in the two formats. A vector-vector
//! binary operation that matches on `__tsid` therefore has to fall back to the labels when its
//! operands disagree.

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
    create_logical_table_with_labels(instance, physical, logical, "", "").await;
}

/// Creates one logical metric table with the `host` label, the extra `label_sql` labels, and one
/// float value over `physical`. `extra_key` names the extra labels, which join `host` in the
/// primary key.
async fn create_logical_table_with_labels(
    instance: &Arc<Instance>,
    physical: &str,
    logical: &str,
    label_sql: &str,
    extra_key: &str,
) {
    let key = if extra_key.is_empty() {
        "host".to_string()
    } else {
        format!("host, {extra_key}")
    };
    run_sql(
        instance,
        &format!(
            "CREATE TABLE {logical} (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING{label_sql}, \
             PRIMARY KEY({key})) ENGINE=metric WITH ('on_physical_table' = '{physical}')"
        ),
    )
    .await;
}

/// The rendered answer of `sql`, which for `TQL EXPLAIN` is the query plan.
async fn query_text(instance: &Arc<Instance>, sql: &str) -> String {
    let mut outputs = instance.do_query(sql, QueryContext::arc()).await;
    assert_eq!(1, outputs.len(), "{sql}");
    let output = outputs.remove(0).unwrap();
    let batches = match output.data {
        OutputData::Stream(stream) => collect_batches(stream).await.unwrap(),
        OutputData::RecordBatches(batches) => batches,
        _ => panic!("{sql} answers record batches"),
    };
    batches.pretty_print().unwrap()
}

/// The `(host, value)` samples a `TQL EVAL` of `expr` answers, sorted by `host`.
async fn eval_series(instance: &Arc<Instance>, expr: &str) -> Vec<(String, f64)> {
    let sql = format!("TQL EVAL (0, 0, '1s') {expr}");
    let mut outputs = instance.do_query(&sql, QueryContext::arc()).await;
    assert_eq!(1, outputs.len(), "{expr}");
    let output = outputs.remove(0).unwrap();
    let batches = match output.data {
        OutputData::Stream(stream) => collect_batches(stream).await.unwrap(),
        OutputData::RecordBatches(batches) => batches,
        _ => panic!("TQL EVAL answers record batches"),
    };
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

/// A Narthex table and a flat table store unrelated ids for `host="host1"`, so the division has
/// to match the two series on their labels. Matching on `__tsid` finds no partner and answers
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn binary_join_between_formats_matches_on_labels() {
    common_telemetry::init_default_ut_logging();
    let standalone = GreptimeDbStandaloneBuilder::new("promql_tsid_format_binary_join")
        .build()
        .await;
    let instance = standalone.fe_instance();
    create_physical_table(instance, "phy_narthex", Some("narthex")).await;
    create_logical_table(instance, "phy_narthex", "narthex_m").await;
    create_physical_table(instance, "phy_flat", None).await;
    create_logical_table(instance, "phy_flat", "flat_m").await;
    run_sql(
        instance,
        "INSERT INTO narthex_m (host, ts, val) VALUES ('host1', 0, 8)",
    )
    .await;
    run_sql(
        instance,
        "INSERT INTO flat_m (host, ts, val) VALUES ('host1', 0, 2)",
    )
    .await;

    assert_eq!(
        vec![("host1".to_string(), 4.0)],
        eval_series(
            instance,
            "narthex_m{host=\"host1\"} / flat_m{host=\"host1\"}"
        )
        .await
    );
}

/// Two tables of one format still agree on their ids, so their join keeps its answer and, as
/// `planner/test.rs` pins, its `__tsid` key.
#[tokio::test(flavor = "multi_thread")]
async fn binary_join_within_one_format_keeps_answering() {
    common_telemetry::init_default_ut_logging();
    let standalone = GreptimeDbStandaloneBuilder::new("promql_tsid_format_same_format")
        .build()
        .await;
    let instance = standalone.fe_instance();
    create_physical_table(instance, "phy_narthex", Some("narthex")).await;
    create_physical_table(instance, "phy_flat", None).await;
    for (physical, logical) in [
        ("phy_narthex", "narthex_a"),
        ("phy_narthex", "narthex_b"),
        ("phy_flat", "flat_a"),
        ("phy_flat", "flat_b"),
    ] {
        create_logical_table(instance, physical, logical).await;
    }
    for (table, value) in [
        ("narthex_a", 8),
        ("narthex_b", 2),
        ("flat_a", 8),
        ("flat_b", 2),
    ] {
        run_sql(
            instance,
            &format!("INSERT INTO {table} (host, ts, val) VALUES ('host1', 0, {value})"),
        )
        .await;
    }

    for expr in [
        "narthex_a{host=\"host1\"} / narthex_b{host=\"host1\"}",
        "flat_a{host=\"host1\"} / flat_b{host=\"host1\"}",
    ] {
        assert_eq!(
            vec![("host1".to_string(), 4.0)],
            eval_series(instance, expr).await,
            "{expr}"
        );
    }
}

/// `or` unions the two formats' ids into one column, so the join above it may not match on them
/// either: the Narthex id of `host1` is not the flat id the third table stores. `zone` exists on
/// the flat side only, and the join has to match on it as well.
#[tokio::test(flavor = "multi_thread")]
async fn binary_join_over_a_mixed_format_or_matches_on_labels() {
    common_telemetry::init_default_ut_logging();
    let standalone = GreptimeDbStandaloneBuilder::new("promql_tsid_format_or_join")
        .build()
        .await;
    let instance = standalone.fe_instance();
    create_physical_table(instance, "phy_narthex", Some("narthex")).await;
    create_physical_table(instance, "phy_flat", None).await;
    create_logical_table(instance, "phy_narthex", "narthex_m").await;
    for logical in ["flat_m", "flat_other"] {
        create_logical_table_with_labels(
            instance,
            "phy_flat",
            logical,
            ", \"zone\" STRING",
            "zone",
        )
        .await;
    }
    run_sql(
        instance,
        "INSERT INTO narthex_m (host, ts, val) VALUES ('host1', 0, 8)",
    )
    .await;
    run_sql(
        instance,
        "INSERT INTO flat_m (host, zone, ts, val) VALUES ('host2', 'z1', 0, 6)",
    )
    .await;
    run_sql(
        instance,
        "INSERT INTO flat_other (host, ts, val) VALUES ('host1', 0, 2)",
    )
    .await;
    run_sql(
        instance,
        "INSERT INTO flat_other (host, zone, ts, val) VALUES ('host2', 'z1', 0, 3)",
    )
    .await;

    // `host1` carries no `zone` on either side, `host2` carries `z1` on both: the join matches both
    // series although only the flat operand has the label at all.
    assert_eq!(
        vec![("host1".to_string(), 4.0), ("host2".to_string(), 2.0)],
        eval_series(
            instance,
            "(narthex_m{host=~\"host1|host2\"} or flat_m{host=~\"host1|host2\"}) \
             / flat_other{host=~\"host1|host2\"}"
        )
        .await,
    );
}

/// Two label sets whose FxHash ids collide stay two series in a Narthex table, because its ids
/// come from XXH3: the query layer keys series by `__tsid`, and the old hash made it read them as
/// one.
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
        eval_series(instance, "narthex_coll{host=~\"host_000480|host_002100\"}").await,
    );
    // The ids are the ones a release before Narthex wrote, so the flat table still reads the two
    // labels as one series.
    assert_eq!(
        vec![("host_000480".to_string(), 1.0)],
        eval_series(instance, "flat_coll{host=~\"host_000480|host_002100\"}").await,
    );
    // The two series above come from dividing the Narthex scan by `__tsid`; a divide keyed by
    // `host` would not have to tell the ids apart at all.
    let plan = query_text(
        instance,
        "TQL EXPLAIN FORMAT TEXT (0, 0, '1s') narthex_coll{host=~\"host_000480|host_002100\"}",
    )
    .await;
    assert!(plan.contains("tags=[\"__tsid\"]"), "{plan}");
    assert!(!plan.contains("tags=[\"host\"]"), "{plan}");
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
    let mut outputs = instance
        .do_query(
            &format!("SELECT __tsid FROM {physical}"),
            QueryContext::arc(),
        )
        .await;
    assert_eq!(1, outputs.len(), "{physical}");
    let batches = match outputs.remove(0).unwrap().data {
        OutputData::Stream(stream) => collect_batches(stream).await.unwrap(),
        OutputData::RecordBatches(batches) => batches,
        _ => panic!("{physical}: __tsid answers record batches"),
    };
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
            Request::post("/v1/prometheus/write")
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
