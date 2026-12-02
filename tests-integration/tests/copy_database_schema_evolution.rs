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

use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_query::{Output, OutputData};
use common_test_util::find_workspace_path;
use frontend::instance::Instance;
use servers::query_handler::sql::SqlQueryHandler;
use session::context::QueryContext;
use tests_integration::standalone::GreptimeDbStandaloneBuilder;

async fn try_sql(instance: &Instance, sql: &str) -> servers::error::Result<Output> {
    SqlQueryHandler::do_query(instance, sql, QueryContext::arc())
        .await
        .remove(0)
}

async fn sql(instance: &Instance, query: &str) -> Output {
    try_sql(instance, query)
        .await
        .unwrap_or_else(|err| panic!("SQL failed: {query}\nerror: {err:?}"))
}

fn create_export_dir(prefix: &str) -> (tempfile::TempDir, String) {
    let parent = find_workspace_path("target/local-file-tests");
    std::fs::create_dir_all(&parent).unwrap();
    let dir = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(parent)
        .unwrap();
    let uri = url::Url::from_directory_path(dir.path())
        .unwrap()
        .to_string();
    (dir, uri)
}

async fn sql_in_db(instance: &Instance, db: &str, query: &str) -> Output {
    SqlQueryHandler::do_query(instance, query, QueryContext::with("greptime", db).into())
        .await
        .remove(0)
        .unwrap_or_else(|err| panic!("SQL failed in db {db}: {query}\nerror: {err:?}"))
}

async fn recreate_table_from_show_create(
    instance: &Instance,
    src_db: &str,
    dst_db: &str,
    table: &str,
) {
    let output = sql(instance, &format!("SHOW CREATE TABLE {src_db}.{table}")).await;
    let batches = match output.data {
        OutputData::Stream(stream) => common_recordbatch::util::collect_batches(stream)
            .await
            .unwrap(),
        OutputData::RecordBatches(batches) => batches,
        other => panic!("expected record batches from SHOW CREATE TABLE, got {other:?}"),
    };
    let batch = batches.iter().next().unwrap();
    let ddl = datatypes::vectors::Helper::try_into_vector(batch.column(1))
        .unwrap()
        .get(0)
        .as_string()
        .unwrap();
    sql_in_db(instance, dst_db, &ddl).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ssts_manifest_time_range_covers_delete_tombstones() {
    common_telemetry::init_default_ut_logging();

    let standalone = GreptimeDbStandaloneBuilder::new("ssts_manifest_delete_tombstones")
        .build()
        .await;
    let instance = standalone.fe_instance();

    sql(
        instance,
        "CREATE TABLE tombstone_ts (k STRING PRIMARY KEY, v INT, ts TIMESTAMP TIME INDEX) \
         WITH ('compaction.type' = 'twcs', 'compaction.twcs.trigger_file_num' = '100')",
    )
    .await;

    // Seed SST #1 covering [2s, 20s].
    sql(
        instance,
        "INSERT INTO tombstone_ts VALUES ('a', 1, 2000), ('a', 2, 5000), ('a', 3, 20000)",
    )
    .await;
    sql(instance, "ADMIN FLUSH_TABLE('tombstone_ts')").await;

    // Case 1a (earlier tombstone): puts at 10s, 11s + delete tombstone at 2s.
    sql(
        instance,
        "INSERT INTO tombstone_ts VALUES ('a', 4, 10000), ('a', 5, 11000)",
    )
    .await;
    sql(
        instance,
        "DELETE FROM tombstone_ts WHERE k = 'a' AND ts = 2000",
    )
    .await;
    sql(instance, "ADMIN FLUSH_TABLE('tombstone_ts')").await;

    // Case 1a (later tombstone): put at 12s + delete tombstone at 20s.
    sql(instance, "INSERT INTO tombstone_ts VALUES ('a', 6, 12000)").await;
    sql(
        instance,
        "DELETE FROM tombstone_ts WHERE k = 'a' AND ts = 20000",
    )
    .await;
    sql(instance, "ADMIN FLUSH_TABLE('tombstone_ts')").await;

    // Case 1b (tombstone-only memtable): delete row at 5s from SST #1.
    sql(
        instance,
        "DELETE FROM tombstone_ts WHERE k = 'a' AND ts = 5000",
    )
    .await;
    sql(instance, "ADMIN FLUSH_TABLE('tombstone_ts')").await;

    let manifest_rows = sql(
        instance,
        "SELECT min_ts, max_ts FROM information_schema.ssts_manifest \
         WHERE table_id = ( \
             SELECT table_id FROM information_schema.tables \
             WHERE table_schema = 'public' AND table_name = 'tombstone_ts' \
         ) \
         ORDER BY sequence ASC",
    )
    .await
    .data
    .pretty_print()
    .await;
    let expected_manifest = "\
+---------------------+---------------------+
| min_ts              | max_ts              |
+---------------------+---------------------+
| 1970-01-01T00:00:02 | 1970-01-01T00:00:20 |
| 1970-01-01T00:00:02 | 1970-01-01T00:00:11 |
| 1970-01-01T00:00:12 | 1970-01-01T00:00:20 |
| 1970-01-01T00:00:05 | 1970-01-01T00:00:05 |
+---------------------+---------------------+";
    assert_eq!(manifest_rows, expected_manifest);

    let live_rows = sql(instance, "SELECT k, v, ts FROM tombstone_ts ORDER BY ts")
        .await
        .data
        .pretty_print()
        .await;
    let expected_live = "\
+---+---+---------------------+
| k | v | ts                  |
+---+---+---------------------+
| a | 4 | 1970-01-01T00:00:10 |
| a | 5 | 1970-01-01T00:00:11 |
| a | 6 | 1970-01-01T00:00:12 |
+---+---+---------------------+";
    assert_eq!(live_rows, expected_live);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_copy_database_from_after_add_column() {
    common_telemetry::init_default_ut_logging();

    let standalone = GreptimeDbStandaloneBuilder::new("copy_db_add_column")
        .build()
        .await;
    let instance = standalone.fe_instance();
    let (_dir, uri) = create_export_dir("copy_db_add_column");

    sql(instance, "CREATE DATABASE src_add").await;
    sql(instance, "CREATE DATABASE dst_add").await;
    sql(
        instance,
        "CREATE TABLE src_add.metrics (host STRING PRIMARY KEY, val INT, ts TIMESTAMP TIME INDEX)",
    )
    .await;
    sql(
        instance,
        "INSERT INTO src_add.metrics VALUES ('h1', 10, 1000), ('h2', 20, 2000)",
    )
    .await;

    let exported = sql(
        instance,
        &format!("COPY DATABASE src_add TO '{uri}' WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(exported.data, OutputData::AffectedRows(2)));

    sql(
        instance,
        "ALTER TABLE src_add.metrics ADD COLUMN extra STRING",
    )
    .await;
    sql(
        instance,
        "ALTER TABLE src_add.metrics ADD COLUMN with_def INT DEFAULT 42",
    )
    .await;
    sql(
        instance,
        "ALTER TABLE src_add.metrics ADD COLUMN req_def STRING NOT NULL DEFAULT 'd'",
    )
    .await;
    sql(
        instance,
        "ALTER TABLE src_add.metrics ADD COLUMN pk2 STRING DEFAULT 'p' PRIMARY KEY",
    )
    .await;

    recreate_table_from_show_create(instance, "src_add", "dst_add", "metrics").await;

    let imported = sql(
        instance,
        &format!("COPY DATABASE dst_add FROM '{uri}' WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(imported.data, OutputData::AffectedRows(2)));

    let actual = sql(
        instance,
        "SELECT host, pk2, val, extra, with_def, req_def, ts FROM dst_add.metrics ORDER BY ts",
    )
    .await
    .data
    .pretty_print()
    .await;
    let expected = "\
+------+-----+-----+-------+----------+---------+---------------------+
| host | pk2 | val | extra | with_def | req_def | ts                  |
+------+-----+-----+-------+----------+---------+---------------------+
| h1   | p   | 10  |       | 42       | d       | 1970-01-01T00:00:01 |
| h2   | p   | 20  |       | 42       | d       | 1970-01-01T00:00:02 |
+------+-----+-----+-------+----------+---------+---------------------+";
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_copy_database_from_after_drop_column() {
    common_telemetry::init_default_ut_logging();

    let standalone = GreptimeDbStandaloneBuilder::new("copy_db_drop_column")
        .build()
        .await;
    let instance = standalone.fe_instance();
    let (_dir, uri) = create_export_dir("copy_db_drop_column");

    sql(instance, "CREATE DATABASE src_drop").await;
    sql(instance, "CREATE DATABASE dst_drop").await;
    sql(instance, "CREATE DATABASE dst_drop_readd_incompat").await;
    sql(
        instance,
        "CREATE TABLE src_drop.metrics ( \
            host STRING PRIMARY KEY, \
            keep_val INT, \
            dropped_val DOUBLE, \
            ts TIMESTAMP TIME INDEX \
        )",
    )
    .await;
    sql(
        instance,
        "INSERT INTO src_drop.metrics VALUES ('h1', 10, 1.5, 1000), ('h2', 20, 2.5, 2000)",
    )
    .await;

    let exported = sql(
        instance,
        &format!("COPY DATABASE src_drop TO '{uri}' WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(exported.data, OutputData::AffectedRows(2)));

    // (b1) Drop column: extra column in pre-change Parquet is ignored on import.
    sql(
        instance,
        "ALTER TABLE src_drop.metrics DROP COLUMN dropped_val",
    )
    .await;
    recreate_table_from_show_create(instance, "src_drop", "dst_drop", "metrics").await;

    let imported = sql(
        instance,
        &format!("COPY DATABASE dst_drop FROM '{uri}' WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(imported.data, OutputData::AffectedRows(2)));

    let actual = sql(
        instance,
        "SELECT host, keep_val, ts FROM dst_drop.metrics ORDER BY ts",
    )
    .await
    .data
    .pretty_print()
    .await;
    let expected = "\
+------+----------+---------------------+
| host | keep_val | ts                  |
+------+----------+---------------------+
| h1   | 10       | 1970-01-01T00:00:01 |
| h2   | 20       | 1970-01-01T00:00:02 |
+------+----------+---------------------+";
    assert_eq!(actual, expected);

    // (b2) Drop then re-add the same column name with an incompatible type (DOUBLE -> BINARY).
    sql(
        instance,
        "ALTER TABLE src_drop.metrics ADD COLUMN dropped_val BINARY",
    )
    .await;
    recreate_table_from_show_create(instance, "src_drop", "dst_drop_readd_incompat", "metrics")
        .await;

    let err = try_sql(
        instance,
        &format!("COPY DATABASE dst_drop_readd_incompat FROM '{uri}' WITH (FORMAT='parquet')"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err:?}");
    let msg = err.output_msg();
    assert!(
        msg.contains("Schema datatypes not match"),
        "unexpected error message: {msg}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_copy_database_from_after_modify_column() {
    common_telemetry::init_default_ut_logging();

    let standalone = GreptimeDbStandaloneBuilder::new("copy_db_modify_column")
        .build()
        .await;
    let instance = standalone.fe_instance();
    let (_dir, uri) = create_export_dir("copy_db_modify_column");

    sql(instance, "CREATE DATABASE src_mod").await;
    sql(instance, "CREATE DATABASE dst_mod").await;
    sql(
        instance,
        "CREATE TABLE src_mod.metrics ( \
            host STRING PRIMARY KEY, \
            i_to_big INT, \
            i_to_dbl INT, \
            i_to_str INT, \
            str_to_int STRING, \
            ts TIMESTAMP(3) TIME INDEX \
        )",
    )
    .await;
    sql(
        instance,
        "INSERT INTO src_mod.metrics VALUES \
            ('h1', 10, 11, 12, '42', 1000), \
            ('h2', 20, 21, 22, 'not_an_int', 2000)",
    )
    .await;

    let exported = sql(
        instance,
        &format!("COPY DATABASE src_mod TO '{uri}' WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(exported.data, OutputData::AffectedRows(2)));

    // Apply all supported MODIFY COLUMN shapes: numeric widening, numeric -> string,
    // nullable string -> int, and time index unit widening.
    sql(
        instance,
        "ALTER TABLE src_mod.metrics MODIFY COLUMN i_to_big BIGINT",
    )
    .await;
    sql(
        instance,
        "ALTER TABLE src_mod.metrics MODIFY COLUMN i_to_dbl DOUBLE",
    )
    .await;
    sql(
        instance,
        "ALTER TABLE src_mod.metrics MODIFY COLUMN i_to_str STRING",
    )
    .await;
    sql(
        instance,
        "ALTER TABLE src_mod.metrics MODIFY COLUMN str_to_int INT",
    )
    .await;
    sql(
        instance,
        "ALTER TABLE src_mod.metrics MODIFY COLUMN ts TIMESTAMP(9)",
    )
    .await;

    recreate_table_from_show_create(instance, "src_mod", "dst_mod", "metrics").await;

    let imported = sql(
        instance,
        &format!("COPY DATABASE dst_mod FROM '{uri}' WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(imported.data, OutputData::AffectedRows(2)));

    let actual = sql(
        instance,
        "SELECT host, i_to_big, i_to_dbl, i_to_str, str_to_int, ts FROM dst_mod.metrics ORDER BY ts",
    )
    .await
    .data
    .pretty_print()
    .await;
    let source_after_alter = sql(
        instance,
        "SELECT host, i_to_big, i_to_dbl, i_to_str, str_to_int, ts FROM src_mod.metrics ORDER BY ts",
    )
    .await
    .data
    .pretty_print()
    .await;
    let expected = "\
+------+----------+----------+----------+------------+---------------------+
| host | i_to_big | i_to_dbl | i_to_str | str_to_int | ts                  |
+------+----------+----------+----------+------------+---------------------+
| h1   | 10       | 11.0     | 12       | 42         | 1970-01-01T00:00:01 |
| h2   | 20       | 21.0     | 22       |            | 1970-01-01T00:00:02 |
+------+----------+----------+----------+------------+---------------------+";
    assert_eq!(actual, expected);
    assert_eq!(actual, source_after_alter);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_copy_database_from_after_drop_and_recreate_table() {
    common_telemetry::init_default_ut_logging();

    let standalone = GreptimeDbStandaloneBuilder::new("copy_db_drop_recreate")
        .build()
        .await;
    let instance = standalone.fe_instance();
    let (_dir, uri) = create_export_dir("copy_db_drop_recreate");

    sql(instance, "CREATE DATABASE src_rec").await;
    sql(
        instance,
        "CREATE TABLE src_rec.metrics ( \
            host STRING PRIMARY KEY, \
            keep_val INT, \
            old_only DOUBLE, \
            shared_col DOUBLE, \
            ts TIMESTAMP TIME INDEX \
        )",
    )
    .await;
    sql(
        instance,
        "INSERT INTO src_rec.metrics VALUES \
            ('h1', 10, 1.5, 9.5, 1000), \
            ('h2', 20, 2.5, 8.5, 2000)",
    )
    .await;

    let exported = sql(
        instance,
        &format!("COPY DATABASE src_rec TO '{uri}' WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(exported.data, OutputData::AffectedRows(2)));

    // Drop and recreate under the same name with compatible overlapping columns.
    sql(instance, "DROP TABLE src_rec.metrics").await;
    sql(
        instance,
        "CREATE TABLE src_rec.metrics ( \
            host STRING PRIMARY KEY, \
            keep_val BIGINT, \
            new_nullable STRING, \
            new_default INT DEFAULT 7, \
            ts TIMESTAMP TIME INDEX \
        )",
    )
    .await;
    let imported = sql(
        instance,
        &format!("COPY DATABASE src_rec FROM '{uri}' WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(imported.data, OutputData::AffectedRows(2)));
    let actual = sql(
        instance,
        "SELECT host, keep_val, new_nullable, new_default, ts FROM src_rec.metrics ORDER BY ts",
    )
    .await
    .data
    .pretty_print()
    .await;
    let expected = "\
+------+----------+--------------+-------------+---------------------+
| host | keep_val | new_nullable | new_default | ts                  |
+------+----------+--------------+-------------+---------------------+
| h1   | 10       |              | 7           | 1970-01-01T00:00:01 |
| h2   | 20       |              | 7           | 1970-01-01T00:00:02 |
+------+----------+--------------+-------------+---------------------+";
    assert_eq!(actual, expected);

    // Drop and recreate with a new NOT NULL column without default.
    sql(instance, "DROP TABLE src_rec.metrics").await;
    sql(
        instance,
        "CREATE TABLE src_rec.metrics ( \
            host STRING PRIMARY KEY, \
            keep_val INT, \
            req INT NOT NULL, \
            ts TIMESTAMP TIME INDEX \
        )",
    )
    .await;
    let err = try_sql(
        instance,
        &format!("COPY DATABASE src_rec FROM '{uri}' WITH (FORMAT='parquet')"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err:?}");
    let msg = err.output_msg();
    assert!(
        msg.contains("missing column req"),
        "expected missing-column error for 'req', got: {msg}"
    );

    // Drop and recreate with an incompatible type on a shared column name (DOUBLE -> BINARY).
    sql(instance, "DROP TABLE src_rec.metrics").await;
    sql(
        instance,
        "CREATE TABLE src_rec.metrics ( \
            host STRING PRIMARY KEY, \
            shared_col BINARY, \
            ts TIMESTAMP TIME INDEX \
        )",
    )
    .await;
    let err = try_sql(
        instance,
        &format!("COPY DATABASE src_rec FROM '{uri}' WITH (FORMAT='parquet')"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err:?}");
    let msg = err.output_msg();
    assert!(
        msg.contains("Schema datatypes not match"),
        "expected schema incompatibility error, got: {msg}"
    );

    // Drop and recreate with a different TIME INDEX column name.
    sql(instance, "DROP TABLE src_rec.metrics").await;
    sql(
        instance,
        "CREATE TABLE src_rec.metrics ( \
            host STRING PRIMARY KEY, \
            keep_val INT, \
            ts_new TIMESTAMP TIME INDEX \
        )",
    )
    .await;
    let err = try_sql(
        instance,
        &format!("COPY DATABASE src_rec FROM '{uri}' WITH (FORMAT='parquet')"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err:?}");
    let msg = err.output_msg();
    assert!(
        msg.contains("missing column ts_new"),
        "expected missing-column error for time index 'ts_new', got: {msg}"
    );

    // Drop and recreate with completely disjoint columns.
    // Empty projection yields a 0-column RecordBatch, which Arrow rejects during read.
    sql(instance, "DROP TABLE src_rec.metrics").await;
    sql(
        instance,
        "CREATE TABLE src_rec.metrics ( \
            other_key STRING PRIMARY KEY, \
            other_val INT, \
            ts_other TIMESTAMP TIME INDEX \
        )",
    )
    .await;
    let err = try_sql(
        instance,
        &format!("COPY DATABASE src_rec FROM '{uri}' WITH (FORMAT='parquet')"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::Unexpected, "{err:?}");
    assert!(
        format!("{err:?}").contains("must either specify a row count or at least one column"),
        "unexpected error for disjoint columns: {err:?}"
    );
}
