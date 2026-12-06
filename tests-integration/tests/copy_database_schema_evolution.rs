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

use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use common_query::{Output, OutputData};
use frontend::instance::Instance;
use servers::query_handler::sql::SqlQueryHandler;
use session::context::QueryContext;
use tests_integration::standalone::GreptimeDbStandaloneBuilder;
use tests_integration::test_util::{
    create_local_file_test_dir, execute_sql, execute_sql_and_expect, try_execute_sql,
};

fn create_export_dir(prefix: &str) -> (tempfile::TempDir, String) {
    let dir = create_local_file_test_dir(prefix);
    let uri = url::Url::from_directory_path(dir.path())
        .unwrap()
        .to_string();
    let sql_literal = format!("'{}'", uri.replace('\'', "''"));
    (dir, sql_literal)
}

async fn sql_in_db(instance: &Arc<Instance>, db: &str, query: &str) -> Output {
    SqlQueryHandler::do_query(
        instance.as_ref(),
        query,
        QueryContext::with("greptime", db).into(),
    )
    .await
    .remove(0)
    .unwrap_or_else(|err| panic!("SQL failed in db {db}: {query}\nerror: {err:?}"))
}

async fn recreate_table_from_show_create(
    instance: &Arc<Instance>,
    src_db: &str,
    dst_db: &str,
    table: &str,
) {
    let output = execute_sql(instance, &format!("SHOW CREATE TABLE {src_db}.{table}")).await;
    let OutputData::RecordBatches(batches) = output.data else {
        panic!(
            "expected RecordBatches from SHOW CREATE TABLE, got {:?}",
            output.data
        );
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

    execute_sql(
        instance,
        "CREATE TABLE tombstone_ts (k STRING PRIMARY KEY, v INT, ts TIMESTAMP TIME INDEX) \
         WITH ('compaction.type' = 'twcs', 'compaction.twcs.trigger_file_num' = '100')",
    )
    .await;

    execute_sql(
        instance,
        "INSERT INTO tombstone_ts VALUES ('a', 1, 2000), ('a', 2, 5000), ('a', 3, 20000)",
    )
    .await;
    execute_sql(instance, "ADMIN FLUSH_TABLE('tombstone_ts')").await;

    // Mixed memtable: puts at 10s, 11s + earlier delete tombstone at 2s.
    execute_sql(
        instance,
        "INSERT INTO tombstone_ts VALUES ('a', 4, 10000), ('a', 5, 11000)",
    )
    .await;
    execute_sql(
        instance,
        "DELETE FROM tombstone_ts WHERE k = 'a' AND ts = 2000",
    )
    .await;
    execute_sql(instance, "ADMIN FLUSH_TABLE('tombstone_ts')").await;

    // Mixed memtable: put at 12s + later delete tombstone at 20s.
    execute_sql(instance, "INSERT INTO tombstone_ts VALUES ('a', 6, 12000)").await;
    execute_sql(
        instance,
        "DELETE FROM tombstone_ts WHERE k = 'a' AND ts = 20000",
    )
    .await;
    execute_sql(instance, "ADMIN FLUSH_TABLE('tombstone_ts')").await;

    // Tombstone-only memtable deleting a row from the seed SST.
    execute_sql(
        instance,
        "DELETE FROM tombstone_ts WHERE k = 'a' AND ts = 5000",
    )
    .await;
    execute_sql(instance, "ADMIN FLUSH_TABLE('tombstone_ts')").await;

    execute_sql_and_expect(
        instance,
        "SELECT min_ts, max_ts FROM information_schema.ssts_manifest \
         WHERE table_id = ( \
             SELECT table_id FROM information_schema.tables \
             WHERE table_schema = 'public' AND table_name = 'tombstone_ts' \
         ) \
         ORDER BY sequence ASC",
        "\
+---------------------+---------------------+
| min_ts              | max_ts              |
+---------------------+---------------------+
| 1970-01-01T00:00:02 | 1970-01-01T00:00:20 |
| 1970-01-01T00:00:02 | 1970-01-01T00:00:11 |
| 1970-01-01T00:00:12 | 1970-01-01T00:00:20 |
| 1970-01-01T00:00:05 | 1970-01-01T00:00:05 |
+---------------------+---------------------+",
    )
    .await;

    execute_sql_and_expect(
        instance,
        "SELECT k, v, ts FROM tombstone_ts ORDER BY ts",
        "\
+---+---+---------------------+
| k | v | ts                  |
+---+---+---------------------+
| a | 4 | 1970-01-01T00:00:10 |
| a | 5 | 1970-01-01T00:00:11 |
| a | 6 | 1970-01-01T00:00:12 |
+---+---+---------------------+",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_copy_database_from_after_add_column() {
    common_telemetry::init_default_ut_logging();

    let standalone = GreptimeDbStandaloneBuilder::new("copy_db_add_column")
        .build()
        .await;
    let instance = standalone.fe_instance();
    let (_dir, location_sql) = create_export_dir("copy_db_add_column");

    execute_sql(instance, "CREATE DATABASE src_add").await;
    execute_sql(instance, "CREATE DATABASE dst_add").await;
    execute_sql(
        instance,
        "CREATE TABLE src_add.metrics (host STRING PRIMARY KEY, val INT, ts TIMESTAMP TIME INDEX)",
    )
    .await;
    execute_sql(
        instance,
        "INSERT INTO src_add.metrics VALUES ('h1', 10, 1000), ('h2', 20, 2000)",
    )
    .await;

    let exported = execute_sql(
        instance,
        &format!("COPY DATABASE src_add TO {location_sql} WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(exported.data, OutputData::AffectedRows(2)));

    execute_sql(
        instance,
        "ALTER TABLE src_add.metrics ADD COLUMN extra STRING",
    )
    .await;
    execute_sql(
        instance,
        "ALTER TABLE src_add.metrics ADD COLUMN with_def INT DEFAULT 42",
    )
    .await;
    execute_sql(
        instance,
        "ALTER TABLE src_add.metrics ADD COLUMN req_def STRING NOT NULL DEFAULT 'd'",
    )
    .await;
    execute_sql(
        instance,
        "ALTER TABLE src_add.metrics ADD COLUMN pk2 STRING DEFAULT 'p' PRIMARY KEY",
    )
    .await;

    recreate_table_from_show_create(instance, "src_add", "dst_add", "metrics").await;

    let imported = execute_sql(
        instance,
        &format!("COPY DATABASE dst_add FROM {location_sql} WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(imported.data, OutputData::AffectedRows(2)));

    execute_sql_and_expect(
        instance,
        "SELECT host, pk2, val, extra IS NULL AS extra_is_null, with_def, req_def, ts \
         FROM dst_add.metrics ORDER BY ts",
        "\
+------+-----+-----+---------------+----------+---------+---------------------+
| host | pk2 | val | extra_is_null | with_def | req_def | ts                  |
+------+-----+-----+---------------+----------+---------+---------------------+
| h1   | p   | 10  | true          | 42       | d       | 1970-01-01T00:00:01 |
| h2   | p   | 20  | true          | 42       | d       | 1970-01-01T00:00:02 |
+------+-----+-----+---------------+----------+---------+---------------------+",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_copy_database_from_after_drop_column() {
    common_telemetry::init_default_ut_logging();

    let standalone = GreptimeDbStandaloneBuilder::new("copy_db_drop_column")
        .build()
        .await;
    let instance = standalone.fe_instance();
    let (_dir, location_sql) = create_export_dir("copy_db_drop_column");

    execute_sql(instance, "CREATE DATABASE src_drop").await;
    execute_sql(instance, "CREATE DATABASE dst_drop").await;
    execute_sql(instance, "CREATE DATABASE dst_drop_readd_incompat").await;
    execute_sql(
        instance,
        "CREATE TABLE src_drop.metrics ( \
            host STRING PRIMARY KEY, \
            keep_val INT, \
            dropped_val DOUBLE, \
            ts TIMESTAMP TIME INDEX \
        )",
    )
    .await;
    execute_sql(
        instance,
        "INSERT INTO src_drop.metrics VALUES ('h1', 10, 1.5, 1000), ('h2', 20, 2.5, 2000)",
    )
    .await;

    let exported = execute_sql(
        instance,
        &format!("COPY DATABASE src_drop TO {location_sql} WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(exported.data, OutputData::AffectedRows(2)));

    execute_sql(
        instance,
        "ALTER TABLE src_drop.metrics DROP COLUMN dropped_val",
    )
    .await;
    recreate_table_from_show_create(instance, "src_drop", "dst_drop", "metrics").await;

    let imported = execute_sql(
        instance,
        &format!("COPY DATABASE dst_drop FROM {location_sql} WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(imported.data, OutputData::AffectedRows(2)));

    execute_sql_and_expect(
        instance,
        "SELECT * FROM dst_drop.metrics ORDER BY ts",
        "\
+------+----------+---------------------+
| host | keep_val | ts                  |
+------+----------+---------------------+
| h1   | 10       | 1970-01-01T00:00:01 |
| h2   | 20       | 1970-01-01T00:00:02 |
+------+----------+---------------------+",
    )
    .await;

    // Re-add the dropped column name with an incompatible type (DOUBLE -> BINARY).
    execute_sql(
        instance,
        "ALTER TABLE src_drop.metrics ADD COLUMN dropped_val BINARY",
    )
    .await;
    recreate_table_from_show_create(instance, "src_drop", "dst_drop_readd_incompat", "metrics")
        .await;

    let err = try_execute_sql(
        instance,
        &format!(
            "COPY DATABASE dst_drop_readd_incompat FROM {location_sql} WITH (FORMAT='parquet')"
        ),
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
    let (_dir, location_sql) = create_export_dir("copy_db_modify_column");

    execute_sql(instance, "CREATE DATABASE src_mod").await;
    execute_sql(instance, "CREATE DATABASE dst_mod").await;
    execute_sql(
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
    execute_sql(
        instance,
        "INSERT INTO src_mod.metrics VALUES \
            ('h1', 10, 11, 12, '42', 1000), \
            ('h2', 20, 21, 22, 'not_an_int', 2000)",
    )
    .await;

    let exported = execute_sql(
        instance,
        &format!("COPY DATABASE src_mod TO {location_sql} WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(exported.data, OutputData::AffectedRows(2)));

    execute_sql(
        instance,
        "ALTER TABLE src_mod.metrics MODIFY COLUMN i_to_big BIGINT",
    )
    .await;
    execute_sql(
        instance,
        "ALTER TABLE src_mod.metrics MODIFY COLUMN i_to_dbl DOUBLE",
    )
    .await;
    execute_sql(
        instance,
        "ALTER TABLE src_mod.metrics MODIFY COLUMN i_to_str STRING",
    )
    .await;
    execute_sql(
        instance,
        "ALTER TABLE src_mod.metrics MODIFY COLUMN str_to_int INT",
    )
    .await;
    execute_sql(
        instance,
        "ALTER TABLE src_mod.metrics MODIFY COLUMN ts TIMESTAMP(9)",
    )
    .await;

    recreate_table_from_show_create(instance, "src_mod", "dst_mod", "metrics").await;

    let imported = execute_sql(
        instance,
        &format!("COPY DATABASE dst_mod FROM {location_sql} WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(imported.data, OutputData::AffectedRows(2)));

    let actual = execute_sql(
        instance,
        "SELECT host, i_to_big, i_to_dbl, i_to_str, str_to_int, str_to_int IS NULL AS str_is_null, ts \
         FROM dst_mod.metrics ORDER BY ts",
    )
    .await
    .data
    .pretty_print()
    .await;
    let source_after_alter = execute_sql(
        instance,
        "SELECT host, i_to_big, i_to_dbl, i_to_str, str_to_int, str_to_int IS NULL AS str_is_null, ts \
         FROM src_mod.metrics ORDER BY ts",
    )
    .await
    .data
    .pretty_print()
    .await;
    let expected = "\
+------+----------+----------+----------+------------+-------------+---------------------+
| host | i_to_big | i_to_dbl | i_to_str | str_to_int | str_is_null | ts                  |
+------+----------+----------+----------+------------+-------------+---------------------+
| h1   | 10       | 11.0     | 12       | 42         | false       | 1970-01-01T00:00:01 |
| h2   | 20       | 21.0     | 22       |            | true        | 1970-01-01T00:00:02 |
+------+----------+----------+----------+------------+-------------+---------------------+";
    assert_eq!(actual, expected);
    assert_eq!(actual, source_after_alter);

    execute_sql_and_expect(
        instance,
        "SELECT arrow_typeof(i_to_big) AS t_big, \
         arrow_typeof(i_to_dbl) AS t_dbl, \
         arrow_typeof(i_to_str) AS t_str, \
         arrow_typeof(str_to_int) AS t_int, \
         arrow_typeof(ts) AS t_ts \
         FROM dst_mod.metrics LIMIT 1",
        "\
+-------+---------+-------+-------+---------------+
| t_big | t_dbl   | t_str | t_int | t_ts          |
+-------+---------+-------+-------+---------------+
| Int64 | Float64 | Utf8  | Int32 | Timestamp(ns) |
+-------+---------+-------+-------+---------------+",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_copy_database_from_after_drop_and_recreate_table() {
    common_telemetry::init_default_ut_logging();

    let standalone = GreptimeDbStandaloneBuilder::new("copy_db_drop_recreate")
        .build()
        .await;
    let instance = standalone.fe_instance();
    let (_dir, location_sql) = create_export_dir("copy_db_drop_recreate");

    execute_sql(instance, "CREATE DATABASE src_rec").await;
    execute_sql(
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
    execute_sql(
        instance,
        "INSERT INTO src_rec.metrics VALUES \
            ('h1', 10, 1.5, 9.5, 1000), \
            ('h2', 20, 2.5, 8.5, 2000)",
    )
    .await;

    let exported = execute_sql(
        instance,
        &format!("COPY DATABASE src_rec TO {location_sql} WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(exported.data, OutputData::AffectedRows(2)));

    // Recreate under the same name with compatible overlapping columns.
    execute_sql(instance, "DROP TABLE src_rec.metrics").await;
    execute_sql(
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
    let imported = execute_sql(
        instance,
        &format!("COPY DATABASE src_rec FROM {location_sql} WITH (FORMAT='parquet')"),
    )
    .await;
    assert!(matches!(imported.data, OutputData::AffectedRows(2)));
    execute_sql_and_expect(
        instance,
        "SELECT host, keep_val, new_nullable IS NULL AS new_is_null, new_default, ts \
         FROM src_rec.metrics ORDER BY ts",
        "\
+------+----------+-------------+-------------+---------------------+
| host | keep_val | new_is_null | new_default | ts                  |
+------+----------+-------------+-------------+---------------------+
| h1   | 10       | true        | 7           | 1970-01-01T00:00:01 |
| h2   | 20       | true        | 7           | 1970-01-01T00:00:02 |
+------+----------+-------------+-------------+---------------------+",
    )
    .await;

    // Recreate with a new NOT NULL column without default.
    execute_sql(instance, "DROP TABLE src_rec.metrics").await;
    execute_sql(
        instance,
        "CREATE TABLE src_rec.metrics ( \
            host STRING PRIMARY KEY, \
            keep_val INT, \
            req INT NOT NULL, \
            ts TIMESTAMP TIME INDEX \
        )",
    )
    .await;
    let err = try_execute_sql(
        instance,
        &format!("COPY DATABASE src_rec FROM {location_sql} WITH (FORMAT='parquet')"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err:?}");
    let msg = err.output_msg();
    assert!(
        msg.contains("missing column req"),
        "expected missing-column error for 'req', got: {msg}"
    );

    // Recreate with an incompatible type on a shared column name (DOUBLE -> BINARY).
    execute_sql(instance, "DROP TABLE src_rec.metrics").await;
    execute_sql(
        instance,
        "CREATE TABLE src_rec.metrics ( \
            host STRING PRIMARY KEY, \
            shared_col BINARY, \
            ts TIMESTAMP TIME INDEX \
        )",
    )
    .await;
    let err = try_execute_sql(
        instance,
        &format!("COPY DATABASE src_rec FROM {location_sql} WITH (FORMAT='parquet')"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err:?}");
    let msg = err.output_msg();
    assert!(
        msg.contains("Schema datatypes not match"),
        "expected schema incompatibility error, got: {msg}"
    );

    // Recreate with a different TIME INDEX column name.
    execute_sql(instance, "DROP TABLE src_rec.metrics").await;
    execute_sql(
        instance,
        "CREATE TABLE src_rec.metrics ( \
            host STRING PRIMARY KEY, \
            keep_val INT, \
            ts_new TIMESTAMP TIME INDEX \
        )",
    )
    .await;
    let err = try_execute_sql(
        instance,
        &format!("COPY DATABASE src_rec FROM {location_sql} WITH (FORMAT='parquet')"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::InvalidArguments, "{err:?}");
    let msg = err.output_msg();
    assert!(
        msg.contains("missing column ts_new"),
        "expected missing-column error for time index 'ts_new', got: {msg}"
    );

    // Recreate with completely disjoint columns.
    // Empty projection yields a 0-column RecordBatch, which Arrow rejects during read.
    execute_sql(instance, "DROP TABLE src_rec.metrics").await;
    execute_sql(
        instance,
        "CREATE TABLE src_rec.metrics ( \
            other_key STRING PRIMARY KEY, \
            other_val INT, \
            ts_other TIMESTAMP TIME INDEX \
        )",
    )
    .await;
    let err = try_execute_sql(
        instance,
        &format!("COPY DATABASE src_rec FROM {location_sql} WITH (FORMAT='parquet')"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::Unexpected, "{err:?}");
    assert!(
        format!("{err:?}").contains("must either specify a row count or at least one column"),
        "unexpected error for disjoint columns: {err:?}"
    );
}
