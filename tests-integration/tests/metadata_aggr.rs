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

use common_query::{Output, OutputData};
use common_recordbatch::RecordBatches;
use datatypes::arrow::array::Int64Array;
use frontend::instance::Instance;
use mito2::config::MitoConfig;
use servers::query_handler::sql::SqlQueryHandler;
use session::context::QueryContext;
use tests_integration::cluster::GreptimeDbClusterBuilder;
use tests_integration::standalone::GreptimeDbStandaloneBuilder;

const COUNT_SQL: &str = "SELECT count(*) FROM metadata_count";

#[rstest::rstest]
#[case::enabled(true)]
#[case::disabled(false)]
#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_count_non_append(#[case] enabled: bool) {
    common_telemetry::init_default_ut_logging();
    let standalone = GreptimeDbStandaloneBuilder::new("metadata_count_non_append")
        .with_mito_config(MitoConfig {
            experimental_metadata_aggr: enabled,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .build()
        .await;
    let frontend = standalone.fe_instance();

    execute_sql(
        frontend,
        "CREATE TABLE metadata_count (
            host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, v BIGINT
        ) ENGINE=mito WITH (append_mode = 'false')",
    )
    .await;
    execute_sql(
        frontend,
        "INSERT INTO metadata_count VALUES ('a', 1000, 1), ('a', 2000, 2), ('b', 1000, 3)",
    )
    .await;
    execute_sql(frontend, "ADMIN FLUSH_TABLE('metadata_count')").await;

    // The region has one SST and no mutable rows. Every row can be counted
    // from metadata, but only when the flag is enabled.
    assert_count_and_scan(frontend, 3, !enabled).await;

    // A tombstone overlaps one of the settled rows. COUNT must fall back to
    // the ordinary scan (with either setting) to reconcile the deletion.
    execute_sql(
        frontend,
        "DELETE FROM metadata_count WHERE host = 'a' AND ts = 1000",
    )
    .await;
    assert_count_and_scan(frontend, 2, true).await;
}

#[rstest::rstest]
#[case::enabled(true)]
#[case::disabled(false)]
#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_count_distributed(#[case] enabled: bool) {
    let cluster = GreptimeDbClusterBuilder::new("metadata_count_distributed")
        .await
        .with_datanodes(2)
        .with_mito_config(MitoConfig {
            experimental_metadata_aggr: enabled,
            ..Default::default()
        })
        .build(false)
        .await;
    let frontend = cluster.fe_instance();
    execute_sql(
        frontend,
        "CREATE TABLE metadata_count (
            host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, v BIGINT
        ) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')
        ENGINE=mito WITH (append_mode = 'false')",
    )
    .await;
    execute_sql(
        frontend,
        "INSERT INTO metadata_count VALUES
            ('a', 1000, 1), ('a', 2000, 2), ('z', 1000, 3), ('z', 2000, 4)",
    )
    .await;
    execute_sql(frontend, "ADMIN FLUSH_TABLE('metadata_count')").await;
    assert_count_and_scan(frontend, 4, !enabled).await;
}

#[rstest::rstest]
#[case::enabled(true)]
#[case::disabled(false)]
#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_count_distributed_with_filter_and_memtables(#[case] enabled: bool) {
    let cluster = GreptimeDbClusterBuilder::new("metadata_count_distributed_split")
        .await
        .with_datanodes(2)
        .with_mito_config(MitoConfig {
            experimental_metadata_aggr: enabled,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .build(false)
        .await;
    let frontend = cluster.fe_instance();
    execute_sql(
        frontend,
        "CREATE TABLE split_count (
            host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, v BIGINT
        ) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')
        ENGINE=mito WITH (append_mode = 'false', 'memtable.type' = 'bulk')",
    )
    .await;
    execute_sql(
        frontend,
        "INSERT INTO split_count VALUES ('a', 500, 0), ('z', 500, 0)",
    )
    .await;
    execute_sql(frontend, "ADMIN FLUSH_TABLE('split_count')").await;
    execute_sql(
        frontend,
        "INSERT INTO split_count VALUES
            ('a', 1000, 1), ('a', 2000, 2), ('z', 1000, 3), ('z', 2000, 4)",
    )
    .await;
    execute_sql(frontend, "ADMIN FLUSH_TABLE('split_count')").await;
    execute_sql(
        frontend,
        "INSERT INTO split_count VALUES ('a', 3000, 5), ('z', 3000, 6)",
    )
    .await;

    let sql = "SELECT count(*) FROM split_count WHERE ts >= 1000";
    assert_count(frontend, sql, 6).await;
    let plan = explain_count(frontend, sql).await;
    assert!(plan.contains("__count_state"), "{plan}");
    assert!(plan.contains("SeqScan:"), "{plan}");
    assert_eq!(
        plan.matches("PartialStatAggrExec").count(),
        if enabled { 2 } else { 0 },
        "{plan}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_empty_window_folds_without_flag_and_dict_pk_folds_with_flag() {
    common_telemetry::init_default_ut_logging();
    let standalone_off = GreptimeDbStandaloneBuilder::new("metadata_count_empty_window_off")
        .with_mito_config(MitoConfig {
            experimental_metadata_aggr: false,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .build()
        .await;
    let fe_off = standalone_off.fe_instance();

    execute_sql(
        fe_off,
        "CREATE TABLE empty_win (
            host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, v BIGINT
        ) ENGINE=mito WITH (append_mode = 'true')",
    )
    .await;
    execute_sql(
        fe_off,
        "INSERT INTO empty_win VALUES ('a', 0, 1), ('a', 50, 2), ('a', 99, 3)",
    )
    .await;
    execute_sql(fe_off, "ADMIN FLUSH_TABLE('empty_win')").await;

    // ScanHintRule sets metadata_aggr_hint = true on SQL COUNT(*); even with
    // experimental_metadata_aggr = false, the empty read set proves Exact(0)
    // and folds COUNT(*) to PlaceholderRowExec without executing any scan.
    let empty_sql = "SELECT count(*) FROM empty_win WHERE ts >= 100 AND ts < 101";
    assert_count(fe_off, empty_sql, 0).await;
    let empty_plan = explain_count(fe_off, empty_sql).await;
    assert!(empty_plan.contains("PlaceholderRowExec"), "{empty_plan}");
    assert!(!empty_plan.contains("UnorderedScan:"), "{empty_plan}");
    assert!(!empty_plan.contains("SeqScan:"), "{empty_plan}");

    // With experimental_metadata_aggr = true, SQL equality on a dictionary-encoded
    // STRING PRIMARY KEY normalizes through AggrFilters and folds COUNT(*).
    let standalone_on = GreptimeDbStandaloneBuilder::new("metadata_count_dict_pk_on")
        .with_mito_config(MitoConfig {
            experimental_metadata_aggr: true,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .build()
        .await;
    let fe_on = standalone_on.fe_instance();

    execute_sql(
        fe_on,
        "CREATE TABLE dict_pk_count (
            host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, v BIGINT
        ) ENGINE=mito WITH (append_mode = 'false')",
    )
    .await;
    execute_sql(
        fe_on,
        "INSERT INTO dict_pk_count VALUES ('a', 1000, 1), ('a', 2000, 2)",
    )
    .await;
    execute_sql(fe_on, "ADMIN FLUSH_TABLE('dict_pk_count')").await;

    let dict_sql = "SELECT count(*) FROM dict_pk_count WHERE host = 'a'";
    assert_count(fe_on, dict_sql, 2).await;
    let dict_plan = explain_count(fe_on, dict_sql).await;
    assert!(dict_plan.contains("PlaceholderRowExec"), "{dict_plan}");
    assert!(!dict_plan.contains("SeqScan:"), "{dict_plan}");
}

async fn execute_sql(frontend: &Instance, sql: &str) -> Output {
    SqlQueryHandler::do_query(frontend, sql, QueryContext::arc())
        .await
        .remove(0)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
}

async fn assert_count_and_scan(frontend: &Instance, expected: i64, expect_scan: bool) {
    assert_count(frontend, COUNT_SQL, expected).await;

    // ANALYZE includes the actual region plan below the frontend MergeScan.
    let plan = explain_count(frontend, COUNT_SQL).await;
    assert_eq!(
        plan.contains("SeqScan:"),
        expect_scan,
        "unexpected region plan:\n{plan}"
    );
    if !expect_scan {
        assert!(
            plan.contains("PlaceholderRowExec"),
            "expected the region scan to be replaced by a literal projection:\n{plan}"
        );
    }
}

async fn assert_count(frontend: &Instance, sql: &str, expected: i64) {
    let output = execute_sql(frontend, sql).await;
    let batches = match output.data {
        OutputData::RecordBatches(batches) => batches,
        OutputData::Stream(stream) => RecordBatches::try_collect(stream).await.unwrap(),
        OutputData::AffectedRows(rows) => {
            panic!("expected a COUNT result, got {rows} affected rows")
        }
    };
    let counts = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
        })
        .collect::<Vec<_>>();
    assert_eq!(counts, vec![Some(expected)], "{sql}");
}

async fn explain_count(frontend: &Instance, sql: &str) -> String {
    execute_sql(frontend, &format!("EXPLAIN ANALYZE {sql}"))
        .await
        .data
        .pretty_print()
        .await
}
