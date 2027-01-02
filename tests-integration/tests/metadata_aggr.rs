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

use std::sync::{Arc, Once};
use std::time::Duration;

use common_base::readable_size::ReadableSize;
use common_base::tokenizer::testing::LowercaseAlnum;
use common_function::scalars::token_phrase::{register_phrase_function, register_prefix_function};
use common_query::{Output, OutputData};
use common_recordbatch::RecordBatches;
use datatypes::arrow::array::Int64Array;
use frontend::instance::Instance;
use mito2::config::MitoConfig;
use mito2::sst::file::RegionFileId;
use servers::query_handler::sql::SqlQueryHandler;
use session::context::QueryContext;
use store_api::metric_engine_consts::METRIC_DATA_REGION_GROUP;
use tests_integration::cluster::GreptimeDbClusterBuilder;
use tests_integration::standalone::GreptimeDbStandaloneBuilder;

const COUNT_SQL: &str = "SELECT count(*) FROM metadata_count";

#[rstest::rstest]
#[case::default(None)]
#[case::disabled(Some(false))]
#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_count_non_append(#[case] configured: Option<bool>) {
    common_telemetry::init_default_ut_logging();
    let mut builder = GreptimeDbStandaloneBuilder::new("metadata_count_non_append");
    if let Some(enabled) = configured {
        builder = builder.with_mito_config(MitoConfig {
            experimental_metadata_aggr: enabled,
            ..Default::default()
        });
    }
    let standalone = builder.build().await;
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
    assert_count_and_scan(frontend, 3, configured == Some(false)).await;

    // A tombstone overlaps one of the settled rows. COUNT must fall back to
    // the ordinary scan (with either setting) to reconcile the deletion.
    execute_sql(
        frontend,
        "DELETE FROM metadata_count WHERE host = 'a' AND ts = 1000",
    )
    .await;
    assert_count_and_scan(frontend, 2, true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_count_time_range() {
    // Pins that predicate absorption still publishes an exact count.
    common_telemetry::init_default_ut_logging();
    let standalone = GreptimeDbStandaloneBuilder::new("metadata_count_time_range")
        .with_mito_config(MitoConfig {
            experimental_metadata_aggr: true,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .build()
        .await;
    let frontend = standalone.fe_instance();

    execute_sql(
        frontend,
        "CREATE TABLE metadata_count (
            host STRING, ts TIMESTAMP TIME INDEX, v BIGINT, PRIMARY KEY(host)
        ) ENGINE=mito WITH (append_mode = 'false')",
    )
    .await;
    execute_sql(
        frontend,
        "INSERT INTO metadata_count VALUES ('a', 1000, 1), ('a', 2000, 2)",
    )
    .await;
    execute_sql(frontend, "ADMIN FLUSH_TABLE('metadata_count')").await;
    // The overwrite exercises deduplication: the count must use the deduplicated
    // rows, not the physical rows of the two SSTs.
    execute_sql(
        frontend,
        "INSERT INTO metadata_count VALUES
            ('b', 3000, 3), ('b', 3000, 33), ('b', 4000, 4)",
    )
    .await;
    execute_sql(frontend, "ADMIN FLUSH_TABLE('metadata_count')").await;

    // Both SSTs lie inside the requested range, so the predicate can be
    // answered from the manifest.
    assert_count_and_scan_sql(
        frontend,
        "SELECT count(*) FROM metadata_count WHERE ts >= 1000 AND ts < 5000",
        4,
        false,
    )
    .await;

    // The window covers only the first SST, whose rows are all visible, so
    // the count stays exact without a scan.
    assert_count_and_scan_sql(
        frontend,
        "SELECT count(*) FROM metadata_count WHERE ts >= 1000 AND ts < 3000",
        2,
        false,
    )
    .await;

    // The window partially covers the second SST, so the count needs the
    // residual scan.
    assert_count_and_scan_sql(
        frontend,
        "SELECT count(*) FROM metadata_count WHERE ts >= 3000 AND ts < 4000",
        1,
        true,
    )
    .await;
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
async fn test_metadata_count_logical_metric_skips_other_table_footers() {
    let standalone = GreptimeDbStandaloneBuilder::new("metadata_count_logical_metric")
        .with_mito_config(MitoConfig {
            experimental_metadata_aggr: true,
            sst_meta_cache_size: ReadableSize::mb(64),
            enable_write_cache: false,
            preload_index_cache: false,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .build()
        .await;
    let frontend = standalone.fe_instance();
    execute_sql(
        frontend,
        "CREATE TABLE physical_count (ts TIMESTAMP TIME INDEX, v DOUBLE, host STRING PRIMARY KEY)
         ENGINE=metric WITH (physical_metric_table = 'true', metric_table_partitions = '1', primary_key_encoding = 'sparse',
                             append_mode = 'false', 'memtable.type' = 'bulk')",
    )
    .await;
    for name in ["logical_a", "logical_b"] {
        execute_sql(
            frontend,
            &format!(
                "CREATE TABLE {name} (ts TIMESTAMP TIME INDEX, v DOUBLE, host STRING PRIMARY KEY)
                 ENGINE=metric WITH (on_physical_table = 'physical_count')"
            ),
        )
        .await;
    }

    // Flush each logical table separately. The two files overlap in time in
    // the same physical region, but their leading table IDs are disjoint.
    execute_sql(
        frontend,
        "INSERT INTO logical_a (ts, v, host) VALUES (1000, 1, 'a'), (2000, 2, 'a')",
    )
    .await;
    execute_sql(frontend, "ADMIN FLUSH_TABLE('physical_count')").await;
    execute_sql(
        frontend,
        "INSERT INTO logical_b (ts, v, host) VALUES
            (1000, 1, 'b'), (1250, 2, 'b'), (1500, 3, 'b'), (2000, 4, 'b')",
    )
    .await;
    execute_sql(frontend, "ADMIN FLUSH_TABLE('physical_count')").await;
    execute_sql(
        frontend,
        "INSERT INTO logical_a (ts, v, host) VALUES (3000, 3, 'a')",
    )
    .await;

    let mut files = standalone
        .mito_engine
        .all_ssts_from_manifest()
        .await
        .into_iter()
        .filter(|file| file.region_group == METRIC_DATA_REGION_GROUP && file.visible)
        .collect::<Vec<_>>();
    files.sort_unstable_by_key(|file| file.num_rows);
    let [a, b] = files.as_slice() else {
        panic!("expected two data SSTs: {files:?}");
    };
    assert_eq!(a.region_id, b.region_id);
    assert_eq!((a.min_ts, a.max_ts), (b.min_ts, b.max_ts));
    assert_eq!((a.num_rows, b.num_rows), (2, 4));
    let target = RegionFileId::new(a.origin_region_id, a.file_id.parse().unwrap());
    let unrelated = RegionFileId::new(b.origin_region_id, b.file_id.parse().unwrap());
    let cache = standalone.mito_engine.cache_manager();
    for file in [target, unrelated] {
        // Flush prewarms the cache asynchronously. Evict after that task has
        // inserted both the compact and decoded entries.
        tokio::time::timeout(Duration::from_secs(10), async {
            while cache
                .get_parquet_meta_data_from_mem_cache(file)
                .await
                .is_none()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("flush did not cache metadata for {file}"));
        cache.remove_parquet_meta_data(file).await;
        assert!(
            cache
                .get_parquet_meta_data_from_mem_cache(file)
                .await
                .is_none()
        );
    }

    let sql = "SELECT count(*) FROM logical_a";
    assert_count(frontend, sql, 3).await;
    let plan = explain_count(frontend, sql).await;
    assert!(plan.contains("PartialStatAggrExec"), "{plan}");
    assert!(plan.contains("SeqScan:"), "{plan}");

    // Loading a footer through this read path populates the enabled cache.
    // Only the file whose rows contributed to the metadata count was loaded.
    assert!(
        cache
            .get_parquet_meta_data_from_mem_cache(target)
            .await
            .is_some()
    );
    assert!(
        cache
            .get_parquet_meta_data_from_mem_cache(unrelated)
            .await
            .is_none()
    );
    assert_count(frontend, "SELECT count(*) FROM logical_b", 4).await;
    assert!(
        cache
            .get_parquet_meta_data_from_mem_cache(unrelated)
            .await
            .is_some()
    );
}

#[rstest::rstest]
#[case::enabled(true)]
#[case::disabled(false)]
#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_min_max_ts_distributed_empty_exact_and_split(#[case] enabled: bool) {
    let cluster = GreptimeDbClusterBuilder::new("metadata_min_max_ts_dist")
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
        "CREATE TABLE ts_extrema (
            host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, v BIGINT
        ) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')
        ENGINE=mito WITH (append_mode = 'false', 'memtable.type' = 'bulk')",
    )
    .await;

    async fn query_triple(frontend: &Instance, sql: &str) -> (i64, Option<i64>, Option<i64>) {
        use datatypes::arrow::array::{Array, TimestampMillisecondArray};

        let output = execute_sql(frontend, sql).await;
        let batches = match output.data {
            OutputData::RecordBatches(batches) => batches,
            OutputData::Stream(stream) => RecordBatches::try_collect(stream).await.unwrap(),
            OutputData::AffectedRows(rows) => panic!("unexpected affected rows: {rows}"),
        };
        let batch = &batches.iter().next().unwrap();
        let cnt = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        let min_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        let max_col = batch
            .column(2)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        let min_ts = (!min_col.is_null(0)).then(|| min_col.value(0));
        let max_ts = (!max_col.is_null(0)).then(|| max_col.value(0));
        (cnt, min_ts, max_ts)
    }

    // 1. Empty distributed table: `(0, NULL, NULL)`. Empty region read sets
    // publish `Exact(0)` regardless of `experimental_metadata_aggr`, folding
    // both enabled and disabled plans to `PlaceholderRowExec`.
    let all_sql = "SELECT count(*), min(ts), max(ts) FROM ts_extrema";
    assert_eq!(query_triple(frontend, all_sql).await, (0, None, None));
    let empty_plan = explain_count(frontend, all_sql).await;
    assert!(
        !empty_plan.contains("SeqScan:") && empty_plan.contains("PlaceholderRowExec"),
        "unexpected empty plan:\n{empty_plan}"
    );

    // 2. Settled SSTs across 2 regions: answered without scanning SSTs when enabled.
    execute_sql(
        frontend,
        "INSERT INTO ts_extrema VALUES ('a', 500, 0), ('z', 600, 0)",
    )
    .await;
    execute_sql(frontend, "ADMIN FLUSH_TABLE('ts_extrema')").await;
    execute_sql(
        frontend,
        "INSERT INTO ts_extrema VALUES
            ('a', 1000, 1), ('a', 2000, 2), ('z', 1500, 3), ('z', 2500, 4)",
    )
    .await;
    execute_sql(frontend, "ADMIN FLUSH_TABLE('ts_extrema')").await;

    assert_eq!(
        query_triple(frontend, all_sql).await,
        (6, Some(500), Some(2500))
    );
    let exact_plan = explain_count(frontend, all_sql).await;
    assert_eq!(
        exact_plan.contains("SeqScan:"),
        !enabled,
        "unexpected settled plan:\n{exact_plan}"
    );

    // 3. Active memtable rows + filtered range: PartialStatAggrExec on both datanodes.
    execute_sql(
        frontend,
        "INSERT INTO ts_extrema VALUES ('a', 900, 5), ('z', 3500, 6)",
    )
    .await;
    let filtered_sql = "SELECT count(*), min(ts), max(ts) FROM ts_extrema WHERE ts >= 800";
    assert_eq!(
        query_triple(frontend, filtered_sql).await,
        (6, Some(900), Some(3500))
    );
    let split_plan = explain_count(frontend, filtered_sql).await;
    assert!(split_plan.contains("__count_state"), "{split_plan}");
    assert!(split_plan.contains("__min_state"), "{split_plan}");
    assert!(split_plan.contains("__max_state"), "{split_plan}");
    assert_eq!(
        split_plan.matches("PartialStatAggrExec").count(),
        if enabled { 2 } else { 0 },
        "{split_plan}"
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
    assert_count_and_scan_sql(frontend, COUNT_SQL, expected, expect_scan).await;
}

async fn assert_count(frontend: &Instance, sql: &str, expected: i64) {
    assert_eq!(count_rows(frontend, sql).await, expected, "{sql}");
}

async fn assert_count_and_scan_sql(
    frontend: &Instance,
    sql: &str,
    expected: i64,
    expect_scan: bool,
) {
    assert_count(frontend, sql, expected).await;

    // ANALYZE includes the actual region plan below the frontend MergeScan.
    let plan = explain_count(frontend, sql).await;
    assert_eq!(
        plan.contains("SeqScan:"),
        expect_scan,
        "unexpected region plan:
{plan}"
    );
    if !expect_scan {
        assert!(
            plan.contains("PlaceholderRowExec"),
            "expected the region scan to be replaced by a literal projection:
{plan}"
        );
    }
}

async fn explain_count(frontend: &Instance, sql: &str) -> String {
    execute_sql(frontend, &format!("EXPLAIN ANALYZE {sql}"))
        .await
        .data
        .pretty_print()
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_count_fulltext_terms_standalone() {
    common_telemetry::init_default_ut_logging();
    let standalone = GreptimeDbStandaloneBuilder::new("metadata_count_fulltext_terms")
        .with_mito_config(term_count_config())
        .build()
        .await;
    check_fulltext_term_counts(standalone.fe_instance()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_count_fulltext_terms_distributed() {
    common_telemetry::init_default_ut_logging();
    let cluster = GreptimeDbClusterBuilder::new("metadata_count_fulltext_terms_dist")
        .await
        .with_datanodes(2)
        .with_mito_config(term_count_config())
        .build(false)
        .await;
    check_fulltext_term_counts(cluster.fe_instance()).await;
}

fn term_count_config() -> MitoConfig {
    MitoConfig {
        experimental_metadata_aggr: true,
        schedule_compaction_after_edit: false,
        ..Default::default()
    }
}

/// Counts over `matches_term` conjunctions on a native fulltext column must
/// equal the counts over the same rows without an index, whether or not the
/// postings answer them.
async fn check_fulltext_term_counts(frontend: &Instance) {
    for (table, index) in [
        ("ft_count", "FULLTEXT INDEX WITH (backend = 'inverted')"),
        ("ft_truth", ""),
    ] {
        execute_sql(
            frontend,
            &format!(
                "CREATE TABLE {table} (
                    host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, msg STRING {index}
                ) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')
                ENGINE=mito WITH (append_mode = 'true')"
            ),
        )
        .await;
        execute_sql(
            frontend,
            &format!(
                "INSERT INTO {table} VALUES
                    ('a', 1000, 'ERROR disk full'), ('a', 2000, 'error: terror'),
                    ('a', 3000, NULL), ('z', 1000, 'error_code=7'),
                    ('z', 2000, 'warn disk'), ('z', 3000, 'Error retry disk')"
            ),
        )
        .await;
        execute_sql(frontend, &format!("ADMIN FLUSH_TABLE('{table}')")).await;
        execute_sql(
            frontend,
            &format!(
                "INSERT INTO {table} VALUES
                    ('a', 4000, 'error disk'), ('z', 4000, 'terror'), ('z', 5000, 'ok error')"
            ),
        )
        .await;
        execute_sql(frontend, &format!("ADMIN FLUSH_TABLE('{table}')")).await;
        execute_sql(
            frontend,
            &format!("INSERT INTO {table} VALUES ('a', 6000, 'error'), ('z', 6000, 'disk error')"),
        )
        .await;
    }

    // (filter, whether the postings count the flushed files, whether the
    // proven rows of the files they don't count are read)
    for (filter, counted, selected) in [
        ("matches_term(lower(msg), 'error')", true, false),
        ("matches(msg, 'Error')", true, false),
        ("matches(msg, 'error -disk')", true, false),
        (
            "matches_term(lower(msg), 'error') AND matches_term(lower(msg), 'disk')",
            true,
            false,
        ),
        ("matches_term(lower(msg), 'error') AND ts >= 0", true, false),
        ("matches_term(lower(msg), 'missing')", true, false),
        (
            "matches_term(lower(msg), 'error') AND host = 'a'",
            true,
            false,
        ),
        ("matches(msg, 'error disk')", true, false),
        (
            "matches_term(lower(msg), 'warn') OR matches_term(lower(msg), 'retry')",
            true,
            false,
        ),
        (
            "(matches_term(lower(msg), 'warn') OR matches_term(lower(msg), 'missing')) \
             AND NOT matches_term(lower(msg), 'full')",
            true,
            false,
        ),
        // The simplifier rewrites the negated disjunction into two negated
        // terms before it reaches the scan.
        (
            "matches_term(lower(msg), 'terror') \
             AND NOT (matches_term(lower(msg), 'disk') OR matches_term(lower(msg), 'ok'))",
            true,
            false,
        ),
        // Files cut by the time range are counted from their proven rows.
        (
            "matches_term(lower(msg), 'error') AND ts >= 2000",
            true,
            true,
        ),
        (
            "matches(msg, 'error -disk') AND ts >= 2000 AND ts < 3000",
            false,
            true,
        ),
        // A negation alone or inside a disjunction, disjunctions with other
        // conditions, and terms that are not single tokens are scanned.
        (
            "matches_term(lower(msg), 'error') OR NOT matches_term(lower(msg), 'disk')",
            false,
            false,
        ),
        (
            "matches_term(lower(msg), 'error') OR host = 'a'",
            false,
            false,
        ),
        (
            "(matches_term(lower(msg), 'error') AND matches_term(lower(msg), 'disk')) \
             OR matches_term(lower(msg), 'warn')",
            false,
            false,
        ),
        ("NOT matches_term(lower(msg), 'error')", false, false),
        ("matches_term(lower(msg), 'error_code')", false, false),
        ("matches_term(msg, 'error')", false, false),
    ] {
        let truth = count_rows(
            frontend,
            &format!("SELECT count(*) FROM ft_truth WHERE {filter}"),
        )
        .await;
        let sql = format!("SELECT count(*) FROM ft_count WHERE {filter}");
        assert_count(frontend, &sql, truth).await;
        let plan = explain_count(frontend, &sql).await;
        assert_eq!(
            plan.contains("PartialStatAggrExec"),
            counted,
            "{sql}: {plan}"
        );
        assert_eq!(plan.contains("UnionExec"), selected, "{sql}: {plan}");
    }

    // Shapes whose filter or aggregate the postings cannot answer are not
    // counted from postings and match the unindexed table. Some return the
    // same number either way on this data, so the plan is checked too.
    for query in [
        "SELECT count(*), min(ts) FROM {t} WHERE matches_term(lower(msg), 'error')",
        "SELECT count(msg) FROM {t} WHERE matches_term(lower(msg), 'error')",
        "SELECT count(*) FROM {t} WHERE matches_term(lower(msg), 'error') AND msg LIKE '%disk%'",
        "SELECT count(*) FROM {t} WHERE matches_term(lower(msg), 'error') OR host = 'a'",
        "SELECT count(*) FROM (SELECT * FROM {t} WHERE matches_term(lower(msg), 'error') LIMIT 2)",
        "SELECT count(*) FROM (SELECT host, upper(msg) AS msg FROM {t}) WHERE matches_term(lower(msg), 'error')",
        "SELECT count(*) FROM (SELECT host AS msg FROM {t}) WHERE matches_term(lower(msg), 'a')",
    ] {
        let run = async |table: &str| {
            let sql = query.replace("{t}", table);
            // Headers such as `min(ft_count.ts)` name the table.
            let output = match execute_sql(frontend, &sql).await.data {
                OutputData::RecordBatches(batches) => batches.pretty_print().unwrap(),
                OutputData::Stream(stream) => RecordBatches::try_collect(stream)
                    .await
                    .unwrap()
                    .pretty_print()
                    .unwrap(),
                OutputData::AffectedRows(rows) => panic!("{sql}: got {rows} affected rows"),
            };
            output.replace(table, "{t}")
        };
        assert_eq!(run("ft_count").await, run("ft_truth").await, "{query}");
        let plan = explain_count(frontend, &query.replace("{t}", "ft_count")).await;
        assert!(!plan.contains("PartialStatAggrExec"), "{query}: {plan}");
    }

    // Postings count overwritten rows, so tables that deduplicate don't count.
    for (table, index) in [
        ("ft_dedup", "FULLTEXT INDEX WITH (backend = 'inverted')"),
        ("ft_dedup_truth", ""),
    ] {
        execute_sql(
            frontend,
            &format!(
                "CREATE TABLE {table} (
                    host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, msg STRING {index}
                ) ENGINE=mito"
            ),
        )
        .await;
        for values in [
            "('a', 1000, 'error one'), ('a', 2000, 'error two')",
            "('a', 1000, 'fine')",
        ] {
            execute_sql(frontend, &format!("INSERT INTO {table} VALUES {values}")).await;
            execute_sql(frontend, &format!("ADMIN FLUSH_TABLE('{table}')")).await;
        }
    }
    let filter = "matches_term(lower(msg), 'error')";
    let truth = count_rows(
        frontend,
        &format!("SELECT count(*) FROM ft_dedup_truth WHERE {filter}"),
    )
    .await;
    assert_eq!(truth, 1);
    let sql = format!("SELECT count(*) FROM ft_dedup WHERE {filter}");
    assert_count(frontend, &sql, truth).await;
    let plan = explain_count(frontend, &sql).await;
    assert!(!plan.contains("PartialStatAggrExec"), "{sql}: {plan}");

    // A rebuild indexes a column the SST predates as empty text, but the scan
    // fills in the default, so those postings must not count.
    execute_sql(
        frontend,
        "CREATE TABLE ft_added (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, v STRING)
        ENGINE=mito WITH (append_mode = 'true')",
    )
    .await;
    execute_sql(
        frontend,
        "INSERT INTO ft_added VALUES ('a', 1000, 'x'), ('a', 2000, 'y')",
    )
    .await;
    execute_sql(frontend, "ADMIN FLUSH_TABLE('ft_added')").await;
    for sql in [
        "ALTER TABLE ft_added ADD COLUMN msg STRING DEFAULT 'error timeout'",
        "ALTER TABLE ft_added MODIFY COLUMN msg SET FULLTEXT INDEX WITH (backend = 'inverted')",
        "ADMIN BUILD_INDEX('ft_added')",
    ] {
        execute_sql(frontend, sql).await;
    }
    let indexed = count_rows(
        frontend,
        "SELECT count(*) FROM information_schema.ssts_index_meta
        WHERE index_type LIKE 'fulltext%' AND table_id = (
            SELECT table_id FROM information_schema.tables WHERE table_name = 'ft_added'
        )",
    )
    .await;
    assert!(indexed > 0, "the old SST was not reindexed");
    assert_count(
        frontend,
        "SELECT count(*) FROM ft_added WHERE matches_term(lower(msg), 'error')",
        2,
    )
    .await;
    // The selection still splits the scan; only the old SST stays residual.
    let sql =
        "SELECT host, count(*) FROM ft_added WHERE matches_term(lower(msg), 'error') GROUP BY host";
    let plan = explain_count(frontend, sql).await;
    assert!(plan.contains("UnionExec"), "{plan}");
    let output = execute_sql(frontend, sql).await.data.pretty_print().await;
    assert_eq!(
        output,
        "\
+------+----------+
| host | count(*) |
+------+----------+
| a    | 2        |
+------+----------+",
    );
}

/// Returns the result of a COUNT without GROUP BY, which must be one non-NULL row.
async fn count_rows(frontend: &Instance, sql: &str) -> i64 {
    let output = execute_sql(frontend, sql).await;
    let batches = match output.data {
        OutputData::RecordBatches(batches) => batches,
        OutputData::Stream(stream) => RecordBatches::try_collect(stream).await.unwrap(),
        OutputData::AffectedRows(rows) => panic!("{sql}: got {rows} affected rows"),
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
    let [Some(count)] = counts[..] else {
        panic!("{sql}: expected one COUNT row, got {counts:?}");
    };
    count
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fulltext_term_selection_standalone() {
    common_telemetry::init_default_ut_logging();
    let standalone = GreptimeDbStandaloneBuilder::new("fulltext_term_selection")
        .with_mito_config(term_count_config())
        .build()
        .await;
    check_fulltext_term_selection(standalone.fe_instance()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fulltext_term_selection_distributed() {
    common_telemetry::init_default_ut_logging();
    let cluster = GreptimeDbClusterBuilder::new("fulltext_term_selection_dist")
        .await
        .with_datanodes(2)
        .with_mito_config(term_count_config())
        .build(false)
        .await;
    check_fulltext_term_selection(cluster.fe_instance()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fulltext_term_selection_disabled() {
    common_telemetry::init_default_ut_logging();
    let standalone = GreptimeDbStandaloneBuilder::new("fulltext_term_selection_disabled")
        .with_mito_config(MitoConfig {
            experimental_metadata_aggr: false,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .build()
        .await;
    let frontend = standalone.fe_instance();
    execute_sql(
        frontend,
        "CREATE TABLE ft_off (
            host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX,
            msg STRING FULLTEXT INDEX WITH (backend = 'inverted')
        ) ENGINE=mito WITH (append_mode = 'true')",
    )
    .await;
    execute_sql(
        frontend,
        "INSERT INTO ft_off VALUES ('a', 1000, 'error'), ('b', 1000, 'fine')",
    )
    .await;
    execute_sql(frontend, "ADMIN FLUSH_TABLE('ft_off')").await;
    // Without the experimental option the grouped scan keeps its plan.
    let plan = explain_count(
        frontend,
        "SELECT host, count(*) FROM ft_off WHERE matches_term(lower(msg), 'error') GROUP BY host ORDER BY host",
    )
    .await;
    assert!(plan.contains("SeriesScan:"), "{plan}");
    assert!(!plan.contains("UnionExec"), "{plan}");
}

/// Queries that read other columns of the rows matching `matches_term`
/// filters must return the rows of the same table without an index, with
/// rows coming from files the postings prove, an unindexed file and
/// memtables.
async fn check_fulltext_term_selection(frontend: &Instance) {
    for (table, indexed) in [("ft_sel", true), ("ft_sel_truth", false)] {
        let skipping = if indexed {
            "SKIPPING INDEX WITH (granularity = '1')"
        } else {
            ""
        };
        execute_sql(
            frontend,
            &format!(
                "CREATE TABLE {table} (
                    host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, msg STRING, code INT {skipping}
                ) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')
                ENGINE=mito WITH (append_mode = 'true')"
            ),
        )
        .await;
        // Written before the index exists.
        execute_sql(
            frontend,
            &format!(
                "INSERT INTO {table} VALUES
                    ('a', 1000, 'error early', 1), ('z', 1000, 'fine', 2),
                    ('b', 1500, NULL, 3)"
            ),
        )
        .await;
        execute_sql(frontend, &format!("ADMIN FLUSH_TABLE('{table}')")).await;
        if indexed {
            execute_sql(
                frontend,
                &format!(
                    "ALTER TABLE {table} MODIFY COLUMN msg SET FULLTEXT INDEX
                    WITH (analyzer = 'English', case_sensitive = 'false', backend = 'inverted')"
                ),
            )
            .await;
        }
        execute_sql(
            frontend,
            &format!(
                "INSERT INTO {table} VALUES
                    ('a', 2000, 'ERROR disk full', 4), ('a', 3000, NULL, 5),
                    ('b', 2000, 'error: terror', 6), ('z', 2000, 'Error retry disk', 7),
                    ('z', 3000, 'warn disk', 8), ('z', 3500, 'error', NULL)"
            ),
        )
        .await;
        execute_sql(frontend, &format!("ADMIN FLUSH_TABLE('{table}')")).await;
        execute_sql(
            frontend,
            &format!(
                "INSERT INTO {table} VALUES
                    ('a', 4000, 'error disk', 9), ('z', 4000, 'terror', 10)"
            ),
        )
        .await;
    }

    // (query, whether the postings select the rows of the indexed file)
    for (query, selected) in [
        (
            "SELECT host, count(*) FROM {t} WHERE matches_term(lower(msg), 'error') GROUP BY host ORDER BY host",
            true,
        ),
        (
            "SELECT host, ts, code FROM {t} WHERE matches_term(lower(msg), 'error') ORDER BY host, ts",
            true,
        ),
        (
            "SELECT DISTINCT host FROM {t} WHERE matches_term(lower(msg), 'disk') ORDER BY host",
            true,
        ),
        (
            "SELECT host, ts FROM {t} WHERE matches(msg, 'error -disk') AND ts >= 2000 ORDER BY host, ts",
            true,
        ),
        (
            "SELECT ts FROM {t} WHERE matches_term(lower(msg), 'error') AND host = 'z' ORDER BY ts",
            true,
        ),
        // Only z/3500 of the indexed file passes both the terms and the time.
        (
            "SELECT host, ts FROM {t} WHERE matches(msg, 'error -disk') AND ts > 2000 ORDER BY host, ts",
            true,
        ),
        // The top rows come from the memtable and the indexed file. A
        // time-index Top-K keeps its own scan instead of the split.
        (
            "SELECT host, ts FROM {t} WHERE matches_term(lower(msg), 'error') ORDER BY ts DESC, host LIMIT 3",
            false,
        ),
        (
            "SELECT host, ts FROM {t} WHERE matches_term(lower(msg), 'missing') ORDER BY host, ts",
            true,
        ),
        (
            "SELECT host, ts FROM {t} WHERE matches(msg, 'warn retry') ORDER BY host, ts",
            true,
        ),
        (
            "SELECT host, ts FROM {t} WHERE (matches_term(lower(msg), 'warn') \
             OR matches_term(lower(msg), 'terror')) AND NOT matches_term(lower(msg), 'disk') \
             ORDER BY host, ts",
            true,
        ),
        // Conditions on other columns filter the proven rows.
        (
            "SELECT host, ts FROM {t} WHERE matches_term(lower(msg), 'error') AND code > 4 ORDER BY host, ts",
            true,
        ),
        (
            "SELECT host, ts FROM {t} WHERE matches(msg, 'error disk') \
             AND (code > 6 OR host = 'b') AND code IS NOT NULL ORDER BY host, ts",
            true,
        ),
        (
            "SELECT host, ts FROM {t} WHERE matches_term(lower(msg), 'error') AND code = 7 ORDER BY host, ts",
            true,
        ),
        (
            "SELECT host, max(code) AS m FROM {t} WHERE matches_term(lower(msg), 'disk') \
             AND ts >= 2000 AND code < 9 GROUP BY host ORDER BY host",
            true,
        ),
        (
            "SELECT count(*) FROM {t} WHERE matches_term(lower(msg), 'error') AND code > 4",
            true,
        ),
        (
            "SELECT count(*) FROM {t} WHERE matches_term(lower(msg), 'error') AND ts >= 2500",
            true,
        ),
        (
            "SELECT count(code) AS c FROM {t} WHERE matches_term(lower(msg), 'error') AND host <> 'a'",
            true,
        ),
        // The text column is read, a term sits in a disjunction with a
        // negation, or an output is computed.
        (
            "SELECT host, ts FROM {t} WHERE matches_term(lower(msg), 'error') \
             AND (code > 4 OR msg = 'error') ORDER BY host, ts",
            false,
        ),
        (
            "SELECT host, ts FROM {t} WHERE matches_term(lower(msg), 'error') \
             AND msg LIKE '%disk%' ORDER BY host, ts",
            false,
        ),
        (
            "SELECT count(msg) AS c FROM {t} WHERE matches_term(lower(msg), 'error')",
            false,
        ),
        (
            "SELECT host, ts FROM {t} WHERE matches_term(lower(msg), 'error') \
             OR NOT matches_term(lower(msg), 'disk') ORDER BY host, ts",
            false,
        ),
        (
            "SELECT host, count(*) AS c FROM {t} WHERE matches_term(lower(msg), 'disk') \
             OR matches_term(lower(msg), 'retry') GROUP BY host ORDER BY host",
            true,
        ),
        (
            "SELECT host, ts FROM {t} WHERE matches_term(lower(msg), 'error') \
             AND matches_term(lower(host), 'z') ORDER BY host, ts",
            false,
        ),
        (
            "SELECT host, ts FROM {t} WHERE matches_term(lower(msg), 'error') OR code = 3 \
             ORDER BY host, ts",
            false,
        ),
        (
            "SELECT host, ts FROM {t} WHERE NOT matches_term(lower(msg), 'error') ORDER BY host, ts",
            false,
        ),
        (
            "SELECT host, msg FROM {t} WHERE matches_term(lower(msg), 'error') ORDER BY host, ts",
            false,
        ),
        (
            "SELECT upper(host) AS h FROM {t} WHERE matches_term(lower(msg), 'error') ORDER BY h",
            false,
        ),
    ] {
        let truth = execute_sql(frontend, &query.replace("{t}", "ft_sel_truth"))
            .await
            .data
            .pretty_print()
            .await;
        let sql = query.replace("{t}", "ft_sel");
        let output = execute_sql(frontend, &sql).await.data.pretty_print().await;
        assert_eq!(output, truth, "{sql}");
        let plan = explain_count(frontend, &sql).await;
        assert_eq!(plan.contains("UnionExec"), selected, "{sql}: {plan}");
        // The proven scan reads neither the text column nor the term filters.
        let text_free_scan = plan.lines().any(|line| {
            (line.contains("SeqScan:") || line.contains("UnorderedScan:")) && !line.contains("msg")
        });
        assert_eq!(text_free_scan, selected, "{sql}: {plan}");
    }

    // Min-max drops the indexed file of hosts below 'm'. Of the proven
    // rows of the other, z/2000 and z/3500, the skipping index on `code`
    // keeps z/2000.
    let plan = execute_sql(
        frontend,
        "EXPLAIN ANALYZE VERBOSE SELECT host, ts FROM ft_sel \
         WHERE matches_term(lower(msg), 'error') AND code = 7",
    )
    .await
    .data
    .pretty_print()
    .await;
    let proven_scans: Vec<_> = plan
        .lines()
        .filter(|line| {
            (line.contains("SeqScan:") || line.contains("UnorderedScan:")) && !line.contains("msg")
        })
        .collect();
    // The proven terms aren't looked up again for pruning.
    assert!(
        proven_scans
            .iter()
            .all(|line| !line.contains("fulltext_index_cache")),
        "{plan}"
    );
    let bloom_filtered: usize = proven_scans
        .iter()
        .flat_map(|line| line.split("\"rows_bloom_filtered\":").skip(1))
        .map(|rest| {
            rest.split(|c: char| !c.is_ascii_digit())
                .next()
                .unwrap()
                .parse::<usize>()
                .unwrap()
        })
        .sum();
    assert_eq!(bloom_filtered, 1, "{plan}");

    // The split scan has more than one partition, and an inner Top-K must
    // stay global under an outer sort in another order. The table without an
    // index can read several partitions too, so these check known rows.
    for (sql, expected) in [
        (
            "SELECT code FROM (SELECT code FROM ft_sel WHERE matches_term(lower(msg), 'error') ORDER BY code LIMIT 2) s ORDER BY code DESC",
            "+------+\n| code |\n+------+\n| 4    |\n| 1    |\n+------+",
        ),
        (
            "SELECT code FROM (SELECT code FROM ft_sel WHERE matches_term(lower(msg), 'error') ORDER BY code DESC LIMIT 3) s ORDER BY code LIMIT 1",
            "+------+\n| code |\n+------+\n| 7    |\n+------+",
        ),
    ] {
        let output = execute_sql(frontend, sql).await.data.pretty_print().await;
        assert_eq!(output, expected, "{sql}");
        let plan = explain_count(frontend, sql).await;
        assert!(plan.contains("UnionExec"), "{sql}: {plan}");
    }

    // Without postings the grouped scan keeps its per-series layout.
    let plan = explain_count(
        frontend,
        "SELECT host, count(*) FROM ft_sel_truth WHERE matches_term(lower(msg), 'error') GROUP BY host ORDER BY host",
    )
    .await;
    assert!(plan.contains("SeriesScan:"), "{plan}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fulltext_time_topk_standalone() {
    common_telemetry::init_default_ut_logging();
    let standalone = GreptimeDbStandaloneBuilder::new("fulltext_time_topk")
        .with_mito_config(term_count_config())
        .build()
        .await;
    check_fulltext_time_topk(standalone.fe_instance()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fulltext_time_topk_distributed() {
    common_telemetry::init_default_ut_logging();
    let cluster = GreptimeDbClusterBuilder::new("fulltext_time_topk_dist")
        .await
        .with_datanodes(2)
        .with_mito_config(term_count_config())
        .build(false)
        .await;
    check_fulltext_time_topk(cluster.fe_instance()).await;
}

/// A sort keeping the first rows by time over `matches_term` filters must
/// return the rows of the same table without an index, and narrow the
/// proven file rows of the queries marked so.
async fn check_fulltext_time_topk(frontend: &Instance) {
    let patterns = ["error disk", "error", "ok", "Error retry"];
    for (table, index) in [
        ("ft_topk", "FULLTEXT INDEX WITH (backend = 'inverted')"),
        ("ft_topk_truth", ""),
    ] {
        execute_sql(
            frontend,
            &format!(
                "CREATE TABLE {table} (
                    host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, msg STRING {index}
                ) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')
                ENGINE=mito WITH (append_mode = 'true')"
            ),
        )
        .await;
        // Two files whose rows tie on ts across hosts.
        for base in [0, 40] {
            let values: Vec<_> = (0..40)
                .flat_map(|i| {
                    let ts = (base + i + 1) * 1000;
                    [
                        format!("('a', {ts}, '{}')", patterns[i % 4]),
                        format!("('z', {ts}, '{}')", patterns[(i + 1) % 4]),
                    ]
                })
                .collect();
            execute_sql(
                frontend,
                &format!("INSERT INTO {table} VALUES {}", values.join(",")),
            )
            .await;
            execute_sql(frontend, &format!("ADMIN FLUSH_TABLE('{table}')")).await;
        }
        // In one file with both hosts 'a' and 'b': the newest `error` row has
        // `disk`, and the two newest `error` rows are of host 'b'.
        execute_sql(
            frontend,
            &format!(
                "INSERT INTO {table} VALUES
                    ('b', 98000, 'error disk'), ('b', 97000, 'error'), ('b', 96500, 'error'),
                    ('a', 96000, 'error'), ('a', 94000, 'error'), ('b', 93000, 'Error')"
            ),
        )
        .await;
        execute_sql(frontend, &format!("ADMIN FLUSH_TABLE('{table}')")).await;
        execute_sql(
            frontend,
            &format!("INSERT INTO {table} VALUES ('a', 200000, 'error disk newest')"),
        )
        .await;
    }

    let term = "matches_term(lower(msg), 'error')";
    // (where clause, order and limit, whether the file reads are narrowed).
    // `None` where dynamic filters may skip the narrowed files: the result
    // rows are all in the memtable or in files that aren't narrowed.
    for (filter, order, narrowed) in [
        (term.to_string(), "ts DESC, host LIMIT 3", Some(true)),
        (term.to_string(), "ts ASC, host LIMIT 3", Some(true)),
        // Only the rows are checked: whether a query with an offset is
        // narrowed is not part of this contract.
        (term.to_string(), "ts DESC, host LIMIT 3 OFFSET 2", None),
        (term.to_string(), "ts DESC, host LIMIT 1", None),
        (
            "matches(msg, 'error -disk')".to_string(),
            "ts DESC, host LIMIT 1",
            Some(true),
        ),
        (
            "matches_term(lower(msg), 'ok') OR matches_term(lower(msg), 'retry')".to_string(),
            "ts DESC, host LIMIT 3",
            Some(true),
        ),
        // The file with host 'b' isn't narrowed.
        (format!("{term} AND host = 'a'"), "ts DESC LIMIT 2", None),
        // The newest proven rows of the file with hosts 'a' and 'b' are of
        // host 'b', so narrowing to them would drop a/96000.
        (
            format!("{term} AND host <> 'b'"),
            "ts DESC, host LIMIT 2",
            Some(false),
        ),
        (
            format!("{term} AND ts >= 50000"),
            "ts DESC, host LIMIT 3",
            Some(true),
        ),
        // Files cut by the time range keep every matching row.
        (
            format!("{term} AND ts >= 50000 AND ts < 60000"),
            "ts DESC, host LIMIT 3",
            Some(false),
        ),
        (term.to_string(), "host, ts DESC LIMIT 3", Some(false)),
        (
            format!("{term} AND length(msg) > 5"),
            "ts DESC, host LIMIT 3",
            Some(false),
        ),
    ] {
        let rows = |table: &str| {
            format!("SELECT host, ts, msg FROM {table} WHERE {filter} ORDER BY {order}")
        };
        let truth = execute_sql(frontend, &rows("ft_topk_truth"))
            .await
            .data
            .pretty_print()
            .await;
        let sql = rows("ft_topk");
        let output = execute_sql(frontend, &sql).await.data.pretty_print().await;
        assert_eq!(output, truth, "{sql}");
        let Some(narrowed) = narrowed else {
            continue;
        };
        let plan = execute_sql(frontend, &format!("EXPLAIN ANALYZE VERBOSE {sql}"))
            .await
            .data
            .pretty_print()
            .await;
        let skipped: usize = plan
            .split("\"time_topk_filtered_rows\":")
            .skip(1)
            .map(|rest| {
                rest.split(|c: char| !c.is_ascii_digit())
                    .next()
                    .unwrap()
                    .parse::<usize>()
                    .unwrap()
            })
            .sum();
        assert_eq!(skipped > 0, narrowed, "{sql}: {plan}");
    }
}

/// Registers the tokenizer `test_alnum`, its phrase function `test_phrase`
/// and its prefix function `test_prefix`. Must run before any instance is
/// built.
fn register_test_tokenizer() {
    static REGISTER: Once = Once::new();
    REGISTER.call_once(|| {
        assert!(common_base::tokenizer::register_tokenizer(
            "test_alnum",
            Arc::new(LowercaseAlnum)
        ));
        assert!(register_phrase_function("test_phrase", "test_alnum"));
        assert!(register_prefix_function("test_prefix", "test_alnum"));
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fulltext_tokenizer_ddl() {
    common_telemetry::init_default_ut_logging();
    register_test_tokenizer();
    let standalone = GreptimeDbStandaloneBuilder::new("fulltext_tokenizer_ddl")
        .build()
        .await;
    let frontend: &Instance = standalone.fe_instance();
    for (table, index) in [
        (
            "ft_tok",
            "FULLTEXT INDEX WITH (backend = 'inverted', tokenizer = 'test_alnum')",
        ),
        ("ft_tok_truth", ""),
    ] {
        execute_sql(
            frontend,
            &format!(
                "CREATE TABLE {table} (ts TIMESTAMP TIME INDEX, msg STRING {index}) ENGINE=mito"
            ),
        )
        .await;
    }
    let show = execute_sql(frontend, "SHOW CREATE TABLE ft_tok")
        .await
        .data
        .pretty_print()
        .await;
    assert!(show.contains("tokenizer = 'test_alnum'"), "{show}");

    // A flush indexes the column with the tokenizer.
    execute_sql(
        frontend,
        "INSERT INTO ft_tok VALUES (1000, 'connection reset')",
    )
    .await;
    execute_sql(frontend, "ADMIN FLUSH_TABLE('ft_tok')").await;
    let indexes = execute_sql(
        frontend,
        "SELECT index_type FROM information_schema.ssts_index_meta WHERE table_id = \
         (SELECT table_id FROM information_schema.tables WHERE table_name = 'ft_tok')",
    )
    .await
    .data
    .pretty_print()
    .await;
    assert!(indexes.contains("fulltext_inverted"), "{indexes}");

    // A tokenizer index always records positions, so a rebuild leaves a
    // column that asks for them consistent.
    for sql in [
        "CREATE TABLE ft_tok_pos (ts TIMESTAMP TIME INDEX, msg STRING FULLTEXT INDEX \
         WITH (backend = 'inverted', tokenizer = 'test_alnum', positions = 'true')) ENGINE=mito",
        "INSERT INTO ft_tok_pos VALUES (1000, 'connection reset')",
        "ADMIN FLUSH_TABLE('ft_tok_pos')",
        "ADMIN BUILD_INDEX('ft_tok_pos')",
    ] {
        execute_sql(frontend, sql).await;
    }

    // ALTER can't carry a tokenizer, so setting the index again keeps it,
    // also after the index was unset.
    for sql in [
        "ALTER TABLE ft_tok MODIFY COLUMN msg SET FULLTEXT INDEX WITH (backend = 'inverted')",
        "ALTER TABLE ft_tok MODIFY COLUMN msg UNSET FULLTEXT INDEX",
        "ALTER TABLE ft_tok MODIFY COLUMN msg SET FULLTEXT INDEX WITH (backend = 'inverted')",
    ] {
        execute_sql(frontend, sql).await;
    }
    let show = execute_sql(frontend, "SHOW CREATE TABLE ft_tok")
        .await
        .data
        .pretty_print()
        .await;
    assert!(show.contains("tokenizer = 'test_alnum'"), "{show}");

    // DDL that would leave a column indexed with an unknown tokenizer, set
    // one through ALTER, move an inherited one to Bloom, or give a JSON path
    // one, fails.
    for (sql, expected) in [
        (
            "CREATE TABLE ft_tok_unknown (ts TIMESTAMP TIME INDEX, msg STRING \
             FULLTEXT INDEX WITH (backend = 'inverted', tokenizer = 'missing'))",
            "unknown tokenizer 'missing'",
        ),
        (
            "ALTER TABLE ft_tok_truth MODIFY COLUMN msg SET FULLTEXT INDEX \
             WITH (backend = 'inverted', tokenizer = 'test_alnum')",
            "setting 'tokenizer'",
        ),
        (
            "ALTER TABLE ft_tok MODIFY COLUMN msg SET FULLTEXT INDEX WITH (backend = 'bloom')",
            "tokenizer requires backend 'inverted'",
        ),
        (
            "CREATE TABLE ft_tok_json (ts TIMESTAMP TIME INDEX, j JSON2 (msg STRING \
             FULLTEXT INDEX WITH (backend = 'inverted', tokenizer = 'test_alnum')))",
            "does not support 'tokenizer'",
        ),
    ] {
        let err = SqlQueryHandler::do_query(frontend, sql, QueryContext::arc())
            .await
            .remove(0)
            .err()
            .unwrap_or_else(|| panic!("{sql} succeeded"));
        let err = format!("{err:?}");
        assert!(err.contains(expected), "{sql}: {err}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fulltext_tokenizer_standalone() {
    common_telemetry::init_default_ut_logging();
    register_test_tokenizer();
    let standalone = GreptimeDbStandaloneBuilder::new("fulltext_tokenizer")
        .with_mito_config(term_count_config())
        .build()
        .await;
    check_fulltext_tokenizer(standalone.fe_instance()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fulltext_tokenizer_distributed() {
    common_telemetry::init_default_ut_logging();
    register_test_tokenizer();
    let cluster = GreptimeDbClusterBuilder::new("fulltext_tokenizer_dist")
        .await
        .with_datanodes(2)
        .with_mito_config(term_count_config())
        .build(false)
        .await;
    check_fulltext_tokenizer(cluster.fe_instance()).await;
}

/// Token function calls on a column indexed with their tokenizer must return
/// the rows of the same table without an index, over files and memtables.
async fn check_fulltext_tokenizer(frontend: &Instance) {
    for (table, index) in [
        (
            "ft_tok",
            "FULLTEXT INDEX WITH (backend = 'inverted', tokenizer = 'test_alnum')",
        ),
        ("ft_tok_truth", ""),
    ] {
        execute_sql(
            frontend,
            &format!(
                "CREATE TABLE {table} (
                    host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, msg STRING {index}
                ) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')
                ENGINE=mito WITH (append_mode = 'true')"
            ),
        )
        .await;
        execute_sql(
            frontend,
            &format!(
                "INSERT INTO {table} VALUES
                    ('a', 1000, 'Connection reset by peer'), ('a', 2000, 'connection, RESET!'),
                    ('a', 3000, NULL), ('z', 1000, 'reset connection'),
                    ('z', 2000, 'connection connection reset'), ('z', 3000, 'resetting connections')"
            ),
        )
        .await;
        execute_sql(frontend, &format!("ADMIN FLUSH_TABLE('{table}')")).await;
        execute_sql(
            frontend,
            &format!(
                "INSERT INTO {table} VALUES
                    ('a', 4000, 'connection reset again'), ('z', 4000, 'Connection-Reset')"
            ),
        )
        .await;
    }

    // (filter, whether the postings count the flushed file)
    for (filter, counted) in [
        ("test_phrase(msg, 'connection reset')", true),
        ("test_phrase(msg, 'CONNECTION')", true),
        (
            "test_phrase(msg, 'reset') AND NOT test_phrase(msg, 'connection reset')",
            true,
        ),
        (
            "test_phrase(msg, 'connection reset') OR test_phrase(msg, 'reset connection')",
            true,
        ),
        ("test_phrase(msg, 'connection reset') AND host = 'a'", true),
        // The postings of a tokenizer don't decide other term functions.
        ("matches_term(lower(msg), 'connection')", false),
        (
            "test_phrase(msg, 'connection') AND matches_term(lower(msg), 'reset')",
            false,
        ),
        // A phrase without tokens matches nothing.
        ("test_phrase(msg, '...')", true),
        ("test_prefix(msg, 'conn')", true),
        // Indexed tokens are lowercase, and a prefix is compared as given.
        ("test_prefix(msg, 'Conn')", true),
        (
            "test_prefix(msg, 'reset') AND NOT test_prefix(msg, 'resetting')",
            true,
        ),
        // One count decides the calls of one function.
        (
            "test_prefix(msg, 'conn') AND test_phrase(msg, 'reset')",
            false,
        ),
        // The postings prune by a slop but don't count it.
        ("test_phrase(msg, 'reset connection', 2)", false),
        (
            "test_phrase(msg, 'connection reset', 1) OR test_phrase(msg, 'reset peer', 1)",
            false,
        ),
    ] {
        let truth = count_rows(
            frontend,
            &format!("SELECT count(*) FROM ft_tok_truth WHERE {filter}"),
        )
        .await;
        let sql = format!("SELECT count(*) FROM ft_tok WHERE {filter}");
        assert_count(frontend, &sql, truth).await;
        let plan = explain_count(frontend, &sql).await;
        assert_eq!(
            plan.contains("PartialStatAggrExec"),
            counted,
            "{sql}: {plan}"
        );
    }

    // The selected rows, not only their count, match the table without an
    // index. A positive phrase splits the scan into proven and residual parts.
    for (filter, split) in [
        ("test_phrase(msg, 'connection reset')", true),
        (
            "test_phrase(msg, 'reset') AND NOT test_phrase(msg, 'connection reset')",
            false,
        ),
        (
            "test_phrase(msg, 'connection reset') OR test_phrase(msg, 'reset connection')",
            false,
        ),
        ("test_prefix(msg, 'resett')", true),
        (
            "test_prefix(msg, 'resett') OR test_phrase(msg, 'connection reset')",
            false,
        ),
        ("test_phrase(msg, 'reset connection', 2)", false),
    ] {
        let query = format!("SELECT host, ts FROM {{t}} WHERE {filter} ORDER BY host, ts");
        let truth = execute_sql(frontend, &query.replace("{t}", "ft_tok_truth"))
            .await
            .data
            .pretty_print()
            .await;
        let sql = query.replace("{t}", "ft_tok");
        let output = execute_sql(frontend, &sql).await.data.pretty_print().await;
        assert_eq!(output, truth, "{sql}");
        if split {
            let plan = explain_count(frontend, &sql).await;
            assert!(plan.contains("UnionExec"), "{sql}: {plan}");
        }
    }
}
