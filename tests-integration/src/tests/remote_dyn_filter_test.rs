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

use common_base::memory_limit::MemoryLimit;
use common_base::readable_size::ReadableSize;
use common_query::{Output, OutputData};
use common_recordbatch::RecordBatches;
use frontend::instance::Instance;
use query::datafusion::QUERY_PARALLELISM_HINT;
use query::options::QUERY_ENABLE_REMOTE_DYNAMIC_FILTER_PUSHDOWN;
use query::options::QueryOptions;
use serde_json::Value;
use servers::query_handler::sql::SqlQueryHandler;
use session::context::QueryContext;

use crate::cluster::GreptimeDbClusterBuilder;
use crate::test_util::{execute_sql, execute_sql_and_expect};
use crate::tests;

#[tokio::test(flavor = "multi_thread")]
async fn test_remote_dyn_filter_join_e2e() {
    common_telemetry::init_default_ut_logging();

    let distributed = tests::create_distributed_instance("test_remote_dyn_filter_join_e2e").await;
    let frontend = distributed.frontend();

    prepare_remote_dyn_filter_tables(&frontend).await;

    let join_sql = remote_dyn_filter_join_sql();
    let result = output_to_pretty_string(
        execute_sql_with_query_parallelism_one(&frontend, join_sql, true).await,
    )
    .await;
    assert_eq!(
        result,
        r#"+---+------+
| k | v    |
+---+------+
| 2 | 20.0 |
| 4 | 40.0 |
+---+------+"#
    );

    let explain_sql = format!("EXPLAIN ANALYZE VERBOSE {join_sql}");
    let explain = output_to_pretty_string(
        execute_sql_with_query_parallelism_one(&frontend, &explain_sql, true).await,
    )
    .await;

    assert_contains(&explain, "HashJoinExec: mode=CollectLeft");
    assert_contains(&explain, "MergeScanExec");
    assert_seq_scan_has_dyn_filter(&explain);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_remote_dyn_filter_left_join_e2e() {
    common_telemetry::init_default_ut_logging();

    let distributed =
        tests::create_distributed_instance("test_remote_dyn_filter_left_join_e2e").await;
    let frontend = distributed.frontend();

    prepare_remote_dyn_filter_tables(&frontend).await;
    execute_sql(
        &frontend,
        r#"
        INSERT INTO rdf_build(k, ts) VALUES (9, 9000)
        "#,
    )
    .await;

    let join_sql = remote_dyn_filter_left_join_sql();
    let result = output_to_pretty_string(
        execute_sql_with_query_parallelism_one(&frontend, join_sql, true).await,
    )
    .await;
    assert_eq!(
        result,
        r#"+---+------+
| k | v    |
+---+------+
| 2 | 20.0 |
| 4 | 40.0 |
| 9 | -1.0 |
+---+------+"#
    );

    let explain_sql = format!("EXPLAIN ANALYZE VERBOSE {join_sql}");
    let explain = output_to_pretty_string(
        execute_sql_with_query_parallelism_one(&frontend, &explain_sql, true).await,
    )
    .await;

    assert_contains(&explain, "HashJoinExec: mode=CollectLeft, join_type=Left");
    assert_contains(&explain, "MergeScanExec");
    // RDF is best-effort, so this tiny query may finish before the runtime
    // predicate is fanned out. Only assert that RDF was planned for the scan.
    assert_seq_scan_has_dyn_filter(&explain);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_remote_dyn_filter_multi_column_join_e2e() {
    common_telemetry::init_default_ut_logging();

    let distributed =
        tests::create_distributed_instance("test_remote_dyn_filter_multi_column_join_e2e").await;
    let frontend = distributed.frontend();

    prepare_remote_dyn_filter_multi_column_tables(&frontend).await;

    let join_sql = remote_dyn_filter_multi_column_join_sql();
    let result = output_to_pretty_string(
        execute_sql_with_query_parallelism_one(&frontend, join_sql, true).await,
    )
    .await;
    assert_eq!(
        result,
        r#"+---+----+-------+
| a | k  | v     |
+---+----+-------+
| 1 | 10 | 110.0 |
| 2 | 20 | 220.0 |
+---+----+-------+"#
    );

    let explain_sql = format!("EXPLAIN ANALYZE VERBOSE {join_sql}");
    let explain = output_to_pretty_string(
        execute_sql_with_query_parallelism_one(&frontend, &explain_sql, true).await,
    )
    .await;

    assert_contains(&explain, "HashJoinExec: mode=CollectLeft");
    assert_contains(&explain, "MergeScanExec");
    assert_seq_scan_has_dyn_filter(&explain);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_remote_dyn_filter_large_join_e2e() {
    common_telemetry::init_default_ut_logging();

    let distributed =
        tests::create_distributed_instance("test_remote_dyn_filter_large_join_e2e").await;
    let frontend = distributed.frontend();

    prepare_remote_dyn_filter_large_tables(&frontend).await;

    let join_sql = remote_dyn_filter_large_join_sql();
    let result = output_to_pretty_string(
        execute_sql_with_query_parallelism_one(&frontend, join_sql, true).await,
    )
    .await;
    assert_eq!(
        result,
        r#"+------+---------+
| k    | v       |
+------+---------+
| 3    | 30.0    |
| 129  | 1290.0  |
| 511  | 5110.0  |
| 900  | 9000.0  |
| 8195 | 81950.0 |
+------+---------+"#
    );

    let result_without_rdf = output_to_pretty_string(
        execute_sql_with_query_parallelism_one(&frontend, join_sql, false).await,
    )
    .await;
    assert_eq!(result_without_rdf, result);

    let explain_sql = format!("EXPLAIN ANALYZE VERBOSE {join_sql}");
    let explain = output_to_pretty_string(
        execute_sql_with_query_parallelism_one(&frontend, &explain_sql, true).await,
    )
    .await;

    assert_contains(&explain, "HashJoinExec: mode=CollectLeft");
    assert_contains(&explain, "MergeScanExec");
    assert_seq_scan_dyn_filter_contains(
        &explain,
        &[
            "DynamicFilter [ k@0 >= 3 AND k@0 <= 8195",
            "k@0 IN (SET) ([3, 129, 511, 900, 8195])",
        ],
    );

    let explain_without_rdf = output_to_pretty_string(
        execute_sql_with_query_parallelism_one(&frontend, &explain_sql, false).await,
    )
    .await;
    assert_no_seq_scan_dyn_filter(&explain_without_rdf);
}

/// The distributed harness has no flownode: this covers the chunked SELECT, not the Flow sink path.
#[tokio::test(flavor = "multi_thread")]
async fn test_time_range_join_chunk_select_e2e() {
    common_telemetry::init_default_ut_logging();

    let distributed =
        tests::create_distributed_instance("test_time_range_join_chunk_select_e2e").await;
    let frontend = distributed.frontend();

    for table in ["time_range_join_left", "time_range_join_right"] {
        execute_sql(
            &frontend,
            &format!("CREATE TABLE {table} (host STRING, v DOUBLE, ts TIMESTAMP TIME INDEX)"),
        )
        .await;
    }
    execute_sql(
        &frontend,
        r#"
        INSERT INTO time_range_join_left VALUES
            ('host-a', 1.0, '2024-01-01T00:59:59Z'),
            ('host-a', 2.0, '2024-01-01T01:00:00Z'),
            ('host-a', 3.0, '2024-01-01T05:59:59Z'),
            ('host-a', 4.0, '2024-01-01T06:00:00Z'),
            ('host-a', 100.0, '2024-01-02T00:00:00Z')
        "#,
    )
    .await;
    execute_sql(
        &frontend,
        r#"
        INSERT INTO time_range_join_right VALUES
            ('host-a', 10.0, '2024-01-01T00:59:59Z'),
            ('host-a', 10.0, '2024-01-01T01:00:00Z'),
            ('host-a', 10.0, '2024-01-01T05:59:59Z'),
            ('host-a', 10.0, '2024-01-01T06:00:00Z'),
            ('host-a', 100.0, '2024-01-02T00:00:00Z')
        "#,
    )
    .await;
    for table in ["time_range_join_left", "time_range_join_right"] {
        execute_sql(&frontend, &format!("ADMIN FLUSH_TABLE('{table}')")).await;
    }

    let query = r#"
        SELECT
            date_bin(INTERVAL '1 day', l.ts, '2024-01-01 00:00:00') AS day,
            count(*) AS matched_count,
            sum(l.v + r.v) AS total_value,
            round(stddev_pop(l.v + r.v), 6) AS value_stddev
        FROM (
            SELECT
                host,
                ts,
                sum(v) AS v
            FROM
                time_range_join_left
            WHERE
                ts >= '2024-01-01T00:00:00Z'
                AND ts < '2024-01-02T00:00:00Z'
            GROUP BY
                host,
                ts
        ) l
        INNER JOIN (
            SELECT
                host,
                ts,
                sum(v) AS v
            FROM
                time_range_join_right
            WHERE
                ts >= '2024-01-01T00:00:00Z'
                AND ts < '2024-01-02T00:00:00Z'
            GROUP BY
                host,
                ts
        ) r ON l.host = r.host AND l.ts = r.ts
        GROUP BY
            day
    "#;
    let expected = "\
+---------------------+---------------+-------------+--------------+
| day                 | matched_count | total_value | value_stddev |
+---------------------+---------------+-------------+--------------+
| 2024-01-01T00:00:00 | 4             | 50.0        | 1.118034     |
+---------------------+---------------+-------------+--------------+";

    for enabled in [false, true] {
        let Output { data, meta } =
            execute_sql_with_time_range_join_chunk(&frontend, query, enabled).await;
        let plan = meta
            .plan
            .expect("the query output retains its physical plan");
        assert_eq!(expected, data.pretty_print().await, "enabled={enabled}");

        let metrics = query::analyze_plan_metrics_to_json_value(&plan, false).unwrap();
        let stage0 = &metrics[0]["plan"];
        let chunks = plan_nodes(stage0, "TimeRangeJoinChunkExec");
        let throttle = plan_nodes(stage0, "ThrottleExec");
        if enabled {
            assert!(!throttle.is_empty(), "{metrics}");
            let chunk = chunks
                .into_iter()
                .next()
                .unwrap_or_else(|| panic!("expected the chunked join: {metrics}"));
            for metric in [
                "chunk_segments",
                "chunk_segments_released",
                "chunk_output_rows",
            ] {
                assert_eq!(
                    chunk["metrics"][metric].as_u64(),
                    Some(4),
                    "metric {metric}: {metrics}"
                );
            }
        } else {
            assert!(chunks.is_empty(), "{metrics}");
            assert!(throttle.is_empty(), "{metrics}");
        }

        let hash_joins = plan_nodes(stage0, "HashJoinExec");
        assert_eq!(hash_joins.len(), 1, "{metrics}");
        assert_eq!(hash_joins[0]["output_rows"].as_u64(), Some(4), "{metrics}");

        // Both inputs of a partitioned join pass their rows through a repartition.
        let repartitions = plan_nodes(hash_joins[0], "RepartitionExec");
        assert_eq!(repartitions.len(), 2, "enabled={enabled}: {metrics}");
        for repartition in repartitions {
            assert_eq!(
                repartition["output_rows"].as_u64(),
                Some(4),
                "enabled={enabled}: {metrics}"
            );
        }

        let merge_scans = plan_nodes(stage0, "MergeScanExec");
        assert_eq!(merge_scans.len(), 2, "{metrics}");
        for merge_scan in merge_scans {
            assert_eq!(
                merge_scan["output_rows"].as_u64(),
                Some(4),
                "enabled={enabled}: {metrics}"
            );
        }

        for prefix in ["EXPLAIN", "EXPLAIN ANALYZE"] {
            let sql = format!("{prefix} {query}");
            let output = execute_sql_with_time_range_join_chunk(&frontend, &sql, enabled).await;
            let explain = output_to_pretty_string(output).await;
            assert_eq!(
                explain.contains("TimeRangeJoinChunkExec: join_segments=4"),
                enabled,
                "{prefix} enabled={enabled}: {explain}"
            );
            assert_eq!(
                explain.contains("ThrottleExec"),
                enabled,
                "{prefix} enabled={enabled}: {explain}"
            );
        }
    }

    // Only an input that provably writes another table keeps its time segments.
    let simple_join = r#"
        SELECT l.host, l.v + r.v AS v, l.ts
        FROM (SELECT host, ts, sum(v) AS v FROM time_range_join_left
            WHERE ts >= '2024-01-01T00:00:00Z' AND ts < '2024-01-02T00:00:00Z'
            GROUP BY host, ts) l
        INNER JOIN (SELECT host, ts, sum(v) AS v FROM time_range_join_right
            WHERE ts >= '2024-01-01T00:00:00Z' AND ts < '2024-01-02T00:00:00Z'
            GROUP BY host, ts) r ON l.host = r.host AND l.ts = r.ts
    "#;
    execute_sql(
        &frontend,
        "CREATE TABLE join_sink (host STRING, v DOUBLE, ts TIMESTAMP TIME INDEX)",
    )
    .await;
    // The same input written to an independent table keeps its segments ...
    let insert_query = format!("INSERT INTO join_sink {simple_join}");
    let Output { data, meta } =
        execute_sql_with_time_range_join_chunk(&frontend, &insert_query, true).await;
    assert!(matches!(data, OutputData::AffectedRows(4)));
    let plan = meta.plan.expect("the insert retains the plan of its input");
    let metrics = query::analyze_plan_metrics_to_json_value(&plan, false).unwrap();
    let chunk = plan_nodes(&metrics[0]["plan"], "TimeRangeJoinChunkExec");
    assert_eq!(1, chunk.len(), "{metrics}");
    let released = chunk[0]["metrics"]["chunk_segments_released"].as_u64();
    assert_eq!(Some(4), released, "every segment is released: {metrics}");
    let read_back = execute_sql(&frontend, "SELECT count(*) n, sum(v) s FROM join_sink").await;
    assert_eq!(
        "+---+------+\n| n | s    |\n+---+------+\n| 4 | 50.0 |\n+---+------+",
        read_back.data.pretty_print().await
    );

    // ... and none once it writes the table it reads.
    let self_insert = format!("INSERT INTO time_range_join_left {simple_join}");
    let Output { data, meta } =
        execute_sql_with_time_range_join_chunk(&frontend, &self_insert, true).await;
    assert!(matches!(data, OutputData::AffectedRows(4)));
    let plan = meta.plan.expect("the insert retains the plan of its input");
    let metrics = query::analyze_plan_metrics_to_json_value(&plan, false).unwrap();
    let stage = &metrics[0]["plan"];
    let no_node = |name: &str| plan_nodes(stage, name).is_empty();
    assert!(no_node("TimeRangeJoinChunkExec"), "{metrics}");
    assert!(no_node("ThrottleExec"), "{metrics}");
    assert_eq!(1, plan_nodes(stage, "HashJoinExec").len(), "{metrics}");
}

/// Real two-datanode TCP acceptance for the join-key bucket rule: a flushed dense Mito join whose
/// final aggregation groups by the first primary key both sides match on.
///
/// Each side holds one million rows: 500 keys with 500 rows in every 6h segment of `2024-01-01`, so
/// the natural-day filter splits into four segments and every key spans all of them. The row index
/// of a key and segment is its value modulo 1000 on both sides, so `v % 1000 < 50` joins the first
/// 50 rows of every one of them: the region keeps a million rows while only 100,000 join.
#[tokio::test(flavor = "multi_thread")]
async fn test_group_key_bucket_time_range_join_distributed() {
    common_telemetry::init_default_ut_logging();

    let cluster = GreptimeDbClusterBuilder::new("test_group_key_bucket_time_range_join")
        .await
        .with_datanodes(2)
        .with_real_datanode_grpc_addr(true)
        .with_frontend_real_datanode_grpc(true)
        .with_query_options(QueryOptions {
            memory_pool_size: MemoryLimit::Size(ReadableSize::mb(80)),
            ..Default::default()
        })
        .build(false)
        .await;
    let frontend = cluster.fe_instance().clone();
    prepare_group_key_bucket_tables(&frontend).await;
    let expected = gkb_expected_groups();
    let read = format!(
        "SELECT k, to_unixtime(day) AS day_secs, matched_rows, total_value FROM ({}) gkb",
        gkb_join_sql()
    );

    for (chunk, bucket, parallelism) in [
        (false, false, 2),
        (true, false, 2),
        (false, true, 2),
        (true, true, 2),
        (false, true, 1),
    ] {
        let case = format!("chunk={chunk} bucket={bucket} parallelism={parallelism}");
        let Output { data, meta } = execute_gkb(&frontend, &read, chunk, bucket, parallelism).await;
        assert_eq!(gkb_groups(data).await, expected, "{case}");

        let plan = meta.plan.expect("the query output retains its plan");
        let metrics = query::analyze_plan_metrics_to_json_value(&plan, false).unwrap();
        let stage0 = &metrics[0]["plan"];
        let (buckets, chunks) = (
            plan_nodes(stage0, "TimeRangeJoinKeyBucketExec"),
            plan_nodes(stage0, "TimeRangeJoinChunkExec"),
        );
        let joins = plan_nodes(stage0, "HashJoinExec");
        assert_eq!(joins.len(), 1, "{case}: {stage0}");
        let join_rows = joins[0]["output_rows"].as_u64();
        assert_eq!(join_rows, Some(GKB_JOIN_ROWS as u64), "{case}");
        assert_eq!(plan_nodes(stage0, "MergeScanExec").len(), 2, "{case}");

        if chunk {
            let node = chunks
                .first()
                .copied()
                .unwrap_or_else(|| panic!("the join is chunked by time: {case}: {stage0}"));
            assert_eq!(plan_metric(node, "chunk_segments"), 4, "{case}");
            assert_eq!(plan_metric(node, "chunk_segments_released"), 4, "{case}");
            let chunk_rows = plan_metric(node, "chunk_output_rows");
            assert_eq!(chunk_rows, GKB_JOIN_ROWS as u64, "{case}");
            assert!(buckets.is_empty(), "{case}: {stage0}");
        } else if bucket {
            // 44 bytes over the million rows of one side is more than half of the pool, and only a
            // join that stays in one time segment pays it: two buckets bring it back under.
            let node = buckets
                .first()
                .copied()
                .unwrap_or_else(|| panic!("the join key is bucketed: {case}: {stage0}"));
            assert_eq!(plan_metric(node, "key_buckets"), 2, "{case}: {stage0}");
            assert_eq!(plan_metric(node, "key_buckets_released"), 2, "{case}");
            let key_rows = plan_metric(node, "key_bucket_rows");
            assert_eq!(key_rows, GKB_KEYS as u64, "{case}");
            assert!(chunks.is_empty(), "{case}: {stage0}");
        } else {
            assert!(buckets.is_empty() && chunks.is_empty(), "{case}: {stage0}");
        }
    }

    // A target that never reads the join: the write plan buckets, its buckets all release, and the
    // rows read back from the target are the groups the select returned.
    let agg = "CREATE TABLE gkb_agg (k INT, bucket_day TIMESTAMP TIME INDEX, matched_rows BIGINT, total_value BIGINT, PRIMARY KEY(k)) engine=mito";
    execute_sql(&frontend, agg).await;
    let insert = format!(
        "INSERT INTO gkb_agg(k, bucket_day, matched_rows, total_value) SELECT k, day, matched_rows, total_value FROM ({}) gkb",
        gkb_join_sql()
    );
    let metrics = gkb_write_metrics(&frontend, &insert, false, true).await;
    let buckets = plan_nodes(&metrics[0]["plan"], "TimeRangeJoinKeyBucketExec");
    assert_eq!(buckets.len(), 1, "the write plan buckets: {metrics}");
    let released = plan_metric(buckets[0], "key_buckets_released");
    assert_eq!(released, 2, "{metrics}");
    assert_eq!(
        plan_metric(buckets[0], "key_bucket_rows"),
        GKB_KEYS as u64,
        "{metrics}"
    );
    let written = gkb_groups(execute_sql(&frontend, GKB_AGG_SQL).await.data).await;
    assert_eq!(written, expected, "the rows written to the target");

    // The same candidate writing back into one of its own sources is chunked neither by time nor
    // by key with both switches on, and it rewrites one row of every key, so it runs after
    // everything else.
    let write_back = format!(
        "INSERT INTO gkb_left(k, ts, v) SELECT k, day, total_value FROM ({}) gkb",
        gkb_join_sql()
    );
    let metrics = gkb_write_metrics(&frontend, &write_back, true, true).await;
    assert!(
        plan_nodes(&metrics[0]["plan"], "TimeRangeJoinKeyBucketExec").is_empty(),
        "a write over its own source is not bucketed: {metrics}"
    );
    assert!(
        plan_nodes(&metrics[0]["plan"], "TimeRangeJoinChunkExec").is_empty(),
        "a write over its own source is not chunked by time: {metrics}"
    );
}

async fn prepare_remote_dyn_filter_tables(frontend: &Arc<Instance>) {
    execute_sql(
        frontend,
        r#"
        CREATE TABLE rdf_probe(
            k INT,
            ts TIMESTAMP,
            v DOUBLE,
            TIME INDEX (ts),
            PRIMARY KEY(k)
        )
        PARTITION ON COLUMNS (k) (
            k < 2,
            k >= 2 AND k < 4,
            k >= 4 AND k < 6,
            k >= 6
        )
        engine=mito
        "#,
    )
    .await;

    execute_sql(
        frontend,
        r#"
        CREATE TABLE rdf_build(
            k INT,
            ts TIMESTAMP,
            TIME INDEX (ts),
            PRIMARY KEY(k)
        ) engine=mito
        "#,
    )
    .await;

    execute_sql(
        frontend,
        r#"
        INSERT INTO rdf_probe(k, ts, v) VALUES
            (1, 1000, 10.0),
            (2, 2000, 20.0),
            (3, 3000, 30.0),
            (4, 4000, 40.0),
            (7, 5000, 50.0)
        "#,
    )
    .await;

    execute_sql(
        frontend,
        r#"
        INSERT INTO rdf_build(k, ts) VALUES
            (2, 1000),
            (4, 2000)
        "#,
    )
    .await;
}

async fn prepare_remote_dyn_filter_multi_column_tables(frontend: &Arc<Instance>) {
    execute_sql(
        frontend,
        r#"
        CREATE TABLE rdf_multi_probe(
            a INT,
            k INT,
            ts TIMESTAMP,
            v DOUBLE,
            TIME INDEX (ts),
            PRIMARY KEY(a, k)
        )
        PARTITION ON COLUMNS (a) (
            a < 2,
            a >= 2 AND a < 3,
            a >= 3 AND a < 4,
            a >= 4
        )
        engine=mito
        "#,
    )
    .await;

    execute_sql(
        frontend,
        r#"
        CREATE TABLE rdf_multi_build(
            a INT,
            k INT,
            ts TIMESTAMP,
            TIME INDEX (ts),
            PRIMARY KEY(a, k)
        ) engine=mito
        "#,
    )
    .await;

    execute_sql(
        frontend,
        r#"
        INSERT INTO rdf_multi_probe(a, k, ts, v) VALUES
            (1, 10, 1000, 110.0),
            (1, 11, 1100, 111.0),
            (2, 10, 2000, 210.0),
            (2, 20, 2200, 220.0),
            (3, 30, 3000, 330.0),
            (4, 40, 4000, 440.0)
        "#,
    )
    .await;

    execute_sql(
        frontend,
        r#"
        INSERT INTO rdf_multi_build(a, k, ts) VALUES
            (1, 10, 1000),
            (2, 20, 2000)
        "#,
    )
    .await;
}

async fn prepare_remote_dyn_filter_large_tables(frontend: &Arc<Instance>) {
    execute_sql(
        frontend,
        r#"
        CREATE TABLE rdf_large_probe(
            k INT,
            ts TIMESTAMP,
            v DOUBLE,
            TIME INDEX (ts),
            PRIMARY KEY(k)
        )
        PARTITION ON COLUMNS (k) (
            k < 1024,
            k >= 1024 AND k < 2048,
            k >= 2048 AND k < 3072,
            k >= 3072 AND k < 4096,
            k >= 4096 AND k < 5120,
            k >= 5120 AND k < 6144,
            k >= 6144 AND k < 7168,
            k >= 7168
        )
        engine=mito
        "#,
    )
    .await;

    execute_sql(
        frontend,
        r#"
        CREATE TABLE rdf_large_build(
            k INT,
            ts TIMESTAMP,
            TIME INDEX (ts),
            PRIMARY KEY(k)
        ) engine=mito
        "#,
    )
    .await;

    for start in (0..8192).step_by(1024) {
        insert_remote_dyn_filter_large_probe_range(frontend, start, start + 1024).await;
    }
    execute_sql(frontend, "ADMIN FLUSH_TABLE('rdf_large_probe')").await;

    // Keep a few rows in memtable after flush so the same query covers both
    // flushed SST/file data and newly written memtable data.
    insert_remote_dyn_filter_large_probe_range(frontend, 8192, 8200).await;

    execute_sql(
        frontend,
        r#"
        INSERT INTO rdf_large_build(k, ts) VALUES
            (3, 3000),
            (129, 129000),
            (511, 511000),
            (900, 900000),
            (8195, 8195000)
        "#,
    )
    .await;
}

async fn insert_remote_dyn_filter_large_probe_range(
    frontend: &Arc<Instance>,
    start: usize,
    end: usize,
) {
    let values = (start..end)
        .map(|k| format!("({k}, {k}, {}.0)", k * 10))
        .collect::<Vec<_>>()
        .join(",");
    let insert_probe_sql = format!("INSERT INTO rdf_large_probe(k, ts, v) VALUES {values}");
    execute_sql(frontend, &insert_probe_sql).await;
}

fn remote_dyn_filter_join_sql() -> &'static str {
    r#"
    SELECT p.k, p.v
    FROM rdf_build b
    JOIN rdf_probe p ON p.k = b.k
    ORDER BY p.k
    "#
}

fn remote_dyn_filter_left_join_sql() -> &'static str {
    r#"
    SELECT b.k,
           CASE WHEN p.v IS NULL THEN -1.0 ELSE p.v END AS v
    FROM rdf_build b
    LEFT JOIN rdf_probe p ON p.k = b.k
    ORDER BY b.k
    "#
}

fn remote_dyn_filter_multi_column_join_sql() -> &'static str {
    r#"
    SELECT p.a, p.k, p.v
    FROM rdf_multi_build b
    JOIN rdf_multi_probe p ON p.a = b.a AND p.k = b.k
    ORDER BY p.a, p.k
    "#
}

fn remote_dyn_filter_large_join_sql() -> &'static str {
    r#"
    SELECT p.k, p.v
    FROM rdf_large_build b
    JOIN rdf_large_probe p ON p.k = b.k
    ORDER BY p.k
    "#
}

async fn output_to_pretty_string(output: Output) -> String {
    output.data.pretty_print().await
}

async fn execute_sql_with_query_parallelism_one(
    instance: &Arc<Instance>,
    sql: &str,
    remote_dyn_filter_enabled: bool,
) -> Output {
    let mut query_ctx = QueryContext::with_db_name(None);
    query_ctx.set_extension(QUERY_PARALLELISM_HINT, "1");
    if !remote_dyn_filter_enabled {
        query_ctx.set_extension(QUERY_ENABLE_REMOTE_DYNAMIC_FILTER_PUSHDOWN, "false");
    }
    SqlQueryHandler::do_query(instance.as_ref(), sql, Arc::new(query_ctx))
        .await
        .remove(0)
        .unwrap()
}

async fn execute_sql_with_time_range_join_chunk(
    instance: &Arc<Instance>,
    sql: &str,
    enabled: bool,
) -> Output {
    let mut query_ctx = QueryContext::with_db_name(None);
    query_ctx.set_extension(QUERY_PARALLELISM_HINT, "2");
    query_ctx.set_extension(
        "query.experimental_time_range_join_chunk",
        enabled.to_string(),
    );
    SqlQueryHandler::do_query(instance.as_ref(), sql, Arc::new(query_ctx))
        .await
        .remove(0)
        .unwrap()
}

fn plan_nodes<'a>(node: &'a serde_json::Value, name: &str) -> Vec<&'a serde_json::Value> {
    let mut nodes = Vec::new();
    collect_plan_nodes(node, name, &mut nodes);
    nodes
}

fn collect_plan_nodes<'a>(
    node: &'a serde_json::Value,
    name: &str,
    nodes: &mut Vec<&'a serde_json::Value>,
) {
    if node["name"] == name {
        nodes.push(node);
    }
    if let Some(children) = node["children"].as_array() {
        for child in children {
            collect_plan_nodes(child, name, nodes);
        }
    }
}

fn assert_no_seq_scan_dyn_filter(explain: &str) {
    let seq_scan_dyn_filter_lines = explain
        .lines()
        .filter(|line| line.contains("SeqScan: region=") && line.contains("\"dyn_filters\""))
        .collect::<Vec<_>>();

    assert!(
        seq_scan_dyn_filter_lines.is_empty(),
        "expected no region SeqScan line with dyn_filters; actual SeqScan dyn_filters lines:\n{}\n\nfull explain:\n{explain}",
        seq_scan_dyn_filter_lines.join("\n")
    );
}

fn assert_contains(haystack: &str, needle: &str) {
    assert!(
        haystack.contains(needle),
        "expected to find {needle:?} in:\n{haystack}"
    );
}

fn assert_seq_scan_dyn_filter_contains(explain: &str, needles: &[&str]) {
    let seq_scan_dyn_filter_lines = explain
        .lines()
        .filter(|line| line.contains("SeqScan: region=") && line.contains("\"dyn_filters\""))
        .collect::<Vec<_>>();

    assert!(
        !seq_scan_dyn_filter_lines.is_empty(),
        "expected at least one region SeqScan line with dyn_filters in:\n{explain}"
    );

    let matched_line = seq_scan_dyn_filter_lines
        .iter()
        .find(|line| needles.iter().all(|needle| line.contains(needle)));

    assert!(
        matched_line.is_some(),
        "expected one region SeqScan dyn_filters line containing all of {needles:?}; actual SeqScan dyn_filters lines:\n{}\n\nfull explain:\n{explain}",
        seq_scan_dyn_filter_lines.join("\n")
    );
}

fn assert_seq_scan_has_dyn_filter(explain: &str) {
    let has_dyn_filter = explain
        .lines()
        .any(|line| line.contains("SeqScan: region=") && line.contains("\"dyn_filters\""));

    assert!(
        has_dyn_filter,
        "expected at least one region SeqScan line with dyn_filters in:\n{explain}"
    );
}

const GKB_CHUNK_OPTION: &str = "query.experimental_time_range_join_chunk";
const GKB_BUCKET_OPTION: &str = "query.experimental_group_key_bucket";
const GKB_AGG_SQL: &str =
    "SELECT k, to_unixtime(bucket_day), matched_rows, total_value FROM gkb_agg";

/// Keys of the fixture, i.e. the groups the joined day emits.
const GKB_KEYS: i64 = 500;
/// Rows of one key inside one 6h segment.
const GKB_SEGMENT_ROWS: i64 = 500;
/// Rows of one key and segment whose value modulo 1000 keeps them in the join.
const GKB_MATCHED_ROWS: i64 = 50;
/// 6h segments of the queried natural day.
const GKB_SEGMENTS: i64 = 4;
const GKB_ROWS_PER_KEY: i64 = GKB_SEGMENT_ROWS * GKB_SEGMENTS;
const GKB_TABLE_ROWS: i64 = GKB_KEYS * GKB_ROWS_PER_KEY;
const GKB_JOIN_ROWS: i64 = GKB_KEYS * GKB_MATCHED_ROWS * GKB_SEGMENTS;
/// 2024-01-01T00:00:00Z, the start of the queried day.
const GKB_DAY_START_MILLIS: i64 = 1_704_067_200_000;
const GKB_SEGMENT_MILLIS: i64 = 6 * 60 * 60 * 1000;
const GKB_ROW_STEP_MILLIS: i64 = 43_000;
/// Value base of the right side, so a swapped or leaked side changes every grouped sum.
const GKB_RIGHT_VALUE_BASE: i64 = 1_000_000_000;
/// The queried day in unix seconds, i.e. the day every joined row bins into.
const GKB_DAY_SECONDS: i64 = 1_704_067_200;

fn gkb_join_sql() -> &'static str {
    r#"SELECT l.k AS k, date_bin(INTERVAL '1 day', l.ts, '2024-01-01T00:00:00Z') AS day,
    count(*) AS matched_rows, sum(l.v + r.v) AS total_value
FROM (SELECT k, ts, v FROM gkb_left
    WHERE ts >= '2024-01-01T00:00:00Z' AND ts < '2024-01-02T00:00:00Z' AND v % 1000 < 50) l
INNER JOIN (SELECT k, ts, v FROM gkb_right
    WHERE ts >= '2024-01-01T00:00:00Z' AND ts < '2024-01-02T00:00:00Z' AND v % 1000 < 50) r
    ON l.k = r.k AND l.ts = r.ts
GROUP BY l.k, date_bin(INTERVAL '1 day', l.ts, '2024-01-01T00:00:00Z')"#
}

async fn execute_gkb(
    frontend: &Arc<Instance>,
    sql: &str,
    chunk: bool,
    bucket: bool,
    parallelism: usize,
) -> Output {
    let mut query_ctx = QueryContext::with_db_name(None);
    query_ctx.set_extension(QUERY_PARALLELISM_HINT, parallelism.to_string());
    query_ctx.set_extension(GKB_CHUNK_OPTION, chunk.to_string());
    query_ctx.set_extension(GKB_BUCKET_OPTION, bucket.to_string());
    SqlQueryHandler::do_query(frontend.as_ref(), sql, Arc::new(query_ctx))
        .await
        .remove(0)
        .unwrap()
}

/// The plan figures of one write of the join query, which must report the groups it wrote.
async fn gkb_write_metrics(
    frontend: &Arc<Instance>,
    sql: &str,
    chunk: bool,
    bucket: bool,
) -> Value {
    let Output { data, meta } = execute_gkb(frontend, sql, chunk, bucket, 2).await;
    let written = data.pretty_print().await;
    assert_eq!(written, format!("Affected Rows: {}", GKB_KEYS));
    let plan = meta.plan.expect("the write keeps the plan it ran");
    query::analyze_plan_metrics_to_json_value(&plan, false).unwrap()
}

/// The grouped rows of one output as `(k, day in unix seconds, matched rows, summed values)`,
/// ordered by key.
async fn gkb_groups(data: OutputData) -> Vec<(i64, i64, i64, i64)> {
    let batches = match data {
        OutputData::RecordBatches(batches) => batches,
        OutputData::Stream(stream) => RecordBatches::try_collect(stream).await.unwrap(),
        OutputData::AffectedRows(_) => panic!("the grouped join returns rows"),
    };
    let int = |value: Option<String>| value.unwrap().parse::<i64>().unwrap();
    let mut groups = Vec::new();
    for batch in batches.iter() {
        let (k, day) = (
            batch.iter_column_as_string(0),
            batch.iter_column_as_string(1),
        );
        let (count, total) = (
            batch.iter_column_as_string(2),
            batch.iter_column_as_string(3),
        );
        for (((k, day), count), total) in k.zip(day).zip(count).zip(total) {
            groups.push((int(k), int(day), int(count), int(total)));
        }
    }
    groups.sort();
    groups
}

async fn prepare_group_key_bucket_tables(frontend: &Arc<Instance>) {
    for table in ["gkb_left", "gkb_right"] {
        let sql = format!(
            "CREATE TABLE {table} (k INT, ts TIMESTAMP TIME INDEX, v BIGINT, PRIMARY KEY(k)) engine=mito"
        );
        execute_sql(frontend, &sql).await;
    }
    for (table, base) in [("gkb_left", 0), ("gkb_right", GKB_RIGHT_VALUE_BASE)] {
        let rows = format!(
            "INSERT INTO {table}(k, ts, v) SELECT (n % {keys})::INT, to_timestamp_millis({day_start} + ((n / {srows}) % {segments}) * {smillis} + ((n / {rpk}) % {srows}) * {rstep}), ((n % {keys}) * 4000 + ((n / {srows}) % {segments}) * 1000 + ((n / {rpk}) % {srows}) + {base})::BIGINT FROM generate_series(0, {last}) AS t(n)",
            keys = GKB_KEYS,
            srows = GKB_SEGMENT_ROWS,
            segments = GKB_SEGMENTS,
            day_start = GKB_DAY_START_MILLIS,
            smillis = GKB_SEGMENT_MILLIS,
            rstep = GKB_ROW_STEP_MILLIS,
            rpk = GKB_ROWS_PER_KEY,
            last = GKB_TABLE_ROWS - 1,
        );
        let affected = format!("Affected Rows: {}", GKB_TABLE_ROWS);
        execute_sql_and_expect(frontend, &rows, &affected).await;
    }
    // Rows outside the half-open day and rows a key holds at a time no other side does keep both
    // filters and the inner join honest; their keys stay inside the joined key domain.
    execute_sql(
        frontend,
        "INSERT INTO gkb_left(k, ts, v) VALUES (0, '2023-12-31T23:59:59Z', -1), (0, '2024-01-02T00:00:00Z', -2), (7, '2024-01-01T03:25:45Z', -3), (9, '2024-01-01T14:22:11Z', -4)",
    )
    .await;
    execute_sql(
        frontend,
        "INSERT INTO gkb_right(k, ts, v) VALUES (0, '2023-12-31T23:59:59Z', -11), (0, '2024-01-02T00:00:00Z', -12), (8, '2024-01-01T09:15:45Z', -13), (10, '2024-01-01T17:45:33Z', -14)",
    )
    .await;
    for table in ["gkb_left", "gkb_right"] {
        execute_sql(frontend, &format!("ADMIN FLUSH_TABLE('{table}')")).await;
    }
}

/// The groups the fixture must produce, computed from the row formulas rather than read back.
fn gkb_expected_groups() -> Vec<(i64, i64, i64, i64)> {
    (0..GKB_KEYS)
        .map(|key| {
            let mut total = 0;
            for segment in 0..GKB_SEGMENTS {
                for row in 0..GKB_MATCHED_ROWS {
                    let left = key * 4_000 + segment * 1_000 + row;
                    total += left + GKB_RIGHT_VALUE_BASE + left;
                }
            }
            let matched = GKB_MATCHED_ROWS * GKB_SEGMENTS;
            (key, GKB_DAY_SECONDS, matched, total)
        })
        .collect()
}

fn plan_metric(node: &Value, metric: &str) -> u64 {
    node["metrics"][metric]
        .as_u64()
        .unwrap_or_else(|| panic!("the plan node reports {metric}: {node}"))
}
