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

use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use common_base::Plugins;
use common_query::{Output, OutputData};
use common_recordbatch::{RecordBatch, util};
use datafusion::common::JoinType;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{ExecutionPlan, StatisticsArgs, StatisticsContext};
use datatypes::arrow::array::{Array, Int64Array};
use datatypes::arrow::util::pretty::pretty_format_batches;
use frontend::instance::Instance;
use mito2::config::MitoConfig;
use query::dist_plan::MergeScanExec;
use query::options::QUERY_EXPERIMENTAL_ENABLE_JOIN_SCAN_BOUNDS as BOUNDS;
use query::parser::QueryLanguageParser;
use query::physical_wrapper::{PhysicalPlanWrapper, PhysicalPlanWrapperRef};
use servers::query_handler::sql::SqlQueryHandler;
use session::context::{QueryContext, QueryContextRef};
use tests_integration::cluster::{GreptimeDbCluster, GreptimeDbClusterBuilder};

fn join_context(options: &[(&str, &str)]) -> QueryContextRef {
    let ctx = QueryContext::arc();
    let params = ctx.configuration_parameter();
    params.set_experimental_dist_join(false);
    params.set_query_option("query.parallelism", "4").unwrap();
    for &(name, value) in options {
        params.set_query_option(name, value).unwrap();
    }
    ctx
}

async fn exec_sql_with_ctx(instance: &Arc<Instance>, sql: &str, ctx: QueryContextRef) -> Output {
    let mut results = instance.do_query(sql, ctx).await;
    assert_eq!(results.len(), 1, "expected 1 output for SQL: {sql}");
    results
        .remove(0)
        .unwrap_or_else(|e| panic!("SQL failed ({sql}): {e:?}"))
}

async fn exec_sql(instance: &Arc<Instance>, sql: &str) {
    let _ = exec_sql_with_ctx(instance, sql, QueryContext::arc()).await;
}

async fn collect_output_batches(sql: &str, data: OutputData) -> Vec<RecordBatch> {
    match data {
        OutputData::RecordBatches(batches) => batches.take(),
        OutputData::Stream(stream) => util::collect(stream).await.unwrap(),
        other => panic!("unexpected output for {sql}: {other:?}"),
    }
}

async fn query_batches(
    instance: &Arc<Instance>,
    sql: &str,
    ctx: QueryContextRef,
) -> Vec<RecordBatch> {
    let output = exec_sql_with_ctx(instance, sql, ctx).await;
    collect_output_batches(sql, output.data).await
}

async fn query_pretty_rows(instance: &Arc<Instance>, sql: &str, ctx: QueryContextRef) -> String {
    pretty_rows(&query_batches(instance, sql, ctx).await)
}

fn pretty_rows(batches: &[RecordBatch]) -> String {
    let df_batches: Vec<_> = batches
        .iter()
        .map(|b| b.df_record_batch().clone())
        .collect();
    pretty_format_batches(&df_batches).unwrap().to_string()
}

async fn build_physical_plan(
    instance: &Arc<Instance>,
    sql: &str,
    ctx: QueryContextRef,
) -> Arc<dyn ExecutionPlan> {
    let stmt = QueryLanguageParser::parse_sql(sql, &ctx).unwrap();
    let df_logical = instance
        .query_engine()
        .planner()
        .plan(&stmt, ctx.clone())
        .await
        .unwrap();
    let engine_ctx = instance.query_engine().engine_context(ctx).unwrap();
    // SessionState runs the analyzer and logical optimizer itself. A second
    // pass would add redundant local null-key filters above both MergeScans.
    engine_ctx
        .state()
        .create_physical_plan(&df_logical)
        .await
        .unwrap()
}

fn find_hash_join(plan: &Arc<dyn ExecutionPlan>) -> Option<&HashJoinExec> {
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return Some(join);
    }
    for child in plan.children() {
        if let Some(found) = find_hash_join(child) {
            return Some(found);
        }
    }
    None
}

fn collect_merge_scans<'a>(plan: &'a Arc<dyn ExecutionPlan>, out: &mut Vec<&'a MergeScanExec>) {
    if let Some(ms) = plan.downcast_ref::<MergeScanExec>() {
        out.push(ms);
    }
    for child in plan.children() {
        collect_merge_scans(child, out);
    }
}

async fn hetero_cluster(name: &str, plugins: Plugins) -> GreptimeDbCluster {
    let cluster = GreptimeDbClusterBuilder::new(name)
        .await
        .with_datanodes(2)
        .with_real_datanode_grpc_addr(true)
        .with_frontend_real_datanode_grpc(true)
        .with_frontend_plugins(plugins)
        .with_mito_config(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .build(false)
        .await;
    let fe = cluster.fe_instance();

    // Both tables have two regions and two flushes per region.
    exec_sql(
        fe,
        "CREATE TABLE fact_wide (
            host STRING PRIMARY KEY,
            ts TIMESTAMP TIME INDEX,
            val BIGINT
        ) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')
        ENGINE=mito WITH (append_mode = 'true')",
    )
    .await;
    exec_sql(
        fe,
        "CREATE TABLE dim_narrow (
            host STRING PRIMARY KEY,
            ts TIMESTAMP TIME INDEX,
            weight BIGINT
        ) PARTITION ON COLUMNS (host) (host < 'm', host >= 'm')
        ENGINE=mito WITH (append_mode = 'true')",
    )
    .await;

    let mut wide_batch_1 = Vec::new();
    let mut wide_batch_2 = Vec::new();
    for i in 0..100i64 {
        wide_batch_1.push(format!("('a{:02}', {}, {})", i % 10, 1_000 + i, i));
        wide_batch_1.push(format!("('z{:02}', {}, {})", i % 10, 1_000 + i, i));
        wide_batch_2.push(format!("('a{:02}', {}, {})", i % 10, 10_000 + i, i + 100));
        wide_batch_2.push(format!("('z{:02}', {}, {})", i % 10, 10_000 + i, i + 100));
    }
    exec_sql(
        fe,
        &format!(
            "INSERT INTO fact_wide (host, ts, val) VALUES {}",
            wide_batch_1.join(",")
        ),
    )
    .await;
    exec_sql(fe, "ADMIN FLUSH_TABLE('fact_wide')").await;
    exec_sql(
        fe,
        &format!(
            "INSERT INTO fact_wide (host, ts, val) VALUES {}",
            wide_batch_2.join(",")
        ),
    )
    .await;
    exec_sql(fe, "ADMIN FLUSH_TABLE('fact_wide')").await;

    // `dim_narrow`: SST 1 at ts in [1_000, 1_100) has 200 rows; SST 2 at ts in [50_000, 50_010) has 4 rows.
    exec_sql(
        fe,
        &format!(
            "INSERT INTO dim_narrow (host, ts, weight) VALUES {}",
            wide_batch_1.join(",")
        ),
    )
    .await;
    exec_sql(fe, "ADMIN FLUSH_TABLE('dim_narrow')").await;
    exec_sql(
        fe,
        "INSERT INTO dim_narrow (host, ts, weight) VALUES
            ('a00', 50000, 10), ('a01', 50001, 20),
            ('z00', 50000, 30), ('z01', 50001, 40)",
    )
    .await;
    exec_sql(fe, "ADMIN FLUSH_TABLE('dim_narrow')").await;

    cluster
}

fn flight_info_calls(cluster: &GreptimeDbCluster) -> usize {
    cluster
        .datanode_rpc_stats
        .values()
        .map(|stats| stats.flight_info_requests())
        .sum()
}

fn hetero_query(fact: Range<i64>, dim: Range<i64>) -> String {
    format!(
        "SELECT f.host, count(*) AS cnt, sum(f.val * d.weight) AS score
        FROM fact_wide f
        JOIN dim_narrow d ON f.host = d.host
        WHERE f.ts >= {} AND f.ts < {}
          AND d.ts >= {} AND d.ts < {}
        GROUP BY f.host
        ORDER BY f.host",
        fact.start, fact.end, dim.start, dim.end
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn test_distributed_join_selection_heterogeneous_and_self_join_flip() {
    common_telemetry::init_default_ut_logging();
    let cluster = hetero_cluster("dist_join_selection_flip", Plugins::default()).await;
    let fe = cluster.fe_instance();
    let hetero_sql = &hetero_query(1000..20000, 50000..60000);

    // With bounds enabled, `dim_narrow` (max_rows = 4) flips to
    // `HashJoinExec::left()` (build side) without changing the mode, while `fact_wide`
    // (max_rows = 400) becomes `HashJoinExec::right()` (probe side).
    let on_ctx = join_context(&[(BOUNDS, "true")]);
    let before = flight_info_calls(&cluster);
    let on_plan = build_physical_plan(fe, hetero_sql, on_ctx.clone()).await;
    assert!(flight_info_calls(&cluster) > before);
    let on_join = find_hash_join(&on_plan).expect("expected HashJoinExec");
    assert_eq!(on_join.partition_mode(), &PartitionMode::Partitioned);
    let mut left_scans = Vec::new();
    let mut right_scans = Vec::new();
    collect_merge_scans(on_join.left(), &mut left_scans);
    collect_merge_scans(on_join.right(), &mut right_scans);
    assert_eq!(left_scans.len(), 1);
    assert_eq!(right_scans.len(), 1);
    assert_eq!(
        left_scans[0].table().table_name,
        "dim_narrow",
        "build = {:?}, probe = {:?}\n{}",
        left_scans[0].resolved_scan_bounds(),
        right_scans[0].resolved_scan_bounds(),
        datafusion::physical_plan::displayable(on_plan.as_ref()).indent(false)
    );
    assert_eq!(
        left_scans[0].resolved_scan_bounds().map(|b| b.max_rows),
        Some(4)
    );
    assert_eq!(right_scans[0].table().table_name, "fact_wide");
    assert_eq!(
        right_scans[0].resolved_scan_bounds().map(|b| b.max_rows),
        Some(400)
    );

    // Estimates are private to join ordering. Publishing these tiny values
    // through DataFusion would have selected CollectLeft.
    for scan in [left_scans[0], right_scans[0]] {
        let stats = StatisticsContext::new()
            .compute(scan, &StatisticsArgs::new())
            .unwrap();
        assert_eq!(stats.num_rows, datafusion::common::stats::Precision::Absent);
        assert_eq!(
            stats.total_byte_size,
            datafusion::common::stats::Precision::Absent
        );
    }
    let on_rows = query_pretty_rows(fe, hetero_sql, on_ctx).await;
    assert!(on_rows.contains("a00"), "{on_rows}");
    assert!(on_rows.contains("z01"), "{on_rows}");

    for (options, mode) in [
        (&[][..], PartitionMode::Partitioned),
        (&[(BOUNDS, "false")], PartitionMode::Partitioned),
        (
            &[
                (BOUNDS, "true"),
                ("datafusion.optimizer.filter_null_join_keys", "true"),
            ],
            PartitionMode::Partitioned,
        ),
        (
            &[(BOUNDS, "true"), ("query.parallelism", "1")],
            PartitionMode::CollectLeft,
        ),
    ] {
        let ctx = join_context(options);
        let before = flight_info_calls(&cluster);
        let plan = build_physical_plan(fe, hetero_sql, ctx.clone()).await;
        let join = find_hash_join(&plan).expect("expected HashJoinExec");
        assert_eq!(join.partition_mode(), &mode, "{options:?}");
        let mut scans = Vec::new();
        collect_merge_scans(join.left(), &mut scans);
        collect_merge_scans(join.right(), &mut scans);
        assert_eq!(scans.len(), 2);
        assert_eq!(scans[0].table().table_name, "fact_wide", "{options:?}");
        assert_eq!(scans[1].table().table_name, "dim_narrow", "{options:?}");
        assert!(
            scans
                .iter()
                .all(|scan| scan.resolved_scan_bounds().is_none())
        );
        assert_eq!(
            on_rows,
            query_pretty_rows(fe, hetero_sql, ctx).await,
            "{options:?}"
        );
        assert_eq!(flight_info_calls(&cluster), before, "{options:?}");
    }

    // Observe the execution, not just the optimizer output. Remote dynamic
    // filters must follow the probe side, even when the inputs change places.
    let explain = format!("EXPLAIN ANALYZE VERBOSE {hetero_sql}");
    for (bounds, build_rows, probe, build) in [
        ("true", 4, "\"val\"", "\"weight\""),
        ("false", 400, "\"weight\"", "\"val\""),
    ] {
        for rdf in ["true", "false"] {
            let ctx = join_context(&[
                (BOUNDS, bounds),
                ("query.enable_remote_dynamic_filter_pushdown", rdf),
            ]);
            let plan = query_pretty_rows(fe, &explain, ctx.clone()).await;
            let expected = format!("build_input_rows: {build_rows},");
            assert!(
                plan.lines()
                    .any(|line| line.contains("HashJoinExec: mode=Partitioned")
                        && line.contains(&expected)),
                "{plan}"
            );
            let filters = plan
                .lines()
                .filter(|line| line.contains("dyn_filters"))
                .collect::<Vec<_>>();
            assert_eq!(!filters.is_empty(), rdf == "true", "{plan}");
            assert!(
                filters
                    .iter()
                    .all(|line| line.contains(probe) && !line.contains(build)),
                "{plan}"
            );
            assert_eq!(on_rows, query_pretty_rows(fe, hetero_sql, ctx).await);
        }
    }

    check_narrow_window(fe).await;

    // 2. Self-Join (`fact_wide e1 JOIN fact_wide e2`) with asymmetric time windows:
    // Insert a tiny 2-row SST in [90_000, 90_010) into `fact_wide` so `e1` scans [1_000, 20_000)
    // (400 rows) while `e2` scans [90_000, 95_000) (2 rows) on the exact same `TableId`.
    exec_sql(
        fe,
        "INSERT INTO fact_wide (host, ts, val) VALUES ('a00', 90000, 7), ('z00', 90001, 9)",
    )
    .await;
    exec_sql(fe, "ADMIN FLUSH_TABLE('fact_wide')").await;

    let self_join_sql = "SELECT e1.host, count(*) AS cnt, sum(e1.val + e2.val) AS total
        FROM fact_wide e1
        JOIN fact_wide e2 ON e1.host = e2.host
        WHERE e1.ts >= 1000 AND e1.ts < 20000
          AND e2.ts >= 90000 AND e2.ts < 95000
        GROUP BY e1.host
        ORDER BY e1.host";

    let self_ctx = join_context(&[(BOUNDS, "true")]);
    let self_plan = build_physical_plan(fe, self_join_sql, self_ctx.clone()).await;
    let self_join = find_hash_join(&self_plan).expect("expected HashJoinExec for self-join");
    assert_eq!(self_join.partition_mode(), &PartitionMode::Partitioned);
    let mut self_left = Vec::new();
    let mut self_right = Vec::new();
    collect_merge_scans(self_join.left(), &mut self_left);
    collect_merge_scans(self_join.right(), &mut self_right);
    assert_eq!(self_left.len(), 1);
    assert_eq!(self_right.len(), 1);
    // Narrow occurrence `e2` (max_rows = 2) flipped to left build side; wide occurrence `e1`
    // (max_rows = 400) moved to right probe side!
    assert_eq!(
        self_left[0].resolved_scan_bounds().map(|b| b.max_rows),
        Some(2)
    );
    assert_eq!(
        self_right[0].resolved_scan_bounds().map(|b| b.max_rows),
        Some(400)
    );

    let self_off_ctx = join_context(&[]);
    assert_eq!(
        query_pretty_rows(fe, self_join_sql, self_ctx).await,
        query_pretty_rows(fe, self_join_sql, self_off_ctx).await,
    );

    // 3. Unequal schema versions (`greptime:version` 0 vs 1 after `ALTER TABLE ADD COLUMN`):
    // Swapping an unprojected `SELECT *` inner join must preserve the original output schema
    // metadata so DataFusion's optimizer schema check succeeds and execution returns matching rows.
    exec_sql(fe, "ALTER TABLE dim_narrow ADD COLUMN note STRING").await;
    let star_sql = "SELECT *
        FROM fact_wide
        JOIN dim_narrow ON fact_wide.host = dim_narrow.host
        WHERE fact_wide.ts >= 1000 AND fact_wide.ts < 20000
          AND dim_narrow.ts >= 50000 AND dim_narrow.ts < 60000
        ORDER BY fact_wide.host, fact_wide.ts";
    let star_off_ctx = join_context(&[(BOUNDS, "false")]);
    let star_on_ctx = join_context(&[(BOUNDS, "true")]);
    let star_off_plan = build_physical_plan(fe, star_sql, star_off_ctx.clone()).await;
    let star_on_plan = build_physical_plan(fe, star_sql, star_on_ctx.clone()).await;
    assert_eq!(star_on_plan.schema(), star_off_plan.schema());
    let star_join = find_hash_join(&star_on_plan).expect("expected HashJoinExec");
    assert_eq!(star_join.partition_mode(), &PartitionMode::Partitioned);
    let mut star_left = Vec::new();
    let mut star_right = Vec::new();
    collect_merge_scans(star_join.left(), &mut star_left);
    collect_merge_scans(star_join.right(), &mut star_right);
    assert_eq!(star_left.len(), 1);
    assert_eq!(star_right.len(), 1);
    assert_eq!(star_left[0].table().table_name, "dim_narrow");
    assert_eq!(star_right[0].table().table_name, "fact_wide");
    assert_eq!(
        query_pretty_rows(fe, star_sql, star_on_ctx).await,
        query_pretty_rows(fe, star_sql, star_off_ctx).await,
    );

    // 3b. Unequal schema versions with `COUNT(*)` must keep the empty embedded projection
    // (`projection=[]`) on the swapped `HashJoinExec` instead of materializing all columns
    // behind a metadata-overriding wrapper projection.
    let count_star_sql = "SELECT COUNT(*)
        FROM fact_wide
        JOIN dim_narrow ON fact_wide.host = dim_narrow.host
        WHERE fact_wide.ts >= 1000 AND fact_wide.ts < 20000
          AND dim_narrow.ts >= 50000 AND dim_narrow.ts < 60000";
    let count_off_ctx = join_context(&[(BOUNDS, "false")]);
    let count_on_ctx = join_context(&[(BOUNDS, "true")]);
    let count_on_plan = build_physical_plan(fe, count_star_sql, count_on_ctx.clone()).await;
    let count_join = find_hash_join(&count_on_plan).expect("expected HashJoinExec");
    assert_eq!(count_join.partition_mode(), &PartitionMode::Partitioned);
    assert_eq!(
        count_join.projection.as_deref(),
        Some(&[][..]),
        "swapped unequal-version COUNT(*) join must keep empty embedded projection"
    );
    let mut count_left = Vec::new();
    let mut count_right = Vec::new();
    collect_merge_scans(count_join.left(), &mut count_left);
    collect_merge_scans(count_join.right(), &mut count_right);
    assert_eq!(count_left.len(), 1);
    assert_eq!(count_right.len(), 1);
    assert_eq!(count_left[0].table().table_name, "dim_narrow");
    assert_eq!(count_right[0].table().table_name, "fact_wide");
    assert_eq!(
        query_pretty_rows(fe, count_star_sql, count_on_ctx).await,
        query_pretty_rows(fe, count_star_sql, count_off_ctx).await,
    );

    // 4. Partitioned RIGHT JOIN with a distributed `MergeSortExec` (`ORDER BY ... LIMIT`):
    // `find_side_merge_scan` admits `MergeSortLogicalPlan` for scan bounds and
    // `ReorderPartitionedJoin` must traverse `MergeSortExec` so the smaller sorted
    // right side flips to the build input (`RIGHT JOIN` -> `LEFT JOIN`) instead of
    // paying for scan-bound RPCs without reordering.
    // Add an unmatched `dim_narrow` key so the result check catches a swapped join
    // dropping unmatched outer rows.
    exec_sql(
        fe,
        "INSERT INTO dim_narrow (host, ts, weight) VALUES ('u99', 50002, 50)",
    )
    .await;
    exec_sql(fe, "ADMIN FLUSH_TABLE('dim_narrow')").await;

    let merge_sort_sql = "SELECT f.host, f.val, d.weight
        FROM fact_wide f
        RIGHT JOIN (
            SELECT host, ts, weight
            FROM dim_narrow
            WHERE ts >= 50000 AND ts < 60000
            ORDER BY ts ASC
            LIMIT 1000000
        ) d ON f.host = d.host
        ORDER BY f.host, f.val, d.weight";
    let ms_off_ctx = join_context(&[(BOUNDS, "false")]);
    let ms_on_ctx = join_context(&[(BOUNDS, "true")]);
    let ms_off_output = exec_sql_with_ctx(fe, merge_sort_sql, ms_off_ctx).await;
    let ms_off_plan = ms_off_output
        .meta
        .plan
        .expect("expected physical plan for merge_sort_sql (bounds off)");
    let ms_off_join = find_hash_join(&ms_off_plan).expect("expected HashJoinExec");
    assert_eq!(ms_off_join.partition_mode(), &PartitionMode::Partitioned);
    assert_eq!(ms_off_join.join_type(), &JoinType::Right);
    let ms_off_batches = collect_output_batches(merge_sort_sql, ms_off_output.data).await;

    let before = flight_info_calls(&cluster);
    let ms_on_output = exec_sql_with_ctx(fe, merge_sort_sql, ms_on_ctx).await;
    assert!(flight_info_calls(&cluster) > before);
    let ms_on_plan = ms_on_output
        .meta
        .plan
        .expect("expected physical plan for merge_sort_sql (bounds on)");
    let ms_on_display = datafusion::physical_plan::displayable(ms_on_plan.as_ref())
        .indent(false)
        .to_string();
    assert!(
        ms_on_display.contains("MergeSortExec"),
        "expected MergeSortExec in plan:\n{ms_on_display}"
    );
    let ms_on_join = find_hash_join(&ms_on_plan).expect("expected HashJoinExec");
    assert_eq!(ms_on_join.partition_mode(), &PartitionMode::Partitioned);
    assert_eq!(
        ms_on_join.join_type(),
        &JoinType::Left,
        "expected RIGHT JOIN with MergeSortExec right side to flip to LEFT JOIN:\n{ms_on_display}"
    );
    let mut ms_left = Vec::new();
    let mut ms_right = Vec::new();
    collect_merge_scans(ms_on_join.left(), &mut ms_left);
    collect_merge_scans(ms_on_join.right(), &mut ms_right);
    assert_eq!(ms_left.len(), 1);
    assert_eq!(ms_right.len(), 1);
    assert_eq!(ms_left[0].table().table_name, "dim_narrow");
    assert_eq!(
        ms_left[0].resolved_scan_bounds().map(|b| b.max_rows),
        Some(5)
    );
    assert_eq!(ms_right[0].table().table_name, "fact_wide");
    assert_eq!(
        ms_right[0].resolved_scan_bounds().map(|b| b.max_rows),
        Some(402)
    );
    let ms_on_batches = collect_output_batches(merge_sort_sql, ms_on_output.data).await;
    let ms_on_pretty = pretty_rows(&ms_on_batches);
    assert_eq!(ms_on_pretty, pretty_rows(&ms_off_batches));
    let mut unmatched_rows = 0;
    for batch in &ms_on_batches {
        let df_batch = batch.df_record_batch();
        let hosts = df_batch.column(0);
        let vals = df_batch.column(1);
        let weights = df_batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected Int64 weight column");
        for row in 0..df_batch.num_rows() {
            if !weights.is_null(row) && weights.value(row) == 50 {
                assert!(hosts.is_null(row), "expected NULL f.host:\n{ms_on_pretty}");
                assert!(vals.is_null(row), "expected NULL f.val:\n{ms_on_pretty}");
                unmatched_rows += 1;
            }
        }
    }
    assert_eq!(
        unmatched_rows, 1,
        "expected unmatched dim_narrow row (weight=50) with NULL f.host and f.val:\n{ms_on_pretty}"
    );
}

// Only a09 and z09 survive the predicate, but both 100-row groups overlap it.
// The smaller bound belongs to the larger build input.
async fn check_narrow_window(fe: &Arc<Instance>) {
    let sql = hetero_query(1099..1100, 50000..60000);
    for (enabled, expected) in [("false", 2), ("true", 4)] {
        let output = exec_sql_with_ctx(fe, &sql, join_context(&[(BOUNDS, enabled)])).await;
        let plan = output.meta.plan.unwrap();
        let join = find_hash_join(&plan).unwrap();
        if enabled == "true" {
            let mut scans = Vec::new();
            collect_merge_scans(join.right(), &mut scans);
            assert_eq!(scans[0].table().table_name, "fact_wide");
            assert_eq!(scans[0].resolved_scan_bounds().unwrap().max_rows, 200);
        }
        let OutputData::Stream(stream) = output.data else {
            panic!("expected a query stream")
        };
        let batches = util::collect(stream).await.unwrap();
        assert!(batches.iter().all(|batch| batch.num_rows() == 0));
        assert_eq!(build_rows(join), expected);
    }
}

fn build_rows(join: &HashJoinExec) -> usize {
    join.metrics()
        .unwrap()
        .sum_by_name("build_input_rows")
        .unwrap()
        .as_usize()
}

/// Records the boundary between Frontend planning and execution of the same query.
#[derive(Default)]
struct PlanningTimer(Mutex<Option<Instant>>);

impl PhysicalPlanWrapper for PlanningTimer {
    fn wrap(&self, plan: Arc<dyn ExecutionPlan>, _ctx: QueryContextRef) -> Arc<dyn ExecutionPlan> {
        *self.0.lock().unwrap() = Some(Instant::now());
        plan
    }
}

// Run with --run-ignored ignored-only --no-capture. The columns after the case and round
// are bounds enabled, GetFlightInfo calls, build rows, then planning, execution and total µs.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "paired planning and execution measurements over loopback TCP"]
#[allow(clippy::print_stdout)]
async fn benchmark_join_scan_bounds() {
    let timer = Arc::new(PlanningTimer::default());
    let plugins = Plugins::default();
    plugins.insert(timer.clone() as PhysicalPlanWrapperRef);
    let cluster = hetero_cluster("bench_join_bounds", plugins).await;
    let fe = cluster.fe_instance();
    for (case, sql, expected_build) in [
        ("swap", hetero_query(1000..20000, 50000..60000), [400, 4]),
        ("no_swap", hetero_query(1000..1100, 1000..60000), [200, 200]),
        ("narrow", hetero_query(1099..1100, 50000..60000), [2, 4]),
    ] {
        // Warm both paths, then alternate which one runs first in each pair.
        for round in 0..36 {
            let mut results = Vec::new();
            for on in [round % 2 == 1, round % 2 == 0] {
                let ctx = join_context(&[(BOUNDS, if on { "true" } else { "false" })]);
                let before = flight_info_calls(&cluster);
                *timer.0.lock().unwrap() = None;
                let start = Instant::now();
                let output = exec_sql_with_ctx(fe, &sql, ctx).await;
                let OutputData::Stream(stream) = output.data else {
                    panic!("expected a query stream")
                };
                let batches = util::collect(stream).await.unwrap();
                let end = Instant::now();
                let planned = timer.0.lock().unwrap().take().unwrap();
                let calls = flight_info_calls(&cluster) - before;
                let plan = output.meta.plan.unwrap();
                let join = find_hash_join(&plan).unwrap();
                let rows = build_rows(join);
                assert_eq!(join.partition_mode(), &PartitionMode::Partitioned);
                let mut scans = Vec::new();
                collect_merge_scans(&plan, &mut scans);
                assert_eq!(scans.len(), 2);
                for scan in scans {
                    assert_eq!(scan.regions().len(), 2);
                    assert_eq!(scan.resolved_scan_bounds().is_some(), on);
                }
                assert_eq!(rows, expected_build[usize::from(on)]);
                assert_eq!(calls > 0, on);
                results.push(pretty_rows(&batches));
                if round >= 6 {
                    println!(
                        "join_bounds,{case},{round},{on},{calls},{rows},{},{},{}",
                        (planned - start).as_micros(),
                        (end - planned).as_micros(),
                        (end - start).as_micros(),
                    );
                }
            }
            assert_eq!(results[0], results[1], "{case}, round {round}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_distributed_join_selection_asof_limit_alias_and_read_fence_safety() {
    common_telemetry::init_default_ut_logging();
    let cluster = GreptimeDbClusterBuilder::new("dist_join_selection_safety")
        .await
        .with_datanodes(2)
        .with_real_datanode_grpc_addr(true)
        .with_frontend_real_datanode_grpc(true)
        .with_mito_config(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .build(false)
        .await;
    let fe = cluster.fe_instance();

    exec_sql(
        fe,
        "CREATE TABLE quotes (
            sym STRING PRIMARY KEY,
            ts TIMESTAMP TIME INDEX,
            price BIGINT
        ) PARTITION ON COLUMNS (sym) (sym < 'm', sym >= 'm')
        ENGINE=mito WITH (append_mode = 'true')",
    )
    .await;
    exec_sql(
        fe,
        "CREATE TABLE trades (
            sym STRING PRIMARY KEY,
            ts TIMESTAMP TIME INDEX,
            qty BIGINT
        ) PARTITION ON COLUMNS (sym) (sym < 'm', sym >= 'm')
        ENGINE=mito WITH (append_mode = 'true')",
    )
    .await;

    // Older quote SST at ts = 1_000 (the true ASOF match for trade at ts = 5_000!),
    // plus a later quote SST at ts = 9_000 (after trade at ts = 5_000).
    exec_sql(
        fe,
        "INSERT INTO quotes (sym, ts, price) VALUES ('a', 1000, 111), ('z', 1000, 222)",
    )
    .await;
    exec_sql(fe, "ADMIN FLUSH_TABLE('quotes')").await;
    exec_sql(
        fe,
        "INSERT INTO quotes (sym, ts, price) VALUES ('a', 9000, 999), ('z', 9000, 888)",
    )
    .await;
    exec_sql(fe, "ADMIN FLUSH_TABLE('quotes')").await;

    exec_sql(
        fe,
        "INSERT INTO trades (sym, ts, qty) VALUES ('a', 5000, 3), ('z', 5000, 4)",
    )
    .await;
    exec_sql(fe, "ADMIN FLUSH_TABLE('trades')").await;

    // 1. Precursor ASOF pattern (`q.ts <= t.ts` with `t.ts >= 5000 AND t.ts < 6000`):
    // `quotes` MUST NOT inherit `t.ts >= 5000`, otherwise SST 1 (`ts = 1000`) would be wrongly
    // excluded from `quotes`'s upper bound (reporting 2 or 0 instead of 4 across both SSTs).
    let asof_like_sql = "SELECT t.sym, max(q.price) AS asof_price
        FROM trades t
        JOIN quotes q ON t.sym = q.sym AND q.ts <= t.ts
        WHERE t.ts >= 5000 AND t.ts < 6000
        GROUP BY t.sym
        ORDER BY t.sym";
    let ctx = join_context(&[(BOUNDS, "true")]);
    let before = flight_info_calls(&cluster);
    let plan = build_physical_plan(fe, asof_like_sql, ctx.clone()).await;
    assert!(flight_info_calls(&cluster) > before);
    let mut scans = Vec::new();
    collect_merge_scans(&plan, &mut scans);
    let quotes_scan = scans
        .iter()
        .find(|s| s.table().table_name == "quotes")
        .expect("expected quotes MergeScanExec");
    assert_eq!(
        quotes_scan.resolved_scan_bounds().map(|b| b.max_rows),
        Some(4),
        "quotes side must not cross-inherit t.ts >= 5000 across q.ts <= t.ts"
    );
    let asof_rows = query_pretty_rows(fe, asof_like_sql, ctx).await;
    assert!(asof_rows.contains("111"), "{asof_rows}");
    assert!(asof_rows.contains("222"), "{asof_rows}");

    // 2. `Filter -> Limit -> Projection(alias)` safety:
    // Outer `WHERE sub.aliased_ts >= 9000` sits ABOVE `LIMIT 200000` on `quotes`, leaving a local
    // `FilterExec` above `MergeScanExec`. `find_side_merge_scan` does not walk through local
    // `Filter` nodes, so this join skips scan_bounds RPCs completely (`resolved_scan_bounds == None`).
    let limit_alias_sql = "SELECT sub.sym, sub.price, t.qty
        FROM (
            SELECT sym, ts AS aliased_ts, price
            FROM quotes
            ORDER BY ts ASC
            LIMIT 200000
        ) sub
        JOIN trades t ON sub.sym = t.sym
        WHERE sub.aliased_ts >= 9000";
    let limit_ctx = join_context(&[(BOUNDS, "true")]);
    let before = flight_info_calls(&cluster);
    let limit_plan = build_physical_plan(fe, limit_alias_sql, limit_ctx).await;
    assert_eq!(
        flight_info_calls(&cluster),
        before,
        "local Filter above LIMIT must skip scan_bounds RPCs"
    );
    let mut limit_scans = Vec::new();
    collect_merge_scans(&limit_plan, &mut limit_scans);
    assert!(
        limit_scans
            .iter()
            .all(|s| s.resolved_scan_bounds().is_none()),
        "local Filter above LIMIT must leave resolved_scan_bounds unset"
    );
    let quotes_limit_scan = limit_scans
        .iter()
        .find(|s| s.table().table_name == "quotes")
        .expect("expected quotes MergeScanExec");
    // And MergeScanExec's published statistics remain capped by structural `LIMIT 200000 * 2 regions = 400000`!
    assert_eq!(
        StatisticsContext::new()
            .compute(*quotes_limit_scan, &StatisticsArgs::new())
            .unwrap()
            .num_rows,
        datafusion::common::stats::Precision::Inexact(400_000)
    );

    // 3. CollectLeft-guaranteed TopK cap (`LIMIT 1`) must send zero `GetFlightInfo` RPCs:
    // DataFusion's `JoinSelection` chooses `CollectLeft` from the structural fetch cap alone, so
    // `ReorderPartitionedJoin` cannot consume scan bounds on this join.
    let small_limit_sql = "SELECT sub.sym, sub.price, t.qty
        FROM (
            SELECT sym, ts, price
            FROM quotes
            ORDER BY ts ASC
            LIMIT 1
        ) sub
        LEFT JOIN trades t ON sub.sym = t.sym";
    let small_limit_ctx = join_context(&[(BOUNDS, "true")]);
    let before = flight_info_calls(&cluster);
    let small_limit_plan = build_physical_plan(fe, small_limit_sql, small_limit_ctx).await;
    assert_eq!(
        flight_info_calls(&cluster),
        before,
        "CollectLeft-guaranteed LIMIT 1 join must issue zero GetFlightInfo RPCs"
    );
    let small_limit_join = find_hash_join(&small_limit_plan).expect("expected HashJoinExec");
    assert_eq!(
        small_limit_join.partition_mode(),
        &PartitionMode::CollectLeft
    );
    let mut small_limit_scans = Vec::new();
    collect_merge_scans(&small_limit_plan, &mut small_limit_scans);
    assert!(
        small_limit_scans
            .iter()
            .all(|s| s.resolved_scan_bounds().is_none()),
        "CollectLeft-guaranteed LIMIT 1 join must leave resolved_scan_bounds unset"
    );

    // 4. Read-fence guard on real 2-Datanode TCP cluster: first confirm an unfenced partitioned
    // TopK join (`LIMIT 200000`, above the CollectLeft threshold) issues `GetFlightInfo` RPCs and
    // populates bounds, then verify attaching `snapshot_seqs` sends zero RPCs (`flight_info_calls`
    // unchanged, `resolved_scan_bounds == None`) while preserving structural `LIMIT` bounds.
    let limit_sql = "SELECT sub.sym, sub.price, t.qty
        FROM (
            SELECT sym, ts, price
            FROM quotes
            ORDER BY ts ASC
            LIMIT 200000
        ) sub
        LEFT JOIN trades t ON sub.sym = t.sym";
    let unfenced_ctx = join_context(&[(BOUNDS, "true")]);
    let before = flight_info_calls(&cluster);
    let unfenced_plan = build_physical_plan(fe, limit_sql, unfenced_ctx).await;
    assert!(flight_info_calls(&cluster) > before);
    let unfenced_join = find_hash_join(&unfenced_plan).expect("expected HashJoinExec");
    assert_eq!(unfenced_join.partition_mode(), &PartitionMode::Partitioned);
    let mut unfenced_scans = Vec::new();
    collect_merge_scans(&unfenced_plan, &mut unfenced_scans);
    let unfenced_quotes = unfenced_scans
        .iter()
        .find(|s| s.table().table_name == "quotes")
        .expect("expected quotes MergeScanExec");
    assert_eq!(
        unfenced_quotes.resolved_scan_bounds().map(|b| b.max_rows),
        Some(4)
    );

    let fenced_ctx = join_context(&[(BOUNDS, "true")]);
    fenced_ctx.set_snapshot(unfenced_quotes.regions()[0].as_u64(), u64::MAX);
    let before = flight_info_calls(&cluster);
    let fenced_plan = build_physical_plan(fe, limit_sql, fenced_ctx).await;
    assert_eq!(
        flight_info_calls(&cluster),
        before,
        "read-fenced query must issue zero GetFlightInfo RPCs"
    );
    let mut fenced_scans = Vec::new();
    collect_merge_scans(&fenced_plan, &mut fenced_scans);
    for s in &fenced_scans {
        assert_eq!(
            s.resolved_scan_bounds(),
            None,
            "read-fenced query must leave resolved_scan_bounds unset"
        );
    }
    let fenced_quotes = fenced_scans
        .iter()
        .find(|s| s.table().table_name == "quotes")
        .unwrap();
    assert_eq!(
        StatisticsContext::new()
            .compute(*fenced_quotes, &StatisticsArgs::new())
            .unwrap()
            .num_rows,
        datafusion::common::stats::Precision::Inexact(400_000)
    );
}
