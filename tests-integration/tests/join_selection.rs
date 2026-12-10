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

use common_query::{Output, OutputData};
use common_recordbatch::util;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{ExecutionPlan, StatisticsArgs, StatisticsContext};
use datatypes::arrow::util::pretty::pretty_format_batches;
use frontend::instance::Instance;
use mito2::config::MitoConfig;
use query::dist_plan::MergeScanExec;
use query::parser::QueryLanguageParser;
use servers::query_handler::sql::SqlQueryHandler;
use session::context::{QueryContext, QueryContextBuilder, QueryContextRef};
use tests_integration::cluster::GreptimeDbClusterBuilder;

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

async fn query_pretty_rows(instance: &Arc<Instance>, sql: &str, ctx: QueryContextRef) -> String {
    let output = exec_sql_with_ctx(instance, sql, ctx).await;
    let batches = match output.data {
        OutputData::RecordBatches(batches) => batches.take(),
        OutputData::Stream(stream) => util::collect(stream).await.unwrap(),
        other => panic!("unexpected output for {sql}: {other:?}"),
    };
    let df_batches: Vec<_> = batches
        .into_iter()
        .map(|b| b.into_df_record_batch())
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
    let optimized = engine_ctx.state().optimize(&df_logical).unwrap();
    engine_ctx
        .state()
        .create_physical_plan(&optimized)
        .await
        .unwrap()
}

fn find_hash_join(plan: &Arc<dyn ExecutionPlan>) -> Option<&HashJoinExec> {
    if let Some(join) = (plan.as_ref() as &dyn std::any::Any).downcast_ref::<HashJoinExec>() {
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
    if let Some(ms) = (plan.as_ref() as &dyn std::any::Any).downcast_ref::<MergeScanExec>() {
        out.push(ms);
    }
    for child in plan.children() {
        collect_merge_scans(child, out);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_distributed_join_selection_heterogeneous_and_self_join_flip() {
    common_telemetry::init_default_ut_logging();
    let cluster = GreptimeDbClusterBuilder::new("dist_join_selection_flip")
        .await
        .with_datanodes(2)
        .with_mito_config(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .build(false)
        .await;
    let fe = cluster.fe_instance();

    // 1. Heterogeneous 2-table join across 2 Datanodes:
    // `fact_wide` has 2 regions across 2 datanodes and 2 disjoint time-window SSTs (400 rows total).
    // `dim_narrow` has 2 regions across 2 datanodes and 2 disjoint time-window SSTs (400 rows total),
    // but the query restricts `dim_narrow` to a narrow window hitting only 4 rows while scanning all
    // 400 rows of `fact_wide`.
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

    // `dim_narrow`: SST 1 at ts in [1_000, 1_100) has 400 rows; SST 2 at ts in [50_000, 50_010) has 4 rows.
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

    let hetero_sql = "SELECT f.host, count(*) AS cnt, sum(f.val * d.weight) AS score
        FROM fact_wide f
        JOIN dim_narrow d ON f.host = d.host
        WHERE f.ts >= 1000 AND f.ts < 20000
          AND d.ts >= 50000 AND d.ts < 60000
        GROUP BY f.host
        ORDER BY f.host";

    // Default (`query.enable_join_scan_bounds = true`): `dim_narrow` (max_rows = 4) flips to
    // `HashJoinExec::left()` (build side) with `PartitionMode::CollectLeft`, while `fact_wide`
    // (max_rows = 400) becomes `HashJoinExec::right()` (probe side).
    let on_ctx = Arc::new(QueryContextBuilder::default().build());
    let on_plan = build_physical_plan(fe, hetero_sql, on_ctx.clone()).await;
    let on_join = find_hash_join(&on_plan).expect("expected HashJoinExec");
    assert_eq!(on_join.mode, PartitionMode::CollectLeft);
    let mut left_scans = Vec::new();
    let mut right_scans = Vec::new();
    collect_merge_scans(on_join.left(), &mut left_scans);
    collect_merge_scans(on_join.right(), &mut right_scans);
    assert_eq!(left_scans.len(), 1);
    assert_eq!(right_scans.len(), 1);
    assert_eq!(left_scans[0].table().table_name, "dim_narrow");
    assert_eq!(
        left_scans[0].resolved_scan_bounds().map(|b| b.max_rows),
        Some(4)
    );
    assert_eq!(right_scans[0].table().table_name, "fact_wide");
    assert_eq!(
        right_scans[0].resolved_scan_bounds().map(|b| b.max_rows),
        Some(400)
    );

    // Session opt-out (`SET query.enable_join_scan_bounds = false`): zero scan_bounds resolved,
    // preserving the original SQL join orientation (`fact_wide` on left, `dim_narrow` on right).
    let off_ctx = Arc::new(QueryContextBuilder::default().build());
    off_ctx
        .configuration_parameter()
        .set_query_option("query.enable_join_scan_bounds", "false")
        .unwrap();
    let off_plan = build_physical_plan(fe, hetero_sql, off_ctx.clone()).await;
    let off_join = find_hash_join(&off_plan).expect("expected HashJoinExec");
    let mut off_left_scans = Vec::new();
    let mut off_right_scans = Vec::new();
    collect_merge_scans(off_join.left(), &mut off_left_scans);
    collect_merge_scans(off_join.right(), &mut off_right_scans);
    assert_eq!(off_left_scans[0].table().table_name, "fact_wide");
    assert_eq!(off_left_scans[0].resolved_scan_bounds(), None);
    assert_eq!(off_right_scans[0].table().table_name, "dim_narrow");
    assert_eq!(off_right_scans[0].resolved_scan_bounds(), None);

    // Both settings execute end-to-end across 2 Datanodes over Flight gRPC (verifying Frontend-only
    // option stripping on `off_ctx`) and produce identical query results.
    let on_rows = query_pretty_rows(fe, hetero_sql, on_ctx).await;
    let off_rows = query_pretty_rows(fe, hetero_sql, off_ctx).await;
    assert_eq!(on_rows, off_rows);
    assert!(on_rows.contains("a00"), "{on_rows}");
    assert!(on_rows.contains("z01"), "{on_rows}");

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

    let self_ctx = Arc::new(QueryContextBuilder::default().build());
    let self_plan = build_physical_plan(fe, self_join_sql, self_ctx.clone()).await;
    let self_join = find_hash_join(&self_plan).expect("expected HashJoinExec for self-join");
    assert_eq!(self_join.mode, PartitionMode::CollectLeft);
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

    let self_off_ctx = Arc::new(QueryContextBuilder::default().build());
    self_off_ctx
        .configuration_parameter()
        .set_query_option("query.enable_join_scan_bounds", "false")
        .unwrap();
    assert_eq!(
        query_pretty_rows(fe, self_join_sql, self_ctx).await,
        query_pretty_rows(fe, self_join_sql, self_off_ctx).await,
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_distributed_join_selection_asof_limit_alias_and_read_fence_safety() {
    common_telemetry::init_default_ut_logging();
    let cluster = GreptimeDbClusterBuilder::new("dist_join_selection_safety")
        .await
        .with_datanodes(2)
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
    let ctx = Arc::new(QueryContextBuilder::default().build());
    let plan = build_physical_plan(fe, asof_like_sql, ctx.clone()).await;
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
    // Outer `WHERE sub.aliased_ts >= 9000` sits ABOVE `LIMIT 1` on `quotes`, so `quotes`'s
    // scan_bounds must NOT push `ts >= 9000` below `LIMIT 1`.
    let limit_alias_sql = "SELECT sub.sym, sub.price, t.qty
        FROM (
            SELECT sym, ts AS aliased_ts, price
            FROM quotes
            ORDER BY ts ASC
            LIMIT 1
        ) sub
        JOIN trades t ON sub.sym = t.sym
        WHERE sub.aliased_ts >= 9000";
    let limit_ctx = Arc::new(QueryContextBuilder::default().build());
    let limit_plan = build_physical_plan(fe, limit_alias_sql, limit_ctx.clone()).await;
    let mut limit_scans = Vec::new();
    collect_merge_scans(&limit_plan, &mut limit_scans);
    let quotes_limit_scan = limit_scans
        .iter()
        .find(|s| s.table().table_name == "quotes")
        .expect("expected quotes MergeScanExec");
    assert_eq!(
        quotes_limit_scan.resolved_scan_bounds().map(|b| b.max_rows),
        Some(4),
        "outer filter above LIMIT 1 must not prune SST 1 below LIMIT"
    );
    // And MergeScanExec's published statistics remain capped by structural `LIMIT 1 * 2 regions = 2`!
    assert_eq!(
        StatisticsContext::new()
            .compute(*quotes_limit_scan, &StatisticsArgs::new())
            .unwrap()
            .num_rows,
        datafusion::common::stats::Precision::Inexact(2)
    );

    // 3. Read-fence guard on real 2-Datanode cluster: attaching `snapshot_seqs` skips scan_bounds
    // completely (`resolved_scan_bounds == None`) while preserving structural `LIMIT` bounds!
    let fenced_ctx = Arc::new(QueryContextBuilder::default().build());
    fenced_ctx.set_snapshot(quotes_limit_scan.regions()[0].as_u64(), u64::MAX);
    let fenced_plan = build_physical_plan(fe, limit_alias_sql, fenced_ctx).await;
    let mut fenced_scans = Vec::new();
    collect_merge_scans(&fenced_plan, &mut fenced_scans);
    for s in &fenced_scans {
        assert_eq!(
            s.resolved_scan_bounds(),
            None,
            "read-fenced query must issue zero scan_bounds RPCs"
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
        datafusion::common::stats::Precision::Inexact(2)
    );
}
