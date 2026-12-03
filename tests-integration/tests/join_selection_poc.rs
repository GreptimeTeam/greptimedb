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

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use common_base::Plugins;
use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, MITO_ENGINE};
use common_meta::peer::Peer;
use common_query::{Output, OutputData};
use common_recordbatch::util::collect_batches;
use common_time::util as time_util;
use datafusion::common::JoinType;
use datafusion::common::stats::Precision;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{ExecutionPlan, StatisticsArgs, StatisticsContext};
use datanode::datanode::Datanode;
use frontend::instance::Instance;
use meta_srv::metasrv::SelectorContext;
use meta_srv::selector::round_robin::RoundRobinSelector;
use meta_srv::selector::{Selector, SelectorOptions};
use mito2::config::MitoConfig;
use query::dist_plan::{MergeScanExec, RegionStatSnapshotCacheRef};
use query::options::{
    JoinEstimateMode, JoinEstimateOptions, JoinEstimateRuntimeOverride, QueryOptions,
};
use servers::query_handler::sql::SqlQueryHandler;
use session::context::{QueryContext, QueryContextBuilder, QueryContextRef};
use tests_integration::cluster::{GetFlightInfoFault, GreptimeDbClusterBuilder};
use tests_integration::standalone::GreptimeDbStandaloneBuilder;

const WIDE_JOIN_SQL: &str = "\
SELECT e.ts, e.payload, d.label \
FROM events e JOIN devices d ON e.device_id = d.device_id \
WHERE e.ts >= '1970-01-01T00:00:00.000Z' AND e.ts < '1970-01-01T00:00:10.000Z'";

const NARROW_JOIN_SQL: &str = "\
SELECT e.ts, e.payload, d.label \
FROM events e JOIN devices d ON e.device_id = d.device_id \
WHERE e.ts >= '1970-01-01T00:00:00.000Z' AND e.ts < '1970-01-01T00:00:00.010Z'";

const SKEWED_NARROW_JOIN_SQL: &str = "\
SELECT e.ts, e.payload, d.label \
FROM events_skewed e JOIN devices d ON e.device_id = d.device_id \
WHERE e.ts >= '1970-01-01T00:00:00.000Z' AND e.ts < '1970-01-01T00:00:00.010Z'";

const SELF_JOIN_SQL: &str = "\
SELECT e1.ts, e2.payload \
FROM events e1 JOIN events e2 ON e1.device_id = e2.device_id \
WHERE e1.ts >= '1970-01-01T00:00:00.000Z' AND e1.ts < '1970-01-01T00:00:10.000Z' \
  AND e2.ts >= '1970-01-01T00:00:00.000Z' AND e2.ts < '1970-01-01T00:00:00.010Z'";

const CTE_JOIN_SQL: &str = "\
WITH top_dbs AS ( \
  SELECT \"db\", count(*) AS cnt FROM cte_join_logs \
  GROUP BY \"db\" ORDER BY cnt DESC LIMIT 5 \
) \
SELECT t.\"db\", count(*) AS c \
FROM cte_join_logs AS t \
JOIN top_dbs td ON t.\"db\" = td.\"db\" \
GROUP BY t.\"db\" ORDER BY c DESC, t.\"db\"";

/// Deterministic 2-datanode selector placing 3-region tables onto `[Peer 1, Peer 1, Peer 2]`
/// and 1-region tables onto `[Peer 1]`.
struct TwoOnePeerSelector;

#[async_trait::async_trait]
impl Selector for TwoOnePeerSelector {
    type Context = SelectorContext;
    type Output = Vec<Peer>;

    async fn select(
        &self,
        ctx: &Self::Context,
        mut opts: SelectorOptions<'_>,
    ) -> meta_srv::error::Result<Self::Output> {
        let wanted = opts.min_required_items;
        opts.min_required_items = 2;
        opts.allow_duplication = true;
        let mut peers = RoundRobinSelector::default().select(ctx, opts).await?;
        peers.sort_by_key(|p| p.id);
        let p1 = peers[0].clone();
        let p2 = peers.get(1).cloned().unwrap_or_else(|| p1.clone());
        let out = match wanted {
            3 => vec![p1.clone(), p1, p2],
            1 => vec![p1],
            n => (0..n)
                .map(|i| if i % 2 == 0 { p1.clone() } else { p2.clone() })
                .collect(),
        };
        Ok(out)
    }
}

fn poc_mito_config() -> MitoConfig {
    MitoConfig {
        default_flat_format: true,
        experimental_metadata_aggr: false,
        schedule_compaction_after_edit: false,
        ..Default::default()
    }
}

fn poc_query_options() -> QueryOptions {
    QueryOptions {
        parallelism: 4,
        ..Default::default()
    }
}

async fn exec_sql(instance: &Instance, sql: &str) -> Output {
    exec_sql_with_ctx(instance, sql, QueryContext::arc()).await
}

async fn exec_sql_with_ctx(instance: &Instance, sql: &str, ctx: QueryContextRef) -> Output {
    SqlQueryHandler::do_query(instance, sql, ctx)
        .await
        .remove(0)
        .unwrap()
}

async fn drain_row_count(data: OutputData) -> usize {
    match data {
        OutputData::AffectedRows(n) => n,
        OutputData::RecordBatches(batches) => batches.iter().map(|b| b.num_rows()).sum(),
        OutputData::Stream(stream) => collect_batches(stream)
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum(),
    }
}

#[derive(Debug, Clone)]
struct SideSummary {
    table_name: String,
    region_count: usize,
    expected_num_rows: Option<usize>,
    accepted_dyn_filter: bool,
    post_stats_rows: Precision<usize>,
    post_stats_bytes: Precision<usize>,
    join_input_rows: Precision<usize>,
    join_input_bytes: Precision<usize>,
}

#[derive(Debug, Clone)]
struct JoinPlanSummary {
    mode: PartitionMode,
    join_type: JoinType,
    build: SideSummary,
    probe: SideSummary,
    executed_rows: usize,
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

fn collect_merge_scans(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<MergeScanExec>) {
    if let Some(scan) = plan.downcast_ref::<MergeScanExec>() {
        out.push(scan.clone());
    }
    for child in plan.children() {
        collect_merge_scans(child, out);
    }
}

fn summarize_side(plan: &Arc<dyn ExecutionPlan>) -> SideSummary {
    let mut scans = Vec::new();
    collect_merge_scans(plan, &mut scans);
    assert_eq!(
        scans.len(),
        1,
        "expected exactly one MergeScanExec on join side, got {}",
        scans.len()
    );
    let scan = &scans[0];
    let stats = StatisticsContext::new()
        .compute(scan, &StatisticsArgs::new())
        .unwrap();
    let join_input_stats = StatisticsContext::new()
        .compute(plan.as_ref(), &StatisticsArgs::new())
        .unwrap();
    SideSummary {
        table_name: scan.table().table_name.clone(),
        region_count: scan.regions().len(),
        expected_num_rows: scan.expected_num_rows_option(),
        accepted_dyn_filter: scan.has_accepted_dyn_filter(),
        post_stats_rows: stats.num_rows,
        post_stats_bytes: stats.total_byte_size,
        join_input_rows: join_input_stats.num_rows,
        join_input_bytes: join_input_stats.total_byte_size,
    }
}

async fn run_and_inspect_hash_join(
    instance: &Instance,
    sql: &str,
    ctx: QueryContextRef,
) -> JoinPlanSummary {
    let output = exec_sql_with_ctx(instance, sql, ctx).await;
    let plan = output
        .meta
        .plan
        .clone()
        .expect("SELECT query must attach physical ExecutionPlan");
    let join = find_hash_join(&plan).unwrap_or_else(|| {
        panic!("expected HashJoinExec in physical plan for SQL: {sql}");
    });
    let build = summarize_side(join.left());
    let probe = summarize_side(join.right());
    let executed_rows = drain_row_count(output.data).await;
    JoinPlanSummary {
        mode: join.mode,
        join_type: *join.join_type(),
        build,
        probe,
        executed_rows,
    }
}

fn format_ts_ms(ms: i64) -> String {
    let secs = ms / 1_000;
    let millis = ms % 1_000;
    format!("1970-01-01T00:00:{secs:02}.{millis:03}Z")
}

/// Generates 10,000 uniform rows over `[0, 10s)` across the 3 `device_id` partitions
/// (`< 400`, `[400, 700)`, `>= 700`) so that:
/// - `r0` gets 4,000 rows spanning `[0ms, 9999ms]` (4 rows in `[0, 10ms)`);
/// - `r1` gets 3,000 rows spanning `[0ms, 9999ms]` (3 rows in `[0, 10ms)`);
/// - `r2` gets 3,000 rows spanning `[0ms, 9999ms]` (3 rows in `[0, 10ms)`).
fn build_uniform_event_tuples() -> Vec<(i64, i64)> {
    let mut rows = Vec::with_capacity(10_000);
    for k in 0..1_000i64 {
        let base = k * 10;
        let t_r1_first = if k == 0 { 0 } else { base + 1 };
        let t_r2_first = if k == 0 { 0 } else { base + 2 };
        let t_r1_last = if k == 999 { 9_999 } else { base + 7 };
        let t_r2_last = if k == 999 { 9_999 } else { base + 8 };

        rows.push((k % 400, base));
        rows.push((400 + (k % 300), t_r1_first));
        rows.push((700 + (k % 300), t_r2_first));
        rows.push(((k + 100) % 400, base + 3));
        rows.push((400 + ((k + 100) % 300), base + 4));
        rows.push((700 + ((k + 100) % 300), base + 5));
        rows.push(((k + 200) % 400, base + 6));
        rows.push((400 + ((k + 200) % 300), t_r1_last));
        rows.push((700 + ((k + 200) % 300), t_r2_last));
        rows.push(((k + 300) % 400, base + 9));
    }
    rows
}

type EventTuples = Vec<(i64, i64)>;

/// Generates Flush 1 (9,000 rows in `[0, 9]ms`) and Flush 2 (1,000 rows in `[10, 9999]ms`)
/// across the 3 `device_id` partitions so every region's global range is `[0, 9999]ms` with
/// 4,000 / 3,000 / 3,000 total rows, while `[0, 10ms)` contains 3,600 + 2,700 + 2,700 = 9,000 rows.
fn build_skewed_event_flushes() -> (EventTuples, EventTuples) {
    let mut flush1 = Vec::with_capacity(9_000);
    for i in 0..3_600i64 {
        flush1.push((i % 400, i % 10));
    }
    for i in 0..2_700i64 {
        flush1.push((400 + (i % 300), i % 10));
    }
    for i in 0..2_700i64 {
        flush1.push((700 + (i % 300), i % 10));
    }

    let mut flush2 = Vec::with_capacity(1_000);
    for i in 0..400i64 {
        let ts = if i == 0 {
            10
        } else if i == 399 {
            9_999
        } else {
            10 + (i * 9_989) / 399
        };
        flush2.push((i, ts));
    }
    for i in 0..300i64 {
        let ts = if i == 0 {
            10
        } else if i == 299 {
            9_999
        } else {
            10 + (i * 9_989) / 299
        };
        flush2.push((400 + i, ts));
    }
    for i in 0..300i64 {
        let ts = if i == 0 {
            10
        } else if i == 299 {
            9_999
        } else {
            10 + (i * 9_989) / 299
        };
        flush2.push((700 + i, ts));
    }
    (flush1, flush2)
}

async fn insert_event_batches(instance: &Instance, table: &str, tuples: &[(i64, i64)]) {
    for chunk in tuples.chunks(2_000) {
        let mut values = String::with_capacity(chunk.len() * 48);
        for (idx, &(device_id, ts_ms)) in chunk.iter().enumerate() {
            if idx > 0 {
                values.push(',');
            }
            let ts = format_ts_ms(ts_ms);
            values.push_str(&format!("({device_id}, 'p-{device_id}', '{ts}')"));
        }
        exec_sql(instance, &format!("INSERT INTO {table} VALUES {values}")).await;
    }
}

async fn setup_poc_tables(instance: &Instance) {
    for table in ["events", "events_skewed"] {
        exec_sql(
            instance,
            &format!(
                "CREATE TABLE {table} (
                    device_id BIGINT NOT NULL,
                    payload STRING,
                    ts TIMESTAMP(3) TIME INDEX,
                    PRIMARY KEY (device_id)
                )
                PARTITION ON COLUMNS (device_id) (
                    device_id < 400,
                    device_id >= 400 AND device_id < 700,
                    device_id >= 700
                )
                WITH (append_mode = 'true')"
            ),
        )
        .await;
    }

    exec_sql(
        instance,
        "CREATE TABLE devices (
            device_id BIGINT NOT NULL,
            label STRING,
            ts TIMESTAMP(3) TIME INDEX,
            PRIMARY KEY (device_id)
        ) WITH (append_mode = 'true')",
    )
    .await;

    let uniform = build_uniform_event_tuples();
    insert_event_batches(instance, "events", &uniform).await;
    exec_sql(instance, "ADMIN FLUSH_TABLE('events')").await;

    let mut device_values = String::with_capacity(1_000 * 48);
    for device_id in 0..1_000i64 {
        if device_id > 0 {
            device_values.push(',');
        }
        let ts = format_ts_ms(device_id);
        device_values.push_str(&format!("({device_id}, 'dev-{device_id}', '{ts}')"));
    }
    exec_sql(
        instance,
        &format!("INSERT INTO devices VALUES {device_values}"),
    )
    .await;
    exec_sql(instance, "ADMIN FLUSH_TABLE('devices')").await;

    let (flush1, flush2) = build_skewed_event_flushes();
    insert_event_batches(instance, "events_skewed", &flush1).await;
    exec_sql(instance, "ADMIN FLUSH_TABLE('events_skewed')").await;
    insert_event_batches(instance, "events_skewed", &flush2).await;
    exec_sql(instance, "ADMIN FLUSH_TABLE('events_skewed')").await;

    exec_sql(
        instance,
        "CREATE TABLE cte_join_logs (
            ts TIMESTAMP(3) TIME INDEX,
            \"db\" STRING,
            val DOUBLE
        )
        PARTITION ON COLUMNS (\"db\") (
            \"db\" < 'b',
            \"db\" >= 'b' AND \"db\" < 'c',
            \"db\" >= 'c'
        )
        WITH (append_mode = 'true')",
    )
    .await;
    exec_sql(
        instance,
        "INSERT INTO cte_join_logs VALUES
            ('2024-01-01T00:00:00.000Z', 'a', 1.0),
            ('2024-01-01T00:00:01.000Z', 'a', 2.0),
            ('2024-01-01T00:00:02.000Z', 'b', 3.0),
            ('2024-01-01T00:00:03.000Z', 'b', 4.0),
            ('2024-01-01T00:00:04.000Z', 'c', 5.0),
            ('2024-01-01T00:00:05.000Z', 'c', 6.0)",
    )
    .await;
    exec_sql(instance, "ADMIN FLUSH_TABLE('cte_join_logs')").await;
}

async fn sync_region_stat_cache(
    instance: &Instance,
    cache: &RegionStatSnapshotCacheRef,
    datanodes: &[&Datanode],
) {
    let now_millis = time_util::current_time_millis();
    for datanode in datanodes {
        let region_server = datanode.region_server();
        let mito = region_server.mito_engine().unwrap();
        for region in mito.regions() {
            let region_id = region.region_id();
            let leader = instance
                .partition_manager()
                .find_region_leader(region_id)
                .await
                .unwrap();
            let stat = region_server
                .region_statistic(region_id)
                .expect("mito region statistic");
            cache.upsert_region_statistic(leader.id, region_id, MITO_ENGINE, now_millis, &stat);
        }
    }
}

async fn lookup_table_id(instance: &Instance, table_name: &str) -> u32 {
    instance
        .catalog_manager()
        .table(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, table_name, None)
        .await
        .unwrap()
        .unwrap()
        .table_info()
        .table_id()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_join_selection_poc_standalone() {
    common_telemetry::init_default_ut_logging();

    let runtime_override = JoinEstimateRuntimeOverride::new();
    let plugins = Plugins::new();
    plugins.insert(runtime_override.clone());

    let standalone = GreptimeDbStandaloneBuilder::new("join_selection_poc_standalone")
        .with_query_options(poc_query_options())
        .with_mito_config(poc_mito_config())
        .with_plugin(plugins)
        .build()
        .await;
    let fe = standalone.fe_instance();
    let stat_cache = fe
        .plugins()
        .get::<RegionStatSnapshotCacheRef>()
        .expect("FrontendBuilder must register RegionStatSnapshotCacheRef");

    setup_poc_tables(fe).await;
    sync_region_stat_cache(fe, &stat_cache, &[&standalone.datanode]).await;

    // Baseline row counts under `Off` mode.
    runtime_override.set(JoinEstimateOptions::with_mode(JoinEstimateMode::Off));
    let off_wide = run_and_inspect_hash_join(fe, WIDE_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(off_wide.executed_rows, 10_000);
    assert_eq!(off_wide.build.expected_num_rows, None);
    assert_eq!(off_wide.probe.expected_num_rows, None);

    let off_narrow = run_and_inspect_hash_join(fe, NARROW_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(off_narrow.executed_rows, 10);

    // 1. 10s wide window (`BatchedRpc`): `events = 10,000` vs `devices = 1,000` -> `devices` is build side.
    runtime_override.set(JoinEstimateOptions::with_mode(JoinEstimateMode::BatchedRpc));
    let wide = run_and_inspect_hash_join(fe, WIDE_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(wide.mode, PartitionMode::CollectLeft);
    assert_eq!(wide.build.table_name, "devices");
    assert_eq!(wide.build.region_count, 1);
    assert_eq!(wide.build.expected_num_rows, Some(1_000));
    assert!(!wide.build.accepted_dyn_filter);
    assert_eq!(wide.build.post_stats_rows, Precision::Inexact(1_000));
    assert_eq!(wide.build.post_stats_bytes, Precision::Absent);
    assert_eq!(wide.build.join_input_rows, Precision::Inexact(1_000));
    assert_eq!(wide.build.join_input_bytes, Precision::Absent);
    assert_eq!(wide.probe.table_name, "events");
    assert_eq!(wide.probe.region_count, 3);
    assert_eq!(wide.probe.expected_num_rows, Some(10_000));
    assert!(wide.probe.accepted_dyn_filter);
    assert_eq!(
        wide.probe.post_stats_rows,
        Precision::Absent,
        "accepted dynamic filter pushdown (`PushedDown::Yes`) must invalidate probe MergeScanExec stats"
    );
    assert_eq!(wide.probe.post_stats_bytes, Precision::Absent);
    assert_eq!(wide.probe.join_input_rows, Precision::Absent);
    assert_eq!(wide.probe.join_input_bytes, Precision::Absent);
    assert_eq!(wide.executed_rows, off_wide.executed_rows);

    // 2. 10ms narrow window (`BatchedRpc`): `events = 10` vs `devices = 1,000` -> flips to `events` as build side!
    let narrow = run_and_inspect_hash_join(fe, NARROW_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(narrow.mode, PartitionMode::CollectLeft);
    assert_eq!(narrow.build.table_name, "events");
    assert_eq!(narrow.build.expected_num_rows, Some(10));
    assert!(!narrow.build.accepted_dyn_filter);
    assert_eq!(narrow.build.post_stats_rows, Precision::Inexact(10));
    assert_eq!(narrow.probe.table_name, "devices");
    assert_eq!(narrow.probe.expected_num_rows, Some(1_000));
    assert!(narrow.probe.accepted_dyn_filter);
    assert_eq!(narrow.probe.post_stats_rows, Precision::Absent);
    assert_eq!(narrow.executed_rows, off_narrow.executed_rows);

    // 3. When remote dynamic filter pushdown returns `PushedDown::No` (disabled via extension),
    //    probe `MergeScanExec` retains its planning-time `Inexact(1_000)` estimate.
    let no_rdf_ctx = Arc::new(
        QueryContextBuilder::default()
            .set_extension(
                "query.enable_remote_dynamic_filter_pushdown".to_string(),
                "false".to_string(),
            )
            .build(),
    );
    let narrow_no_rdf = run_and_inspect_hash_join(fe, NARROW_JOIN_SQL, no_rdf_ctx).await;
    assert_eq!(narrow_no_rdf.build.table_name, "events");
    assert!(!narrow_no_rdf.probe.accepted_dyn_filter);
    assert_eq!(
        narrow_no_rdf.probe.post_stats_rows,
        Precision::Inexact(1_000)
    );
    assert_eq!(narrow_no_rdf.executed_rows, 10);

    // 4. Dual-SST skewed 10ms window: `HeartbeatUniform` misestimates `10` and picks `events_skewed`,
    //    while `BatchedRpc` estimates `9,000` and picks `devices`!
    runtime_override.set(JoinEstimateOptions::with_mode(
        JoinEstimateMode::HeartbeatUniform,
    ));
    let hb_skewed =
        run_and_inspect_hash_join(fe, SKEWED_NARROW_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(hb_skewed.mode, PartitionMode::CollectLeft);
    assert_eq!(hb_skewed.build.table_name, "events_skewed");
    assert_eq!(hb_skewed.build.expected_num_rows, Some(10));
    assert_eq!(hb_skewed.probe.table_name, "devices");
    assert_eq!(hb_skewed.probe.expected_num_rows, Some(1_000));
    assert_eq!(hb_skewed.executed_rows, 9_000);

    runtime_override.set(JoinEstimateOptions::with_mode(JoinEstimateMode::BatchedRpc));
    let rpc_skewed =
        run_and_inspect_hash_join(fe, SKEWED_NARROW_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(rpc_skewed.mode, PartitionMode::CollectLeft);
    assert_eq!(rpc_skewed.build.table_name, "devices");
    assert_eq!(rpc_skewed.build.expected_num_rows, Some(1_000));
    assert_eq!(rpc_skewed.probe.table_name, "events_skewed");
    assert_eq!(rpc_skewed.probe.expected_num_rows, Some(9_000));
    assert_eq!(rpc_skewed.executed_rows, 9_000);

    // 5. Self-join (`events e1` wide 10s JOIN `events e2` narrow 10ms): occurrence binding keeps
    //    `e1 = 10,000` and `e2 = 10` distinct, selecting `e2` as `HashJoinExec::left()`!
    let self_join = run_and_inspect_hash_join(fe, SELF_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(self_join.mode, PartitionMode::CollectLeft);
    assert_eq!(self_join.build.table_name, "events");
    assert_eq!(self_join.build.expected_num_rows, Some(10));
    assert_eq!(self_join.probe.table_name, "events");
    assert_eq!(self_join.probe.expected_num_rows, Some(10_000));
    assert_eq!(self_join.executed_rows, 100);

    // 6. `cte_join_build_side` bounded CTE regression across all 3 modes (even after SST flush).
    for mode in [
        JoinEstimateMode::Off,
        JoinEstimateMode::HeartbeatUniform,
        JoinEstimateMode::BatchedRpc,
    ] {
        runtime_override.set(JoinEstimateOptions::with_mode(mode));
        let cte = run_and_inspect_hash_join(fe, CTE_JOIN_SQL, QueryContext::arc()).await;
        assert_eq!(cte.mode, PartitionMode::CollectLeft, "mode={mode:?}");
        assert_eq!(cte.join_type, JoinType::RightSemi, "mode={mode:?}");
        assert_eq!(cte.build.expected_num_rows, None, "mode={mode:?}");
        assert_eq!(cte.probe.expected_num_rows, None, "mode={mode:?}");
        assert_eq!(cte.executed_rows, 3, "mode={mode:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_join_selection_poc_two_datanodes_real_flight_grpc() {
    common_telemetry::init_default_ut_logging();

    let runtime_override = JoinEstimateRuntimeOverride::new();
    let fe_plugins = Plugins::new();
    fe_plugins.insert(runtime_override.clone());
    let mut query_options = poc_query_options();
    query_options.join_estimate =
        JoinEstimateOptions::with_mode(JoinEstimateMode::HeartbeatUniform);

    let cluster = GreptimeDbClusterBuilder::new("join_selection_poc_2dn")
        .await
        .with_datanodes(2)
        .with_real_datanode_grpc_addr(true)
        .with_frontend_real_datanode_grpc(true)
        .with_meta_selector(Arc::new(TwoOnePeerSelector))
        .with_query_options(query_options)
        .with_mito_config(poc_mito_config())
        .with_frontend_plugins(fe_plugins)
        .build(false)
        .await;

    let fe = cluster.fe_instance();
    let stat_cache = fe
        .plugins()
        .get::<RegionStatSnapshotCacheRef>()
        .expect("FrontendBuilder must register RegionStatSnapshotCacheRef");

    setup_poc_tables(fe).await;

    let stats1 = cluster.datanode_rpc_stats(1).expect("rpc stats dn1");
    let stats2 = cluster.datanode_rpc_stats(2).expect("rpc stats dn2");
    let clear_rpc_records = || {
        stats1.clear_join_estimate_records();
        stats2.clear_join_estimate_records();
    };

    let events_table_id = lookup_table_id(fe, "events").await;
    let devices_table_id = lookup_table_id(fe, "devices").await;
    let skewed_table_id = lookup_table_id(fe, "events_skewed").await;

    // Observe the production cache refresh after both datanodes report the flushed rows.
    let mut heartbeat_regions = Vec::new();
    for (table_id, expected_rows) in [
        (events_table_id, vec![4_000, 3_000, 3_000]),
        (devices_table_id, vec![1_000]),
        (skewed_table_id, vec![4_000, 3_000, 3_000]),
    ] {
        let route = fe
            .partition_manager()
            .find_physical_table_route(table_id)
            .await
            .unwrap();
        assert_eq!(route.region_routes.len(), expected_rows.len());
        for region in &route.region_routes {
            heartbeat_regions.push((
                region.leader_peer.as_ref().unwrap().id,
                region.region.id,
                expected_rows[region.region.id.region_number() as usize],
            ));
        }
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        while !heartbeat_regions.iter().all(|&(peer, region, rows)| {
            stat_cache
                .get(peer, region)
                .is_some_and(|stat| stat.has_complete_row_count && stat.num_rows == rows)
        }) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("frontend must refresh region counts from real datanode heartbeats");
    let hb_skewed =
        run_and_inspect_hash_join(fe, SKEWED_NARROW_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(stats1.get_flight_info_requests(), 0);
    assert_eq!(stats2.get_flight_info_requests(), 0);
    assert_eq!(hb_skewed.build.table_name, "events_skewed");
    assert_eq!(hb_skewed.build.expected_num_rows, Some(10));
    assert_eq!(hb_skewed.probe.expected_num_rows, Some(1_000));
    assert_eq!(hb_skewed.executed_rows, 9_000);

    // Baseline under `Off` mode + capture wire `DoGet` QueryContext extensions.
    clear_rpc_records();
    runtime_override.set(JoinEstimateOptions::with_mode(JoinEstimateMode::Off));
    let off_wide = run_and_inspect_hash_join(fe, WIDE_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(off_wide.executed_rows, 10_000);
    assert_eq!(stats1.get_flight_info_requests(), 0);
    assert_eq!(stats2.get_flight_info_requests(), 0);
    let strip_per_query_rdf =
        |exts: Vec<BTreeMap<String, String>>| -> Vec<BTreeMap<String, String>> {
            exts.into_iter()
                .map(|mut m| {
                    m.remove("remote_query_id");
                    m.remove("initial_remote_dyn_filter_registrations");
                    m
                })
                .collect()
        };
    let off_dn1_exts = strip_per_query_rdf(stats1.do_get_query_extensions());
    let off_dn2_exts = strip_per_query_rdf(stats2.do_get_query_extensions());
    assert!(!off_dn1_exts.is_empty());
    assert!(!off_dn2_exts.is_empty());

    // 1. Zero-waste admission guards under `BatchedRpc`:
    //    - Plain single-table SELECT -> 0 `GetFlightInfo` RPCs
    //    - `SortMergeJoin` (`prefer_hash_join = false`) -> 0 `GetFlightInfo` RPCs
    //    - Bounded CTE aggregate join (`cte_join_build_side`) -> 0 `GetFlightInfo` RPCs
    runtime_override.set(JoinEstimateOptions::with_mode(JoinEstimateMode::BatchedRpc));
    clear_rpc_records();
    let single_scan_out = exec_sql(
        fe,
        "SELECT e.ts, e.payload FROM events e \
         WHERE e.ts >= '1970-01-01T00:00:00.000Z' AND e.ts < '1970-01-01T00:00:00.010Z'",
    )
    .await;
    assert_eq!(drain_row_count(single_scan_out.data).await, 10);
    assert_eq!(stats1.get_flight_info_requests(), 0);
    assert_eq!(stats2.get_flight_info_requests(), 0);

    clear_rpc_records();
    let smj_ctx = Arc::new(
        QueryContextBuilder::default()
            .set_extension(
                "datafusion.optimizer.prefer_hash_join".to_string(),
                "false".to_string(),
            )
            .build(),
    );
    let smj_out = exec_sql_with_ctx(fe, NARROW_JOIN_SQL, smj_ctx).await;
    assert!(
        find_hash_join(smj_out.meta.plan.as_ref().unwrap()).is_none(),
        "prefer_hash_join=false must plan SortMergeJoin instead of HashJoinExec"
    );
    assert_eq!(drain_row_count(smj_out.data).await, 10);
    assert_eq!(stats1.get_flight_info_requests(), 0);
    assert_eq!(stats2.get_flight_info_requests(), 0);

    clear_rpc_records();
    let cte = run_and_inspect_hash_join(fe, CTE_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(cte.mode, PartitionMode::CollectLeft);
    assert_eq!(cte.join_type, JoinType::RightSemi);
    assert_eq!(cte.executed_rows, 3);
    assert_eq!(stats1.get_flight_info_requests(), 0);
    assert_eq!(stats2.get_flight_info_requests(), 0);

    clear_rpc_records();
    let fixed_join_ctx = Arc::new(
        QueryContextBuilder::default()
            .set_extension("query.parallelism".to_string(), "1".to_string())
            .set_extension(
                "datafusion.optimizer.join_reordering".to_string(),
                "false".to_string(),
            )
            .build(),
    );
    let fixed_join = run_and_inspect_hash_join(fe, NARROW_JOIN_SQL, fixed_join_ctx).await;
    assert_eq!(fixed_join.mode, PartitionMode::CollectLeft);
    assert_eq!(fixed_join.executed_rows, 10);
    assert_eq!(stats1.get_flight_info_requests(), 0);
    assert_eq!(stats2.get_flight_info_requests(), 0);

    for table in ["updates_a", "updates_b"] {
        exec_sql(
            fe,
            &format!("CREATE TABLE {table} (id BIGINT, ts TIMESTAMP TIME INDEX, PRIMARY KEY (id))"),
        )
        .await;
        exec_sql(
            fe,
            &format!("INSERT INTO {table} VALUES (1, '1970-01-01T00:00:00Z')"),
        )
        .await;
    }
    clear_rpc_records();
    let update_join = run_and_inspect_hash_join(
        fe,
        "SELECT a.ts, b.ts FROM updates_a a JOIN updates_b b ON a.id = b.id",
        QueryContext::arc(),
    )
    .await;
    assert_eq!(update_join.executed_rows, 1);
    assert_eq!(update_join.build.expected_num_rows, None);
    assert_eq!(update_join.probe.expected_num_rows, None);
    assert_eq!(stats1.get_flight_info_requests(), 0);
    assert_eq!(stats2.get_flight_info_requests(), 0);

    // 2. Per-peer batching (`[2 regions on Peer 1, 1 region on Peer 2]`), wire purity, & 10s wide join.
    clear_rpc_records();
    let wide = run_and_inspect_hash_join(fe, WIDE_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(wide.mode, PartitionMode::CollectLeft);
    assert_eq!(wide.build.table_name, "devices");
    assert_eq!(wide.build.expected_num_rows, Some(1_000));
    assert_eq!(wide.build.post_stats_rows, Precision::Inexact(1_000));
    assert_eq!(wide.build.post_stats_bytes, Precision::Absent);
    assert_eq!(wide.build.join_input_rows, Precision::Inexact(1_000));
    assert_eq!(wide.build.join_input_bytes, Precision::Absent);
    assert_eq!(wide.probe.table_name, "events");
    assert_eq!(wide.probe.expected_num_rows, Some(10_000));
    assert_eq!(wide.probe.post_stats_rows, Precision::Absent);
    assert_eq!(wide.probe.post_stats_bytes, Precision::Absent);
    assert_eq!(wide.probe.join_input_rows, Precision::Absent);
    assert_eq!(wide.probe.join_input_bytes, Precision::Absent);
    assert_eq!(wide.executed_rows, 10_000);

    let dn1_batches = stats1.estimate_batches();
    let dn2_batches = stats2.estimate_batches();
    let dn1_events: Vec<_> = dn1_batches
        .iter()
        .filter(|b| b.table_id == events_table_id)
        .collect();
    let dn2_events: Vec<_> = dn2_batches
        .iter()
        .filter(|b| b.table_id == events_table_id)
        .collect();
    let dn1_devices: Vec<_> = dn1_batches
        .iter()
        .filter(|b| b.table_id == devices_table_id)
        .collect();
    let dn2_devices: Vec<_> = dn2_batches
        .iter()
        .filter(|b| b.table_id == devices_table_id)
        .collect();
    assert_eq!(
        dn1_events.len(),
        1,
        "Peer 1 must receive 1 batched RPC for events"
    );
    assert_eq!(
        dn1_events[0].region_ids.len(),
        2,
        "Peer 1 batch must pack 2 region IDs"
    );
    assert_eq!(
        dn2_events.len(),
        1,
        "Peer 2 must receive 1 batched RPC for events"
    );
    assert_eq!(
        dn2_events[0].region_ids.len(),
        1,
        "Peer 2 batch must pack 1 region ID"
    );
    assert_eq!(dn1_devices.len(), 1);
    assert_eq!(dn1_devices[0].region_ids.len(), 1);
    assert!(dn2_devices.is_empty());

    // Wire purity: outgoing `DoGet` `QueryContext.extensions()` on Datanode must contain zero
    // `join_estimate*` / `query.*` / `experimental_*` keys and match `Off` mode identically
    // outside per-query RDF registration state!
    let raw_dn1_exts = stats1.do_get_query_extensions();
    let raw_dn2_exts = stats2.do_get_query_extensions();
    for m in raw_dn1_exts.iter().chain(raw_dn2_exts.iter()) {
        for key in m.keys() {
            assert!(
                matches!(
                    key.as_str(),
                    "remote_query_id" | "initial_remote_dyn_filter_registrations"
                ),
                "unexpected extension key leaked onto DoGet wire: {key}"
            );
        }
    }
    let rpc_dn1_exts = strip_per_query_rdf(raw_dn1_exts);
    let rpc_dn2_exts = strip_per_query_rdf(raw_dn2_exts);
    assert_eq!(rpc_dn1_exts, off_dn1_exts);
    assert_eq!(rpc_dn2_exts, off_dn2_exts);

    // 3. 10ms narrow window over real Flight gRPC: build side flips from `devices` to `events`!
    clear_rpc_records();
    let narrow = run_and_inspect_hash_join(fe, NARROW_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(narrow.mode, PartitionMode::CollectLeft);
    assert_eq!(narrow.build.table_name, "events");
    assert_eq!(narrow.build.expected_num_rows, Some(10));
    assert_eq!(narrow.build.post_stats_rows, Precision::Inexact(10));
    assert_eq!(narrow.build.post_stats_bytes, Precision::Absent);
    assert_eq!(narrow.build.join_input_rows, Precision::Inexact(10));
    assert_eq!(narrow.build.join_input_bytes, Precision::Absent);
    assert_eq!(narrow.probe.table_name, "devices");
    assert_eq!(narrow.probe.expected_num_rows, Some(1_000));
    assert_eq!(narrow.probe.post_stats_rows, Precision::Absent);
    assert_eq!(narrow.probe.post_stats_bytes, Precision::Absent);
    assert_eq!(narrow.probe.join_input_rows, Precision::Absent);
    assert_eq!(narrow.probe.join_input_bytes, Precision::Absent);
    assert_eq!(narrow.executed_rows, 10);

    // [P1-3] QueryContext carrying snapshot sequence fences must skip both `HeartbeatUniform` and
    // `BatchedRpc` on Frontend (0 RPCs sent, no snapshot map mutation).
    clear_rpc_records();
    let fenced_ctx = QueryContext::arc();
    fenced_ctx.set_snapshot(
        store_api::storage::RegionId::new(events_table_id, 0).as_u64(),
        10_000,
    );
    let fenced_rpc = run_and_inspect_hash_join(fe, NARROW_JOIN_SQL, fenced_ctx.clone()).await;
    assert_eq!(stats1.get_flight_info_requests(), 0);
    assert_eq!(stats2.get_flight_info_requests(), 0);
    assert_eq!(fenced_rpc.build.expected_num_rows, None);
    assert_eq!(fenced_rpc.probe.expected_num_rows, None);
    assert_eq!(fenced_ctx.snapshots().len(), 1);
    assert_eq!(fenced_rpc.executed_rows, 10);

    runtime_override.set(JoinEstimateOptions::with_mode(
        JoinEstimateMode::HeartbeatUniform,
    ));
    let fenced_hb = run_and_inspect_hash_join(fe, NARROW_JOIN_SQL, fenced_ctx).await;
    assert_eq!(fenced_hb.build.expected_num_rows, None);
    assert_eq!(fenced_hb.probe.expected_num_rows, None);
    runtime_override.set(JoinEstimateOptions::with_mode(JoinEstimateMode::BatchedRpc));

    // [P2-2] Distributed narrow fixed-width fact table (`narrow_facts`) vs wide dimension table
    // (`wide_devices`): verify `MergeScanProjection` keeps `total_byte_size == Precision::Absent`
    // while `num_rows` drives accurate 10s (`wide_devices` build) vs 10ms (`narrow_facts` build) flip!
    exec_sql(
        fe,
        "CREATE TABLE narrow_facts (
            device_id BIGINT NOT NULL,
            val BIGINT,
            ts TIMESTAMP(3) TIME INDEX,
            PRIMARY KEY (device_id)
        )
        PARTITION ON COLUMNS (device_id) (
            device_id < 400,
            device_id >= 400 AND device_id < 700,
            device_id >= 700
        )
        WITH (append_mode = 'true')",
    )
    .await;
    exec_sql(
        fe,
        "CREATE TABLE wide_devices (
            device_id BIGINT NOT NULL,
            c1 BIGINT,
            c2 BIGINT,
            c3 BIGINT,
            c4 BIGINT,
            label STRING,
            description STRING,
            ts TIMESTAMP(3) TIME INDEX,
            PRIMARY KEY (device_id)
        ) WITH (append_mode = 'true')",
    )
    .await;
    for chunk in build_uniform_event_tuples().chunks(2_000) {
        let mut values = String::with_capacity(chunk.len() * 44);
        for (idx, &(device_id, ts_ms)) in chunk.iter().enumerate() {
            if idx > 0 {
                values.push(',');
            }
            let ts = format_ts_ms(ts_ms);
            values.push_str(&format!("({device_id}, {device_id}, '{ts}')"));
        }
        exec_sql(fe, &format!("INSERT INTO narrow_facts VALUES {values}")).await;
    }
    exec_sql(fe, "ADMIN FLUSH_TABLE('narrow_facts')").await;
    let mut wide_dev_vals = String::with_capacity(1_000 * 96);
    for device_id in 0..1_000i64 {
        if device_id > 0 {
            wide_dev_vals.push(',');
        }
        let ts = format_ts_ms(device_id);
        wide_dev_vals.push_str(&format!(
            "({device_id}, 1, 2, 3, 4, 'lbl-{device_id}', 'desc-{device_id}-wide-column', '{ts}')"
        ));
    }
    exec_sql(
        fe,
        &format!("INSERT INTO wide_devices VALUES {wide_dev_vals}"),
    )
    .await;
    exec_sql(fe, "ADMIN FLUSH_TABLE('wide_devices')").await;

    let nf_wide = run_and_inspect_hash_join(
        fe,
        "SELECT f.ts, f.val, d.c1, d.c2, d.c3, d.c4, d.label, d.description \
         FROM narrow_facts f JOIN wide_devices d ON f.device_id = d.device_id \
         WHERE f.ts >= '1970-01-01T00:00:00.000Z' AND f.ts < '1970-01-01T00:00:10.000Z'",
        QueryContext::arc(),
    )
    .await;
    assert_eq!(nf_wide.mode, PartitionMode::CollectLeft);
    assert_eq!(nf_wide.build.table_name, "wide_devices");
    assert_eq!(nf_wide.build.join_input_rows, Precision::Inexact(1_000));
    assert_eq!(nf_wide.build.join_input_bytes, Precision::Absent);
    assert_eq!(nf_wide.probe.table_name, "narrow_facts");
    assert_eq!(nf_wide.probe.expected_num_rows, Some(10_000));
    assert_eq!(nf_wide.probe.join_input_bytes, Precision::Absent);
    assert_eq!(nf_wide.executed_rows, 10_000);

    let nf_narrow = run_and_inspect_hash_join(
        fe,
        "SELECT f.ts, f.val, d.c1, d.c2, d.c3, d.c4, d.label, d.description \
         FROM narrow_facts f JOIN wide_devices d ON f.device_id = d.device_id \
         WHERE f.ts >= '1970-01-01T00:00:00.000Z' AND f.ts < '1970-01-01T00:00:00.010Z'",
        QueryContext::arc(),
    )
    .await;
    assert_eq!(nf_narrow.mode, PartitionMode::CollectLeft);
    assert_eq!(nf_narrow.build.table_name, "narrow_facts");
    assert_eq!(nf_narrow.build.join_input_rows, Precision::Inexact(10));
    assert_eq!(nf_narrow.build.join_input_bytes, Precision::Absent);
    assert_eq!(nf_narrow.probe.table_name, "wide_devices");
    assert_eq!(nf_narrow.probe.expected_num_rows, Some(1_000));
    assert_eq!(nf_narrow.probe.join_input_bytes, Precision::Absent);
    assert_eq!(nf_narrow.executed_rows, 10);

    // 4. Skewed dual-SST comparison using `BatchedRpc` per-SST bounds.
    clear_rpc_records();
    runtime_override.set(JoinEstimateOptions::with_mode(JoinEstimateMode::BatchedRpc));
    let rpc_skewed =
        run_and_inspect_hash_join(fe, SKEWED_NARROW_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(
        stats1
            .estimate_batches()
            .iter()
            .filter(|b| b.table_id == skewed_table_id)
            .map(|b| b.region_ids.len())
            .collect::<Vec<_>>(),
        vec![2]
    );
    assert_eq!(
        stats2
            .estimate_batches()
            .iter()
            .filter(|b| b.table_id == skewed_table_id)
            .map(|b| b.region_ids.len())
            .collect::<Vec<_>>(),
        vec![1]
    );
    assert_eq!(rpc_skewed.build.table_name, "devices");
    assert_eq!(rpc_skewed.build.expected_num_rows, Some(1_000));
    assert_eq!(rpc_skewed.probe.table_name, "events_skewed");
    assert_eq!(rpc_skewed.probe.expected_num_rows, Some(9_000));
    assert_eq!(rpc_skewed.executed_rows, 9_000);

    // 5. Self-join occurrence binding over distributed Flight gRPC.
    clear_rpc_records();
    let self_join = run_and_inspect_hash_join(fe, SELF_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(self_join.mode, PartitionMode::CollectLeft);
    assert_eq!(self_join.build.expected_num_rows, Some(10));
    assert_eq!(self_join.probe.expected_num_rows, Some(10_000));
    assert_eq!(self_join.executed_rows, 100);

    // 6. Graceful degradation & empirical `PartitionMode::Auto` behavior when one side is `Absent`:
    //    6a. `Peer 2` returns `Status::unimplemented` -> `events` (left, `[r0, r1]` on Peer 1 + `[r2]`
    //        on Peer 2) degrades all-or-nothing to `None` (`Absent`), while `devices` (right, `[d0]`
    //        on Peer 1) still publishes `Inexact(1_000)`.
    clear_rpc_records();
    stats2.set_get_flight_info_fault(GetFlightInfoFault::Unimplemented {
        table_id_filter: None,
    });
    let unimpl_left_absent =
        run_and_inspect_hash_join(fe, NARROW_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(unimpl_left_absent.executed_rows, 10);
    let sides_by_name: HashMap<&str, &SideSummary> = [
        (
            unimpl_left_absent.build.table_name.as_str(),
            &unimpl_left_absent.build,
        ),
        (
            unimpl_left_absent.probe.table_name.as_str(),
            &unimpl_left_absent.probe,
        ),
    ]
    .into_iter()
    .collect();
    assert_eq!(
        sides_by_name["events"].expected_num_rows, None,
        "partial peer Unimplemented must discard partial region estimates (all-or-nothing)"
    );
    assert_eq!(sides_by_name["devices"].expected_num_rows, Some(1_000));
    // Below `hash_join_single_partition_threshold_rows` (131,072), `(Absent, Inexact(1_000))`
    // swaps the known-small right side (`devices`) into `CollectLeft` build side!
    assert_eq!(unimpl_left_absent.mode, PartitionMode::CollectLeft);
    assert_eq!(unimpl_left_absent.build.table_name, "devices");

    //    6b. `Peer 2` stalls (`Delay(200ms)`) beyond `per_query_rpc_budget = 40ms` -> client times out
    //        cleanly, `events` degrades to `Absent`, `devices` keeps `Inexact(1_000)`, `DoGet` succeeds.
    stats2.set_get_flight_info_fault(GetFlightInfoFault::Delay {
        delay: Duration::from_millis(200),
        table_id_filter: None,
    });
    let mut short_budget = JoinEstimateOptions::with_mode(JoinEstimateMode::BatchedRpc);
    short_budget.timeout = Duration::from_millis(40);
    runtime_override.set(short_budget);
    let timeout_left_absent =
        run_and_inspect_hash_join(fe, WIDE_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(timeout_left_absent.executed_rows, 10_000);
    assert_eq!(timeout_left_absent.mode, PartitionMode::CollectLeft);
    assert_eq!(timeout_left_absent.build.table_name, "devices");
    assert_eq!(timeout_left_absent.build.expected_num_rows, Some(1_000));
    assert_eq!(timeout_left_absent.probe.table_name, "events");
    assert_eq!(timeout_left_absent.probe.expected_num_rows, None);
    stats2.set_get_flight_info_fault(GetFlightInfoFault::None);
    runtime_override.set(JoinEstimateOptions::with_mode(JoinEstimateMode::BatchedRpc));

    //    6c. Right side (`devices`) fails with `Unimplemented` while left side (`events`) succeeds:
    //        - Below threshold (`(Inexact(10), Absent)`, threshold = 131,072): keeps known-small left
    //          side (`events`) as `CollectLeft` build side.
    //        - Above threshold (`(Inexact(10_000), Absent)` and `(Absent, Inexact(10_000))` with
    //          `hash_join_single_partition_threshold_rows = 5_000`): neither side is known to fit
    //          `CollectLeft`, so `PartitionMode::Auto` falls back to `PartitionMode::Partitioned`
    //          preserving original `(left, right)` order!
    stats1.set_get_flight_info_fault(GetFlightInfoFault::Unimplemented {
        table_id_filter: Some(devices_table_id),
    });
    let right_absent_small_left =
        run_and_inspect_hash_join(fe, NARROW_JOIN_SQL, QueryContext::arc()).await;
    assert_eq!(right_absent_small_left.mode, PartitionMode::CollectLeft);
    assert_eq!(right_absent_small_left.build.table_name, "events");
    assert_eq!(right_absent_small_left.build.expected_num_rows, Some(10));
    assert_eq!(right_absent_small_left.probe.table_name, "devices");
    assert_eq!(right_absent_small_left.probe.expected_num_rows, None);
    assert_eq!(right_absent_small_left.executed_rows, 10);

    let low_threshold_ctx = Arc::new(
        QueryContextBuilder::default()
            .set_extension(
                "datafusion.optimizer.hash_join_single_partition_threshold_rows".to_string(),
                "5000".to_string(),
            )
            .build(),
    );
    let right_absent_large_left =
        run_and_inspect_hash_join(fe, WIDE_JOIN_SQL, low_threshold_ctx.clone()).await;
    assert_eq!(right_absent_large_left.mode, PartitionMode::Partitioned);
    assert_eq!(right_absent_large_left.build.table_name, "events");
    assert_eq!(
        right_absent_large_left.build.expected_num_rows,
        Some(10_000)
    );
    assert_eq!(right_absent_large_left.probe.table_name, "devices");
    assert_eq!(right_absent_large_left.probe.expected_num_rows, None);
    assert_eq!(right_absent_large_left.executed_rows, 10_000);

    stats1.set_get_flight_info_fault(GetFlightInfoFault::None);
    stats2.set_get_flight_info_fault(GetFlightInfoFault::Unimplemented {
        table_id_filter: None,
    });
    let left_absent_large_right = run_and_inspect_hash_join(
        fe,
        "SELECT d.label, e.payload \
         FROM devices d JOIN events e ON d.device_id = e.device_id \
         WHERE e.ts >= '1970-01-01T00:00:00.000Z' AND e.ts < '1970-01-01T00:00:10.000Z'",
        low_threshold_ctx,
    )
    .await;
    // Wait: here `devices` is left (`Inexact(1000)` < 5000) and `events` is right (`Absent`).
    // To test `(Absent, Inexact(10_000))` above threshold = 5000, fail `devices` while `devices` is left
    // and `events` (`Inexact(10_000)`) is right!
    assert_eq!(left_absent_large_right.mode, PartitionMode::CollectLeft);
    assert_eq!(left_absent_large_right.build.table_name, "devices");
    stats2.set_get_flight_info_fault(GetFlightInfoFault::None);

    stats1.set_get_flight_info_fault(GetFlightInfoFault::Unimplemented {
        table_id_filter: Some(devices_table_id),
    });
    let absent_left_large_right = run_and_inspect_hash_join(
        fe,
        "SELECT d.label, e.payload \
         FROM devices d JOIN events e ON d.device_id = e.device_id \
         WHERE e.ts >= '1970-01-01T00:00:00.000Z' AND e.ts < '1970-01-01T00:00:10.000Z'",
        Arc::new(
            QueryContextBuilder::default()
                .set_extension(
                    "datafusion.optimizer.hash_join_single_partition_threshold_rows".to_string(),
                    "5000".to_string(),
                )
                .build(),
        ),
    )
    .await;
    assert_eq!(absent_left_large_right.mode, PartitionMode::Partitioned);
    assert_eq!(absent_left_large_right.build.table_name, "devices");
    assert_eq!(absent_left_large_right.build.expected_num_rows, None);
    assert_eq!(absent_left_large_right.probe.table_name, "events");
    assert_eq!(
        absent_left_large_right.probe.expected_num_rows,
        Some(10_000)
    );
    assert_eq!(absent_left_large_right.executed_rows, 10_000);
    stats1.set_get_flight_info_fault(GetFlightInfoFault::None);
}
