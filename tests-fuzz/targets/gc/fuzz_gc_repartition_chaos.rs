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

#![no_main]

use std::env;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arbitrary::{Arbitrary, Unstructured};
use common_meta::distributed_time_constants::default_distributed_time_constants;
use common_telemetry::{info, warn};
use common_time::Timestamp;
use libfuzzer_sys::fuzz_target;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaChaRng;
use snafu::{ResultExt, ensure};
use sqlx::mysql::MySqlRow;
use sqlx::{MySql, Pool, Row};
use tests_fuzz::context::{TableContext, TableContextRef};
use tests_fuzz::error::{self, Result};
use tests_fuzz::fake::{
    MappedGenerator, WordGenerator, merge_two_word_map_fn, random_capitalize_map,
    uppercase_and_keyword_backtick_map,
};
use tests_fuzz::generator::Generator;
use tests_fuzz::generator::create_expr::{CreateTableExprGeneratorBuilder, generate_partition_def};
use tests_fuzz::generator::insert_expr::InsertExprGeneratorBuilder;
use tests_fuzz::generator::repartition_expr::{
    MergePartitionExprGeneratorBuilder, SplitPartitionExprGeneratorBuilder,
};
use tests_fuzz::ir::{
    AlterTablePartitionsExpr, CreateTableExpr, Ident, InsertIntoExpr, MySQLTsColumnTypeGenerator,
    PartitionDef, RepartitionExpr, RowValue, SimplePartitions, generate_partition_value,
    generate_unique_timestamp_for_mysql_with_clock,
};
use tests_fuzz::translator::DslTranslator;
use tests_fuzz::translator::mysql::create_expr::CreateTableExprTranslator;
use tests_fuzz::translator::mysql::insert_expr::InsertIntoExprTranslator;
use tests_fuzz::translator::mysql::repartition_expr::RepartitionExprTranslator;
use tests_fuzz::utils::cluster_info::{
    PEER_TYPE_DATANODE, fetch_nodes, wait_for_all_datanode_offline, wait_for_all_datanode_online,
};
use tests_fuzz::utils::network_chaos::{
    inject_datanode_metasrv_network_partition, recover_network_chaos,
};
use tests_fuzz::utils::partition::fetch_partitions;
use tests_fuzz::utils::pod_failure::{inject_datanode_pod_failure, recover_pod_failure};
use tests_fuzz::utils::procedure::procedure_state as fetch_procedure_state_json;
use tests_fuzz::utils::retry::retry_with_backoff;
use tests_fuzz::utils::wait::wait_condition_fn;
use tests_fuzz::utils::{
    Connections, GT_FUZZ_CLUSTER_NAME, GT_FUZZ_CLUSTER_NAMESPACE, flush_memtable,
    get_fuzz_override, get_gt_fuzz_input_max_rows, init_greptime_connections_via_env,
};
use tests_fuzz::validator;
use tests_fuzz::validator::row::{count_rows_and_distinct, fetch_values};

#[derive(Clone)]
struct FuzzContext {
    greptime: Pool<MySql>,
    kube: kube::client::Client,
    namespace: String,
    cluster_name: String,
}

const PROCEDURE_TIMEOUT: Duration = Duration::from_secs(90);
const CHAOS_DURATION_SECS: usize = 300;
const FAULT_EFFECT_TIMEOUT: Duration = Duration::from_secs(45);
const DATANODE_ONLINE_TIMEOUT: Duration = Duration::from_secs(120);
const GC_MAX_ATTEMPTS: usize = 5;
const GC_INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const GC_MAX_BACKOFF: Duration = Duration::from_secs(8);
const VALIDATION_MAX_ATTEMPTS: usize = 6;
const VALIDATION_INITIAL_BACKOFF: Duration = Duration::from_millis(500);
const VALIDATION_MAX_BACKOFF: Duration = Duration::from_secs(8);

impl FuzzContext {
    async fn close(self) {
        self.greptime.close().await;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FaultKind {
    NetworkPartition,
    PodFailure,
}

impl FromStr for FaultKind {
    type Err = ();

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "network" | "network_partition" | "network-partition" => Ok(Self::NetworkPartition),
            "pod" | "pod_failure" | "pod-failure" => Ok(Self::PodFailure),
            _ => Err(()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FaultTiming {
    /// The fault is in place before the repartition is submitted.
    BeforeSubmit,
    /// The repartition is submitted first, so the fault lands inside the procedure.
    AfterSubmit,
}

impl FromStr for FaultTiming {
    type Err = ();

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "before" | "before_submit" | "before-submit" => Ok(Self::BeforeSubmit),
            "after" | "after_submit" | "after-submit" => Ok(Self::AfterSubmit),
            _ => Err(()),
        }
    }
}

#[derive(Clone, Debug)]
struct FuzzInput {
    seed: u64,
    rows: usize,
    partitions: usize,
    repartitions: usize,
    fault: FaultKind,
    fault_timing: FaultTiming,
    chaos_delay_ms: u64,
    chaos_hold_secs: u64,
    gc_passes: usize,
}

impl Arbitrary<'_> for FuzzInput {
    fn arbitrary(u: &mut Unstructured<'_>) -> arbitrary::Result<Self> {
        let seed = get_fuzz_override::<u64>("SEED").unwrap_or(u.int_in_range(u64::MIN..=u64::MAX)?);
        let mut rng = ChaChaRng::seed_from_u64(seed);
        let rows = get_fuzz_override::<usize>("ROWS")
            .unwrap_or_else(|| rng.random_range(2..get_gt_fuzz_input_max_rows()));
        let partitions = get_fuzz_override::<usize>("PARTITIONS").unwrap_or_else(|| {
            if rng.random_bool(0.1) {
                1
            } else {
                rng.random_range(2..8)
            }
        });
        let repartitions =
            get_fuzz_override::<usize>("REPARTITIONS").unwrap_or_else(|| rng.random_range(1..3));
        let fault = get_fuzz_override::<FaultKind>("FAULT").unwrap_or_else(|| {
            if rng.random_bool(0.5) {
                FaultKind::NetworkPartition
            } else {
                FaultKind::PodFailure
            }
        });
        let fault_timing = get_fuzz_override::<FaultTiming>("FAULT_TIMING").unwrap_or_else(|| {
            if rng.random_bool(0.5) {
                FaultTiming::BeforeSubmit
            } else {
                FaultTiming::AfterSubmit
            }
        });
        let chaos_delay_ms =
            get_fuzz_override::<u64>("CHAOS_DELAY_MS").unwrap_or_else(|| rng.random_range(0..5000));
        let chaos_hold_secs =
            get_fuzz_override::<u64>("CHAOS_HOLD_SECS").unwrap_or_else(|| rng.random_range(10..20));
        let gc_passes =
            get_fuzz_override::<usize>("GC_PASSES").unwrap_or_else(|| rng.random_range(1..3));
        Ok(FuzzInput {
            seed,
            rows,
            partitions,
            repartitions,
            fault,
            fault_timing,
            chaos_delay_ms,
            chaos_hold_secs,
            gc_passes,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProcedureTerminalState {
    Done,
    Failed,
}

fn generate_create_expr<R: Rng + 'static>(
    input: &FuzzInput,
    rng: &mut R,
) -> Result<CreateTableExpr> {
    let create_table_generator = CreateTableExprGeneratorBuilder::default()
        .name_generator(Box::new(MappedGenerator::new(
            WordGenerator,
            merge_two_word_map_fn(random_capitalize_map, uppercase_and_keyword_backtick_map),
        )))
        .columns(5)
        .partition(input.partitions)
        .partition_column(input.partitions <= 1)
        .engine("mito")
        .ts_column_type_generator(Box::new(MySQLTsColumnTypeGenerator))
        .build()
        .unwrap();
    let mut expr = create_table_generator.generate(rng)?;
    for column in &mut expr.columns {
        // Defaults are stripped because the insert generator emits a bare `DEFAULT` literal for
        // defaulted columns and the server rejects it inside VALUES; this target asserts on data
        // integrity, not on default-value coverage. (`ColumnOption` is crate-private in
        // `tests_fuzz`, so defaults are recognised by the SQL they render to.)
        column
            .options
            .retain(|option| !option.to_string().starts_with("DEFAULT"));
    }
    Ok(expr)
}

fn build_insert_expr<R: Rng + 'static>(
    table_ctx: &TableContextRef,
    rng: &mut R,
    partitions: &SimplePartitions,
    clock: &Arc<Mutex<Timestamp>>,
    rows: usize,
) -> InsertIntoExpr {
    let ts_value_generator = generate_unique_timestamp_for_mysql_with_clock(clock.clone());
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_clone = counter.clone();
    let partition_len = partitions.bounds.len() + 1;
    let moved_partitions = partitions.clone();
    let insert_generator = InsertExprGeneratorBuilder::default()
        .table_ctx(table_ctx.clone())
        .omit_column_list(false)
        .rows(rows.max(partition_len))
        .required_columns(vec![partitions.column_name.clone()])
        .value_overrides(Some(Box::new(move |column, rng| {
            if column.name.value == moved_partitions.column_name.value {
                let bound_idx = counter_clone.fetch_add(1, Ordering::Relaxed) % partition_len;
                return Some(RowValue::Value(generate_partition_value(
                    rng,
                    &column.column_type,
                    &moved_partitions.bounds,
                    bound_idx,
                )));
            }
            None
        })))
        .ts_value_generator(ts_value_generator)
        .build()
        .unwrap();
    insert_generator.generate(rng).unwrap()
}

async fn execute_insert_with_retry(ctx: &FuzzContext, sql: &str) -> Result<()> {
    let mut delay = Duration::from_millis(100);
    let mut attempt = 0;
    let max_attempts = 10;
    loop {
        match sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&ctx.greptime)
            .await
        {
            Ok(_) => return Ok(()),
            Err(err) => {
                warn!("Execute insert with retry: {sql}, attempt: {attempt}, error: {err:?}");
                tokio::time::sleep(delay).await;
                delay = std::cmp::min(delay * 2, Duration::from_secs(1));
                attempt += 1;
                if attempt >= max_attempts {
                    return Err(err).context(error::ExecuteQuerySnafu { sql });
                }
            }
        }
    }
}

async fn create_table(ctx: &FuzzContext, expr: &CreateTableExpr) -> Result<TableContextRef> {
    let translator = CreateTableExprTranslator;
    let sql = translator.translate(expr)?;
    let result = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(&ctx.greptime)
        .await
        .context(error::ExecuteQuerySnafu { sql: &sql })?;
    info!("Create table: {sql}, result: {result:?}");
    Ok(Arc::new(TableContext::from(expr)))
}

async fn insert_initial_rows<R: Rng + 'static>(
    ctx: &FuzzContext,
    table_ctx: &TableContextRef,
    partition_def: &PartitionDef,
    rng: &mut R,
    rows: usize,
) -> Result<u64> {
    let partitions =
        SimplePartitions::from_exprs(partition_def.columns[0].clone(), &partition_def.exprs)?;
    let clock = Arc::new(Mutex::new(Timestamp::current_millis()));
    let insert_expr = build_insert_expr(table_ctx, rng, &partitions, &clock, rows);
    let inserted_rows = insert_expr.values_list.len() as u64;
    let translator = InsertIntoExprTranslator;
    let sql = translator.translate(&insert_expr)?;
    debug_assert!(
        !sql.contains("DEFAULT"),
        "generated insert must not carry a DEFAULT literal: {sql}"
    );
    execute_insert_with_retry(ctx, &sql).await?;
    info!("Insert initial rows: {sql}");
    Ok(inserted_rows)
}

/// Validates that the whole table still serves every inserted row.
///
/// `SELECT *` is the read the GC defect class breaks: every live region must open and every SST
/// it references must still exist for the scan to return the inserted rows.
async fn validate_rows(
    ctx: &FuzzContext,
    table_ctx: &TableContextRef,
    inserted_rows: u64,
) -> Result<()> {
    let timestamp_column_name = table_ctx.timestamp_column().unwrap().name.clone();
    let count_sql = format!(
        "SELECT COUNT(1) AS count, COUNT(DISTINCT {timestamp_column_name}) AS distinct_count FROM {}",
        table_ctx.name
    );
    let counts = count_rows_and_distinct(&ctx.greptime, &count_sql).await?;
    info!("Validate row counts: sql={count_sql}, expected={inserted_rows}, counts={counts:?}");
    ensure!(
        counts.count as u64 == inserted_rows && counts.distinct_count as u64 == inserted_rows,
        error::AssertSnafu {
            reason: format!(
                "row count mismatch after GC, expected={inserted_rows}, actual={}, \
                 distinct={}",
                counts.count, counts.distinct_count
            ),
        }
    );

    let scan_sql = format!("SELECT * FROM {}", table_ctx.name);
    let rows = fetch_values(&ctx.greptime, &scan_sql).await?;
    info!(
        "Validate full scan: sql={scan_sql}, expected={inserted_rows}, fetched={}",
        rows.len()
    );
    ensure!(
        rows.len() as u64 == inserted_rows,
        error::AssertSnafu {
            reason: format!(
                "full scan returned {} rows, expected {inserted_rows}",
                rows.len()
            ),
        }
    );

    Ok(())
}

fn next_repartition<R: Rng + 'static>(
    table_ctx: &TableContextRef,
    rng: &mut R,
) -> Result<RepartitionExpr> {
    let Some(partition) = table_ctx.partition.as_ref() else {
        return Ok(alter_table_partitions_expr_from_table_ctx(
            table_ctx, rng, false,
        ));
    };
    // A merge needs more than two partitions so that both participants and at least two
    // survivors exist; split is always available.
    if partition.exprs.len() <= 2 || rng.random_bool(0.5) {
        let expr = SplitPartitionExprGeneratorBuilder::default()
            .table_ctx(table_ctx.clone())
            .wait(false)
            .build()
            .unwrap()
            .generate(rng)?;
        Ok(RepartitionExpr::Split(expr))
    } else {
        let expr = MergePartitionExprGeneratorBuilder::default()
            .table_ctx(table_ctx.clone())
            .wait(false)
            .build()
            .unwrap()
            .generate(rng)?;
        Ok(RepartitionExpr::Merge(expr))
    }
}

fn alter_table_partitions_expr_from_table_ctx<R: Rng + 'static>(
    table_ctx: &TableContextRef,
    rng: &mut R,
    wait: bool,
) -> RepartitionExpr {
    let column = table_ctx.columns[0].clone();
    let partition = generate_partition_def(rng.random_range(2..8), column.column_type, column.name);
    RepartitionExpr::AlterPartitions(AlterTablePartitionsExpr {
        table_name: table_ctx.name.clone(),
        partition,
        wait,
    })
}

async fn submit_repartition_procedure(ctx: &FuzzContext, expr: &RepartitionExpr) -> Result<String> {
    let translator = RepartitionExprTranslator;
    let sql = translator.translate(expr)?;
    let (procedure_id,) = sqlx::query_as::<_, (String,)>(sqlx::AssertSqlSafe(sql.as_str()))
        .fetch_one(&ctx.greptime)
        .await
        .context(error::ExecuteQuerySnafu { sql: &sql })?;
    info!("Submit repartition procedure: {sql}, procedure_id: {procedure_id}");
    Ok(procedure_id)
}

async fn fetch_procedure_state(
    ctx: &FuzzContext,
    procedure_id: &str,
) -> Result<Option<ProcedureTerminalState>> {
    let output = fetch_procedure_state_json(&ctx.greptime, procedure_id).await;

    Ok(if output.contains("Done") {
        Some(ProcedureTerminalState::Done)
    } else if output.contains("Failed") {
        Some(ProcedureTerminalState::Failed)
    } else {
        None
    })
}

async fn poll_procedure_terminal_state(
    ctx: &FuzzContext,
    procedure_id: &str,
    timeout: Duration,
) -> Option<ProcedureTerminalState> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match fetch_procedure_state(ctx, procedure_id).await {
            Ok(Some(state)) => {
                info!("Procedure terminal state: {state:?}, procedure_id: {procedure_id}");
                return Some(state);
            }
            Ok(None) => {}
            Err(err) => warn!("Failed to fetch procedure state: {err:?}"),
        }

        if tokio::time::Instant::now() >= deadline {
            warn!("Procedure {procedure_id} did not reach a terminal state within {timeout:?}");
            return None;
        }

        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn wait_for_procedure_terminal_state(
    ctx: &FuzzContext,
    procedure_id: &str,
    timeout: Duration,
) -> Result<ProcedureTerminalState> {
    match poll_procedure_terminal_state(ctx, procedure_id, timeout).await {
        Some(state) => Ok(state),
        None => error::AssertSnafu {
            reason: format!("procedure {procedure_id} did not reach a terminal state"),
        }
        .fail(),
    }
}

enum GcScope<'a> {
    Table(&'a Ident),
    Regions(&'a [u64]),
}

impl GcScope<'_> {
    fn sql(&self) -> String {
        match self {
            // `gc_table` parses its argument as a table name, so it must receive the identifier as
            // SQL renders it: the raw `value` drops the quoting that keeps a mixed case name from
            // being folded to lowercase.
            Self::Table(name) => format!("admin gc_table('{name}')"),
            Self::Regions(region_ids) => {
                let region_ids = region_ids
                    .iter()
                    .map(u64::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("admin gc_regions({region_ids})")
            }
        }
    }
}

fn processed_regions(row: &MySqlRow) -> Result<u64> {
    if let Ok(processed) = row.try_get::<u64, usize>(0) {
        return Ok(processed);
    }
    if let Ok(processed) = row.try_get::<i64, usize>(0) {
        return Ok(processed as u64);
    }

    error::UnexpectedSnafu {
        violated: "gc admin function must return a region count".to_string(),
    }
    .fail()
}

async fn run_gc(ctx: &FuzzContext, scope: &GcScope<'_>) -> Result<u64> {
    let sql = scope.sql();
    let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .fetch_optional(&ctx.greptime)
        .await
        .context(error::ExecuteQuerySnafu { sql: &sql })?;
    let processed = match row {
        Some(row) => processed_regions(&row)?,
        None => 0,
    };
    info!("Forced GC pass: sql={sql}, processed_regions={processed}");
    Ok(processed)
}

/// Runs one GC pass, retrying it while the cluster is still recovering, and reports its outcome.
///
/// A pass is not required to succeed: while the injected fault heals, a datanode still holds its
/// regions as followers and refuses to GC them. The data assertions, not this call, are the oracle
/// for whether GC deleted an object a live region still references.
async fn gc_pass(ctx: &FuzzContext, scope: &GcScope<'_>) -> Option<u64> {
    match retry_with_backoff(
        || run_gc(ctx, scope),
        GC_MAX_ATTEMPTS,
        GC_INITIAL_BACKOFF,
        GC_MAX_BACKOFF,
    )
    .await
    {
        Ok(processed) => Some(processed),
        Err(err) => {
            warn!(
                "GC pass gave up after {GC_MAX_ATTEMPTS} attempts: sql={}, error={err:?}",
                scope.sql()
            );
            None
        }
    }
}

async fn region_ids(ctx: &FuzzContext, table_name: &Ident) -> Result<Vec<u64>> {
    let mut region_ids = fetch_partitions(&ctx.greptime, table_name.clone())
        .await?
        .into_iter()
        .map(|partition| partition.region_id)
        .collect::<Vec<_>>();
    region_ids.sort_unstable();
    region_ids.dedup();
    Ok(region_ids)
}

/// Forces a GC pass over the regions the last repartition retired, then over every live region.
async fn gc_settled_regions(
    ctx: &FuzzContext,
    table_name: &Ident,
    known_region_ids: &mut Vec<u64>,
    gc_passes: usize,
) -> Result<()> {
    let current = region_ids(ctx, table_name).await?;
    ensure!(
        !current.is_empty(),
        error::AssertSnafu {
            reason: format!("table {table_name} has no live region after repartition"),
        }
    );

    let retired = known_region_ids
        .iter()
        .copied()
        .filter(|region_id| !current.contains(region_id))
        .collect::<Vec<_>>();
    if !retired.is_empty() {
        info!("Forced GC over retired regions: {retired:?}");
        gc_pass(ctx, &GcScope::Regions(&retired)).await;
    }

    let live_scope = GcScope::Table(table_name);
    for _ in 0..gc_passes {
        if let Some(processed) = gc_pass(ctx, &live_scope).await
            && processed < current.len() as u64
        {
            warn!(
                "GC processed {processed} of {} live regions of table {table_name}",
                current.len()
            );
        }
    }

    *known_region_ids = current;

    Ok(())
}

async fn wait_for_datanode_offline(greptime: Pool<MySql>, datanode_id: u64, timeout: Duration) {
    wait_condition_fn(
        timeout,
        || {
            let greptime = greptime.clone();
            Box::pin(async move {
                fetch_nodes(&greptime)
                    .await
                    .unwrap_or_default()
                    .into_iter()
                    .find(|node| {
                        node.peer_type == PEER_TYPE_DATANODE && node.peer_id as u64 == datanode_id
                    })
                    .and_then(|node| node.active_time)
            })
        },
        |active_time| {
            active_time.is_some_and(|active_time| {
                humantime::parse_duration(&active_time).unwrap() >= Duration::from_secs(3)
            })
        },
        Duration::from_secs(2),
    )
    .await
}

async fn wait_for_fault_effect(ctx: &FuzzContext, fault: FaultKind, datanode_id: u64) {
    match fault {
        FaultKind::NetworkPartition => {
            wait_for_all_datanode_offline(ctx.greptime.clone(), FAULT_EFFECT_TIMEOUT).await
        }
        FaultKind::PodFailure => {
            wait_for_datanode_offline(ctx.greptime.clone(), datanode_id, FAULT_EFFECT_TIMEOUT).await
        }
    }
}

fn spawn_fault(
    ctx: &FuzzContext,
    fault: FaultKind,
    datanode_id: u64,
    hold_secs: u64,
) -> tokio::task::JoinHandle<()> {
    let kube = ctx.kube.clone();
    let namespace = ctx.namespace.clone();
    let cluster_name = ctx.cluster_name.clone();
    tokio::spawn(async move {
        let chaos_name = match fault {
            FaultKind::NetworkPartition => inject_datanode_metasrv_network_partition(
                kube.clone(),
                &namespace,
                &cluster_name,
                CHAOS_DURATION_SECS,
            )
            .await
            .unwrap(),
            FaultKind::PodFailure => inject_datanode_pod_failure(
                kube.clone(),
                &namespace,
                &cluster_name,
                datanode_id,
                CHAOS_DURATION_SECS,
            )
            .await
            .unwrap(),
        };
        info!("Injected {fault:?} chaos: {chaos_name}, holding {hold_secs}s");

        tokio::time::sleep(Duration::from_secs(hold_secs)).await;

        match fault {
            FaultKind::NetworkPartition => {
                recover_network_chaos(kube.clone(), &namespace, &chaos_name)
                    .await
                    .unwrap()
            }
            FaultKind::PodFailure => recover_pod_failure(kube.clone(), &namespace, &chaos_name)
                .await
                .unwrap(),
        }
        info!("Recovered {fault:?} chaos: {chaos_name}");
    })
}

async fn assert_partition_metadata(ctx: &FuzzContext, table_ctx: &TableContextRef) -> Result<()> {
    let partition_entries = validator::partition::fetch_partitions_info_schema(
        &ctx.greptime,
        "public".into(),
        &table_ctx.name,
    )
    .await?;
    info!("Validate partition metadata: entries={partition_entries:?}");
    match table_ctx.partition.as_ref() {
        Some(partition) => validator::partition::assert_partitions(partition, &partition_entries),
        None => validator::partition::assert_unpartitioned(&partition_entries),
    }
}

async fn drop_table(ctx: &FuzzContext, table_name: &Ident) -> Result<()> {
    let sql = format!("DROP TABLE {table_name}");
    let result = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(&ctx.greptime)
        .await
        .context(error::ExecuteQuerySnafu { sql: &sql })?;
    info!("Drop table: {table_name}, result: {result:?}");
    Ok(())
}

async fn execute_gc_repartition_chaos(ctx: FuzzContext, input: FuzzInput) -> Result<()> {
    info!("input: {input:?}");
    let mut rng = ChaChaRng::seed_from_u64(input.seed);

    let create_expr = generate_create_expr(&input, &mut rng)?;
    let table_ctx = create_table(&ctx, &create_expr).await?;
    let insert_partition = create_expr.partition.clone().unwrap_or_else(|| {
        generate_partition_def(
            2,
            table_ctx.columns[0].column_type.clone(),
            table_ctx.columns[0].name.clone(),
        )
    });
    let inserted_rows =
        insert_initial_rows(&ctx, &table_ctx, &insert_partition, &mut rng, input.rows).await?;
    // Data has to reach the object store for a GC pass to have files to judge.
    flush_memtable(&ctx.greptime, &table_ctx.name).await?;
    validate_rows(&ctx, &table_ctx, inserted_rows).await?;

    let before_regions = fetch_partitions(&ctx.greptime, table_ctx.name.clone()).await?;
    ensure!(
        !before_regions.is_empty(),
        error::AssertSnafu {
            reason: format!("table {} has no region", table_ctx.name),
        }
    );
    let mut known_region_ids = before_regions
        .iter()
        .map(|partition| partition.region_id)
        .collect::<Vec<_>>();
    known_region_ids.sort_unstable();
    known_region_ids.dedup();
    let datanode_id = before_regions[rng.random_range(0..before_regions.len())].datanode_id;

    let fault_task = spawn_fault(&ctx, input.fault, datanode_id, input.chaos_hold_secs);
    if input.fault_timing == FaultTiming::BeforeSubmit {
        wait_for_fault_effect(&ctx, input.fault, datanode_id).await;
        info!(
            "Waiting for {} ms before submitting procedure",
            input.chaos_delay_ms
        );
        tokio::time::sleep(Duration::from_millis(input.chaos_delay_ms)).await;
    }

    let mut route_ctx = table_ctx.clone();
    let first_repartition = next_repartition(&route_ctx, &mut rng)?;
    let mut procedure_id = submit_repartition_procedure(&ctx, &first_repartition).await?;

    if input.fault_timing == FaultTiming::AfterSubmit {
        wait_for_fault_effect(&ctx, input.fault, datanode_id).await;
        info!(
            "Waiting for {} ms with the procedure in flight",
            input.chaos_delay_ms
        );
        tokio::time::sleep(Duration::from_millis(input.chaos_delay_ms)).await;
    }

    for _ in 0..input.gc_passes {
        gc_pass(&ctx, &GcScope::Regions(&known_region_ids)).await;
        gc_pass(&ctx, &GcScope::Table(&table_ctx.name)).await;
    }

    fault_task.await.map_err(|err| {
        error::UnexpectedSnafu {
            violated: format!("fault injection task failed: {err:?}"),
        }
        .build()
    })?;
    wait_for_all_datanode_online(ctx.greptime.clone(), DATANODE_ONLINE_TIMEOUT).await;

    let first_terminal =
        wait_for_procedure_terminal_state(&ctx, &procedure_id, PROCEDURE_TIMEOUT).await?;
    if first_terminal == ProcedureTerminalState::Done {
        route_ctx = Arc::new(
            Arc::unwrap_or_clone(route_ctx)
                .repartition(first_repartition)
                .unwrap(),
        );
    }
    gc_settled_regions(
        &ctx,
        &table_ctx.name,
        &mut known_region_ids,
        input.gc_passes,
    )
    .await?;

    for _ in 1..input.repartitions {
        let repartition_expr = next_repartition(&route_ctx, &mut rng)?;
        procedure_id = submit_repartition_procedure(&ctx, &repartition_expr).await?;
        let terminal =
            wait_for_procedure_terminal_state(&ctx, &procedure_id, PROCEDURE_TIMEOUT).await?;
        if terminal == ProcedureTerminalState::Done {
            route_ctx = Arc::new(
                Arc::unwrap_or_clone(route_ctx)
                    .repartition(repartition_expr)
                    .unwrap(),
            );
        }
        gc_settled_regions(
            &ctx,
            &table_ctx.name,
            &mut known_region_ids,
            input.gc_passes,
        )
        .await?;
    }

    tokio::time::sleep(default_distributed_time_constants().region_lease).await;
    assert_partition_metadata(&ctx, &route_ctx).await?;
    retry_with_backoff(
        || validate_rows(&ctx, &table_ctx, inserted_rows),
        VALIDATION_MAX_ATTEMPTS,
        VALIDATION_INITIAL_BACKOFF,
        VALIDATION_MAX_BACKOFF,
    )
    .await?;

    drop_table(&ctx, &table_ctx.name).await?;
    ctx.close().await;
    Ok(())
}

fuzz_target!(|input: FuzzInput| {
    common_telemetry::init_default_ut_logging();
    common_runtime::block_on_global(async {
        let Connections { mysql } = init_greptime_connections_via_env().await;
        let ctx = FuzzContext {
            greptime: mysql.expect("mysql connection init must be succeed"),
            kube: kube::client::Client::try_default()
                .await
                .expect("init kube client"),
            namespace: env::var(GT_FUZZ_CLUSTER_NAMESPACE).unwrap_or("my-greptimedb".to_string()),
            cluster_name: env::var(GT_FUZZ_CLUSTER_NAME).unwrap_or("my-greptimedb".to_string()),
        };
        execute_gc_repartition_chaos(ctx, input)
            .await
            .unwrap_or_else(|err| panic!("fuzz test must be succeed: {err:?}"));
    })
});
