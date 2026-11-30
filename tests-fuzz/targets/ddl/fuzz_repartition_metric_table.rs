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

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arbitrary::{Arbitrary, Unstructured};
use common_telemetry::{info, warn};
use common_time::Timestamp;
use common_time::util::current_time_millis;
use libfuzzer_sys::fuzz_target;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaChaRng;
use snafu::{ResultExt, ensure};
use sqlx::{MySql, Pool};
use tests_fuzz::context::{TableContext, TableContextRef};
use tests_fuzz::error::{self, Result};
use tests_fuzz::fake::{
    ConstGenerator, MappedGenerator, WordGenerator, merge_two_word_map_fn, random_capitalize_map,
    uppercase_and_keyword_backtick_map,
};
use tests_fuzz::generator::Generator;
use tests_fuzz::generator::create_expr::{
    CreateLogicalTableExprGeneratorBuilder, CreatePhysicalTableExprGeneratorBuilder,
    generate_metric_partition_def,
};
use tests_fuzz::generator::insert_expr::InsertExprGeneratorBuilder;
use tests_fuzz::generator::repartition_expr::{
    MergePartitionExprGeneratorBuilder, SplitPartitionExprGeneratorBuilder,
};
use tests_fuzz::ir::{
    AlterTablePartitionsExpr, CreateTableExpr, Ident, InsertIntoExpr, PartitionDef,
    RepartitionExpr, generate_random_value, generate_unique_timestamp_for_mysql_with_clock,
};
use tests_fuzz::translator::DslTranslator;
use tests_fuzz::translator::csv::InsertExprToCsvRecordsTranslator;
use tests_fuzz::translator::mysql::create_expr::CreateTableExprTranslator;
use tests_fuzz::translator::mysql::insert_expr::InsertIntoExprTranslator;
use tests_fuzz::translator::mysql::repartition_expr::RepartitionExprTranslator;
use tests_fuzz::utils::csv_dump_writer::{CsvDumpMetadata, CsvDumpSession};
use tests_fuzz::utils::retry::retry_with_backoff;
use tests_fuzz::utils::sql_dump_writer::SqlDumpSession;
use tests_fuzz::utils::{
    Connections, get_fuzz_override, get_gt_fuzz_input_max_alter_actions,
    get_gt_fuzz_input_max_tables, init_greptime_connections_via_env,
};
use tests_fuzz::validator::row::count_values;
use tokio::sync::{mpsc, oneshot};

const BARRIER_ACK_TIMEOUT_SECS: u64 = 10;
const VALIDATE_QUERY_MAX_ATTEMPTS: usize = 6;
const VALIDATE_QUERY_INIT_BACKOFF: Duration = Duration::from_millis(50);
const VALIDATE_QUERY_MAX_BACKOFF: Duration = Duration::from_millis(800);

#[derive(Clone)]
struct FuzzContext {
    greptime: Pool<MySql>,
}

impl FuzzContext {
    async fn close(self) {
        self.greptime.close().await;
    }
}

#[derive(Clone, Debug)]
struct FuzzInput {
    seed: u64,
    actions: usize,
    partitions: usize,
    tables: usize,
}

fn generate_create_physical_table_expr<R: Rng + 'static>(
    partitions: usize,
    rng: &mut R,
) -> Result<CreateTableExpr> {
    CreatePhysicalTableExprGeneratorBuilder::default()
        .name_generator(Box::new(ConstGenerator::new(Ident::new(
            "fuzz_repartition_metric_physical",
        ))))
        .if_not_exists(rng.random_bool(0.5))
        .partition(partitions)
        .partition_column(partitions <= 1)
        .build()
        .unwrap()
        .generate(rng)
}

fn generate_create_logical_table_expr<R: Rng + 'static>(
    physical_table_ctx: TableContextRef,
    include_partition_column: bool,
    rng: &mut R,
) -> Result<CreateTableExpr> {
    CreateLogicalTableExprGeneratorBuilder::default()
        .name_generator(Box::new(MappedGenerator::new(
            WordGenerator,
            merge_two_word_map_fn(random_capitalize_map, uppercase_and_keyword_backtick_map),
        )))
        .physical_table_ctx(physical_table_ctx)
        .labels(rng.random_range(1..=5))
        .if_not_exists(rng.random_bool(0.5))
        .include_partition_column(include_partition_column)
        .build()
        .unwrap()
        .generate(rng)
}

fn generate_insert_expr<R: Rng + 'static>(
    rows: usize,
    rng: &mut R,
    table_ctx: TableContextRef,
    clock: Arc<Mutex<Timestamp>>,
) -> Result<InsertIntoExpr> {
    let ts_value_generator = generate_unique_timestamp_for_mysql_with_clock(clock);
    InsertExprGeneratorBuilder::default()
        .omit_column_list(false)
        .table_ctx(table_ctx)
        .rows(rows)
        .value_generator(Box::new(generate_random_value))
        .ts_value_generator(ts_value_generator)
        .build()
        .unwrap()
        .generate(rng)
}

async fn create_metric_tables<R: Rng + 'static>(
    ctx: &FuzzContext,
    rng: &mut R,
    partitions: usize,
    table_count: usize,
) -> Result<(
    TableContextRef,
    BTreeMap<Ident, TableContextRef>,
    HashMap<String, String>,
    String,
)> {
    let create_physical_expr = generate_create_physical_table_expr(partitions, rng)?;
    let translator = CreateTableExprTranslator;
    let create_physical_sql = translator.translate(&create_physical_expr)?;
    let result = sqlx::query(sqlx::AssertSqlSafe(create_physical_sql.as_str()))
        .execute(&ctx.greptime)
        .await
        .context(error::ExecuteQuerySnafu {
            sql: &create_physical_sql,
        })?;
    info!("Create physical table: {create_physical_sql}, result: {result:?}");
    let physical_table_ctx = Arc::new(TableContext::from(&create_physical_expr));

    let mut logical_tables = BTreeMap::new();
    let mut create_logical_sqls = HashMap::new();
    let max_attempts = table_count * 3;
    for _ in 0..max_attempts {
        if logical_tables.len() >= table_count {
            break;
        }

        let include_partition_column = rng.random_bool(0.5);
        let create_logical_expr = generate_create_logical_table_expr(
            physical_table_ctx.clone(),
            include_partition_column,
            rng,
        )?;
        if logical_tables.contains_key(&create_logical_expr.table_name) {
            continue;
        }

        let create_logical_sql = translator.translate(&create_logical_expr)?;
        let result = sqlx::query(sqlx::AssertSqlSafe(create_logical_sql.as_str()))
            .execute(&ctx.greptime)
            .await
            .context(error::ExecuteQuerySnafu {
                sql: &create_logical_sql,
            })?;
        info!("Create logical table: {create_logical_sql}, result: {result:?}");
        let logical_ctx = Arc::new(TableContext::from(&create_logical_expr));
        create_logical_sqls.insert(logical_ctx.name.to_string(), create_logical_sql);
        logical_tables.insert(logical_ctx.name.clone(), logical_ctx);
    }

    ensure!(
        !logical_tables.is_empty(),
        error::AssertSnafu {
            reason: "No logical table created".to_string()
        }
    );

    Ok((
        physical_table_ctx,
        logical_tables,
        create_logical_sqls,
        create_physical_sql,
    ))
}

async fn execute_insert_with_retry(ctx: &FuzzContext, sql: &str) -> Result<()> {
    let mut delay = Duration::from_millis(100);
    let mut attempt = 0;
    let max_attempts = 10;
    loop {
        match sqlx::query(sqlx::AssertSqlSafe(sql))
            .persistent(false)
            .execute(&ctx.greptime)
            .await
        {
            Ok(_) => return Ok(()),
            Err(err) => {
                tokio::time::sleep(delay).await;
                delay = std::cmp::min(delay * 2, Duration::from_secs(1));
                attempt += 1;
                warn!("Execute insert with retry: {sql}, attempt: {attempt}, error: {err:?}");
                if attempt >= max_attempts {
                    return Err(err).context(error::ExecuteQuerySnafu { sql });
                }
            }
        }
    }
}

struct SharedState {
    clock: Arc<Mutex<Timestamp>>,
    inserted_rows: HashMap<String, u64>,
    csv_dump_session: Option<CsvDumpSession>,
    sql_dump_session: Option<SqlDumpSession>,
    running: bool,
}

enum WriterControl {
    Barrier {
        epoch: usize,
        ack: oneshot::Sender<()>,
    },
    Resume {
        epoch: usize,
    },
    Stop,
}

fn handle_writer_control(control: WriterControl, paused: &mut bool) -> bool {
    match control {
        WriterControl::Barrier { epoch, ack } => {
            info!("Writer received barrier control, epoch: {epoch}");
            *paused = true;
            let _ = ack.send(());
            false
        }
        WriterControl::Resume { epoch } => {
            info!("Writer received resume control, epoch: {epoch}");
            *paused = false;
            false
        }
        WriterControl::Stop => {
            info!("Writer received stop control");
            true
        }
    }
}

async fn write_loop<R: Rng + 'static>(
    mut rng: R,
    ctx: FuzzContext,
    logical_tables: BTreeMap<Ident, TableContextRef>,
    shared_state: Arc<Mutex<SharedState>>,
    mut control_rx: mpsc::UnboundedReceiver<WriterControl>,
) -> Result<()> {
    info!("Start write loop");
    let mut paused = false;
    loop {
        while let Ok(control) = control_rx.try_recv() {
            if handle_writer_control(control, &mut paused) {
                return Ok(());
            }
        }

        if paused {
            match control_rx.recv().await {
                Some(control) => {
                    if handle_writer_control(control, &mut paused) {
                        return Ok(());
                    }
                }
                None => return Ok(()),
            }
            continue;
        }

        let (running, clock) = {
            let state = shared_state.lock().unwrap();
            (state.running, state.clock.clone())
        };
        if !running {
            break;
        }

        for table_ctx in logical_tables.values() {
            let rows = rng.random_range(1..=3);
            let insert_expr =
                generate_insert_expr(rows, &mut rng, table_ctx.clone(), clock.clone())?;
            let translator = InsertIntoExprTranslator;
            let sql = translator.translate(&insert_expr)?;
            let inserted = insert_expr.values_list.len() as u64;
            let csv_records = InsertExprToCsvRecordsTranslator.translate(&insert_expr)?;
            let table_name = table_ctx.name.to_string();
            let full_headers = table_ctx
                .columns
                .iter()
                .map(|column| column.name.value.clone())
                .collect::<Vec<_>>();

            let started_at_ms = current_time_millis();
            let now = Instant::now();
            execute_insert_with_retry(&ctx, &sql).await?;
            let elapsed = now.elapsed();
            info!("Execute insert sql: {sql}, elapsed: {elapsed:?}");

            let mut state = shared_state.lock().unwrap();
            if let Some(csv_dump_session) = state.csv_dump_session.as_mut() {
                csv_dump_session.append(csv_records, full_headers)?;
            }
            if let Some(sql_dump_session) = state.sql_dump_session.as_mut() {
                let comment = format!(
                    "kind=insert table={} started_at_ms={} elapsed_ms={}",
                    table_name,
                    started_at_ms,
                    elapsed.as_millis()
                );
                sql_dump_session.append_sql(&table_name, &sql, Some(&comment))?;
            }
            *state.inserted_rows.entry(table_name).or_insert(0) += inserted;
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    info!("Write loop ended");

    Ok(())
}

async fn validate_rows(
    ctx: &FuzzContext,
    logical_tables: &BTreeMap<Ident, TableContextRef>,
    inserted_rows: &HashMap<String, u64>,
) -> Result<()> {
    for table_ctx in logical_tables.values() {
        let expected = *inserted_rows.get(&table_ctx.name.to_string()).unwrap_or(&0) as usize;
        let count_sql = format!("SELECT COUNT(1) AS count FROM {}", table_ctx.name);
        let count = retry_with_backoff(
            || count_values(&ctx.greptime, &count_sql),
            VALIDATE_QUERY_MAX_ATTEMPTS,
            VALIDATE_QUERY_INIT_BACKOFF,
            VALIDATE_QUERY_MAX_BACKOFF,
        )
        .await?;
        let distinct_count_sql = format!(
            "SELECT COUNT(DISTINCT {}) AS count FROM {}",
            table_ctx.timestamp_column().unwrap().name,
            table_ctx.name
        );
        let distinct_count = retry_with_backoff(
            || count_values(&ctx.greptime, &distinct_count_sql),
            VALIDATE_QUERY_MAX_ATTEMPTS,
            VALIDATE_QUERY_INIT_BACKOFF,
            VALIDATE_QUERY_MAX_BACKOFF,
        )
        .await?;
        info!(
            "Validate rows for table: {}, expected: {}, count: {}, distinct_count: {}",
            table_ctx.name, expected, count.count as usize, distinct_count.count as usize
        );
        assert_eq!(count.count as usize, expected);

        assert_eq!(distinct_count.count as usize, expected);
    }
    Ok(())
}

fn flush_dump_sessions_and_snapshot(
    shared_state: &Arc<Mutex<SharedState>>,
) -> Result<HashMap<String, u64>> {
    let mut state = shared_state.lock().unwrap();
    if let Some(csv_dump_session) = state.csv_dump_session.as_mut() {
        csv_dump_session.flush_all()?;
    }
    if let Some(sql_dump_session) = state.sql_dump_session.as_mut() {
        sql_dump_session.flush_all()?;
    }
    Ok(state.inserted_rows.clone())
}

async fn cleanup_tables(
    ctx: &FuzzContext,
    physical_table_ctx: &TableContextRef,
    logical_tables: &BTreeMap<Ident, TableContextRef>,
) -> Result<()> {
    for table_ctx in logical_tables.values() {
        let drop_logical_sql = format!("DROP TABLE {}", table_ctx.name);
        let result = sqlx::query(sqlx::AssertSqlSafe(drop_logical_sql.as_str()))
            .execute(&ctx.greptime)
            .await
            .context(error::ExecuteQuerySnafu {
                sql: &drop_logical_sql,
            })?;
        info!("Drop logical table: {drop_logical_sql}, result: {result:?}");
    }

    let drop_physical_sql = format!("DROP TABLE {}", physical_table_ctx.name);
    let result = sqlx::query(sqlx::AssertSqlSafe(drop_physical_sql.as_str()))
        .execute(&ctx.greptime)
        .await
        .context(error::ExecuteQuerySnafu {
            sql: &drop_physical_sql,
        })?;
    info!("Drop physical table: {drop_physical_sql}, result: {result:?}");
    Ok(())
}

fn repartition_operation<R: Rng + 'static>(
    table_ctx: &TableContextRef,
    rng: &mut R,
) -> Result<RepartitionExpr> {
    if table_ctx.partition.is_none() {
        let partition = generate_metric_partition_def(rng.random_range(2..8));
        return Ok(alter_table_partitions_expr(table_ctx, partition, true));
    }

    let split = rng.random_bool(0.5);
    if table_ctx.partition.as_ref().unwrap().exprs.len() <= 2 || split {
        let expr = SplitPartitionExprGeneratorBuilder::default()
            .table_ctx(table_ctx.clone())
            .build()
            .unwrap()
            .generate(rng)?;
        Ok(RepartitionExpr::Split(expr))
    } else {
        let expr = MergePartitionExprGeneratorBuilder::default()
            .table_ctx(table_ctx.clone())
            .build()
            .unwrap()
            .generate(rng)?;
        Ok(RepartitionExpr::Merge(expr))
    }
}

fn alter_table_partitions_expr(
    table_ctx: &TableContextRef,
    partition: PartitionDef,
    wait: bool,
) -> RepartitionExpr {
    RepartitionExpr::AlterPartitions(AlterTablePartitionsExpr {
        table_name: table_ctx.name.clone(),
        partition,
        wait,
    })
}

impl Arbitrary<'_> for FuzzInput {
    fn arbitrary(u: &mut Unstructured<'_>) -> arbitrary::Result<Self> {
        let seed = get_fuzz_override::<u64>("SEED").unwrap_or(u.int_in_range(u64::MIN..=u64::MAX)?);
        let mut rng = ChaChaRng::seed_from_u64(seed);
        let partitions = get_fuzz_override::<usize>("PARTITIONS").unwrap_or_else(|| {
            if rng.random_bool(0.5) {
                1
            } else {
                rng.random_range(2..8)
            }
        });
        let max_tables = get_gt_fuzz_input_max_tables();
        let tables = get_fuzz_override::<usize>("TABLES")
            .unwrap_or_else(|| rng.random_range(1..=std::cmp::max(1, max_tables)));
        let max_actions = std::cmp::min(128, get_gt_fuzz_input_max_alter_actions());
        let actions = get_fuzz_override::<usize>("ACTIONS")
            .unwrap_or_else(|| rng.random_range(1..max_actions));
        Ok(FuzzInput {
            seed,
            actions,
            partitions,
            tables,
        })
    }
}

async fn execute_repartition_metric_table(ctx: FuzzContext, input: FuzzInput) -> Result<()> {
    info!("input: {input:?}");
    let mut rng = ChaChaRng::seed_from_u64(input.seed);
    let clock = Arc::new(Mutex::new(Timestamp::current_millis()));

    let (mut physical_table_ctx, logical_tables, create_logical_sqls, create_physical_sql) =
        create_metric_tables(&ctx, &mut rng, input.partitions, input.tables).await?;

    let mut inserted_rows = HashMap::with_capacity(logical_tables.len());
    for table_ctx in logical_tables.values() {
        inserted_rows.insert(table_ctx.name.to_string(), 0);
    }
    let csv_dump_session = CsvDumpSession::new(CsvDumpMetadata::new(
        "fuzz_repartition_metric_table",
        input.seed,
        input.actions,
        input.partitions,
        input.tables,
    ))?;
    let sql_dump_session = SqlDumpSession::new(csv_dump_session.run_dir.clone())?;
    let logical_table_names = logical_tables
        .values()
        .map(|table_ctx| table_ctx.name.to_string())
        .collect::<Vec<_>>();

    let mut sql_dump_session = sql_dump_session;
    sql_dump_session.append_sql(
        &physical_table_ctx.name.to_string(),
        &create_physical_sql,
        Some("kind=create_physical_table"),
    )?;
    for table_name in &logical_table_names {
        if let Some(create_sql) = create_logical_sqls.get(table_name) {
            sql_dump_session.append_sql(
                table_name,
                create_sql,
                Some("kind=create_logical_table"),
            )?;
        }
    }

    let shared_state = Arc::new(Mutex::new(SharedState {
        clock,
        inserted_rows,
        csv_dump_session: Some(csv_dump_session),
        sql_dump_session: Some(sql_dump_session),
        running: true,
    }));
    let writer_rng = ChaChaRng::seed_from_u64(input.seed ^ 0xA5A5_A5A5_A5A5_A5A5);
    let (control_tx, control_rx) = mpsc::unbounded_channel::<WriterControl>();
    let writer_task = tokio::spawn(write_loop(
        writer_rng,
        ctx.clone(),
        logical_tables.clone(),
        shared_state.clone(),
        control_rx,
    ));
    tokio::time::sleep(Duration::from_millis(100)).await;

    for i in 0..input.actions {
        let partition_num = physical_table_ctx
            .partition
            .as_ref()
            .map(|partition| partition.exprs.len())
            .unwrap_or_default();
        info!(
            "partition_num: {partition_num}, action: {}/{}, table: {}, logical table num: {}",
            i + 1,
            input.actions,
            physical_table_ctx.name,
            logical_tables.len()
        );

        let repartition_expr = repartition_operation(&physical_table_ctx, &mut rng)?;
        let translator = RepartitionExprTranslator;
        let sql = translator.translate(&repartition_expr)?;
        // A merge requires every participating region to hold only the files it wrote itself, but
        // a split hands the parent's SSTs to its children unchanged, so merging them is refused
        // until each child has rewritten them. Strict-window compaction rewrites even a lone file;
        // a split needs no such preparation, so only merges compact first. Logical tables share
        // the physical table's regions, so compacting the physical table covers every participant.
        if matches!(repartition_expr, RepartitionExpr::Merge(_)) {
            let compact_sql = format!(
                "ADMIN COMPACT_TABLE('{}', 'strict_window', 'window=3600')",
                physical_table_ctx.name
            );
            info!("Compaction sql before merge: {compact_sql}");
            let result = sqlx::query(sqlx::AssertSqlSafe(compact_sql.as_str()))
                .execute(&ctx.greptime)
                .await
                .context(error::ExecuteQuerySnafu { sql: &compact_sql })?;
            info!("Compaction result: {result:?}");
        }
        info!("Repartition sql: {sql}");
        let started_at_ms = current_time_millis();
        let now = Instant::now();
        let result = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .execute(&ctx.greptime)
            .await
            .context(error::ExecuteQuerySnafu { sql: &sql })?;
        let elapsed = now.elapsed();
        info!("Repartition result: {result:?}, elapsed: {elapsed:?}");

        physical_table_ctx = Arc::new(
            Arc::unwrap_or_clone(physical_table_ctx)
                .repartition(repartition_expr)
                .unwrap(),
        );

        let partition_entries = tests_fuzz::validator::partition::fetch_partitions_info_schema(
            &ctx.greptime,
            "public".into(),
            &physical_table_ctx.name,
        )
        .await?;
        tests_fuzz::validator::partition::assert_partitions(
            physical_table_ctx.partition.as_ref().unwrap(),
            &partition_entries,
        )?;

        {
            let mut state = shared_state.lock().unwrap();
            if let Some(sql_dump_session) = state.sql_dump_session.as_mut() {
                let repartition_comment = format!(
                    "kind=repartition table={} action_idx={} started_at_ms={} elapsed_ms={}",
                    physical_table_ctx.name,
                    i + 1,
                    started_at_ms,
                    elapsed.as_millis()
                );
                sql_dump_session.append_sql(
                    &physical_table_ctx.name.to_string(),
                    &sql,
                    Some(&repartition_comment),
                )?;
                let event = format!(
                    "repartition action_idx={} started_at_ms={} elapsed_ms={} sql={}",
                    i + 1,
                    started_at_ms,
                    elapsed.as_millis(),
                    sql
                );
                sql_dump_session.broadcast_event(logical_table_names.iter(), &event, &sql)?;
            }
        }

        let (ack_tx, ack_rx) = oneshot::channel();
        control_tx
            .send(WriterControl::Barrier {
                epoch: i + 1,
                ack: ack_tx,
            })
            .expect("barrier control send must succeed");
        tokio::time::timeout(Duration::from_secs(BARRIER_ACK_TIMEOUT_SECS), ack_rx)
            .await
            .expect("barrier ack timeout")
            .expect("barrier ack dropped");

        let inserted_rows_snapshot = flush_dump_sessions_and_snapshot(&shared_state)?;
        info!("validate rows, epoch: {}", i + 1);
        validate_rows(&ctx, &logical_tables, &inserted_rows_snapshot).await?;

        control_tx
            .send(WriterControl::Resume { epoch: i + 1 })
            .expect("resume control send must succeed");
    }

    let _ = control_tx.send(WriterControl::Stop);
    shared_state.lock().unwrap().running = false;
    writer_task.await.unwrap().unwrap();
    let inserted_rows = flush_dump_sessions_and_snapshot(&shared_state)?;
    let (mut csv_dump_session, mut sql_dump_session) = {
        let mut state = shared_state.lock().unwrap();
        (state.csv_dump_session.take(), state.sql_dump_session.take())
    };

    let run_result = async {
        validate_rows(&ctx, &logical_tables, &inserted_rows).await?;
        cleanup_tables(&ctx, &physical_table_ctx, &logical_tables).await?;
        Ok(())
    }
    .await;

    if let Some(csv_dump_session) = csv_dump_session.take() {
        match &run_result {
            Ok(_) => {
                if let Err(err) = csv_dump_session.cleanup_on_success() {
                    warn!(
                        "Cleanup csv dump directory failed, path: {}, error: {:?}",
                        csv_dump_session.run_dir.display(),
                        err
                    );
                }
            }
            Err(_) => {
                warn!(
                    "Keep csv dump directory for failure analysis, path: {}",
                    csv_dump_session.run_dir.display()
                );
            }
        }
    }
    if let Some(sql_dump_session) = sql_dump_session.take()
        && run_result.is_err()
    {
        warn!(
            "Keep sql dump directory for failure analysis, path: {}",
            sql_dump_session.run_dir.display()
        );
    }

    ctx.close().await;
    run_result
}

fuzz_target!(|input: FuzzInput| {
    common_telemetry::init_default_ut_logging();
    common_runtime::block_on_global(async {
        let Connections { mysql } = init_greptime_connections_via_env().await;
        let ctx = FuzzContext {
            greptime: mysql.expect("mysql connection init must be succeed"),
        };
        execute_repartition_metric_table(ctx, input)
            .await
            .unwrap_or_else(|err| panic!("fuzz test must be succeed: {err:?}"));
    })
});
