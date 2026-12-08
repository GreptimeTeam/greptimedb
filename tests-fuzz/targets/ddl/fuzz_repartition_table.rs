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

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arbitrary::{Arbitrary, Unstructured};
use common_telemetry::{info, warn};
use common_time::Timestamp;
use libfuzzer_sys::fuzz_target;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaChaRng;
use snafu::{ResultExt, ensure};
use sqlx::{Executor, MySql, Pool};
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
use tests_fuzz::utils::{
    Connections, compact_region_strict_window, compact_table_strict_window, get_fuzz_override,
    get_gt_fuzz_input_max_alter_actions, init_greptime_connections_via_env, parse_refused_regions,
};
use tests_fuzz::validator;
use tests_fuzz::validator::row::count_values;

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
        let max_actions = get_gt_fuzz_input_max_alter_actions();
        let actions = get_fuzz_override::<usize>("ACTIONS")
            .unwrap_or_else(|| rng.random_range(1..max_actions));
        Ok(FuzzInput {
            seed,
            actions,
            partitions,
        })
    }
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
        .with_clause(HashMap::from([(
            "append_mode".to_string(),
            "true".to_string(),
        )]))
        .ts_column_type_generator(Box::new(MySQLTsColumnTypeGenerator))
        .build()
        .unwrap();
    create_table_generator.generate(rng)
}

struct SharedState {
    table_ctx: TableContextRef,
    clock: Arc<Mutex<Timestamp>>,
    inserted_rows: u64,
    running: bool,
}

fn build_insert_expr<R: Rng + 'static>(
    table_ctx: &TableContextRef,
    rng: &mut R,
    partitions: &SimplePartitions,
    clock: &Arc<Mutex<Timestamp>>,
) -> InsertIntoExpr {
    let ts_value_generator = generate_unique_timestamp_for_mysql_with_clock(clock.clone());
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_clone = counter.clone();
    let partition_len = partitions.bounds.len() + 1;
    let row = rng.random_range(partition_len..partition_len * 2);

    let moved_partitions = partitions.clone();
    let insert_generator = InsertExprGeneratorBuilder::default()
        .table_ctx(table_ctx.clone())
        .omit_column_list(false)
        .rows(row)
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

fn alter_table_partitions_expr_from_table_ctx<R: Rng + 'static>(
    table_ctx: &TableContextRef,
    rng: &mut R,
    wait: bool,
) -> RepartitionExpr {
    let column = table_ctx.columns[0].clone();
    let partition = generate_partition_def(rng.random_range(2..8), column.column_type, column.name);
    alter_table_partitions_expr(table_ctx, partition, wait)
}

async fn execute_insert_with_retry(ctx: &FuzzContext, sql: &str) -> Result<()> {
    let mut delay = Duration::from_millis(100);
    let mut attempt = 0;
    let max_attempts = 10;
    loop {
        match ctx
            .greptime
            // unprepared query, see <https://github.com/GreptimeTeam/greptimedb/issues/3500>
            .execute(sqlx::AssertSqlSafe(sql))
            .await
        {
            Ok(_) => {
                return Ok(());
            }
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

/// The repartition guard refuses a merge while a participant holds a file another region created,
/// and the message names the offending region and file.
const MERGE_REFUSAL: &str = "Cannot remap regions that hold files they did not create";

fn is_merge_refusal(err: &sqlx::Error) -> bool {
    err.to_string().contains(MERGE_REFUSAL)
}

/// Rounds of settle-and-retry a refused repartition gets before it counts as a failure.
const MAX_SETTLE_ROUNDS: usize = 3;

/// Runs one repartition statement, settling the regions a merge refusal names and retrying the
/// same statement.
///
/// The compaction is what materialises the foreign files the guard refuses on. Recovery is gated on
/// `is_merge`: the guard only ever refuses a merge, so a split that reports the same error is a bug
/// and fails on the first attempt instead of being settled away. A merge that fails for any other
/// reason is a test failure too.
async fn execute_repartition(
    ctx: &FuzzContext,
    table_name: &Ident,
    sql: &str,
    is_merge: bool,
    refusals: &mut usize,
) -> Result<()> {
    for round in 1..=MAX_SETTLE_ROUNDS {
        match sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&ctx.greptime)
            .await
        {
            Ok(result) => {
                info!("result: {result:?}");
                return Ok(());
            }
            // Only a merge is supposed to be refused. A split that returns this error is
            // wrong on its own account and must fail here, not be settled away.
            Err(err) if is_merge && is_merge_refusal(&err) => {
                *refusals += 1;
                settle_refusal(ctx, table_name, &err, round, *refusals).await?;
            }
            Err(err) => return Err(err).context(error::ExecuteQuerySnafu { sql }),
        }
    }

    // The last round has settled the regions it could name, so a refusal here is the final answer.
    match sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(&ctx.greptime)
        .await
    {
        Ok(result) => {
            info!("result: {result:?}");
            Ok(())
        }
        Err(err) => {
            warn!(
                "Repartition still failing after {MAX_SETTLE_ROUNDS} settle rounds, table: \
                 {table_name}, error: {err:?}"
            );
            Err(err).context(error::ExecuteQuerySnafu { sql })
        }
    }
}

/// Settles one refusal: the regions its message names, or the whole table when the named list is
/// truncated or this is the last round.
async fn settle_refusal(
    ctx: &FuzzContext,
    table_name: &Ident,
    err: &sqlx::Error,
    round: usize,
    refusals: usize,
) -> Result<()> {
    let refused = parse_refused_regions(&err.to_string());
    let table_fallback = if refused.is_truncated() {
        Some("truncated")
    } else if refused.regions.is_empty() {
        // Nothing parsed: the message is not the shape we match on, so settle broadly rather
        // than spin through the remaining rounds without compacting anything.
        Some("unparsed")
    } else if round == MAX_SETTLE_ROUNDS {
        Some("final fallback")
    } else {
        None
    };

    if let Some(reason) = table_fallback {
        info!(
            "Merge refused, settling the whole table ({reason}), table: {table_name}, \
             round: {round}/{MAX_SETTLE_ROUNDS}, named regions: {:?}, elided: {} more, \
             refusals+retries: {refusals}",
            refused.regions, refused.more
        );
        compact_table_strict_window(&ctx.greptime, table_name).await?;
    } else {
        info!(
            "Merge refused, settling the named regions, table: {table_name}, \
             round: {round}/{MAX_SETTLE_ROUNDS}, regions: {:?}, refusals+retries: {refusals}",
            refused.regions
        );
        for region_id in &refused.regions {
            compact_region_strict_window(&ctx.greptime, *region_id).await?;
        }
    }

    Ok(())
}

async fn write_loop<R: Rng + 'static>(
    mut rng: R,
    ctx: FuzzContext,
    shared_state: Arc<Mutex<SharedState>>,
) -> Result<()> {
    info!("Start write loop");
    let clock = shared_state.lock().unwrap().clock.clone();
    loop {
        let (is_running, table_ctx) = {
            let state = shared_state.lock().unwrap();
            (state.running, state.table_ctx.clone())
        };

        if !is_running {
            break;
        }

        let partitions = SimplePartitions::from_table_ctx(&table_ctx).unwrap();
        let insert_expr = build_insert_expr(&table_ctx, &mut rng, &partitions, &clock);

        let new_inserted_rows = insert_expr.values_list.len() as u64;
        let translator = InsertIntoExprTranslator;
        let sql = translator.translate(&insert_expr)?;

        let now = Instant::now();
        execute_insert_with_retry(&ctx, &sql).await?;
        info!("Execute insert sql: {sql}, elapsed: {:?}", now.elapsed());
        {
            let mut state = shared_state.lock().unwrap();
            state.inserted_rows += new_inserted_rows;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    info!("Write loop ended");
    Ok(())
}

/// Fails on any (primary key, time index) row that occurs more than once.
///
/// The table is created in append mode so that the scan does not apply last-row dedup: under
/// dedup two copies of one row collapse before a `COUNT(1)` can see them.
async fn assert_no_duplicate_rows(ctx: &FuzzContext, table_ctx: &TableContextRef) -> Result<()> {
    let key_columns = table_ctx
        .columns
        .iter()
        .filter(|column| column.is_primary_key() || column.is_time_index())
        .map(|column| column.name.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT {key_columns}, COUNT(1) AS count FROM {} GROUP BY {key_columns} HAVING COUNT(1) > 1",
        table_ctx.name
    );
    let duplicates = validator::row::fetch_values(&ctx.greptime, &sql).await?;
    info!("Validate no duplicated rows: sql={sql}, duplicates={duplicates:?}");
    ensure!(
        duplicates.is_empty(),
        error::AssertSnafu {
            reason: format!(
                "found duplicated (primary key, time index) rows: sql={sql}, duplicates={duplicates:?}"
            )
        }
    );

    Ok(())
}

async fn execute_repartition_table(ctx: FuzzContext, input: FuzzInput) -> Result<()> {
    info!("input: {input:?}");
    let mut rng = ChaChaRng::seed_from_u64(input.seed);
    // Create table
    let expr = generate_create_expr(&input, &mut rng).unwrap();
    let translator = CreateTableExprTranslator;
    let sql = translator.translate(&expr)?;
    let result = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(&ctx.greptime)
        .await
        .context(error::ExecuteQuerySnafu { sql: &sql })?;
    info!("Create table: {sql}, result: {result:?}");

    // Repartition table
    let mut table_ctx = Arc::new(TableContext::from(&expr));
    let shared_state = Arc::new(Mutex::new(SharedState {
        table_ctx: table_ctx.clone(),
        clock: Arc::new(Mutex::new(Timestamp::current_millis())),
        running: true,
        inserted_rows: 0,
    }));

    let mut action_start = 0;
    if table_ctx.partition.is_none() {
        let expr = alter_table_partitions_expr_from_table_ctx(&table_ctx, &mut rng, true);
        let translator = RepartitionExprTranslator;
        let sql = translator.translate(&expr)?;
        info!("Initial partition sql: {sql}");
        let result = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .execute(&ctx.greptime)
            .await
            .context(error::ExecuteQuerySnafu { sql: &sql })?;
        info!("Initial partition result: {result:?}");
        table_ctx = Arc::new(Arc::unwrap_or_clone(table_ctx).repartition(expr).unwrap());
        shared_state.lock().unwrap().table_ctx = table_ctx.clone();

        let partition_entries = validator::partition::fetch_partitions_info_schema(
            &ctx.greptime,
            "public".into(),
            &table_ctx.name,
        )
        .await?;
        validator::partition::assert_partitions(
            table_ctx.partition.as_ref().unwrap(),
            &partition_entries,
        )?;
        action_start = 1;
    }

    let writer_rng = ChaChaRng::seed_from_u64(input.seed);
    let writer_task = tokio::spawn(write_loop(writer_rng, ctx.clone(), shared_state.clone()));
    let mut refused_merges = 0usize;
    for i in action_start..input.actions {
        let partition_num = table_ctx.partition.as_ref().unwrap().exprs.len();
        info!(
            "partition_num: {partition_num}, action: {}/{}",
            i + 1,
            input.actions,
        );

        let expr = repartition_operation(&table_ctx, &mut rng)?;
        let translator = RepartitionExprTranslator;
        let sql = translator.translate(&expr)?;
        info!("Repartition sql: {sql}");
        execute_repartition(
            &ctx,
            &table_ctx.name,
            &sql,
            matches!(expr, RepartitionExpr::Merge(_)),
            &mut refused_merges,
        )
        .await?;
        table_ctx = Arc::new(Arc::unwrap_or_clone(table_ctx).repartition(expr).unwrap());
        // Updates the table partition in the shared state.
        shared_state.lock().unwrap().table_ctx = table_ctx.clone();

        // Validates partition expression
        let partition_entries = validator::partition::fetch_partitions_info_schema(
            &ctx.greptime,
            "public".into(),
            &table_ctx.name,
        )
        .await?;
        info!(
            "partition_entries:\n{}",
            partition_entries
                .iter()
                .map(|entry| {
                    format!(
                        r#"  - table_catalog: {}
    table_schema: {}
    table_name: {}
    partition_name: {}
    partition_expression: {}
    partition_description: {}
    greptime_partition_id: {}
    partition_ordinal_position: {}"#,
                        entry.table_catalog,
                        entry.table_schema,
                        entry.table_name,
                        entry.partition_name,
                        entry.partition_expression,
                        entry.partition_description,
                        entry.greptime_partition_id,
                        entry.partition_ordinal_position,
                    )
                })
                .collect::<Vec<_>>()
                .join("\n")
        );

        validator::partition::assert_partitions(
            table_ctx.partition.as_ref().unwrap(),
            &partition_entries,
        )?;
    }
    info!(
        "Repartition actions finished, table: {}, actions: {}, refusals+retries: {refused_merges}",
        table_ctx.name, input.actions
    );
    shared_state.lock().unwrap().running = false;
    writer_task.await.unwrap().unwrap();
    let count_sql = format!("SELECT COUNT(1) AS count FROM {}", table_ctx.name);
    // Runs before the count assertions: a duplicate is the interesting failure, and its
    // diagnostic names the offending key, while a count mismatch would panic first and hide it.
    assert_no_duplicate_rows(&ctx, &table_ctx).await?;
    let count = count_values(&ctx.greptime, &count_sql).await?;
    assert_eq!(
        count.count as usize,
        shared_state.lock().unwrap().inserted_rows as usize
    );
    let timestamp_column_name = table_ctx.timestamp_column().unwrap().name.clone();
    // Since each timestamp value is unique, the count of distinct timestamps should match the total row count.
    let distinct_count_sql = format!(
        "SELECT COUNT(DISTINCT {}) AS count FROM {}",
        timestamp_column_name, table_ctx.name
    );
    let distinct_count = count_values(&ctx.greptime, &distinct_count_sql).await?;
    assert_eq!(
        distinct_count.count as usize,
        shared_state.lock().unwrap().inserted_rows as usize
    );

    // Cleans up
    let table_name = table_ctx.name.clone();
    let sql = format!("DROP TABLE {}", table_name);
    let result = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(&ctx.greptime)
        .await
        .context(error::ExecuteQuerySnafu { sql })?;
    info!("Drop table: {}, result: {result:?}", table_name);
    ctx.close().await;

    Ok(())
}

/// A merge rewrites every involved region under the guard, and the strict-window compaction that
/// settles a refused merge was measured at ~1044s for a single region. At the old ratio a seed did
/// not finish inside libFuzzer's 1200s per-unit timeout even though every assertion it reached
/// passed. Merge is therefore kept only as an occasional probe: one merge in roughly fifty
/// operations still exercises the refusal, the settle and the retry, while a run is dominated by
/// splits, which only add regions and never need that settle. Restore the ratio once the guard is
/// removed (#10880) and a merge no longer forces a full rewrite.
const MERGE_PROBABILITY: f64 = 0.02;

fn repartition_operation<R: Rng + 'static>(
    table_ctx: &TableContextRef,
    rng: &mut R,
) -> Result<RepartitionExpr> {
    let split = !rng.random_bool(MERGE_PROBABILITY);
    // If partition expression count is less than 2, we split it intorst.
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

fuzz_target!(|input: FuzzInput| {
    common_telemetry::init_default_ut_logging();
    common_runtime::block_on_global(async {
        let Connections { mysql } = init_greptime_connections_via_env().await;
        let ctx = FuzzContext {
            greptime: mysql.expect("mysql connection init must be succeed"),
        };
        execute_repartition_table(ctx, input)
            .await
            .unwrap_or_else(|err| panic!("fuzz test must be succeed: {err:?}"));
    })
});
