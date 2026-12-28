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

use std::sync::atomic::{AtomicU64, Ordering};

use common_telemetry::info;
use common_time::Timestamp;
use common_time::util::current_time_millis;
use datatypes::data_type::ConcreteDataType;
use datatypes::value::Value;
use libfuzzer_sys::arbitrary::{Arbitrary, Unstructured};
use libfuzzer_sys::fuzz_target;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaChaRng;
use snafu::{ResultExt, ensure};
use sqlx::{Executor, MySql, MySqlPool};
use tests_fuzz::error::{self, Result};
use tests_fuzz::ir::{Column, Ident, RowValue};
use tests_fuzz::utils::{
    Connections, compact_table_strict_window, flush_memtable, get_fuzz_override,
    init_greptime_connections_via_env,
};
use tests_fuzz::validator::row;

const FIRST_TIMESTAMP_MS: i64 = 1_700_000_000_000;
static NEXT_CASE: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
struct FuzzInput {
    seed: u64,
}

impl Arbitrary<'_> for FuzzInput {
    fn arbitrary(u: &mut Unstructured<'_>) -> arbitrary::Result<Self> {
        let seed = match get_fuzz_override::<u64>("SEED") {
            Some(seed) => seed,
            None => u64::arbitrary(u)?,
        };
        Ok(Self { seed })
    }

    fn size_hint(depth: usize) -> (usize, Option<usize>) {
        u64::size_hint(depth)
    }
}

struct TestRow {
    timestamp_ms: i64,
    sensor: i64,
    reading: i64,
}

async fn execute_sql(db: &MySqlPool, sql: &str) -> Result<u64> {
    db.execute(sqlx::AssertSqlSafe(sql))
        .await
        .map(|result| result.rows_affected())
        .context(error::ExecuteQuerySnafu { sql })
}

async fn assert_surviving_rows(db: &MySqlPool, table: &Ident, expected: &[TestRow]) -> Result<()> {
    let columns = [
        Column {
            name: Ident::new("ts"),
            column_type: ConcreteDataType::timestamp_millisecond_datatype(),
            options: Vec::new(),
        },
        Column {
            name: Ident::new("sensor"),
            column_type: ConcreteDataType::int64_datatype(),
            options: Vec::new(),
        },
        Column {
            name: Ident::new("reading"),
            column_type: ConcreteDataType::int64_datatype(),
            options: Vec::new(),
        },
    ];
    let expected: Vec<_> = expected
        .iter()
        .map(|row| {
            vec![
                RowValue::Value(Value::Timestamp(Timestamp::new_millisecond(
                    row.timestamp_ms,
                ))),
                RowValue::Value(Value::Int64(row.sensor)),
                RowValue::Value(Value::Int64(row.reading)),
            ]
        })
        .collect();

    // The model stays sorted by timestamp, including after re-inserts.
    let sql = format!("SELECT ts, sensor, reading FROM {table} ORDER BY ts");
    let actual = row::fetch_values(db, &sql).await?;
    row::assert_eq::<MySql>(&columns, &actual, &expected)
}

async fn exercise_deletes(db: &MySqlPool, table: &Ident, seed: u64) -> Result<()> {
    let mut rng = ChaChaRng::seed_from_u64(seed);
    let mut expected = Vec::new();
    let mut rows_to_reinsert: Vec<TestRow> = Vec::new();
    let rounds = rng.random_range(3_i64..=6);

    for round in 0..rounds {
        let first_ts = FIRST_TIMESTAMP_MS + round * 100;
        let row_count = rng.random_range(4_i64..=12);
        let mut batch = std::mem::take(&mut rows_to_reinsert);
        let reinserted = batch.len();
        batch.extend((0..row_count).map(|offset| TestRow {
            timestamp_ms: first_ts + offset,
            sensor: offset % 3,
            reading: rng.random_range(-1_000..=1_000),
        }));
        let values = batch
            .iter()
            .map(|row| format!("({}, {}, {})", row.timestamp_ms, row.sensor, row.reading))
            .collect::<Vec<_>>()
            .join(", ");
        let insert = format!("INSERT INTO {table} (ts, sensor, reading) VALUES {values}");
        execute_sql(db, &insert).await?;
        expected.extend(batch);
        expected.sort_unstable_by_key(|row| row.timestamp_ms);
        // Check re-inserts while the new versions are still in the memtable.
        assert_surviving_rows(db, table, &expected).await?;

        let on_disk = round == 1 || (round > 1 && rng.random_bool(0.5));
        if on_disk {
            flush_memtable(db, table).await?;
        }

        // Exercise a real delete in the first in-memory and flushed rounds.
        // Subsequent rounds can also select sensor 3, which was never inserted.
        let sensor_count = if round < 2 { 3 } else { 4 };
        let sensor = rng.random_range(0..sensor_count);
        let cutoff = first_ts + rng.random_range(2..row_count);
        let predicate = format!("sensor = {sensor} AND ts <= {cutoff}::timestamp");
        info!(
            "fuzz_delete seed={seed}, round={round}, table={table}, \
             reinserted={reinserted}, predicate={predicate}"
        );
        let delete = format!("DELETE FROM {table} WHERE {predicate}");
        let affected_rows = execute_sql(db, &delete).await?;

        let previous_count = expected.len();
        // Round 1 always persists a matching delete before round 2 reuses its keys.
        let reinsert_next_round = on_disk && round + 1 < rounds;
        expected.retain(|row| {
            let deleted = row.sensor == sensor && row.timestamp_ms <= cutoff;
            if deleted && reinsert_next_round && row.timestamp_ms >= first_ts {
                rows_to_reinsert.push(TestRow {
                    timestamp_ms: row.timestamp_ms,
                    sensor: row.sensor,
                    reading: row.reading + 1,
                });
            }
            !deleted
        });
        let expected_affected_rows = (previous_count - expected.len()) as u64;
        ensure!(
            affected_rows == expected_affected_rows,
            error::AssertSnafu {
                reason: format!(
                    "seed {seed}, round {round}: DELETE WHERE {predicate} affected \
                     {affected_rows} rows, expected {expected_affected_rows}"
                ),
            }
        );
        assert_surviving_rows(db, table, &expected).await?;

        if on_disk {
            flush_memtable(db, table).await?;
            compact_table_strict_window(db, table).await?;
            assert_surviving_rows(db, table, &expected).await?;
        }
    }

    Ok(())
}

async fn run_case(db: &MySqlPool, seed: u64) -> Result<()> {
    let case_id = NEXT_CASE.fetch_add(1, Ordering::Relaxed);
    let table = Ident::new(format!(
        "fuzz_delete_{}_{}_{case_id}",
        std::process::id(),
        current_time_millis()
    ));
    let create = format!(
        "CREATE TABLE {table} (\
         ts TIMESTAMP(3) TIME INDEX, \
         sensor BIGINT NOT NULL, \
         reading BIGINT NOT NULL, \
         PRIMARY KEY (sensor)\
         ) ENGINE=mito"
    );
    execute_sql(db, &create).await?;

    let result = exercise_deletes(db, &table, seed).await;
    let cleanup = execute_sql(db, &format!("DROP TABLE {table}")).await;
    result.and(cleanup.map(|_| ()))
}

fuzz_target!(|input: FuzzInput| {
    let seed = input.seed;
    common_telemetry::init_default_ut_logging();
    common_runtime::block_on_global(async {
        let Connections { mysql } = init_greptime_connections_via_env().await;
        let db = mysql.expect("GT_MYSQL_ADDR must point to a local GreptimeDB MySQL listener");
        let result = run_case(&db, seed).await;
        db.close().await;
        result.unwrap_or_else(|err| panic!("DELETE fuzz case failed for seed {seed}: {err:?}"));
    });
});
