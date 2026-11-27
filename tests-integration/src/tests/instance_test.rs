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

use std::collections::BTreeMap;
use std::env;
use std::sync::Arc;
use std::time::Duration;

use catalog::process_manager::ProcessManager;
use client::{DEFAULT_SCHEMA_NAME, OutputData};
use common_catalog::consts::{DEFAULT_CATALOG_NAME, METRICS_EXEMPLARS_TABLE};
use common_error::ext::{ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use common_meta::cache::LayeredCacheRegistryBuilder;
use common_query::Output;
use common_recordbatch::util;
use common_test_util::recordbatch::check_output_stream;
use datanode::region_server::RegionServer;
use datatypes::arrow::array::{
    Array, ArrayRef, AsArray, StringArray, TimestampMillisecondArray, UInt64Array,
};
use frontend::error::Error;
use frontend::instance::Instance;
use frontend::instance::builder::FrontendBuilder;
use frontend::service_config::RollupCacheOptions;
use operator::error::Error as OperatorError;
use query::datafusion::QUERY_PARALLELISM_HINT;
use query::options::QUERY_ENABLE_REMOTE_DYNAMIC_FILTER_PUSHDOWN;
use rstest::rstest;
use rstest_reuse::apply;
use servers::error as server_error;
use servers::query_handler::sql::SqlQueryHandler;
use session::context::{QueryContext, QueryContextRef};
use store_api::storage::RegionId;
use table::table_name::TableName;

use crate::cluster::{GreptimeDbCluster, GreptimeDbClusterBuilder};
use crate::tests::test_util::{
    MockInstance, both_instances_cases, both_instances_cases_with_custom_storages,
    check_unordered_output_stream, create_local_file_test_dir, distributed,
    distributed_with_multiple_object_stores, find_testing_resource, prepare_path,
    prometheus_http_app, promql_range_points, refresh_rollup_cache, rollup_cache_options,
    standalone, standalone_instance_case, standalone_with_multiple_object_stores,
    standalone_with_rollup_cache,
};

#[apply(standalone_instance_case)]
async fn test_sequence_range_probe_standalone(instance: Arc<dyn MockInstance>) {
    use query::options::FLOW_SINK_TABLE_ID;

    let frontend = instance.frontend();
    execute_sql(
        &frontend,
        r#"CREATE TABLE sequence_probe (host STRING PRIMARY KEY, "observed""At" TIMESTAMP(3) TIME INDEX, val DOUBLE) WITH (append_mode = 'true', preserve_row_sequence = 'true')"#,
    ).await;
    let table = get_table(&frontend, "sequence_probe").await;
    let table_id = table.table_info().table_id();
    let region = RegionId::new(table_id, 0).as_u64();
    let lower = BTreeMap::from([(region, 0)]);
    let name = TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "sequence_probe");

    // A caller's snapshot and Flow sink marker must not suppress the scan-open probe.
    let mut context = QueryContext::with_db_name(None);
    context.set_snapshot(region, u64::MAX);
    context.set_extension(FLOW_SINK_TABLE_ID, table_id.to_string());
    let context = Arc::new(context);
    // The grouping width the frontend derives from the rollup cache's chunk target.
    let chunk = Duration::from_secs(300);
    let (initial, spans) = frontend
        .probe_sequence_range(&name, &lower, chunk, &context)
        .await
        .unwrap();
    assert!(spans.is_empty());
    assert!(initial.contains_key(&region));
    assert_eq!(context.get_snapshot(region), Some(u64::MAX));

    execute_sql(&frontend, r#"INSERT INTO sequence_probe (host, "observed""At", val) VALUES ('a', 3000, 1), ('b', 1000, 2), ('c', 2000, 3)"#).await;
    let (high, spans) = frontend
        .probe_sequence_range(&name, &lower, chunk, &context)
        .await
        .unwrap();
    assert!(high[&region] > lower[&region]);
    // Three timestamps inside one five-minute bucket answer one span, its extrema padded
    // to a half-open millisecond range.
    assert_eq!(
        bounds(spans.iter().map(|span| (span.start_ms(), span.end_ms()))),
        vec![(1000, 3001)]
    );
    assert_eq!(context.get_snapshot(region), Some(u64::MAX));

    let (unchanged, spans) = frontend
        .probe_sequence_range(&name, &high, chunk, &context)
        .await
        .unwrap();
    assert_eq!(unchanged, high);
    assert!(spans.is_empty());
    let above = BTreeMap::from([(region, high[&region] + 1)]);
    assert!(
        frontend
            .probe_sequence_range(&name, &above, chunk, &context)
            .await
            .is_err()
    );
    let missing = BTreeMap::from([(RegionId::new(table_id, 99).as_u64(), 0)]);
    assert!(
        frontend
            .probe_sequence_range(&name, &missing, chunk, &context)
            .await
            .is_err()
    );

    // Two late writes far apart in time: the delta is grouped, so the probe answers one
    // span per occupied bucket instead of one hull over everything between them. The gap
    // between the spans is what keeps an entry in the middle from being invalidated.
    execute_sql(&frontend, r#"INSERT INTO sequence_probe (host, "observed""At", val) VALUES ('d', 1000, 4), ('e', 3600000, 5)"#).await;
    let (_, spans) = frontend
        .probe_sequence_range(&name, &high, chunk, &context)
        .await
        .unwrap();
    assert_eq!(
        bounds(spans.iter().map(|span| (span.start_ms(), span.end_ms()))),
        vec![(1000, 1001), (3_600_000, 3_600_001)]
    );

    // The internal probe opts non-append deduplicating tables into a
    // superset timestamp scan. Regular sequence reads remain fail-closed.
    execute_sql(&frontend, "CREATE TABLE sequence_probe_dedup (host STRING PRIMARY KEY, observed_at TIMESTAMP(3) TIME INDEX, val DOUBLE)").await;
    execute_sql(
        &frontend,
        "INSERT INTO sequence_probe_dedup VALUES ('a', 1000, 1), ('a', 1000, 2)",
    )
    .await;
    let dedup = get_table(&frontend, "sequence_probe_dedup").await;
    let dedup_region = RegionId::new(dedup.table_info().table_id(), 0).as_u64();
    let dedup_name = TableName::new(
        DEFAULT_CATALOG_NAME,
        DEFAULT_SCHEMA_NAME,
        "sequence_probe_dedup",
    );
    let (_, spans) = frontend
        .probe_sequence_range(
            &dedup_name,
            &BTreeMap::from([(dedup_region, 0)]),
            chunk,
            &QueryContext::arc(),
        )
        .await
        .unwrap();
    assert_eq!(
        bounds(spans.iter().map(|span| (span.start_ms(), span.end_ms()))),
        vec![(1000, 1001)]
    );
}

/// The half-open bounds of the spans a probe answered, as pairs a test can compare
/// without naming the cache-internal span type.
fn bounds(spans: impl IntoIterator<Item = (i64, i64)>) -> Vec<(i64, i64)> {
    spans.into_iter().collect()
}

/// The points a cache test's range query evaluates: one per minute from 15 to 25 minutes,
/// all holding `value`.
///
/// The range is ten minutes of one-minute points, which is two whole five-minute chunks
/// plus the point that starts the next one, so a request over it both fills chunks and
/// reads a span no chunk covers.
fn cache_e2e_expected(value: f64) -> Vec<(i64, f64)> {
    (15..=25).map(|minute| (minute * 60_000, value)).collect()
}

/// An ordinary table, end to end.
///
/// Every request asks `sum(cache_e2e)`: `sum` over a named selector is in the window
/// allowlist, so the request is admitted and its chunks fill and hit. A bare selector
/// bypasses the cache by design (before admission, so it neither fills nor serves), which
/// this test would otherwise measure instead of the cache.
///
/// Nothing on the request path probes, so what a request may serve is decided by the last
/// background round: a cold request serves nothing from memory, one round proves the table,
/// the request after that round is a real fill, and only the request after it is served
/// from memory. A write the next round sees drops exactly the chunk it reaches.
#[tokio::test]
async fn test_rollup_cache_end_to_end_overwrites() {
    let instance = standalone_with_rollup_cache().await;
    let frontend = instance.frontend();
    execute_sql(
        &frontend,
        "CREATE TABLE cache_e2e (host STRING PRIMARY KEY, ts TIMESTAMP(3) TIME INDEX, val DOUBLE)",
    )
    .await;
    let rows = (15..=25)
        .map(|minute| format!("('a', {}, 1.0)", minute * 60_000))
        .collect::<Vec<_>>()
        .join(", ");
    execute_sql(
        &frontend,
        &format!("INSERT INTO cache_e2e (host, ts, val) VALUES {rows}"),
    )
    .await;

    let app = prometheus_http_app(&frontend);
    let cache = frontend
        .rollup_cache()
        .expect("the test instance installs the cache")
        .clone();
    let expected = cache_e2e_expected(1.0);

    // No round has proved the table yet, so no chunk may be served from memory: the cold
    // request executes storage and reports no hit. The query is the cacheable
    // `sum(cache_e2e)` fold, not the bare selector, which would bypass the cache instead.
    let cold = promql_range_points(&app, "sum(cache_e2e)", "900", "1500", "60", "60").await;
    assert_eq!(expected, cold, "the cold answer is one point per step");
    assert_eq!(
        0,
        cache.hit_count(),
        "a table no round has proved serves nothing from memory"
    );

    // One background round proves the table. Its cursors start at sequence zero, so its
    // delta covers every row the table has ever had, and the cold request filled nothing in
    // the first place: a fill of an unproved table is refused rather than stored.
    refresh_rollup_cache(&frontend).await;
    assert_eq!(
        0,
        cache.entry_count(),
        "the first round covers the whole history and keeps no unproved chunk"
    );

    // The request after the round is a real fill: the table is proved and nothing is
    // resident, so the request reads storage for every chunk it keeps.
    let filled_answer =
        promql_range_points(&app, "sum(cache_e2e)", "900", "1500", "60", "60").await;
    assert_eq!(expected, filled_answer);
    let filled = cache.entry_count();
    assert_eq!(
        2, filled,
        "the request filled the two whole chunks of the range"
    );
    assert_eq!(
        0,
        cache.hit_count(),
        "the request that filled the chunks served none of them from memory"
    );

    // The same request again is served from memory. Both counters matter: an unchanged
    // entry count alone cannot tell a hit from a bypass, which would leave it unchanged
    // too, so the hit count is what proves the reuse.
    let hit_answer = promql_range_points(&app, "sum(cache_e2e)", "900", "1500", "60", "60").await;
    assert_eq!(expected, hit_answer);
    assert_eq!(
        filled,
        cache.entry_count(),
        "the second request filled nothing new"
    );
    assert_eq!(
        filled,
        cache.hit_count(),
        "the second request served each of the {filled} chunks from memory"
    );

    // A round over a quiet table proves an unchanged delta, so it invalidates nothing: the
    // chunks it just proved are served again rather than evicted.
    refresh_rollup_cache(&frontend).await;
    assert_eq!(
        filled,
        cache.entry_count(),
        "a quiet round kept every chunk"
    );
    let quiet = promql_range_points(&app, "sum(cache_e2e)", "900", "1500", "60", "60").await;
    assert_eq!(expected, quiet);
    assert_eq!(
        filled,
        cache.entry_count(),
        "the quiet round filled nothing new"
    );
    assert_eq!(
        filled * 2,
        cache.hit_count(),
        "the request after the quiet round served each of the {filled} chunks again"
    );

    // Overwrite the sample the request evaluates at 17:00. The round finds the new row
    // inside the first chunk's span, so it drops that chunk and keeps the other; the
    // request that follows answers the new value and reuses the chunk the write misses.
    execute_sql(
        &frontend,
        "INSERT INTO cache_e2e (host, ts, val) VALUES ('a', 1020000, 9.0)",
    )
    .await;
    let before_overwrite = cache.hit_count();
    refresh_rollup_cache(&frontend).await;
    assert_eq!(
        filled - 1,
        cache.entry_count(),
        "the round dropped the chunk the write reaches and kept the one it does not"
    );
    let overwritten_answer =
        promql_range_points(&app, "sum(cache_e2e)", "900", "1500", "60", "60").await;
    assert_eq!(
        Some(&(1_020_000, 9.0)),
        overwritten_answer.get(2),
        "the overwritten point answers the new value: {overwritten_answer:?}"
    );
    assert_eq!(
        1,
        overwritten_answer
            .iter()
            .filter(|(_, value)| *value == 9.0)
            .count(),
        "the overwritten value answers exactly the point it was written at: {overwritten_answer:?}"
    );
    // Every other point still folds the row it folded before: one value was replaced, the
    // history around it did not move.
    assert_eq!(
        expected
            .iter()
            .copied()
            .filter(|(timestamp, _)| *timestamp != 1_020_000)
            .collect::<Vec<_>>(),
        overwritten_answer
            .iter()
            .copied()
            .filter(|(timestamp, _)| *timestamp != 1_020_000)
            .collect::<Vec<_>>(),
        "only the overwritten point changed"
    );
    assert_eq!(
        filled,
        cache.entry_count(),
        "the request refilled the one chunk the round dropped"
    );
    assert_eq!(
        before_overwrite + (filled - 1),
        cache.hit_count(),
        "the chunk the write does not reach was served from memory"
    );

    // The refilled chunk is an entry, not a bypass: repeating the request serves every
    // chunk from memory and still answers the overwritten value.
    let repeated = promql_range_points(&app, "sum(cache_e2e)", "900", "1500", "60", "60").await;
    assert_eq!(
        overwritten_answer, repeated,
        "the refilled answer is served again"
    );
    assert_eq!(filled, cache.entry_count(), "the repeat filled nothing new");
    assert_eq!(
        before_overwrite + (filled - 1) + filled,
        cache.hit_count(),
        "the repeat served each of the {filled} chunks from memory"
    );

    // A schema change must not break the query. Whether the cache can still answer it under
    // its own plan or hands the whole request back, the request answers the numbers it
    // answered before the change.
    //
    // `note` is added and dropped again before the round: a PromQL aggregate folds every
    // field column of its input, so a lingering `note STRING` would make the cacheable
    // `sum(cache_e2e)` fold plan `sum(note)` and answer a plan error instead of numbers.
    // Both ALTERs still move the table's schema version under the chunks filled above, so
    // the round has a schema change to prove before the request reads it.
    execute_sql(&frontend, "ALTER TABLE cache_e2e ADD COLUMN note STRING").await;
    execute_sql(&frontend, "ALTER TABLE cache_e2e DROP COLUMN note").await;
    refresh_rollup_cache(&frontend).await;
    let after_alter = promql_range_points(&app, "sum(cache_e2e)", "900", "1500", "60", "60").await;
    assert_eq!(
        overwritten_answer, after_alter,
        "the query answers the same numbers after the schema change"
    );
}

/// A schema-only ALTER, end to end: dropping and re-adding the value column changes what
/// every stored row reads as, while no row's sequence moves.
///
/// The requests ask the cacheable `sum(cache_schema)` fold (`sum` over a named selector is
/// in the window allowlist); a bare selector would bypass the cache by design and then the
/// round could be observed dropping nothing.
///
/// The round is the only thing that may drop the chunks the old schema filled, so a cache
/// that keys nothing but the source sequence would answer the dropped column's values
/// forever. The answer after the round must be the new default, and the request after it must
/// be a real hit of the refilled chunks rather than a second read.
#[tokio::test]
async fn test_rollup_cache_schema_only_alter() {
    let instance = standalone_with_rollup_cache().await;
    let frontend = instance.frontend();
    execute_sql(
        &frontend,
        "CREATE TABLE cache_schema (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, val DOUBLE)",
    )
    .await;
    let rows = (15..=25)
        .map(|minute| format!("('a', {}, 1.0)", minute * 60_000))
        .collect::<Vec<_>>()
        .join(", ");
    execute_sql(
        &frontend,
        &format!("INSERT INTO cache_schema (host, ts, val) VALUES {rows}"),
    )
    .await;

    let app = prometheus_http_app(&frontend);
    let cache = frontend
        .rollup_cache()
        .expect("the test instance installs the cache")
        .clone();
    let before = cache_e2e_expected(1.0);

    // A cold request of the cacheable `sum(cache_schema)` fold, one round that proves the
    // table, and the request that really fills.
    let cold = promql_range_points(&app, "sum(cache_schema)", "900", "1500", "60", "60").await;
    assert_eq!(before, cold, "the cold answer is one point per step");
    assert_eq!(
        0,
        cache.hit_count(),
        "a table no round has proved serves nothing from memory"
    );
    refresh_rollup_cache(&frontend).await;
    assert_eq!(
        0,
        cache.entry_count(),
        "the first round covers the whole history and keeps no unproved chunk"
    );
    let filled_answer =
        promql_range_points(&app, "sum(cache_schema)", "900", "1500", "60", "60").await;
    assert_eq!(before, filled_answer);
    let filled = cache.entry_count();
    assert_eq!(
        2, filled,
        "the request filled the two whole chunks of the range"
    );
    assert_eq!(
        0,
        cache.hit_count(),
        "the request that filled the chunks served none of them from memory"
    );

    // The repeat is served from memory: the chunks the ALTER must not vouch for are resident.
    let hit_answer =
        promql_range_points(&app, "sum(cache_schema)", "900", "1500", "60", "60").await;
    assert_eq!(before, hit_answer);
    assert_eq!(filled, cache.entry_count(), "the repeat filled nothing new");
    assert_eq!(
        filled,
        cache.hit_count(),
        "the repeat served each of the {filled} chunks from memory"
    );
    let hits_before_alter = cache.hit_count();

    // A schema-only change: `val` goes away and comes back with a default, so every stored
    // row reads as the default instead of the value it was written with. No row moves.
    execute_sql(&frontend, "ALTER TABLE cache_schema DROP COLUMN val").await;
    execute_sql(
        &frontend,
        "ALTER TABLE cache_schema ADD COLUMN val DOUBLE DEFAULT 0",
    )
    .await;

    // What a read of storage answers now, which is what a request that executes storage must
    // report and a chunk filled under the old schema must not.
    let stored = execute_sql(&frontend, "SELECT val FROM cache_schema ORDER BY ts").await;
    assert_eq!(
        "+-----+\n| val |\n+-----+\n| 0.0 |\n| 0.0 |\n| 0.0 |\n| 0.0 |\n| 0.0 |\n| 0.0 |\n| 0.0 |\n| 0.0 |\n| 0.0 |\n| 0.0 |\n| 0.0 |\n+-----+",
        stored.data.pretty_print().await,
        "the ALTER re-shaped every stored row to the new default"
    );

    // The round reads the table's metadata version, so it proves the new schema and drops the
    // chunks the old one filled even though no sequence moved.
    refresh_rollup_cache(&frontend).await;
    assert_eq!(
        0,
        cache.entry_count(),
        "the round dropped every chunk filled under the old schema"
    );

    let after = cache_e2e_expected(0.0);
    let after_alter =
        promql_range_points(&app, "sum(cache_schema)", "900", "1500", "60", "60").await;
    assert_eq!(
        after, after_alter,
        "the request answers the new default for every point"
    );
    assert_eq!(
        0,
        after_alter
            .iter()
            .filter(|(_, value)| *value == 1.0)
            .count(),
        "no point answers the dropped column's value: {after_alter:?}"
    );
    assert_eq!(
        11,
        after_alter.len(),
        "every grid point the range evaluates is answered: {after_alter:?}"
    );
    assert_eq!(
        hits_before_alter,
        cache.hit_count(),
        "no chunk filled under the dropped schema answered the request"
    );
    assert_eq!(
        filled,
        cache.entry_count(),
        "the request refilled the chunks under the new schema"
    );

    // The refilled chunks are entries, not a bypass: the repeat is served from memory and
    // still answers the new default.
    let repeated = promql_range_points(&app, "sum(cache_schema)", "900", "1500", "60", "60").await;
    assert_eq!(after, repeated, "the refilled answer is served again");
    assert_eq!(filled, cache.entry_count(), "the repeat filled nothing new");
    assert_eq!(
        hits_before_alter + filled,
        cache.hit_count(),
        "the repeat served each of the {filled} refilled chunks from memory"
    );
}

/// A metric engine logical table, end to end.
///
/// The requests ask the cacheable `sum(cache_metric_logical)` / `sum(cache_metric_other)`
/// folds, because a bare selector bypasses the cache by design and would fill nothing to
/// fill or serve.
///
/// A logical table is read through the physical table underneath, so the round proves a
/// table ID the scan does not name; and two logical tables of one physical table keep their
/// chunks apart, because each is filled and served under its own identity.
#[tokio::test]
async fn test_rollup_cache_metric_logical_table() {
    let instance = standalone_with_rollup_cache().await;
    let frontend = instance.frontend();
    execute_sql(
        &frontend,
        r#"CREATE TABLE cache_metric_phy (
            host STRING PRIMARY KEY,
            val DOUBLE,
            ts TIMESTAMP TIME INDEX
        ) ENGINE = metric WITH (physical_metric_table = 'true')"#,
    )
    .await;
    execute_sql(
        &frontend,
        r#"CREATE TABLE cache_metric_logical (
            host STRING PRIMARY KEY,
            val DOUBLE,
            ts TIMESTAMP TIME INDEX
        ) ENGINE = metric WITH (on_physical_table = 'cache_metric_phy')"#,
    )
    .await;
    execute_sql(
        &frontend,
        r#"CREATE TABLE cache_metric_other (
            host STRING PRIMARY KEY,
            val DOUBLE,
            ts TIMESTAMP TIME INDEX
        ) ENGINE = metric WITH (on_physical_table = 'cache_metric_phy')"#,
    )
    .await;
    let points = |value: &str| {
        (15..=25)
            .map(|minute| format!("('a', {}, {value})", minute * 60_000))
            .collect::<Vec<_>>()
            .join(", ")
    };
    execute_sql(
        &frontend,
        &format!(
            "INSERT INTO cache_metric_logical (host, ts, val) VALUES {}",
            points("1.0")
        ),
    )
    .await;
    execute_sql(
        &frontend,
        &format!(
            "INSERT INTO cache_metric_other (host, ts, val) VALUES {}",
            points("2.0")
        ),
    )
    .await;

    // The round validates the logical table while every read of it is served by the
    // physical table, so the two IDs differ. A filled chunk is therefore only possible when
    // the round proved the table the request names.
    let logical = get_table(&frontend, "cache_metric_logical")
        .await
        .table_info()
        .table_id();
    let physical = get_table(&frontend, "cache_metric_phy")
        .await
        .table_info()
        .table_id();
    assert_ne!(
        logical, physical,
        "a metric logical table is not its physical table"
    );

    let app = prometheus_http_app(&frontend);
    let cache = frontend
        .rollup_cache()
        .expect("the test instance installs the cache")
        .clone();
    let expected = cache_e2e_expected(1.0);
    let other_expected = cache_e2e_expected(2.0);

    // A cold request of the cacheable fold serves nothing from memory.
    let cold =
        promql_range_points(&app, "sum(cache_metric_logical)", "900", "1500", "60", "60").await;
    assert_eq!(
        expected, cold,
        "the logical table answers one point per step"
    );
    assert_eq!(
        0,
        cache.hit_count(),
        "a table no round has proved serves nothing from memory"
    );

    // One round proves the logical table; the cold request above filled nothing, because a
    // fill of an unproved table is refused.
    refresh_rollup_cache(&frontend).await;
    assert_eq!(
        0,
        cache.entry_count(),
        "the first round covers the whole history and keeps no unproved chunk"
    );

    // The request after it is a real fill of its own plan.
    let filled_answer =
        promql_range_points(&app, "sum(cache_metric_logical)", "900", "1500", "60", "60").await;
    assert_eq!(expected, filled_answer);
    let filled = cache.entry_count();
    assert_eq!(
        2, filled,
        "the logical table filled the two whole chunks of the range"
    );
    assert_eq!(
        0,
        cache.hit_count(),
        "the request that filled the chunks served none of them from memory"
    );

    // The same request again is served from memory.
    let hit_answer =
        promql_range_points(&app, "sum(cache_metric_logical)", "900", "1500", "60", "60").await;
    assert_eq!(expected, hit_answer);
    assert_eq!(
        filled,
        cache.entry_count(),
        "the second request filled nothing new"
    );
    assert_eq!(
        filled,
        cache.hit_count(),
        "the second request served each of the {filled} chunks from memory"
    );

    // A second logical table over the same physical table answers its own rows and shares
    // nothing. Nothing of it is stored yet either: no round has proved it, so a fill of it is
    // refused like any other unproved table's, even though it answered every point.
    let other_first =
        promql_range_points(&app, "sum(cache_metric_other)", "900", "1500", "60", "60").await;
    assert_eq!(
        other_expected, other_first,
        "the second logical table answers its own values"
    );
    assert_eq!(
        filled,
        cache.entry_count(),
        "the second logical table's unproved fills were refused, so only the first table's chunks are resident"
    );
    assert_eq!(
        filled,
        cache.hit_count(),
        "no entry of the first logical table answered the second one"
    );

    // The round that proves the second table is quiet for the first, so it keeps the first
    // table's chunks; the second table never filled anything, because its fills were refused
    // while it was unproved.
    refresh_rollup_cache(&frontend).await;
    assert_eq!(
        filled,
        cache.entry_count(),
        "the round kept the first table's chunks and stored nothing of the second"
    );

    let other_filled_answer =
        promql_range_points(&app, "sum(cache_metric_other)", "900", "1500", "60", "60").await;
    assert_eq!(other_expected, other_filled_answer);
    let other_filled = cache.entry_count();
    assert_eq!(
        filled * 2,
        other_filled,
        "the request refilled the second table's chunks under its own identity"
    );
    assert_eq!(
        filled,
        cache.hit_count(),
        "the fill of the second table served none of its chunks from memory"
    );

    // Both tables are proved: one request each is answered from memory, and neither request
    // moves the other table's counters.
    let before_memory = cache.hit_count();
    let logical_again =
        promql_range_points(&app, "sum(cache_metric_logical)", "900", "1500", "60", "60").await;
    assert_eq!(expected, logical_again);
    assert_eq!(
        before_memory + filled,
        cache.hit_count(),
        "the first table served each of its {filled} chunks from memory"
    );
    let other_again =
        promql_range_points(&app, "sum(cache_metric_other)", "900", "1500", "60", "60").await;
    assert_eq!(other_expected, other_again);
    assert_eq!(
        before_memory + filled * 2,
        cache.hit_count(),
        "the second table served each of its {filled} chunks from memory"
    );
    assert_eq!(
        other_filled,
        cache.entry_count(),
        "neither request filled anything"
    );
}

/// A concurrent writer, query loop and refresh loop over the same cached table.
///
/// During the race a request may see the old value (1.0) or the overwritten value
/// (9.0): the acceptance target allows stale reads until a round invalidates the
/// affected chunk. Every request must still see exactly one of those values at the
/// overwritten timestamp and 1.0 everywhere else. After the writer and the refresh
/// loop stop, one final round and query must converge on 9.0, and a second query
/// must be served from a resident cache entry.
#[tokio::test]
async fn test_rollup_cache_concurrent_writes_queries_and_refresh() {
    const RACY_TS: i64 = 1_020_000;

    fn assert_answer(answer: &[(i64, f64)], final_value: Option<f64>) {
        assert_eq!(11, answer.len(), "one point per step: {answer:?}");
        for (ts, value) in answer {
            if *ts == RACY_TS {
                match final_value {
                    Some(expected) => assert_eq!(expected, *value, "at {ts}: {answer:?}"),
                    None => assert!(
                        *value == 1.0 || *value == 9.0,
                        "the race may serve the old or the new value at {ts}, got {answer:?}"
                    ),
                }
            } else {
                assert_eq!(
                    1.0, *value,
                    "only the overwritten point changes at {ts}: {answer:?}"
                );
            }
        }
    }

    let instance = standalone_with_rollup_cache().await;
    let frontend = instance.frontend();
    execute_sql(
        &frontend,
        "CREATE TABLE cache_racy (host STRING PRIMARY KEY, ts TIMESTAMP(3) TIME INDEX, val DOUBLE)",
    )
    .await;
    let rows = (15..=25)
        .map(|minute| format!("('a', {}, 1.0)", minute * 60_000))
        .collect::<Vec<_>>()
        .join(", ");
    execute_sql(
        &frontend,
        &format!("INSERT INTO cache_racy (host, ts, val) VALUES {rows}"),
    )
    .await;

    let app = prometheus_http_app(&frontend);
    let cache = frontend
        .rollup_cache()
        .expect("the test instance installs the cache")
        .clone();

    // Warm the cache before the race: a cold request admits the table (and fills nothing,
    // because no round has proved it yet), one round proves it, and the request after that
    // really fills its two five-minute chunks. The concurrent requests then start from a warm
    // cache instead of all filling at once.
    let cold = promql_range_points(&app, "sum(cache_racy)", "900", "1500", "60", "60").await;
    assert_answer(&cold, Some(1.0));
    assert_eq!(
        0,
        cache.hit_count(),
        "a table no round has proved serves nothing from memory"
    );
    refresh_rollup_cache(&frontend).await;
    assert_eq!(
        0,
        cache.entry_count(),
        "the round proved the table and kept nothing of the cold request"
    );
    let initial = promql_range_points(&app, "sum(cache_racy)", "900", "1500", "60", "60").await;
    assert_answer(&initial, Some(1.0));
    assert!(
        cache.entry_count() > 0,
        "the warm-up filled the two chunks: a cold fill is refused, only the request after the round fills"
    );

    let barrier = Arc::new(tokio::sync::Barrier::new(3));
    let writer = {
        let frontend = frontend.clone();
        let barrier = barrier.clone();
        tokio::spawn(async move {
            barrier.wait().await;
            for i in 0..10 {
                let value = if i % 2 == 0 { 9.0 } else { 1.0 };
                execute_sql(
                    &frontend,
                    &format!(
                        "INSERT INTO cache_racy (host, ts, val) VALUES ('a', {RACY_TS}, {value})"
                    ),
                )
                .await;
                tokio::task::yield_now().await;
            }
            // Leave the final value deterministic for the convergence assertion.
            execute_sql(
                &frontend,
                &format!("INSERT INTO cache_racy (host, ts, val) VALUES ('a', {RACY_TS}, 9.0)"),
            )
            .await;
        })
    };
    let queries = {
        let app = app.clone();
        let barrier = barrier.clone();
        tokio::spawn(async move {
            barrier.wait().await;
            for _ in 0..12 {
                let answer =
                    promql_range_points(&app, "sum(cache_racy)", "900", "1500", "60", "60").await;
                assert_answer(&answer, None);
                tokio::task::yield_now().await;
            }
        })
    };
    let refreshes = {
        let frontend = frontend.clone();
        let barrier = barrier.clone();
        tokio::spawn(async move {
            barrier.wait().await;
            for _ in 0..6 {
                refresh_rollup_cache(&frontend).await;
                tokio::task::yield_now().await;
            }
        })
    };

    let raced = tokio::time::timeout(std::time::Duration::from_secs(120), async {
        let (writer, queries, refreshes) = tokio::join!(writer, queries, refreshes);
        writer.expect("the concurrent writer completed");
        queries.expect("the concurrent queries completed");
        refreshes.expect("the concurrent refreshes completed");
    })
    .await;
    assert!(
        raced.is_ok(),
        "the concurrent writer/query/refresh test timed out"
    );

    // Quiesce the writer, prove the final sequence, and require eventual consistency.
    execute_sql(
        &frontend,
        &format!("INSERT INTO cache_racy (host, ts, val) VALUES ('a', {RACY_TS}, 9.0)"),
    )
    .await;
    refresh_rollup_cache(&frontend).await;
    let final_answer =
        promql_range_points(&app, "sum(cache_racy)", "900", "1500", "60", "60").await;
    assert_answer(&final_answer, Some(9.0));
    assert!(
        cache.entry_count() > 0,
        "the final query left a resident cache entry"
    );

    // The first post-quiescence query may have refilled; the next is a real hit.
    let hits_before = cache.hit_count();
    let repeated = promql_range_points(&app, "sum(cache_racy)", "900", "1500", "60", "60").await;
    assert_answer(&repeated, Some(9.0));
    assert!(
        cache.hit_count() > hits_before,
        "the repeated final query served a resident chunk from memory"
    );
}

/// Manual benchmark: what one late write costs three rollup-cache designs.
///
/// The three are the chunked sequence-probe cache (`probe`), a cache that resets its whole
/// result set on a late write (`vm`, the shape of VM's
/// `/internal/resetRollupResultCache`), and a cache that never notices the write (`ttl`, the
/// shape of a TTL or cluster-VM cache with no source sequence to invalidate by).
///
/// The dataset is `cache_late_bench`: 256 hosts, 361 one-minute samples each over
/// 2024-01-01T00:00:00Z..06:00:00Z, every value `1.0`, so `sum(cache_late_bench)` answers
/// `256.0` at every point until a value is overwritten. The query grid is one minute over the
/// whole six hours: the 300s chunk target divides into 72 whole chunks, and each chunk's
/// 300s lookback dependency reaches exactly one chunk back.
///
/// The late write lands at 02:22 on `h000` — a minute inside the chunk spanning 02:20..02:25.
/// Its output reaches two chunks through the 300s lookback: the chunk containing 02:22 and the
/// next one, whose input dependency starts at 02:20. The write overwrites the sample the point
/// at 02:22 folds, so
/// that one point answers `255.0 + the late value` while 02:20 and 02:25 keep answering `256.0`
/// from their own samples.
///
/// What the run establishes, in order:
///
/// - the chunked cache is correct after each of five late writes: one round drops the two
///   chunks whose dependency reaches the write, the request refills them, and the answer is the
///   new value;
/// - a cache with no reset is stale: after the same write it still answers `256.0` at 02:22,
///   which is recorded, not failed;
/// - a global reset is correct too, but each write costs every chunk;
/// - the user-visible query after a late write is cheaper under the probe than under a global
///   reset. The probe round is timed and reported separately, because it is background work a
///   request never waits for, and the two query medians are what a user sees.
///
/// The numbers are printed on one line prefixed `ROLLUP_CACHE_BENCH`, so a run is read rather
/// than parsed out of assertion messages. Ignored because it is a benchmark: it takes minutes,
/// it prints timings, and it asserts the structure of the answers and the ordering of the two
/// query medians, never a wall-clock threshold.
///
/// Run it with:
///
/// ```text
/// cargo test -p tests-integration --lib -- --ignored --nocapture \
///     bench_rollup_cache_late_write_vs_global_reset
/// ```
#[allow(clippy::print_stdout)] // This manual benchmark reports its measurements to whoever ran it.
#[tokio::test]
#[ignore = "manual benchmark: prints the late-write cost of the probe cache, of a global cache reset, and the staleness of a TTL cache"]
async fn bench_rollup_cache_late_write_vs_global_reset() {
    /// 2024-01-01T00:00:00Z: the first sample, the first chunk bound, and the start of the
    /// query.
    const START_MS: i64 = 1_704_067_200_000;
    /// One minute: the cadence of the samples and the step of the query.
    const MINUTE_MS: i64 = 60_000;
    /// Six hours of minutes, so 00:00..=06:00 inclusive.
    const MINUTES: i64 = 360;
    /// One series per host, each folding to `1.0`, so an untouched point sums to `256.0`.
    const HOSTS: usize = 256;
    /// 32 hosts per statement: eight statements instead of one enormous one.
    const HOSTS_PER_INSERT: usize = 32;
    /// The six-hour range and one-minute grid the benchmark queries, seconds since the epoch.
    const START: &str = "1704067200";
    const END: &str = "1704088800";
    const STEP: &str = "60";
    const LOOKBACK: &str = "300";
    const QUERY: &str = "sum(cache_late_bench)";
    /// One point per minute over six hours, in the 72 chunks of five minutes each.
    const POINTS: usize = (MINUTES + 1) as usize;
    const CHUNKS: u64 = (MINUTES + 1) as u64 / 5;
    /// The point at a chunk bound, the point the late write changes (one minute inside the
    /// chunk 02:20..02:25), and the bound that closes that chunk.
    const POINT_0220: usize = 140;
    const POINT_0222: usize = 142;
    const POINT_0225: usize = 145;
    /// 02:22:00Z, the timestamp of every late write.
    const LATE_MS: i64 = START_MS + POINT_0222 as i64 * MINUTE_MS;

    /// Wall-clock milliseconds between `start` and now.
    fn millis(start: std::time::Instant) -> f64 {
        start.elapsed().as_secs_f64() * 1000.0
    }

    fn median(samples: &[f64]) -> f64 {
        assert!(!samples.is_empty(), "a median needs at least one sample");
        let mut sorted = samples.to_vec();
        sorted.sort_by(f64::total_cmp);
        let mid = sorted.len() / 2;
        if sorted.len().is_multiple_of(2) {
            (sorted[mid - 1] + sorted[mid]) / 2.0
        } else {
            sorted[mid]
        }
    }

    let instance = standalone_with_rollup_cache().await;
    let frontend = instance.frontend();
    execute_sql(
        &frontend,
        "CREATE TABLE cache_late_bench (host STRING PRIMARY KEY, ts TIMESTAMP(3) TIME INDEX, val DOUBLE)",
    )
    .await;

    // The base the benchmark never rewrites: a late write is the only thing that moves, so an
    // answer that is not `256.0` everywhere it is untouched is either the write or a defect.
    for first in (0..HOSTS).step_by(HOSTS_PER_INSERT) {
        let mut rows = String::with_capacity(HOSTS_PER_INSERT * POINTS * 32);
        for host in first..first + HOSTS_PER_INSERT {
            for minute in 0..=MINUTES {
                if !rows.is_empty() {
                    rows.push(',');
                }
                rows.push_str(&format!(
                    "('h{host:03}', {}, 1.0)",
                    START_MS + minute * MINUTE_MS
                ));
            }
        }
        execute_sql(
            &frontend,
            &format!("INSERT INTO cache_late_bench (host, ts, val) VALUES {rows}"),
        )
        .await;
    }

    let app = prometheus_http_app(&frontend);
    let cache = frontend
        .rollup_cache()
        .expect("the test instance installs the cache")
        .clone();

    // The cold request is what admits the table: a round only refreshes tables a request has
    // registered, and a table no round has proved serves nothing from memory.
    let cold = promql_range_points(&app, QUERY, START, END, STEP, LOOKBACK).await;
    assert_eq!(POINTS, cold.len(), "one point per minute over six hours");
    for (timestamp, value) in &cold {
        assert_eq!(
            HOSTS as f64, *value,
            "the untouched base sums to 256.0 at {timestamp}: {cold:?}"
        );
    }
    assert_eq!(
        0,
        cache.hit_count(),
        "a table no round has proved serves nothing from memory"
    );

    // The first round is the table's baseline: it restarts the table and commits its cursors.
    // The cold request filled nothing, because a fill of an unproved table is refused.
    refresh_rollup_cache(&frontend).await;
    assert_eq!(
        0,
        cache.entry_count(),
        "the baseline round keeps no unproved chunk"
    );

    // The fill: every one of the 72 chunks is read from storage, which is the cost of a cold
    // cache and the warm-up the three modes share.
    let fill_start = std::time::Instant::now();
    let warm = promql_range_points(&app, QUERY, START, END, STEP, LOOKBACK).await;
    let fill_ms = millis(fill_start);
    assert_eq!(POINTS, warm.len());
    assert_eq!(
        (START_MS + POINT_0220 as i64 * MINUTE_MS, HOSTS as f64),
        warm[POINT_0220],
        "02:20 is a chunk bound that sums to 256.0: {warm:?}"
    );
    assert_eq!(
        (LATE_MS, HOSTS as f64),
        warm[POINT_0222],
        "02:22 sums to 256.0 before any late write: {warm:?}"
    );
    assert_eq!(
        CHUNKS,
        cache.entry_count(),
        "the request filled all {CHUNKS} chunks of the range"
    );
    assert_eq!(
        0,
        cache.hit_count(),
        "the request that filled the chunks served none from memory"
    );

    // The same request again is a real hit: an unchanged entry count cannot tell a hit from a
    // bypass, so the hit count has to move as well.
    let hits_before = cache.hit_count();
    let hit_start = std::time::Instant::now();
    let hit_answer = promql_range_points(&app, QUERY, START, END, STEP, LOOKBACK).await;
    let hit_ms = millis(hit_start);
    assert_eq!(
        warm, hit_answer,
        "the second request answers the same numbers"
    );
    assert_eq!(CHUNKS, cache.entry_count(), "the hit filled nothing new");
    assert_eq!(
        hits_before + CHUNKS,
        cache.hit_count(),
        "the second request served each of the {CHUNKS} chunks from memory"
    );

    // TTL / cluster-VM mode: the late write is not announced anywhere the cache can read, so
    // nothing invalidates and the cached payload is served stale. This is the observation the
    // mode is measured by, and it is asserted so a change that starts invalidating here is
    // noticed rather than silently accepted.
    execute_sql(
        &frontend,
        &format!("INSERT INTO cache_late_bench (host, ts, val) VALUES ('h000', {LATE_MS}, 777.0)"),
    )
    .await;
    let stale = promql_range_points(&app, QUERY, START, END, STEP, LOOKBACK).await;
    assert_eq!(POINTS, stale.len());
    let ttl_stale_0220 = stale[POINT_0220].1;
    let ttl_stale_0222 = stale[POINT_0222].1;
    assert_eq!(
        (START_MS + POINT_0220 as i64 * MINUTE_MS, HOSTS as f64),
        stale[POINT_0220],
        "the untouched 02:20 bound still sums to 256.0: {stale:?}"
    );
    assert_eq!(
        (LATE_MS, HOSTS as f64),
        stale[POINT_0222],
        "a cache with no reset keeps answering the sum it filled before the late write: {stale:?}"
    );
    assert_eq!(
        CHUNKS,
        cache.entry_count(),
        "nothing dropped a chunk, so the whole range was served from memory"
    );

    // Probe mode: each late write costs exactly the chunks a round proves dirty — the two whose
    // 300s dependency reaches 02:22 — and the request refills them. Five rounds, so the medians
    // below are not one timing.
    let mut probe_round_samples = Vec::with_capacity(5);
    let mut probe_query_samples = Vec::with_capacity(5);
    for round in 0..5 {
        let value = 1000.0 + round as f64;
        execute_sql(
            &frontend,
            &format!(
                "INSERT INTO cache_late_bench (host, ts, val) VALUES ('h000', {LATE_MS}, {value})"
            ),
        )
        .await;
        let round_start = std::time::Instant::now();
        refresh_rollup_cache(&frontend).await;
        probe_round_samples.push(millis(round_start));
        assert_eq!(
            CHUNKS - 2,
            cache.entry_count(),
            "round {round} dropped the two chunks whose lookback dependency reaches 02:22"
        );
        let query_start = std::time::Instant::now();
        let answer = promql_range_points(&app, QUERY, START, END, STEP, LOOKBACK).await;
        probe_query_samples.push(millis(query_start));
        assert_eq!(POINTS, answer.len());
        assert_eq!(
            (LATE_MS, HOSTS as f64 - 1.0 + value),
            answer[POINT_0222],
            "round {round} answers the late value at 02:22: {answer:?}"
        );
        assert_eq!(
            (START_MS + POINT_0220 as i64 * MINUTE_MS, HOSTS as f64),
            answer[POINT_0220],
            "round {round} keeps 02:20 at 256.0: {answer:?}"
        );
        assert_eq!(
            (START_MS + POINT_0225 as i64 * MINUTE_MS, HOSTS as f64),
            answer[POINT_0225],
            "round {round} keeps 02:25 at 256.0, which folds its own sample: {answer:?}"
        );
        assert_eq!(
            CHUNKS,
            cache.entry_count(),
            "round {round} refilled the two chunks the round dropped"
        );
    }

    // VM global-reset mode: the write is invisible to the cache, so the whole result set is
    // dropped and the request reads every chunk again. Three rounds, for the median.
    let mut vm_query_samples = Vec::with_capacity(3);
    for round in 0..3 {
        let value = 2000.0 + round as f64;
        execute_sql(
            &frontend,
            &format!(
                "INSERT INTO cache_late_bench (host, ts, val) VALUES ('h000', {LATE_MS}, {value})"
            ),
        )
        .await;
        cache.clear();
        assert_eq!(
            0,
            cache.entry_count(),
            "round {round}: a global reset drops every entry"
        );
        let query_start = std::time::Instant::now();
        let answer = promql_range_points(&app, QUERY, START, END, STEP, LOOKBACK).await;
        vm_query_samples.push(millis(query_start));
        assert_eq!(POINTS, answer.len());
        assert_eq!(
            (LATE_MS, HOSTS as f64 - 1.0 + value),
            answer[POINT_0222],
            "round {round} answers the late value at 02:22 after the reset: {answer:?}"
        );
        assert_eq!(
            (START_MS + POINT_0220 as i64 * MINUTE_MS, HOSTS as f64),
            answer[POINT_0220],
            "round {round} keeps 02:20 at 256.0: {answer:?}"
        );
        assert_eq!(
            CHUNKS,
            cache.entry_count(),
            "round {round} refilled every chunk after the reset"
        );
    }

    let probe_round_ms = median(&probe_round_samples);
    let probe_query_ms = median(&probe_query_samples);
    let vm_query_ms = median(&vm_query_samples);
    let ratio = vm_query_ms / probe_query_ms;
    let at_least_1_5x = ratio >= 1.5;
    println!(
        "ROLLUP_CACHE_BENCH fill_ms={fill_ms:.2} hit_ms={hit_ms:.2} \
         probe_round_ms={probe_round_ms:.2} probe_query_ms={probe_query_ms:.2} \
         vm_global_query_ms={vm_query_ms:.2} probe_chunks_refilled=2 vm_chunks_refilled=72 \
         ttl_stale_0220={ttl_stale_0220:.1} ttl_stale_0222={ttl_stale_0222:.1} \
         probe_vs_vm_ratio={ratio:.2} probe_1_5x={at_least_1_5x}"
    );

    // The structural assertion: what a user waits for is the query, and the probe answers it
    // by reading two chunks where a global reset reads seventy-two. The factor is reported
    // above rather than asserted, because a shared machine cannot bound it; on a run where it
    // reaches 1.5x the report says so, and on one where it does not the ordering still holds.
    assert!(
        probe_query_ms < vm_query_ms,
        "a late write costs the probe cache less than a global reset: probe {probe_query_ms:.2}ms \
         vs global reset {vm_query_ms:.2}ms"
    );
    if at_least_1_5x {
        assert!(
            ratio >= 1.5,
            "this run measured {ratio:.2}x, so it also meets the 1.5x the design predicts"
        );
        println!(
            "ROLLUP_CACHE_BENCH note=probe is at least 1.5x faster than a global reset on this run"
        );
    } else {
        println!(
            "ROLLUP_CACHE_BENCH note=probe is faster than a global reset but below 1.5x on this \
             run (ratio={ratio:.2}x); no 1.5x threshold is asserted"
        );
    }
}

/// A second frontend of `cluster` that has no rollup cache.
///
/// It is built by hand from the cluster's own handles, the way `crate::otlp` builds the extra
/// frontends of its standalone tests: the same catalog, node manager and procedure executor, so
/// its writes land in the same mito regions, with the cluster's own frontend options except the
/// rollup cache, which stays disabled. Only an instance is built — B serves no protocol,
/// announces nothing and runs no refresher, because the test writes through it directly.
async fn cache_free_frontend(
    builder: &GreptimeDbClusterBuilder,
    cluster: &GreptimeDbCluster,
) -> Arc<Instance> {
    let source = cluster.fe_instance();
    let cache_registry = Arc::new(
        cache::with_default_composite_cache_registry(
            LayeredCacheRegistryBuilder::default().add_cache_registry(
                cache::build_fundamental_cache_registry(cluster.kv_backend.clone()),
            ),
        )
        .unwrap()
        .build(),
    );
    let mut options = builder.build_frontend_options();
    options.rollup_cache = RollupCacheOptions::default();
    let instance = FrontendBuilder::new(
        options,
        cluster.kv_backend.clone(),
        cache_registry,
        source.catalog_manager().clone(),
        source.node_manager().clone(),
        source.procedure_executor().clone(),
        Arc::new(ProcessManager::new("rollup_cache_probe_b".into(), None)),
    )
    .try_build()
    .await
    .unwrap();
    assert!(
        instance.rollup_cache().is_none(),
        "the second frontend must cache nothing"
    );
    Arc::new(instance)
}

/// A late write through a second frontend, proved by the caching frontend's own round.
///
/// Two frontends share one in-process datanode: A installs the rollup cache, B
/// ([`cache_free_frontend`]) has none and writes into the same mito region. A write through B
/// is exactly the case a write-side invalidation would have to broadcast, because nothing else
/// tells A that B wrote: no request touches the cache and no frontend announces its writes. A
/// therefore keeps answering what it read until its own round probes the region sequence and
/// finds the new row, and this test is that round, end to end.
///
/// The rounds are the ones the test runs (`refresh_rollup_cache`) rather than ones it waits
/// for: A's own refresher is stopped first, so the round whose effect is asserted cannot be
/// confused with a round a timer happened to run.
///
/// What it establishes, in order:
///
/// - the fill: one round proves the table, and one request fills the two chunks of the range;
/// - the stale read: after B's late write and before any round, A still answers the cached
///   value, which is what shows that no write-side invalidation exists to mask the probe;
/// - the invalidation: exactly one A round drops the chunk the write reaches and keeps the
///   one it does not;
/// - the refill: the next request answers the value B wrote and leaves both chunks resident.
#[tokio::test(flavor = "multi_thread")]
async fn test_rollup_cache_probe_across_frontends() {
    let cluster_name = format!("rollup_probe_{}", uuid::Uuid::new_v4());
    let builder = GreptimeDbClusterBuilder::new(&cluster_name)
        .await
        .with_datanodes(1)
        .with_rollup_cache(rollup_cache_options());
    let cluster = builder.build(false).await;
    let a = cluster.fe_instance().clone();
    let b = cache_free_frontend(&builder, &cluster).await;
    // The round this test asserts on has to be the round it ran, not one the refresher ran
    // between a write and an assertion: the cache proves a source table once per interval, and
    // this test drives those rounds itself.
    a.stop_rollup_cache_refresher().await.unwrap();

    // One series of eleven one-minute samples, 15:00..=25:00. The range query below spans two
    // 300s chunks: 15:00..20:00 and 20:00..25:00.
    execute_sql(
        &a,
        "CREATE TABLE cache_probe (host STRING PRIMARY KEY, ts TIMESTAMP(3) TIME INDEX, val DOUBLE)",
    )
    .await;
    let rows = (15..=25)
        .map(|minute| format!("('a', {}, 1.0)", minute * 60_000))
        .collect::<Vec<_>>()
        .join(", ");
    execute_sql(
        &a,
        &format!("INSERT INTO cache_probe (host, ts, val) VALUES {rows}"),
    )
    .await;

    let app = prometheus_http_app(&a);
    let cache = a
        .rollup_cache()
        .expect("the cluster frontend installs the cache")
        .clone();
    let expected = cache_e2e_expected(1.0);

    // The first request registers the table for the refresher, but no round has proved it yet,
    // so it executes storage and stores nothing: a fill of an unproved table is refused.
    let cold = promql_range_points(&app, "sum(cache_probe)", "900", "1500", "60", "60").await;
    assert_eq!(expected, cold, "the cold answer is one point per step");
    assert_eq!(
        0,
        cache.entry_count(),
        "a table no round has proved keeps no chunk"
    );
    assert_eq!(0, cache.hit_count(), "the cold request hit nothing");

    // The first round proves the table: its cursors start at sequence zero, so its delta is the
    // whole history and nothing is kept.
    refresh_rollup_cache(&a).await;
    assert_eq!(
        0,
        cache.entry_count(),
        "the first round proves the whole history and keeps no chunk"
    );

    // The request after the round is a real fill: the table is proved and nothing is resident,
    // so the request reads storage for the two whole chunks of the range.
    let filled_answer =
        promql_range_points(&app, "sum(cache_probe)", "900", "1500", "60", "60").await;
    assert_eq!(
        expected, filled_answer,
        "the request after the round answers the same numbers"
    );
    let filled = cache.entry_count();
    assert!(filled > 0, "the request filled the cache");
    assert_eq!(
        2, filled,
        "the request filled the two whole chunks of the range"
    );
    assert_eq!(
        0,
        cache.hit_count(),
        "the request that filled the chunks served none of them from memory"
    );

    // The late write through the other frontend: 17:00, inside the first chunk. A is told
    // nothing about it — there is no write-side broadcast to tell it with.
    execute_sql(
        &b,
        "INSERT INTO cache_probe (host, ts, val) VALUES ('a', 1020000, 9.0)",
    )
    .await;

    // Before A's round, A still answers what it read. A write that invalidated on the write
    // path would have taken this away, so this is the control the round is measured against:
    // the chunks are served from memory while the region already holds the new row.
    let stale = promql_range_points(&app, "sum(cache_probe)", "900", "1500", "60", "60").await;
    assert_eq!(
        expected, stale,
        "A answers the values it read: the write through B is invisible until a round probes it"
    );
    let hits_after_stale = cache.hit_count();
    assert_eq!(
        filled, hits_after_stale,
        "both chunks answered from memory while the region held the new row"
    );

    // Exactly one A round, the production one invoked directly instead of waited for.
    refresh_rollup_cache(&a).await;
    assert_eq!(
        filled - 1,
        cache.entry_count(),
        "the round dropped the chunk the write reaches and kept the one it does not"
    );

    // The request after the round answers the value written through B, refilling the one
    // chunk the round dropped and reusing the one it kept.
    let overwritten =
        promql_range_points(&app, "sum(cache_probe)", "900", "1500", "60", "60").await;
    assert_eq!(
        Some(&(1_020_000, 9.0)),
        overwritten.get(2),
        "the overwritten point answers the value B wrote: {overwritten:?}"
    );
    assert_eq!(
        1,
        overwritten
            .iter()
            .filter(|(_, value)| *value == 9.0)
            .count(),
        "the value B wrote answers exactly the point it was written at: {overwritten:?}"
    );
    assert_eq!(
        filled,
        cache.entry_count(),
        "the request refilled the one chunk the round dropped"
    );
    assert_eq!(
        hits_after_stale + (filled - 1),
        cache.hit_count(),
        "the request served the chunk the write does not reach from memory and refilled the other"
    );

    // The refilled chunk is an entry, not a bypass: repeating the request serves every chunk
    // from memory and still answers the value written through B.
    let repeated = promql_range_points(&app, "sum(cache_probe)", "900", "1500", "60", "60").await;
    assert_eq!(overwritten, repeated, "the refilled answer is served again");
    assert_eq!(filled, cache.entry_count(), "the repeat filled nothing new");
    assert_eq!(
        hits_after_stale + (filled - 1) + filled,
        cache.hit_count(),
        "the repeat served each of the {filled} chunks from memory"
    );
}

#[apply(both_instances_cases)]
async fn test_sparse_primary_key_schema_validation(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();
    for columns in [
        "host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, val DOUBLE",
        "host BIGINT PRIMARY KEY, ts TIMESTAMP TIME INDEX, val DOUBLE",
        "ts TIMESTAMP TIME INDEX, val DOUBLE",
        "__table_id INT UNSIGNED NOT NULL, __tsid BIGINT UNSIGNED NOT NULL, ts TIMESTAMP TIME INDEX, PRIMARY KEY (__tsid, __table_id)",
    ] {
        let error = try_execute_sql(
            &instance,
            &format!("CREATE TABLE sparse_tags ({columns}) WITH ('primary_key_encoding'='sparse')"),
        )
        .await
        .unwrap_err();
        assert!(
            error
                .output_msg()
                .contains("sparse primary keys must start with (__table_id, __tsid)"),
            "{error:?}"
        );
    }

    // Reusing the name verifies that rejected creation did not persist the invalid schema.
    execute_sql(
        &instance,
        "CREATE TABLE sparse_tags (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, val DOUBLE)",
    )
    .await;
    execute_sql(&instance, "INSERT INTO sparse_tags VALUES ('a', 1000, 2.0)").await;
    let output = execute_sql(&instance, "SELECT COUNT(*) FROM sparse_tags").await;
    assert_eq!(
        output.data.pretty_print().await,
        "+----------+\n| count(*) |\n+----------+\n| 1        |\n+----------+"
    );
}

#[apply(both_instances_cases)]
async fn test_sparse_physical_metric_table_rejects_ordinary_insert(
    instance: Arc<dyn MockInstance>,
) {
    let instance = instance.frontend();
    execute_sql(
        &instance,
        "CREATE TABLE sparse_physical (ts TIMESTAMP TIME INDEX, val DOUBLE, host STRING PRIMARY KEY) \
         ENGINE = metric WITH ('physical_metric_table' = '', 'primary_key_encoding' = 'sparse')",
    )
    .await;

    let error = try_execute_sql(
        &instance,
        "INSERT INTO sparse_physical (ts, val, host) VALUES (1000, 1.0, 'a')",
    )
    .await
    .unwrap_err();
    assert_eq!(error.status_code(), StatusCode::Unsupported);
    assert!(
        error
            .output_msg()
            .contains("Write request to physical region is forbidden"),
        "{error:?}"
    );
}

#[apply(both_instances_cases)]
async fn test_sparse_reserved_key_round_trip(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();
    execute_sql(
        &instance,
        "CREATE TABLE sparse_reserved (__table_id INT UNSIGNED NOT NULL, __tsid BIGINT UNSIGNED NOT NULL, ts TIMESTAMP TIME INDEX, val DOUBLE, PRIMARY KEY (__table_id, __tsid)) WITH ('primary_key_encoding'='sparse')",
    )
    .await;
    execute_sql(
        &instance,
        "INSERT INTO sparse_reserved VALUES (1, 2, 1000, 3.0)",
    )
    .await;
    let output = execute_sql(
        &instance,
        "SELECT __table_id, __tsid, val FROM sparse_reserved",
    )
    .await;
    assert_eq!(
        output.data.pretty_print().await,
        "+------------+--------+-----+\n| __table_id | __tsid | val |\n+------------+--------+-----+\n| 1          | 2      | 3.0 |\n+------------+--------+-----+"
    );
}

#[apply(both_instances_cases)]
async fn test_create_database_and_insert_query(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let output = execute_sql(&instance, "create database test").await.data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    let output = execute_sql(
        &instance,
        r#"create table greptime.test.demo(
             host STRING,
             cpu DOUBLE,
             memory DOUBLE,
             ts timestamp,
             TIME INDEX(ts)
)"#,
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(
        &instance,
        r#"insert into test.demo(host, cpu, memory, ts) values
                           ('host1', 66.6, 1024, 1655276557000),
                           ('host2', 88.8,  333.3, 1655276558000)
                           "#,
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(2)));

    let query_output = execute_sql(&instance, "select ts from test.demo order by ts limit 1")
        .await
        .data;
    match query_output {
        OutputData::Stream(s) => {
            let batches = util::collect(s).await.unwrap();
            assert_eq!(1, batches[0].num_columns());
            let expected = Arc::new(TimestampMillisecondArray::from_iter_values(vec![
                1655276557000_i64,
            ])) as ArrayRef;
            assert_eq!(batches[0].column(0), &expected);
        }
        _ => unreachable!(),
    }
}

#[apply(both_instances_cases)]
async fn test_admin_discard_unflushed_data(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    execute_sql(
        &instance,
        r#"CREATE TABLE discard_unflushed_data_test (
            host STRING PRIMARY KEY,
            val DOUBLE,
            ts TIMESTAMP TIME INDEX
        ) ENGINE = mito"#,
    )
    .await;
    execute_sql(
        &instance,
        "INSERT INTO discard_unflushed_data_test VALUES ('persisted', 1, 1)",
    )
    .await;
    execute_sql(
        &instance,
        "ADMIN FLUSH_TABLE('discard_unflushed_data_test')",
    )
    .await;
    execute_sql(
        &instance,
        "INSERT INTO discard_unflushed_data_test VALUES ('unflushed', 2, 2)",
    )
    .await;

    let region_output = execute_sql(
        &instance,
        "SELECT greptime_partition_id FROM information_schema.partitions \
         WHERE table_name = 'discard_unflushed_data_test' LIMIT 1",
    )
    .await;
    let OutputData::Stream(stream) = region_output.data else {
        panic!("expected region id stream");
    };
    let batches = util::collect(stream).await.unwrap();
    let region_ids = batches[0].column(0);
    let region_ids = region_ids.as_any().downcast_ref::<UInt64Array>().unwrap();
    let region_id = region_ids.value(0);

    let admin_sql = format!("ADMIN discard_unflushed({region_id})");
    for _ in 0..2 {
        let output = execute_sql(&instance, &admin_sql).await;
        let OutputData::RecordBatches(batches) = output.data else {
            panic!("expected ADMIN result batches");
        };
        let result = batches.iter().next().unwrap().column(0);
        let result = result.as_any().downcast_ref::<UInt64Array>().unwrap();
        assert_eq!(0, result.value(0));
    }

    let output = execute_sql(
        &instance,
        "SELECT host, val FROM discard_unflushed_data_test ORDER BY host",
    )
    .await;
    assert_eq!(
        "+-----------+-----+\n\
         | host      | val |\n\
         +-----------+-----+\n\
         | persisted | 1.0 |\n\
         +-----------+-----+",
        output.data.pretty_print().await
    );

    assert!(
        try_execute_sql(&instance, &format!("SELECT discard_unflushed({region_id})"),)
            .await
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_distributed_scalar_latest_with_query_parallelism_below_regions() {
    common_telemetry::init_default_ut_logging();

    let distributed = crate::tests::create_distributed_instance(
        "test_distributed_scalar_latest_with_query_parallelism_below_regions",
    )
    .await;
    let frontend = distributed.frontend();

    execute_sql(
        &frontend,
        r#"
CREATE TABLE cpu (
    rack STRING NULL,
    os STRING NULL,
    usage_user BIGINT NULL,
    greptime_timestamp TIMESTAMP(9) NOT NULL,
    TIME INDEX (greptime_timestamp)
)
PARTITION ON COLUMNS (rack) (
    rack < '2',
    rack >= '2' AND rack < '4',
    rack >= '4' AND rack < '6',
    rack >= '6' AND rack < '8',
    rack >= '8'
)
ENGINE = mito
WITH (append_mode = 'true', sst_format = 'flat')
"#,
    )
    .await;

    execute_sql(
        &frontend,
        r#"
INSERT INTO cpu VALUES
    ('1', 'linux', 10, '2023-06-12 01:04:49'),
    ('1', 'linux', 15, '2023-06-12 01:04:50'),
    ('3', 'windows', 25, '2023-06-12 01:05:00'),
    ('5', 'mac', 30, '2023-06-12 01:03:00'),
    ('7', 'linux', 45, '2023-06-12 02:00:00'),
    ('2', 'linux', 20, '2023-06-12 01:04:51'),
    ('2', 'windows', 22, '2023-06-12 01:06:00'),
    ('4', 'mac', 12, '2023-06-12 00:59:00'),
    ('6', 'linux', 35, '2023-06-12 01:04:55'),
    ('8', 'windows', 50, '2023-06-12 02:10:00')
"#,
    )
    .await;

    let latest_sql = r#"
SELECT rack, os, greptime_timestamp
FROM cpu
WHERE greptime_timestamp = (
    SELECT greptime_timestamp
    FROM cpu
    ORDER BY greptime_timestamp DESC
    LIMIT 1
)
"#;

    let result = execute_sql_with_query_parallelism(&frontend, latest_sql, 1)
        .await
        .data
        .pretty_print()
        .await;
    assert_eq!(
        result,
        r#"+------+---------+---------------------+
| rack | os      | greptime_timestamp  |
+------+---------+---------------------+
| 8    | windows | 2023-06-12T02:10:00 |
+------+---------+---------------------+"#
    );

    let explain =
        execute_sql_with_query_parallelism(&frontend, &format!("EXPLAIN {latest_sql}"), 1)
            .await
            .data
            .pretty_print()
            .await;
    assert!(
        explain.contains("SortExec"),
        "query_parallelism=1 with five regions should insert SortExec below MergeSortExec; explain:\n{explain}"
    );
    assert!(
        explain.contains("MergeSortExec"),
        "query_parallelism=1 with five regions should keep the distributed merge stage stable; explain:\n{explain}"
    );
}

#[apply(both_instances_cases)]
async fn test_metric_logical_scan_tag_order(instance: Arc<dyn MockInstance>) {
    let frontend = instance.frontend();

    execute_sql(
        &frontend,
        r#"CREATE TABLE f04_scan_phy (
            host STRING PRIMARY KEY,
            val DOUBLE,
            ts TIMESTAMP TIME INDEX
        ) ENGINE = metric WITH (physical_metric_table = 'true')"#,
    )
    .await;
    execute_sql(
        &frontend,
        r#"CREATE TABLE f04_scan_logical (
            host STRING PRIMARY KEY,
            val DOUBLE,
            ts TIMESTAMP TIME INDEX
        ) ENGINE = metric WITH (on_physical_table = 'f04_scan_phy')"#,
    )
    .await;
    execute_sql(
        &frontend,
        "INSERT INTO f04_scan_logical (host, val, ts) VALUES \
         ('a', 1, 0), ('b', 2, 0), ('c', 3, 0), ('d', 4, 0), \
         ('e', 5, 0), ('f', 6, 0), ('g', 7, 0), ('h', 8, 0)",
    )
    .await;

    // The ordered rows are compared exactly as printed. Sorting them before
    // comparing (or comparing them unordered) would accept a scan that returns
    // the physical table's tag order instead of the requested `host` order.
    async fn ordered_rows(instance: &Arc<Instance>, sql: &str, parallelism: usize) -> String {
        execute_sql_with_query_parallelism(instance, sql, parallelism)
            .await
            .data
            .pretty_print()
            .await
    }

    let all_hosts = "\
+------+---------------------+-----+
| host | ts                  | val |
+------+---------------------+-----+
| a    | 1970-01-01T00:00:00 | 1.0 |
| b    | 1970-01-01T00:00:00 | 2.0 |
| c    | 1970-01-01T00:00:00 | 3.0 |
| d    | 1970-01-01T00:00:00 | 4.0 |
| e    | 1970-01-01T00:00:00 | 5.0 |
| f    | 1970-01-01T00:00:00 | 6.0 |
| g    | 1970-01-01T00:00:00 | 7.0 |
| h    | 1970-01-01T00:00:00 | 8.0 |
+------+---------------------+-----+";
    let first_three_hosts = "\
+------+---------------------+-----+
| host | ts                  | val |
+------+---------------------+-----+
| a    | 1970-01-01T00:00:00 | 1.0 |
| b    | 1970-01-01T00:00:00 | 2.0 |
| c    | 1970-01-01T00:00:00 | 3.0 |
+------+---------------------+-----+";

    // `host` is NOT NULL, so `NULLS FIRST` and the SQL default `NULLS LAST` return the same
    // rows. The `NULLS FIRST` queries spell out the ordering the scan used to claim, so the
    // optimizer may drop the sort and expose a wrong tag order; the `NULLS LAST` queries
    // keep the sort. Both are replayed in memory and after flushing the physical table.
    let mut mismatches = Vec::new();
    for flushed in [false, true] {
        if flushed {
            execute_sql(&frontend, "ADMIN FLUSH_TABLE('f04_scan_phy')").await;
        }
        for parallelism in [1, 4] {
            for (query, expected) in [
                (
                    "SELECT host, ts, val FROM f04_scan_logical ORDER BY host NULLS FIRST",
                    all_hosts,
                ),
                (
                    "SELECT host, ts, val FROM f04_scan_logical ORDER BY host NULLS FIRST LIMIT 3",
                    first_three_hosts,
                ),
                (
                    "SELECT host, ts, val FROM f04_scan_logical ORDER BY host NULLS LAST",
                    all_hosts,
                ),
                (
                    "SELECT host, ts, val FROM f04_scan_logical ORDER BY host NULLS LAST LIMIT 3",
                    first_three_hosts,
                ),
            ] {
                let actual = ordered_rows(&frontend, query, parallelism).await;
                if actual.trim() != expected.trim() {
                    mismatches.push(format!(
                        "query `{query}` with query_parallelism={parallelism} flushed={flushed} \
                         returned:\n{actual}"
                    ));
                }
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "logical metric table rows are not ordered by host, expected `a`..`h`:\n{}",
        mismatches.join("\n---\n")
    );
}

/// The uppercase tag `"A"` sorts before the physical `__table_id`/`__tsid` row key prefix
/// by name, but it is not a prefix of the row key. A scan that claims it as ordering or
/// partitioning lets the optimizer skip the sort or the repartition the query needs, so the
/// per-host count comes back split across scan partitions in physical tsid order.
#[apply(both_instances_cases)]
async fn test_metric_logical_scan_uppercase_tag_order(instance: Arc<dyn MockInstance>) {
    let frontend = instance.frontend();

    execute_sql(
        &frontend,
        r#"CREATE TABLE f04_upper_phy (
            "A" STRING,
            marker STRING,
            val DOUBLE,
            ts TIMESTAMP TIME INDEX,
            PRIMARY KEY ("A", marker)
        ) ENGINE = metric WITH (physical_metric_table = 'true')"#,
    )
    .await;
    execute_sql(
        &frontend,
        r#"CREATE TABLE f04_upper_logical (
            "A" STRING,
            marker STRING,
            val DOUBLE,
            ts TIMESTAMP TIME INDEX,
            PRIMARY KEY ("A", marker)
        ) ENGINE = metric WITH (on_physical_table = 'f04_upper_phy')"#,
    )
    .await;

    // 8 hosts x 4 markers x 2 timestamps = 64 rows. Every host spans four series, so a count
    // computed per scan partition would return several rows per host with partial counts.
    let mut rows = Vec::with_capacity(64);
    for host in 0..8 {
        for marker in ["a", "b", "c", "d"] {
            for ts in [1000, 2000] {
                rows.push(format!("('h{host}', '{marker}', {host}, {ts})"));
            }
        }
    }
    execute_sql(
        &frontend,
        &format!(
            "INSERT INTO f04_upper_logical (\"A\", marker, val, ts) VALUES {}",
            rows.join(", ")
        ),
    )
    .await;

    let expected = "\
+----+---+
| A  | n |
+----+---+
| h0 | 8 |
| h1 | 8 |
| h2 | 8 |
| h3 | 8 |
| h4 | 8 |
| h5 | 8 |
| h6 | 8 |
| h7 | 8 |
+----+---+";

    // The rows are compared exactly as printed: sorting them before comparing would accept
    // a wrong count or a wrong row order. `NULLS FIRST` spells out the ordering the scan
    // used to claim, so the optimizer may drop the sort; the default `NULLS LAST` keeps it
    // and a failure there can only come from a wrong partitioning claim. Both orders are
    // replayed in memory and after flushing the physical table.
    let queries = [
        "SELECT \"A\", count(*) AS n FROM f04_upper_logical GROUP BY \"A\" ORDER BY \"A\"",
        "SELECT \"A\", count(*) AS n FROM f04_upper_logical GROUP BY \"A\" ORDER BY \"A\" NULLS FIRST",
    ];

    let mut mismatches = Vec::new();
    for flushed in [false, true] {
        if flushed {
            execute_sql(&frontend, "ADMIN FLUSH_TABLE('f04_upper_phy')").await;
        }
        for parallelism in [1, 4] {
            for query in queries {
                let actual = execute_sql_with_query_parallelism(&frontend, query, parallelism)
                    .await
                    .data
                    .pretty_print()
                    .await;
                if actual.trim() != expected.trim() {
                    mismatches.push(format!(
                        "query `{query}` with query_parallelism={parallelism} flushed={flushed} \
                         returned:\n{actual}"
                    ));
                }
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "logical metric table must return one row of eight per host in `A` order:\n{}",
        mismatches.join("\n---\n")
    );
}

/// The small shape of the same problem: four rows and two groups. Each host has two series,
/// so the count must not be computed per scan partition, and `ORDER BY "A"` pins the exact
/// row order at query_parallelism 4 as well as at 1.
#[apply(both_instances_cases)]
async fn test_metric_logical_scan_small_group_count(instance: Arc<dyn MockInstance>) {
    let frontend = instance.frontend();

    execute_sql(
        &frontend,
        r#"CREATE TABLE f04_upper_min_phy (
            "A" STRING,
            marker STRING,
            val DOUBLE,
            ts TIMESTAMP TIME INDEX,
            PRIMARY KEY ("A", marker)
        ) ENGINE = metric WITH (physical_metric_table = 'true')"#,
    )
    .await;
    execute_sql(
        &frontend,
        r#"CREATE TABLE f04_upper_min_logical (
            "A" STRING,
            marker STRING,
            val DOUBLE,
            ts TIMESTAMP TIME INDEX,
            PRIMARY KEY ("A", marker)
        ) ENGINE = metric WITH (on_physical_table = 'f04_upper_min_phy')"#,
    )
    .await;
    execute_sql(
        &frontend,
        "INSERT INTO f04_upper_min_logical (\"A\", marker, val, ts) VALUES \
         ('h0', 'a', 1, 1000), ('h0', 'b', 2, 1000), \
         ('h1', 'a', 3, 1000), ('h1', 'b', 4, 1000)",
    )
    .await;

    let expected = "\
+----+---+
| A  | n |
+----+---+
| h0 | 2 |
| h1 | 2 |
+----+---+";
    // `NULLS FIRST` spells out the ordering the scan used to claim and is replayed next to
    // the default `NULLS LAST` order, in memory and after flushing the physical table.
    let queries = [
        "SELECT \"A\", count(*) AS n FROM f04_upper_min_logical GROUP BY \"A\" ORDER BY \"A\"",
        "SELECT \"A\", count(*) AS n FROM f04_upper_min_logical GROUP BY \"A\" ORDER BY \"A\" NULLS FIRST",
    ];

    let mut mismatches = Vec::new();
    for flushed in [false, true] {
        if flushed {
            execute_sql(&frontend, "ADMIN FLUSH_TABLE('f04_upper_min_phy')").await;
        }
        for parallelism in [1, 4] {
            for query in queries {
                let actual = execute_sql_with_query_parallelism(&frontend, query, parallelism)
                    .await
                    .data
                    .pretty_print()
                    .await;
                if actual.trim() != expected.trim() {
                    mismatches.push(format!(
                        "query `{query}` with query_parallelism={parallelism} flushed={flushed} \
                         returned:\n{actual}"
                    ));
                }
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "small logical metric grouping must return [h0, 2] and [h1, 2]:\n{}",
        mismatches.join("\n---\n")
    );
}

#[apply(both_instances_cases)]
async fn test_partitioned_merge_scan_left_join_repartitions(instance: Arc<dyn MockInstance>) {
    let frontend = instance.frontend();
    execute_sql(
        &frontend,
        r#"
CREATE TABLE join_repro (
    k STRING,
    kind STRING,
    v DOUBLE,
    ts TIMESTAMP NOT NULL,
    TIME INDEX (ts)
)
PARTITION ON COLUMNS (k) (
    k < '1',
    k >= '1' AND k < '2',
    k >= '2' AND k < '3',
    k >= '3' AND k < '4',
    k >= '4' AND k < '5',
    k >= '5' AND k < '6',
    k >= '6' AND k < '7',
    k >= '7' AND k < '8',
    k >= '8' AND k < '9',
    k >= '9' AND k < 'a',
    k >= 'a' AND k < 'b',
    k >= 'b' AND k < 'c',
    k >= 'c' AND k < 'd',
    k >= 'd' AND k < 'e',
    k >= 'e' AND k < 'f',
    k >= 'f'
)
ENGINE = mito
WITH (append_mode = 'true')
"#,
    )
    .await;

    let mut rows = Vec::new();
    for key in [
        '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e', 'f', 'z',
    ] {
        rows.push(format!("('{key}', 'root', 1.0, '2024-01-01 00:00:00')"));
        if key != 'z' {
            for _ in 0..3 {
                rows.push(format!("('{key}', 'child', 1.0, '2024-01-01 00:00:00')"));
            }
        }
    }
    execute_sql(
        &frontend,
        &format!("INSERT INTO join_repro VALUES {}", rows.join(",")),
    )
    .await;

    let aggregate_sql = r#"SELECT count(*) roots, count(c.n) roots_with_children, sum(c.n) children
FROM (SELECT k FROM join_repro WHERE kind = 'root') r
LEFT JOIN (SELECT k, count(*) n FROM join_repro WHERE kind = 'child' GROUP BY k) c ON c.k = r.k"#;
    for parallelism in [16, 8] {
        let output = execute_sql_with_query_parallelism(&frontend, aggregate_sql, parallelism)
            .await
            .data
            .pretty_print()
            .await;
        assert_eq!(
            output,
            "+-------+---------------------+----------+\n| roots | roots_with_children | children |\n+-------+---------------------+----------+\n| 17    | 16                  | 48       |\n+-------+---------------------+----------+"
        );

        let explain = execute_sql_with_query_parallelism(
            &frontend,
            &format!("EXPLAIN {aggregate_sql}"),
            parallelism,
        )
        .await
        .data
        .pretty_print()
        .await;
        assert!(
            explain.contains("HashJoinExec: mode=Partitioned"),
            "query_parallelism={parallelism} should use a partitioned hash join; explain:\n{explain}"
        );
        assert!(
            explain.contains("RepartitionExec: partitioning=Hash([k@0]"),
            "query_parallelism={parallelism} should repartition on the join key; explain:\n{explain}"
        );

        let ordered_sql = r#"SELECT r.k, c.n
FROM (SELECT k FROM join_repro WHERE kind = 'root') r
LEFT JOIN (SELECT k, count(*) n FROM join_repro WHERE kind = 'child' GROUP BY k) c ON c.k = r.k
ORDER BY r.k"#;
        let ordered = execute_sql_with_query_parallelism(&frontend, ordered_sql, parallelism)
            .await
            .data
            .pretty_print()
            .await;
        assert_eq!(
            ordered,
            r#"+---+---+
| k | n |
+---+---+
| 0 | 3 |
| 1 | 3 |
| 2 | 3 |
| 3 | 3 |
| 4 | 3 |
| 5 | 3 |
| 6 | 3 |
| 7 | 3 |
| 8 | 3 |
| 9 | 3 |
| a | 3 |
| b | 3 |
| c | 3 |
| d | 3 |
| e | 3 |
| f | 3 |
| z |   |
+---+---+"#
        );

        let pruned_sql = r#"SELECT count(*) roots, count(c.n) roots_with_children, sum(c.n) children
FROM (SELECT k FROM join_repro WHERE kind = 'root' AND k >= '1' AND k < '9') r
LEFT JOIN (SELECT k, count(*) n FROM join_repro WHERE kind = 'child' AND k < '8' GROUP BY k) c ON c.k = r.k"#;
        let pruned = execute_sql_with_query_parallelism(&frontend, pruned_sql, parallelism)
            .await
            .data
            .pretty_print()
            .await;
        assert_eq!(
            pruned,
            "+-------+---------------------+----------+\n| roots | roots_with_children | children |\n+-------+---------------------+----------+\n| 8     | 7                   | 21       |\n+-------+---------------------+----------+"
        );

        let pruned_explain = execute_sql_with_query_parallelism(
            &frontend,
            &format!("EXPLAIN {pruned_sql}"),
            parallelism,
        )
        .await
        .data
        .pretty_print()
        .await;
        assert!(
            pruned_explain.contains("HashJoinExec: mode=Partitioned"),
            "query_parallelism={parallelism} pruned join should remain partitioned; explain:\n{pruned_explain}"
        );
        let hash_repartition_lines = pruned_explain
            .lines()
            .filter(|line| line.contains("RepartitionExec: partitioning=Hash([k@0]"))
            .count();
        assert_eq!(
            hash_repartition_lines, 2,
            "query_parallelism={parallelism} pruned join should repartition both inputs on k; explain:\n{pruned_explain}"
        );
    }
}

/// Regression test for `MatchesConstantTermOptimizer` dropping `FilterExec`'s `fetch`.
///
/// On a single-partition plan the `LIMIT` is enforced by the `fetch` that the physical
/// `LimitPushdown` rule leaves on the `FilterExec`, so a rule rebuilding that `FilterExec`
/// has to carry the `fetch` over. While it does not, the limit is silently lifted for
/// `matches_term` filters and
/// `SELECT count(*) FROM (SELECT ts, msg FROM t WHERE matches_term(msg, 'foo') LIMIT 1) s`
/// returns the number of matching rows (2) instead of 1.
///
/// `query_parallelism=4` is expected to stay correct, because the limit is then materialized
/// above the scan instead of being delegated to the `FilterExec`; the test pins down that
/// contrast. The metric-engine logical table covers the same filter on a shared physical
/// region.
///
/// Both matching rows share `ts` and `msg`, so the limited output does not depend on the
/// order in which the scan returns them.
#[apply(both_instances_cases)]
async fn test_matches_term_subquery_limit_count(instance: Arc<dyn MockInstance>) {
    let frontend = instance.frontend();

    execute_sql(
        &frontend,
        r#"
CREATE TABLE f07_mito_msgs (
    ts TIMESTAMP TIME INDEX,
    host STRING PRIMARY KEY,
    msg STRING,
    val DOUBLE
)
ENGINE = mito
"#,
    )
    .await;
    execute_sql(
        &frontend,
        r#"INSERT INTO f07_mito_msgs (ts, host, msg, val) VALUES
    (0, 'host1', 'foo bar', 1.0),
    (0, 'host2', 'foo bar', 2.0),
    (0, 'host3', 'other baz', 3.0)"#,
    )
    .await;

    execute_sql(
        &frontend,
        r#"
CREATE TABLE f07_metric_phy (
    ts TIMESTAMP TIME INDEX,
    val DOUBLE,
    host STRING,
    msg STRING,
    PRIMARY KEY (host, msg)
)
ENGINE = metric
WITH ('physical_metric_table' = '')
"#,
    )
    .await;
    execute_sql(
        &frontend,
        r#"
CREATE TABLE f07_metric_msgs (
    ts TIMESTAMP TIME INDEX,
    val DOUBLE,
    host STRING,
    msg STRING,
    PRIMARY KEY (host, msg)
)
ENGINE = metric
WITH ('on_physical_table' = 'f07_metric_phy')
"#,
    )
    .await;
    execute_sql(
        &frontend,
        r#"INSERT INTO f07_metric_msgs (ts, host, msg, val) VALUES
    (0, 'host1', 'foo bar', 1.0),
    (0, 'host2', 'foo bar', 2.0),
    (0, 'host3', 'other baz', 3.0)"#,
    )
    .await;

    for table in ["f07_mito_msgs", "f07_metric_msgs"] {
        let limited = format!("SELECT ts, msg FROM {table} WHERE matches_term(msg, 'foo') LIMIT 1");
        let count = format!("SELECT count(*) FROM ({limited}) s");

        let limit_rows = execute_sql_with_query_parallelism(&frontend, &limited, 1)
            .await
            .data
            .pretty_print()
            .await;
        assert_eq!(
            limit_rows,
            r#"+---------------------+---------+
| ts                  | msg     |
+---------------------+---------+
| 1970-01-01T00:00:00 | foo bar |
+---------------------+---------+"#,
            "query_parallelism=1: `{limited}` must return exactly the single limited row"
        );

        for parallelism in [1, 4] {
            let count_rows = execute_sql_with_query_parallelism(&frontend, &count, parallelism)
                .await
                .data
                .pretty_print()
                .await;
            assert_eq!(
                count_rows,
                r#"+----------+
| count(*) |
+----------+
| 1        |
+----------+"#,
                "query_parallelism={parallelism}: the LIMIT 1 of the subquery must cap `{count}` to one row"
            );
        }
    }
}

#[apply(both_instances_cases)]
async fn test_partitioned_merge_scan_semi_join_repartitions(instance: Arc<dyn MockInstance>) {
    let frontend = instance.frontend();
    execute_sql(
        &frontend,
        r#"
CREATE TABLE semi_join_repro (
    ts TIMESTAMP TIME INDEX,
    key_id INT,
    is_match BOOLEAN,
    PRIMARY KEY (key_id)
)
PARTITION ON COLUMNS (key_id) (
    key_id < 10,
    key_id >= 10 AND key_id < 20,
    key_id >= 20 AND key_id < 30,
    key_id >= 30
)
ENGINE = mito
"#,
    )
    .await;
    execute_sql(
        &frontend,
        r#"INSERT INTO semi_join_repro VALUES
('2026-10-09 00:00:00', 1, false),
('2026-10-09 00:00:01', 1, true),
('2026-10-09 00:00:00', 11, false),
('2026-10-09 00:00:01', 11, true),
('2026-10-09 00:00:00', 21, false),
('2026-10-09 00:00:01', 21, true),
('2026-10-09 00:00:00', 31, false),
('2026-10-09 00:00:01', 31, true)"#,
    )
    .await;

    let query = r#"SELECT t.key_id, MIN(t.ts) AS first_ts
FROM semi_join_repro t
WHERE t.key_id IN (
    SELECT s.key_id FROM semi_join_repro s WHERE s.is_match = true
)
GROUP BY t.key_id
ORDER BY t.key_id"#;
    let mut query_ctx = QueryContext::with_db_name(None);
    query_ctx.set_extension(QUERY_PARALLELISM_HINT, "2");
    query_ctx.set_extension(QUERY_ENABLE_REMOTE_DYNAMIC_FILTER_PUSHDOWN, "true");
    let query_ctx = Arc::new(query_ctx);
    let output = execute_sql_with(&frontend, query, query_ctx.clone())
        .await
        .data
        .pretty_print()
        .await;
    let expected = r#"+--------+---------------------+
| key_id | first_ts            |
+--------+---------------------+
| 1      | 2026-10-09T00:00:00 |
| 11     | 2026-10-09T00:00:00 |
| 21     | 2026-10-09T00:00:00 |
| 31     | 2026-10-09T00:00:00 |
+--------+---------------------+"#;
    assert_eq!(output, expected);

    let explain = execute_sql_with(&frontend, &format!("EXPLAIN {query}"), query_ctx.clone())
        .await
        .data
        .pretty_print()
        .await;
    assert!(
        explain.contains("HashJoinExec: mode=Partitioned, join_type=LeftSemi"),
        "parallel IN query should use a partitioned left-semi join; explain:\n{explain}"
    );
    assert!(
        explain.contains("RepartitionExec: partitioning=Hash([key_id@1], 2)")
            && explain.contains("RepartitionExec: partitioning=Hash([key_id@0], 2)"),
        "parallel left-semi join should repartition both inputs on key_id; explain:\n{explain}"
    );

    let analyze_explain = execute_sql_with(
        &frontend,
        &format!("EXPLAIN ANALYZE VERBOSE {query}"),
        query_ctx.clone(),
    )
    .await
    .data
    .pretty_print()
    .await;
    let has_remote_dyn_filter = |explain: &str| {
        explain.lines().any(|line| {
            line.contains("SeqScan: region=")
                && line.contains("\"dyn_filters\"")
                && line.contains("DynamicFilter")
        })
    };
    assert!(
        has_remote_dyn_filter(&analyze_explain),
        "expected remote region SeqScan dyn_filters to include DynamicFilter; explain:\n{analyze_explain}"
    );

    let mut query_ctx_without_rdf = QueryContext::with_db_name(None);
    query_ctx_without_rdf.set_extension(QUERY_PARALLELISM_HINT, "2");
    query_ctx_without_rdf.set_extension(QUERY_ENABLE_REMOTE_DYNAMIC_FILTER_PUSHDOWN, "false");
    let query_ctx_without_rdf = Arc::new(query_ctx_without_rdf);
    let output_without_rdf = execute_sql_with(&frontend, query, query_ctx_without_rdf.clone())
        .await
        .data
        .pretty_print()
        .await;
    assert_eq!(output_without_rdf, expected);

    let analyze_explain_without_rdf = execute_sql_with(
        &frontend,
        &format!("EXPLAIN ANALYZE VERBOSE {query}"),
        query_ctx_without_rdf,
    )
    .await
    .data
    .pretty_print()
    .await;
    assert!(
        !analyze_explain_without_rdf
            .lines()
            .any(|line| line.contains("SeqScan: region=") && line.contains("\"dyn_filters\"")),
        "expected no region SeqScan dyn_filters line when remote dynamic filter pushdown is disabled; explain:\n{analyze_explain_without_rdf}"
    );
}

/// Sorting by `CAST(ts AS TIMESTAMP(0))` must not be optimized as if it were sorting by the
/// (millisecond) time index column.
///
/// The windowed sort rule still recognizes the cast as the time index column, but the working
/// ranges it derives from the region scan's `PartitionRange`s stay in the unit of the table's time
/// index (millisecond here). `PartSortExec` projects those ranges onto the unit of the sort column
/// while `WindowedSortExec` does not, so sorted runs (second) are checked against working ranges
/// (millisecond) and the range invariant trips with
/// "Current batch have data on the left side of working range, something is very wrong".
///
/// The two rows are 1000 seconds apart, so casting the millisecond time index to second precision
/// truncates sub-second parts and collapses the first row onto second 0, which is before the start
/// of the region's time range.
///
/// `to_timestamp_seconds(ts)` casts the time index to second precision *inside* the function, so it
/// has to be rejected exactly like the cast in the plan; the cast is just not visible as a
/// `CastExpr`. `to_timestamp_millis(ts)` keeps the values of the millisecond time index and is used
/// as the value-preserving control.
#[apply(standalone_instance_case)]
async fn test_windowed_sort_sort_column_cast_time_unit_mismatch(instance: Arc<dyn MockInstance>) {
    let frontend = instance.frontend();

    execute_sql(
        &frontend,
        r#"CREATE TABLE f05_mito_wc (
            ts TIMESTAMP(3) TIME INDEX,
            host STRING PRIMARY KEY,
            val DOUBLE
        ) ENGINE = mito"#,
    )
    .await;

    // The metric engine flavor only creates its physical table explicitly; rows are written to and
    // read from the logical table built on it.
    execute_sql(
        &frontend,
        r#"CREATE TABLE f05_metric_phy (
            ts TIMESTAMP(3) TIME INDEX,
            host STRING PRIMARY KEY,
            val DOUBLE
        ) ENGINE = metric WITH ('physical_metric_table' = '')"#,
    )
    .await;
    execute_sql(
        &frontend,
        r#"CREATE TABLE f05_metric_wc (
            ts TIMESTAMP(3) TIME INDEX,
            host STRING PRIMARY KEY,
            val DOUBLE
        ) ENGINE = metric WITH ('on_physical_table' = 'f05_metric_phy')"#,
    )
    .await;

    let rows_by_time_index = r#"+-------------------------+------+
| ts                      | host |
+-------------------------+------+
| 1970-01-01T00:00:00.001 | a    |
| 1970-01-01T00:16:40.001 | b    |
+-------------------------+------+"#;
    let rows_by_cast = r#"+---------------------+------+
| t                   | host |
+---------------------+------+
| 1970-01-01T00:00:00 | a    |
| 1970-01-01T00:16:40 | b    |
+---------------------+------+"#;
    // `ORDER BY t DESC` returns the same rows in the opposite order; without distinct cast values
    // the two rows tie and this expectation would be vacuous. `rows_by_cast` is an ascending
    // fixture, so the descending query needs its own.
    let rows_by_cast_desc = r#"+---------------------+------+
| t                   | host |
+---------------------+------+
| 1970-01-01T00:16:40 | b    |
| 1970-01-01T00:00:00 | a    |
+---------------------+------+"#;

    // `to_timestamp_seconds` casts the millisecond time index to second precision inside the
    // function, so it returns the same rows as the direct cast above (the function is registered
    // without a session time zone, so its result stays a naive timestamp).
    let rows_by_seconds_wrapper = rows_by_cast;
    let rows_by_seconds_wrapper_desc = rows_by_cast_desc;
    // `to_timestamp_millis` keeps the values of the millisecond time index, so the control below
    // returns the same rows as sorting by the time index itself, only under the `t` alias.
    let rows_by_millis_wrapper = r#"+-------------------------+------+
| t                       | host |
+-------------------------+------+
| 1970-01-01T00:00:00.001 | a    |
| 1970-01-01T00:16:40.001 | b    |
+-------------------------+------+"#;

    for table in ["f05_mito_wc", "f05_metric_wc"] {
        let output = execute_sql(
            &frontend,
            &format!("INSERT INTO {table} (ts, host, val) VALUES (1, 'a', 1), (1000001, 'b', 2)"),
        )
        .await
        .data;
        assert!(matches!(output, OutputData::AffectedRows(2)), "{table}");

        // Controls: sorting by the time index itself, applying a fetch, or sorting by the cast
        // together with another column all keep working.
        let output = execute_sql(
            &frontend,
            &format!("SELECT ts, host FROM {table} ORDER BY ts"),
        )
        .await
        .data;
        check_output_stream(output, rows_by_time_index).await;

        let output = execute_sql(
            &frontend,
            &format!("SELECT to_timestamp_millis(ts) AS t, host FROM {table} ORDER BY t"),
        )
        .await
        .data;
        check_output_stream(output, rows_by_millis_wrapper).await;

        let output = execute_sql(
            &frontend,
            &format!("SELECT CAST(ts AS TIMESTAMP(0)) AS t, host FROM {table} ORDER BY t LIMIT 10"),
        )
        .await
        .data;
        check_output_stream(output, rows_by_cast).await;

        let output = execute_sql(
            &frontend,
            &format!("SELECT CAST(ts AS TIMESTAMP(0)) AS t, host FROM {table} ORDER BY t, host"),
        )
        .await
        .data;
        check_output_stream(output, rows_by_cast).await;
    }

    // Ordering by the cast or a function wrapper that casts inside the function returns the same
    // rows as the controls above.
    for table in ["f05_mito_wc", "f05_metric_wc"] {
        for parallelism in [1, 4] {
            for (sql, expected) in [
                (
                    format!("SELECT CAST(ts AS TIMESTAMP(0)) AS t, host FROM {table} ORDER BY t"),
                    rows_by_cast,
                ),
                (
                    format!(
                        "SELECT CAST(ts AS TIMESTAMP(0)) AS t, host FROM {table} ORDER BY t DESC"
                    ),
                    rows_by_cast_desc,
                ),
                (
                    format!("SELECT to_timestamp_seconds(ts) AS t, host FROM {table} ORDER BY t"),
                    rows_by_seconds_wrapper,
                ),
                (
                    format!(
                        "SELECT to_timestamp_seconds(ts) AS t, host FROM {table} ORDER BY t DESC"
                    ),
                    rows_by_seconds_wrapper_desc,
                ),
            ] {
                let output = execute_sql_with_query_parallelism(&frontend, &sql, parallelism)
                    .await
                    .data;
                check_output_stream(output, expected).await;
            }
        }
    }
}

#[apply(both_instances_cases)]
async fn test_show_create_table(instance: Arc<dyn MockInstance>) {
    let frontend = instance.frontend();
    let sql = if instance.is_distributed_mode() {
        r#"create table demo(
    n INT PRIMARY KEY,
    ts timestamp,
    TIME INDEX(ts)
)
PARTITION ON COLUMNS (n) (
    n < 1,
    n >= 1 AND n < 10,
    n >= 10 AND n < 100,
    n >= 100
)"#
    } else {
        r#"create table demo(
    host STRING,
    cpu DOUBLE,
    memory DOUBLE,
    ts timestamp,
    TIME INDEX(ts)
)"#
    };
    let output = execute_sql(&frontend, sql).await.data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(&frontend, "show create table demo").await.data;

    let expected = if instance.is_distributed_mode() {
        r#"+-------+-------------------------------------+
| Table | Create Table                        |
+-------+-------------------------------------+
| demo  | CREATE TABLE IF NOT EXISTS "demo" ( |
|       |   "n" INT NULL,                     |
|       |   "ts" TIMESTAMP(3) NOT NULL,       |
|       |   TIME INDEX ("ts"),                |
|       |   PRIMARY KEY ("n")                 |
|       | )                                   |
|       | PARTITION ON COLUMNS ("n") (        |
|       |   "n" < 1,                          |
|       |   "n" >= 1 AND "n" < 10,            |
|       |   "n" >= 10 AND "n" < 100,          |
|       |   "n" >= 100                        |
|       | )                                   |
|       | ENGINE=mito                         |
|       |                                     |
+-------+-------------------------------------+"#
    } else {
        r#"+-------+-------------------------------------+
| Table | Create Table                        |
+-------+-------------------------------------+
| demo  | CREATE TABLE IF NOT EXISTS "demo" ( |
|       |   "host" STRING NULL,               |
|       |   "cpu" DOUBLE NULL,                |
|       |   "memory" DOUBLE NULL,             |
|       |   "ts" TIMESTAMP(3) NOT NULL,       |
|       |   TIME INDEX ("ts")                 |
|       | )                                   |
|       |                                     |
|       | ENGINE=mito                         |
|       |                                     |
+-------+-------------------------------------+"#
    };

    check_output_stream(output, expected).await;
}

#[apply(both_instances_cases)]
async fn test_database_ingest_rate_limit_not_inherited(instance: Arc<dyn MockInstance>) {
    let frontend = instance.frontend();
    execute_sql(
        &frontend,
        "CREATE DATABASE limited WITH ('ingest_rows_rate_limit'='1000', 'skip_wal'='true')",
    )
    .await;
    let ctx = Arc::new(QueryContext::with(DEFAULT_CATALOG_NAME, "limited"));

    for (name, sql) in [
        ("source", "CREATE TABLE source (ts TIMESTAMP TIME INDEX)"),
        ("copy", "CREATE TABLE copy LIKE source"),
    ] {
        execute_sql_with(&frontend, sql, ctx.clone()).await;
        let table = frontend
            .catalog_manager()
            .table(DEFAULT_CATALOG_NAME, "limited", name, None)
            .await
            .unwrap()
            .unwrap();
        let options = &table.table_info().meta.options;
        assert!(!options.extra_options.contains_key("ingest_rows_rate_limit"));
        assert!(options.skip_wal);

        let output =
            execute_sql_with(&frontend, &format!("SHOW CREATE TABLE {name}"), ctx.clone()).await;
        let OutputData::RecordBatches(batches) = output.data else {
            unreachable!()
        };
        let batch = batches.iter().next().unwrap();
        let ddl = batch
            .column_by_name("Create Table")
            .unwrap()
            .as_string::<i32>()
            .value(0);
        assert!(!ddl.contains("ingest_rows_rate_limit"));
        execute_sql_with(&frontend, &format!("DROP TABLE {name}"), ctx.clone()).await;
        execute_sql_with(&frontend, ddl, ctx.clone()).await;
    }

    let output = execute_sql(&frontend, "SHOW CREATE DATABASE limited").await;
    assert!(
        output
            .data
            .pretty_print()
            .await
            .contains("ingest_rows_rate_limit")
    );
}

#[apply(standalone_instance_case)]
async fn test_extra_external_table_options(instance: Arc<dyn MockInstance>) {
    let frontend = instance.frontend();
    let format = "json";
    let location = find_testing_resource("/tests/data/json/various_type.json");
    let table_name = "various_type_json_with_schema";
    let sql = &format!(
        r#"CREATE EXTERNAL TABLE {table_name} (
            ts TIMESTAMP TIME INDEX DEFAULT 0,
            a BIGINT NULL,
            b DOUBLE NULL,
            c BOOLEAN NULL,
            d STRING NULL,
            e TIMESTAMP(0) NULL,
            f DOUBLE NULL,
            g TIMESTAMP(0) NULL,
          ) WITH (foo='bar', location='{location}', format='{format}');"#,
    );

    let result = try_execute_sql(&frontend, sql).await;
    let err = result.unwrap_err();
    assert!(matches!(
        unwrap_frontend_error(&err),
        Error::ParseSql { .. }
    ));
}

#[apply(standalone_instance_case)]
async fn test_show_create_external_table(instance: Arc<dyn MockInstance>) {
    unsafe {
        std::env::set_var("TZ", "UTC");
    }

    let fe_instance = instance.frontend();
    let format = "csv";
    let location = find_testing_resource("/tests/data/csv/various_type.csv");
    let table_name = "various_type_csv";

    let output = execute_sql(
        &fe_instance,
        &format!(
            r#"create external table {table_name} with (location='{location}', format='{format}');"#,
        ),
    )
    .await.data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(&fe_instance, &format!("show create table {table_name};"))
        .await
        .data;

    let OutputData::RecordBatches(record_batches) = output else {
        unreachable!()
    };

    // We can't directly test `show create table` by check_output_stream because the location name length depends on the current filesystem.
    let record_batches = record_batches.iter().collect::<Vec<_>>();
    let column = record_batches[0].column_by_name("Create Table").unwrap();
    let column = column.as_string::<i32>();
    let actual = column.value(0);
    let expect = format!(
        r#"CREATE EXTERNAL TABLE IF NOT EXISTS "various_type_csv" (
  "c_int" BIGINT NULL,
  "c_float" DOUBLE NULL,
  "c_string" DOUBLE NULL,
  "c_bool" BOOLEAN NULL,
  "c_date" DATE NULL,
  "c_datetime" TIMESTAMP(0) NULL,
  "greptime_timestamp" TIMESTAMP(3) NOT NULL DEFAULT '1970-01-01 00:00:00+0000',
  TIME INDEX ("greptime_timestamp")
)

ENGINE=file
WITH(
  format = 'csv',
  location = '{location}'
)"#
    );
    assert_eq!(actual.to_string(), expect);
}

#[apply(both_instances_cases)]
async fn test_issue477_same_table_name_in_different_databases(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    // Create database a and b
    let output = execute_sql(&instance, "create database a").await.data;
    assert!(matches!(output, OutputData::AffectedRows(1)));
    let output = execute_sql(&instance, "create database b").await.data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    // Create table a.demo and b.demo
    let output = execute_sql(
        &instance,
        r#"create table a.demo(
             host STRING,
             ts timestamp,
             TIME INDEX(ts)
)"#,
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(
        &instance,
        r#"create table b.demo(
             host STRING,
             ts timestamp,
             TIME INDEX(ts)
)"#,
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    // Insert different data into a.demo and b.demo
    let output = execute_sql(
        &instance,
        r#"insert into a.demo(host, ts) values
                           ('host1', 1655276557000)
                           "#,
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(1)));
    let output = execute_sql(
        &instance,
        r#"insert into b.demo(host, ts) values
                           ('host2',1655276558000)
                           "#,
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    // Query data and assert
    assert_query_result(
        &instance,
        "select host,ts from a.demo order by ts limit 1",
        1655276557000,
        "host1",
    )
    .await;

    assert_query_result(
        &instance,
        "select host,ts from b.demo order by ts",
        1655276558000,
        "host2",
    )
    .await;
}

async fn assert_query_result(instance: &Arc<Instance>, sql: &str, ts: i64, host: &str) {
    let query_output = execute_sql(instance, sql).await.data;
    match query_output {
        OutputData::Stream(s) => {
            let batches = util::collect(s).await.unwrap();
            // let columns = batches[0].df_recordbatch.columns();
            assert_eq!(2, batches[0].num_columns());
            let expected = vec![
                Arc::new(StringArray::from_iter_values(vec![host])) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from_iter_values(vec![ts])) as ArrayRef,
            ];
            assert_eq!(batches[0].columns(), &expected);
        }
        _ => unreachable!(),
    }
}

#[apply(both_instances_cases)]
async fn test_execute_insert(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    // create table
    assert!(matches!(
        execute_sql(
            &instance,
            "create table demo(host string, cpu double, memory double, ts timestamp time index);",
        )
        .await
        .data,
        OutputData::AffectedRows(0)
    ));

    let output = execute_sql(
        &instance,
        r#"insert into demo(host, cpu, memory, ts) values
                           ('host1', 66.6, 1024, 1655276557000),
                           ('host2', 88.8,  333.3, 1655276558000)
                           "#,
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(2)));
}

#[apply(both_instances_cases)]
async fn test_execute_insert_by_select(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    // create table
    assert!(matches!(
        execute_sql(
            &instance,
            "create table demo1(host string, cpu double, memory double, ts timestamp time index);",
        )
        .await
        .data,
        OutputData::AffectedRows(0)
    ));
    assert!(matches!(
        execute_sql(
            &instance,
            "create table demo2(host string, cpu double, memory double, ts timestamp time index);",
        )
        .await
        .data,
        OutputData::AffectedRows(0)
    ));

    let output = execute_sql(
        &instance,
        r#"insert into demo1(host, cpu, memory, ts) values
                           ('host1', 66.6, 1024, 1655276557000),
                           ('host2', 88.8,  333.3, 1655276558000)
                           "#,
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(2)));

    let err = try_execute_sql(&instance, "insert into demo2(host) select * from demo1")
        .await
        .unwrap_err();
    assert!(matches!(
        unwrap_frontend_error(&err),
        Error::TableOperation {
            source: OperatorError::PlanStatement { .. },
            ..
        }
    ));

    let err = try_execute_sql(&instance, "insert into demo2 select cpu,memory from demo1")
        .await
        .unwrap_err();
    assert!(matches!(
        unwrap_frontend_error(&err),
        Error::TableOperation {
            source: OperatorError::PlanStatement { .. },
            ..
        }
    ));
    assert!(matches!(
        try_execute_sql(&instance, "insert into demo2(ts) select memory from demo1")
            .await
            .unwrap()
            .data,
        OutputData::AffectedRows(2),
    ));

    let output = execute_sql(&instance, "insert into demo2 select * from demo1")
        .await
        .data;
    assert!(matches!(output, OutputData::AffectedRows(2)));

    let output = execute_sql(&instance, "select * from demo2 order by ts")
        .await
        .data;
    let expected = "\
+-------+------+--------+-------------------------+
| host  | cpu  | memory | ts                      |
+-------+------+--------+-------------------------+
|       |      |        | 1970-01-01T00:00:00.333 |
|       |      |        | 1970-01-01T00:00:01.024 |
| host1 | 66.6 | 1024.0 | 2022-06-15T07:02:37     |
| host2 | 88.8 | 333.3  | 2022-06-15T07:02:38     |
+-------+------+--------+-------------------------+";
    check_output_stream(output, expected).await;
}

#[apply(both_instances_cases)]
async fn test_execute_query(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let output = execute_sql(&instance, "select sum(number) from numbers limit 20")
        .await
        .data;
    match output {
        OutputData::Stream(recordbatch) => {
            let numbers = util::collect(recordbatch).await.unwrap();
            assert_eq!(1, numbers[0].num_columns());
            assert_eq!(numbers[0].column(0).len(), 1);

            let expected = Arc::new(UInt64Array::from_iter_values(vec![4950_u64])) as ArrayRef;
            assert_eq!(numbers[0].column(0), &expected);
        }
        _ => unreachable!(),
    }
}

#[apply(both_instances_cases)]
async fn test_execute_show_databases_tables(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let expected = "\
+--------------------+
| Database           |
+--------------------+
| greptime_private   |
| information_schema |
| public             |
+--------------------+\
";
    let output = execute_sql(&instance, "show databases").await;
    check_unordered_output_stream(output, expected).await;

    let output = execute_sql(&instance, "show databases like '%bl%'").await;
    let expected = "\
+----------+
| Database |
+----------+
| public   |
+----------+\
";
    check_unordered_output_stream(output, expected).await;

    let expected = "\
+------------------+
| Tables_in_public |
+------------------+
| numbers          |
+------------------+\
";
    let output = execute_sql(&instance, "show tables").await;
    check_unordered_output_stream(output, expected).await;

    assert!(matches!(execute_sql(
        &instance,
        "create table demo(host string, cpu double, memory double, ts timestamp time index, primary key (host));",
    ).await.data, OutputData::AffectedRows(0)));

    let output = execute_sql(&instance, "show tables").await;
    let expected = "\
+------------------+
| Tables_in_public |
+------------------+
| demo             |
| numbers          |
+------------------+\
";
    check_unordered_output_stream(output, expected).await;

    let output = execute_sql(&instance, "SHOW FULL TABLES WHERE Table_type != 'VIEW'").await;
    let expected = "\
+------------------+-----------------+
| Tables_in_public | Table_type      |
+------------------+-----------------+
| demo             | BASE TABLE      |
| numbers          | LOCAL TEMPORARY |
+------------------+-----------------+\
";
    check_unordered_output_stream(output, expected).await;

    let output = execute_sql(
        &instance,
        "SHOW FULL TABLES WHERE Table_type = 'BASE TABLE'",
    )
    .await;
    let expected = "\
+------------------+------------+
| Tables_in_public | Table_type |
+------------------+------------+
| demo             | BASE TABLE |
+------------------+------------+\
";
    check_unordered_output_stream(output, expected).await;

    // show tables like [string]
    let output = execute_sql(&instance, "show tables like 'de%'").await;
    let expected = "\
+------------------+
| Tables_in_public |
+------------------+
| demo             |
+------------------+\
";
    check_unordered_output_stream(output, expected).await;
}

#[apply(both_instances_cases)]
async fn test_execute_create(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let output = execute_sql(
        &instance,
        r#"create table test_table(
                            host string,
                            ts timestamp,
                            cpu double default 0,
                            memory double,
                            TIME INDEX (ts),
                            PRIMARY KEY(host)
                        ) engine=mito;"#,
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));
}

#[tokio::test(flavor = "multi_thread")]
async fn test_distributed_local_file_access_disabled() {
    let instance = distributed().await.frontend();
    execute_sql(
        &instance,
        "CREATE TABLE local_file_access_distributed (
            ts TIMESTAMP TIME INDEX,
            host STRING PRIMARY KEY,
            val DOUBLE
        );",
    )
    .await;

    let statements = [
        "COPY local_file_access_distributed TO 'local_file_access/table.parquet';",
        "COPY local_file_access_distributed FROM 'local_file_access/table.parquet';",
        "COPY (SELECT * FROM local_file_access_distributed) TO 'local_file_access/query.parquet';",
        "COPY DATABASE public TO 'local_file_access/database/';",
        "COPY DATABASE public FROM 'local_file_access/database/';",
        "CREATE EXTERNAL TABLE local_file_access_external WITH (
            location = 'local_file_access/table.parquet',
            format = 'parquet'
        );",
    ];

    for statement in statements {
        let error = try_execute_sql(&instance, statement).await.unwrap_err();
        assert_eq!(error.status_code(), StatusCode::InvalidArguments);
        assert_eq!(error.retry_hint(), RetryHint::NonRetryable);
        let message = error.output_msg();
        assert!(
            message.contains("SQL access to the local filesystem is disabled"),
            "{message}"
        );
        assert!(
            message.contains("use S3, OSS, GCS, or AzBlob instead"),
            "{message}"
        );
    }
}

#[apply(standalone_instance_case)]
async fn test_execute_external_create(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let tmp_dir = create_local_file_test_dir("test_execute_external_create");
    let location = prepare_path(tmp_dir.path().to_str().unwrap());

    let output = execute_sql(
        &instance,
        &format!(
            r#"create external table test_table_0(
                            ts timestamp time index default 0,
                            host string,
                            cpu double default 0,
                            memory double
                        ) with (location='{location}', format='csv');"#
        ),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(
        &instance,
        &format!(
            r#"create external table test_table_1(
                            ts timestamp default 0,
                            host string,
                            cpu double default 0,
                            memory double,
                            time index (ts)
                        ) with (location='{location}', format='csv');"#
        ),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));
}

#[apply(standalone_instance_case)]
async fn test_execute_external_create_infer_format(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let tmp_dir = create_local_file_test_dir("test_execute_external_create_infer_format");
    let location = prepare_path(tmp_dir.path().to_str().unwrap());

    let output = execute_sql(
        &instance,
        &format!(r#"create external table test_table with (location='{location}', format='csv');"#),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));
}

#[apply(standalone_instance_case)]
async fn test_execute_external_create_without_ts(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let tmp_dir = create_local_file_test_dir("test_execute_external_create_without_ts");
    let location = prepare_path(tmp_dir.path().to_str().unwrap());

    let result = try_execute_sql(
        &instance,
        &format!(
            r#"create external table test_table(
                            host string,
                            cpu double default 0,
                            memory double
                        ) with (location='{location}', format='csv');"#
        ),
    )
    .await;
    let err = result.unwrap_err();
    assert!(matches!(
        unwrap_frontend_error(&err),
        Error::ParseSql { .. }
    ));
}

#[apply(standalone_instance_case)]
async fn test_execute_external_create_with_invalid_ts(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let tmp_dir = create_local_file_test_dir("test_execute_external_create_with_invalid_ts");
    let location = prepare_path(tmp_dir.path().to_str().unwrap());

    let result = try_execute_sql(
        &instance,
        &format!(
            r#"create external table test_table(
                            ts timestamp time index null,
                            host string,
                            cpu double default 0,
                            memory double
                        ) with (location='{location}', format='csv');"#
        ),
    )
    .await;
    let err = result.unwrap_err();
    assert!(matches!(
        unwrap_frontend_error(&err),
        Error::ParseSql { .. }
    ));

    let result = try_execute_sql(
        &instance,
        &format!(
            r#"create external table test_table(
                            ts bigint time index,
                            host string,
                            cpu double default 0,
                            memory double
                        ) with (location='{location}', format='csv');"#
        ),
    )
    .await;
    let err = result.unwrap_err();
    assert!(matches!(
        unwrap_frontend_error(&err),
        Error::ParseSql { .. }
    ));
}

#[apply(standalone_instance_case)]
async fn test_execute_query_external_table_parquet(instance: Arc<dyn MockInstance>) {
    unsafe {
        std::env::set_var("TZ", "UTC");
    }

    let instance = instance.frontend();
    let format = "parquet";
    let location = find_testing_resource("/tests/data/parquet/various_type.parquet");
    let table_name = "various_type_parquet";

    let output = execute_sql(
        &instance,
        &format!(
            r#"create external table {table_name} with (location='{location}', format='{format}');"#,
        ),
    )
    .await.data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(&instance, &format!("desc table {table_name};"))
        .await
        .data;
    let expect = "\
+--------------------+----------------------+-----+------+--------------------------+---------------+
| Column             | Type                 | Key | Null | Default                  | Semantic Type |
+--------------------+----------------------+-----+------+--------------------------+---------------+
| c_int              | Int64                |     | YES  |                          | FIELD         |
| c_float            | Float64              |     | YES  |                          | FIELD         |
| c_string           | Float64              |     | YES  |                          | FIELD         |
| c_bool             | Boolean              |     | YES  |                          | FIELD         |
| c_date             | Date                 |     | YES  |                          | FIELD         |
| c_datetime         | TimestampSecond      |     | YES  |                          | FIELD         |
| greptime_timestamp | TimestampMillisecond | PRI | NO   | 1970-01-01 00:00:00+0000 | TIMESTAMP     |
+--------------------+----------------------+-----+------+--------------------------+---------------+";
    check_output_stream(output, expect).await;

    let output = execute_sql(&instance, &format!("select * from {table_name};"))
        .await
        .data;
    let expect = "\
+-------+-----------+----------+--------+------------+---------------------+---------------------+
| c_int | c_float   | c_string | c_bool | c_date     | c_datetime          | greptime_timestamp  |
+-------+-----------+----------+--------+------------+---------------------+---------------------+
| 1     | 1.1       | 1.11     | true   | 1970-01-01 | 1970-01-01T00:00:00 | 1970-01-01T00:00:00 |
| 2     | 2.2       | 2.22     | true   | 2020-11-08 | 2020-11-08T01:00:00 | 1970-01-01T00:00:00 |
| 3     |           | 3.33     | true   | 1969-12-31 | 1969-11-08T02:00:00 | 1970-01-01T00:00:00 |
| 4     | 4.4       |          | false  |            |                     | 1970-01-01T00:00:00 |
| 5     | 6.6       |          | false  | 1990-01-01 | 1990-01-01T03:00:00 | 1970-01-01T00:00:00 |
| 4     | 4000000.0 |          | false  |            |                     | 1970-01-01T00:00:00 |
| 4     | 4e-6      |          | false  |            |                     | 1970-01-01T00:00:00 |
+-------+-----------+----------+--------+------------+---------------------+---------------------+";
    check_output_stream(output, expect).await;

    let output = execute_sql(
        &instance,
        &format!("select c_bool,c_int,c_bool as b from {table_name};"),
    )
    .await
    .data;
    let expect = "\
+--------+-------+-------+
| c_bool | c_int | b     |
+--------+-------+-------+
| true   | 1     | true  |
| true   | 2     | true  |
| true   | 3     | true  |
| false  | 4     | false |
| false  | 5     | false |
| false  | 4     | false |
| false  | 4     | false |
+--------+-------+-------+";
    check_output_stream(output, expect).await;
}

#[apply(standalone_instance_case)]
async fn test_execute_query_external_table_orc(instance: Arc<dyn MockInstance>) {
    unsafe {
        std::env::set_var("TZ", "UTC");
    }

    let instance = instance.frontend();
    let format = "orc";
    let location = find_testing_resource("/src/common/datasource/tests/orc/test.orc");
    let table_name = "various_type_orc";

    let output = execute_sql(
        &instance,
        &format!(
            r#"create external table {table_name} with (location='{location}', format='{format}');"#,
        ),
    )
        .await.data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(&instance, &format!("desc table {table_name};"))
        .await
        .data;
    let expect = "\
+------------------------+----------------------+-----+------+--------------------------+---------------+
| Column                 | Type                 | Key | Null | Default                  | Semantic Type |
+------------------------+----------------------+-----+------+--------------------------+---------------+
| double_a               | Float64              |     | YES  |                          | FIELD         |
| a                      | Float32              |     | YES  |                          | FIELD         |
| b                      | Boolean              |     | YES  |                          | FIELD         |
| str_direct             | String               |     | YES  |                          | FIELD         |
| d                      | String               |     | YES  |                          | FIELD         |
| e                      | String               |     | YES  |                          | FIELD         |
| f                      | String               |     | YES  |                          | FIELD         |
| int_short_repeated     | Int32                |     | YES  |                          | FIELD         |
| int_neg_short_repeated | Int32                |     | YES  |                          | FIELD         |
| int_delta              | Int32                |     | YES  |                          | FIELD         |
| int_neg_delta          | Int32                |     | YES  |                          | FIELD         |
| int_direct             | Int32                |     | YES  |                          | FIELD         |
| int_neg_direct         | Int32                |     | YES  |                          | FIELD         |
| bigint_direct          | Int64                |     | YES  |                          | FIELD         |
| bigint_neg_direct      | Int64                |     | YES  |                          | FIELD         |
| bigint_other           | Int64                |     | YES  |                          | FIELD         |
| utf8_increase          | String               |     | YES  |                          | FIELD         |
| utf8_decrease          | String               |     | YES  |                          | FIELD         |
| timestamp_simple       | TimestampNanosecond  |     | YES  |                          | FIELD         |
| date_simple            | Date                 |     | YES  |                          | FIELD         |
| greptime_timestamp     | TimestampMillisecond | PRI | NO   | 1970-01-01 00:00:00+0000 | TIMESTAMP     |
+------------------------+----------------------+-----+------+--------------------------+---------------+";
    check_output_stream(output, expect).await;

    let output = execute_sql(&instance, &format!("select * from {table_name};"))
        .await
        .data;
    let expect = "\
+----------+-----+-------+------------+-----+-----+-------+--------------------+------------------------+-----------+---------------+------------+----------------+---------------+-------------------+--------------+---------------+---------------+----------------------------+-------------+---------------------+
| double_a | a   | b     | str_direct | d   | e   | f     | int_short_repeated | int_neg_short_repeated | int_delta | int_neg_delta | int_direct | int_neg_direct | bigint_direct | bigint_neg_direct | bigint_other | utf8_increase | utf8_decrease | timestamp_simple           | date_simple | greptime_timestamp  |
+----------+-----+-------+------------+-----+-----+-------+--------------------+------------------------+-----------+---------------+------------+----------------+---------------+-------------------+--------------+---------------+---------------+----------------------------+-------------+---------------------+
| 1.0      | 1.0 | true  | a          | a   | ddd | aaaaa | 5                  | -5                     | 1         | 5             | 1          | -1             | 1             | -1                | 5            | a             | eeeee         | 2023-04-01T20:15:30.002    | 2023-04-01  | 1970-01-01T00:00:00 |
| 2.0      | 2.0 | false | cccccc     | bb  | cc  | bbbbb | 5                  | -5                     | 2         | 4             | 6          | -6             | 6             | -6                | -5           | bb            | dddd          | 2021-08-22T07:26:44.525777 | 2023-03-01  | 1970-01-01T00:00:00 |
| 3.0      |     |       |            |     |     |       |                    |                        |           |               |            |                |               |                   | 1            | ccc           | ccc           | 2023-01-01T00:00:00        | 2023-01-01  | 1970-01-01T00:00:00 |
| 4.0      | 4.0 | true  | ddd        | ccc | bb  | ccccc | 5                  | -5                     | 4         | 2             | 3          | -3             | 3             | -3                | 5            | dddd          | bb            | 2023-02-01T00:00:00        | 2023-02-01  | 1970-01-01T00:00:00 |
| 5.0      | 5.0 | false | ee         | ddd | a   | ddddd | 5                  | -5                     | 5         | 1             | 2          | -2             | 2             | -2                | 5            | eeeee         | a             | 2023-03-01T00:00:00        | 2023-03-01  | 1970-01-01T00:00:00 |
+----------+-----+-------+------------+-----+-----+-------+--------------------+------------------------+-----------+---------------+------------+----------------+---------------+-------------------+--------------+---------------+---------------+----------------------------+-------------+---------------------+";
    check_output_stream(output, expect).await;

    let output = execute_sql(
        &instance,
        &format!("select double_a,a, str_direct as c, a as another_a from {table_name};"),
    )
    .await
    .data;
    let expect = "\
+----------+-----+--------+-----------+
| double_a | a   | c      | another_a |
+----------+-----+--------+-----------+
| 1.0      | 1.0 | a      | 1.0       |
| 2.0      | 2.0 | cccccc | 2.0       |
| 3.0      |     |        |           |
| 4.0      | 4.0 | ddd    | 4.0       |
| 5.0      | 5.0 | ee     | 5.0       |
+----------+-----+--------+-----------+";
    check_output_stream(output, expect).await;
}

#[apply(standalone_instance_case)]
async fn test_execute_query_external_table_orc_with_schema(instance: Arc<dyn MockInstance>) {
    unsafe {
        std::env::set_var("TZ", "UTC");
    }

    let instance = instance.frontend();
    let format = "orc";
    let location = find_testing_resource("/src/common/datasource/tests/orc/test.orc");
    let table_name = "various_type_orc";

    let output = execute_sql(
        &instance,
        &format!(
            r#"create external table {table_name} (
                a float,
                b boolean,
                d string,
                missing string,
                timestamp_simple timestamp time index,
            ) with (location='{location}', format='{format}');"#,
        ),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(&instance, &format!("desc table {table_name};"))
        .await
        .data;
    let expect = "\
+------------------+----------------------+-----+------+---------+---------------+
| Column           | Type                 | Key | Null | Default | Semantic Type |
+------------------+----------------------+-----+------+---------+---------------+
| a                | Float32              |     | YES  |         | FIELD         |
| b                | Boolean              |     | YES  |         | FIELD         |
| d                | String               |     | YES  |         | FIELD         |
| missing          | String               |     | YES  |         | FIELD         |
| timestamp_simple | TimestampMillisecond | PRI | NO   |         | TIMESTAMP     |
+------------------+----------------------+-----+------+---------+---------------+";
    check_output_stream(output, expect).await;

    let output = execute_sql(&instance, &format!("select * from {table_name};"))
        .await
        .data;
    let expect = "\
+-----+-------+-----+---------+-------------------------+
| a   | b     | d   | missing | timestamp_simple        |
+-----+-------+-----+---------+-------------------------+
| 1.0 | true  | a   |         | 2023-04-01T20:15:30.002 |
| 2.0 | false | bb  |         | 2021-08-22T07:26:44.525 |
|     |       |     |         | 2023-01-01T00:00:00     |
| 4.0 | true  | ccc |         | 2023-02-01T00:00:00     |
| 5.0 | false | ddd |         | 2023-03-01T00:00:00     |
+-----+-------+-----+---------+-------------------------+";
    check_output_stream(output, expect).await;
}

#[apply(standalone_instance_case)]
async fn test_execute_query_external_table_csv(instance: Arc<dyn MockInstance>) {
    unsafe {
        std::env::set_var("TZ", "UTC");
    }

    let instance = instance.frontend();
    let format = "csv";
    let location = find_testing_resource("/tests/data/csv/various_type.csv");
    let table_name = "various_type_csv";

    let output = execute_sql(
        &instance,
        &format!(
            r#"create external table {table_name} with (location='{location}', format='{format}');"#,
        ),
    )
    .await.data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(&instance, &format!("desc table {table_name};"))
        .await
        .data;
    let expect = "\
+--------------------+----------------------+-----+------+--------------------------+---------------+
| Column             | Type                 | Key | Null | Default                  | Semantic Type |
+--------------------+----------------------+-----+------+--------------------------+---------------+
| c_int              | Int64                |     | YES  |                          | FIELD         |
| c_float            | Float64              |     | YES  |                          | FIELD         |
| c_string           | Float64              |     | YES  |                          | FIELD         |
| c_bool             | Boolean              |     | YES  |                          | FIELD         |
| c_date             | Date                 |     | YES  |                          | FIELD         |
| c_datetime         | TimestampSecond      |     | YES  |                          | FIELD         |
| greptime_timestamp | TimestampMillisecond | PRI | NO   | 1970-01-01 00:00:00+0000 | TIMESTAMP     |
+--------------------+----------------------+-----+------+--------------------------+---------------+";
    check_output_stream(output, expect).await;

    let output = execute_sql(&instance, &format!("select * from {table_name};"))
        .await
        .data;
    let expect = "\
+-------+-----------+----------+--------+------------+---------------------+---------------------+
| c_int | c_float   | c_string | c_bool | c_date     | c_datetime          | greptime_timestamp  |
+-------+-----------+----------+--------+------------+---------------------+---------------------+
| 1     | 1.1       | 1.11     | true   | 1970-01-01 | 1970-01-01T00:00:00 | 1970-01-01T00:00:00 |
| 2     | 2.2       | 2.22     | true   | 2020-11-08 | 2020-11-08T01:00:00 | 1970-01-01T00:00:00 |
| 3     |           | 3.33     | true   | 1969-12-31 | 1969-11-08T02:00:00 | 1970-01-01T00:00:00 |
| 4     | 4.4       |          | false  |            |                     | 1970-01-01T00:00:00 |
| 5     | 6.6       |          | false  | 1990-01-01 | 1990-01-01T03:00:00 | 1970-01-01T00:00:00 |
| 4     | 4000000.0 |          | false  |            |                     | 1970-01-01T00:00:00 |
| 4     | 4e-6      |          | false  |            |                     | 1970-01-01T00:00:00 |
+-------+-----------+----------+--------+------------+---------------------+---------------------+";
    check_output_stream(output, expect).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_copy_from_inherits_skip_wal() {
    use crate::test_util::{MockInstanceImpl, assert_wal_delta};

    // Local COPY access is intentionally restricted to the standalone harness.
    let mut env = MockInstanceImpl::new("copy_from_skip_wal", false).await;
    let instance = env.frontend();
    let directory = create_local_file_test_dir("copy_from_skip_wal");
    let csv_path = directory.path().join("copy_skip_wal.csv");
    std::fs::copy(
        find_testing_resource("/tests/data/csv/headerless.csv"),
        &csv_path,
    )
    .unwrap();
    execute_sql(
        &instance,
        "CREATE TABLE copy_skip_wal(host_id INT, host_name STRING, reading_value DOUBLE, ts TIMESTAMP TIME INDEX);",
    )
    .await;

    let commands = [
        format!(
            "COPY copy_skip_wal FROM '{}' WITH (FORMAT='csv', HEADERS='false');",
            prepare_path(&csv_path.display().to_string())
        ),
        format!(
            "COPY DATABASE public FROM '{}/' WITH (FORMAT='csv', HEADERS='false');",
            prepare_path(&directory.path().display().to_string())
        ),
    ];
    for command in commands {
        for skip_wal in [Some(true), Some(false), None] {
            let ctx = QueryContext::arc();
            if let Some(skip_wal) = skip_wal {
                ctx.set_skip_wal(skip_wal);
            }
            let before = env.flush_and_snapshot_wal().await;
            let output = execute_sql_with(&instance, &command, ctx).await;
            assert!(matches!(output.data, OutputData::AffectedRows(2)));
            assert_wal_delta(
                &before,
                &env.flush_and_snapshot_wal().await,
                skip_wal == Some(true),
            );
        }
    }
    env.shutdown().await;
}

#[apply(standalone_instance_case)]
async fn test_execute_copy_from_headerless_csv(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();
    let csv_path = find_testing_resource("/tests/data/csv/headerless.csv");
    let skip_bad_records_csv_path =
        find_testing_resource("/tests/data/csv/headerless_skip_bad_records.csv");
    let extra_columns_csv_path =
        find_testing_resource("/tests/data/csv/headerless_extra_columns.csv");
    let fewer_columns_csv_path =
        find_testing_resource("/tests/data/csv/headerless_fewer_columns.csv");

    let output = execute_sql(
        &instance,
        "CREATE TABLE csv_headerless(host_id INT, host_name STRING, reading_value DOUBLE, ts TIMESTAMP TIME INDEX);",
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(
        &instance,
        &format!("COPY csv_headerless FROM '{csv_path}' WITH (FORMAT='csv', HEADERS='false');"),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(2)));

    let output = execute_sql(&instance, "SELECT * FROM csv_headerless ORDER BY ts;")
        .await
        .data;
    let expect = "\
+---------+-----------+---------------+---------------------+
| host_id | host_name | reading_value | ts                  |
+---------+-----------+---------------+---------------------+
| 1       | Alice     | 10.5          | 2024-01-01T00:00:00 |
| 2       | Bob       | 30.5          | 2024-01-01T00:00:02 |
+---------+-----------+---------------+---------------------+";
    check_output_stream(output, expect).await;

    let output = execute_sql(
        &instance,
        "CREATE TABLE csv_headerless_skip_bad_records(host_id INT, host_name STRING, reading_value DOUBLE, ts TIMESTAMP TIME INDEX);",
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(
        &instance,
        &format!(
            "COPY csv_headerless_skip_bad_records FROM '{skip_bad_records_csv_path}' WITH (FORMAT='csv', HEADERS='false', SKIP_BAD_RECORDS='true');"
        ),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(2)));

    let output = execute_sql(
        &instance,
        "SELECT * FROM csv_headerless_skip_bad_records ORDER BY ts;",
    )
    .await
    .data;
    check_output_stream(output, expect).await;

    let output = execute_sql(
        &instance,
        "CREATE TABLE csv_headerless_extra_columns(host_id INT, host_name STRING, reading_value DOUBLE, ts TIMESTAMP TIME INDEX);",
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(
        &instance,
        &format!(
            "COPY csv_headerless_extra_columns FROM '{extra_columns_csv_path}' WITH (FORMAT='csv', HEADERS='false');"
        ),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(2)));

    let output = execute_sql(
        &instance,
        "SELECT * FROM csv_headerless_extra_columns ORDER BY ts;",
    )
    .await
    .data;
    check_output_stream(output, expect).await;

    let output = execute_sql(
        &instance,
        "CREATE TABLE csv_headerless_fewer_columns(host_id INT, host_name STRING, ts TIMESTAMP TIME INDEX, reading_value DOUBLE DEFAULT 42.0);",
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(
        &instance,
        &format!(
            "COPY csv_headerless_fewer_columns FROM '{fewer_columns_csv_path}' WITH (FORMAT='csv', HEADERS='false');"
        ),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(2)));

    let output = execute_sql(
        &instance,
        "SELECT * FROM csv_headerless_fewer_columns ORDER BY ts;",
    )
    .await
    .data;
    let expect = "\
+---------+-----------+---------------------+---------------+
| host_id | host_name | ts                  | reading_value |
+---------+-----------+---------------------+---------------+
| 1       | Alice     | 2024-01-01T00:00:00 | 42.0          |
| 2       | Bob       | 2024-01-01T00:00:02 | 42.0          |
+---------+-----------+---------------------+---------------+";
    check_output_stream(output, expect).await;
}

#[apply(standalone_instance_case)]
async fn test_execute_copy_from_csv_strict_headers(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();
    let tmp_dir = create_local_file_test_dir("test_execute_copy_from_csv_strict_headers");
    let matching_path = tmp_dir.path().join("matching.csv");
    let unknown_path = tmp_dir.path().join("unknown.csv");
    let missing_path = tmp_dir.path().join("missing.csv");
    let duplicate_path = tmp_dir.path().join("duplicate.csv");
    let matching_location = prepare_path(matching_path.to_str().unwrap());
    let unknown_location = prepare_path(unknown_path.to_str().unwrap());
    let missing_location = prepare_path(missing_path.to_str().unwrap());
    let duplicate_location = prepare_path(duplicate_path.to_str().unwrap());
    std::fs::write(
        &matching_path,
        "ts,host_id,reading_value\n2024-01-01T00:00:00,1,10.5\n",
    )
    .unwrap();
    std::fs::write(
        &unknown_path,
        "host_id,reading_value,ts,extra\n1,10.5,2024-01-01T00:00:00,ignored\n",
    )
    .unwrap();
    std::fs::write(&missing_path, "host_id,ts\n1,2024-01-01T00:00:00\n").unwrap();
    std::fs::write(
        &duplicate_path,
        "host_id,reading_value,ts,host_id\n1,10.5,2024-01-01T00:00:00,2\n",
    )
    .unwrap();

    let output = execute_sql(
        &instance,
        "CREATE TABLE csv_strict_headers(host_id INT, reading_value DOUBLE, ts TIMESTAMP TIME INDEX);",
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(
        &instance,
        &format!(
            "COPY csv_strict_headers FROM '{}' WITH (FORMAT='csv', STRICT_HEADERS='true');",
            matching_location
        ),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    let output = execute_sql(&instance, "SELECT * FROM csv_strict_headers;")
        .await
        .data;
    let expect = "\
+---------+---------------+---------------------+
| host_id | reading_value | ts                  |
+---------+---------------+---------------------+
| 1       | 10.5          | 2024-01-01T00:00:00 |
+---------+---------------+---------------------+";
    check_output_stream(output, expect).await;

    let err = try_execute_sql(
        &instance,
        &format!(
            "COPY csv_strict_headers FROM '{}' WITH (FORMAT='csv', STRICT_HEADERS='true');",
            unknown_location
        ),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        unwrap_frontend_error(&err),
        Error::TableOperation {
            source: OperatorError::CsvHeaderMismatch {
                unknown_columns,
                missing_columns,
                duplicate_columns,
                ..
            },
            ..
        } if unknown_columns == &vec!["extra".to_string()]
            && missing_columns.is_empty()
            && duplicate_columns.is_empty()
    ));

    let err = try_execute_sql(
        &instance,
        &format!(
            "COPY csv_strict_headers FROM '{}' WITH (FORMAT='csv', STRICT_HEADERS='true');",
            missing_location
        ),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        unwrap_frontend_error(&err),
        Error::TableOperation {
            source: OperatorError::CsvHeaderMismatch {
                unknown_columns,
                missing_columns,
                duplicate_columns,
                ..
            },
            ..
        } if unknown_columns.is_empty()
            && missing_columns == &vec!["reading_value".to_string()]
            && duplicate_columns.is_empty()
    ));

    let err = try_execute_sql(
        &instance,
        &format!(
            "COPY csv_strict_headers FROM '{}' WITH (FORMAT='csv', STRICT_HEADERS='true');",
            duplicate_location
        ),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        unwrap_frontend_error(&err),
        Error::TableOperation {
            source: OperatorError::CsvHeaderMismatch {
                unknown_columns,
                missing_columns,
                duplicate_columns,
                ..
            },
            ..
        } if unknown_columns.is_empty()
            && missing_columns.is_empty()
            && duplicate_columns == &vec!["host_id".to_string()]
    ));
}

#[apply(standalone_instance_case)]
async fn test_execute_query_external_table_json(instance: Arc<dyn MockInstance>) {
    unsafe {
        std::env::set_var("TZ", "UTC");
    }

    let instance = instance.frontend();
    let format = "json";
    let location = find_testing_resource("/tests/data/json/various_type.json");
    let table_name = "various_type_json";

    let output = execute_sql(
        &instance,
        &format!(
            r#"create external table {table_name} with (location='{location}', format='{format}');"#,
        ),
    )
    .await.data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(&instance, &format!("desc table {table_name};"))
        .await
        .data;
    let expect = "\
+--------------------+----------------------+-----+------+--------------------------+---------------+
| Column             | Type                 | Key | Null | Default                  | Semantic Type |
+--------------------+----------------------+-----+------+--------------------------+---------------+
| a                  | Int64                |     | YES  |                          | FIELD         |
| b                  | Float64              |     | YES  |                          | FIELD         |
| c                  | Boolean              |     | YES  |                          | FIELD         |
| d                  | String               |     | YES  |                          | FIELD         |
| e                  | Int64                |     | YES  |                          | FIELD         |
| f                  | String               |     | YES  |                          | FIELD         |
| g                  | String               |     | YES  |                          | FIELD         |
| greptime_timestamp | TimestampMillisecond | PRI | NO   | 1970-01-01 00:00:00+0000 | TIMESTAMP     |
+--------------------+----------------------+-----+------+--------------------------+---------------+";

    check_output_stream(output, expect).await;

    let output = execute_sql(&instance, &format!("select * from {table_name};"))
        .await
        .data;
    let expect = "\
+-----------------+------+-------+------+------------+----------------+-------------------------+---------------------+
| a               | b    | c     | d    | e          | f              | g                       | greptime_timestamp  |
+-----------------+------+-------+------+------------+----------------+-------------------------+---------------------+
| 1               | 2.0  | false | 4    | 1681319393 | 1.02           | 2012-04-23T18:25:43.511 | 1970-01-01T00:00:00 |
| -10             | -3.5 | true  | 4    | 1681356393 | -0.3           | 2016-04-23T18:25:43.511 | 1970-01-01T00:00:00 |
| 2               | 0.6  | false | text | 1681329393 | 1377.223       |                         | 1970-01-01T00:00:00 |
| 1               | 2.0  | false | 4    |            | 1337.009       |                         | 1970-01-01T00:00:00 |
| 7               | -3.5 | true  | 4    |            | 1              |                         | 1970-01-01T00:00:00 |
| 1               | 0.6  | false | text |            | 1338           | 2018-10-23T18:33:16.481 | 1970-01-01T00:00:00 |
| 1               | 2.0  | false | 4    |            | 12345829100000 |                         | 1970-01-01T00:00:00 |
| 5               | -3.5 | true  | 4    |            | 99999999.99    |                         | 1970-01-01T00:00:00 |
| 1               | 0.6  | false | text |            | 1              |                         | 1970-01-01T00:00:00 |
| 1               | 2.0  | false | 4    |            | 1              |                         | 1970-01-01T00:00:00 |
| 1               | -3.5 | true  | 4    |            | 1              |                         | 1970-01-01T00:00:00 |
| 100000000000000 | 0.6  | false | text |            | 1              |                         | 1970-01-01T00:00:00 |
+-----------------+------+-------+------+------------+----------------+-------------------------+---------------------+";
    check_output_stream(output, expect).await;
}

#[apply(standalone_instance_case)]
async fn test_execute_query_external_table_json_with_schema(instance: Arc<dyn MockInstance>) {
    unsafe {
        std::env::set_var("TZ", "UTC");
    }

    let instance = instance.frontend();
    let format = "json";
    let location = find_testing_resource("/tests/data/json/various_type.json");
    let table_name = "various_type_json_with_schema";

    let output = execute_sql(
        &instance,
        &format!(
            r#"CREATE EXTERNAL TABLE {table_name} (
                a BIGINT NULL,
                b DOUBLE NULL,
                c BOOLEAN NULL,
                d STRING NULL,
                e TIMESTAMP(0) NULL,
                f DOUBLE NULL,
                g TIMESTAMP(0),
                ts TIMESTAMP TIME INDEX DEFAULT 0,
              ) WITH (location='{location}', format='{format}');"#,
        ),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(&instance, &format!("desc table {table_name};"))
        .await
        .data;
    let expect = "\
+--------+----------------------+-----+------+--------------------------+---------------+
| Column | Type                 | Key | Null | Default                  | Semantic Type |
+--------+----------------------+-----+------+--------------------------+---------------+
| a      | Int64                |     | YES  |                          | FIELD         |
| b      | Float64              |     | YES  |                          | FIELD         |
| c      | Boolean              |     | YES  |                          | FIELD         |
| d      | String               |     | YES  |                          | FIELD         |
| e      | TimestampSecond      |     | YES  |                          | FIELD         |
| f      | Float64              |     | YES  |                          | FIELD         |
| g      | TimestampSecond      |     | YES  |                          | FIELD         |
| ts     | TimestampMillisecond | PRI | NO   | 1970-01-01 00:00:00+0000 | TIMESTAMP     |
+--------+----------------------+-----+------+--------------------------+---------------+";
    check_output_stream(output, expect).await;

    let output = execute_sql(&instance, &format!("select * from {table_name};"))
        .await
        .data;
    let expect = "\
+-----------------+------+-------+------+---------------------+------------------+---------------------+---------------------+
| a               | b    | c     | d    | e                   | f                | g                   | ts                  |
+-----------------+------+-------+------+---------------------+------------------+---------------------+---------------------+
| 1               | 2.0  | false | 4    | 2023-04-12T17:09:53 | 1.02             | 2012-04-23T18:25:43 | 1970-01-01T00:00:00 |
| -10             | -3.5 | true  | 4    | 2023-04-13T03:26:33 | -0.3             | 2016-04-23T18:25:43 | 1970-01-01T00:00:00 |
| 2               | 0.6  | false | text | 2023-04-12T19:56:33 | 1377.223         |                     | 1970-01-01T00:00:00 |
| 1               | 2.0  | false | 4    |                     | 1337.009         |                     | 1970-01-01T00:00:00 |
| 7               | -3.5 | true  | 4    |                     | 1.0              |                     | 1970-01-01T00:00:00 |
| 1               | 0.6  | false | text |                     | 1338.0           | 2018-10-23T18:33:16 | 1970-01-01T00:00:00 |
| 1               | 2.0  | false | 4    |                     | 12345829100000.0 |                     | 1970-01-01T00:00:00 |
| 5               | -3.5 | true  | 4    |                     | 99999999.99      |                     | 1970-01-01T00:00:00 |
| 1               | 0.6  | false | text |                     | 1.0              |                     | 1970-01-01T00:00:00 |
| 1               | 2.0  | false | 4    |                     | 1.0              |                     | 1970-01-01T00:00:00 |
| 1               | -3.5 | true  | 4    |                     | 1.0              |                     | 1970-01-01T00:00:00 |
| 100000000000000 | 0.6  | false | text |                     | 1.0              |                     | 1970-01-01T00:00:00 |
+-----------------+------+-------+------+---------------------+------------------+---------------------+---------------------+";
    check_output_stream(output, expect).await;
}

#[apply(standalone_instance_case)]
async fn test_execute_query_external_table_json_type_cast(instance: Arc<dyn MockInstance>) {
    unsafe {
        std::env::set_var("TZ", "UTC");
    }

    let instance = instance.frontend();
    let format = "json";
    let location = find_testing_resource("/tests/data/json/type_cast.json");
    let table_name = "type_cast";

    let output = execute_sql(
        &instance,
        &format!(
            r#"create external table {table_name} (
                hostname STRING,
                environment STRING,
                usage_user DOUBLE,
                usage_system DOUBLE,
                usage_idle DOUBLE,
                usage_nice DOUBLE,
                usage_iowait DOUBLE,
                usage_irq DOUBLE,
                usage_softirq DOUBLE,
                usage_steal DOUBLE,
                usage_guest DOUBLE,
                usage_guest_nice DOUBLE,
                ts TIMESTAMP TIME INDEX,
                PRIMARY KEY(hostname)
            ) with (location='{location}', format='{format}');"#,
        ),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(&instance, &format!("desc table {table_name};"))
        .await
        .data;
    let expect = "\
+------------------+----------------------+-----+------+---------+---------------+
| Column           | Type                 | Key | Null | Default | Semantic Type |
+------------------+----------------------+-----+------+---------+---------------+
| hostname         | String               | PRI | YES  |         | TAG           |
| environment      | String               |     | YES  |         | FIELD         |
| usage_user       | Float64              |     | YES  |         | FIELD         |
| usage_system     | Float64              |     | YES  |         | FIELD         |
| usage_idle       | Float64              |     | YES  |         | FIELD         |
| usage_nice       | Float64              |     | YES  |         | FIELD         |
| usage_iowait     | Float64              |     | YES  |         | FIELD         |
| usage_irq        | Float64              |     | YES  |         | FIELD         |
| usage_softirq    | Float64              |     | YES  |         | FIELD         |
| usage_steal      | Float64              |     | YES  |         | FIELD         |
| usage_guest      | Float64              |     | YES  |         | FIELD         |
| usage_guest_nice | Float64              |     | YES  |         | FIELD         |
| ts               | TimestampMillisecond | PRI | NO   |         | TIMESTAMP     |
+------------------+----------------------+-----+------+---------+---------------+";
    check_output_stream(output, expect).await;

    let output = execute_sql(&instance, &format!("select * from {table_name};"))
        .await
        .data;
    let expect = "\
+----------+-------------+------------+--------------+------------+------------+--------------+-----------+---------------+-------------+-------------+------------------+---------------------+
| hostname | environment | usage_user | usage_system | usage_idle | usage_nice | usage_iowait | usage_irq | usage_softirq | usage_steal | usage_guest | usage_guest_nice | ts                  |
+----------+-------------+------------+--------------+------------+------------+--------------+-----------+---------------+-------------+-------------+------------------+---------------------+
| host_0   | test        | 32.0       | 58.0         | 36.0       | 72.0       | 61.0         | 21.0      | 53.0          | 12.0        | 59.0        | 72.0             | 2023-04-01T00:00:00 |
| host_1   | staging     | 12.0       | 32.0         | 50.0       | 84.0       | 19.0         | 73.0      | 38.0          | 37.0        | 72.0        | 2.0              | 2023-04-01T00:00:00 |
| host_2   | test        | 98.0       | 5.0          | 40.0       | 95.0       | 64.0         | 39.0      | 21.0          | 63.0        | 53.0        | 94.0             | 2023-04-01T00:00:00 |
| host_3   | test        | 98.0       | 95.0         | 7.0        | 48.0       | 99.0         | 67.0      | 14.0          | 86.0        | 36.0        | 23.0             | 2023-04-01T00:00:00 |
| host_4   | test        | 32.0       | 44.0         | 11.0       | 53.0       | 64.0         | 9.0       | 17.0          | 39.0        | 20.0        | 7.0              | 2023-04-01T00:00:00 |
+----------+-------------+------------+--------------+------------+------------+--------------+-----------+---------------+-------------+-------------+------------------+---------------------+";
    check_output_stream(output, expect).await;
}

#[apply(standalone_instance_case)]
async fn test_execute_query_external_table_json_default_ts_column(instance: Arc<dyn MockInstance>) {
    unsafe {
        std::env::set_var("TZ", "UTC");
    }

    let instance = instance.frontend();
    let format = "json";
    let location = find_testing_resource("/tests/data/json/default_ts_column.json");
    let table_name = "default_ts_column";

    let output = execute_sql(
        &instance,
        &format!(
            r#"create external table {table_name} with (location='{location}', format='{format}');"#,
        ),
    )
    .await.data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(&instance, &format!("desc table {table_name};"))
        .await
        .data;
    let expect = "\
+--------------------+----------------------+-----+------+--------------------------+---------------+
| Column             | Type                 | Key | Null | Default                  | Semantic Type |
+--------------------+----------------------+-----+------+--------------------------+---------------+
| environment        | String               |     | YES  |                          | FIELD         |
| greptime_timestamp | TimestampMillisecond | PRI | NO   | 1970-01-01 00:00:00+0000 | TIMESTAMP     |
| hostname           | String               |     | YES  |                          | FIELD         |
| usage_guest        | Int64                |     | YES  |                          | FIELD         |
| usage_guest_nice   | Int64                |     | YES  |                          | FIELD         |
| usage_idle         | Int64                |     | YES  |                          | FIELD         |
| usage_iowait       | Int64                |     | YES  |                          | FIELD         |
| usage_irq          | Int64                |     | YES  |                          | FIELD         |
| usage_nice         | Int64                |     | YES  |                          | FIELD         |
| usage_softirq      | Int64                |     | YES  |                          | FIELD         |
| usage_steal        | Int64                |     | YES  |                          | FIELD         |
| usage_system       | Int64                |     | YES  |                          | FIELD         |
| usage_user         | Int64                |     | YES  |                          | FIELD         |
+--------------------+----------------------+-----+------+--------------------------+---------------+";
    check_output_stream(output, expect).await;

    let output = execute_sql(&instance, &format!("select * from {table_name};"))
        .await
        .data;
    let expect = "\
+-------------+---------------------+----------+-------------+------------------+------------+--------------+-----------+------------+---------------+-------------+--------------+------------+
| environment | greptime_timestamp  | hostname | usage_guest | usage_guest_nice | usage_idle | usage_iowait | usage_irq | usage_nice | usage_softirq | usage_steal | usage_system | usage_user |
+-------------+---------------------+----------+-------------+------------------+------------+--------------+-----------+------------+---------------+-------------+--------------+------------+
| test        | 2023-04-01T00:00:00 | host_0   | 59          | 72               | 36         | 61           | 21        | 72         | 53            | 12          | 58           | 32         |
| staging     | 2023-04-01T00:00:00 | host_1   | 72          | 2                | 50         | 19           | 73        | 84         | 38            | 37          | 32           | 12         |
| test        | 2023-04-01T00:00:00 | host_2   | 53          | 94               | 40         | 64           | 39        | 95         | 21            | 63          | 5            | 98         |
| test        | 2023-04-01T00:00:00 | host_3   | 36          | 23               | 7          | 99           | 67        | 48         | 14            | 86          | 95           | 98         |
| test        | 2023-04-01T00:00:00 | host_4   | 20          | 7                | 11         | 64           | 9         | 53         | 17            | 39          | 44           | 32         |
+-------------+---------------------+----------+-------------+------------------+------------+--------------+-----------+------------+---------------+-------------+--------------+------------+";
    check_output_stream(output, expect).await;
}

#[apply(standalone_instance_case)]
async fn test_rename_table(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let output = execute_sql(&instance, "create database db").await.data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    let query_ctx = Arc::new(QueryContext::with(DEFAULT_CATALOG_NAME, "db"));
    let output = execute_sql_with(
        &instance,
        "create table demo(host string, cpu double, memory double, ts timestamp, time index(ts))",
        query_ctx.clone(),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    // make sure table insertion is ok before altering table name
    let output = execute_sql_with(
        &instance,
        "insert into demo(host, cpu, memory, ts) values ('host1', 1.1, 100, 1000), ('host2', 2.2, 200, 2000)",
        query_ctx.clone(),
    )
    .await.data;
    assert!(matches!(output, OutputData::AffectedRows(2)));

    // rename table
    let output = execute_sql_with(
        &instance,
        "alter table demo rename test_table",
        query_ctx.clone(),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql_with(&instance, "show tables", query_ctx.clone())
        .await
        .data;
    let expect = "\
+--------------+
| Tables_in_db |
+--------------+
| test_table   |
+--------------+";
    check_output_stream(output, expect).await;

    let output = execute_sql_with(
        &instance,
        "select * from test_table order by ts",
        query_ctx.clone(),
    )
    .await
    .data;
    let expected = "\
+-------+-----+--------+---------------------+
| host  | cpu | memory | ts                  |
+-------+-----+--------+---------------------+
| host1 | 1.1 | 100.0  | 1970-01-01T00:00:01 |
| host2 | 2.2 | 200.0  | 1970-01-01T00:00:02 |
+-------+-----+--------+---------------------+";
    check_output_stream(output, expected).await;

    assert!(
        try_execute_sql_with(&instance, "select * from demo", query_ctx)
            .await
            .is_err()
    );
}

// should apply to both instances. tracked in #723
#[apply(standalone_instance_case)]
async fn test_create_table_after_rename_table(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let output = execute_sql(&instance, "create database db").await.data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    // create test table
    let table_name = "demo";
    let query_ctx = Arc::new(QueryContext::with(DEFAULT_CATALOG_NAME, "db"));
    let output = execute_sql_with(
        &instance,
        &format!("create table {table_name}(host string, cpu double, memory double, ts timestamp, time index(ts))"),
        query_ctx.clone(),
    )
        .await.data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    // rename table
    let new_table_name = "test_table";
    let output = execute_sql_with(
        &instance,
        &format!("alter table {table_name} rename {new_table_name}"),
        query_ctx.clone(),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    // create table with same name
    // create test table
    let output = execute_sql_with(
        &instance,
        &format!("create table {table_name}(host string, cpu double, memory double, ts timestamp, time index(ts))"),
        query_ctx.clone(),
    )
        .await.data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let expect = "\
+--------------+
| Tables_in_db |
+--------------+
| demo         |
| test_table   |
+--------------+";
    let output = execute_sql_with(&instance, "show tables", query_ctx)
        .await
        .data;
    check_output_stream(output, expect).await;
}

#[apply(both_instances_cases)]
async fn test_alter_table(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    // create table
    assert!(matches!(
        execute_sql(
            &instance,
            "create table demo(host string, cpu double, memory double, ts timestamp time index);",
        )
        .await
        .data,
        OutputData::AffectedRows(0)
    ));

    // make sure table insertion is ok before altering table
    assert!(matches!(
        execute_sql(
            &instance,
            "insert into demo(host, cpu, memory, ts) values ('host1', 1.1, 100, 1000)",
        )
        .await
        .data,
        OutputData::AffectedRows(1)
    ));

    // Add column
    let output = execute_sql(
        &instance,
        "alter table demo add my_tag1 string null, add my_tag2 integer",
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(
        &instance,
        "insert into demo(host, cpu, memory, ts, my_tag1, my_tag2) values ('host2', 2.2, 200, 2000, 'hello', 123)",
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(1)));
    let output = execute_sql(
        &instance,
        "insert into demo(host, cpu, memory, ts) values ('host3', 3.3, 300, 3000)",
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    let output = execute_sql(&instance, "select * from demo order by ts")
        .await
        .data;
    let expected = "\
+-------+-----+--------+---------------------+---------+---------+
| host  | cpu | memory | ts                  | my_tag1 | my_tag2 |
+-------+-----+--------+---------------------+---------+---------+
| host1 | 1.1 | 100.0  | 1970-01-01T00:00:01 |         |         |
| host2 | 2.2 | 200.0  | 1970-01-01T00:00:02 | hello   | 123     |
| host3 | 3.3 | 300.0  | 1970-01-01T00:00:03 |         |         |
+-------+-----+--------+---------------------+---------+---------+";
    check_output_stream(output, expected).await;

    // Drop a column
    let output = execute_sql(&instance, "alter table demo drop column memory")
        .await
        .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(&instance, "select * from demo order by ts")
        .await
        .data;
    let expected = "\
+-------+-----+---------------------+---------+---------+
| host  | cpu | ts                  | my_tag1 | my_tag2 |
+-------+-----+---------------------+---------+---------+
| host1 | 1.1 | 1970-01-01T00:00:01 |         |         |
| host2 | 2.2 | 1970-01-01T00:00:02 | hello   | 123     |
| host3 | 3.3 | 1970-01-01T00:00:03 |         |         |
+-------+-----+---------------------+---------+---------+";
    check_output_stream(output, expected).await;

    // insert a new row
    let output = execute_sql(
        &instance,
        "insert into demo(host, cpu, ts, my_tag1, my_tag2) values ('host4', 400, 4000, 'world', 321)",
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    let output = execute_sql(&instance, "select * from demo order by ts")
        .await
        .data;
    let expected = "\
+-------+-------+---------------------+---------+---------+
| host  | cpu   | ts                  | my_tag1 | my_tag2 |
+-------+-------+---------------------+---------+---------+
| host1 | 1.1   | 1970-01-01T00:00:01 |         |         |
| host2 | 2.2   | 1970-01-01T00:00:02 | hello   | 123     |
| host3 | 3.3   | 1970-01-01T00:00:03 |         |         |
| host4 | 400.0 | 1970-01-01T00:00:04 | world   | 321     |
+-------+-------+---------------------+---------+---------+";
    check_output_stream(output, expected).await;
}

async fn test_insert_with_default_value_for_type(instance: Arc<Instance>, type_name: &str) {
    let table_name = format!("test_table_with_{type_name}");
    let create_sql = format!(
        r#"create table {table_name}(
        host string,
        ts {type_name} DEFAULT CURRENT_TIMESTAMP(),
        cpu double default 0,
        TIME INDEX (ts),
        PRIMARY KEY(host)
    ) engine=mito;"#,
    );
    let output = execute_sql(&instance, &create_sql).await.data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    // Insert with ts.
    let output = execute_sql(
        &instance,
        &format!("insert into {table_name}(host, cpu, ts) values ('host1', 1.1, 1000)"),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    // Insert without ts, so it should be filled by default value.
    let output = execute_sql(
        &instance,
        &format!("insert into {table_name}(host, cpu) values ('host2', 2.2)"),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    let output = execute_sql(
        &instance,
        &format!("select host, cpu from {table_name} order by host"),
    )
    .await
    .data;
    let expected = "\
+-------+-----+
| host  | cpu |
+-------+-----+
| host1 | 1.1 |
| host2 | 2.2 |
+-------+-----+";
    check_output_stream(output, expected).await;
}

// should apply to both instances. tracked in #1293
#[apply(standalone_instance_case)]
async fn test_insert_with_default_value(instance: Arc<dyn MockInstance>) {
    test_insert_with_default_value_for_type(instance.frontend(), "timestamp").await;
}

#[apply(both_instances_cases)]
async fn test_use_database(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let output = execute_sql(&instance, "create database db1").await.data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    let query_ctx = Arc::new(QueryContext::with(DEFAULT_CATALOG_NAME, "db1"));
    let output = execute_sql_with(
        &instance,
        "create table tb1(col_i32 int, ts timestamp, TIME INDEX(ts))",
        query_ctx.clone(),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql_with(&instance, "show tables", query_ctx.clone())
        .await
        .data;
    let expected = "\
+---------------+
| Tables_in_db1 |
+---------------+
| tb1           |
+---------------+";
    check_output_stream(output, expected).await;

    let output = execute_sql_with(
        &instance,
        r#"insert into tb1(col_i32, ts) values (1, 1655276557000)"#,
        query_ctx.clone(),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    let output = execute_sql_with(&instance, "select col_i32 from tb1", query_ctx.clone())
        .await
        .data;
    let expected = "\
+---------+
| col_i32 |
+---------+
| 1       |
+---------+";
    check_output_stream(output, expected).await;

    // Making a particular database the default by means of the USE statement does not preclude
    // accessing tables in other databases.
    let output = execute_sql(&instance, "select number from public.numbers limit 1")
        .await
        .data;
    let expected = "\
+--------+
| number |
+--------+
| 0      |
+--------+";
    check_output_stream(output, expected).await;
}

#[apply(both_instances_cases)]
async fn test_delete(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let output = execute_sql(
        &instance,
        r#"create table test_table(
                            host string,
                            ts timestamp,
                            cpu double default 0,
                            memory double,
                            TIME INDEX (ts),
                            PRIMARY KEY(host)
                        ) engine=mito;"#,
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(
        &instance,
        r#"insert into test_table(host, cpu, memory, ts) values
                           ('host1', 66.6, 1024, 1655276557000),
                           ('host2', 77.7,  2048, 1655276558000),
                           ('host3', 88.8,  3072, 1655276559000)
                           "#,
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(3)));

    let output = execute_sql(
        &instance,
        "delete from test_table where host = 'host1' and ts = 1655276557000 ",
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    let output = execute_sql(&instance, "select * from test_table")
        .await
        .data;
    let expect = "\
+-------+---------------------+------+--------+
| host  | ts                  | cpu  | memory |
+-------+---------------------+------+--------+
| host2 | 2022-06-15T07:02:38 | 77.7 | 2048.0 |
| host3 | 2022-06-15T07:02:39 | 88.8 | 3072.0 |
+-------+---------------------+------+--------+";
    check_output_stream(output, expect).await;
}

#[apply(both_instances_cases)]
async fn test_execute_copy_from_s3(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    if let Ok(bucket) = env::var("GT_S3_BUCKET")
        && !bucket.is_empty()
    {
        let instance = instance.frontend();

        // setups
        assert!(matches!(execute_sql(
                &instance,
                "create table demo(host string, cpu double, memory double, ts timestamp time index);",
            )
            .await.data, OutputData::AffectedRows(0)));

        let output = execute_sql(
            &instance,
            r#"insert into demo(host, cpu, memory, ts) values
                            ('host1', 66.6, 1024, 1655276557000),
                            ('host2', 88.8,  333.3, 1655276558000)
                            "#,
        )
        .await
        .data;
        assert!(matches!(output, OutputData::AffectedRows(2)));

        // export
        let root = uuid::Uuid::new_v4().to_string();
        let key_id = env::var("GT_S3_ACCESS_KEY_ID").unwrap();
        let key = env::var("GT_S3_ACCESS_KEY").unwrap();
        let region = env::var("GT_S3_REGION").unwrap();

        let mut connection = format!(
            "ACCESS_KEY_ID='{}',SECRET_ACCESS_KEY='{}',REGION='{}'",
            key_id, key, region
        );
        // Honors an S3-compatible endpoint (MinIO in CI) so the test does not
        // fall back to resolving the bucket against real AWS.
        if let Ok(endpoint) = env::var("GT_S3_ENDPOINT_URL")
            && !endpoint.is_empty()
        {
            connection = format!("{},ENDPOINT='{}'", connection, endpoint);
        }

        let copy_to_stmt = format!(
            "Copy demo TO 's3://{}/{}/export/demo.parquet' CONNECTION ({})",
            bucket, root, connection
        );

        let output = execute_sql(&instance, &copy_to_stmt).await.data;
        assert!(matches!(output, OutputData::AffectedRows(2)));

        struct Test<'a> {
            sql: &'a str,
            table_name: &'a str,
        }
        let tests = [
            Test {
                sql: &format!(
                    "Copy with_filename FROM 's3://{}/{}/export/demo.parquet'",
                    bucket, root
                ),
                table_name: "with_filename",
            },
            Test {
                sql: &format!("Copy with_path FROM 's3://{}/{}/export/'", bucket, root),
                table_name: "with_path",
            },
            Test {
                sql: &format!(
                    "Copy with_pattern FROM 's3://{}/{}/export/' WITH (PATTERN = 'demo.*')",
                    bucket, root
                ),
                table_name: "with_pattern",
            },
        ];

        for test in tests {
            // import
            assert!(matches!(
                    execute_sql(
                        &instance,
                        &format!(
                "create table {}(host string, cpu double, memory double, ts timestamp time index);",
                test.table_name
            ),
                    )
                    .await
                    .data,
                    OutputData::AffectedRows(0)
                ));
            let sql = format!("{} CONNECTION ({})", test.sql, connection);
            let output = execute_sql(&instance, &sql).await.data;
            assert!(matches!(output, OutputData::AffectedRows(2)));

            let output = execute_sql(
                &instance,
                &format!("select * from {} order by ts", test.table_name),
            )
            .await
            .data;
            let expected = "\
+-------+------+--------+---------------------+
| host  | cpu  | memory | ts                  |
+-------+------+--------+---------------------+
| host1 | 66.6 | 1024.0 | 2022-06-15T07:02:37 |
| host2 | 88.8 | 333.3  | 2022-06-15T07:02:38 |
+-------+------+--------+---------------------+";
            check_output_stream(output, expected).await;
        }
    }
}

#[apply(both_instances_cases)]
async fn test_execute_copy_from_oss(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    if let Ok(bucket) = env::var("GT_OSS_BUCKET")
        && !bucket.is_empty()
    {
        let instance = instance.frontend();

        assert!(matches!(
            execute_sql(
                &instance,
                "create table demo(host string, cpu double, memory double, ts timestamp time index);",
            )
            .await
            .data,
            OutputData::AffectedRows(0)
        ));

        let output = execute_sql(
            &instance,
            r#"insert into demo(host, cpu, memory, ts) values
                            ('host1', 66.6, 1024, 1655276557000),
                            ('host2', 88.8,  333.3, 1655276558000)
                            "#,
        )
        .await
        .data;
        assert!(matches!(output, OutputData::AffectedRows(2)));

        let root = uuid::Uuid::new_v4().to_string();
        let key_id = env::var("GT_OSS_ACCESS_KEY_ID").unwrap();
        let key = env::var("GT_OSS_ACCESS_KEY").unwrap();
        let endpoint = env::var("GT_OSS_ENDPOINT").unwrap();

        let copy_to_stmt = format!(
            "Copy demo TO 'oss://{}/{}/export/demo.parquet' CONNECTION (ACCESS_KEY_ID='{}',ACCESS_KEY_SECRET='{}',ENDPOINT='{}')",
            bucket, root, key_id, key, endpoint
        );

        let output = execute_sql(&instance, &copy_to_stmt).await.data;
        assert!(matches!(output, OutputData::AffectedRows(2)));

        struct Test<'a> {
            sql: &'a str,
            table_name: &'a str,
        }
        let tests = [
            Test {
                sql: &format!(
                    "Copy with_filename FROM 'oss://{}/{}/export/demo.parquet'",
                    bucket, root
                ),
                table_name: "with_filename",
            },
            Test {
                sql: &format!("Copy with_path FROM 'oss://{}/{}/export/'", bucket, root),
                table_name: "with_path",
            },
            Test {
                sql: &format!(
                    "Copy with_pattern FROM 'oss://{}/{}/export/' WITH (PATTERN = 'demo.*')",
                    bucket, root
                ),
                table_name: "with_pattern",
            },
        ];

        for test in tests {
            assert!(matches!(
                execute_sql(
                    &instance,
                    &format!(
                        "create table {}(host string, cpu double, memory double, ts timestamp time index);",
                        test.table_name
                    ),
                )
                .await
                .data,
                OutputData::AffectedRows(0)
            ));

            let sql = format!(
                "{} CONNECTION (ACCESS_KEY_ID='{}',ACCESS_KEY_SECRET='{}',ENDPOINT='{}')",
                test.sql, key_id, key, endpoint,
            );
            let output = execute_sql(&instance, &sql).await.data;
            assert!(matches!(output, OutputData::AffectedRows(2)));

            let output = execute_sql(
                &instance,
                &format!("select * from {} order by ts", test.table_name),
            )
            .await
            .data;
            let expected = "\
+-------+------+--------+---------------------+
| host  | cpu  | memory | ts                  |
+-------+------+--------+---------------------+
| host1 | 66.6 | 1024.0 | 2022-06-15T07:02:37 |
| host2 | 88.8 | 333.3  | 2022-06-15T07:02:38 |
+-------+------+--------+---------------------+";
            check_output_stream(output, expected).await;
        }
    }
}

#[apply(both_instances_cases)]
async fn test_execute_copy_from_gcs(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    if let (Ok(bucket), Ok(scope), Ok(credential)) = (
        env::var("GT_GCS_BUCKET"),
        env::var("GT_GCS_SCOPE"),
        env::var("GT_GCS_CREDENTIAL"),
    ) && !bucket.is_empty()
    {
        let endpoint = env::var("GT_GCS_ENDPOINT").unwrap_or_default();
        let instance = instance.frontend();

        assert!(matches!(
            execute_sql(
                &instance,
                "create table demo(host string, cpu double, memory double, ts timestamp time index);",
            )
            .await
            .data,
            OutputData::AffectedRows(0)
        ));

        let output = execute_sql(
            &instance,
            r#"insert into demo(host, cpu, memory, ts) values
                            ('host1', 66.6, 1024, 1655276557000),
                            ('host2', 88.8,  333.3, 1655276558000)
                            "#,
        )
        .await
        .data;
        assert!(matches!(output, OutputData::AffectedRows(2)));

        let root = uuid::Uuid::new_v4().to_string();
        let mut connection = format!("SCOPE='{}',CREDENTIAL='{}'", scope, credential);
        if !endpoint.is_empty() {
            connection = format!("{},ENDPOINT='{}'", connection, endpoint);
        }

        let copy_to_stmt = format!(
            "Copy demo TO 'gcs://{}/{}/export/demo.parquet' CONNECTION ({})",
            bucket, root, connection
        );

        let output = execute_sql(&instance, &copy_to_stmt).await.data;
        assert!(matches!(output, OutputData::AffectedRows(2)));

        struct Test<'a> {
            sql: &'a str,
            table_name: &'a str,
        }
        let tests = [
            Test {
                sql: &format!(
                    "Copy with_filename FROM 'gcs://{}/{}/export/demo.parquet'",
                    bucket, root
                ),
                table_name: "with_filename",
            },
            Test {
                sql: &format!("Copy with_path FROM 'gcs://{}/{}/export/'", bucket, root),
                table_name: "with_path",
            },
            Test {
                sql: &format!(
                    "Copy with_pattern FROM 'gcs://{}/{}/export/' WITH (PATTERN = 'demo.*')",
                    bucket, root
                ),
                table_name: "with_pattern",
            },
        ];

        for test in tests {
            assert!(matches!(
                execute_sql(
                    &instance,
                    &format!(
                        "create table {}(host string, cpu double, memory double, ts timestamp time index);",
                        test.table_name
                    ),
                )
                .await
                .data,
                OutputData::AffectedRows(0)
            ));

            let sql = format!("{} CONNECTION ({})", test.sql, connection);
            let output = execute_sql(&instance, &sql).await.data;
            assert!(matches!(output, OutputData::AffectedRows(2)));

            let output = execute_sql(
                &instance,
                &format!("select * from {} order by ts", test.table_name),
            )
            .await
            .data;
            let expected = "\
+-------+------+--------+---------------------+
| host  | cpu  | memory | ts                  |
+-------+------+--------+---------------------+
| host1 | 66.6 | 1024.0 | 2022-06-15T07:02:37 |
| host2 | 88.8 | 333.3  | 2022-06-15T07:02:38 |
+-------+------+--------+---------------------+";
            check_output_stream(output, expected).await;
        }
    }
}

#[apply(both_instances_cases)]
async fn test_execute_copy_from_azblob(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    if let (Ok(container), Ok(account_name), Ok(account_key), Ok(endpoint)) = (
        env::var("GT_AZBLOB_CONTAINER"),
        env::var("GT_AZBLOB_ACCOUNT_NAME"),
        env::var("GT_AZBLOB_ACCOUNT_KEY"),
        env::var("GT_AZBLOB_ENDPOINT"),
    ) && !container.is_empty()
    {
        let instance = instance.frontend();

        assert!(matches!(
            execute_sql(
                &instance,
                "create table demo(host string, cpu double, memory double, ts timestamp time index);",
            )
            .await
            .data,
            OutputData::AffectedRows(0)
        ));

        let output = execute_sql(
            &instance,
            r#"insert into demo(host, cpu, memory, ts) values
                            ('host1', 66.6, 1024, 1655276557000),
                            ('host2', 88.8,  333.3, 1655276558000)
                            "#,
        )
        .await
        .data;
        assert!(matches!(output, OutputData::AffectedRows(2)));

        let root = uuid::Uuid::new_v4().to_string();

        let copy_to_stmt = format!(
            "Copy demo TO 'azblob://{}/{}/export/demo.parquet' CONNECTION (ACCOUNT_NAME='{}',ACCOUNT_KEY='{}',ENDPOINT='{}')",
            container, root, account_name, account_key, endpoint
        );

        let output = execute_sql(&instance, &copy_to_stmt).await.data;
        assert!(matches!(output, OutputData::AffectedRows(2)));

        struct Test<'a> {
            sql: &'a str,
            table_name: &'a str,
        }
        let tests = [
            Test {
                sql: &format!(
                    "Copy with_filename FROM 'azblob://{}/{}/export/demo.parquet'",
                    container, root
                ),
                table_name: "with_filename",
            },
            Test {
                sql: &format!(
                    "Copy with_path FROM 'azblob://{}/{}/export/'",
                    container, root
                ),
                table_name: "with_path",
            },
            Test {
                sql: &format!(
                    "Copy with_pattern FROM 'azblob://{}/{}/export/' WITH (PATTERN = 'demo.*')",
                    container, root
                ),
                table_name: "with_pattern",
            },
        ];

        for test in tests {
            assert!(matches!(
                execute_sql(
                    &instance,
                    &format!(
                        "create table {}(host string, cpu double, memory double, ts timestamp time index);",
                        test.table_name
                    ),
                )
                .await
                .data,
                OutputData::AffectedRows(0)
            ));

            let sql = format!(
                "{} CONNECTION (ACCOUNT_NAME='{}',ACCOUNT_KEY='{}',ENDPOINT='{}')",
                test.sql, account_name, account_key, endpoint
            );
            let output = execute_sql(&instance, &sql).await.data;
            assert!(matches!(output, OutputData::AffectedRows(2)));

            let output = execute_sql(
                &instance,
                &format!("select * from {} order by ts", test.table_name),
            )
            .await
            .data;
            let expected = "\
+-------+------+--------+---------------------+
| host  | cpu  | memory | ts                  |
+-------+------+--------+---------------------+
| host1 | 66.6 | 1024.0 | 2022-06-15T07:02:37 |
| host2 | 88.8 | 333.3  | 2022-06-15T07:02:38 |
+-------+------+--------+---------------------+";
            check_output_stream(output, expected).await;
        }
    }
}

#[apply(standalone_instance_case)]
async fn test_execute_copy_from_orc_with_cast(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    let instance = instance.frontend();

    // setups
    assert!(matches!(execute_sql(
        &instance,
        "create table demo(bigint_direct timestamp(9), bigint_neg_direct timestamp(6), bigint_other timestamp(3), timestamp_simple timestamp(9), time index (bigint_other));",
    )
    .await.data, OutputData::AffectedRows(0)));

    let filepath = find_testing_resource("/src/common/datasource/tests/orc/test.orc");

    let output = execute_sql(
        &instance,
        &format!("copy demo from '{}' WITH(FORMAT='orc');", filepath),
    )
    .await
    .data;

    assert!(matches!(output, OutputData::AffectedRows(5)));

    let output = execute_sql(
        &instance,
        "select * from demo order by timestamp_simple asc;",
    )
    .await
    .data;
    let expected = r#"+-------------------------------+----------------------------+-------------------------+----------------------------+
| bigint_direct                 | bigint_neg_direct          | bigint_other            | timestamp_simple           |
+-------------------------------+----------------------------+-------------------------+----------------------------+
| 1970-01-01T00:00:00.000000006 | 1969-12-31T23:59:59.999994 | 1969-12-31T23:59:59.995 | 2021-08-22T07:26:44.525777 |
|                               |                            | 1970-01-01T00:00:00.001 | 2023-01-01T00:00:00        |
| 1970-01-01T00:00:00.000000002 | 1969-12-31T23:59:59.999998 | 1970-01-01T00:00:00.005 | 2023-03-01T00:00:00        |
+-------------------------------+----------------------------+-------------------------+----------------------------+"#;
    check_output_stream(output, expected).await;
}

// Numbers in scientific notation, and with more fractional digits than the scale, load into a
// DECIMAL column with the value they have in the file.
#[apply(standalone_instance_case)]
async fn test_execute_copy_from_decimal_notation(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    let instance = instance.frontend();

    for format in ["csv", "json"] {
        let table_name = format!("decimal_notation_{format}");
        assert!(matches!(
            execute_sql(
                &instance,
                &format!(
                    "create table {table_name}(k string, price decimal(38, 2), ts timestamp time index, primary key(k));"
                ),
            )
            .await
            .data,
            OutputData::AffectedRows(0)
        ));

        let filepath =
            find_testing_resource(&format!("/tests/data/{format}/decimal_notation.{format}"));
        let output = execute_sql(
            &instance,
            &format!("copy {table_name} from '{filepath}' WITH(FORMAT='{format}');"),
        )
        .await
        .data;
        assert!(matches!(output, OutputData::AffectedRows(7)));

        let output = execute_sql(
            &instance,
            &format!("select k, price from {table_name} order by k;"),
        )
        .await
        .data;
        let expected = r#"+---+-----------------------------------------+
| k | price                                   |
+---+-----------------------------------------+
| a | 1.25                                    |
| b | 0.00                                    |
| c | 12.35                                   |
| d | 1.01                                    |
| e | -1.01                                   |
| f | 123456789012345678901234567890123456.78 |
| g |                                         |
+---+-----------------------------------------+"#;
        check_output_stream(output, expected).await;
    }
}

// A json number in scientific notation loads into a BIGINT UNSIGNED column with every digit,
// also when a `Float64` can't hold it.
#[apply(standalone_instance_case)]
async fn test_execute_copy_from_json_uint64_notation(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    let instance = instance.frontend();

    assert!(matches!(
        execute_sql(
            &instance,
            "create table uint64_notation(k string, n bigint unsigned, ts timestamp time index, primary key(k));",
        )
        .await
        .data,
        OutputData::AffectedRows(0)
    ));

    let filepath = find_testing_resource("/tests/data/json/uint64_notation.json");
    let output = execute_sql(
        &instance,
        &format!("copy uint64_notation from '{filepath}' WITH(FORMAT='json');"),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(6)));

    let output = execute_sql(&instance, "select k, n from uint64_notation order by k;")
        .await
        .data;
    let expected = r#"+---+----------------------+
| k | n                    |
+---+----------------------+
| a | 9007199254740993     |
| b | 18446744073709551615 |
| c | 18446744073709551615 |
| d | 9007199254740993     |
| e | 7                    |
| f |                      |
+---+----------------------+"#;
    check_output_stream(output, expected).await;
}

// An empty json string is not a number. It fails to load into a DECIMAL column, also when the
// column was inferred as a number from the rows before it.
#[apply(standalone_instance_case)]
async fn test_execute_copy_from_json_decimal_empty_string(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    let instance = instance.frontend();

    assert!(matches!(
        execute_sql(
            &instance,
            "create table decimal_empty_string(k string, price decimal(38, 2), ts timestamp time index, primary key(k));",
        )
        .await
        .data,
        OutputData::AffectedRows(0)
    ));

    let filepath = find_testing_resource("/tests/data/json/decimal_empty_string.json");
    let error = try_execute_sql(
        &instance,
        &format!(
            "copy decimal_empty_string from '{filepath}' WITH(FORMAT='json', schema_infer_max_record=1);"
        ),
    )
    .await
    .unwrap_err();
    let error = format!("{error:?}");
    assert!(
        error.contains("can't parse the value  as DECIMAL(38, 2)"),
        "{error}"
    );

    let output = execute_sql(&instance, "select count(*) from decimal_empty_string;")
        .await
        .data;
    let expected = r#"+----------+
| count(*) |
+----------+
| 0        |
+----------+"#;
    check_output_stream(output, expected).await;
}

// A csv number loads into a BIGINT UNSIGNED column with every digit, in plain or scientific
// notation, also when a `Float64` or an `Int64` can't hold it.
#[apply(standalone_instance_case)]
async fn test_execute_copy_from_csv_uint64_notation(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    let instance = instance.frontend();

    let filepath = find_testing_resource("/tests/data/csv/uint64_notation.csv");
    for (table_name, options) in [
        ("csv_uint64_notation", "FORMAT='csv'"),
        (
            "csv_uint64_notation_skip",
            "FORMAT='csv', skip_bad_records='true'",
        ),
    ] {
        assert!(matches!(
            execute_sql(
                &instance,
                &format!(
                    "create table {table_name}(k string, n bigint unsigned, ts timestamp time index, primary key(k));"
                ),
            )
            .await
            .data,
            OutputData::AffectedRows(0)
        ));

        let output = execute_sql(
            &instance,
            &format!("copy {table_name} from '{filepath}' WITH({options});"),
        )
        .await
        .data;
        assert!(matches!(output, OutputData::AffectedRows(6)));

        let output = execute_sql(
            &instance,
            &format!("select k, n from {table_name} order by k;"),
        )
        .await
        .data;
        let expected = r#"+---+----------------------+
| k | n                    |
+---+----------------------+
| a | 9007199254740993     |
| b | 18446744073709551615 |
| c | 18446744073709551615 |
| d | 9007199254740993     |
| e | 7                    |
| f |                      |
+---+----------------------+"#;
        check_output_stream(output, expected).await;
    }
}

// With skip_bad_records, DECIMAL and BIGINT UNSIGNED values load as they do without it, and
// only the records whose number can't be parsed or is out of range are skipped.
#[apply(standalone_instance_case)]
async fn test_copy_from_csv_skip_bad_records_numbers(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    let instance = instance.frontend();

    assert!(matches!(
        execute_sql(
            &instance,
            "create table csv_skip_bad_numbers(k string, price decimal(38, 2), n bigint unsigned, ts timestamp time index, primary key(k));",
        )
        .await
        .data,
        OutputData::AffectedRows(0)
    ));

    let filepath = find_testing_resource("/tests/data/csv/skip_bad_numbers.csv");
    let output = execute_sql(
        &instance,
        &format!(
            "copy csv_skip_bad_numbers from '{filepath}' WITH(FORMAT='csv', skip_bad_records='true');"
        ),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(4)));

    let output = execute_sql(
        &instance,
        "select k, price, n from csv_skip_bad_numbers order by k;",
    )
    .await
    .data;
    let expected = r#"+---+-------+----------------------+
| k | price | n                    |
+---+-------+----------------------+
| a | 1.25  | 9007199254740993     |
| b | 0.00  | 18446744073709551615 |
| c | 1.01  | 7                    |
| g |       |                      |
+---+-------+----------------------+"#;
    check_output_stream(output, expected).await;
}

// With skip_bad_records, the numbers of a column are parsed for its table type, whatever type
// the column was inferred as. Here the first record makes the unsigned column a boolean.
#[apply(standalone_instance_case)]
async fn test_copy_from_csv_skip_bad_records_late_numbers(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    let instance = instance.frontend();

    assert!(matches!(
        execute_sql(
            &instance,
            "create table csv_skip_bad_numbers_late(k string, n bigint unsigned, price decimal(38, 2), ts timestamp time index, primary key(k));",
        )
        .await
        .data,
        OutputData::AffectedRows(0)
    ));

    let filepath = find_testing_resource("/tests/data/csv/skip_bad_numbers_late.csv");
    let output = execute_sql(
        &instance,
        &format!(
            "copy csv_skip_bad_numbers_late from '{filepath}' WITH(FORMAT='csv', skip_bad_records='true', schema_infer_max_record=1);"
        ),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(1)));

    let output = execute_sql(
        &instance,
        "select k, n, price from csv_skip_bad_numbers_late order by k;",
    )
    .await
    .data;
    let expected = r#"+---+------------------+-------+
| k | n                | price |
+---+------------------+-------+
| b | 9007199254740993 | 1.01  |
+---+------------------+-------+"#;
    check_output_stream(output, expected).await;
}

#[apply(standalone_instance_case)]
async fn test_execute_copy_from_orc(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    let instance = instance.frontend();

    // setups
    assert!(matches!(execute_sql(
        &instance,
        "create table demo(double_a double, a float, b boolean, str_direct string, d string, e string, f string, int_short_repeated int, int_neg_short_repeated int, int_delta int, int_neg_delta int, int_direct int, int_neg_direct int, bigint_direct bigint, bigint_neg_direct bigint, bigint_other bigint, utf8_increase string, utf8_decrease string, timestamp_simple timestamp(9) time index, date_simple date);",
    )
    .await.data, OutputData::AffectedRows(0)));

    let filepath = find_testing_resource("/src/common/datasource/tests/orc/test.orc");

    let output = execute_sql(
        &instance,
        &format!("copy demo from '{}' WITH(FORMAT='orc');", filepath),
    )
    .await
    .data;

    assert!(matches!(output, OutputData::AffectedRows(5)));

    let output = execute_sql(&instance, "select * from demo order by double_a;")
        .await
        .data;
    let expected = r#"+----------+-----+-------+------------+-----+-----+-------+--------------------+------------------------+-----------+---------------+------------+----------------+---------------+-------------------+--------------+---------------+---------------+----------------------------+-------------+
| double_a | a   | b     | str_direct | d   | e   | f     | int_short_repeated | int_neg_short_repeated | int_delta | int_neg_delta | int_direct | int_neg_direct | bigint_direct | bigint_neg_direct | bigint_other | utf8_increase | utf8_decrease | timestamp_simple           | date_simple |
+----------+-----+-------+------------+-----+-----+-------+--------------------+------------------------+-----------+---------------+------------+----------------+---------------+-------------------+--------------+---------------+---------------+----------------------------+-------------+
| 1.0      | 1.0 | true  | a          | a   | ddd | aaaaa | 5                  | -5                     | 1         | 5             | 1          | -1             | 1             | -1                | 5            | a             | eeeee         | 2023-04-01T20:15:30.002    | 2023-04-01  |
| 2.0      | 2.0 | false | cccccc     | bb  | cc  | bbbbb | 5                  | -5                     | 2         | 4             | 6          | -6             | 6             | -6                | -5           | bb            | dddd          | 2021-08-22T07:26:44.525777 | 2023-03-01  |
| 3.0      |     |       |            |     |     |       |                    |                        |           |               |            |                |               |                   | 1            | ccc           | ccc           | 2023-01-01T00:00:00        | 2023-01-01  |
| 4.0      | 4.0 | true  | ddd        | ccc | bb  | ccccc | 5                  | -5                     | 4         | 2             | 3          | -3             | 3             | -3                | 5            | dddd          | bb            | 2023-02-01T00:00:00        | 2023-02-01  |
| 5.0      | 5.0 | false | ee         | ddd | a   | ddddd | 5                  | -5                     | 5         | 1             | 2          | -2             | 2             | -2                | 5            | eeeee         | a             | 2023-03-01T00:00:00        | 2023-03-01  |
+----------+-----+-------+------------+-----+-----+-------+--------------------+------------------------+-----------+---------------+------------+----------------+---------------+-------------------+--------------+---------------+---------------+----------------------------+-------------+"#;
    check_output_stream(output, expected).await;
}

#[apply(standalone_instance_case)]
async fn test_cast_type_issue_1594(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    // setups
    assert!(matches!(execute_sql(
        &instance,
        "create table tsbs_cpu(hostname STRING, environment STRING, usage_user DOUBLE, usage_system DOUBLE, usage_idle DOUBLE, usage_nice DOUBLE, usage_iowait DOUBLE, usage_irq DOUBLE, usage_softirq DOUBLE, usage_steal DOUBLE, usage_guest DOUBLE, usage_guest_nice DOUBLE, ts TIMESTAMP TIME INDEX, PRIMARY KEY(hostname));",
    )
    .await.data, OutputData::AffectedRows(0)));

    let filepath = find_testing_resource("/src/common/datasource/tests/csv/type_cast.csv");

    let output = execute_sql(
        &instance,
        &format!("copy tsbs_cpu from '{}' WITH(FORMAT='csv');", filepath),
    )
    .await;

    assert!(matches!(output.data, OutputData::AffectedRows(5)));

    let output = execute_sql(&instance, "select * from tsbs_cpu order by hostname;")
        .await
        .data;
    let expected = "\
+----------+-------------+------------+--------------+------------+------------+--------------+-----------+---------------+-------------+-------------+------------------+---------------------+
| hostname | environment | usage_user | usage_system | usage_idle | usage_nice | usage_iowait | usage_irq | usage_softirq | usage_steal | usage_guest | usage_guest_nice | ts                  |
+----------+-------------+------------+--------------+------------+------------+--------------+-----------+---------------+-------------+-------------+------------------+---------------------+
| host_0   | test        | 32.0       | 58.0         | 36.0       | 72.0       | 61.0         | 21.0      | 53.0          | 12.0        | 59.0        | 72.0             | 2023-04-01T00:00:00 |
| host_1   | staging     | 12.0       | 32.0         | 50.0       | 84.0       | 19.0         | 73.0      | 38.0          | 37.0        | 72.0        | 2.0              | 2023-04-01T00:00:00 |
| host_2   | test        | 98.0       | 5.0          | 40.0       | 95.0       | 64.0         | 39.0      | 21.0          | 63.0        | 53.0        | 94.0             | 2023-04-01T00:00:00 |
| host_3   | test        | 98.0       | 95.0         | 7.0        | 48.0       | 99.0         | 67.0      | 14.0          | 86.0        | 36.0        | 23.0             | 2023-04-01T00:00:00 |
| host_4   | test        | 32.0       | 44.0         | 11.0       | 53.0       | 64.0         | 9.0       | 17.0          | 39.0        | 20.0        | 7.0              | 2023-04-01T00:00:00 |
+----------+-------------+------------+--------------+------------+------------+--------------+-----------+---------------+-------------+-------------+------------------+---------------------+";
    check_output_stream(output, expected).await;
}

#[apply(standalone_instance_case)]
async fn test_copy_from_csv_skip_bad_records(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    assert!(matches!(execute_sql(
        &instance,
        "create table csv_skip_bad_records(host_id INT, host_name STRING, reading_value DOUBLE, ts TIMESTAMP TIME INDEX, PRIMARY KEY(host_id));",
    )
    .await.data, OutputData::AffectedRows(0)));

    let filepath = find_testing_resource("/tests/data/csv/skip_bad_records.csv");

    let output = execute_sql(
        &instance,
        &format!(
            "copy csv_skip_bad_records from '{}' WITH(FORMAT='csv', skip_bad_records='true');",
            filepath
        ),
    )
    .await
    .data;

    assert!(matches!(output, OutputData::AffectedRows(2)));

    let output = execute_sql(
        &instance,
        "select * from csv_skip_bad_records order by host_id;",
    )
    .await
    .data;
    let expected = "\
+---------+-----------+---------------+---------------------+
| host_id | host_name | reading_value | ts                  |
+---------+-----------+---------------+---------------------+
| 1       | Alice     | 10.5          | 2024-01-01T00:00:00 |
| 2       | Bob       | 30.5          | 2024-01-01T00:00:02 |
+---------+-----------+---------------+---------------------+";
    check_output_stream(output, expected).await;
}

#[apply(both_instances_cases)]
async fn test_information_schema_dot_tables(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let sql = "create table another_table(i timestamp time index)";
    let query_ctx = Arc::new(QueryContext::with("another_catalog", "another_schema"));
    let output = execute_sql_with(&instance, sql, query_ctx.clone())
        .await
        .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    // User can only see information schema under current catalog.
    // A necessary requirement to GreptimeCloud.
    let sql = "select table_catalog, table_schema, table_name, table_type, table_id, engine from information_schema.tables where table_type != 'SYSTEM VIEW' and table_name in ('columns', 'numbers', 'tables', 'another_table') order by table_name";

    let output = execute_sql(&instance, sql).await.data;
    let expected = "\
+---------------+--------------------+------------+-----------------+----------+-------------+
| table_catalog | table_schema       | table_name | table_type      | table_id | engine      |
+---------------+--------------------+------------+-----------------+----------+-------------+
| greptime      | information_schema | columns    | LOCAL TEMPORARY | 4        |             |
| greptime      | public             | numbers    | LOCAL TEMPORARY | 2        | test_engine |
| greptime      | information_schema | tables     | LOCAL TEMPORARY | 3        |             |
+---------------+--------------------+------------+-----------------+----------+-------------+";

    check_output_stream(output, expected).await;

    let output = execute_sql_with(&instance, sql, query_ctx).await.data;
    let expected = "\
+-----------------+--------------------+---------------+-----------------+----------+--------+
| table_catalog   | table_schema       | table_name    | table_type      | table_id | engine |
+-----------------+--------------------+---------------+-----------------+----------+--------+
| another_catalog | another_schema     | another_table | BASE TABLE      | 1024     | mito   |
| another_catalog | information_schema | columns       | LOCAL TEMPORARY | 4        |        |
| another_catalog | information_schema | tables        | LOCAL TEMPORARY | 3        |        |
+-----------------+--------------------+---------------+-----------------+----------+--------+";
    check_output_stream(output, expected).await;
}

#[apply(both_instances_cases)]
async fn test_show_databases(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    let instance = instance.frontend();

    let sql = "show databases";

    let query_ctx = Arc::new(QueryContext::with(
        DEFAULT_CATALOG_NAME,
        DEFAULT_SCHEMA_NAME,
    ));
    let output = execute_sql_with(&instance, sql, query_ctx.clone())
        .await
        .data;
    let expected = "\
+--------------------+
| Database           |
+--------------------+
| greptime_private   |
| information_schema |
| public             |
+--------------------+";
    check_output_stream(output, expected).await;

    let query_ctx = Arc::new(QueryContext::with("random_catalog", DEFAULT_SCHEMA_NAME));
    let output = execute_sql_with(&instance, sql, query_ctx.clone())
        .await
        .data;
    let expected = "\
+--------------------+
| Database           |
+--------------------+
| information_schema |
+--------------------+";
    check_output_stream(output, expected).await;
}

#[apply(both_instances_cases)]
async fn test_information_schema_dot_columns(instance: Arc<dyn MockInstance>) {
    common_telemetry::init_default_ut_logging();
    let instance = instance.frontend();

    let sql = "create table another_table(i timestamp time index)";
    let query_ctx = Arc::new(QueryContext::with("another_catalog", "another_schema"));
    let output = execute_sql_with(&instance, sql, query_ctx.clone())
        .await
        .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    // User can only see information schema under current catalog.
    // A necessary requirement to GreptimeCloud.
    let sql = "select table_catalog, table_schema, table_name, column_name, data_type, semantic_type from information_schema.columns where table_name in ('columns', 'numbers', 'tables', 'another_table') order by table_name, column_name";

    let output = execute_sql(&instance, sql).await.data;
    let expected = "\
+---------------+--------------------+------------+--------------------------+-----------------+---------------+
| table_catalog | table_schema       | table_name | column_name              | data_type       | semantic_type |
+---------------+--------------------+------------+--------------------------+-----------------+---------------+
| greptime      | information_schema | columns    | character_maximum_length | bigint          | FIELD         |
| greptime      | information_schema | columns    | character_octet_length   | bigint          | FIELD         |
| greptime      | information_schema | columns    | character_set_name       | string          | FIELD         |
| greptime      | information_schema | columns    | collation_name           | string          | FIELD         |
| greptime      | information_schema | columns    | column_comment           | string          | FIELD         |
| greptime      | information_schema | columns    | column_default           | string          | FIELD         |
| greptime      | information_schema | columns    | column_key               | string          | FIELD         |
| greptime      | information_schema | columns    | column_name              | string          | FIELD         |
| greptime      | information_schema | columns    | column_type              | string          | FIELD         |
| greptime      | information_schema | columns    | data_type                | string          | FIELD         |
| greptime      | information_schema | columns    | datetime_precision       | bigint          | FIELD         |
| greptime      | information_schema | columns    | extra                    | string          | FIELD         |
| greptime      | information_schema | columns    | generation_expression    | string          | FIELD         |
| greptime      | information_schema | columns    | greptime_data_type       | string          | FIELD         |
| greptime      | information_schema | columns    | is_nullable              | string          | FIELD         |
| greptime      | information_schema | columns    | numeric_precision        | bigint          | FIELD         |
| greptime      | information_schema | columns    | numeric_scale            | bigint          | FIELD         |
| greptime      | information_schema | columns    | ordinal_position         | bigint          | FIELD         |
| greptime      | information_schema | columns    | privileges               | string          | FIELD         |
| greptime      | information_schema | columns    | semantic_type            | string          | FIELD         |
| greptime      | information_schema | columns    | srs_id                   | bigint          | FIELD         |
| greptime      | information_schema | columns    | table_catalog            | string          | FIELD         |
| greptime      | information_schema | columns    | table_name               | string          | FIELD         |
| greptime      | information_schema | columns    | table_schema             | string          | FIELD         |
| greptime      | public             | numbers    | number                   | int unsigned    | TAG           |
| greptime      | information_schema | tables     | auto_increment           | bigint unsigned | FIELD         |
| greptime      | information_schema | tables     | avg_row_length           | bigint unsigned | FIELD         |
| greptime      | information_schema | tables     | check_time               | timestamp(0)    | FIELD         |
| greptime      | information_schema | tables     | checksum                 | bigint unsigned | FIELD         |
| greptime      | information_schema | tables     | create_options           | string          | FIELD         |
| greptime      | information_schema | tables     | create_time              | timestamp(0)    | FIELD         |
| greptime      | information_schema | tables     | data_free                | bigint unsigned | FIELD         |
| greptime      | information_schema | tables     | data_length              | bigint unsigned | FIELD         |
| greptime      | information_schema | tables     | engine                   | string          | FIELD         |
| greptime      | information_schema | tables     | index_length             | bigint unsigned | FIELD         |
| greptime      | information_schema | tables     | max_data_length          | bigint unsigned | FIELD         |
| greptime      | information_schema | tables     | max_index_length         | bigint unsigned | FIELD         |
| greptime      | information_schema | tables     | row_format               | string          | FIELD         |
| greptime      | information_schema | tables     | table_catalog            | string          | FIELD         |
| greptime      | information_schema | tables     | table_collation          | string          | FIELD         |
| greptime      | information_schema | tables     | table_comment            | string          | FIELD         |
| greptime      | information_schema | tables     | table_id                 | int unsigned    | FIELD         |
| greptime      | information_schema | tables     | table_name               | string          | FIELD         |
| greptime      | information_schema | tables     | table_rows               | bigint unsigned | FIELD         |
| greptime      | information_schema | tables     | table_schema             | string          | FIELD         |
| greptime      | information_schema | tables     | table_type               | string          | FIELD         |
| greptime      | information_schema | tables     | temporary                | string          | FIELD         |
| greptime      | information_schema | tables     | update_time              | timestamp(0)    | FIELD         |
| greptime      | information_schema | tables     | version                  | bigint unsigned | FIELD         |
+---------------+--------------------+------------+--------------------------+-----------------+---------------+";

    check_output_stream(output, expected).await;

    let output = execute_sql_with(&instance, sql, query_ctx).await.data;
    let expected = "\
+-----------------+--------------------+---------------+--------------------------+-----------------+---------------+
| table_catalog   | table_schema       | table_name    | column_name              | data_type       | semantic_type |
+-----------------+--------------------+---------------+--------------------------+-----------------+---------------+
| another_catalog | another_schema     | another_table | i                        | timestamp(3)    | TIMESTAMP     |
| another_catalog | information_schema | columns       | character_maximum_length | bigint          | FIELD         |
| another_catalog | information_schema | columns       | character_octet_length   | bigint          | FIELD         |
| another_catalog | information_schema | columns       | character_set_name       | string          | FIELD         |
| another_catalog | information_schema | columns       | collation_name           | string          | FIELD         |
| another_catalog | information_schema | columns       | column_comment           | string          | FIELD         |
| another_catalog | information_schema | columns       | column_default           | string          | FIELD         |
| another_catalog | information_schema | columns       | column_key               | string          | FIELD         |
| another_catalog | information_schema | columns       | column_name              | string          | FIELD         |
| another_catalog | information_schema | columns       | column_type              | string          | FIELD         |
| another_catalog | information_schema | columns       | data_type                | string          | FIELD         |
| another_catalog | information_schema | columns       | datetime_precision       | bigint          | FIELD         |
| another_catalog | information_schema | columns       | extra                    | string          | FIELD         |
| another_catalog | information_schema | columns       | generation_expression    | string          | FIELD         |
| another_catalog | information_schema | columns       | greptime_data_type       | string          | FIELD         |
| another_catalog | information_schema | columns       | is_nullable              | string          | FIELD         |
| another_catalog | information_schema | columns       | numeric_precision        | bigint          | FIELD         |
| another_catalog | information_schema | columns       | numeric_scale            | bigint          | FIELD         |
| another_catalog | information_schema | columns       | ordinal_position         | bigint          | FIELD         |
| another_catalog | information_schema | columns       | privileges               | string          | FIELD         |
| another_catalog | information_schema | columns       | semantic_type            | string          | FIELD         |
| another_catalog | information_schema | columns       | srs_id                   | bigint          | FIELD         |
| another_catalog | information_schema | columns       | table_catalog            | string          | FIELD         |
| another_catalog | information_schema | columns       | table_name               | string          | FIELD         |
| another_catalog | information_schema | columns       | table_schema             | string          | FIELD         |
| another_catalog | information_schema | tables        | auto_increment           | bigint unsigned | FIELD         |
| another_catalog | information_schema | tables        | avg_row_length           | bigint unsigned | FIELD         |
| another_catalog | information_schema | tables        | check_time               | timestamp(0)    | FIELD         |
| another_catalog | information_schema | tables        | checksum                 | bigint unsigned | FIELD         |
| another_catalog | information_schema | tables        | create_options           | string          | FIELD         |
| another_catalog | information_schema | tables        | create_time              | timestamp(0)    | FIELD         |
| another_catalog | information_schema | tables        | data_free                | bigint unsigned | FIELD         |
| another_catalog | information_schema | tables        | data_length              | bigint unsigned | FIELD         |
| another_catalog | information_schema | tables        | engine                   | string          | FIELD         |
| another_catalog | information_schema | tables        | index_length             | bigint unsigned | FIELD         |
| another_catalog | information_schema | tables        | max_data_length          | bigint unsigned | FIELD         |
| another_catalog | information_schema | tables        | max_index_length         | bigint unsigned | FIELD         |
| another_catalog | information_schema | tables        | row_format               | string          | FIELD         |
| another_catalog | information_schema | tables        | table_catalog            | string          | FIELD         |
| another_catalog | information_schema | tables        | table_collation          | string          | FIELD         |
| another_catalog | information_schema | tables        | table_comment            | string          | FIELD         |
| another_catalog | information_schema | tables        | table_id                 | int unsigned    | FIELD         |
| another_catalog | information_schema | tables        | table_name               | string          | FIELD         |
| another_catalog | information_schema | tables        | table_rows               | bigint unsigned | FIELD         |
| another_catalog | information_schema | tables        | table_schema             | string          | FIELD         |
| another_catalog | information_schema | tables        | table_type               | string          | FIELD         |
| another_catalog | information_schema | tables        | temporary                | string          | FIELD         |
| another_catalog | information_schema | tables        | update_time              | timestamp(0)    | FIELD         |
| another_catalog | information_schema | tables        | version                  | bigint unsigned | FIELD         |
+-----------------+--------------------+---------------+--------------------------+-----------------+---------------+";

    check_output_stream(output, expected).await;
}

fn unwrap_frontend_error(err: &server_error::Error) -> &Error {
    match err {
        server_error::Error::ExecuteQuery { source, .. }
        | server_error::Error::ExecutePlan { source, .. }
        | server_error::Error::ExecuteGrpcQuery { source, .. }
        | server_error::Error::ExecuteGrpcRequest { source, .. }
        | server_error::Error::CheckDatabaseValidity { source, .. } => source
            .as_any()
            .downcast_ref::<Error>()
            .expect("Expected frontend::error::Error inside BoxedError"),
        server_error::Error::DescribeStatement { source } => source
            .as_any()
            .downcast_ref::<Error>()
            .expect("Expected frontend::error::Error inside BoxedError"),
        other => panic!("Unexpected error type: {other}"),
    }
}

async fn execute_sql(instance: &Arc<Instance>, sql: &str) -> Output {
    execute_sql_with(instance, sql, QueryContext::arc()).await
}

async fn get_table(instance: &Arc<Instance>, name: &str) -> table::TableRef {
    instance
        .catalog_manager()
        .table(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, name, None)
        .await
        .unwrap()
        .unwrap()
}

async fn execute_sql_with_query_parallelism(
    instance: &Arc<Instance>,
    sql: &str,
    parallelism: usize,
) -> Output {
    let mut query_ctx = QueryContext::with_db_name(None);
    query_ctx.set_extension(QUERY_PARALLELISM_HINT, parallelism.to_string());
    execute_sql_with(instance, sql, Arc::new(query_ctx)).await
}

async fn try_execute_sql(instance: &Arc<Instance>, sql: &str) -> server_error::Result<Output> {
    try_execute_sql_with(instance, sql, QueryContext::arc()).await
}

async fn try_execute_sql_with(
    instance: &Arc<Instance>,
    sql: &str,
    query_ctx: QueryContextRef,
) -> server_error::Result<Output> {
    SqlQueryHandler::do_query(instance.as_ref(), sql, query_ctx)
        .await
        .remove(0)
}

async fn execute_sql_with(
    instance: &Arc<Instance>,
    sql: &str,
    query_ctx: QueryContextRef,
) -> Output {
    try_execute_sql_with(instance, sql, query_ctx)
        .await
        .unwrap()
}

#[apply(both_instances_cases_with_custom_storages)]
async fn test_custom_storage(instance: Arc<dyn MockInstance>) {
    let frontend = instance.frontend();
    let custom_storages = [
        ("S3", "GT_S3_BUCKET"),
        ("Oss", "GT_OSS_BUCKET"),
        ("Azblob", "GT_AZBLOB_CONTAINER"),
        ("Gcs", "GT_GCS_BUCKET"),
    ];
    for (storage_name, custom_storage_env) in custom_storages {
        if let Ok(env_value) = env::var(custom_storage_env) {
            if env_value.is_empty() {
                continue;
            }
            let sql = if instance.is_distributed_mode() {
                format!(
                    r#"create table test_table(
                    a int null primary key,
                    ts timestamp time index,
                )
                PARTITION ON COLUMNS (a) ()
                with(storage='{storage_name}')
                "#
                )
            } else {
                format!(
                    r#"create table test_table(a int primary key, ts timestamp time index)with(storage='{storage_name}');"#
                )
            };

            let output = execute_sql(&instance.frontend(), &sql).await.data;
            assert!(matches!(output, OutputData::AffectedRows(0)));
            let output = execute_sql(
                &frontend,
                r#"insert into test_table(a, ts) values
                            (1, 1655276557000),
                            (1000, 1655276558000)
                            "#,
            )
            .await
            .data;
            assert!(matches!(output, OutputData::AffectedRows(2)));

            let output = execute_sql(&frontend, "select * from test_table")
                .await
                .data;
            let expected = "\
+------+---------------------+
| a    | ts                  |
+------+---------------------+
| 1    | 2022-06-15T07:02:37 |
| 1000 | 2022-06-15T07:02:38 |
+------+---------------------+";

            check_output_stream(output, expected).await;
            let output = execute_sql(&frontend, "show create table test_table")
                .await
                .data;
            let OutputData::RecordBatches(record_batches) = output else {
                unreachable!()
            };

            let record_batches = record_batches.iter().collect::<Vec<_>>();
            let column = record_batches[0].column_by_name("Create Table").unwrap();
            let column = column.as_string::<i32>();
            let actual = column.value(0);

            let expect = if instance.is_distributed_mode() {
                format!(
                    r#"CREATE TABLE IF NOT EXISTS "test_table" (
  "a" INT NULL,
  "ts" TIMESTAMP(3) NOT NULL,
  TIME INDEX ("ts"),
  PRIMARY KEY ("a")
)
PARTITION ON COLUMNS ("a") (

)
ENGINE=mito
WITH(
  storage = '{storage_name}'
)"#
                )
            } else {
                format!(
                    r#"CREATE TABLE IF NOT EXISTS "test_table" (
  "a" INT NULL,
  "ts" TIMESTAMP(3) NOT NULL,
  TIME INDEX ("ts"),
  PRIMARY KEY ("a")
)

ENGINE=mito
WITH(
  storage = '{storage_name}'
)"#
                )
            };
            assert_eq!(actual.to_string(), expect);
            let output = execute_sql(&frontend, "truncate test_table").await.data;
            assert!(matches!(output, OutputData::AffectedRows(0)));
            let output = execute_sql(&frontend, "select * from test_table")
                .await
                .data;
            let expected = "\
+---+----+
| a | ts |
+---+----+
+---+----+";

            check_output_stream(output, expected).await;
            let output = execute_sql(&frontend, "drop table test_table").await.data;
            assert!(matches!(output, OutputData::AffectedRows(0)));
        }
    }
}

#[apply(standalone_instance_case)]
async fn test_copy_parquet_map_to_json(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let output = execute_sql(
        &instance,
        r#"CREATE TABLE map_json_test (
            "id" INT,
            map_data JSON,
            ts TIMESTAMP TIME INDEX
        );"#,
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let parquet_path = find_testing_resource("/tests/data/parquet/map_to_json.parquet");
    let output = execute_sql(
        &instance,
        &format!(
            "COPY map_json_test FROM '{}' WITH (FORMAT='parquet');",
            parquet_path
        ),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(5)));

    let output = execute_sql(
        &instance,
        "SELECT \"id\", json_to_string(map_data), map_data FROM map_json_test ORDER BY \"id\";",
    )
    .await
    .data;

    let expected_jsons = [
        r#"{"a":"1","b":"2","c":"hello"}"#,
        r#"{"x":"42","y":"test"}"#,
        r#"{}"#,
        r#"{"single":"value"}"#,
        r#"{"complex":"structure","nested":"data"}"#,
    ];

    let binary: Vec<String> = expected_jsons
        .iter()
        .map(|json_str| {
            let jsonb_value = jsonb::parse_value(json_str.as_bytes()).unwrap();
            hex::encode(jsonb_value.to_vec())
        })
        .collect();

    let expected = format!(
        r#"+----+-----------------------------------------+----------------------------------------------------------------------------------------------+
| id | json_to_string(map_json_test.map_data)  | map_data                                                                                     |
+----+-----------------------------------------+----------------------------------------------------------------------------------------------+
| 1  | {{"a":"1","b":"2","c":"hello"}}           | {:<92} |
| 2  | {{"x":"42","y":"test"}}                   | {:<92} |
| 3  | {{}}                                      | {:<92} |
| 4  | {{"single":"value"}}                      | {:<92} |
| 5  | {{"complex":"structure","nested":"data"}} | {:<92} |
+----+-----------------------------------------+----------------------------------------------------------------------------------------------+"#,
        binary[0], binary[1], binary[2], binary[3], binary[4],
    );

    check_output_stream(output, &expected).await;
}

#[apply(standalone_instance_case)]
async fn test_copy_parquet_map_to_binary(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let output = execute_sql(
        &instance,
        r#"CREATE TABLE map_bin_test (
            "id" INT,
            map_data BINARY,
            ts TIMESTAMP TIME INDEX
        );"#,
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let parquet_path = find_testing_resource("/tests/data/parquet/map_to_json.parquet");
    let output = execute_sql(
        &instance,
        &format!(
            "COPY map_bin_test FROM '{}' WITH (FORMAT='parquet');",
            parquet_path
        ),
    )
    .await
    .data;
    assert!(matches!(output, OutputData::AffectedRows(5)));

    let output = execute_sql(
        &instance,
        "SELECT \"id\", CAST(map_data AS STRING) FROM map_bin_test ORDER BY \"id\";",
    )
    .await
    .data;

    let expected = r#"+----+-----------------------------------------+
| id | map_bin_test.map_data                   |
+----+-----------------------------------------+
| 1  | {"a":"1","b":"2","c":"hello"}           |
| 2  | {"x":"42","y":"test"}                   |
| 3  | {}                                      |
| 4  | {"single":"value"}                      |
| 5  | {"complex":"structure","nested":"data"} |
+----+-----------------------------------------+"#;
    check_output_stream(output, expected).await;
}

#[apply(both_instances_cases)]
async fn test_create_table_with_json_datatype(instance: Arc<dyn MockInstance>) {
    let instance = instance.frontend();

    let sql = r#"
CREATE TABLE b (
    j JSON2,
    ts TIMESTAMP TIME INDEX,
) WITH (append_mode='true')"#;
    let output = execute_sql(&instance, sql).await.data;
    assert!(matches!(output, OutputData::AffectedRows(0)));

    let output = execute_sql(&instance, "SHOW CREATE TABLE b").await.data;
    let expected = r#"
+-------+-----------------------------------+
| Table | Create Table                      |
+-------+-----------------------------------+
| b     | CREATE TABLE IF NOT EXISTS "b" (  |
|       |   "j" JSON2(                      |
|       |     max_auto_expanded_paths = 100 |
|       |   ) NULL,                         |
|       |   "ts" TIMESTAMP(3) NOT NULL,     |
|       |   TIME INDEX ("ts")               |
|       | )                                 |
|       |                                   |
|       | ENGINE=mito                       |
|       | WITH(                             |
|       |   append_mode = 'true'            |
|       | )                                 |
+-------+-----------------------------------+"#;
    check_output_stream(output, expected).await;
}

#[rstest]
#[case::mito(false)]
#[case::batched_metric(true)]
#[tokio::test(flavor = "multi_thread")]
async fn test_histogram_ingestion_storage_lifecycle(#[case] metric_engine: bool) {
    use api::greptime_proto::io::prometheus::write::v2::histogram::{Count, ZeroCount};
    use api::greptime_proto::io::prometheus::write::v2::{BucketSpan, Histogram, Sample};
    use axum::body::{Body, to_bytes};
    use http::Request;
    use prost::Message;
    use servers::http::{HttpOptions, HttpServerBuilder};
    use servers::prom_remote_write::v2::test_util as remote_write_v2;
    use servers::prom_remote_write::validation::PromValidationMode;
    use servers::prom_store::snappy_compress;
    use tower::ServiceExt;

    use crate::cluster::GreptimeDbClusterBuilder;
    use crate::test_util::build_test_prom_server;
    use crate::tests::test_util::{MockInstanceBuilder, RebuildableMockInstance, TestContext};

    common_telemetry::init_default_ut_logging();
    let builder = MockInstanceBuilder::Distributed(
        GreptimeDbClusterBuilder::new(&format!("histogram_lifecycle_{metric_engine}"))
            .await
            .with_datanodes(3),
    );
    let mut context = TestContext::new(builder).await;
    let make_router = |frontend: Arc<Instance>| {
        let builder = if metric_engine {
            build_test_prom_server(frontend.clone(), true, None)
        } else {
            HttpServerBuilder::new(HttpOptions::default())
                .with_sql_handler(frontend.clone())
                .with_prometheus_handler(frontend.clone())
                .with_prom_handler(
                    frontend.clone(),
                    None,
                    false,
                    PromValidationMode::Strict,
                    None,
                )
        };
        let server = builder.build();
        server.build(server.make_app()).unwrap()
    };
    let snapshot = |frontend: Arc<Instance>| async move {
        let mut result = Vec::new();
        for table in ["lifecycle_sample", "lifecycle_histogram"] {
            let output = execute_sql(
                &frontend,
                &format!("select * from {table} order by greptime_timestamp"),
            )
            .await;
            let OutputData::Stream(stream) = output.data else {
                panic!("expected query stream")
            };
            result.push(
                util::collect_batches(stream)
                    .await
                    .unwrap()
                    .pretty_print()
                    .unwrap(),
            );
        }
        result
    };
    let mut router = make_router(context.frontend());
    for round in 0..2 {
        let timestamp = 1_000 + round * 10_000;
        let mut labels = vec![
            ("__name__", "lifecycle_histogram"),
            ("job", "api"),
            ("service.name", "api"),
            ("区域", "西"),
        ];
        if round == 1 {
            // Exercise schema evolution after the first SST already exists.
            labels.push(("zone", "east"));
        }
        let sample = remote_write_v2::request_with_labels_and_samples(
            vec![
                ("__name__", "lifecycle_sample"),
                ("job", "api"),
                ("service.name", "api"),
                ("区域", "西"),
            ],
            vec![Sample {
                value: 42.0,
                timestamp,
                ..Default::default()
            }],
        );
        let histograms = remote_write_v2::request_with_labels_and_histograms(
            labels,
            vec![Histogram {
                timestamp,
                start_timestamp: 500,
                count: Some(Count::CountInt(9_007_199_254_740_993)),
                zero_count: Some(ZeroCount::ZeroCountInt(1)),
                zero_threshold: 0.001,
                sum: 12.5,
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 1,
                }],
                positive_deltas: vec![9_007_199_254_740_992],
                ..Default::default()
            }],
        );
        // Create the scalar table first, then add histogram storage to its physical table.
        for (request, samples, histograms) in [(sample, "1", "0"), (histograms, "0", "1")] {
            let response = router
                .clone()
                .oneshot(
                    Request::post("/v1/prometheus/write")
                        .header("Content-Encoding", "snappy")
                        .header(
                            "Content-Type",
                            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
                        )
                        .body(Body::from(
                            snappy_compress(&request.encode_to_vec()).unwrap(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.headers()["X-Prometheus-Remote-Write-Samples-Written"],
                samples
            );
            assert_eq!(
                response.headers()["X-Prometheus-Remote-Write-Histograms-Written"],
                histograms
            );
            assert_eq!(
                response.status(),
                204,
                "{:?}",
                to_bytes(response.into_body(), usize::MAX).await.unwrap()
            );
        }

        let expected = snapshot(context.frontend()).await;
        for table in &expected {
            assert!(
                table.contains("service.name") && table.contains("区域") && table.contains("西")
            );
        }
        assert!(expected[1].contains("9007199254740993"), "{}", expected[1]);
        // Rebuild before flushing, including after adding fields to the physical
        // schema: recovery must retain the columns filled into bulk writes.
        drop(router);
        context.rebuild().await;
        router = make_router(context.frontend());
        assert_eq!(snapshot(context.frontend()).await, expected, "WAL recovery");
        let storage_tables = if metric_engine {
            vec!["greptime_physical_table"]
        } else {
            vec!["lifecycle_sample", "lifecycle_histogram"]
        };
        for table in &storage_tables {
            execute_sql(
                &context.frontend(),
                &format!("admin flush_table('{table}')"),
            )
            .await;
        }
        assert_eq!(snapshot(context.frontend()).await, expected, "SST read");
        if round == 1 {
            for table in &storage_tables {
                execute_sql(
                    &context.frontend(),
                    &format!("admin compact_table('{table}', 'strict_window', 'window=3600')"),
                )
                .await;
            }
            assert_eq!(snapshot(context.frontend()).await, expected, "compaction");
            drop(router);
            context.rebuild().await;
            router = make_router(context.frontend());
            assert_eq!(snapshot(context.frontend()).await, expected, "SST reopen");
        }
    }
}

#[rstest]
#[case::unbatched(false)]
#[case::batched(true)]
#[tokio::test(flavor = "multi_thread")]
async fn test_exemplar_preserves_physical_table_routing(#[case] batching: bool) {
    use api::greptime_proto::io::prometheus::write::v2;
    use api::prom_store::remote::{Exemplar, Label, Sample, TimeSeries, WriteRequest};
    use axum::body::{Body, to_bytes};
    use http::Request;
    use prost::Message;
    use servers::prom_store::snappy_compress;
    use tower::ServiceExt;

    use crate::standalone::GreptimeDbStandaloneBuilder;
    use crate::test_util::build_test_prom_server;

    let instance = GreptimeDbStandaloneBuilder::new("exemplar_physical_routing")
        .build()
        .await;
    let frontend = instance.fe_instance();
    let server = build_test_prom_server(frontend.clone(), batching, None).build();
    let app = server.build(server.make_app()).unwrap();
    for version in [1, 2] {
        let request = WriteRequest {
            timeseries: ["a", "b"]
                .into_iter()
                .map(|suffix| TimeSeries {
                    labels: vec![
                        Label {
                            name: "__name__".into(),
                            value: format!("routed_{version}_{suffix}"),
                        },
                        Label {
                            name: "__physical_table__".into(),
                            value: format!("physical_{suffix}"),
                        },
                        Label {
                            name: "zone".into(),
                            value: String::new(),
                        },
                        Label {
                            name: "job".into(),
                            value: "api".into(),
                        },
                    ],
                    samples: vec![Sample {
                        timestamp: 1000,
                        value: 1.0,
                    }],
                    exemplars: if suffix == "a" {
                        vec![Exemplar {
                            timestamp: 1000,
                            value: 0.5,
                            labels: vec![],
                        }]
                    } else {
                        vec![]
                    },
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let (content_type, body) = if version == 1 {
            ("application/x-protobuf", request.encode_to_vec())
        } else {
            let mut converted = v2::Request {
                symbols: vec![String::new()],
                timeseries: vec![],
            };
            for series in request.timeseries {
                let mut labels_refs = Vec::new();
                for label in series.labels {
                    labels_refs.extend([
                        converted.symbols.len() as u32,
                        converted.symbols.len() as u32 + 1,
                    ]);
                    converted.symbols.extend([label.name, label.value]);
                }
                converted.timeseries.push(v2::TimeSeries {
                    labels_refs,
                    samples: vec![v2::Sample {
                        timestamp: 1000,
                        value: 1.0,
                        ..Default::default()
                    }],
                    exemplars: series
                        .exemplars
                        .into_iter()
                        .map(|e| v2::Exemplar {
                            timestamp: e.timestamp,
                            value: e.value,
                            labels_refs: vec![],
                        })
                        .collect(),
                    ..Default::default()
                });
            }
            let reserved = converted.symbols.len() as u32;
            converted.symbols.extend([
                datatypes::json::JSON2_REMAINDER_FIELD_NAME.into(),
                "abc".into(),
            ]);
            converted.timeseries[0].exemplars.push(v2::Exemplar {
                labels_refs: vec![reserved, reserved + 1],
                timestamp: 1000,
                value: 0.75,
            });
            (
                "application/x-protobuf;proto=io.prometheus.write.v2.Request",
                converted.encode_to_vec(),
            )
        };
        let response = app
            .clone()
            .oneshot(
                Request::post("/v1/prometheus/write")
                    .header("Content-Encoding", "snappy")
                    .header("Content-Type", content_type)
                    .body(Body::from(snappy_compress(&body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            204,
            "{:?}",
            to_bytes(response.into_body(), usize::MAX).await.unwrap()
        );
        if version == 2 {
            assert_eq!(
                response.headers()["x-prometheus-remote-write-samples-written"],
                "2"
            );
            assert_eq!(
                response.headers()["x-prometheus-remote-write-exemplars-written"],
                "1"
            );
        }
        for suffix in ["a", "b"] {
            let table = get_table(frontend, &format!("routed_{version}_{suffix}")).await;
            assert_eq!(
                table.table_info().meta.options.extra_options["on_physical_table"],
                format!("physical_{suffix}")
            );
        }
        let output = execute_sql(frontend, &format!(
            "SELECT count(*) FROM {METRICS_EXEMPLARS_TABLE} e JOIN physical_a m ON e.__table_id = m.__table_id AND e.__tsid = m.__tsid WHERE e.greptime_metric = 'routed_{version}_a'"
        )).await;
        check_output_stream(
            output.data,
            "+----------+\n| count(*) |\n+----------+\n| 1        |\n+----------+",
        )
        .await;
        let table = get_table(frontend, METRICS_EXEMPLARS_TABLE).await;
        let info = table.table_info();
        let ids = info.name_to_ids().unwrap();
        assert_eq!(
            ids["__table_id"],
            store_api::storage::consts::ReservedColumnId::table_id()
        );
        assert_eq!(
            ids["__tsid"],
            store_api::storage::consts::ReservedColumnId::tsid()
        );
    }
}

#[rstest]
#[case::histogram("histogram")]
#[case::schema_alias("schema_alias")]
#[case::physical_conflict("physical_conflict")]
#[tokio::test(flavor = "multi_thread")]
async fn test_exemplar_unpinned_batches(#[case] kind: &str, #[values(false, true)] batching: bool) {
    use api::greptime_proto::io::prometheus::write::v2;
    use axum::body::{Body, to_bytes};
    use http::Request;
    use prost::Message;
    use servers::prom_store::snappy_compress;
    use tower::ServiceExt;

    use crate::standalone::GreptimeDbStandaloneBuilder;
    use crate::test_util::build_test_prom_server;

    let instance = GreptimeDbStandaloneBuilder::new("exemplar_unpinned_batches")
        .build()
        .await;
    let frontend = instance.fe_instance();
    let server = build_test_prom_server(frontend.clone(), batching, None).build();
    let app = server.build(server.make_app()).unwrap();
    let mut request = v2::Request {
        symbols: vec![String::new()],
        timeseries: vec![],
    };
    let add = |request: &mut v2::Request, labels: &[(&str, &str)]| {
        let mut labels_refs = Vec::new();
        for (name, value) in labels {
            labels_refs.extend([
                request.symbols.len() as u32,
                request.symbols.len() as u32 + 1,
            ]);
            request.symbols.extend([(*name).into(), (*value).into()]);
        }
        request.timeseries.push(v2::TimeSeries {
            labels_refs,
            samples: vec![v2::Sample {
                timestamp: 1000,
                value: 1.0,
                ..Default::default()
            }],
            ..Default::default()
        });
    };
    add(&mut request, &[("__name__", "metric")]);
    request.timeseries[0].exemplars.push(v2::Exemplar {
        timestamp: 1000,
        value: 0.5,
        labels_refs: vec![],
    });
    match kind {
        "histogram" => {
            add(&mut request, &[("__name__", "unpinned")]);
            request.timeseries[1].samples.clear();
            request.timeseries[1].histograms.push(v2::Histogram {
                count: Some(v2::histogram::Count::CountInt(0)),
                timestamp: 1000,
                ..Default::default()
            });
        }
        "schema_alias" => {
            add(
                &mut request,
                &[("__name__", "unpinned"), ("left_tag", "left")],
            );
            add(
                &mut request,
                &[
                    ("__name__", "unpinned"),
                    ("__schema__", "public"),
                    ("right_tag", "right"),
                ],
            );
        }
        "physical_conflict" => {
            for (physical, job) in [("physical_a", "one"), ("physical_b", "two")] {
                execute_sql(frontend, &format!(
                    "CREATE TABLE {physical} (greptime_timestamp TIMESTAMP TIME INDEX, greptime_value DOUBLE, job STRING PRIMARY KEY) ENGINE=metric WITH ('physical_metric_table'='')"
                )).await;
                add(
                    &mut request,
                    &[
                        ("__name__", "unpinned"),
                        ("__physical_table__", physical),
                        ("job", job),
                    ],
                );
            }
        }
        _ => unreachable!(),
    }
    let response = app
        .oneshot(
            Request::post("/v1/prometheus/write")
                .header("Content-Encoding", "snappy")
                .header(
                    "Content-Type",
                    "application/x-protobuf;proto=io.prometheus.write.v2.Request",
                )
                .body(Body::from(
                    snappy_compress(&request.encode_to_vec()).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        204,
        "{:?}",
        to_bytes(response.into_body(), usize::MAX).await.unwrap()
    );
    assert_eq!(
        response.headers()["x-prometheus-remote-write-samples-written"],
        if kind == "histogram" { "1" } else { "3" }
    );
    assert_eq!(
        response.headers()["x-prometheus-remote-write-histograms-written"],
        if kind == "histogram" { "1" } else { "0" }
    );
    assert_eq!(
        response.headers()["x-prometheus-remote-write-exemplars-written"],
        "1"
    );
    let filter = match kind {
        "histogram" => "greptime_native_histogram IS NOT NULL",
        "schema_alias" => "left_tag = 'left' OR right_tag = 'right'",
        "physical_conflict" => "job IN ('one', 'two')",
        _ => unreachable!(),
    };
    let output = execute_sql(
        frontend,
        &format!("SELECT count(*) FROM unpinned WHERE {filter}"),
    )
    .await;
    check_output_stream(
        output.data,
        &format!(
            "+----------+\n| count(*) |\n+----------+\n| {}        |\n+----------+",
            if kind == "histogram" { 1 } else { 2 }
        ),
    )
    .await;
}

#[rstest]
#[case::lowercase("sparse", true, true, 9)]
#[case::uppercase("SPARSE", true, true, 9)]
#[case::mixed_case("SpArSe", true, true, 9)]
#[case::dense("dense", true, false, 9)]
#[case::not_append_only("sparse", false, false, 9)]
#[case::seconds("sparse", true, true, 0)]
#[case::milliseconds("sparse", true, true, 3)]
#[case::microseconds("sparse", true, true, 6)]
#[tokio::test(flavor = "multi_thread")]
async fn test_exemplar_precreated_table_options(
    #[case] encoding: &str,
    #[case] append_mode: bool,
    #[case] accepted: bool,
    #[case] precision: u32,
) {
    use std::collections::BTreeMap;

    use servers::exemplar::{Exemplar, ExemplarBatch};
    use servers::query_handler::PromStoreProtocolHandler;

    use crate::standalone::GreptimeDbStandaloneBuilder;

    let instance = GreptimeDbStandaloneBuilder::new("exemplar_precreated_table_options")
        .build()
        .await;
    let frontend = instance.fe_instance();
    execute_sql(frontend, "CREATE TABLE source_physical (ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE=metric WITH ('physical_metric_table'='')").await;
    execute_sql(frontend, "CREATE TABLE metric_source (job STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE=metric WITH ('on_physical_table'='source_physical')").await;
    execute_sql(frontend, &format!(
        "CREATE TABLE {METRICS_EXEMPLARS_TABLE} (__table_id INT UNSIGNED NOT NULL, __tsid BIGINT UNSIGNED NOT NULL, greptime_metric STRING, greptime_timestamp TIMESTAMP({precision}) TIME INDEX, greptime_value DOUBLE, greptime_exemplar_labels JSON2, PRIMARY KEY (__table_id, __tsid, greptime_metric)) ENGINE=mito WITH ('append_mode'='{append_mode}', 'primary_key_encoding'='{encoding}', 'compaction.type'='twcs')"
    )).await;
    let request = ExemplarBatch::try_new(vec![Exemplar {
        metric: "metric_source".into(),
        series_labels: BTreeMap::from([("job".into(), "api".into())]).into(),
        timestamp: 1_234_567_890,
        value: 2.0,
        labels: BTreeMap::new(),
    }])
    .unwrap();
    let result = frontend
        .write_exemplars_prepared(request, QueryContext::arc())
        .await;
    if accepted {
        assert_eq!(result.unwrap().extract_rows_and_cost().0, 1);
    } else {
        let error = result.unwrap_err();
        assert_eq!(error.status_code(), StatusCode::InvalidArguments);
        assert!(
            error.output_msg().contains(&format!(
                "{METRICS_EXEMPLARS_TABLE} requires Mito, append_mode=true and primary_key_encoding=sparse"
            )),
            "{error:?}"
        );
    }
    let table = get_table(frontend, METRICS_EXEMPLARS_TABLE).await;
    // Invalid destinations must fail before auto-ALTER adds the inherited label.
    assert_eq!(
        table.schema().column_schema_by_name("job").is_some(),
        accepted
    );
    let sql = if accepted {
        let timestamp = 1_234_567_890 / 10_i64.pow(9 - precision);
        format!(
            "SELECT count(*) FROM {METRICS_EXEMPLARS_TABLE} WHERE job = 'api' AND greptime_value = 2.0 AND CAST(greptime_timestamp AS BIGINT) = {timestamp}"
        )
    } else {
        format!("SELECT count(*) FROM {METRICS_EXEMPLARS_TABLE}")
    };
    let output = execute_sql(frontend, &sql).await;
    check_output_stream(
        output.data,
        &format!(
            "+----------+\n| count(*) |\n+----------+\n| {}        |\n+----------+",
            usize::from(accepted)
        ),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_exemplar_source_identity_policy() {
    use std::collections::BTreeMap;

    use servers::exemplar::{Exemplar, ExemplarBatch};
    use servers::query_handler::PromStoreProtocolHandler;

    use crate::standalone::GreptimeDbStandaloneBuilder;

    let instance = GreptimeDbStandaloneBuilder::new("exemplar_source_identity")
        .build()
        .await;
    let frontend = instance.fe_instance();
    let request = |name: &str| {
        ExemplarBatch::try_new(vec![Exemplar {
            metric: name.into(),
            series_labels: BTreeMap::from([("job".into(), "api".into())]).into(),
            timestamp: 1,
            value: 2.0,
            labels: BTreeMap::new(),
        }])
        .unwrap()
    };
    execute_sql(
        frontend,
        "CREATE TABLE ordinary_source (ts TIMESTAMP TIME INDEX, val DOUBLE)",
    )
    .await;
    for name in ["missing_source", "ordinary_source"] {
        let error = frontend
            .write_exemplars_prepared(request(name), QueryContext::arc())
            .await
            .unwrap_err();
        assert!(
            error
                .output_msg()
                .contains("existing logical metric-engine table"),
            "{error:?}"
        );
    }
    assert!(
        frontend
            .catalog_manager()
            .table(
                DEFAULT_CATALOG_NAME,
                "public",
                METRICS_EXEMPLARS_TABLE,
                None
            )
            .await
            .unwrap()
            .is_none()
    );
    execute_sql(frontend, "CREATE TABLE source_physical (ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE=metric WITH ('physical_metric_table'='')").await;
    let create = "CREATE TABLE metric_source (job STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE=metric WITH ('on_physical_table'='source_physical')";
    execute_sql(frontend, create).await;
    let source = get_table(frontend, "metric_source").await.table_info();
    // A metric write's captured table ID must not be replaced by a later name lookup.
    execute_sql(frontend, "DROP TABLE metric_source").await;
    execute_sql(frontend, create).await;
    let replacement = get_table(frontend, "metric_source").await.table_info();
    assert_ne!(source.table_id(), replacement.table_id());
    let missing_tag_request = ExemplarBatch::try_new(vec![Exemplar {
        metric: "metric_source".into(),
        series_labels: BTreeMap::from([
            ("job".into(), "api".into()),
            ("new_tag".into(), "present".into()),
        ])
        .into(),
        timestamp: 1,
        value: 2.0,
        labels: BTreeMap::new(),
    }])
    .unwrap();
    assert!(
        frontend
            .write_exemplars_with_sources(
                missing_tag_request,
                QueryContext::arc(),
                std::slice::from_ref(&source),
            )
            .await
            .is_err()
    );
    let after = get_table(frontend, "metric_source").await.table_info();
    assert_eq!(
        replacement, after,
        "reconciliation must not alter a replacement table"
    );
    frontend
        .write_exemplars_with_sources(
            request("metric_source"),
            QueryContext::arc(),
            std::slice::from_ref(&source),
        )
        .await
        .unwrap();
    frontend
        .write_exemplars_prepared(request("metric_source"), QueryContext::arc())
        .await
        .unwrap();
    let table = get_table(frontend, METRICS_EXEMPLARS_TABLE).await;
    let info = table.table_info();
    assert_eq!(
        info.meta
            .schema
            .column_schemas()
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        [
            "__table_id",
            "__tsid",
            "greptime_metric",
            "job",
            "greptime_value",
            "greptime_timestamp",
            "greptime_exemplar_labels",
        ]
    );
    assert_eq!(info.meta.primary_key_indices, [0, 1, 2, 3]);
    let output = execute_sql(
        frontend,
        &format!("SELECT __table_id FROM {METRICS_EXEMPLARS_TABLE} ORDER BY __table_id"),
    )
    .await;
    let OutputData::Stream(stream) = output.data else {
        panic!("expected stream")
    };
    let batches = util::collect_batches(stream).await.unwrap();
    let ids = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<datatypes::arrow::datatypes::UInt32Type>()
                .values()
                .to_vec()
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, vec![source.table_id(), replacement.table_id()]);
}

#[rstest]
#[case::completed(false)]
#[case::cancelled(true)]
#[tokio::test]
async fn test_compaction_tasks_sql_lifecycle(#[case] cancel: bool) {
    use crate::standalone::GreptimeDbStandaloneBuilder;

    let instance = GreptimeDbStandaloneBuilder::new("compaction_tasks_sql_lifecycle")
        .build()
        .await;
    check_compaction_tasks_sql_lifecycle(
        instance.fe_instance(),
        instance.datanode.region_server(),
        0,
        None,
        cancel,
    )
    .await;
}

#[rstest]
#[case::completed(false)]
#[case::cancelled(true)]
#[tokio::test]
async fn test_compaction_tasks_distributed_sql_lifecycle(#[case] cancel: bool) {
    use common_meta::peer::Peer;
    use meta_srv::error::Result as MetaResult;
    use meta_srv::metasrv::SelectorContext;
    use meta_srv::selector::{Selector, SelectorOptions};

    use crate::cluster::GreptimeDbClusterBuilder;
    use crate::test_util::PEER_PLACEHOLDER_ADDR;

    struct CompactionNodeSelector;

    #[async_trait::async_trait]
    impl Selector for CompactionNodeSelector {
        type Context = SelectorContext;
        type Output = Vec<Peer>;

        async fn select(
            &self,
            _ctx: &Self::Context,
            _opts: SelectorOptions<'_>,
        ) -> MetaResult<Self::Output> {
            Ok(vec![Peer {
                id: 1,
                addr: PEER_PLACEHOLDER_ADDR.to_string(),
            }])
        }
    }

    let cluster = GreptimeDbClusterBuilder::new("compaction_tasks_distributed_sql_lifecycle")
        .await
        .with_datanodes(2)
        // Only node 1 gets the gated engine; place the table there deterministically.
        .with_meta_selector(Arc::new(CompactionNodeSelector))
        .build(false)
        .await;
    assert_eq!(cluster.datanode_instances.len(), 2);
    check_compaction_tasks_sql_lifecycle(
        cluster.fe_instance(),
        cluster.datanode_instances[&1].region_server(),
        1,
        Some(2),
        cancel,
    )
    .await;
}

/// Exercises SQL -> catalog -> datanode inspection -> live scheduler state.
async fn check_compaction_tasks_sql_lifecycle(
    frontend: &Arc<Instance>,
    mut region_server: RegionServer,
    node_id: u64,
    other_node_id: Option<u64>,
    cancel: bool,
) {
    use std::time::Duration;

    use common_recordbatch::RecordBatches;
    use mito2::config::MitoConfig;
    use mito2::engine::listener::CompactionListener;
    use mito2::test_util::TestEnv;

    struct Release(Arc<CompactionListener>);

    impl Drop for Release {
        fn drop(&mut self) {
            self.0.wake();
        }
    }

    async fn rows(frontend: &Arc<Instance>, sql: &str) -> RecordBatches {
        let output = execute_sql(frontend, sql).await;
        match output.data {
            OutputData::Stream(stream) => RecordBatches::try_collect(stream).await.unwrap(),
            OutputData::RecordBatches(batches) => batches,
            _ => panic!("expected query output"),
        }
    }

    let listener = Arc::new(CompactionListener::default());
    let release = Release(listener.clone());
    let mut env = TestEnv::new().await.with_node_id(node_id);
    let engine = env
        .create_engine_with(
            MitoConfig {
                min_compaction_interval: Duration::from_secs(3600),
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            None,
        )
        .await;
    // Install a real engine with a deterministic merge gate before creating any user table.
    region_server.register_engine(Arc::new(engine.clone()));
    execute_sql(frontend, "CREATE TABLE compact_inspect (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, val DOUBLE) WITH ('compaction.type' = 'twcs', 'compaction.twcs.trigger_file_num' = '100')").await;
    for value in [1, 2] {
        execute_sql(
            frontend,
            &format!("INSERT INTO compact_inspect VALUES ('a', 0, {value}), ('a', 1000, {value})"),
        )
        .await;
        execute_sql(frontend, "ADMIN FLUSH_TABLE('compact_inspect')").await;
    }
    let before = rows(frontend, "SELECT * FROM compact_inspect ORDER BY ts")
        .await
        .pretty_print()
        .unwrap();
    let compact = {
        let frontend = frontend.clone();
        tokio::spawn(async move {
            SqlQueryHandler::do_query(
                frontend.as_ref(),
                "ADMIN COMPACT_TABLE('compact_inspect', 'strict_window', 'window=3600')",
                QueryContext::arc(),
            )
            .await
            .remove(0)
        })
    };
    tokio::time::timeout(Duration::from_secs(20), listener.wait_handle_finished())
        .await
        .unwrap();
    let live_tasks = engine.inspect_compaction_tasks(&[]).await.unwrap();
    assert_eq!(live_tasks.len(), 1);
    assert_eq!(live_tasks[0].state.as_ref(), "running");
    assert_eq!(live_tasks[0].node_id, Some(node_id));
    // Input SST bounds are inclusive; strict-window output bounds are [start, end).
    let ranges = rows(frontend, &format!("SELECT input_time_start, input_time_end, output_time_start, output_time_end FROM information_schema.compaction_tasks WHERE node_id = {node_id} AND input_time_end = CAST('1970-01-01T00:00:01Z' AS TIMESTAMP(9))")).await;
    assert_eq!(
        ranges.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    let range_batch = ranges.iter().find(|batch| batch.num_rows() > 0).unwrap();
    for (index, expected) in [0, 1_000_000_000, 0, 3_600_000_000_000i64]
        .into_iter()
        .enumerate()
    {
        let values = range_batch
            .column(index)
            .as_any()
            .downcast_ref::<datatypes::arrow::array::TimestampNanosecondArray>()
            .unwrap();
        assert_eq!(values.iter().collect::<Vec<_>>(), vec![Some(expected)]);
    }
    let snapshot = rows(frontend, &format!("SELECT task_id, trigger_type, state, input_files, request_options, effective_options, node_id FROM information_schema.compaction_tasks WHERE trigger_type = 'manual' AND node_id = {node_id} LIMIT 1")).await;
    assert_eq!(snapshot.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let snapshot = snapshot.iter().find(|batch| batch.num_rows() > 0).unwrap();
    assert_eq!(
        snapshot.column(0).as_string::<i32>().value(0),
        live_tasks[0].task_id.as_ref()
    );
    assert_eq!(snapshot.column(1).as_string::<i32>().value(0), "manual");
    assert_eq!(snapshot.column(2).as_string::<i32>().value(0), "running");
    assert_eq!(
        snapshot
            .column(3)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        2
    );
    let request: serde_json::Value =
        serde_json::from_str(snapshot.column(4).as_string::<i32>().value(0)).unwrap();
    assert_eq!(request["type"], "strict_window");
    assert_eq!(request["window_seconds"], 3600);
    let effective: serde_json::Value =
        serde_json::from_str(snapshot.column(5).as_string::<i32>().value(0)).unwrap();
    assert_eq!(effective["time_window_seconds"], 3600);
    assert_eq!(
        snapshot
            .column(6)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        node_id
    );
    assert_eq!(
        rows(
            frontend,
            "SELECT task_id FROM information_schema.compaction_tasks WHERE node_id IS NULL"
        )
        .await
        .iter()
        .map(|batch| batch.num_rows())
        .sum::<usize>(),
        0
    );
    let nodes = rows(
        frontend,
        "SELECT node_id FROM information_schema.compaction_tasks",
    )
    .await;
    assert_eq!(nodes.iter().map(|batch| batch.num_rows()).sum::<usize>(), 1);
    assert_eq!(
        nodes
            .iter()
            .find(|batch| batch.num_rows() > 0)
            .unwrap()
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        node_id
    );
    if let Some(other_node_id) = other_node_id {
        let count = rows(frontend, &format!(
            "SELECT count(*) FROM information_schema.compaction_tasks WHERE node_id = {other_node_id}"
        )).await.pretty_print().unwrap();
        assert_eq!(
            count,
            "+----------+\n| count(*) |\n+----------+\n| 0        |\n+----------+"
        );
    }
    for sql in [
        "SELECT count(*) FROM information_schema.compaction_tasks",
        "SELECT count(*) FROM information_schema.compaction_tasks WHERE state = 'running'",
    ] {
        let count = rows(frontend, sql).await.pretty_print().unwrap();
        assert_eq!(
            count,
            "+----------+\n| count(*) |\n+----------+\n| 1        |\n+----------+"
        );
    }
    assert_eq!(rows(frontend, "SELECT task_id FROM information_schema.compaction_tasks WHERE node_id = 18446744073709551615").await.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
    let task_id = snapshot.column(0).as_string::<i32>().value(0);
    let region_id = live_tasks[0].region_id.as_u64();
    let cancel_sql = format!("ADMIN cancel_region_compaction({region_id}, '{task_id}')");
    if cancel {
        for (sql, expected) in [
            (
                format!("ADMIN cancel_region_compaction({region_id}, 'stale-task-id')"),
                0,
            ),
            (cancel_sql.clone(), 1),
            (cancel_sql.clone(), 1),
        ] {
            let result = tokio::time::timeout(Duration::from_secs(10), rows(frontend, &sql))
                .await
                .expect("SQL compaction cancellation did not return");
            assert_eq!(
                result.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                1
            );
            let batch = result.iter().find(|batch| batch.num_rows() > 0).unwrap();
            assert_eq!(
                batch
                    .column(0)
                    .as_primitive::<datatypes::arrow::datatypes::UInt64Type>()
                    .value(0),
                expected
            );
        }
        assert_eq!(
            engine.inspect_compaction_tasks(&[]).await.unwrap()[0]
                .state
                .as_ref(),
            "cancelling"
        );
    }
    drop(release);
    let result = tokio::time::timeout(Duration::from_secs(20), compact)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        result.is_err(),
        cancel,
        "unexpected COMPACT_TABLE outcome: {result:?}"
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if engine
                .inspect_compaction_tasks(&[])
                .await
                .unwrap()
                .is_empty()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        rows(
            frontend,
            "SELECT task_id FROM information_schema.compaction_tasks"
        )
        .await
        .iter()
        .map(|b| b.num_rows())
        .sum::<usize>(),
        0
    );
    if cancel {
        let result = tokio::time::timeout(Duration::from_secs(10), rows(frontend, &cancel_sql))
            .await
            .expect("completed task cancellation did not return");
        assert_eq!(
            result.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            1
        );
        let batch = result.iter().find(|batch| batch.num_rows() > 0).unwrap();
        assert_eq!(
            batch
                .column(0)
                .as_primitive::<datatypes::arrow::datatypes::UInt64Type>()
                .value(0),
            0
        );
    }
    assert_eq!(
        before,
        rows(frontend, "SELECT * FROM compact_inspect ORDER BY ts")
            .await
            .pretty_print()
            .unwrap()
    );
    execute_sql(frontend, "DROP TABLE compact_inspect").await;
}

#[apply(both_instances_cases)]
async fn test_compaction_tasks_empty_and_node_pruning(instance: Arc<dyn MockInstance>) {
    let frontend = instance.frontend();
    for sql in [
        "SELECT task_id FROM information_schema.compaction_tasks",
        "SELECT task_id FROM information_schema.compaction_tasks WHERE node_id = 18446744073709551615 LIMIT 1",
        "SELECT task_id FROM information_schema.compaction_tasks WHERE state = 'running' AND region_id = 0",
    ] {
        let output = execute_sql(&frontend, sql).await;
        let batches = match output.data {
            OutputData::Stream(stream) => common_recordbatch::RecordBatches::try_collect(stream)
                .await
                .unwrap(),
            OutputData::RecordBatches(batches) => batches,
            _ => panic!("expected query output"),
        };
        assert_eq!(
            batches.iter().map(|b| b.num_rows()).sum::<usize>(),
            0,
            "{sql}"
        );
    }
}

async fn create_exemplar_source(frontend: &Arc<Instance>, schema: &str, name: &str) {
    execute_sql(frontend, &format!(
        "CREATE TABLE IF NOT EXISTS {schema}.exemplar_sources (greptime_timestamp TIMESTAMP(9) TIME INDEX, greptime_value DOUBLE) ENGINE=metric WITH ('physical_metric_table'='')"
    )).await;
    execute_sql(frontend, &format!(
        "CREATE TABLE {schema}.{name} (greptime_timestamp TIMESTAMP(9) TIME INDEX, greptime_value DOUBLE) ENGINE=metric WITH ('on_physical_table'='exemplar_sources')"
    )).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_exemplar_source_tag_reconciliation() {
    use std::collections::BTreeMap;

    use servers::exemplar::query::Query;
    use servers::exemplar::{Exemplar, ExemplarBatch};
    use servers::prometheus_handler::PrometheusHandler;
    use servers::query_handler::PromStoreProtocolHandler;
    use table::requests::AUTO_CREATE_TABLE_KEY;

    use crate::standalone::GreptimeDbStandaloneBuilder;

    let instance = GreptimeDbStandaloneBuilder::new("exemplar_source_tags")
        .build()
        .await;
    let frontend = instance.fe_instance();
    for name in ["first", "second"] {
        create_exemplar_source(frontend, "public", name).await;
    }
    let exemplar = |metric: &str, tag: &str, value: &str| Exemplar {
        metric: metric.into(),
        series_labels: BTreeMap::from([(tag.into(), value.into())]).into(),
        timestamp: 1,
        value: 1.0,
        labels: BTreeMap::from([("trace_id".into(), "trace".into())]),
    };
    let exemplars = vec![
        exemplar("first", "first_only", ""),
        exemplar("second", "second_only", "present"),
        exemplar("first", "later", "present"),
    ];
    let requests = ExemplarBatch::try_new(exemplars.clone()).unwrap();
    let tsids = exemplars
        .iter()
        .map(|exemplar| exemplar.tsid().to_string())
        .collect::<Vec<_>>();
    frontend
        .write_exemplars_prepared(requests, QueryContext::arc())
        .await
        .unwrap();
    let mut source_ids = BTreeMap::new();
    for (name, expected) in [
        ("first", vec!["first_only", "later"]),
        ("second", vec!["second_only"]),
    ] {
        let info = get_table(frontend, name).await.table_info();
        source_ids.insert(name, info.table_id());
        let tags = info
            .meta
            .primary_key_indices
            .iter()
            .map(|&index| info.meta.schema.column_schemas()[index].name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(tags, expected);
        assert!(info.meta.schema.column_schema_by_name("trace_id").is_none());
        let output = execute_sql(frontend, &format!("SELECT COUNT(*) FROM {name}")).await;
        check_output_stream(
            output.data,
            "+----------+\n| count(*) |\n+----------+\n| 0        |\n+----------+",
        )
        .await;
    }
    let query = || Query::parse("first + second".into(), "0", "1", "public").unwrap();
    let before = frontend
        .query_exemplars(query(), QueryContext::arc())
        .await
        .unwrap();
    assert_eq!(before.len(), 3);
    for (exemplar, tsid) in exemplars.iter().zip(tsids) {
        let mut expected = (*exemplar.series_labels).clone();
        expected.insert("__name__".into(), exemplar.metric.to_string());
        expected.insert(
            "__table_id".into(),
            source_ids[exemplar.metric.as_ref()].to_string(),
        );
        expected.insert("__tsid".into(), tsid);
        assert!(before.iter().any(|series| series.series_labels == expected));
    }

    // Disabled automatic DDL and malformed values must not add source tags.
    let source = get_table(frontend, "first").await.table_info();
    let mut ctx = QueryContext::arc().fork();
    ctx.set_extension(AUTO_CREATE_TABLE_KEY, "false");
    let blocked = ExemplarBatch::try_new(vec![exemplar("first", "blocked", "present")]).unwrap();
    assert!(
        frontend
            .write_exemplars_prepared(blocked, Arc::new(ctx))
            .await
            .is_err()
    );
    assert!(ExemplarBatch::try_new(vec![exemplar("first", "__table_id", "present")]).is_err());
    let after = get_table(frontend, "first").await.table_info();
    assert_eq!(source, after);

    execute_sql(frontend, "CREATE TABLE conflict_physical (ts TIMESTAMP TIME INDEX, occupied_field DOUBLE) ENGINE=metric WITH ('physical_metric_table'='')").await;
    execute_sql(frontend, "CREATE TABLE conflicting_source (ts TIMESTAMP TIME INDEX, occupied_field DOUBLE) ENGINE=metric WITH ('on_physical_table'='conflict_physical')").await;
    let request = ExemplarBatch::try_new(vec![exemplar(
        "conflicting_source",
        "occupied_field",
        "present",
    )])
    .unwrap();
    let error = frontend
        .write_exemplars_prepared(request, QueryContext::arc())
        .await
        .unwrap_err();
    assert!(
        error.output_msg().contains("must be a string tag"),
        "{error}"
    );
    // Missing sources retain all tags; recreated sources define the exact query's tag projection.
    execute_sql(frontend, "DROP TABLE first").await;
    let missing = frontend
        .query_exemplars(query(), QueryContext::arc())
        .await
        .unwrap();
    assert_eq!(before, missing);
    create_exemplar_source(frontend, "public", "first").await;
    let after = frontend
        .query_exemplars(query(), QueryContext::arc())
        .await
        .unwrap();
    let mut pruned = before.clone();
    for series in &mut pruned {
        series.series_labels.remove("first_only");
        series.series_labels.remove("later");
    }
    assert_eq!(pruned, after);
    assert_eq!(
        after.len(),
        3,
        "stored IDs must keep pruned series distinct"
    );
    let filtered = frontend
        .query_exemplars(
            Query::parse("first{later=\"present\"}".into(), "0", "1", "public").unwrap(),
            QueryContext::arc(),
        )
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert!(!filtered[0].series_labels.contains_key("later"));
    assert_eq!(
        filtered[0].series_labels["__table_id"],
        source_ids["first"].to_string()
    );
    for expression in [
        "{__name__=~\"first|second\"}",
        "first + {__name__=~\"second\"}",
        "first + second + missing",
    ] {
        let broad = frontend
            .query_exemplars(
                Query::parse(expression.into(), "0", "1", "public").unwrap(),
                QueryContext::arc(),
            )
            .await
            .unwrap();
        assert_eq!(before, broad, "{expression}");
    }
}

#[rstest]
#[case::standalone(false, false, false, false)]
#[case::standalone_batched(false, true, false, false)]
#[case::distributed_batched(true, true, false, false)]
#[case::precreated_json_settings(false, true, true, false)]
#[case::standalone_batched_sync(false, true, false, true)]
#[case::distributed_batched_sync(true, true, false, true)]
#[test]
fn test_exemplar_protocol_storage_lifecycle(
    #[case] distributed: bool,
    #[case] batching: bool,
    #[case] precreated: bool,
    #[case] sync: bool,
) {
    temp_env::with_var(
        "PENDING_ROWS_BATCH_SYNC",
        Some(if sync { "true" } else { "false" }),
        || {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(exemplar_protocol_storage_lifecycle(
                    distributed,
                    batching,
                    precreated,
                ));
        },
    );
}

async fn exemplar_protocol_storage_lifecycle(distributed: bool, batching: bool, precreated: bool) {
    use api::prom_store::remote::{Exemplar, Label, Sample, TimeSeries, WriteRequest};
    use axum::body::{Body, to_bytes};
    use frontend::service_config::BatcherOptions;
    use http::Request;
    use prost::Message;
    use servers::batcher::BatchingProtocol;
    use servers::http::{HttpOptions, HttpServerBuilder};
    use servers::prom_remote_write::v2::test_util as v2;
    use servers::prom_remote_write::validation::PromValidationMode;
    use servers::prom_store::snappy_compress;
    use tower::ServiceExt;

    use crate::cluster::GreptimeDbClusterBuilder;
    use crate::standalone::GreptimeDbStandaloneBuilder;
    use crate::test_util::build_test_prom_server;
    use crate::tests::test_util::{MockInstanceBuilder, RebuildableMockInstance, TestContext};

    let name = format!("exemplar_lifecycle_{distributed}_{batching}_{precreated}");
    let protocols = if batching {
        vec![BatchingProtocol::Prom, BatchingProtocol::Otlp]
    } else {
        Vec::new()
    };
    let table_batcher = BatcherOptions {
        protocols: protocols.clone(),
        pending_rows_flush_interval: std::time::Duration::from_millis(20),
        ..Default::default()
    };
    let builder = if distributed {
        MockInstanceBuilder::Distributed(
            GreptimeDbClusterBuilder::new(&name)
                .await
                .with_datanodes(3)
                .with_table_batcher(table_batcher),
        )
    } else {
        MockInstanceBuilder::Standalone(
            GreptimeDbStandaloneBuilder::new(&name).with_table_batcher(table_batcher),
        )
    };
    let mut context = TestContext::new(builder).await;
    if precreated {
        execute_sql(
            &context.frontend(),
            &format!(
                "CREATE TABLE {METRICS_EXEMPLARS_TABLE} (
            __table_id INT UNSIGNED NOT NULL,
            __tsid BIGINT UNSIGNED NOT NULL,
            greptime_timestamp TIMESTAMP(6) TIME INDEX,
            greptime_metric STRING,
            greptime_value DOUBLE,
            greptime_exemplar_labels JSON2(max_auto_expanded_paths = 0, trace_id STRING),
            PRIMARY KEY (__table_id, __tsid, greptime_metric)
        ) WITH ('append_mode'='true', 'primary_key_encoding'='sparse', 'sst_format'='primary_key')"
            ),
        )
        .await;
    }
    let router = |frontend: Arc<Instance>| {
        let builder = if batching {
            build_test_prom_server(frontend.clone(), true, None)
        } else {
            HttpServerBuilder::new(HttpOptions::default())
                .with_prometheus_handler(frontend.clone())
                .with_prom_handler(
                    frontend.clone(),
                    None,
                    true,
                    PromValidationMode::Strict,
                    None,
                )
        };
        let server = builder
            .with_batching_protocols(protocols.clone())
            .with_otlp_handler(frontend, true)
            .build();
        server.build(server.make_app()).unwrap()
    };
    let mut app = router(context.frontend());
    let request = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "exemplar_metric".into(),
                },
                Label {
                    name: "job".into(),
                    value: "api".into(),
                },
            ],
            samples: vec![Sample {
                timestamp: 1720000000123,
                value: 1.0,
            }],
            exemplars: vec![
                Exemplar {
                    timestamp: i64::MAX,
                    ..Default::default()
                },
                Exemplar {
                    timestamp: 1720000000123,
                    value: 0.32,
                    labels: vec![Label {
                        name: "trace_id".into(),
                        value: "abc".into(),
                    }],
                },
            ],
            ..Default::default()
        }],
        ..Default::default()
    };
    for _ in 0..2 {
        let response = app
            .clone()
            .oneshot(
                Request::post("/v1/prometheus/write")
                    .header("Content-Encoding", "snappy")
                    .header("Content-Type", "application/x-protobuf")
                    .body(Body::from(
                        snappy_compress(&request.encode_to_vec()).unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        assert_eq!(
            status,
            204,
            "{:?}",
            to_bytes(response.into_body(), usize::MAX).await.unwrap()
        );
    }
    // Exemplar-only series require an existing source and must not register a sample kind.
    create_exemplar_source(&context.frontend(), "public", "retained_exemplar").await;
    let mut request = v2::request_with_labels_and_samples(
        vec![("__name__", "retained_exemplar"), ("zone", "east")],
        vec![],
    );
    request.timeseries[0].exemplars.push(
        api::greptime_proto::io::prometheus::write::v2::Exemplar {
            timestamp: i64::MAX,
            ..Default::default()
        },
    );
    request.timeseries[0].exemplars.push(
        api::greptime_proto::io::prometheus::write::v2::Exemplar {
            timestamp: 1720000000124,
            value: 2.0,
            ..Default::default()
        },
    );
    let response = app
        .clone()
        .oneshot(
            Request::post("/v1/prometheus/write")
                .header("Content-Encoding", "snappy")
                .header(
                    "Content-Type",
                    "application/x-protobuf;proto=io.prometheus.write.v2.Request",
                )
                .body(Body::from(
                    snappy_compress(&request.encode_to_vec()).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    assert_eq!(
        status,
        204,
        "{:?}",
        to_bytes(response.into_body(), usize::MAX).await.unwrap()
    );
    assert_eq!(
        headers
            .get("x-prometheus-remote-write-exemplars-written")
            .unwrap(),
        "1"
    );
    assert_eq!(
        headers
            .get("x-prometheus-remote-write-samples-written")
            .unwrap(),
        "0"
    );
    let output = execute_sql(
        &context.frontend(),
        "SELECT COUNT(*) FROM retained_exemplar",
    )
    .await;
    check_output_stream(
        output.data,
        "+----------+\n| count(*) |\n+----------+\n| 0        |\n+----------+",
    )
    .await;

    let source = get_table(&context.frontend(), "retained_exemplar")
        .await
        .table_info();
    assert!(source.meta.schema.column_schema_by_name("zone").is_some());
    create_exemplar_source(&context.frontend(), "public", "v1_exemplar_only").await;
    let request = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "v1_exemplar_only".into(),
                },
                Label {
                    name: "v1_tag".into(),
                    value: "present".into(),
                },
            ],
            exemplars: vec![Exemplar {
                timestamp: 1720000000124,
                value: 2.0,
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let response = app
        .clone()
        .oneshot(
            Request::post("/v1/prometheus/write")
                .header("Content-Encoding", "snappy")
                .header("Content-Type", "application/x-protobuf")
                .body(Body::from(
                    snappy_compress(&request.encode_to_vec()).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        204,
        "{:?}",
        to_bytes(response.into_body(), usize::MAX).await.unwrap()
    );
    let source = get_table(&context.frontend(), "v1_exemplar_only")
        .await
        .table_info();
    assert!(source.meta.schema.column_schema_by_name("v1_tag").is_some());
    let output = execute_sql(&context.frontend(), "SELECT COUNT(*) FROM v1_exemplar_only").await;
    check_output_stream(
        output.data,
        "+----------+\n| count(*) |\n+----------+\n| 0        |\n+----------+",
    )
    .await;

    use otel_arrow_rust::proto::opentelemetry::collector::metrics::v1::ExportMetricsServiceRequest;
    use otel_arrow_rust::proto::opentelemetry::metrics::v1 as otlp;
    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![otlp::ResourceMetrics {
            scope_metrics: vec![otlp::ScopeMetrics {
                metrics: vec![otlp::Metric {
                    name: "otlp_exemplar".into(),
                    data: Some(otlp::metric::Data::Gauge(otlp::Gauge {
                        data_points: vec![otlp::NumberDataPoint {
                            time_unix_nano: 1720000000999999999,
                            value: Some(otlp::number_data_point::Value::AsDouble(10.0)),
                            exemplars: vec![
                                otlp::Exemplar::default(),
                                otlp::Exemplar {
                                    time_unix_nano: 1720000000123456789,
                                    value: Some(otlp::exemplar::Value::AsDouble(0.5)),
                                    trace_id: vec![0xab; 16],
                                    ..Default::default()
                                },
                            ],
                            ..Default::default()
                        }],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let response = app
        .clone()
        .oneshot(
            Request::post("/v1/otlp/v1/metrics")
                .header("Content-Type", "application/x-protobuf")
                .body(Body::from(request.encode_to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        200,
        "{:?}",
        to_bytes(response.into_body(), usize::MAX).await.unwrap()
    );

    let expression = urlencoding::encode(
        "topk(scalar(retained_exemplar), rate(exemplar_metric{job=\"api\"}[5m])) + otlp_exemplar",
    );
    let path = format!(
        "/v1/prometheus/api/v1/query_exemplars?query={expression}&start=1720000000.123&end=1720000000.124"
    );
    let mut baseline = None;
    for phase in ["memory", "wal", "sst", "compaction", "reopen"] {
        match phase {
            "wal" | "reopen" => {
                drop(app);
                context.rebuild().await;
                app = router(context.frontend());
            }
            "sst" => {
                execute_sql(
                    &context.frontend(),
                    &format!("admin flush_table('{METRICS_EXEMPLARS_TABLE}')"),
                )
                .await;
            }
            "compaction" => {
                execute_sql(
                    &context.frontend(),
                    &format!("admin compact_table('{METRICS_EXEMPLARS_TABLE}', 'strict_window', 'window=3600')"),
                )
                .await;
            }
            _ => {}
        }
        let response = app
            .clone()
            .oneshot(Request::get(&path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(status, 200, "{phase}: {}", String::from_utf8_lossy(&bytes));
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["status"], "success", "{phase}: {value}");
        for series in value["data"].as_array().unwrap() {
            let labels = &series["seriesLabels"];
            let source = get_table(&context.frontend(), labels["__name__"].as_str().unwrap())
                .await
                .table_info();
            assert_eq!(labels["__table_id"], source.table_id().to_string());
            assert!(labels["__tsid"].as_str().unwrap().parse::<u64>().is_ok());
        }
        assert_eq!(
            value["data"].as_array().unwrap().len(),
            3,
            "{phase}: {value}"
        );
        let otlp = value["data"]
            .as_array()
            .unwrap()
            .iter()
            .find(|series| series["seriesLabels"]["__name__"] == "otlp_exemplar")
            .unwrap();
        assert_eq!(
            otlp["exemplars"][0]["timestamp"], 1720000000.123,
            "{phase}: {value}"
        );
        let stored_timestamp = if precreated {
            1720000000123456i64
        } else {
            1720000000123456789i64
        };
        let output = execute_sql(
            &context.frontend(),
            &format!("SELECT COUNT(*) FROM {METRICS_EXEMPLARS_TABLE} WHERE greptime_metric = 'otlp_exemplar' AND CAST(greptime_timestamp AS BIGINT) = {stored_timestamp}"),
        ).await;
        check_output_stream(
            output.data,
            "+----------+\n| count(*) |\n+----------+\n| 1        |\n+----------+",
        )
        .await;
        assert_eq!(
            value["data"][0]["exemplars"].as_array().unwrap().len(),
            1,
            "exact duplicates: {value}"
        );
        assert_eq!(
            value["data"][0]["exemplars"][0]["labels"]["trace_id"],
            "abc"
        );
        if let Some(baseline) = &baseline {
            assert_eq!(&value, baseline, "{phase}");
        } else {
            baseline = Some(value);
        }
    }
    execute_sql(&context.frontend(), "DROP TABLE exemplar_metric").await;
    // Storage columns are absent labels; ordinary null tags have empty-label semantics.
    for (expression, count) in [
        ("exemplar_metric{zone=\"\"}", 1),
        ("exemplar_metric{zone!~\".+\"}", 1),
        ("exemplar_metric{greptime_value=\"\"}", 1),
        ("exemplar_metric{greptime_metric=\"\"}", 1),
        ("exemplar_metric{__table_id=\"\"}", 1),
        ("exemplar_metric{__tsid=\"\"}", 1),
        ("exemplar_metric{__table_id!=\"\"}", 0),
        ("exemplar_metric{__tsid=~\".+\"}", 0),
    ] {
        let form = format!(
            "query={}&start=1720000000.123&end=1720000000.123",
            urlencoding::encode(expression)
        );
        let response = app
            .clone()
            .oneshot(
                Request::post("/v1/prometheus/api/v1/query_exemplars")
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .body(Body::from(form))
                    .unwrap(),
            )
            .await
            .unwrap();
        let value: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(
            value["data"].as_array().unwrap().len(),
            count,
            "{expression}: {value}"
        );
    }
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn test_exemplar_query_bounds_and_malformed_rows(
    #[values(http::Method::GET, http::Method::POST)] method: http::Method,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::body::{Body, to_bytes};
    use common_base::Plugins;
    use http::Request;
    use servers::exemplar::query::Query;
    use servers::http::{HttpOptions, HttpServerBuilder};
    use servers::interceptor::{PromQueryInterceptor, PromQueryInterceptorRef};
    use session::context::Channel;
    use table::table_reference::TableReference;
    use tower::ServiceExt;

    use crate::standalone::GreptimeDbStandaloneBuilder;

    struct Hook(AtomicUsize);

    impl PromQueryInterceptor for Hook {
        type Error = server_error::Error;

        fn pre_execute_exemplars(
            &self,
            _query: &Query,
            _table: TableReference<'_>,
            ctx: QueryContextRef,
        ) -> server_error::Result<()> {
            assert_eq!(ctx.channel(), Channel::Prometheus);
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let hook = Arc::new(Hook(AtomicUsize::new(0)));
    let plugins = Plugins::new();
    plugins.insert::<PromQueryInterceptorRef<server_error::Error>>(hook.clone());
    let instance = GreptimeDbStandaloneBuilder::new("exemplar_malformed_rows")
        .with_plugin(plugins)
        .build()
        .await;
    let frontend = instance.fe_instance();
    execute_sql(frontend, &format!("CREATE TABLE {METRICS_EXEMPLARS_TABLE} (__table_id INT UNSIGNED NOT NULL, __tsid BIGINT UNSIGNED NOT NULL, greptime_timestamp TIMESTAMP(9) TIME INDEX, greptime_metric STRING, job STRING, greptime_value DOUBLE, greptime_exemplar_labels JSON2, PRIMARY KEY (__table_id, __tsid, greptime_metric, job)) WITH ('append_mode'='true', 'primary_key_encoding'='sparse')")).await;
    execute_sql(
        frontend,
        &format!(
            r#"INSERT INTO {METRICS_EXEMPLARS_TABLE} VALUES
        (42, 7, 1000000, 'metric', 'api', 1, '{{"trace_id":"good"}}'),
        (42, 7, 1000000, 'metric', 'api', 1, '{{"trace_id":"good"}}'),
        (42, 7, 1999999, 'metric', 'api', 1, '{{"trace_id":"good"}}'),
        (42, 7, -1000000, 'metric', 'api', 1, '{{"trace_id":"good"}}'),
        (42, 7, -1, 'metric', 'api', 1, '{{"trace_id":"good"}}'),
        (42, 7, 2000000, 'metric', 'api', 2, '{{"trace_id":42}}'),
        (42, 7, 3000000, 'metric', 'api', NULL, '{{}}'),
        (42, 7, 4000000, 'metric', 'api', 4, NULL),
        (42, 7, 5000000, NULL, 'api', 5, '{{}}'),
        (42, 7, 6000000, 'bad_only', 'api', NULL, '{{}}')"#
        ),
    )
    .await;
    let server = HttpServerBuilder::new(HttpOptions::default())
        .with_prometheus_handler(frontend.clone())
        .build();
    let app = server.build(server.make_app()).unwrap();
    for (query, start, end, skipped, series) in [
        ("metric", "0", "1", 3, 1),
        ("%7Bjob%3D%22api%22%7D", "0", "1", 5, 1),
        ("metric", "0", "0.001", 0, 1),
        ("metric", "0", "0", 0, 0),
        ("metric", "0.002", "0.002", 1, 0),
        ("metric", "-0.001", "-0.001", 0, 1),
        ("metric", "0.0011", "0.0012", 0, 1),
        ("metric", "0.0012", "0.0011", 0, 1),
        (
            "metric",
            "1970-01-01T00:00:00.0011Z",
            "1970-01-01T00:00:00.0012Z",
            0,
            1,
        ),
        ("missing", "0", "1", 0, 0),
        ("bad_only", "0", "1", 1, 0),
    ] {
        let params = format!("query={query}&start={start}&end={end}");
        let request = if method == http::Method::GET {
            Request::get(format!("/v1/prometheus/api/v1/query_exemplars?{params}"))
                .body(Body::empty())
        } else {
            Request::post("/v1/prometheus/api/v1/query_exemplars")
                .header("Content-Type", "application/x-www-form-urlencoded")
                .body(Body::from(params))
        }
        .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), http::StatusCode::OK);
        assert_eq!(hook.0.swap(0, Ordering::Relaxed), 1);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let response: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            response["data"].as_array().unwrap().len(),
            series,
            "{response}"
        );
        if skipped > 0 {
            assert_eq!(
                response["warnings"],
                serde_json::json!([format!("Skipped {skipped} malformed stored exemplars")])
            );
        } else {
            assert!(response.get("warnings").is_none(), "{response}");
        }
        if series > 0 {
            assert_eq!(response["data"][0]["seriesLabels"]["__table_id"], "42");
            assert_eq!(response["data"][0]["seriesLabels"]["__tsid"], "7");
            assert_eq!(
                response["data"][0]["exemplars"].as_array().unwrap().len(),
                2,
                "deduplicate stored timestamps before rounding: {response}"
            );
            let timestamp = if start == "-0.001" { -0.001 } else { 0.001 };
            for exemplar in response["data"][0]["exemplars"].as_array().unwrap() {
                assert_eq!(exemplar["timestamp"], timestamp, "{response}");
            }
            assert_eq!(
                response["data"][0]["exemplars"][0]["labels"]["trace_id"],
                "good"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_exemplar_concurrent_ddl_and_precreated_contract() {
    use std::collections::BTreeMap;

    use servers::exemplar::query::Query;
    use servers::exemplar::{Exemplar, ExemplarBatch};
    use servers::prometheus_handler::PrometheusHandler;
    use servers::query_handler::PromStoreProtocolHandler;

    use crate::standalone::GreptimeDbStandaloneBuilder;

    let instance = GreptimeDbStandaloneBuilder::new("exemplar_concurrent_ddl")
        .build()
        .await;
    let frontend = instance.fe_instance();
    create_exemplar_source(frontend, "public", "concurrent").await;
    let request = |tag: String, timestamp: i64| {
        ExemplarBatch::try_new(vec![Exemplar {
            metric: "concurrent".into(),
            series_labels: BTreeMap::from([(tag, "present".into())]).into(),
            timestamp,
            value: 1.0,
            labels: BTreeMap::from([("trace_id".into(), "abc".into())]),
        }])
        .unwrap()
    };
    // Disjoint first creators and repeated additions must converge on one schema.
    for repeated in [false, true] {
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let writes = (0..8).map(|i| {
            let barrier = barrier.clone();
            let request = request(
                if repeated {
                    "shared".into()
                } else {
                    format!("tag_{i}")
                },
                i,
            );
            async move {
                barrier.wait().await;
                frontend
                    .write_exemplars_prepared(
                        request,
                        Arc::new(QueryContext::arc().with_confirmed_writes()),
                    )
                    .await
                    .unwrap()
                    .write_progress()
                    .await
                    .into_result()
                    .unwrap()
            }
        });
        assert_eq!(futures::future::join_all(writes).await, vec![1; 8]);
    }
    let info = get_table(frontend, METRICS_EXEMPLARS_TABLE)
        .await
        .table_info();
    assert_eq!(info.meta.primary_key_indices.len(), 12);
    operator::insert::validate_exemplar_table(&info).unwrap();
    let source = get_table(frontend, "concurrent").await.table_info();
    assert_eq!(source.meta.primary_key_indices.len(), 9);
    let response = frontend
        .query_exemplars(
            Query::parse("concurrent".into(), "0", "1", "public").unwrap(),
            QueryContext::arc(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.iter().map(|s| s.exemplars.len()).sum::<usize>(),
        16
    );

    // Incompatible pre-created tables must be rejected before adding inherited tags.
    let definition = format!(
        "CREATE TABLE {METRICS_EXEMPLARS_TABLE} (__table_id INT UNSIGNED NOT NULL, __tsid BIGINT UNSIGNED NOT NULL, greptime_timestamp TIMESTAMP(6) TIME INDEX, greptime_metric STRING, greptime_value DOUBLE, greptime_exemplar_labels JSON2(max_auto_expanded_paths=0, trace_id STRING), PRIMARY KEY (__table_id, __tsid, greptime_metric)) WITH ('append_mode'='true', 'primary_key_encoding'='sparse')"
    );
    for definition in [
        definition.replace("greptime_value DOUBLE", "greptime_value BIGINT"),
        definition.replace("__tsid, greptime_metric)", "__tsid)"),
        definition.replace("JSON2(max_auto_expanded_paths=0, trace_id STRING)", "JSON"),
        definition.replace("trace_id STRING", "trace_id BIGINT"),
    ] {
        execute_sql(frontend, &format!("DROP TABLE {METRICS_EXEMPLARS_TABLE}")).await;
        execute_sql(frontend, &definition).await;
        let before = get_table(frontend, METRICS_EXEMPLARS_TABLE)
            .await
            .table_info();
        assert!(
            frontend
                .write_exemplars_prepared(request("must_not_add".into(), 0), QueryContext::arc())
                .await
                .is_err(),
            "{definition}"
        );
        let after = get_table(frontend, METRICS_EXEMPLARS_TABLE)
            .await
            .table_info();
        assert_eq!(before, after, "incompatible table must not be altered");
        let source_after = get_table(frontend, "concurrent").await.table_info();
        assert_eq!(
            source, source_after,
            "incompatible destination must not alter sources"
        );
    }

    let disabled = GreptimeDbStandaloneBuilder::new("exemplar_disabled_ddl")
        .with_auto_create_table(false)
        .build()
        .await;
    let frontend = disabled.fe_instance();
    create_exemplar_source(frontend, "public", "concurrent").await;
    assert!(
        frontend
            .write_exemplars_prepared(request("tag".into(), 0), QueryContext::arc())
            .await
            .is_err()
    );
    assert!(
        frontend
            .catalog_manager()
            .table("greptime", "public", METRICS_EXEMPLARS_TABLE, None)
            .await
            .unwrap()
            .is_none()
    );
    let source = get_table(frontend, "concurrent").await.table_info();
    assert!(source.meta.primary_key_indices.is_empty());

    execute_sql(
        frontend,
        "ALTER TABLE concurrent ADD COLUMN host STRING PRIMARY KEY",
    )
    .await;
    execute_sql(frontend, &definition).await;
    for instant in [false, true] {
        if instant {
            execute_sql(
                frontend,
                &format!("ALTER TABLE {METRICS_EXEMPLARS_TABLE} SET ttl = 'instant'"),
            )
            .await;
        }
        let error = frontend
            .write_exemplars_prepared(request("host".into(), 0), QueryContext::arc())
            .await
            .unwrap_err();
        assert_eq!(error.status_code(), StatusCode::InvalidArguments);
        assert!(
            error.output_msg().contains("is missing tag host"),
            "{error}"
        );
    }
}

#[rstest]
#[case::auto_create(true, false, false)]
#[case::auto_create_disabled(false, false, false)]
#[case::hint_disabled(true, true, false)]
#[case::batched(true, false, true)]
#[case::batched_auto_create_disabled(false, false, true)]
#[case::batched_hint_disabled(true, true, true)]
#[tokio::test(flavor = "multi_thread")]
async fn test_exemplar_precreated_precision_and_label_defaults(
    #[case] auto_create: bool,
    #[case] hint_disabled: bool,
    #[case] batching: bool,
) {
    use std::collections::BTreeMap;

    use frontend::service_config::BatcherOptions;
    use servers::batcher::BatchingProtocol;
    use servers::exemplar::query::Query;
    use servers::exemplar::{Exemplar, ExemplarBatch};
    use servers::prometheus_handler::PrometheusHandler;
    use servers::query_handler::PromStoreProtocolHandler;
    use table::requests::AUTO_CREATE_TABLE_KEY;

    use crate::standalone::GreptimeDbStandaloneBuilder;

    let mut builder = GreptimeDbStandaloneBuilder::new("exemplar_precreated_contract")
        .with_auto_create_table(auto_create);
    if batching {
        builder = builder.with_table_batcher(BatcherOptions {
            protocols: vec![BatchingProtocol::Otlp],
            pending_rows_flush_interval: std::time::Duration::from_millis(10),
            ..Default::default()
        });
    }
    let instance = builder.build().await;
    let frontend = instance.fe_instance();
    create_exemplar_source(frontend, "public", "metric").await;
    let mut ctx = QueryContext::arc().with_confirmed_writes();
    ctx.set_batching_enabled(batching);
    if hint_disabled {
        ctx.set_extension(AUTO_CREATE_TABLE_KEY, "false");
    }
    let ctx = Arc::new(ctx);
    for default in ["", "DEFAULT NULL", "DEFAULT 'east'"] {
        execute_sql(
            frontend,
            &format!(
                "CREATE TABLE {METRICS_EXEMPLARS_TABLE} (
                    __table_id INT UNSIGNED NOT NULL,
                    __tsid BIGINT UNSIGNED NOT NULL,
                    greptime_timestamp TIMESTAMP(6) TIME INDEX,
                    greptime_metric STRING, site STRING {default},
                    greptime_value DOUBLE, greptime_exemplar_labels JSON2,
                    PRIMARY KEY (__table_id, __tsid, greptime_metric, site)
                ) WITH ('append_mode'='true', 'primary_key_encoding'='sparse')"
            ),
        )
        .await;
        let request = ExemplarBatch::try_new(vec![Exemplar {
            metric: "metric".into(),
            series_labels: BTreeMap::new().into(),
            timestamp: -1,
            value: 1.0,
            labels: BTreeMap::new(),
        }])
        .unwrap();
        let result = frontend
            .write_exemplars_prepared(request, ctx.clone())
            .await;
        if default == "DEFAULT 'east'" {
            let error = result.unwrap_err();
            assert!(
                error.output_msg().contains("non-NULL defaults"),
                "{error:?}"
            );
        } else {
            assert_eq!(
                result
                    .unwrap()
                    .write_progress()
                    .await
                    .into_result()
                    .unwrap(),
                1
            );
            let series = frontend
                .query_exemplars(
                    Query::parse("metric{site=\"\"}".into(), "-0.001", "0", "public").unwrap(),
                    QueryContext::arc(),
                )
                .await
                .unwrap();
            assert_eq!(series.len(), 1);
            assert!(!series[0].series_labels.contains_key("site"));
            assert_eq!(series[0].exemplars[0].timestamp, -0.001);
        }
        execute_sql(frontend, &format!("DROP TABLE {METRICS_EXEMPLARS_TABLE}")).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_exemplar_cross_schema_exact_identity() {
    use std::collections::BTreeMap;

    use servers::exemplar::query::Query;
    use servers::exemplar::{Exemplar, ExemplarBatch};
    use servers::prometheus_handler::PrometheusHandler;
    use servers::query_handler::PromStoreProtocolHandler;

    use crate::standalone::GreptimeDbStandaloneBuilder;

    let instance = GreptimeDbStandaloneBuilder::new("exemplar_cross_schema_identity")
        .build()
        .await;
    let frontend = instance.fe_instance();
    execute_sql(frontend, "CREATE DATABASE exemplar_other").await;
    let values = [
        0.0,
        -0.0,
        f64::from_bits(0x7ff8_0000_0000_0001),
        f64::from_bits(0x7ff8_0000_0000_0002),
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    for schema in ["public", "exemplar_other"] {
        create_exemplar_source(frontend, schema, "identity").await;
        let observations = values
            .into_iter()
            .flat_map(|value| {
                (0..2).map(move |_| Exemplar {
                    metric: "identity".into(),
                    series_labels: BTreeMap::new().into(),
                    timestamp: -1,
                    value,
                    labels: BTreeMap::from([
                        ("z".into(), "last".into()),
                        ("a".into(), "first".into()),
                    ]),
                })
            })
            .collect();
        let requests = ExemplarBatch::try_new(observations).unwrap();
        let ctx = Arc::new(QueryContext::with("greptime", schema));
        frontend
            .write_exemplars_prepared(requests, ctx)
            .await
            .unwrap()
            .write_progress()
            .await
            .into_result()
            .unwrap();
    }
    let query = Query::parse("identity{__schema__=\"public\" or __database__=\"exemplar_other\" or __schema__=\"missing\"}".into(), "-0.001", "-0.001", "public").unwrap();
    let response = frontend
        .query_exemplars(query, QueryContext::arc())
        .await
        .unwrap();
    assert_eq!(response.len(), 2);
    assert_ne!(
        response[0].series_labels["__table_id"],
        response[1].series_labels["__table_id"]
    );
    assert_eq!(
        response[0].series_labels["__tsid"],
        response[1].series_labels["__tsid"]
    );
    let encoded = serde_json::to_string(&response).unwrap();
    for series in &response {
        assert_eq!(series.exemplars.len(), values.len());
        for value in ["0", "-0", "NaN", "+Inf", "-Inf"] {
            assert!(
                series.exemplars.iter().any(|e| e.value == value),
                "{encoded}"
            );
        }
    }
    assert!(encoded.contains("\"timestamp\":-0.001"), "{encoded}");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_exemplar_typed_interceptor_hook() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use api::prom_store::remote::{Exemplar, Label, Sample, TimeSeries, WriteRequest};
    use axum::body::Body;
    use common_base::Plugins;
    use http::Request;
    use operator::insert::ExemplarBatch;
    use prost::Message;
    use servers::interceptor::{PromStoreProtocolInterceptor, PromStoreProtocolInterceptorRef};
    use servers::prom_store::snappy_compress;
    use tower::ServiceExt;

    use crate::standalone::GreptimeDbStandaloneBuilder;
    use crate::test_util::build_test_prom_server;

    struct TypedInterceptor {
        pre_write_exemplar_calls: AtomicUsize,
        last_len: AtomicUsize,
    }

    impl PromStoreProtocolInterceptor for TypedInterceptor {
        type Error = server_error::Error;

        fn pre_write_exemplars(
            &self,
            exemplars: &ExemplarBatch,
            _ctx: QueryContextRef,
        ) -> server_error::Result<()> {
            self.pre_write_exemplar_calls
                .fetch_add(1, Ordering::Relaxed);
            self.last_len.store(exemplars.len(), Ordering::Relaxed);
            if exemplars
                .exemplars()
                .iter()
                .any(|e| e.labels.get("deny").map(String::as_str) == Some("yes"))
            {
                return server_error::InvalidPromRemoteRequestSnafu {
                    msg: "exemplar blocked by typed interceptor",
                }
                .fail();
            }
            Ok(())
        }
    }

    let interceptor = Arc::new(TypedInterceptor {
        pre_write_exemplar_calls: AtomicUsize::new(0),
        last_len: AtomicUsize::new(0),
    });
    let plugins = Plugins::new();
    plugins.insert::<PromStoreProtocolInterceptorRef<server_error::Error>>(interceptor.clone());

    let instance = GreptimeDbStandaloneBuilder::new("exemplar_typed_interceptor")
        .with_plugin(plugins)
        .build()
        .await;
    let frontend = instance.fe_instance();
    let server = build_test_prom_server(frontend.clone(), false, None).build();
    let app = server.build(server.make_app()).unwrap();

    let send = |deny_value: &str| {
        let app = app.clone();
        let req = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    Label {
                        name: "__name__".into(),
                        value: "interceptor_metric".into(),
                    },
                    Label {
                        name: "job".into(),
                        value: "api".into(),
                    },
                ],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp: 1_000,
                }],
                exemplars: vec![Exemplar {
                    labels: vec![Label {
                        name: "deny".into(),
                        value: deny_value.into(),
                    }],
                    value: 0.5,
                    timestamp: 1_000,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        async move {
            app.oneshot(
                Request::post("/v1/prometheus/write")
                    .header("content-type", "application/x-protobuf")
                    .header("content-encoding", "snappy")
                    .body(Body::from(snappy_compress(&req.encode_to_vec()).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap()
        }
    };

    assert_eq!(send("no").await.status(), http::StatusCode::NO_CONTENT);
    assert_eq!(
        interceptor.pre_write_exemplar_calls.load(Ordering::Relaxed),
        1
    );
    assert_eq!(interceptor.last_len.load(Ordering::Relaxed), 1);

    assert_eq!(send("yes").await.status(), http::StatusCode::BAD_REQUEST);
    assert_eq!(
        interceptor.pre_write_exemplar_calls.load(Ordering::Relaxed),
        2
    );

    let output = execute_sql(
        frontend,
        &format!("SELECT COUNT(*) FROM {METRICS_EXEMPLARS_TABLE}"),
    )
    .await;
    check_output_stream(
        output.data,
        "+----------+\n| count(*) |\n+----------+\n| 1        |\n+----------+",
    )
    .await;
}
