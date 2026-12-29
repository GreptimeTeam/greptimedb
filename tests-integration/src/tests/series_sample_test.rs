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

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use common_base::readable_size::ReadableSize;
use common_query::OutputData;
use common_recordbatch::{RecordBatches, util::collect_batches};
use datatypes::arrow::array::{Array, Float64Array, Int64Array, StringArray, UInt64Array};
use datatypes::arrow::compute::cast;
use datatypes::arrow::datatypes::DataType;
use frontend::instance::Instance;
use mito2::sst::FormatType;
use serde_json::{Deserializer, Value};
use store_api::codec::PrimaryKeyEncoding;
use store_api::storage::RegionId;

use crate::standalone::GreptimeDbStandaloneBuilder;
use crate::test_util::execute_sql;

const HOSTS: usize = 16_384;
const POINTS: usize = 64;
const FULL: &str = "SELECT count(val), sum(val) FROM sample_series_bench";
const SAMPLE: &str = "SELECT count(val), sum(val) FROM sample_series_bench SAMPLE SERIES (1/16)";

async fn rows(instance: &Arc<Instance>, sql: &str) -> RecordBatches {
    match execute_sql(instance, sql).await.data {
        OutputData::Stream(stream) => collect_batches(stream).await.unwrap(),
        OutputData::RecordBatches(batches) => batches,
        OutputData::AffectedRows(_) => panic!("expected rows from {sql}"),
    }
}

async fn aggregate(instance: &Arc<Instance>, sql: &str) -> (i64, f64) {
    let batches = rows(instance, sql).await;
    let batches: Vec<_> = batches
        .iter()
        .filter(|batch| batch.num_rows() > 0)
        .collect();
    assert_eq!(batches.len(), 1, "{sql}");
    let batch = batches[0];
    assert_eq!(batch.num_rows(), 1, "{sql}");
    let count = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let sum = batch
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert!(!count.is_null(0) && !sum.is_null(0), "{sql}");
    (count.value(0), sum.value(0))
}

#[derive(Debug, Default)]
struct ScanStats {
    bytes: u64,
    files_manifest_pruned: u64,
    file_ranges: u64,
    metric_entries: usize,
    fetch_entries: usize,
    scanners: HashSet<String>,
    regions: HashSet<String>,
}

fn scan_stats(scanner: &str, details: &Value, sampled: bool, stats: &mut ScanStats) {
    assert_eq!(details["flat_format"].as_bool(), Some(true), "{details}");
    assert_eq!(details.get("series_sample").is_some(), sampled, "{details}");
    let partitions = details["metrics_per_partition"]
        .as_array()
        .expect("verbose partition metrics");
    assert!(
        !partitions.is_empty(),
        "missing partition metrics: {details}"
    );
    if scanner == "SeriesScan" {
        assert_eq!(details["mode"].as_str(), Some("legacy"), "{details}");
    }
    let mut seen = HashSet::new();
    let mut reading_entries = 0;
    let mut distributor_entries = 0;
    for partition in partitions {
        let id = partition["partition"].as_u64().expect("metrics entry id");
        assert!(seen.insert(id), "duplicate metrics entry {id}: {details}");
        let metrics = &partition["metrics"];
        let ranges = metrics["num_file_ranges"]
            .as_u64()
            .expect("num_file_ranges");
        stats.file_ranges = stats.file_ranges.checked_add(ranges).unwrap();
        stats.files_manifest_pruned += metrics["files_manifest_pruned"].as_u64().unwrap_or(0);
        stats.metric_entries += 1;

        let distributor = scanner == "SeriesScan" && metrics.get("num_distributor_rows").is_some();
        distributor_entries += usize::from(distributor);
        let has_read = ranges > 0
            || metrics["num_sst_rows"].as_u64().expect("num_sst_rows") > 0
            || distributor;
        if has_read {
            reading_entries += 1;
        }
        let Some(fetch) = metrics.get("fetch_metrics") else {
            assert!(
                !has_read,
                "missing fetch metrics for reading entry: {metrics}"
            );
            continue;
        };
        let fetch = fetch.as_object().expect("fetch_metrics object");
        assert!(
            !fetch.contains_key("page_cache_hit") && !fetch.contains_key("page_size_to_fetch_mem"),
            "page cache affected scan: {fetch:?}"
        );
        assert!(
            !fetch.contains_key("write_cache_hit")
                && !fetch.contains_key("page_size_to_fetch_write_cache"),
            "write cache affected scan: {fetch:?}"
        );
        let bytes = fetch
            .get("page_size_to_fetch_store")
            .and_then(Value::as_u64)
            .expect("missing page_size_to_fetch_store; byte count is unavailable");
        assert!(bytes > 0, "empty store fetch metric: {metrics}");
        stats.bytes = stats.bytes.checked_add(bytes).unwrap();
        stats.fetch_entries += 1;
    }
    assert!(
        reading_entries > 0,
        "no identifiable reading metrics: {details}"
    );
    if scanner == "SeriesScan" {
        assert_eq!(
            distributor_entries, 1,
            "missing distributor metrics: {details}"
        );
    }
}

#[allow(clippy::print_stdout)]
async fn explain(instance: &Arc<Instance>, sql: &str, sampled: bool) -> ScanStats {
    let batches = rows(instance, &format!("EXPLAIN ANALYZE VERBOSE {sql}")).await;
    let mut plans = Vec::new();
    let mut stats = ScanStats::default();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        for batch in batches.iter() {
            let text = batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let stages = batch
                .column(0)
                .as_any()
                .downcast_ref::<datatypes::arrow::array::UInt32Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                if !stages.is_null(row) && stages.value(row) == 1 {
                    assert!(!text.is_null(row), "missing stage 1 plan");
                    plans.push(text.value(row));
                }
            }
        }
        for plan in &plans {
            for line in plan.lines() {
                let line = line.trim_start();
                let Some((scanner, rest)) = line.split_once(": region=") else {
                    continue;
                };
                if !matches!(scanner, "SeqScan" | "UnorderedScan" | "SeriesScan") {
                    continue;
                }
                let json_start = rest.find(", {").expect("region scan details");
                let region = &rest[..json_start];
                let details: Value = Deserializer::from_str(&rest[json_start + 2..])
                    .into_iter()
                    .next()
                    .expect("missing verbose scan details")
                    .expect("invalid verbose scan details");
                assert!(
                    stats.regions.insert(region.to_string()),
                    "duplicate scan {region}"
                );
                stats.scanners.insert(scanner.to_string());
                scan_stats(scanner, &details, sampled, &mut stats);
            }
        }
        assert!(
            !stats.regions.is_empty() && stats.fetch_entries > 0 && stats.bytes > 0,
            "no physical store fetch metrics: {stats:?}"
        );
    }));
    if let Err(error) = result {
        println!("raw stage 1 plans for {sql}:\n{}", plans.join("\n"));
        std::panic::resume_unwind(error);
    }
    stats
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "manual SAMPLE SERIES benchmark; loads over one million rows"]
#[allow(clippy::print_stdout)]
async fn benchmark_sample_series_flat_metric() {
    let config = mito2::config::MitoConfig {
        page_cache_size: ReadableSize(0),
        range_result_cache_size: ReadableSize(0),
        prefilter_result_cache_size: ReadableSize(0),
        ..Default::default()
    };
    println!(
        "metric_table_partitions=1, query parallelism=1, page_cache_size=0, \
         range_result_cache_size=0, prefilter_result_cache_size=0; other caches use defaults"
    );
    let query_options = query::options::QueryOptions {
        parallelism: 1,
        ..Default::default()
    };
    let standalone = GreptimeDbStandaloneBuilder::new("benchmark_sample_series_flat_metric")
        .with_mito_config(config)
        .with_query_options(query_options)
        .build()
        .await;
    let instance = standalone.fe_instance();
    execute_sql(
        instance,
        "CREATE TABLE sample_series_phy (ts TIMESTAMP TIME INDEX, val DOUBLE) ENGINE=metric \
         WITH ('physical_metric_table'='', 'metric_table_partitions'='1')",
    )
    .await;
    execute_sql(
        instance,
        "CREATE TABLE sample_series_bench (host STRING PRIMARY KEY, ts TIMESTAMP TIME INDEX, \
         val DOUBLE) ENGINE=metric WITH ('on_physical_table'='sample_series_phy')",
    )
    .await;

    let output = execute_sql(
        instance,
        "INSERT INTO sample_series_bench (host, ts, val) \
         SELECT concat('host_', CAST(value / 64 AS STRING)), \
         CAST(value % 64 AS TIMESTAMP), CAST(value + 1 AS DOUBLE) \
         FROM generate_series(0, 1048575)",
    )
    .await;
    let progress = output.write_progress().await;
    assert!(
        progress.error.is_none(),
        "load failed: {:?}",
        progress.error
    );
    assert_eq!(progress.affected_rows, HOSTS * POINTS);
    rows(instance, "ADMIN FLUSH_TABLE('sample_series_phy')").await;

    let manifest = rows(
        instance,
        "SELECT num_rows, num_row_groups, region_id FROM information_schema.ssts_manifest \
         WHERE table_id = (SELECT table_id FROM information_schema.tables \
         WHERE table_schema = 'public' AND table_name = 'sample_series_phy') \
         AND region_group = 0 AND visible",
    )
    .await;
    let (mut files, mut groups, mut persisted_rows, mut max_groups) = (0, 0, 0, 0);
    for batch in manifest.iter() {
        let row_counts = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let group_counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let region_ids = batch
            .column(2)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let region = RegionId::from_u64(region_ids.value(row));
            assert_eq!(
                standalone.mito_engine.get_primary_key_encoding(region),
                Some(PrimaryKeyEncoding::Sparse)
            );
            assert_eq!(
                standalone.mito_engine.get_sst_format(region),
                Some(FormatType::Flat)
            );
            files += 1;
            persisted_rows += row_counts.value(row);
            groups += group_counts.value(row);
            max_groups = max_groups.max(group_counts.value(row));
        }
    }
    assert_eq!(persisted_rows, (HOSTS * POINTS) as u64);
    assert!(
        max_groups > 1,
        "expected at least one multi-row-group SST: files={files}, groups={groups}"
    );
    println!(
        "fixture: {HOSTS} hosts x {POINTS} points; data files={files}, row groups={groups}; query parallelism=1"
    );

    let complete = rows(
        instance,
        "SELECT host, count(val), count(DISTINCT ts), min(ts), max(ts), sum(val) \
         FROM sample_series_bench SAMPLE SERIES (1/16) GROUP BY host",
    )
    .await;
    let mut sampled_hosts = HashSet::new();
    let mut sampled_sum = 0_u64;
    for batch in complete.iter() {
        let hosts = cast(batch.column(0).as_ref(), &DataType::Utf8).unwrap();
        let hosts = hosts.as_any().downcast_ref::<StringArray>().unwrap();
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let distinct = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let minima = batch
            .column(3)
            .as_any()
            .downcast_ref::<datatypes::arrow::array::TimestampMillisecondArray>()
            .unwrap();
        let maxima = batch
            .column(4)
            .as_any()
            .downcast_ref::<datatypes::arrow::array::TimestampMillisecondArray>()
            .unwrap();
        let sums = batch
            .column(5)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            assert!(
                !hosts.is_null(row)
                    && !counts.is_null(row)
                    && !distinct.is_null(row)
                    && !minima.is_null(row)
                    && !maxima.is_null(row)
                    && !sums.is_null(row)
            );
            let host: usize = hosts
                .value(row)
                .strip_prefix("host_")
                .unwrap()
                .parse()
                .unwrap();
            assert!(
                host < HOSTS && sampled_hosts.insert(host),
                "invalid host {}",
                hosts.value(row)
            );
            let expected_sum = (host * POINTS * POINTS + POINTS * (POINTS + 1) / 2) as u64;
            assert_eq!((counts.value(row), distinct.value(row)), (64, 64));
            assert_eq!((minima.value(row), maxima.value(row)), (0, 63));
            assert_eq!(sums.value(row), expected_sum as f64);
            sampled_sum += expected_sum;
        }
    }
    let sampled_hosts = sampled_hosts.len();
    assert!(
        sampled_hosts > 0 && sampled_hosts < HOSTS,
        "invalid sampled series count: {sampled_hosts}"
    );
    println!("sampled complete series: {sampled_hosts}/{HOSTS}");

    let total = (HOSTS * POINTS) as u64;
    let queries = [
        (
            "full",
            FULL,
            (total as i64, (total * (total + 1) / 2) as f64),
        ),
        (
            "sample",
            SAMPLE,
            ((sampled_hosts * POINTS) as i64, sampled_sum as f64),
        ),
    ];
    for (_, sql, expected) in queries {
        assert_eq!(aggregate(instance, sql).await, expected, "warmup: {sql}");
    }
    for round in 0..6 {
        let order = if round % 2 == 0 { [0, 1] } else { [1, 0] };
        for index in order {
            let (label, sql, expected) = queries[index];
            let start = Instant::now();
            let result = aggregate(instance, sql).await;
            let elapsed = start.elapsed();
            assert_eq!(result, expected, "{sql}");
            println!(
                "round {} {label} elapsed={elapsed:?}, count={}, sum={}",
                round + 1,
                result.0,
                result.1
            );
        }
    }
    for (sql, sampled) in [(FULL, false), (SAMPLE, true)] {
        let stats = explain(instance, sql, sampled).await;
        println!(
            "{}: merged page_size_to_fetch_store={} bytes, scanners={:?}, metrics entries={}, entries with fetch={}, regions={}, files_manifest_pruned={}, num_file_ranges={}; manifest row groups={groups}",
            if sampled { "sample" } else { "full" },
            stats.bytes,
            stats.scanners,
            stats.metric_entries,
            stats.fetch_entries,
            stats.regions.len(),
            stats.files_manifest_pruned,
            stats.file_ranges
        );
    }
}
