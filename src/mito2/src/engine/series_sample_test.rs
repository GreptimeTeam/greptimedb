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

//! Tests for `SAMPLE SERIES` on a flat (non-Narthex) metric region.
//!
//! A flat region has no series index, so the sample is the physical bound
//! `__tsid < tsid_max` plus the encoded-key interval `[(__table_id, 0),
//! (__table_id, tsid_max))` the file and row-group pruning can skip. These tests
//! cover the two things that bound must not get wrong: a kept series is complete,
//! and a dropped one really is dropped.

use std::collections::BTreeMap;

use api::v1::value::ValueData;
use api::v1::{ColumnDataType, ColumnSchema, Row, Rows, SemanticType, Value};
use common_recordbatch::RecordBatches;
use datafusion_expr::{col, lit};
use datatypes::arrow::array::{StringArray, TimestampMillisecondArray};
use store_api::metric_engine_consts::DATA_SCHEMA_TABLE_ID_COLUMN_NAME;
use store_api::region_engine::RegionEngine;
use store_api::region_request::RegionRequest;
use store_api::storage::{RegionId, ScanRequest, SeriesSample, TimeSeriesDistribution};

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::pk_sample_test::{counters, delta, lock_pk_sample_stats};
use crate::read::scan_region::Scanner;
use crate::test_util::sst_util::new_sparse_primary_key;
use crate::test_util::{TestEnv, flush_region, sparse_metric_create_request};

/// The logical table the fixture rows belong to: `__table_id` is the first
/// component of the encoded primary key.
const TABLE_ID: u32 = 42;
/// Distance between two consecutive `tsid`s of the fixture.
///
/// The spill is a quarter of `1/4 * 2^64`, so a `1/4` sample keeps every fourth
/// fixture series: `i * TSID_STEP < 2^62` holds for `i < 8`.
const TSID_STEP: u64 = 1 << 59;
/// Timestamps every fixture series holds, uniformly spread.
const TIMESTAMPS: [i64; 3] = [1000, 2000, 3000];
/// Rows per row group of a flushed fixture file.
const ROW_GROUP_ROWS: usize = 8;

/// Returns the `tsid` of fixture series `index`.
fn tsid_of(index: usize) -> u64 {
    index as u64 * TSID_STEP
}

/// Returns the tag of fixture series `index`.
fn tag_of(index: usize) -> String {
    format!("s{index:02}")
}

/// Keeps one file per flush, so the fixture's files stay separate.
fn one_file_per_flush_config() -> MitoConfig {
    MitoConfig {
        min_compaction_interval: std::time::Duration::from_secs(60 * 60),
        schedule_compaction_after_edit: false,
        ..Default::default()
    }
}

/// Creates an empty flat metric region with the sparse `(__table_id, __tsid)` key.
async fn create_flat_metric_region(engine: &MitoEngine, region_id: RegionId) {
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(sparse_metric_create_request("flat")),
        )
        .await
        .unwrap();
}

/// The physical put schema of a flat metric region: the encoded key, the field and
/// the timestamp.
fn put_schema() -> Vec<ColumnSchema> {
    [
        ("__primary_key", ColumnDataType::Binary, SemanticType::Tag),
        (
            "ts",
            ColumnDataType::TimestampMillisecond,
            SemanticType::Timestamp,
        ),
        ("field_0", ColumnDataType::Float64, SemanticType::Field),
    ]
    .into_iter()
    .map(|(name, datatype, semantic_type)| ColumnSchema {
        column_name: name.into(),
        datatype: datatype as i32,
        semantic_type: semantic_type as i32,
        ..Default::default()
    })
    .collect()
}

/// Builds the values of one row of fixture series `index` at `ts`.
fn row_values(
    engine: &MitoEngine,
    region_id: RegionId,
    index: usize,
    tsid: u64,
    ts: i64,
) -> Vec<Value> {
    let metadata = engine.get_region(region_id).unwrap().metadata();
    let tag = tag_of(index);
    let key = new_sparse_primary_key(&[tag.as_str()], &metadata, TABLE_ID, tsid);
    [
        ValueData::BinaryValue(key),
        ValueData::TimestampMillisecondValue(ts),
        ValueData::F64Value(index as f64),
    ]
    .into_iter()
    .map(|value_data| Value {
        value_data: Some(value_data),
    })
    .collect()
}

/// Writes the given `(series index, timestamp)` rows of a flat metric region.
async fn put_points(
    engine: &MitoEngine,
    region_id: RegionId,
    points: impl Iterator<Item = (usize, i64)>,
) {
    put_tsids(
        engine,
        region_id,
        points.map(|(index, ts)| (index, tsid_of(index), ts)),
    )
    .await;
}

async fn put_tsids(
    engine: &MitoEngine,
    region_id: RegionId,
    points: impl Iterator<Item = (usize, u64, i64)>,
) {
    let rows: Vec<Row> = points
        .map(|(index, tsid, ts)| Row {
            values: row_values(engine, region_id, index, tsid, ts),
        })
        .collect();
    if rows.is_empty() {
        return;
    }
    let affected = rows.len();
    let rows = Rows {
        schema: put_schema(),
        rows,
    };
    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Put(store_api::region_request::RegionPutRequest {
                rows,
                hint: Some(api::v1::WriteHint {
                    primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse as i32,
                }),
                skip_wal: false,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap();
    assert_eq!(affected, result.affected_rows);
}

/// Reads `(tag -> sorted timestamps)` of a scan, keyed like [BTreeMap] so a test
/// compares series and their points instead of row order.
async fn read_series(
    engine: &MitoEngine,
    region_id: RegionId,
    request: ScanRequest,
) -> BTreeMap<String, Vec<i64>> {
    let stream = engine.scan_to_stream(region_id, request).await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    series_from_batches(&batches)
}

fn series_from_batches(batches: &RecordBatches) -> BTreeMap<String, Vec<i64>> {
    let mut series: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for batch in batches.iter() {
        let batch = batch.df_record_batch();
        let tags = batch
            .column_by_name("tag_0")
            .expect("tag_0 must exist")
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let timestamps = batch
            .column_by_name("ts")
            .expect("ts must exist")
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap();
        for (tag, ts) in tags.iter().zip(timestamps.iter()) {
            series
                .entry(tag.unwrap().to_string())
                .or_default()
                .push(ts.unwrap());
        }
    }
    for timestamps in series.values_mut() {
        timestamps.sort_unstable();
    }
    series
}

/// The scan request of `SAMPLE SERIES (<num>/<den>)`, as the query layer sends it:
/// a fraction of the series of one logical table, without a distribution hint.
fn series_sample_request(num: u32, den: u32) -> ScanRequest {
    ScanRequest {
        filters: vec![
            col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME).eq(lit(TABLE_ID)),
            col("field_0").gt_eq(lit(0.0)),
        ],
        sample: Some(SeriesSample { num, den }),
        ..Default::default()
    }
}

/// The `__tsid` bound a `num/den` sample keeps, i.e. which fixture series survive.
fn kept_by_sample(num: u32, den: u32, series: usize) -> Vec<String> {
    let tsid_max = SeriesSample { num, den }.tsid_max();
    (0..series)
        .filter(|index| tsid_of(*index) < tsid_max)
        .map(tag_of)
        .collect()
}

/// A kept series keeps all of its points, a dropped one loses even its memtable rows.
#[tokio::test]
#[allow(clippy::print_stdout)] // The ratios are this test's evidence; report them.
async fn test_flat_series_sample_keeps_whole_series() {
    let _guard = lock_pk_sample_stats().await;
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(one_file_per_flush_config()).await;
    let region_id = RegionId::new(1024, 0);
    create_flat_metric_region(&engine, region_id).await;

    // 32 series, two of them per quarter of the `tsid` space.
    const SERIES: usize = 32;
    let points = (0..SERIES).flat_map(|index| TIMESTAMPS.map(|ts| (index, ts)));
    put_points(&engine, region_id, points).await;
    flush_region(&engine, region_id, None).await;
    // A memtable version of a kept and of a dropped series: the sample filters rows
    // of both sources by the same predicate.
    put_points(
        &engine,
        region_id,
        [(0, 4000), (SERIES - 1, 4000)].into_iter(),
    )
    .await;

    let full = read_series(&engine, region_id, ScanRequest::default()).await;
    let before = counters();
    let sampled = read_series(&engine, region_id, series_sample_request(1, 4)).await;
    let after = counters();

    let sampled_series = sampled.len();
    let ratio = sampled_series as f64 / full.len() as f64;
    println!(
        "flat series sample 1/4 of {} series: {sampled_series} series (ratio {ratio:.3}), \
         {} rows of {}, files pruned {}",
        full.len(),
        sampled.values().map(Vec::len).sum::<usize>(),
        full.values().map(Vec::len).sum::<usize>(),
        delta(&before, &after, "files_pruned"),
    );

    assert_eq!(SERIES, full.len(), "the fixture has one series per tag");
    assert!(!sampled.is_empty(), "a 1/4 sample keeps some series");
    assert_eq!(
        kept_by_sample(1, 4, SERIES),
        sampled.keys().cloned().collect::<Vec<_>>(),
        "the sample keeps the series below its tsid bound, and nothing else"
    );
    assert!(
        (0.15..=0.38).contains(&ratio),
        "about a quarter of the series: {sampled_series}/{} = {ratio}",
        full.len()
    );

    // A kept series is complete: the same points as the full scan, memtable row
    // included. A dropped series has no point left, not even the memtable one.
    for (tag, timestamps) in &sampled {
        assert_eq!(
            full.get(tag),
            Some(timestamps),
            "series {tag} lost points: {timestamps:?}"
        );
    }
    let expected_points = vec![1000, 2000, 3000, 4000];
    assert_eq!(
        Some(&expected_points),
        sampled.get(&tag_of(0)),
        "the memtable row of a kept series is read"
    );
    assert!(
        !sampled.contains_key(&tag_of(SERIES - 1)),
        "the memtable row of a dropped series must not be read"
    );
}

/// The files above the sample bound are pruned instead of only filtered.
#[tokio::test]
#[allow(clippy::print_stdout)] // The pruned counts are this test's evidence.
async fn test_flat_series_sample_prunes_whole_files() {
    let _guard = lock_pk_sample_stats().await;
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(one_file_per_flush_config()).await;
    let region_id = RegionId::new(1024, 1);
    create_flat_metric_region(&engine, region_id).await;

    // 4 files of 8 series each, in `tsid` order: the first holds the
    // series a 1/4 sample keeps, the last three are entirely above its bound.
    const FILES: usize = 4;
    const SERIES_PER_FILE: usize = 8;
    for file in 0..FILES {
        let start = file * SERIES_PER_FILE;
        let points =
            (start..start + SERIES_PER_FILE).flat_map(|index| TIMESTAMPS.map(|ts| (index, ts)));
        put_points(&engine, region_id, points).await;
        flush_region(&engine, region_id, Some(ROW_GROUP_ROWS)).await;
    }

    let full = read_series(&engine, region_id, ScanRequest::default()).await;
    let before = counters();
    let sampled = read_series(&engine, region_id, series_sample_request(1, 4)).await;
    let after = counters();

    let files_pruned = delta(&before, &after, "files_pruned");
    let rows_read = sampled.values().map(Vec::len).sum::<usize>();
    let rows_total = full.values().map(Vec::len).sum::<usize>();
    println!(
        "flat series sample 1/4 over {FILES} files: files pruned {files_pruned}, rows read \
         {rows_read}/{rows_total}, {} series of {}",
        sampled.len(),
        full.len()
    );

    assert_eq!(FILES * SERIES_PER_FILE, full.len());
    assert_eq!(
        FILES as u64 - 1,
        files_pruned,
        "every file above the bound must be pruned, and only those"
    );
    assert_eq!(
        kept_by_sample(1, 4, FILES * SERIES_PER_FILE),
        sampled.keys().cloned().collect::<Vec<_>>()
    );
    assert_eq!(
        SERIES_PER_FILE * TIMESTAMPS.len(),
        rows_read,
        "the sample reads the quarter of the fixture its bound keeps"
    );
    assert!(
        rows_read < rows_total,
        "the sample reads less than the full scan: {rows_read}/{rows_total}"
    );
}

/// Both ordinary flat scanners apply the exclusive boundary to SST and memtable rows.
#[tokio::test]
async fn test_flat_series_sample_exclusive_boundary() {
    let _guard = lock_pk_sample_stats().await;
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(one_file_per_flush_config()).await;
    let bound = SeriesSample { num: 1, den: 4 }.tsid_max();

    for (append_mode, region_number) in [(false, 4), (true, 5)] {
        let region_id = RegionId::new(1024, region_number);
        let mut create = sparse_metric_create_request("flat");
        create
            .options
            .insert("append_mode".into(), append_mode.to_string());
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();

        for timestamp in [1000, 2000] {
            put_tsids(
                &engine,
                region_id,
                [bound - 1, bound, bound + 1]
                    .into_iter()
                    .enumerate()
                    .map(|(index, tsid)| (index, tsid, timestamp)),
            )
            .await;
            if timestamp == 1000 {
                flush_region(&engine, region_id, None).await;
            }
        }
        let full = read_series(&engine, region_id, ScanRequest::default()).await;
        assert_eq!(
            (0..3)
                .map(|index| (tag_of(index), vec![1000, 2000]))
                .collect::<BTreeMap<_, _>>(),
            full
        );
        for distribution in [
            None,
            Some(TimeSeriesDistribution::TimeWindowed),
            Some(TimeSeriesDistribution::PerSeries),
        ] {
            let mut request = series_sample_request(1, 4);
            request.distribution = distribution;
            let scanner = engine.scanner(region_id, request.clone()).await.unwrap();
            match (append_mode, distribution) {
                (_, Some(TimeSeriesDistribution::PerSeries)) => {
                    assert!(matches!(scanner, Scanner::Series(_)));
                }
                (true, _) => assert!(matches!(scanner, Scanner::Unordered(_))),
                (false, _) => assert!(matches!(scanner, Scanner::Seq(_))),
            }
            let sampled = read_series(&engine, region_id, request).await;
            assert_eq!(
                BTreeMap::from([(tag_of(0), vec![1000, 2000])]),
                sampled,
                "append_mode {append_mode}, distribution {distribution:?}"
            );
        }
    }
}

/// A file straddling the bound is kept, its row groups above it are pruned, and the
/// rows of the kept file outside it are filtered exactly.
#[tokio::test]
#[allow(clippy::print_stdout)] // The pruned counts are this test's evidence.
async fn test_flat_series_sample_keeps_file_straddling_the_bound() {
    let _guard = lock_pk_sample_stats().await;
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(one_file_per_flush_config()).await;
    let region_id = RegionId::new(1024, 2);
    create_flat_metric_region(&engine, region_id).await;

    // One file of 16 series: the exclusive bound `1/4 * 2^64` equals the tsid of
    // series 8, so the file is neither entirely below nor entirely above it. With
    // three points per series and eight rows per group, the groups below the bound
    // end exactly at series 7, so the groups of series 8 and later are prunable.
    const SERIES: usize = 16;
    let points = (0..SERIES).flat_map(|index| TIMESTAMPS.map(|ts| (index, ts)));
    put_points(&engine, region_id, points).await;
    flush_region(&engine, region_id, Some(ROW_GROUP_ROWS)).await;

    let full = read_series(&engine, region_id, ScanRequest::default()).await;
    let before = counters();
    let scanner = engine
        .scanner(region_id, series_sample_request(1, 4))
        .await
        .unwrap();
    assert!(matches!(&scanner, Scanner::Seq(_)));
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let after = counters();
    let sampled = series_from_batches(&batches);

    let files_pruned = delta(&before, &after, "files_pruned");
    let row_groups_pruned = delta(&before, &after, "row_groups_pruned");
    let row_groups_checked = delta(&before, &after, "row_groups_checked");
    let expected = kept_by_sample(1, 4, SERIES);
    println!(
        "flat series sample 1/4 over one straddling file: files pruned {files_pruned}, row groups \
         pruned {row_groups_pruned}/{row_groups_checked}, {} series of {} kept {:?}",
        sampled.len(),
        full.len(),
        expected
    );

    assert_eq!(0, files_pruned, "the only file holds rows below the bound");
    assert!(
        row_groups_pruned > 0,
        "the row groups above the bound must be pruned: {row_groups_pruned}"
    );
    assert!(
        row_groups_pruned < row_groups_checked,
        "the row groups below the bound must still be read: \
         {row_groups_pruned}/{row_groups_checked}"
    );
    assert_eq!(expected, sampled.keys().cloned().collect::<Vec<_>>());
    // The rows of the kept file outside the bound are filtered exactly, point by
    // point: the sampled scan equals the full scan restricted to the kept series.
    let expected_rows: BTreeMap<_, _> = full
        .iter()
        .filter(|(tag, _)| expected.contains(tag))
        .map(|(tag, timestamps)| (tag.clone(), timestamps.clone()))
        .collect();
    assert_eq!(expected_rows, sampled);
}

/// A region without a flat metric key is rejected instead of reading every series.
#[tokio::test]
async fn test_series_sample_rejects_non_metric_region() {
    let _guard = lock_pk_sample_stats().await;
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 3);
    let request = crate::test_util::CreateRequestBuilder::new()
        .tag_num(1)
        .field_num(1)
        .build();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let Err(error) = engine.scanner(region_id, series_sample_request(1, 4)).await else {
        panic!("a region without a sparse metric key must reject a series sample");
    };
    assert!(
        error.to_string().contains("sparse metric region"),
        "{error}"
    );
}

/// A sparse key alone does not make a non-flat, non-Narthex region sampleable.
#[tokio::test]
async fn test_series_sample_rejects_unsupported_format() {
    use std::sync::Arc;

    use store_api::codec::PrimaryKeyEncoding;

    use crate::cache::CacheStrategy;
    use crate::memtable::time_partition::TimePartitions;
    use crate::read::scan_region::ScanRegion;
    use crate::region::options::RegionOptions;
    use crate::region::version::VersionBuilder;
    use crate::test_util::memtable_util::EmptyMemtableBuilder;
    use crate::test_util::scheduler_util::SchedulerEnv;
    use crate::test_util::sst_util::sst_region_metadata_with_encoding;

    let env = SchedulerEnv::new().await;
    let metadata = Arc::new(sst_region_metadata_with_encoding(
        PrimaryKeyEncoding::Sparse,
    ));
    let mutable = TimePartitions::new(
        metadata.clone(),
        Arc::new(EmptyMemtableBuilder::default()),
        0,
        None,
    );
    let version = Arc::new(
        VersionBuilder::new(metadata, mutable)
            .options(RegionOptions {
                sst_format: Some(crate::sst::FormatType::PrimaryKey),
                ..Default::default()
            })
            .build(),
    );
    let error = match ScanRegion::new(
        version,
        env.access_layer.clone(),
        series_sample_request(1, 4),
        CacheStrategy::Disabled,
    )
    .scanner()
    .await
    {
        Ok(_) => panic!("a sparse region with an unsupported format must reject a series sample"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("Narthex- or flat-formatted"),
        "{error}"
    );
}
