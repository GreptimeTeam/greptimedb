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
use std::sync::Arc;

use api::v1::{ColumnSchema, Row, Rows};
use datatypes::arrow::array::UInt64Array;
use datatypes::value::Value;
use futures::TryStreamExt;
use partition::expr::{Operand, PartitionExpr, col as partition_col};
use store_api::region_engine::RegionEngine;
use store_api::region_request::RegionRequest;
use store_api::storage::{CursorShard, RegionId, ScanRequest};

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::error::Error;
use crate::read::stream::ScanBatch;
use crate::test_util;
use crate::test_util::{CreateRequestBuilder, TestEnv};

/// The shard `tag_0 >= lo AND tag_0 < hi` of the test schema.
///
/// The bounds are the tag column's own strings: the reader compiles a shard expression into a
/// row filter of that column's type, so a numeric bound would not be evaluable at all.
pub(crate) fn shard(lo: &str, hi: &str) -> PartitionExpr {
    partition_col("tag_0")
        .gt_eq(Operand::Value(Value::String(lo.into())))
        .and(partition_col("tag_0").lt(Operand::Value(Value::String(hi.into()))))
}

/// The identity a shard cursor carries for [`shard`].
pub(crate) fn shard_identity(lo: &str, hi: &str) -> String {
    shard(lo, hi).as_json_str().unwrap()
}

/// The cursor of the shard `tag_0 in [lo, hi)` of `creator`'s numbers, consumed up to `seq`.
pub(crate) fn shard_cursor(creator: RegionId, lo: &str, hi: &str, seq: u64) -> CursorShard {
    CursorShard::new(creator.as_u64(), Some(shard_identity(lo, hi)), seq)
}

/// A physical-sequence read of `region` filtered by the shards of `creator`'s domain, bounded by
/// the exact range `(min, max]`.
pub(crate) fn shard_scan(
    creator: RegionId,
    shards: Vec<CursorShard>,
    min: u64,
    max: u64,
) -> ScanRequest {
    ScanRequest {
        exact_sequence_range: true,
        read_row_sequence: true,
        memtable_min_sequence: Some(min),
        memtable_max_sequence: Some(max),
        creator_cursor_shards: Some(Arc::new(BTreeMap::from([(creator.as_u64(), shards)]))),
        ..Default::default()
    }
}

/// The same exact range without the physical-sequence opt-in: the legacy read every other caller
/// keeps using.
pub(crate) fn legacy_scan(min: u64, max: u64) -> ScanRequest {
    ScanRequest {
        exact_sequence_range: true,
        memtable_min_sequence: Some(min),
        memtable_max_sequence: Some(max),
        ..Default::default()
    }
}

/// Creates an append-only region that keeps the per-row sequences, routed in `domain`.
///
/// A shard read compares the domains it is dispatched with against the domain the region actually
/// routes, so a region whose shards are slices of a window states that window.
pub(crate) async fn create_region_in_domain(
    engine: &MitoEngine,
    region: RegionId,
    domain: &PartitionExpr,
) -> Vec<ColumnSchema> {
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .insert_option("sst_format", "primary_key")
        .partition_expr_json(Some(domain.as_json_str().unwrap()))
        .build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(region, RegionRequest::Create(request))
        .await
        .unwrap();
    schema
}

/// Creates an append-only region that keeps the per-row sequences, with `sst_format` selecting
/// the SST format.
pub(crate) async fn create_region(
    engine: &MitoEngine,
    region: RegionId,
    sst_format: &str,
) -> Vec<ColumnSchema> {
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .insert_option("sst_format", sst_format)
        .build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(region, RegionRequest::Create(request))
        .await
        .unwrap();
    schema
}

/// Writes five rows of the series `1` (the shard `[0, 5)`) and one row of the series `6` (the
/// shard `[5, 9)`), so the numbers 1..5 belong to the left shard and 6 to the right one.
pub(crate) async fn put_two_shards(engine: &MitoEngine, region: RegionId, schema: &[ColumnSchema]) {
    let mut rows: Vec<Row> = test_util::build_rows_for_key("1", 0, 5, 0);
    rows.extend(test_util::build_rows_for_key("6", 5, 6, 0));
    test_util::put_rows(
        engine,
        region,
        Rows {
            schema: schema.to_vec(),
            rows,
        },
    )
    .await;
}

/// Scans one region through the scanner a datanode uses and returns `(timestamp, sequence)` of
/// every surviving row, sorted.
pub(crate) async fn scan_row_sequences(
    engine: &MitoEngine,
    region: RegionId,
    request: ScanRequest,
) -> Vec<(i64, u64)> {
    let mut stream = engine.scan_batch(region, request, true).await.unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = stream.try_next().await.unwrap() {
        let ScanBatch::RecordBatch(batch) = batch else {
            panic!("a flat scan yields record batches");
        };
        let num_columns = batch.num_columns();
        let time_index = batch.column(num_columns - 4).clone();
        let timestamps = crate::read::timestamp_array_to_i64_slice(&time_index);
        let sequences = batch
            .column(num_columns - 2)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("sequence column");
        for (idx, sequence) in sequences.values().iter().enumerate() {
            rows.push((timestamps[idx], *sequence));
        }
    }
    rows.sort_unstable();
    rows
}

/// Runs a scan that must not succeed and returns its error.
pub(crate) async fn scan_error(
    engine: &MitoEngine,
    region: RegionId,
    request: ScanRequest,
) -> Error {
    let mut stream = match engine.scan_batch(region, request, true).await {
        Ok(stream) => stream,
        Err(err) => return err,
    };
    loop {
        match stream.try_next().await {
            Ok(Some(_)) => continue,
            Ok(None) => panic!("an exact read that cannot prove its rows must fail"),
            Err(err) => return err,
        }
    }
}

/// Runs a scan that must be refused before it is opened, and returns its error.
///
/// A layout that does not describe the data held is refused while the scan is built, so no range
/// is opened and no row is read: the caller learns it before anything else runs.
pub(crate) async fn scan_open_error(
    engine: &MitoEngine,
    region: RegionId,
    request: ScanRequest,
) -> Error {
    match engine.scan_batch(region, request, true).await {
        Ok(_) => panic!("a layout that does not describe the data held must be refused at open"),
        Err(err) => err,
    }
}

/// Adds the entry a shard read states of the scanned region itself: a holder states the domain it
/// writes in, even while it holds no row of its own yet.
pub(crate) fn with_own_shard(
    mut request: ScanRequest,
    own: RegionId,
    shards: Vec<CursorShard>,
) -> ScanRequest {
    let mut stated = request
        .creator_cursor_shards
        .take()
        .map(|stated| (*stated).clone())
        .unwrap_or_default();
    stated.insert(own.as_u64(), shards);
    request.creator_cursor_shards = Some(Arc::new(stated));
    request
}

/// A region's own file holding rows of two shards is split by the expression each row satisfies:
/// the rows of the shard consumed up to 5 are not delivered again, and the row at 6 of the shard
/// consumed up to 2 still is. Bounding the whole file by one cursor cannot do that — the least
/// advanced one (2) re-delivers the rows 3, 4 and 5, the most advanced one (5) drops the row 6.
#[tokio::test]
async fn test_shard_scan_splits_own_file_rows_by_their_expression() {
    let mut env = TestEnv::with_prefix("test_shard_scan_splits_own_file_rows").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region_in_domain(&engine, region, &shard("0", "9")).await;
    put_two_shards(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    let rows = scan_row_sequences(
        &engine,
        region,
        shard_scan(
            region,
            vec![
                shard_cursor(region, "0", "5", 5),
                shard_cursor(region, "5", "9", 2),
            ],
            1,
            20,
        ),
    )
    .await;
    assert_eq!(
        vec![(5000, 6)],
        rows,
        "the row at 6 belongs to the shard consumed up to 2 and must be delivered; the rows at \
         3, 4 and 5 belong to the shard consumed up to 5 and must not be delivered again"
    );
}

/// A scan that does not opt in keeps the region-level floor: every row above the cursor is
/// delivered, including the rows a more advanced shard has already consumed.
#[tokio::test]
async fn test_legacy_scan_keeps_the_region_floor() {
    let mut env = TestEnv::with_prefix("test_legacy_scan_keeps_the_region_floor").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    put_two_shards(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    let rows = scan_row_sequences(&engine, region, legacy_scan(1, 20)).await;
    assert_eq!(
        vec![(1000, 2), (2000, 3), (3000, 4), (4000, 5), (5000, 6)],
        rows,
        "a read without the physical-sequence opt-in keeps bounding every row by one floor"
    );

    // The same floor bounds a time-series memtable.
    let memtable_region = RegionId::new(1, 2);
    let schema = create_region(&engine, memtable_region, "primary_key").await;
    put_two_shards(&engine, memtable_region, &schema).await;
    let rows = scan_row_sequences(&engine, memtable_region, legacy_scan(1, 20)).await;
    assert_eq!(
        vec![(1000, 2), (2000, 3), (3000, 4), (4000, 5), (5000, 6)],
        rows,
        "the legacy memtable read keeps the region-level floor"
    );
}

/// The per-row decision survives a projection that does not carry the tag column: the scan adds
/// the columns the shard expressions reference as internal columns, so the output schema stays the
/// projected one and the shard is still resolved.
#[tokio::test]
async fn test_shard_scan_reads_the_shard_column_without_projecting_it() {
    let mut env = TestEnv::with_prefix("test_shard_scan_reads_shard_column").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region_in_domain(&engine, region, &shard("0", "9")).await;
    put_two_shards(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    let mut request = shard_scan(
        region,
        vec![
            shard_cursor(region, "0", "5", 5),
            shard_cursor(region, "5", "9", 2),
        ],
        1,
        20,
    );
    // Only the field column: `tag_0` is not projected.
    request.projection = Some(vec![1]);
    let rows = scan_row_sequences(&engine, region, request).await;
    assert_eq!(vec![(5000, 6)], rows);
}

/// Two shards of one domain may both select the same series while owing different rows. The row
/// is then kept when **at least one** selecting shard still owes it under that shard's own
/// range — the intervals are never merged into one across the gap between them, and one shard's
/// bound never decides another's row.
///
/// The intervals `(0, 3]` and `(4, 8]` both select the series: the row at 6 belongs to the
/// second and must be delivered, and the row at 4 belongs to neither and must not.
#[tokio::test]
async fn test_shard_scan_keeps_a_row_owed_by_any_selecting_shard() {
    let mut env = TestEnv::with_prefix("test_shard_scan_any_selecting_shard").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region = RegionId::new(1, 1);
    let shards = || {
        vec![
            shard_cursor(region, "0", "9", 0).with_until(3),
            shard_cursor(region, "0", "9", 4).with_until(8),
        ]
    };
    let expected = vec![
        (0, 1),
        (1000, 2),
        (2000, 3),
        (4000, 5),
        (5000, 6),
        (6000, 7),
        (7000, 8),
    ];

    let schema = create_region_in_domain(&engine, region, &shard("0", "9")).await;
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("1", 0, 8, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, region, None).await;

    let rows = scan_row_sequences(&engine, region, shard_scan(region, shards(), 0, 10)).await;
    assert_eq!(
        expected, rows,
        "a row is owed by any selecting shard, never by a range spanning the gap between two of \
         them"
    );
}

/// Two **distinct** expressions of one domain may overlap, so one physical row is attributed to
/// several shards at once instead of to exactly one. The row is then delivered once when any
/// matching shard still owes it under that shard's own range, and omitted only when every
/// matching shard's range excludes it — no shard's cursor or upper bound decides another's row.
///
/// The rows of tag `7` match both `[0, 8)` and `[5, 9)`. With `[0, 8)` consumed up to 1 and its
/// delta ending at 3, `[5, 9)` consumed up to 0 and its delta ending at 4, the row numbered 1 is
/// owed by `[5, 9)` alone, the rows 2 and 3 by both and delivered once, the row 4 by `[5, 9)`
/// alone because the other delta ends at 3, and the rows above 4 by neither.
#[tokio::test]
async fn test_shard_scan_keeps_a_row_matching_two_overlapping_expressions() {
    let mut env = TestEnv::with_prefix("test_shard_scan_overlapping_expressions").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region = RegionId::new(1, 1);
    let shards = || {
        vec![
            shard_cursor(region, "0", "8", 1).with_until(3),
            shard_cursor(region, "5", "9", 0).with_until(4),
        ]
    };
    let all_rows = vec![
        (0, 1),
        (1000, 2),
        (2000, 3),
        (3000, 4),
        (4000, 5),
        (5000, 6),
        (6000, 7),
        (7000, 8),
    ];
    let expected = vec![(0, 1), (1000, 2), (2000, 3), (3000, 4)];

    let schema = create_region_in_domain(&engine, region, &shard("0", "9")).await;
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("7", 0, 8, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, region, None).await;

    // Both shards unbounded: every row exists, both expressions select it, and the rows are
    // numbered 1..8 in timestamp order.
    let rows = scan_row_sequences(
        &engine,
        region,
        shard_scan(
            region,
            vec![
                shard_cursor(region, "0", "8", 0),
                shard_cursor(region, "5", "9", 0),
            ],
            0,
            20,
        ),
    )
    .await;
    assert_eq!(
        all_rows, rows,
        "every row of tag 7 is selected by both expressions and numbered 1..8"
    );

    let rows = scan_row_sequences(&engine, region, shard_scan(region, shards(), 0, 20)).await;
    assert_eq!(
        expected, rows,
        "a row two overlapping shards select is delivered once while either still owes it, and \
         omitted once both ranges exclude it"
    );
}
