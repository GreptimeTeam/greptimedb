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

use api::v1::Rows;
use store_api::storage::{CursorShard, RegionId};

use super::scan_slice_test::{
    create_region, create_region_in_domain, put_two_shards, scan_error, scan_row_sequences,
    scan_shard_watermarks, shard, shard_cursor, shard_scan,
};
use crate::config::MitoConfig;
use crate::test_util;
use crate::test_util::TestEnv;

/// Writes five rows of the series `1`, all of them inside the shard `[0, 5)`.
async fn put_left_shard_only(
    engine: &crate::engine::MitoEngine,
    region: RegionId,
    schema: &[api::v1::ColumnSchema],
) {
    test_util::put_rows(
        engine,
        region,
        Rows {
            schema: schema.to_vec(),
            rows: test_util::build_rows_for_key("1", 0, 5, 0),
        },
    )
    .await;
}

/// A shard that states the last sequence its delta covers bounds the file from above as well: a
/// row above that bound was numbered after the delta this read stands for, so delivering it here
/// would report progress the caller has not made.
#[tokio::test]
async fn test_shard_scan_drops_rows_above_the_shard_upper_bound() {
    let mut env = TestEnv::with_prefix("test_shard_scan_shard_upper_bound").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    put_left_shard_only(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    // The delta is `(1, 3]`: the rows 4 and 5 carry numbers the cursor did not consume and the
    // bound does not cover.
    let rows = scan_row_sequences(
        &engine,
        region,
        shard_scan(
            region,
            vec![CursorShard::whole_domain(region.as_u64(), 1).with_until(3)],
            0,
            20,
        ),
    )
    .await;
    assert_eq!(
        vec![(1000, 2), (2000, 3)],
        rows,
        "the rows above the shard's own upper bound belong to a later delta"
    );
}

/// A shard that states no upper bound keeps the unbounded `(cursor, +inf)` filter it always had:
/// the bound is optional evidence, and a read that lacks it must not lose a row no bound excludes.
#[tokio::test]
async fn test_shard_scan_reads_above_the_cursor_without_an_upper_bound() {
    let mut env = TestEnv::with_prefix("test_shard_scan_without_upper_bound").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    put_left_shard_only(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    let rows = scan_row_sequences(
        &engine,
        region,
        shard_scan(
            region,
            vec![CursorShard::whole_domain(region.as_u64(), 1)],
            0,
            20,
        ),
    )
    .await;
    assert_eq!(
        vec![(1000, 2), (2000, 3), (3000, 4), (4000, 5)],
        rows,
        "without a bound every row above the cursor is still owed"
    );
}

/// Several candidate shards: each row is bounded by the upper bound of the shard it belongs to,
/// never by one bound for the whole file. The counterexample this pins: the shard holding the
/// rows 3, 4 and 5 proves its delta ends at 3 while the other shard's reaches 9, so bounding the
/// whole file by the least bound would drop the row 6 that its own shard still owes.
#[tokio::test]
async fn test_shard_scan_bounds_each_shard_by_its_own_upper_bound() {
    let mut env = TestEnv::with_prefix("test_shard_scan_shard_own_upper_bound").await;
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
                shard_cursor(region, "0", "5", 2).with_until(3),
                shard_cursor(region, "5", "9", 2).with_until(9),
            ],
            1,
            20,
        ),
    )
    .await;
    assert_eq!(
        vec![(2000, 3), (5000, 6)],
        rows,
        "the row at 6 belongs to the shard whose delta reaches 9, and the rows 4 and 5 to the \
         shard whose delta ends at 3"
    );
}

/// A shard that names no expression selects the whole domain, and its range still bounds every
/// row: skipping the expression evaluation must not fall back to the region-level floor.
///
/// Request `(0, 10]` with the whole-domain shard `(1, 3]`: the rows 2 and 3 are owed, and the
/// file must deliver exactly them.
#[tokio::test]
async fn test_shard_scan_whole_domain_shard_bounds_the_file() {
    let mut env = TestEnv::with_prefix("test_shard_scan_whole_domain_shard").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    put_left_shard_only(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    let rows = scan_row_sequences(
        &engine,
        region,
        shard_scan(
            region,
            vec![CursorShard::whole_domain(region.as_u64(), 1).with_until(3)],
            0,
            10,
        ),
    )
    .await;
    assert_eq!(
        vec![(1000, 2), (2000, 3)],
        rows,
        "a whole-domain shard still bounds the rows it owes"
    );
}

/// The read's own snapshot `H` caps every effective bound of this region's rows: a row this
/// region numbered above `H` does not exist yet in this read, so no shard owes it. A shard that
/// states a looser bound (`(1, 6]` with `H = 4`) must not deliver the row at 5, and the round must
/// not state 6 either: the rows committed into that range later would be skipped.
#[tokio::test]
async fn test_shard_scan_caps_own_upper_bound_by_the_snapshot() {
    let mut env = TestEnv::with_prefix("test_shard_scan_caps_by_snapshot").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    put_left_shard_only(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    let request = shard_scan(
        region,
        vec![CursorShard::whole_domain(region.as_u64(), 1).with_until(6)],
        0,
        4,
    );
    let rows = scan_row_sequences(&engine, region, request.clone()).await;
    assert_eq!(
        vec![(1000, 2), (2000, 3), (3000, 4)],
        rows,
        "the read's own snapshot caps what its shards may owe"
    );

    let report = scan_shard_watermarks(&engine, region, request).await;
    assert_eq!(
        vec![(region.as_u64(), 4)],
        report
            .iter()
            .map(|watermark| (watermark.creator, watermark.seq_h))
            .collect::<Vec<_>>(),
        "the round states the 4 it read, never the 6 the shard stated and the region never \
         committed"
    );
}

/// The request floor is the region-level lower bound used to prune files, so it is conservative
/// only while it does not exceed a shard's own floor: a shard consumed up to 2 still owes the
/// rows above it, and pruning them away would truncate the delta. The read is refused instead.
#[tokio::test]
async fn test_shard_scan_rejects_a_request_floor_above_a_shard_floor() {
    let mut env = TestEnv::with_prefix("test_shard_scan_floor_above_shard").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region_in_domain(&engine, region, &shard("0", "5")).await;
    put_left_shard_only(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    let err = scan_error(
        &engine,
        region,
        shard_scan(region, vec![shard_cursor(region, "0", "5", 2)], 5, 10),
    )
    .await;
    assert!(
        matches!(err, crate::error::Error::SequenceRangeUnsupported { .. }),
        "a request floor above a shard's own floor must not prune that shard's rows: {err}"
    );
}

/// A shard whose upper bound sits below its own cursor owes no row at all, so it is an invalid
/// request rather than an empty range.
#[tokio::test]
async fn test_shard_scan_rejects_an_inverted_shard_bound() {
    let mut env = TestEnv::with_prefix("test_shard_scan_inverted_bound").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    put_left_shard_only(&engine, region, &schema).await;

    let err = scan_error(
        &engine,
        region,
        shard_scan(
            region,
            vec![CursorShard::whole_domain(region.as_u64(), 3).with_until(2)],
            0,
            10,
        ),
    )
    .await;
    assert!(
        matches!(err, crate::error::Error::InvalidRequest { .. }),
        "an upper bound below the shard's own cursor is an invalid request: {err}"
    );
}

/// Runs the mixed-shard read of `region` twice: the whole-domain shard owes the rows 2 and 3
/// while the partial shard `[0, 5)` owes them nothing, and then the partial shard consumed up to
/// 2 owes the rows 3, 4 and 5, so the union of both shards is exactly what the read delivers.
async fn scan_whole_domain_with_a_partial_shard(
    engine: &crate::engine::MitoEngine,
    region: RegionId,
) -> (Vec<(i64, u64)>, Vec<(i64, u64)>) {
    let rows = scan_row_sequences(
        engine,
        region,
        shard_scan(
            region,
            vec![
                shard_cursor(region, "0", "5", 5),
                CursorShard::whole_domain(region.as_u64(), 1).with_until(3),
            ],
            0,
            10,
        ),
    )
    .await;
    let lagging = scan_row_sequences(
        engine,
        region,
        shard_scan(
            region,
            vec![
                shard_cursor(region, "0", "5", 2),
                CursorShard::whole_domain(region.as_u64(), 1).with_until(3),
            ],
            0,
            10,
        ),
    )
    .await;
    (rows, lagging)
}

/// The same mixed shards over a flushed file, whose per-row rule compiles the whole-domain shard
/// into a filter selecting every row instead of refusing the file.
#[tokio::test]
async fn test_shard_scan_whole_domain_shard_with_a_partial_shard_flushed_sst() {
    let mut env = TestEnv::with_prefix("test_shard_scan_whole_domain_with_partial_sst").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    put_left_shard_only(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    let (rows, lagging) = scan_whole_domain_with_a_partial_shard(&engine, region).await;
    assert_eq!(
        vec![(1000, 2), (2000, 3)],
        rows,
        "a file keeps the rows the whole-domain shard owes"
    );
    assert_eq!(
        vec![(1000, 2), (2000, 3), (3000, 4), (4000, 5)],
        lagging,
        "a file keeps the union of what each selecting shard owes"
    );
}
