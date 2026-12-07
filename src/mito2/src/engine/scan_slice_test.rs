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
use std::num::NonZeroU64;
use std::sync::Arc;

use api::v1::{ColumnSchema, Row, Rows};
use common_recordbatch::adapter::{
    PIECE_WATERMARK_METRIC, PieceWatermark, PieceWatermarkAccumulator,
};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricValue};
use datatypes::arrow::array::UInt64Array;
use datatypes::value::Value;
use futures::TryStreamExt;
use partition::expr::{Operand, PartitionExpr, col as partition_col};
use store_api::region_engine::{QueryScanContext, RegionEngine};
use store_api::region_request::RegionRequest;
use store_api::storage::{CursorShard, RegionId, ScanRequest};

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::error::Error;
use crate::read::stream::{ScanBatch, ScanBatchStream};
use crate::region::version::VersionBuilder;
use crate::sst::file::{FileMeta, RowSequenceProvenance};
use crate::sst::file_purger::NoopFilePurger;
use crate::test_util;
use crate::test_util::{CreateRequestBuilder, TestEnv};

/// The piece `tag_0 >= lo AND tag_0 < hi` of the test schema.
///
/// The bounds are the tag column's own strings: the reader compiles a piece expression into a
/// row filter of that column's type, so a numeric bound would not be evaluable at all.
pub(crate) fn piece(lo: &str, hi: &str) -> PartitionExpr {
    partition_col("tag_0")
        .gt_eq(Operand::Value(Value::String(lo.into())))
        .and(partition_col("tag_0").lt(Operand::Value(Value::String(hi.into()))))
}

/// The identity a piece cursor carries for [`piece`].
pub(crate) fn piece_identity(lo: &str, hi: &str) -> String {
    piece(lo, hi).as_json_str().unwrap()
}

/// The cursor of the piece `tag_0 in [lo, hi)` consumed up to `seq`.
pub(crate) fn piece_cursor(lo: &str, hi: &str, seq: u64) -> CursorShard {
    CursorShard::new(Some(piece_identity(lo, hi)), seq)
}

/// A physical-sequence read of `region` filtered by the pieces of `creator`'s domain, bounded by
/// the exact range `(min, max]`.
pub(crate) fn piece_scan(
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

/// Creates the same region, held in `domain` as its partition expression.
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

/// Writes five rows of the series `1` (the piece `[0, 5)`) and one row of the series `6` (the
/// piece `[5, 9)`), so the numbers 1..5 belong to the left piece and 6 to the right one.
pub(crate) async fn put_two_pieces(engine: &MitoEngine, region: RegionId, schema: &[ColumnSchema]) {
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
    let stream = engine.scan_batch(region, request, true).await.unwrap();
    collect_row_sequences(stream).await
}

/// The `(timestamp, sequence)` of every surviving row of `stream`, sorted.
pub(crate) async fn collect_row_sequences(mut stream: ScanBatchStream) -> Vec<(i64, u64)> {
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

/// Drains a scan the way a plan node runs one, and returns the piece watermarks it reported.
pub(crate) async fn scan_piece_watermarks(
    engine: &MitoEngine,
    region: RegionId,
    request: ScanRequest,
) -> Vec<PieceWatermark> {
    let scanner = engine.handle_query(region, request).await.unwrap();
    let metrics_set = ExecutionPlanMetricsSet::new();
    let mut stream = scanner
        .scan_partition(&QueryScanContext::default(), &metrics_set, 0)
        .unwrap();
    while stream.try_next().await.unwrap().is_some() {}
    piece_watermarks_of(&metrics_set)
}

/// The report the scan registered among `metrics_set`, read the way a consumer of the plan's
/// metrics reads it.
fn piece_watermarks_of(metrics_set: &ExecutionPlanMetricsSet) -> Vec<PieceWatermark> {
    metrics_set
        .clone_inner()
        .aggregate_by_name()
        .iter()
        .filter_map(|metric| match metric.value() {
            MetricValue::Custom { name, value } if name.as_ref() == PIECE_WATERMARK_METRIC => Some(
                value
                    .as_any()
                    .downcast_ref::<PieceWatermarkAccumulator>()
                    .map(PieceWatermarkAccumulator::report)
                    .unwrap_or_default(),
            ),
            _ => None,
        })
        .flatten()
        .collect()
}

/// A region's own file holding rows of two pieces is split by the expression each row satisfies:
/// the rows of the piece consumed up to 5 are not delivered again, and the row at 6 of the piece
/// consumed up to 2 still is. Bounding the whole file by one cursor cannot do that — the least
/// advanced one (2) re-delivers the rows 3, 4 and 5, the most advanced one (5) drops the row 6.
#[tokio::test]
async fn test_piece_scan_splits_own_file_rows_by_their_expression() {
    let mut env = TestEnv::with_prefix("test_piece_scan_splits_own_file_rows").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    put_two_pieces(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    let rows = scan_row_sequences(
        &engine,
        region,
        piece_scan(
            region,
            vec![piece_cursor("0", "5", 5), piece_cursor("5", "9", 2)],
            1,
            20,
        ),
    )
    .await;
    assert_eq!(
        vec![(5000, 6)],
        rows,
        "the row at 6 belongs to the piece consumed up to 2 and must be delivered; the rows at \
         3, 4 and 5 belong to the piece consumed up to 5 and must not be delivered again"
    );
}

/// A scan that does not opt in keeps the region-level floor: every row above the cursor is
/// delivered, including the rows a more advanced piece has already consumed.
#[tokio::test]
async fn test_legacy_scan_keeps_the_region_floor() {
    let mut env = TestEnv::with_prefix("test_legacy_scan_keeps_the_region_floor").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    put_two_pieces(&engine, region, &schema).await;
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
    put_two_pieces(&engine, memtable_region, &schema).await;
    let rows = scan_row_sequences(&engine, memtable_region, legacy_scan(1, 20)).await;
    assert_eq!(
        vec![(1000, 2), (2000, 3), (3000, 4), (4000, 5), (5000, 6)],
        rows,
        "the legacy memtable read keeps the region-level floor"
    );
}

/// The per-row decision survives a projection that does not carry the tag column: the scan adds
/// the columns the piece expressions reference as internal columns, so the output schema stays the
/// projected one and the piece is still resolved.
#[tokio::test]
async fn test_piece_scan_reads_the_piece_column_without_projecting_it() {
    let mut env = TestEnv::with_prefix("test_piece_scan_reads_piece_column").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    put_two_pieces(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    let mut request = piece_scan(
        region,
        vec![piece_cursor("0", "5", 5), piece_cursor("5", "9", 2)],
        1,
        20,
    );
    // Only the field column: `tag_0` is not projected.
    request.projection = Some(vec![1]);
    let rows = scan_row_sequences(&engine, region, request).await;
    assert_eq!(vec![(5000, 6)], rows);
}

/// Two pieces of one domain may both select the same series while owing different rows. The row
/// is then kept when **at least one** selecting piece still owes it under that piece's own
/// range — the intervals are never merged into one across the gap between them, and one piece's
/// bound never decides another's row.
///
/// The intervals `(0, 3]` and `(4, 8]` both select the series: the row at 6 belongs to the
/// second and must be delivered, and the row at 4 belongs to neither and must not.
#[tokio::test]
async fn test_piece_scan_keeps_a_row_owed_by_any_selecting_piece() {
    let mut env = TestEnv::with_prefix("test_piece_scan_any_selecting_piece").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let shards = || {
        vec![
            piece_cursor("0", "9", 0).with_until(3),
            piece_cursor("0", "9", 4).with_until(8),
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

    let region = RegionId::new(1, 1);
    let schema = create_region(&engine, region, "primary_key").await;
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

    let rows = scan_row_sequences(&engine, region, piece_scan(region, shards(), 0, 10)).await;
    assert_eq!(
        expected, rows,
        "a row is owed by any selecting piece, never by a range spanning the gap between two of \
         them"
    );
}

/// Two **distinct** expressions of one domain may overlap, so one physical row is attributed to
/// several pieces at once instead of to exactly one. The row is then delivered once when any
/// matching piece still owes it under that piece's own range, and omitted only when every
/// matching piece's range excludes it — no piece's cursor or upper bound decides another's row.
///
/// The rows of tag `7` match both `[0, 8)` and `[5, 9)`. With `[0, 8)` consumed up to 1 and its
/// delta ending at 3, `[5, 9)` consumed up to 0 and its delta ending at 4, the row numbered 1 is
/// owed by `[5, 9)` alone, the rows 2 and 3 by both and delivered once, the row 4 by `[5, 9)`
/// alone because the other delta ends at 3, and the rows above 4 by neither.
#[tokio::test]
async fn test_piece_scan_keeps_a_row_matching_two_overlapping_expressions() {
    let mut env = TestEnv::with_prefix("test_piece_scan_overlapping_expressions").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let shards = || {
        vec![
            piece_cursor("0", "8", 1).with_until(3),
            piece_cursor("5", "9", 0).with_until(4),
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

    let region = RegionId::new(1, 1);
    let schema = create_region(&engine, region, "primary_key").await;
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

    // Both pieces unbounded: every row exists, both expressions select it, and the rows are
    // numbered 1..8 in timestamp order.
    let rows = scan_row_sequences(
        &engine,
        region,
        piece_scan(
            region,
            vec![piece_cursor("0", "8", 0), piece_cursor("5", "9", 0)],
            0,
            20,
        ),
    )
    .await;
    assert_eq!(
        all_rows, rows,
        "every row of tag 7 is selected by both expressions and numbered 1..8"
    );

    let rows = scan_row_sequences(&engine, region, piece_scan(region, shards(), 0, 20)).await;
    assert_eq!(
        expected, rows,
        "a row two overlapping pieces select is delivered once while either still owes it, and \
         omitted once both ranges exclude it"
    );
}

/// The sequences a physical read delivered are the creator's own numbers, so the report states the
/// greatest one it handed out rather than the bound the read opened at: the rows at or below the
/// cursor are not delivered again, and the bound the read was given is not what it delivered.
#[tokio::test]
async fn test_piece_scan_reports_the_greatest_sequence_it_delivered() {
    let mut env = TestEnv::with_prefix("test_piece_scan_reports_delivered").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema,
            // Rows numbered 1..=7, timestamped 0..=6000.
            rows: test_util::build_rows_for_key("1", 0, 7, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, region, None).await;

    // Consumed up to 3, read up to 20: the rows 4..=7 are delivered and 7 is the greatest.
    let report = scan_piece_watermarks(
        &engine,
        region,
        piece_scan(region, vec![CursorShard::whole_domain(3)], 0, 20),
    )
    .await;

    assert_eq!(
        vec![PieceWatermark {
            scanned_region: region.as_u64(),
            creator: region.as_u64(),
            partition_expr: None,
            seq_h: 7,
        }],
        report,
        "a physical read of its own file reports the greatest sequence it delivered in its own \
         clock, not the bound it opened at"
    );
}

/// A memtable holds rows the region itself allocated, so delivering them is delivering the
/// region's own piece just as its files are. A round that read 1..=5 from a flushed file and
/// 6..=10 from the memtable reports 10: the memtable rows are counted already, and a consumer that
/// advanced only to the file's 5 would read them again.
#[tokio::test]
async fn test_piece_scan_reports_the_memtable_delivery_of_its_own_piece() {
    let mut env = TestEnv::with_prefix("test_piece_scan_reports_memtable").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema: schema.clone(),
            // Rows numbered 1..=5, timestamped 0..=4000.
            rows: test_util::build_rows_for_key("1", 0, 5, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, region, None).await;
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema,
            // Rows numbered 6..=10, timestamped 5000..=9000.
            rows: test_util::build_rows_for_key("1", 5, 10, 0),
        },
    )
    .await;

    // Consumed up to 0, read up to 20: the file delivers 1..=5 and the memtable 6..=10.
    let first = piece_scan(region, vec![CursorShard::whole_domain(0)], 0, 20);
    let rows = scan_row_sequences(&engine, region, first.clone()).await;
    assert_eq!(
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        rows.iter()
            .map(|(_, sequence)| *sequence)
            .collect::<Vec<_>>(),
        "the file delivers 1..=5 and the memtable 6..=10"
    );

    let report = scan_piece_watermarks(&engine, region, first.clone()).await;
    assert_eq!(
        vec![PieceWatermark {
            scanned_region: region.as_u64(),
            creator: region.as_u64(),
            partition_expr: None,
            seq_h: 10,
        }],
        report,
        "the rows the memtable delivered are the holder's own, so the report states 10 rather \
         than the 5 only the file delivered"
    );

    // The next round reads above what the first one reported, so the rows it already delivered
    // are not delivered a second time.
    let second = piece_scan(region, vec![CursorShard::whole_domain(10)], 10, 20);
    let rows = scan_row_sequences(&engine, region, second.clone()).await;
    assert!(
        rows.is_empty(),
        "a round above the reported bound delivers nothing again, got {rows:?}"
    );

    assert_eq!(
        vec![PieceWatermark {
            scanned_region: region.as_u64(),
            creator: region.as_u64(),
            partition_expr: None,
            seq_h: 20,
        }],
        scan_piece_watermarks(&engine, region, second).await,
        "a round that delivered nothing of its own states the bound it closed at"
    );
}

/// A memtable delivery is split by the piece each row belongs to, the way a file's is: the rows
/// of `[0, 5)` above its own cursor 3 report 5, and the row of `[5, 9)` above its cursor 0 reports
/// 6 — one entry per requested piece, never one entry for the memtable as a whole.
#[tokio::test]
async fn test_piece_scan_reports_memtable_rows_under_their_own_pieces() {
    let mut env = TestEnv::with_prefix("test_piece_scan_memtable_pieces").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);
    let left = piece_identity("0", "5");
    let right = piece_identity("5", "9");

    let schema = create_region(&engine, region, "primary_key").await;
    // Five rows of the piece `[0, 5)` numbered 1..=5 and the row of `[5, 9)` numbered 6, none of
    // them flushed.
    put_two_pieces(&engine, region, &schema).await;

    let report = scan_piece_watermarks(
        &engine,
        region,
        piece_scan(
            region,
            vec![
                CursorShard::new(Some(left.clone()), 3),
                CursorShard::new(Some(right.clone()), 0),
            ],
            0,
            20,
        ),
    )
    .await;

    assert_eq!(
        vec![
            PieceWatermark {
                scanned_region: region.as_u64(),
                creator: region.as_u64(),
                partition_expr: Some(left),
                seq_h: 5,
            },
            PieceWatermark {
                scanned_region: region.as_u64(),
                creator: region.as_u64(),
                partition_expr: Some(right),
                seq_h: 6,
            },
        ],
        report,
        "the memtable rows are credited to the piece each belongs to: 4 and 5 to `[0, 5)`, and 6 \
         to `[5, 9)`"
    );
}

/// A file a repartition moved keeps the numbers its creator allocated, so the region holding it
/// reports them in the creator's clock while its own file stays in its own: a consumer tells the
/// two apart by `creator`, which is how it notices the split.
#[tokio::test]
async fn test_piece_scan_reports_an_adopted_file_in_its_creators_clock() {
    let mut env = TestEnv::with_prefix("test_piece_scan_adopted_file_clock").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);
    let creator = RegionId::new(1, 0);

    let schema = create_region(&engine, region, "primary_key").await;
    // Two rows this region allocated, numbered 1 and 2.
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema: schema.clone(),
            rows: test_util::build_rows_for_key("1", 0, 2, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, region, None).await;

    // Nine rows the creator allocated, numbered 1..=9 and left where it wrote them.
    create_region(&engine, creator, "primary_key").await;
    test_util::put_rows(
        &engine,
        creator,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("1", 0, 9, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, creator, None).await;
    adopt_file(&engine, region, only_file(&engine, creator));

    // The creator consumed up to 5, so 6..=9 is what its file delivered. This region states no
    // cursor of its own, so its own file is bounded by the read's `(0, 20]` alone.
    let report = scan_piece_watermarks(
        &engine,
        region,
        piece_scan(creator, vec![CursorShard::whole_domain(5)], 0, 20),
    )
    .await;

    assert_eq!(
        vec![
            PieceWatermark {
                scanned_region: region.as_u64(),
                creator: creator.as_u64(),
                partition_expr: None,
                seq_h: 9,
            },
            PieceWatermark {
                scanned_region: region.as_u64(),
                creator: region.as_u64(),
                partition_expr: None,
                seq_h: 2,
            },
        ],
        report,
        "an adopted file reports the greatest sequence its creator allocated, and the holder's own \
         file its own"
    );
}

/// A report mirrors the request, not the file it read: the creator was asked for its whole domain,
/// so the delivered rows are reported under that piece — neither the domain its file was written
/// in nor the holder's. The holder's own rows state the holder's own domain, which no piece of
/// this request names.
#[tokio::test]
async fn test_piece_scan_reports_a_foreign_file_under_the_requested_piece() {
    let mut env = TestEnv::with_prefix("test_piece_scan_holder_domain").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);
    let creator = RegionId::new(1, 0);
    let holder_domain = piece("0", "9");

    // Two rows this region allocated, held under `[0, 9)`.
    let schema = create_region_in_domain(&engine, region, &holder_domain).await;
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema: schema.clone(),
            rows: test_util::build_rows_for_key("1", 0, 2, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, region, None).await;

    // Nine rows the creator allocated and wrote under `[0, 5)`, left where it wrote them.
    create_region_in_domain(&engine, creator, &piece("0", "5")).await;
    test_util::put_rows(
        &engine,
        creator,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("1", 0, 9, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, creator, None).await;
    adopt_file(&engine, region, only_file(&engine, creator));

    // The creator consumed up to 5, so 6..=9 is what its file delivered.
    let report = scan_piece_watermarks(
        &engine,
        region,
        piece_scan(creator, vec![CursorShard::whole_domain(5)], 0, 20),
    )
    .await;

    assert_eq!(
        vec![
            PieceWatermark {
                scanned_region: region.as_u64(),
                creator: creator.as_u64(),
                partition_expr: None,
                seq_h: 9,
            },
            PieceWatermark {
                scanned_region: region.as_u64(),
                creator: region.as_u64(),
                partition_expr: Some(holder_domain.as_json_str().unwrap()),
                seq_h: 2,
            },
        ],
        report,
        "a foreign file reports its creator's numbers under the piece the request named, not under \
         the domain its creator wrote it in, and not under the holder's"
    );
}

/// One creator region can be asked for several pieces of its domain at once. Each is read and
/// reported separately: the rows of `[0, 5)` above its own cursor 3 report the greatest of them,
/// and the row of `[5, 9)` above its cursor 0 reports its own — one entry per requested piece,
/// never one entry for the file as a whole.
#[tokio::test]
async fn test_piece_scan_reports_each_requested_piece_of_one_creator() {
    let mut env = TestEnv::with_prefix("test_piece_scan_requested_pieces").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);
    let creator = RegionId::new(1, 0);
    let holder_domain = piece("0", "9");

    // Five rows of the piece `[0, 5)` numbered 1..=5 and the row of the piece `[5, 9)` numbered 6,
    // left where their creator wrote them.
    let schema = create_region_in_domain(&engine, creator, &holder_domain).await;
    put_two_pieces(&engine, creator, &schema).await;
    test_util::flush_region(&engine, creator, None).await;

    create_region_in_domain(&engine, region, &holder_domain).await;
    adopt_file(&engine, region, only_file(&engine, creator));

    let left = piece_identity("0", "5");
    let right = piece_identity("5", "9");
    let round = piece_scan(
        creator,
        vec![
            CursorShard::new(Some(left.clone()), 3),
            CursorShard::new(Some(right.clone()), 0),
        ],
        0,
        20,
    );
    let rows = scan_row_sequences(&engine, region, round.clone()).await;
    assert_eq!(
        vec![(3000, 4), (4000, 5), (5000, 6)],
        rows,
        "each requested piece delivers the rows above its own cursor: 4 and 5 of `[0, 5)`, and 6 \
         of `[5, 9)`"
    );

    let report = scan_piece_watermarks(&engine, region, round).await;
    assert_eq!(
        vec![
            PieceWatermark {
                scanned_region: region.as_u64(),
                creator: creator.as_u64(),
                partition_expr: Some(left),
                seq_h: 5,
            },
            PieceWatermark {
                scanned_region: region.as_u64(),
                creator: creator.as_u64(),
                partition_expr: Some(right),
                seq_h: 6,
            },
            PieceWatermark {
                scanned_region: region.as_u64(),
                creator: region.as_u64(),
                partition_expr: Some(holder_domain.as_json_str().unwrap()),
                seq_h: 20,
            },
        ],
        report,
        "each requested piece reports the greatest row it delivered, and the holder that delivered \
         nothing of its own states the terminal its own domain closed at"
    );
}

/// A read that keeps no per-row sequence says nothing about a piece: it read everything the region
/// had up to the sequence it opened at, which is one bound for its whole domain.
#[tokio::test]
async fn test_legacy_scan_reports_one_whole_domain_bound() {
    let mut env = TestEnv::with_prefix("test_legacy_scan_reports_whole_domain").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    put_two_pieces(&engine, region, &schema).await;
    test_util::flush_region(&engine, region, None).await;

    let report = scan_piece_watermarks(&engine, region, legacy_scan(1, 20)).await;
    assert_eq!(
        vec![PieceWatermark {
            scanned_region: region.as_u64(),
            creator: region.as_u64(),
            partition_expr: None,
            seq_h: 20,
        }],
        report,
        "a read without the physical-sequence opt-in reports its holder's terminal bound"
    );

    // The same holds when the scan delivers nothing at all.
    let empty = RegionId::new(1, 2);
    create_region(&engine, empty, "primary_key").await;
    let report = scan_piece_watermarks(&engine, empty, legacy_scan(0, 11)).await;
    assert_eq!(
        vec![PieceWatermark {
            scanned_region: empty.as_u64(),
            creator: empty.as_u64(),
            partition_expr: None,
            seq_h: 11,
        }],
        report,
        "an empty scan still reports its holder's terminal bound"
    );
}

/// One split round on the real engine, end to end: the holder reads the file its creator left it
/// exactly where that creator's cursor stopped, reports the pieces it delivered, and the next round
/// continues from those reported numbers. The consumed rows are not replayed, the live ones are not
/// lost, and the holder's own rows keep advancing in the holder's own clock.
#[tokio::test]
async fn test_split_round_advances_by_the_reported_watermarks() {
    let mut env = TestEnv::with_prefix("test_split_round_advances").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    // The region `1::0` split into `1::1`, which now holds the file where its creator wrote it.
    let creator = RegionId::new(1, 0);
    let holder = RegionId::new(1, 1);
    let holder_domain = piece("0", "9");
    let holder_expr = piece_identity("0", "9");

    // Nine rows numbered 1..=9 by their creator, written under the creator's domain `[0, 5)`.
    let schema = create_region_in_domain(&engine, creator, &piece("0", "5")).await;
    test_util::put_rows(
        &engine,
        creator,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("1", 0, 9, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, creator, None).await;
    let file = only_file(&engine, creator);
    assert_eq!(
        creator, file.region_id,
        "the file belongs to the region that allocated its rows' numbers"
    );
    assert_eq!(
        Some(RowSequenceProvenance::Original),
        file.physical_row_sequence_proof(),
        "the creator's flush states the numbers its bytes carry"
    );

    let holder_schema = create_region_in_domain(&engine, holder, &holder_domain).await;
    adopt_file(&engine, holder, file);

    // The creator consumed up to 5 before the split, so its file owes 6..=9. The holder allocated
    // no number of its own yet, so its own domain is `(0, 0]` — below every number of the file.
    let own_cursor = committed_sequence(&engine, holder);
    assert_eq!(
        0, own_cursor,
        "the holder's own clock starts at zero and adopting a file allocates no number"
    );
    let creator_piece = |seq: u64| CursorShard::new(Some(holder_expr.clone()), seq);

    // Round 1: the consumed rows 1..=5 are not replayed, the live rows 6..=9 are delivered although
    // the holder's own bound sits below them, and the report states where each piece stopped.
    let round1 = piece_scan(creator, vec![creator_piece(5)], own_cursor, own_cursor);
    let rows = scan_row_sequences(&engine, holder, round1.clone()).await;
    assert_eq!(
        vec![(5000, 6), (6000, 7), (7000, 8), (8000, 9)],
        rows,
        "the round delivers exactly the rows above the creator's cursor: 1..=5 are consumed and \
         not replayed, 6..=9 are live and not lost"
    );
    let report = scan_piece_watermarks(&engine, holder, round1).await;
    assert_eq!(
        vec![
            PieceWatermark {
                scanned_region: holder.as_u64(),
                creator: creator.as_u64(),
                partition_expr: Some(holder_expr.clone()),
                seq_h: 9,
            },
            PieceWatermark {
                scanned_region: holder.as_u64(),
                creator: holder.as_u64(),
                partition_expr: Some(holder_expr.clone()),
                seq_h: 0,
            },
        ],
        report,
        "the report states the greatest row the piece the round requested delivered, in the \
         creator's clock and under that piece's expression, and the terminal of the holder's own \
         empty domain"
    );

    // Round 2 starts from what round 1 reported, so the creator's file owes nothing.
    let reported_creator = watermark_of(&report, creator);
    let reported_own = watermark_of(&report, holder);
    assert_eq!(
        9, reported_creator,
        "round 1 delivered the creator's greatest row, which is what round 2 starts from"
    );
    let round2 = piece_scan(
        creator,
        vec![creator_piece(reported_creator)],
        reported_own,
        reported_own,
    );
    let rows = scan_row_sequences(&engine, holder, round2.clone()).await;
    assert!(
        rows.is_empty(),
        "a round that starts where the reported watermark stopped has nothing to replay, got \
         {rows:?}"
    );
    let report = scan_piece_watermarks(&engine, holder, round2).await;
    assert_eq!(
        vec![PieceWatermark {
            scanned_region: holder.as_u64(),
            creator: holder.as_u64(),
            partition_expr: Some(holder_expr.clone()),
            seq_h: reported_own,
        }],
        report,
        "a round that delivers nothing still states the terminal bound of the holder's own domain"
    );

    // The holder keeps writing in its own clock: two rows numbered 1 and 2 by the holder itself.
    test_util::put_rows(
        &engine,
        holder,
        Rows {
            schema: holder_schema,
            rows: test_util::build_rows_for_key("1", 9, 11, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, holder, None).await;
    let own_upper = committed_sequence(&engine, holder);
    assert_eq!(
        2, own_upper,
        "the two rows the holder wrote are numbered 1 and 2 in its own clock"
    );

    // The next round states both cursors: the creator's reported watermark and the holder's own.
    let mut round3 = piece_scan(
        creator,
        vec![creator_piece(reported_creator)],
        reported_own,
        own_upper,
    );
    round3.creator_cursor_shards = Some(Arc::new(BTreeMap::from([
        (creator.as_u64(), vec![creator_piece(reported_creator)]),
        (holder.as_u64(), vec![creator_piece(reported_own)]),
    ])));
    let rows = scan_row_sequences(&engine, holder, round3.clone()).await;
    assert_eq!(
        vec![(9000, 1), (10000, 2)],
        rows,
        "the next round delivers only the rows the holder wrote after the split, in its own \
         numbering, and replays nothing of the creator's file"
    );
    let report = scan_piece_watermarks(&engine, holder, round3).await;
    assert_eq!(
        vec![PieceWatermark {
            scanned_region: holder.as_u64(),
            creator: holder.as_u64(),
            partition_expr: Some(holder_expr),
            seq_h: 2,
        }],
        report,
        "the holder's own piece advances to the greatest row it delivered"
    );
}

/// A round that states only the holder's own cursor says nothing about the numbers the holder's
/// file's creator allocated, so it cannot split that file into consumed and live rows: it fails
/// closed instead of delivering every row of it again.
#[tokio::test]
async fn test_split_round_refuses_a_missing_creator_cursor() {
    let mut env = TestEnv::with_prefix("test_split_round_missing_creator").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let creator = RegionId::new(1, 0);
    let holder = RegionId::new(1, 1);

    let schema = create_region_in_domain(&engine, creator, &piece("0", "5")).await;
    test_util::put_rows(
        &engine,
        creator,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("1", 0, 9, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, creator, None).await;
    let file = only_file(&engine, creator);

    create_region_in_domain(&engine, holder, &piece("0", "9")).await;
    adopt_file(&engine, holder, file);

    let err = scan_error(
        &engine,
        holder,
        piece_scan(
            holder,
            vec![CursorShard::new(Some(piece_identity("0", "9")), 0)],
            0,
            0,
        ),
    )
    .await;
    let Error::SequenceRangeUnsupported {
        region_id, reason, ..
    } = &err
    else {
        panic!("an adopted file without a cursor of its creator must fail the read, got {err}");
    };
    assert_eq!(holder, *region_id);
    assert!(
        reason.contains("has no cursor of its creator region"),
        "the read refuses the adopted file for its missing creator cursor, not for its proof: \
         {reason}"
    );
}

/// The sequence `region` itself has committed: the `H` a round bounds its own domain with.
fn committed_sequence(engine: &MitoEngine, region: RegionId) -> u64 {
    engine.get_region(region).unwrap().find_committed_sequence()
}

/// The greatest sequence `report` states for the numbers `creator` allocated.
fn watermark_of(report: &[PieceWatermark], creator: RegionId) -> u64 {
    report
        .iter()
        .find(|watermark| watermark.creator == creator.as_u64())
        .unwrap_or_else(|| panic!("the report states no watermark of {creator}"))
        .seq_h
}

/// Adopts `file` of another region into `region`'s version, the way a repartition move leaves it:
/// the bytes stay where their creator wrote them and the holder references them.
fn adopt_file(engine: &MitoEngine, region: RegionId, file: FileMeta) {
    let region_handle = engine.get_region(region).unwrap();
    let version = region_handle.version_control.current().version;
    let version = VersionBuilder::from_version(version)
        .add_files(Arc::new(NoopFilePurger), std::iter::once(file))
        .build();
    region_handle
        .version_control
        .overwrite_current(Arc::new(version));
}

/// Rewrites the metadata of every file of `region`, leaving the bytes the reader decodes those of
/// a real flushed SST.
fn rewrite_file_meta(engine: &MitoEngine, region: RegionId, rewrite: impl Fn(&mut FileMeta)) {
    let region_handle = engine.get_region(region).unwrap();
    let version = region_handle.version_control.current().version;
    let files = version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .map(|file| {
            let mut meta = file.meta_ref().clone();
            rewrite(&mut meta);
            meta
        })
        .collect::<Vec<_>>();
    assert!(
        !files.is_empty(),
        "the region must have flushed a file for its metadata to be rewritten"
    );
    let version = VersionBuilder::from_version(version)
        .clear_files()
        .add_files(Arc::new(NoopFilePurger), files.into_iter())
        .build();
    region_handle
        .version_control
        .overwrite_current(Arc::new(version));
}

/// Stamps a substitution bound on each file of `region` to exercise the reader against real SST
/// rows.
fn prove_substituted_cut(engine: &MitoEngine, region: RegionId, cut: u64, barrier: Option<u64>) {
    rewrite_file_meta(engine, region, |meta| {
        meta.row_sequence_provenance = Some(RowSequenceProvenance::SubstitutedUpTo { cut });
        if let Some(barrier) = barrier {
            meta.sequence = NonZeroU64::new(barrier);
        }
    });
}

/// Removes whatever proof of per-row numbering every file of `region` states, so a read meets a
/// file whose bytes cannot be bounded: the encoding a legacy import or a pre-option flush leaves.
pub(crate) fn withdraw_row_sequence_proof(engine: &MitoEngine, region: RegionId) {
    rewrite_file_meta(engine, region, |meta| {
        meta.row_sequence_provenance = None;
    });
}

/// A file that states a substitution bound is refused, and the refusal names the file, its cut and
/// the range it could not serve. An ordinary read of the same file keeps every row: only the exact
/// read lost the ability to decide which of its rows a cursor already consumed.
#[tokio::test]
async fn test_piece_scan_refuses_a_file_that_states_a_substituted_cut() {
    let mut env = TestEnv::with_prefix("test_piece_scan_refuses_substituted_rows").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema,
            // Five rows of the series `1`, numbered 1..=5, timestamped 1000..=5000.
            rows: test_util::build_rows_for_key("1", 1, 6, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, region, None).await;
    let file = only_file(&engine, region);
    prove_substituted_cut(&engine, region, 3, None);

    let err = scan_error(
        &engine,
        region,
        piece_scan(region, vec![piece_cursor("0", "9", 0)], 0, 20),
    )
    .await;
    let Error::SequenceRangeUnsupported {
        region_id, reason, ..
    } = &err
    else {
        panic!("an exact read of a substituted file must be refused, got {err}");
    };
    assert_eq!(region, *region_id);
    assert!(
        reason.contains(&file.file_id.to_string())
            && reason.contains("up to 3")
            && reason.contains("1000::Millisecond")
            && reason.contains("5000::Millisecond"),
        "the refusal names the file, its cut and the range it could not serve: {reason}"
    );

    // An ordinary read compares no row's number, so it delivers every row of the refused file.
    let mut seen = scan_row_sequences(&engine, region, legacy_scan(0, 20))
        .await
        .into_iter()
        .map(|(timestamp, _)| timestamp)
        .collect::<Vec<_>>();
    seen.sort_unstable();
    assert_eq!(
        vec![1_000, 2_000, 3_000, 4_000, 5_000],
        seen,
        "a normal read still sees every row of the refused file"
    );
}

/// A cut of zero states that the column carries no per-row numbering at all, so it is the widest
/// statement a file can make and the exact read is refused for it like for any other bound: the
/// rows it covers are exactly the ones no cursor can account for.
#[tokio::test]
async fn test_piece_scan_refuses_a_zero_cut() {
    let mut env = TestEnv::with_prefix("test_piece_scan_refuses_a_zero_cut").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("1", 0, 5, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, region, None).await;
    let file = only_file(&engine, region);
    prove_substituted_cut(&engine, region, 0, None);

    let err = scan_error(
        &engine,
        region,
        piece_scan(region, vec![piece_cursor("0", "9", 0)], 0, 20),
    )
    .await;
    let Error::SequenceRangeUnsupported { reason, .. } = &err else {
        panic!("a zero cut must fail closed like any other substitution bound, got {err}");
    };
    assert!(
        reason.contains(&file.file_id.to_string()) && reason.contains("up to 0"),
        "the refusal names the file and its cut: {reason}"
    );
}

/// The proof of a file of this region decides the read: a file that states no bound at all is
/// refused on the same gate as a substituted one, and a read that did not opt in keeps its rows.
#[tokio::test]
async fn test_piece_scan_refuses_an_unproved_file_and_a_legacy_read_keeps_it() {
    let mut env = TestEnv::with_prefix("test_piece_scan_unproved_file").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("1", 1, 6, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, region, None).await;
    withdraw_row_sequence_proof(&engine, region);

    let err = scan_error(
        &engine,
        region,
        piece_scan(region, vec![piece_cursor("0", "9", 0)], 0, 20),
    )
    .await;
    assert!(
        matches!(err, Error::SequenceRangeUnsupported { .. }),
        "a file with no proof fails closed: {err}"
    );

    let seen = scan_row_sequences(&engine, region, legacy_scan(0, 20)).await;
    assert_eq!(
        5,
        seen.len(),
        "an ordinary read keeps every row of a file it cannot bound"
    );
}

/// The one file the region holds after a flush.
fn only_file(engine: &MitoEngine, region: RegionId) -> FileMeta {
    let region = engine.get_region(region).unwrap();
    let files = region
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .map(|file| file.meta_ref().clone())
        .collect::<Vec<_>>();
    assert_eq!(1, files.len(), "the flush wrote exactly one file");
    files.into_iter().next().unwrap()
}
