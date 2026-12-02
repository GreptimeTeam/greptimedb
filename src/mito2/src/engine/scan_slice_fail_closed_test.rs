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

use api::v1::Rows;
use store_api::region_engine::RegionEngine;
use store_api::region_request::{AlterKind, RegionAlterRequest, RegionRequest, SetRegionOption};
use store_api::storage::{CursorShard, RegionId, ScanRequest};

use super::scan_slice_test::{
    create_region, legacy_scan, piece_cursor, piece_scan, scan_error, scan_row_sequences,
};
use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::error::Error;
use crate::manifest::action::RegionEdit;
use crate::request::{RegionEditRequest, WorkerRequest};
use crate::test_util;
use crate::test_util::{CreateRequestBuilder, TestEnv};

/// Creates an append-only source region that keeps the per-row sequences, writes `num_rows` rows
/// of one series and flushes them.
///
/// Returns the flushed file's metadata, which is what a repartition publishes in the target
/// region: the bytes keep the numbers their writer allocated, while the handle is re-marked at the
/// holder's barrier.
async fn build_source_file(
    engine: &MitoEngine,
    source: RegionId,
    num_rows: usize,
) -> crate::sst::file::FileMeta {
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(source, RegionRequest::Create(request))
        .await
        .unwrap();
    test_util::put_rows(
        engine,
        source,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("1", 0, num_rows, 0),
        },
    )
    .await;
    test_util::flush_region(engine, source, None).await;

    let meta = engine
        .get_region(source)
        .unwrap()
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .next()
        .expect("source file")
        .meta_ref()
        .clone();
    assert!(
        meta.preserve_row_sequence,
        "the source file must state the numbering its bytes carry"
    );
    meta
}

/// Creates an append-only source region that keeps **no** per-row sequence: its flush stamps one
/// uniform number on every row, so the file cannot state which number was assigned to which row.
///
/// Returns the flushed file's metadata, whose bytes a repartition may still adopt unchanged.
async fn build_unproved_source_file(
    engine: &MitoEngine,
    source: RegionId,
    num_rows: usize,
) -> crate::sst::file::FileMeta {
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(source, RegionRequest::Create(request))
        .await
        .unwrap();
    test_util::put_rows(
        engine,
        source,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("1", 0, num_rows, 0),
        },
    )
    .await;
    test_util::flush_region(engine, source, None).await;

    let meta = engine
        .get_region(source)
        .unwrap()
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .next()
        .expect("source file")
        .meta_ref()
        .clone();
    assert!(
        !meta.has_original_row_sequences(),
        "a flush that stamps one number on every row cannot prove an allocator's numbering"
    );
    meta
}

/// Returns the region's single flushed file.
fn only_file(engine: &MitoEngine, region: RegionId) -> crate::sst::file::FileMeta {
    engine
        .get_region(region)
        .unwrap()
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .next()
        .expect("a flushed file")
        .meta_ref()
        .clone()
}

/// Adopts `source_file` into `target` the way a repartition publishes it: the bytes stay
/// source-owned and the holder re-marks the handle at its own admission barrier.
///
/// The edit takes the copy-reference lane the production copy path uses: it keeps whatever proof
/// the source's flush stated, while an external edit would drop it.
async fn adopt_file(
    engine: &MitoEngine,
    target: RegionId,
    source_file: crate::sst::file::FileMeta,
) {
    let provenance = source_file.row_sequence_provenance;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let request = RegionEditRequest::new(
        target,
        RegionEdit {
            files_to_add: vec![source_file],
            ..Default::default()
        },
        false,
        tx,
    )
    .for_copy_region();
    engine
        .inner
        .workers
        .submit_to_worker(target, WorkerRequest::EditRegion(request))
        .await
        .unwrap();
    rx.await.unwrap().unwrap();

    assert_eq!(
        provenance,
        only_file(engine, target).row_sequence_provenance,
        "the holder keeps exactly the proof the source states, and states none of its own"
    );
}

/// Creates the target region of a repartition, with the same preserved-sequence option.
async fn create_target(engine: &MitoEngine, target: RegionId) {
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    engine
        .handle_request(target, RegionRequest::Create(request))
        .await
        .unwrap();
}

/// A row no candidate piece selects cannot be attributed to a piece, and the least advanced
/// cursor only answers for the pieces that carry it: with the candidates disagreeing, delivering
/// the row would duplicate the rows a more advanced piece has already consumed.
#[tokio::test]
async fn test_piece_scan_fails_when_no_piece_selects_a_row() {
    let mut env = TestEnv::with_prefix("test_piece_scan_fails_unattributed_row").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    // The rows of the pieces `[0, 5)` and `[5, 9)`, plus one series outside both of them.
    let schema = create_region(&engine, region, "primary_key").await;
    let mut rows = test_util::build_rows_for_key("1", 0, 5, 0);
    rows.extend(test_util::build_rows_for_key("6", 5, 6, 0));
    rows.extend(test_util::build_rows_for_key("z", 6, 7, 0));
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema: schema.clone(),
            rows,
        },
    )
    .await;
    test_util::flush_region(&engine, region, None).await;

    let err = scan_error(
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
    assert!(
        matches!(err, Error::SequenceRangeUnsupported { .. }),
        "an unattributed row of disagreeing pieces must fail the read: {err}"
    );
}

/// An adopted file's numbers belong to the region that allocated them, so a read that knows no
/// cursor of that region cannot split its rows into consumed and live ones and must fail rather
/// than deliver them whole.
#[tokio::test]
async fn test_piece_scan_fails_for_adopted_rows_without_a_creator_cursor() {
    let mut env = TestEnv::with_prefix("test_piece_scan_fails_adopted_without_cursor").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 2);
    let target = RegionId::new(1, 1);

    let source_file = build_source_file(&engine, source, 3).await;
    create_target(&engine, target).await;
    adopt_file(&engine, target, source_file).await;

    // The only cursor this read states belongs to the holder, which allocated none of the file's
    // numbers.
    let mut request = piece_scan(target, vec![CursorShard::whole_domain(0)], 0, 10);
    request.creator_cursor_shards = Some(Arc::new(BTreeMap::from([(
        target.as_u64(),
        vec![CursorShard::whole_domain(0)],
    )])));
    let err = scan_error(&engine, target, request).await;
    assert!(
        matches!(err, Error::SequenceRangeUnsupported { .. }),
        "an adopted file without a cursor of its creator must fail the read: {err}"
    );
    assert!(
        err.to_string()
            .contains("has no cursor of its creator region"),
        "the read must refuse the file for its missing creator cursor, not for its proof: {err}"
    );
}

/// An adopted file is compared against the numbers its creator allocated, never against the
/// admission barrier the holder virtualizes every row to: the barrier says when the file was
/// admitted, so it cannot tell a consumed row from a live one.
#[tokio::test]
async fn test_piece_scan_reads_the_creator_numbers_not_the_barrier() {
    let mut env = TestEnv::with_prefix("test_piece_scan_creator_numbers").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 2);
    let target = RegionId::new(1, 1);

    // The creator's file states the numbers 1..3.
    let source_file = build_source_file(&engine, source, 3).await;
    create_target(&engine, target).await;
    adopt_file(&engine, target, source_file).await;

    // A cursor of 0 owes every row, and the numbers that reach the caller are the creator's own.
    let rows = scan_row_sequences(
        &engine,
        target,
        piece_scan(source, vec![CursorShard::whole_domain(0)], 0, 10),
    )
    .await;
    assert_eq!(
        vec![(0, 1), (1000, 2), (2000, 3)],
        rows,
        "an adopted file's rows carry the creator's numbers, not one barrier value"
    );

    // A cursor of 2 owes the row the creator numbered 3 and nothing below it.
    let rows = scan_row_sequences(
        &engine,
        target,
        piece_scan(source, vec![CursorShard::whole_domain(2)], 0, 10),
    )
    .await;
    assert_eq!(
        vec![(2000, 3)],
        rows,
        "the rows the creator numbered at or below the cursor are already consumed"
    );

    // The legacy read keeps virtualizing those rows at the holder's barrier, which is why the
    // exact read cannot reuse its answer.
    let rows = scan_row_sequences(&engine, target, legacy_scan(0, 10)).await;
    assert_eq!(
        3,
        rows.len(),
        "the legacy read keeps the barrier substitution"
    );
}

/// A piece expression this build cannot read back cannot decide a row's piece, and guessing would
/// drop rows, so the read fails instead of falling back to a bound of another domain.
///
/// The two pieces carry the same cursor so the memtable side has nothing to reject and the file
/// side is the one that has to refuse the identity.
#[tokio::test]
async fn test_piece_scan_fails_on_an_unreadable_piece_expression() {
    let mut env = TestEnv::with_prefix("test_piece_scan_unreadable_expression").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("1", 0, 3, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, region, None).await;

    let request = ScanRequest {
        exact_sequence_range: true,
        read_row_sequence: true,
        memtable_min_sequence: Some(0),
        memtable_max_sequence: Some(10),
        creator_cursor_shards: Some(Arc::new(BTreeMap::from([(
            region.as_u64(),
            vec![
                CursorShard::new(Some("not-a-partition-expression".to_string()), 5),
                CursorShard::new(Some("neither-is-this".to_string()), 5),
            ],
        )]))),
        ..Default::default()
    };
    let err = scan_error(&engine, region, request).await;
    assert!(
        matches!(err, Error::InvalidPartitionExpr { .. }),
        "a piece expression that cannot be read back must fail the read: {err}"
    );
}

/// The read's own snapshot `H` is a statement about the numbers **this** region allocated, so it
/// caps only its own rows: an adopted file's numbers belong to its creator's domain, and a bound
/// the creator's shard states above the holder's `H` still holds. Capping such a file with the
/// holder's `H` would silently drop rows the creator numbered above it.
#[tokio::test]
async fn test_piece_scan_does_not_cap_adopted_rows_by_the_holder_snapshot() {
    let mut env = TestEnv::with_prefix("test_piece_scan_adopted_holder_snapshot").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 2);
    let target = RegionId::new(1, 1);

    // The creator's file states the numbers 1..5.
    let source_file = build_source_file(&engine, source, 5).await;
    create_target(&engine, target).await;
    adopt_file(&engine, target, source_file).await;

    // The read's own snapshot is 4, while the creator's shard owes up to 6.
    let rows = scan_row_sequences(
        &engine,
        target,
        piece_scan(
            source,
            vec![CursorShard::whole_domain(1).with_until(6)],
            0,
            4,
        ),
    )
    .await;
    assert_eq!(
        vec![(1000, 2), (2000, 3), (3000, 4), (4000, 5)],
        rows,
        "the holder's snapshot caps none of the creator's rows"
    );
}

/// An adopted file whose bytes stamp one uniform number on every row has no per-row number a
/// creator cursor can bound: comparing the constant with the creator's `(0, 2]` would drop every
/// row of it and report the delta as complete, while the caller may still owe them. The read
/// refuses the file instead of ending empty.
#[tokio::test]
async fn test_piece_scan_refuses_an_adopted_file_without_original_numbers() {
    let mut env = TestEnv::with_prefix("test_piece_scan_adopted_without_original_numbers").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 2);
    let target = RegionId::new(1, 1);

    let source_file = build_unproved_source_file(&engine, source, 3).await;
    create_target(&engine, target).await;
    adopt_file(&engine, target, source_file).await;

    // The creator consumed nothing at or below 0, and its delta owes nothing above 2.
    let err = scan_error(
        &engine,
        target,
        piece_scan(
            source,
            vec![CursorShard::whole_domain(0).with_until(2)],
            0,
            2,
        ),
    )
    .await;
    assert!(
        matches!(err, Error::SequenceRangeUnsupported { .. }),
        "an adopted file without proof of the allocator's numbers must fail the read: {err}"
    );
    assert!(
        err.to_string()
            .contains("cannot prove that its bytes carry the numbers"),
        "the read must refuse the file for its missing proof: {err}"
    );

    // The unopted read is unaffected: it virtualizes every row at the holder's barrier.
    let rows = scan_row_sequences(&engine, target, ScanRequest::default()).await;
    assert_eq!(
        3,
        rows.len(),
        "the unopted read keeps reading the file, at the barrier"
    );
}

/// A local file this region flushed while it kept no per-row sequence cannot be split by a
/// creator cursor either. Enabling the option afterwards documents what later files carry, but
/// cannot make the old file's bytes state the number each row was allocated, so the read must
/// refuse it rather than prune it at its barrier and report the delta as complete.
#[tokio::test]
async fn test_piece_scan_refuses_a_local_file_without_original_numbers() {
    let mut env = TestEnv::with_prefix("test_piece_scan_local_without_original_numbers").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(region, RegionRequest::Create(request))
        .await
        .unwrap();
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("1", 0, 3, 0),
        },
    )
    .await;
    test_util::flush_region(&engine, region, None).await;

    engine
        .handle_request(
            region,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SetRegionOptions {
                    options: vec![SetRegionOption::PreserveRowSequence(true)],
                },
            }),
        )
        .await
        .unwrap();

    let version = engine.get_region(region).unwrap().version();
    assert!(
        version.options.preserve_row_sequence,
        "the region keeps row sequences from now on"
    );
    let file = only_file(&engine, region);
    assert!(
        !file.has_original_row_sequences(),
        "the file written before the option was enabled carries no allocator numbering"
    );

    // The cursor reads as "everything the file holds is consumed", which is exactly the
    // conclusion an unproved file cannot support.
    let err = scan_error(
        &engine,
        region,
        piece_scan(region, vec![CursorShard::whole_domain(3)], 3, 20),
    )
    .await;
    assert!(
        matches!(err, Error::SequenceRangeUnsupported { .. }),
        "a local file without proof of the allocator's numbers must fail the read: {err}"
    );
    assert!(
        err.to_string()
            .contains("cannot prove that its bytes carry the numbers"),
        "the read must refuse the file for its missing proof: {err}"
    );

    // The unopted read still returns the rows.
    let rows = scan_row_sequences(&engine, region, ScanRequest::default()).await;
    assert_eq!(3, rows.len(), "the unopted read keeps reading the file");
}

/// Adding up the candidate ranges and filtering the rows afterwards would deliver a row none of
/// the pieces selects: the union of `(5, +inf)` and `(0, +inf)` covers the number 7, but the row
/// carrying it belongs to neither piece's value domain. A file must still refuse to report such a
/// row as owed, so the per-row rule keeps failing closed instead of delivering it.
#[tokio::test]
async fn test_piece_scan_refuses_an_unattributed_row_inside_the_union_of_the_ranges() {
    let mut env = TestEnv::with_prefix("test_piece_scan_unattributed_in_union").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    // The rows of the pieces `[0, 5)` and `[5, 9)`, plus one series outside both of them, flushed
    // so that a file is the only source of the read.
    let schema = create_region(&engine, region, "primary_key").await;
    let mut rows = test_util::build_rows_for_key("1", 0, 5, 0);
    rows.extend(test_util::build_rows_for_key("6", 5, 6, 0));
    rows.extend(test_util::build_rows_for_key("z", 6, 7, 0));
    test_util::put_rows(&engine, region, Rows { schema, rows }).await;
    test_util::flush_region(&engine, region, None).await;

    let err = scan_error(
        &engine,
        region,
        piece_scan(
            region,
            vec![piece_cursor("0", "5", 5), piece_cursor("5", "9", 0)],
            0,
            20,
        ),
    )
    .await;
    assert!(
        matches!(err, Error::SequenceRangeUnsupported { .. }),
        "the row of a series no candidate piece selects must fail the read: {err}"
    );
    assert!(
        err.to_string().contains("a file of region"),
        "the file's per-row rule is the one that must refuse the row: {err}"
    );
}
