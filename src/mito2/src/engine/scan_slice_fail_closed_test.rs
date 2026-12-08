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

use api::v1::{ColumnSchema, Rows};
use common_recordbatch::adapter::PieceWatermark;
use datafusion_expr::{col, lit};
use store_api::region_engine::RegionEngine;
use store_api::region_request::{AlterKind, RegionAlterRequest, RegionRequest, SetRegionOption};
use store_api::storage::{CreatorCursorShards, CursorShard, RegionId, ScanRequest};

use super::scan_slice_test::{
    collect_row_sequences, create_region, legacy_scan, scan_error, scan_open_error,
    scan_piece_watermarks, scan_row_sequences, shard, shard_cursor, shard_identity, shard_scan,
    whole_domain_shard, with_own_shard, withdraw_row_sequence_proof,
};
use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::error::Error;
use crate::manifest::action::RegionEdit;
use crate::request::{RegionEditKind, RegionEditRequest, WorkerRequest};
use crate::sst::file::RowSequenceProvenance;
use crate::test_util;
use crate::test_util::{CreateRequestBuilder, TestEnv};

/// Creates an append-only source region that keeps the per-row sequences, writes `num_rows` rows
/// of one series and flushes them.
///
/// Returns the flushed file's metadata, which is what a repartition publishes in the target
/// region: the bytes keep the numbers their writer allocated, while the handle is re-marked at the
/// holder's barrier.
pub(crate) async fn build_source_file(
    engine: &MitoEngine,
    source: RegionId,
    num_rows: usize,
) -> crate::sst::file::FileMeta {
    build_source_file_at(engine, source, "1", 0, num_rows).await
}

/// [`build_source_file`] for a source that writes one row group per `row_group_rows` rows, so a
/// test can read a file whose footer holds several row groups.
pub(crate) async fn build_source_file_in_row_groups(
    engine: &MitoEngine,
    source: RegionId,
    num_rows: usize,
    row_group_rows: usize,
) -> crate::sst::file::FileMeta {
    build_source_file_with(engine, source, "1", 0, num_rows, Some(row_group_rows)).await
}

/// [`build_source_file`] with the series and the time window of the rows chosen by the caller: the
/// rows are timestamped at one-second steps from `start` up to `end`.
async fn build_source_file_at(
    engine: &MitoEngine,
    source: RegionId,
    key: &str,
    start: usize,
    end: usize,
) -> crate::sst::file::FileMeta {
    build_source_file_with(engine, source, key, start, end, None).await
}

async fn build_source_file_with(
    engine: &MitoEngine,
    source: RegionId,
    key: &str,
    start: usize,
    end: usize,
    max_row_group_row_count: Option<usize>,
) -> crate::sst::file::FileMeta {
    let mut builder = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true");
    if let Some(rows) = max_row_group_row_count {
        builder = builder.insert_option("max_row_group_row_count", &rows.to_string());
    }
    let request = builder.build();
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
            rows: test_util::build_rows_for_key(key, start, end, 0),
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
pub(crate) async fn adopt_file(
    engine: &MitoEngine,
    target: RegionId,
    source_file: crate::sst::file::FileMeta,
) {
    adopt_files(engine, target, vec![source_file]).await;
}

/// [`adopt_file`] for the files one repartition publishes together, which is how one partition of
/// the holder ends up reading files of more than one creator.
///
/// The edit takes the copy-reference lane the production copy path uses: it keeps whatever proof
/// the sources' flushes stated, while an external edit would drop it.
async fn adopt_files(
    engine: &MitoEngine,
    target: RegionId,
    source_files: Vec<crate::sst::file::FileMeta>,
) {
    let provenances = source_files
        .iter()
        .map(|file| {
            (
                crate::sst::file::RegionFileId::new(file.region_id, file.file_id),
                file.row_sequence_provenance,
            )
        })
        .collect::<Vec<_>>();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut request = RegionEditRequest::new(
        target,
        RegionEdit {
            files_to_add: source_files,
            ..Default::default()
        },
        false,
        tx,
    );
    request.kind = RegionEditKind::Import { external: false };
    engine
        .inner
        .workers
        .submit_to_worker(target, WorkerRequest::EditRegion(request))
        .await
        .unwrap();
    rx.await.unwrap().unwrap();

    let admitted = engine
        .get_region(target)
        .unwrap()
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files())
        .map(|file| (file.file_id(), file.meta_ref().row_sequence_provenance))
        .collect::<Vec<_>>();
    for provenance in provenances {
        assert!(
            admitted.contains(&provenance),
            "the holder keeps exactly the proof each source states, and states none of its own"
        );
    }
}

/// States the proof a substitution leaves on `file`: every number above `cut` is original, and the
/// rows at or below it may carry a substituted one.
///
/// Admission keeps a proof for an object the region already shows, so adopting the file's bytes
/// into another region leaves the statement in place.
fn with_substituted_cut(
    mut file: crate::sst::file::FileMeta,
    cut: u64,
) -> crate::sst::file::FileMeta {
    file.row_sequence_provenance = Some(RowSequenceProvenance::substituted_up_to(cut));
    file
}

/// Creates the target region of a repartition, with the same preserved-sequence option.
pub(crate) async fn create_target(engine: &MitoEngine, target: RegionId) {
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    engine
        .handle_request(target, RegionRequest::Create(request))
        .await
        .unwrap();
}

/// Creates the target region of a repartition, stating the value domain it owns.
async fn create_target_with_expr(engine: &MitoEngine, target: RegionId, partition_expr: String) {
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .partition_expr_json(Some(partition_expr))
        .build();
    engine
        .handle_request(target, RegionRequest::Create(request))
        .await
        .unwrap();
}

/// The range `region` reports it reads of `creator`'s data, as the refusal of `probe` states it.
///
/// A holder whose data does not fit the dispatched layout refuses the round and states the layout
/// it actually holds, which is what the caller dispatches next.
async fn reported_range(
    engine: &MitoEngine,
    region: RegionId,
    creator: RegionId,
    probe: ScanRequest,
) -> String {
    let err = scan_open_error(engine, region, probe).await;
    let Error::ShardLayoutMismatch { discovered, .. } = err else {
        panic!("a dispatch that does not describe the data held must refuse the round: {err}");
    };
    discovered
        .get(&creator.as_u64())
        .and_then(|shards| shards.first())
        .and_then(|shard| shard.partition_expr.clone())
        .expect("the reported layout names the creator and its expression")
}

/// Two cursors, 0 and 1, on the same stated domain: the row each shard owes still comes from its
/// own lower bound.
fn cursor_shards(creator: RegionId, lo: &str, hi: &str) -> Vec<CursorShard> {
    vec![
        shard_cursor(creator, lo, hi, 0),
        shard_cursor(creator, lo, hi, 1),
    ]
}

/// Creates the target region of a repartition in `partition_expr`, returning its schema.
async fn create_target_in_domain(
    engine: &MitoEngine,
    target: RegionId,
    partition_expr: String,
) -> Vec<ColumnSchema> {
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .partition_expr_json(Some(partition_expr))
        .build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(target, RegionRequest::Create(request))
        .await
        .unwrap();
    schema
}

/// Drops `file` from the effective manifest of `target`.
async fn remove_file(engine: &MitoEngine, target: RegionId, file: crate::sst::file::FileMeta) {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut request = RegionEditRequest::new(
        target,
        RegionEdit {
            files_to_remove: vec![file],
            ..Default::default()
        },
        false,
        tx,
    );
    request.kind = RegionEditKind::Import { external: false };
    engine
        .inner
        .workers
        .submit_to_worker(target, WorkerRequest::EditRegion(request))
        .await
        .unwrap();
    rx.await.unwrap().unwrap();
}

/// Creates an append-only source region that states the domain `[0, 6)` — wider than the window
/// a child of its split owns — and writes one row of the series `1`, `4` and `7`, numbered 1, 2
/// and 3 by the region that allocated them.
///
/// The file therefore holds rows of several regions' value domains, which is the shared SST these
/// tests need, and it states a domain of its own, which is what a dispatch has to describe.
async fn build_shared_source_file(
    engine: &MitoEngine,
    source: RegionId,
) -> crate::sst::file::FileMeta {
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .partition_expr_json(Some(shard_identity("0", "6")))
        .build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(source, RegionRequest::Create(request))
        .await
        .unwrap();
    let mut rows = test_util::build_rows_for_key("1", 0, 1, 0);
    rows.extend(test_util::build_rows_for_key("4", 1, 2, 0));
    rows.extend(test_util::build_rows_for_key("7", 2, 3, 0));
    test_util::put_rows(engine, source, Rows { schema, rows }).await;
    test_util::flush_region(engine, source, None).await;

    only_file(engine, source)
}

/// An unpartitioned region reads its whole value domain, so shards that only slice a window of
/// it leave the rest of the rows unaccounted for: the round is refused before a row is read, and
/// the refusal states the domain the region actually reads.
#[tokio::test]
async fn test_shard_scan_fails_when_no_shard_selects_a_row() {
    let mut env = TestEnv::with_prefix("test_shard_scan_fails_unattributed_row").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    // The rows of the shards `[0, 5)` and `[5, 9)`, plus one series outside both of them.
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

    let err = scan_open_error(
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
    let Error::ShardLayoutMismatch { discovered, .. } = err else {
        panic!("shards that leave the region's whole domain uncovered must fail the read: {err}");
    };
    assert_eq!(
        BTreeMap::from([(
            region.as_u64(),
            vec![CursorShard::whole_domain(region.as_u64(), 0)]
        )]),
        *discovered,
        "the refusal states the whole domain an unpartitioned region reads"
    );
}

/// An adopted file's rows belong to the region that allocated them, so a dispatch that names no
/// shard of that creator describes none of the rows the holder inherited: the round is refused
/// before a row is read, rather than reading them whole.
#[tokio::test]
async fn test_shard_scan_fails_for_adopted_rows_without_a_creator_cursor() {
    let mut env = TestEnv::with_prefix("test_shard_scan_fails_adopted_without_cursor").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 2);
    let target = RegionId::new(1, 1);

    let source_file = build_source_file(&engine, source, 3).await;
    create_target(&engine, target).await;
    adopt_file(&engine, target, source_file).await;

    // The only cursor this read states belongs to the holder, which allocated none of the file's
    // numbers.
    let mut request = shard_scan(
        target,
        vec![CursorShard::whole_domain(target.as_u64(), 0)],
        0,
        10,
    );
    request.creator_cursor_shards = Some(Arc::new(BTreeMap::from([(
        target.as_u64(),
        vec![CursorShard::whole_domain(target.as_u64(), 0)],
    )])));
    let err = scan_open_error(&engine, target, request).await;
    assert!(
        err.to_string()
            .contains(&format!("region {}", source.as_u64())),
        "the refusal names the creator the dispatch omits: {err}"
    );
    let Error::ShardLayoutMismatch { discovered, .. } = err else {
        panic!("a dispatch that names no shard of the inherited creator must fail: {err}");
    };
    assert_eq!(
        BTreeMap::from([
            (
                target.as_u64(),
                vec![CursorShard::whole_domain(target.as_u64(), 0)]
            ),
            (
                source.as_u64(),
                vec![CursorShard::whole_domain(source.as_u64(), 0)]
            ),
        ]),
        *discovered,
        "the refusal states the creator whose data the holder inherited, and the holder itself"
    );
}

/// An adopted file is compared against the numbers its creator allocated, never against the
/// admission barrier the holder virtualizes every row to: the barrier says when the file was
/// admitted, so it cannot tell a consumed row from a live one.
#[tokio::test]
async fn test_shard_scan_reads_the_creator_numbers_not_the_barrier() {
    let mut env = TestEnv::with_prefix("test_shard_scan_creator_numbers").await;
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
        with_own_shard(
            shard_scan(
                source,
                vec![CursorShard::whole_domain(source.as_u64(), 0)],
                0,
                10,
            ),
            target,
            vec![CursorShard::whole_domain(target.as_u64(), 0)],
        ),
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
        with_own_shard(
            shard_scan(
                source,
                vec![CursorShard::whole_domain(source.as_u64(), 2)],
                0,
                10,
            ),
            target,
            vec![CursorShard::whole_domain(target.as_u64(), 0)],
        ),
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

/// A shard expression this build cannot read back cannot decide a row's shard, and guessing would
/// drop rows, so the read fails instead of falling back to a bound of another domain.
#[tokio::test]
async fn test_shard_scan_fails_on_an_unreadable_shard_expression() {
    let mut env = TestEnv::with_prefix("test_shard_scan_unreadable_expression").await;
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
                CursorShard::new(
                    region.as_u64(),
                    Some("not-a-partition-expression".to_string()),
                    5,
                ),
                CursorShard::new(region.as_u64(), Some("neither-is-this".to_string()), 5),
            ],
        )]))),
        ..Default::default()
    };
    let err = scan_error(&engine, region, request).await;
    assert!(
        matches!(err, Error::InvalidPartitionExpr { .. }),
        "a shard expression that cannot be read back must fail the read: {err}"
    );
}

/// The read's own snapshot `H` is a statement about the numbers **this** region allocated, so it
/// caps only its own rows: an adopted file's numbers belong to its creator's domain, and a bound
/// the creator's shard states above the holder's `H` still holds. Capping such a file with the
/// holder's `H` would silently drop rows the creator numbered above it.
#[tokio::test]
async fn test_shard_scan_does_not_cap_adopted_rows_by_the_holder_snapshot() {
    let mut env = TestEnv::with_prefix("test_shard_scan_adopted_holder_snapshot").await;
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
        with_own_shard(
            shard_scan(
                source,
                vec![CursorShard::whole_domain(source.as_u64(), 1).with_until(6)],
                0,
                4,
            ),
            target,
            vec![CursorShard::whole_domain(target.as_u64(), 0)],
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
async fn test_shard_scan_refuses_an_adopted_file_without_original_numbers() {
    let mut env = TestEnv::with_prefix("test_shard_scan_adopted_without_original_numbers").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 2);
    let target = RegionId::new(1, 1);

    let source_file = build_unproved_source_file(&engine, source, 3).await;
    create_target(&engine, target).await;
    adopt_file(&engine, target, source_file).await;
    // Withdraw the cut a uniform-sequence flush of this build states, so the file carries no
    // proof at all: the bytes a legacy import leaves behind.
    withdraw_row_sequence_proof(&engine, target);

    // A dispatch that names no shard at all is refused for the layout it does not state,
    // before file selection: the refusal reports every domain this holder reads, which is
    // what repairs the next dispatch, while a file-proof error names no shard to repair.
    let empty_dispatch = ScanRequest {
        creator_cursor_shards: Some(Arc::new(BTreeMap::new())),
        ..shard_scan(
            source,
            vec![CursorShard::whole_domain(source.as_u64(), 0).with_until(2)],
            0,
            2,
        )
    };
    let err = scan_open_error(&engine, target, empty_dispatch).await;
    let Error::ShardLayoutMismatch { discovered, .. } = err else {
        panic!(
            "an empty dispatch must be refused for the layout it does not describe, not for a \
             file that cannot prove its numbers: {err}"
        );
    };
    assert_eq!(
        BTreeMap::from([
            (
                target.as_u64(),
                vec![CursorShard::whole_domain(target.as_u64(), 0)]
            ),
            (
                source.as_u64(),
                vec![CursorShard::whole_domain(source.as_u64(), 0)]
            ),
        ]),
        *discovered,
        "the refusal states the holder's own whole domain and the adopted creator's"
    );

    // The creator consumed nothing at or below 0, and its delta owes nothing above 2.
    let err = scan_error(
        &engine,
        target,
        with_own_shard(
            shard_scan(
                source,
                vec![CursorShard::whole_domain(source.as_u64(), 0).with_until(2)],
                0,
                2,
            ),
            target,
            vec![CursorShard::whole_domain(target.as_u64(), 0)],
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
async fn test_shard_scan_refuses_a_local_file_without_original_numbers() {
    let mut env = TestEnv::with_prefix("test_shard_scan_local_without_original_numbers").await;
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
    // Withdraw the cut a uniform-sequence flush of this build states, so the file carries no
    // proof at all: the bytes a pre-option flush leaves behind.
    withdraw_row_sequence_proof(&engine, region);

    // The cursor reads as "everything the file holds is consumed", which is exactly the
    // conclusion an unproved file cannot support.
    let err = scan_error(
        &engine,
        region,
        shard_scan(
            region,
            vec![CursorShard::whole_domain(region.as_u64(), 3)],
            3,
            20,
        ),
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
/// the shards selects: the union of `(5, +inf)` and `(0, +inf)` covers the number 7, but the row
/// carrying it belongs to neither shard's value domain. The request is refused before a row is
/// read, because its shards do not describe the whole domain the region reads.
#[tokio::test]
async fn test_shard_scan_refuses_an_unattributed_row_inside_the_union_of_the_ranges() {
    let mut env = TestEnv::with_prefix("test_shard_scan_unattributed_in_union").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    // The rows of the shards `[0, 5)` and `[5, 9)`, plus one series outside both of them, flushed
    // so that a file is the only source of the read.
    let schema = create_region(&engine, region, "primary_key").await;
    let mut rows = test_util::build_rows_for_key("1", 0, 5, 0);
    rows.extend(test_util::build_rows_for_key("6", 5, 6, 0));
    rows.extend(test_util::build_rows_for_key("z", 6, 7, 0));
    test_util::put_rows(&engine, region, Rows { schema, rows }).await;
    test_util::flush_region(&engine, region, None).await;

    let err = scan_open_error(
        &engine,
        region,
        shard_scan(
            region,
            vec![
                shard_cursor(region, "0", "5", 5),
                shard_cursor(region, "5", "9", 0),
            ],
            0,
            20,
        ),
    )
    .await;
    assert!(
        matches!(err, Error::ShardLayoutMismatch { .. }),
        "shards that leave the region's whole domain uncovered must fail the read: {err}"
    );
    assert!(
        err.to_string().contains("the same value domains"),
        "the refusal names the disagreement between the stated and the held domains: {err}"
    );
}

/// A shared file holds the rows of several regions' value domains, and the region filter is what
/// excludes the rows of the others. Those rows have no shard in this region's shard map, so
/// attributing them would refuse a read whose own rows are all attributable.
#[tokio::test]
async fn test_shard_scan_exempts_the_rows_the_region_filter_excludes() {
    let mut env = TestEnv::with_prefix("test_shard_scan_region_filter_excluded_rows").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 3);
    let target = RegionId::new(1, 1);
    // The same file adopted a second time: the region window decides which of its rows a read
    // owns, so one region excludes the row of series 7 and the other one owns it.
    let sibling = RegionId::new(1, 2);

    let source_file = build_shared_source_file(&engine, source).await;
    create_target_with_expr(&engine, target, shard_identity("0", "5")).await;
    create_target_with_expr(&engine, sibling, shard_identity("0", "9")).await;
    adopt_file(&engine, target, source_file.clone()).await;
    adopt_file(&engine, sibling, source_file).await;

    // Two shards of the window each holder reads, cursors 0 and 1: the row of series 1 (number 1)
    // and the row of series 4 (number 2) are owed by both, while the row of series 7 falls outside
    // the window, so the region filter drops it before anything attributes it to a shard.
    //
    // The range this holder reads of the file's domain is the range the refusal reports — the
    // file's domain narrowed by the window — so the read is stated with exactly that range.
    let target_range = reported_range(
        &engine,
        target,
        source,
        shard_scan(source, cursor_shards(source, "0", "5"), 0, 10),
    )
    .await;
    let shards = |domain: String| {
        vec![
            CursorShard::new(source.as_u64(), Some(domain.clone()), 0),
            CursorShard::new(source.as_u64(), Some(domain), 1),
        ]
    };
    let rows = scan_row_sequences(
        &engine,
        target,
        with_own_shard(
            shard_scan(source, shards(target_range.clone()), 0, 10),
            target,
            vec![shard_cursor(target, "0", "5", 0)],
        ),
    )
    .await;
    assert_eq!(
        vec![(0, 1), (1000, 2)],
        rows,
        "the rows of the region's own domain are delivered, and the sibling's row is excluded \
         before anything attributes it to a shard"
    );

    // The same file read through a region window that owns the row of series 7 as well: no shard
    // selects it and the candidates disagree, so the read refuses instead of guessing a bound.
    let sibling_range = reported_range(
        &engine,
        sibling,
        source,
        shard_scan(source, cursor_shards(source, "0", "6"), 0, 10),
    )
    .await;
    let err = scan_error(
        &engine,
        sibling,
        with_own_shard(
            shard_scan(source, shards(sibling_range), 0, 10),
            sibling,
            vec![shard_cursor(sibling, "0", "9", 0)],
        ),
    )
    .await;
    assert!(
        matches!(err, Error::SequenceRangeUnsupported { .. }),
        "a row inside the region window that no shard selects must fail the read: {err}"
    );
}

/// A shard identity that names no expression selects the creator's whole domain, which is wider
/// than the window this holder reads of it: the layout refuses it instead of widening the read to
/// the rows of another region, and the window itself reads only its own rows.
#[tokio::test]
async fn test_shard_scan_keeps_the_region_filter_for_an_identity_without_an_expression() {
    let mut env = TestEnv::with_prefix("test_shard_scan_identity_without_expression").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 2);
    let target = RegionId::new(1, 1);

    let source_file = build_shared_source_file(&engine, source).await;
    create_target_with_expr(&engine, target, shard_identity("0", "5")).await;
    adopt_file(&engine, target, source_file).await;

    // A cursor of 0 over the range the holder reads owes every row of it, and only those. The
    // range is the one the refusal reports — the file's domain narrowed by the window — because
    // no API narrows that conjunction to the window alone.
    let expected = vec![(0, 1), (1000, 2)];
    let held_range = reported_range(
        &engine,
        target,
        source,
        shard_scan(source, vec![shard_cursor(source, "0", "5", 0)], 0, 10),
    )
    .await;
    let rows = scan_row_sequences(
        &engine,
        target,
        with_own_shard(
            shard_scan(
                source,
                vec![CursorShard::new(source.as_u64(), Some(held_range), 0)],
                0,
                10,
            ),
            target,
            vec![shard_cursor(target, "0", "5", 0)],
        ),
    )
    .await;
    assert_eq!(expected, rows, "the range keeps the region filter");

    // The same cursor stating no expression at all, which selects the creator's whole domain and
    // so claims rows this holder never delivers.
    for identity in [
        CursorShard::whole_domain(source.as_u64(), 0),
        CursorShard::new(source.as_u64(), Some(String::new()), 0),
    ] {
        let err = scan_error(
            &engine,
            target,
            with_own_shard(
                shard_scan(source, vec![identity], 0, 10),
                target,
                vec![shard_cursor(target, "0", "5", 0)],
            ),
        )
        .await;
        assert!(
            matches!(err, Error::ShardLayoutMismatch { .. }),
            "a shard that claims the whole domain must not widen the read to the sibling's rows: \
             {err}"
        );
    }
}

/// A request that states a cursor-shard map holding no shard states no shard of the region it
/// reads, so it cannot tell which rows it already consumed: the layout refuses it instead of
/// reading them unfiltered.
#[tokio::test]
async fn test_shard_scan_refuses_a_shard_map_without_a_shard() {
    let mut env = TestEnv::with_prefix("test_shard_scan_shard_map_without_shard").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    // Two rows that never reach a file: only the cursor decides which of them the read owes.
    let schema = create_region(&engine, region, "primary_key").await;
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("1", 0, 2, 0),
        },
    )
    .await;

    // One entry whose vector holds no shard.
    let mut request = shard_scan(region, Vec::new(), 1, 20);
    request.creator_cursor_shards = Some(Arc::new(BTreeMap::from([(region.as_u64(), Vec::new())])));
    let err = scan_error(&engine, region, request.clone()).await;
    let Error::ShardLayoutMismatch { discovered, .. } = err else {
        panic!("an empty creator group states no shard, so the read must refuse: {err}");
    };
    assert_eq!(
        BTreeMap::from([(
            region.as_u64(),
            vec![CursorShard::whole_domain(region.as_u64(), 0)]
        )]),
        *discovered,
        "the refusal states the whole domain an unpartitioned region reads"
    );

    // A map with no entry at all.
    request.creator_cursor_shards = Some(Arc::new(BTreeMap::new()));
    let err = scan_error(&engine, region, request).await;
    assert!(
        matches!(err, Error::ShardLayoutMismatch { .. }),
        "a map with no entry states no shard either, so the read must refuse: {err}"
    );
}

/// Creates a region that states the value domain `partition_expr` it holds, writes one row per
/// `(series, timestamp index)` and flushes them, returning the file a repartition publishes.
///
/// Each row is numbered by the region that wrote it: the row of the `idx`-th entry is numbered
/// `idx + 1`.
async fn build_domain_file(
    engine: &MitoEngine,
    region: RegionId,
    partition_expr: String,
    rows_of: &[(&str, usize)],
) -> crate::sst::file::FileMeta {
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .partition_expr_json(Some(partition_expr))
        .build();
    let schema = test_util::rows_schema(&request);
    engine
        .handle_request(region, RegionRequest::Create(request))
        .await
        .unwrap();
    let mut rows = Vec::new();
    for (idx, (key, ts)) in rows_of.iter().enumerate() {
        let start = *ts;
        rows.extend(test_util::build_rows_for_key(key, start, start + 1, idx));
    }
    test_util::put_rows(engine, region, Rows { schema, rows }).await;
    test_util::flush_region(engine, region, None).await;

    only_file(engine, region)
}

/// A split hands both children the source's file, so what each of them holds of the source's
/// domain is stated by the file rather than by the window the child now owns. A dispatch that
/// describes the children's windows instead is refused by both holders, each stating the layout
/// it holds, and the corrected dispatch reads the rows each window owns and no others.
#[tokio::test]
async fn test_split_makes_both_holders_state_the_layout_they_hold() {
    let mut env = TestEnv::with_prefix("test_split_holders_state_layout").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    // The source holds the domain `[0, 9)`: one file, three rows numbered 1..3.
    let source = RegionId::new(1, 1);
    let domain = shard_identity("0", "9");
    let file = build_domain_file(
        &engine,
        source,
        domain.clone(),
        &[("1", 0), ("4", 1), ("7", 2)],
    )
    .await;
    assert_eq!(
        Some(domain.clone()),
        file.partition_expr
            .as_ref()
            .map(|expr| expr.as_json_str().unwrap()),
        "the file states the domain it was written under"
    );

    // The split hands the same file to both children: the left one owns `[0, 5)` of it, the right
    // one `[5, 9)`.
    let left = RegionId::new(1, 2);
    let right = RegionId::new(1, 3);
    create_target_with_expr(&engine, left, shard_identity("0", "5")).await;
    create_target_with_expr(&engine, right, shard_identity("5", "9")).await;
    adopt_file(&engine, left, file.clone()).await;
    adopt_file(&engine, right, file).await;

    // The left holder is dispatched the window it owns, while the file it holds states the
    // source's domain.
    let err = scan_open_error(
        &engine,
        left,
        shard_scan(source, vec![shard_cursor(source, "0", "5", 0)], 0, 10),
    )
    .await;
    let Error::ShardLayoutMismatch { discovered, .. } = err else {
        panic!(
            "a holder whose data does not fit the dispatched layout must refuse the round: {err}"
        );
    };
    // The range the holder reads of the source's domain is the conjunction of the two
    // expressions, which is what `PartitionExpr` states: no API narrows it to the window alone.
    let left_range = shard("0", "9").and(shard("0", "5")).canonicalize();
    let left_range_identity = left_range.as_json_str().unwrap();
    assert_eq!(
        BTreeMap::from([
            (
                left.as_u64(),
                vec![CursorShard::new(
                    left.as_u64(),
                    Some(shard_identity("0", "5")),
                    0
                )]
            ),
            (
                source.as_u64(),
                vec![CursorShard::new(
                    source.as_u64(),
                    Some(left_range_identity.clone()),
                    0
                )]
            ),
        ]),
        *discovered,
        "the refusal states the range the holder reads and the domain it writes in"
    );
    // The reported range is what the caller re-dispatches, at the cursor it already committed.
    let left_reported = discovered[&source.as_u64()][0]
        .partition_expr
        .clone()
        .expect("the reported range names an expression");
    assert_eq!(left_range_identity, left_reported);

    // The right holder is not in the dispatch at all, yet it holds data of the source.
    let err = scan_open_error(
        &engine,
        right,
        shard_scan(
            right,
            vec![CursorShard::whole_domain(right.as_u64(), 0)],
            0,
            10,
        ),
    )
    .await;
    let Error::ShardLayoutMismatch { discovered, .. } = err else {
        panic!("a holder the dispatch does not name must refuse the round: {err}");
    };
    let right_range = shard("0", "9").and(shard("5", "9")).canonicalize();
    let right_range_identity = right_range.as_json_str().unwrap();
    assert_eq!(
        BTreeMap::from([
            (
                right.as_u64(),
                vec![CursorShard::new(
                    right.as_u64(),
                    Some(shard_identity("5", "9")),
                    0
                )]
            ),
            (
                source.as_u64(),
                vec![CursorShard::new(
                    source.as_u64(),
                    Some(right_range_identity.clone()),
                    0
                )]
            ),
        ]),
        *discovered,
        "a holder states the creator it holds under the range it reads, and the domain it writes \
         in, not the creator the dispatch names"
    );
    let right_reported = discovered[&source.as_u64()][0]
        .partition_expr
        .clone()
        .expect("the reported range names an expression");
    assert_eq!(right_range_identity, right_reported);

    // Re-dispatched with the reported range, at the cursor already committed, each holder reads
    // the rows its own window owns: the ranges keep them apart, so the same file read by both
    // delivers no row twice.
    let rows = scan_row_sequences(
        &engine,
        left,
        with_own_shard(
            shard_scan(
                source,
                vec![CursorShard::new(source.as_u64(), Some(left_reported), 0)],
                0,
                10,
            ),
            left,
            vec![shard_cursor(left, "0", "5", 0)],
        ),
    )
    .await;
    assert_eq!(
        vec![(0, 1), (1000, 2)],
        rows,
        "the left window owns the rows below it"
    );
    let rows = scan_row_sequences(
        &engine,
        right,
        with_own_shard(
            shard_scan(
                source,
                vec![CursorShard::new(source.as_u64(), Some(right_reported), 0)],
                0,
                10,
            ),
            right,
            vec![shard_cursor(right, "5", "9", 0)],
        ),
    )
    .await;
    assert_eq!(
        vec![(2000, 3)],
        rows,
        "the right window owns the row above it"
    );
}

/// A holder that only just inherited a creator's data answers the dispatch that describes the
/// shape the creator had before: nothing is read, and the refusal carries the layout the holder
/// actually holds. Re-read with the cursors committed for that layout, the holder delivers the
/// rows above them and no others.
#[tokio::test]
async fn test_new_holder_refuses_the_old_layout_and_reads_from_the_committed_cursor() {
    let mut env = TestEnv::with_prefix("test_new_holder_old_layout_committed_cursor").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 1);
    let domain = shard_identity("0", "9");
    let file = build_domain_file(
        &engine,
        source,
        domain.clone(),
        &[("1", 0), ("4", 1), ("7", 2)],
    )
    .await;

    // The holder is a region of its own that inherited the source's file, and no dispatch entry
    // names it.
    let holder = RegionId::new(1, 2);
    create_target(&engine, holder).await;
    adopt_file(&engine, holder, file).await;

    // The dispatch still describes the window the creator held before the repartition.
    let err = scan_open_error(
        &engine,
        holder,
        shard_scan(source, vec![shard_cursor(source, "0", "5", 0)], 0, 10),
    )
    .await;
    let Error::ShardLayoutMismatch { discovered, .. } = err else {
        panic!("a holder whose data does not fit the dispatched layout must refuse: {err}");
    };
    assert_eq!(
        BTreeMap::from([
            (
                holder.as_u64(),
                vec![CursorShard::whole_domain(holder.as_u64(), 0)]
            ),
            (
                source.as_u64(),
                vec![CursorShard::new(source.as_u64(), Some(domain), 0)]
            ),
        ]),
        *discovered,
        "the refusal states the layout the holder holds, not the one it was dispatched"
    );

    // The caller re-reads the layout it was given, from the cursor it has committed for it: the
    // two rows below that cursor stay consumed and the third is delivered.
    let rows = scan_row_sequences(
        &engine,
        holder,
        with_own_shard(
            shard_scan(source, vec![shard_cursor(source, "0", "9", 2)], 0, 10),
            holder,
            vec![CursorShard::whole_domain(holder.as_u64(), 0)],
        ),
    )
    .await;
    assert_eq!(
        vec![(2000, 3)],
        rows,
        "a cursor committed for the holder's layout bounds the rows it reads"
    );
}

/// A region that has been routed to another value domain states that domain, not the one a
/// dispatch still describes: its own rows are written and routed under the new domain whether they
/// are still in a memtable or already flushed, so a layout can only be read from the region's own
/// metadata. Nothing is read, and the refusal states the domain the region writes in.
#[tokio::test]
async fn test_shard_scan_refuses_a_dispatch_of_the_previous_routing() {
    let mut env = TestEnv::with_prefix("test_shard_scan_previous_routing").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    // The region routes `[0, 5)` now, and every row it holds is still in the memtable: no flushed
    // file states a domain at all.
    let schema = create_target_in_domain(&engine, region, shard_identity("0", "5")).await;
    test_util::put_rows(
        &engine,
        region,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("1", 0, 3, 0),
        },
    )
    .await;

    let err = scan_open_error(
        &engine,
        region,
        shard_scan(region, vec![shard_cursor(region, "0", "9", 0)], 0, 10),
    )
    .await;
    let Error::ShardLayoutMismatch { discovered, .. } = err else {
        panic!("a dispatch of the previous routing must be refused: {err}");
    };
    assert_eq!(
        BTreeMap::from([(
            region.as_u64(),
            vec![CursorShard::new(
                region.as_u64(),
                Some(shard_identity("0", "5")),
                0
            )]
        )]),
        *discovered,
        "the layout states the domain the region writes in, never the one the dispatch names"
    );
}

/// A holder that inherited another creator's data and keeps writing its own rows holds both
/// domains: a dispatch that states no shard of it reads nothing, and one that carries the cursors
/// the caller committed reads only the rows each shard still owes.
#[tokio::test]
async fn test_new_holder_states_both_its_own_and_the_inherited_domain() {
    let mut env = TestEnv::with_prefix("test_new_holder_states_both_domains").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    // The creator of the adopted file, and the holder that inherited it.
    let source = RegionId::new(1, 2);
    let holder = RegionId::new(1, 1);
    let domain = shard_identity("0", "9");

    let file = build_domain_file(&engine, source, domain.clone(), &[("1", 0), ("4", 1)]).await;
    let schema = create_target_in_domain(&engine, holder, domain.clone()).await;
    adopt_file(&engine, holder, file).await;
    // The holder keeps writing rows of its own, so its own domain is part of the layout too.
    test_util::put_rows(
        &engine,
        holder,
        Rows {
            schema,
            rows: test_util::build_rows_for_key("7", 100, 102, 0),
        },
    )
    .await;

    // A holder that takes part but is not listed in the dispatch arrives as an empty map: it
    // states no shard of the domain it writes in, and none of the domain it inherited.
    let mut request = shard_scan(holder, Vec::new(), 0, 1000);
    request.creator_cursor_shards = Some(Arc::new(BTreeMap::new()));
    let err = scan_open_error(&engine, holder, request).await;
    let Error::ShardLayoutMismatch { discovered, .. } = err else {
        panic!("a dispatch that lists no holder must be refused, not read: {err}");
    };
    assert_eq!(
        BTreeMap::from([
            (
                source.as_u64(),
                vec![CursorShard::new(source.as_u64(), Some(domain.clone()), 0)]
            ),
            (
                holder.as_u64(),
                vec![CursorShard::new(holder.as_u64(), Some(domain), 0)]
            ),
        ]),
        *discovered,
        "the refusal states the inherited domain and the holder's own one"
    );

    // The caller re-reads with what it committed for each shard: the inherited row at or below
    // the creator's cursor stays consumed, and the holder's own rows start from its own cursor.
    let mut request = shard_scan(holder, Vec::new(), 0, 1000);
    request.creator_cursor_shards = Some(Arc::new(BTreeMap::from([
        (source.as_u64(), vec![shard_cursor(source, "0", "9", 1)]),
        (holder.as_u64(), vec![shard_cursor(holder, "0", "9", 0)]),
    ])));
    let rows = scan_row_sequences(&engine, holder, request).await;
    assert_eq!(
        vec![(1000, 2), (100000, 2), (101000, 3)],
        rows,
        "the inherited row below the creator's cursor stays consumed, and the holder's own rows \
         are read from their own start"
    );
}

/// A creator whose file this region no longer holds is no part of the data read here. A dispatch
/// that still names it — even with a shard read out long ago — is refused, never skipped over.
#[tokio::test]
async fn test_shard_scan_refuses_a_read_out_creator_whose_file_is_gone() {
    let mut env = TestEnv::with_prefix("test_shard_scan_read_out_creator_gone").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 2);
    let holder = RegionId::new(1, 1);

    let file = build_domain_file(&engine, source, shard_identity("0", "9"), &[("1", 0)]).await;
    create_target(&engine, holder).await;
    adopt_file(&engine, holder, file.clone()).await;
    remove_file(&engine, holder, file).await;

    // The shard of the creator is read out, which states nothing about where its data lives.
    let err = scan_open_error(
        &engine,
        holder,
        shard_scan(
            source,
            vec![CursorShard::whole_domain(source.as_u64(), 3).with_until(3)],
            0,
            10,
        ),
    )
    .await;
    let Error::ShardLayoutMismatch { discovered, .. } = err else {
        panic!("a creator this region no longer holds must be refused, not skipped: {err}");
    };
    assert_eq!(
        BTreeMap::from([(
            holder.as_u64(),
            vec![CursorShard::whole_domain(holder.as_u64(), 0)]
        )]),
        *discovered,
        "only the creator whose file is gone leaves the layout; the holder's own domain stays"
    );
}

/// A merge gathers several creators under one holder, so a dispatch that describes only one of
/// them describes a layout of the previous shape: a partly matching layout is not a match, and the
/// refusal states every domain the holder inherited. The corrected dispatch reads them all.
#[tokio::test]
async fn test_merge_makes_a_partly_matching_layout_a_refusal() {
    let mut env = TestEnv::with_prefix("test_merge_partly_matching_layout").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let first = RegionId::new(1, 2);
    let second = RegionId::new(1, 3);
    let first_domain = shard_identity("0", "5");
    let second_domain = shard_identity("5", "9");
    let first_file = build_domain_file(&engine, first, first_domain.clone(), &[("1", 0)]).await;
    let second_file = build_domain_file(
        &engine,
        second,
        second_domain.clone(),
        &[("6", 1), ("8", 2)],
    )
    .await;

    // The merged holder inherited both creators' files.
    let merged = RegionId::new(1, 1);
    create_target(&engine, merged).await;
    adopt_file(&engine, merged, first_file).await;
    adopt_file(&engine, merged, second_file).await;

    let err = scan_error(
        &engine,
        merged,
        shard_scan(first, vec![shard_cursor(first, "0", "5", 0)], 0, 20),
    )
    .await;
    let Error::ShardLayoutMismatch { discovered, .. } = err else {
        panic!("a partly matching layout is not a match, so the round must refuse: {err}");
    };
    assert_eq!(
        BTreeMap::from([
            (
                merged.as_u64(),
                vec![CursorShard::whole_domain(merged.as_u64(), 0)]
            ),
            (
                first.as_u64(),
                vec![CursorShard::new(
                    first.as_u64(),
                    Some(first_domain.clone()),
                    0
                )]
            ),
            (
                second.as_u64(),
                vec![CursorShard::new(
                    second.as_u64(),
                    Some(second_domain.clone()),
                    0
                )]
            ),
        ]),
        *discovered,
        "the refusal states both domains the holder inherited, and its own"
    );

    // Corrected, the holder reads the rows of both creators.
    let mut request = shard_scan(first, vec![shard_cursor(first, "0", "5", 0)], 0, 20);
    request.creator_cursor_shards = Some(Arc::new(BTreeMap::from([
        (
            merged.as_u64(),
            vec![CursorShard::whole_domain(merged.as_u64(), 0)],
        ),
        (first.as_u64(), vec![shard_cursor(first, "0", "5", 0)]),
        (second.as_u64(), vec![shard_cursor(second, "5", "9", 0)]),
    ])));
    let rows = scan_row_sequences(&engine, merged, request).await;
    assert_eq!(
        vec![(0, 1), (1000, 1), (2000, 2)],
        rows,
        "the rows of both inherited creators are read, each numbered by its own creator"
    );
}

/// A shard read has no place to start a region's own rows from when the dispatch states no shard
/// of them: the layout refuses it, because reading them whole would deliver every row the caller
/// already consumed.
#[tokio::test]
async fn test_shard_scan_refuses_the_regions_own_rows_without_a_cursor() {
    let mut env = TestEnv::with_prefix("test_shard_scan_own_rows_without_cursor").await;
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

    // The dispatch states a cursor of another region's data only.
    let err = scan_open_error(
        &engine,
        region,
        shard_scan(
            RegionId::new(1, 2),
            vec![CursorShard::whole_domain(RegionId::new(1, 2).as_u64(), 0)],
            0,
            20,
        ),
    )
    .await;
    assert!(
        matches!(err, Error::ShardLayoutMismatch { .. }),
        "the region's own rows have no shard stated, so the read must refuse: {err}"
    );
    assert!(
        err.to_string()
            .contains("the request states no shard of that region"),
        "the refusal must name the missing shard of the region's own rows: {err}"
    );
}

/// A creator whose shards are all read out owes no row, and a shard read out is still a shard the
/// dispatch states: the layout is proven first, and the read then owes nothing of it.
#[tokio::test]
async fn test_shard_scan_ignores_a_creator_whose_shards_are_read_out() {
    let mut env = TestEnv::with_prefix("test_shard_scan_read_out_creator").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 2);
    let target = RegionId::new(1, 1);

    let source_file = build_source_file(&engine, source, 3).await;
    create_target(&engine, target).await;
    adopt_file(&engine, target, source_file).await;

    // Every shard of the creator is read out: `(3, 3]` owes no row of the file it holds.
    let request = with_own_shard(
        shard_scan(
            source,
            vec![CursorShard::whole_domain(source.as_u64(), 3).with_until(3)],
            0,
            10,
        ),
        target,
        vec![CursorShard::whole_domain(target.as_u64(), 0)],
    );
    let rows = scan_row_sequences(&engine, target, request).await;
    assert!(
        rows.is_empty(),
        "a creator whose shards are read out delivers no row again"
    );
}

/// An adopted file keeps the proof its bytes arrived with, so a holder holding a substituted file
/// refuses the exact read: one partition reads files of two creators, and one bound covering
/// either of them leaves no way to say which of its rows a cursor already consumed. The refusal
/// names the file, and an ordinary read of the same holder still delivers every adopted row.
#[tokio::test]
async fn test_exact_read_refuses_an_adopted_file_that_states_a_cut() {
    let mut env = TestEnv::with_prefix("test_exact_read_refuses_adopted_cut").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let left = RegionId::new(1, 2);
    let right = RegionId::new(1, 3);
    let target = RegionId::new(1, 1);

    // Two creators' flushed files, both proving a cut of 2: the rows they numbered 1 and 2 may
    // carry a substituted number and the row they numbered 3 does not. Each creator's rows sit in
    // a different one-minute window, so which file the refusal names is observable.
    let left_file = build_source_file(&engine, left, 3).await;
    let right_file = build_source_file_at(&engine, right, "2", 61, 64).await;
    // What a refusal of either file must name: the file itself and the window it covers.
    let named_files = [&left_file, &right_file].map(|file| {
        (
            file.file_id.to_string(),
            format!("[{:?}, {:?}]", file.time_range.0, file.time_range.1),
        )
    });
    create_target(&engine, target).await;
    adopt_files(
        &engine,
        target,
        vec![
            with_substituted_cut(left_file, 2),
            with_substituted_cut(right_file, 2),
        ],
    )
    .await;

    // Every domain this holder reads: its own, which it writes in even while it holds no row of
    // it, and the whole domain of each adopted creator.
    let mut request = shard_scan(target, Vec::new(), 0, 20);
    request.creator_cursor_shards = Some(Arc::new(BTreeMap::from([
        (
            target.as_u64(),
            vec![CursorShard::whole_domain(target.as_u64(), 0)],
        ),
        (
            left.as_u64(),
            vec![CursorShard::whole_domain(left.as_u64(), 0)],
        ),
        (
            right.as_u64(),
            vec![CursorShard::whole_domain(right.as_u64(), 0)],
        ),
    ])));
    let err = scan_error(&engine, target, request).await;
    let Error::SequenceRangeUnsupported { reason, .. } = &err else {
        panic!("an exact read of a substituted adopted file must be refused, got {err}");
    };
    // The refusal names one of the two adopted files, whichever the selection reached first, with
    // the window that file covers: a caller learns what it could not read exactly.
    let named: Vec<&(String, String)> = named_files
        .iter()
        .filter(|(file_id, _)| reason.contains(file_id))
        .collect();
    assert_eq!(
        1,
        named.len(),
        "the refusal names exactly the file it could not serve: {reason}"
    );
    let (_, window) = named[0];
    assert!(
        reason.contains("up to 2") && reason.contains(window.as_str()),
        "the refusal states the bound and the window ({window}): {reason}"
    );

    // The ordinary read virtualizes no number and refuses nothing, so it still sees every adopted
    // row.
    let mut seen = scan_row_sequences(&engine, target, ScanRequest::default())
        .await
        .into_iter()
        .map(|(timestamp, _)| timestamp)
        .collect::<Vec<_>>();
    seen.sort_unstable();
    assert_eq!(
        vec![0, 1_000, 2_000, 61_000, 62_000, 63_000],
        seen,
        "the ordinary read still sees every adopted row"
    );
}

/// Writes the rows of `key` at the timestamps of `[start, end)` seconds.
async fn put_rows_at(
    engine: &MitoEngine,
    region: RegionId,
    schema: &[api::v1::ColumnSchema],
    key: &str,
    start: usize,
    end: usize,
) {
    test_util::put_rows(
        engine,
        region,
        Rows {
            schema: schema.to_vec(),
            rows: test_util::build_rows_for_key(key, start, end, 0),
        },
    )
    .await;
}

/// A cursor map stating one creator's whole-domain shard at `cursor`.
pub(crate) fn cursor_of(region: RegionId, cursor: u64) -> Option<CreatorCursorShards> {
    Some(Arc::new(BTreeMap::from([(
        region.as_u64(),
        vec![CursorShard::whole_domain(region.as_u64(), cursor)],
    )])))
}

/// A shard of a region's own numbering consumed up to 0 owes every row the region numbered itself:
/// the read of its own files starts at 0, so the rows below every number it wrote are delivered
/// too, and it stops at the snapshot it binds — which is also the watermark the caller advances its
/// cursor to.
#[tokio::test]
async fn test_own_shard_at_zero_reads_every_row_it_numbered() {
    let mut env = TestEnv::with_prefix("test_own_shard_at_zero").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    // Two files: the first holds the numbers 1..4, the second the numbers 5..9.
    put_rows_at(&engine, region, &schema, "1", 0, 4).await;
    test_util::flush_region(&engine, region, None).await;
    put_rows_at(&engine, region, &schema, "1", 10, 15).await;
    test_util::flush_region(&engine, region, None).await;

    let request = ScanRequest {
        exact_sequence_range: true,
        read_row_sequence: true,
        snapshot_on_scan: true,
        creator_cursor_shards: cursor_of(region, 0),
        ..Default::default()
    };
    let scanner = engine.scanner(region, request).await.unwrap();
    let bound = scanner
        .snapshot_sequence()
        .expect("an incremental delta binds the snapshot it reads up to");
    assert_eq!(
        engine.get_committed_sequence(region).await.unwrap(),
        bound,
        "the watermark the read reports is the snapshot it applied"
    );
    let rows = collect_row_sequences(scanner.scan_batch().unwrap()).await;
    assert_eq!(
        vec![
            (0, 1),
            (1_000, 2),
            (2_000, 3),
            (3_000, 4),
            (10_000, 5),
            (11_000, 6),
            (12_000, 7),
            (13_000, 8),
            (14_000, 9),
        ],
        rows,
        "a shard consumed up to 0 owes every row the region numbered itself, in both of its files"
    );
}

/// A file a region adopted carries the numbers of the region that wrote it, and a map that names
/// no cursor of that creator leaves no way to split its rows into consumed and live ones: a round
/// whose dispatch states only the holder's own shard leaves that creator out, and the layout gate
/// refuses it before a row is read, naming the domain the holder inherited.
#[tokio::test]
async fn test_foreign_creator_without_cursor_still_refuses() {
    let mut env = TestEnv::with_prefix("test_foreign_creator_without_cursor").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);
    let other = RegionId::new(1, 3);

    let schema = create_region(&engine, region, "primary_key").await;
    put_rows_at(&engine, region, &schema, "1", 0, 2).await;
    test_util::flush_region(&engine, region, None).await;
    let other_file = build_source_file(&engine, other, 3).await;
    adopt_file(&engine, region, other_file).await;

    let err = scan_open_error(
        &engine,
        region,
        ScanRequest {
            exact_sequence_range: true,
            read_row_sequence: true,
            snapshot_on_scan: true,
            creator_cursor_shards: cursor_of(region, 0),
            ..Default::default()
        },
    )
    .await;
    // The layout gate now refuses an omitted creator before the per-file cursor check runs.
    let Error::ShardLayoutMismatch { discovered, .. } = err else {
        panic!("an adopted file without a cursor of its creator must fail the read, got {err}");
    };
    assert_eq!(
        BTreeMap::from([
            (
                region.as_u64(),
                vec![CursorShard::whole_domain(region.as_u64(), 0)]
            ),
            (
                other.as_u64(),
                vec![CursorShard::whole_domain(other.as_u64(), 0)]
            ),
        ]),
        *discovered,
        "the refusal states the creator whose data the holder inherited, and the holder itself"
    );
}

/// The child of a split reads files of two creators with one map: the rows of the region that
/// stayed behind are bounded by that region's cursor, and the child's own rows — which no cursor
/// has ever consumed — are all delivered up to the snapshot.
#[tokio::test]
async fn test_split_child_mixed_files() {
    let mut env = TestEnv::with_prefix("test_split_child_mixed_files").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let creator = RegionId::new(1, 2);
    let child = RegionId::new(1, 1);

    // The creator's file holds seven rows, numbered 1..7.
    let creator_schema = create_region(&engine, creator, "primary_key").await;
    put_rows_at(&engine, creator, &creator_schema, "1", 0, 7).await;
    test_util::flush_region(&engine, creator, None).await;
    let creator_file = only_file(&engine, creator);

    // The child's own rows are the numbers 1 and 2, and the file it was handed keeps the numbers
    // its creator allocated.
    create_target(&engine, child).await;
    let child_schema = test_util::rows_schema(&CreateRequestBuilder::new().build());
    put_rows_at(&engine, child, &child_schema, "1", 10, 12).await;
    test_util::flush_region(&engine, child, None).await;
    adopt_file(&engine, child, creator_file).await;

    // The creator consumed its rows up to 6, so only the row it numbered 7 is still owed.
    let rows = scan_row_sequences(
        &engine,
        child,
        with_own_shard(
            ScanRequest {
                exact_sequence_range: true,
                read_row_sequence: true,
                snapshot_on_scan: true,
                creator_cursor_shards: cursor_of(creator, 6),
                ..Default::default()
            },
            child,
            vec![whole_domain_shard(child, 0)],
        ),
    )
    .await;
    assert_eq!(
        vec![(6_000, 7), (10_000, 1), (11_000, 2)],
        rows,
        "the creator's row above its cursor is delivered, and every row the child numbered \
         itself is delivered because no cursor has consumed any of them"
    );
}

/// A full or bootstrap round states its shards to name what it reads, not to bound it: a shard
/// consumed up to 0 reads every row of the round, and the round reports the boundary the file of
/// the creator it adopted states, which is what its next delta starts from.
#[tokio::test]
async fn test_full_round_reads_and_reports_a_creator_it_consumed_nothing_of() {
    let mut env = TestEnv::with_prefix("test_full_round_unconsumed_creator").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);
    let other = RegionId::new(1, 3);

    let schema = create_region(&engine, region, "primary_key").await;
    put_rows_at(&engine, region, &schema, "1", 0, 2).await;
    test_util::flush_region(&engine, region, None).await;
    let other_file = build_source_file_at(&engine, other, "1", 10, 13).await;
    adopt_file(&engine, region, other_file).await;

    let request = with_own_shard(
        ScanRequest {
            read_row_sequence: true,
            snapshot_on_scan: true,
            creator_cursor_shards: cursor_of(other, 0),
            ..Default::default()
        },
        region,
        vec![whole_domain_shard(region, 0)],
    );

    assert_eq!(
        vec![(0, 1), (1_000, 2), (10_000, 1), (11_000, 2), (12_000, 3),],
        scan_row_sequences(&engine, region, request.clone()).await,
        "a full round delivers the adopted rows of a shard consumed up to 0, from 0"
    );

    assert_eq!(
        vec![
            PieceWatermark {
                scanned_region: region.as_u64(),
                creator: region.as_u64(),
                partition_expr: None,
                seq_h: 3,
            },
            PieceWatermark {
                scanned_region: region.as_u64(),
                creator: other.as_u64(),
                partition_expr: None,
                seq_h: 3,
            },
        ],
        scan_piece_watermarks(&engine, region, request).await,
        "the round states what it read — the holder's own clock advanced to 3 when the adoption \
         was applied and the boundary the creator's file ends at"
    );
}

/// The number a row carries is the one the footer of its file states, not the barrier the holder
/// admitted that file at: a full round reports the boundary its creator's file ends at, so the
/// next round's cursor starts where those rows stop instead of below every one of them.
#[tokio::test]
async fn test_full_round_reports_an_adopted_file_by_its_footer_sequence() {
    let mut env = TestEnv::with_prefix("test_full_round_adopted_footer").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let holder = RegionId::new(1, 1);
    let creator = RegionId::new(1, 2);

    // Three rows their creator numbered 1, 2 and 3, moved to a holder that numbered nothing yet.
    let source_file = build_source_file(&engine, creator, 3).await;
    create_target(&engine, holder).await;
    adopt_file(&engine, holder, source_file).await;
    let adopted = only_file(&engine, holder);
    assert_eq!(
        Some(NonZeroU64::new(1).unwrap()),
        adopted.sequence,
        "the holder admits the file at its own first barrier, which is no number of its creator"
    );

    let request = ScanRequest {
        read_row_sequence: true,
        snapshot_on_scan: true,
        ..Default::default()
    };
    assert_eq!(
        vec![(0, 1), (1_000, 2), (2_000, 3)],
        scan_row_sequences(&engine, holder, request.clone()).await,
        "the round delivers every row the file holds"
    );

    let watermarks = scan_piece_watermarks(&engine, holder, request).await;
    assert_eq!(
        Some(3),
        watermarks
            .iter()
            .find(|watermark| watermark.creator == creator.as_u64())
            .map(|watermark| watermark.seq_h),
        "the round states the boundary the creator's footer ends at, not the barrier of 1 the \
         holder admitted the file at: {watermarks:?}"
    );
}

/// A round proves a creator's boundary from a file it read, and from nothing else: a file the
/// round pruned before opening it states no number, so its creator is left unstated rather than
/// signed at the barrier the holder admitted the file at.
#[tokio::test]
async fn test_full_round_does_not_state_a_creator_whose_file_it_pruned() {
    let mut env = TestEnv::with_prefix("test_full_round_pruned_creator_file").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let holder = RegionId::new(1, 1);
    let creator = RegionId::new(1, 2);

    let source_file = build_source_file(&engine, creator, 3).await;
    create_target(&engine, holder).await;
    adopt_file(&engine, holder, source_file).await;

    // No row of the file holds the tag the round asks for, so its ranges are pruned unread.
    let request = ScanRequest {
        read_row_sequence: true,
        snapshot_on_scan: true,
        filters: vec![col("tag_0").eq(lit("9"))],
        ..Default::default()
    };
    assert!(
        scan_row_sequences(&engine, holder, request.clone())
            .await
            .is_empty(),
        "the round delivers no row of the file"
    );

    let watermarks = scan_piece_watermarks(&engine, holder, request).await;
    assert!(
        !watermarks
            .iter()
            .any(|watermark| watermark.creator == creator.as_u64()),
        "a round that never read the file states nothing of its creator: {watermarks:?}"
    );
}

/// The same round with a cursor of that creator in its map: the shards of a full round name where
/// a read row belongs rather than bounding it, so the rows below the stated cursor are still read.
/// The report states the boundary the creator's file ends at, which is what the round covered of
/// it. Bounding those rows away — which is what an exact read does — would leave the round's
/// aggregate short of the rows it skipped.
#[tokio::test]
async fn test_full_round_reads_rows_below_a_stated_cursor() {
    let mut env = TestEnv::with_prefix("test_full_round_below_cursor").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);
    let other = RegionId::new(1, 3);

    let schema = create_region(&engine, region, "primary_key").await;
    put_rows_at(&engine, region, &schema, "1", 0, 2).await;
    test_util::flush_region(&engine, region, None).await;
    let other_file = build_source_file_at(&engine, other, "1", 10, 13).await;
    adopt_file(&engine, region, other_file).await;

    let request = with_own_shard(
        ScanRequest {
            read_row_sequence: true,
            snapshot_on_scan: true,
            creator_cursor_shards: cursor_of(other, 2),
            ..Default::default()
        },
        region,
        vec![whole_domain_shard(region, 0)],
    );

    assert_eq!(
        vec![(0, 1), (1_000, 2), (10_000, 1), (11_000, 2), (12_000, 3),],
        scan_row_sequences(&engine, region, request.clone()).await,
        "an exact read drops the creator's rows at or below its cursor 2, a full round reads them"
    );

    assert_eq!(
        vec![
            PieceWatermark {
                scanned_region: region.as_u64(),
                creator: region.as_u64(),
                partition_expr: None,
                seq_h: 3,
            },
            PieceWatermark {
                scanned_region: region.as_u64(),
                creator: other.as_u64(),
                partition_expr: None,
                seq_h: 3,
            },
        ],
        scan_piece_watermarks(&engine, region, request).await,
        "the boundary the creator's file states is what the round covered of it, above the cursor \
         it was given, and the holder's own domain states what it committed"
    );
}

/// A round that states its shards only to report what it delivers bounds no row by them, so a file
/// whose numbers no cursor can bound is still readable: it delivers every row its filters select.
/// The same table read as an exact delta has no way to say which of a substituted file's rows a
/// cursor already consumed, and keeps refusing it.
#[tokio::test]
async fn test_report_only_round_reads_a_file_that_states_a_cut() {
    let mut env = TestEnv::with_prefix("test_report_only_round_substituted_file").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 2);
    let target = RegionId::new(1, 1);

    // A creator's file whose numbers 1 and 2 may be values a writer substituted.
    let source_file = build_source_file(&engine, source, 3).await;
    create_target(&engine, target).await;
    adopt_file(&engine, target, with_substituted_cut(source_file, 2)).await;

    let full_round = with_own_shard(
        ScanRequest {
            read_row_sequence: true,
            snapshot_on_scan: true,
            creator_cursor_shards: cursor_of(source, 0),
            ..Default::default()
        },
        target,
        vec![whole_domain_shard(target, 0)],
    );
    assert_eq!(
        vec![(0, 1), (1000, 2), (2000, 3)],
        scan_row_sequences(&engine, target, full_round.clone()).await,
        "a round that bounds no row by its shards reports the rows a substituted file holds"
    );

    let watermarks = scan_piece_watermarks(&engine, target, full_round).await;
    assert!(
        !watermarks
            .iter()
            .any(|watermark| watermark.creator == source.as_u64()),
        "the footer of a substituted file states the numbers of whoever wrote them, not its \
         creator's, so the round states no boundary of the creator's domain: {watermarks:?}"
    );

    let err = scan_error(
        &engine,
        target,
        with_own_shard(
            shard_scan(
                source,
                vec![whole_domain_shard(source, 0).with_until(2)],
                0,
                2,
            ),
            target,
            vec![whole_domain_shard(target, 0)],
        ),
    )
    .await;
    assert!(
        matches!(err, Error::SequenceRangeUnsupported { .. })
            && err.to_string().contains("up to 2"),
        "the exact read of the same file is still refused for the cut it states: {err}"
    );
}

/// The same for a file that proves nothing about its numbers — the bytes a legacy import or a
/// pre-option flush leaves — read by a round that states no cursor shard at all.
#[tokio::test]
async fn test_report_only_round_reads_a_file_without_a_proof() {
    let mut env = TestEnv::with_prefix("test_report_only_round_unproved_file").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);

    let schema = create_region(&engine, region, "primary_key").await;
    put_rows_at(&engine, region, &schema, "1", 0, 3).await;
    test_util::flush_region(&engine, region, None).await;
    withdraw_row_sequence_proof(&engine, region);

    let full_round = ScanRequest {
        read_row_sequence: true,
        snapshot_on_scan: true,
        ..Default::default()
    };
    assert_eq!(
        vec![(0, 1), (1000, 2), (2000, 3)],
        scan_row_sequences(&engine, region, full_round).await,
        "a round that states no shard reads the rows of a file it cannot bound"
    );

    let err = scan_error(
        &engine,
        region,
        shard_scan(region, vec![whole_domain_shard(region, 3)], 3, 20),
    )
    .await;
    assert!(
        matches!(err, Error::SequenceRangeUnsupported { .. })
            && err
                .to_string()
                .contains("cannot prove that its bytes carry the numbers"),
        "the exact read of the same file is still refused for the proof it states: {err}"
    );
}

/// A round that states no cursor shard reads every row and reports the domains it covered: the
/// whole domain of its own numbering up to what it committed, and the creator of every file it
/// read from. Without them the next delta has no cursor to start from.
#[tokio::test]
async fn test_full_round_without_a_cursor_map_reports_the_domains_it_read() {
    let mut env = TestEnv::with_prefix("test_full_round_without_cursor_map").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region = RegionId::new(1, 1);
    let other = RegionId::new(1, 3);

    let schema = create_region(&engine, region, "primary_key").await;
    put_rows_at(&engine, region, &schema, "1", 0, 2).await;
    test_util::flush_region(&engine, region, None).await;
    let other_file = build_source_file_at(&engine, other, "1", 10, 13).await;
    adopt_file(&engine, region, other_file).await;

    let request = ScanRequest {
        read_row_sequence: true,
        snapshot_on_scan: true,
        ..Default::default()
    };

    assert_eq!(
        vec![(0, 1), (1_000, 2), (10_000, 1), (11_000, 2), (12_000, 3),],
        scan_row_sequences(&engine, region, request.clone()).await,
        "a round with no shard map reads every row its filters select"
    );

    let committed = engine.get_committed_sequence(region).await.unwrap();
    let watermarks = scan_piece_watermarks(&engine, region, request).await;
    assert_eq!(
        Some(&PieceWatermark {
            scanned_region: region.as_u64(),
            creator: region.as_u64(),
            partition_expr: None,
            seq_h: committed,
        }),
        watermarks
            .iter()
            .find(|watermark| watermark.creator == region.as_u64()),
        "the round states the whole domain of its own numbering up to what it committed"
    );
    assert!(
        watermarks
            .iter()
            .any(|watermark| watermark.creator == other.as_u64()),
        "the round states the creator of the file it read from, so the next delta has a cursor of \
         it: {watermarks:?}"
    );
}
