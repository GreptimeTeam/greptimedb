// Copyright 2023-2026 GrepTime Inc.
//
// This file is part of the GreptimeDB Enterprise Edition and is licensed under
// the GreptimeDB Enterprise License. You may not use this file except in
// compliance with that license. A copy of the license is available at the root
// of this repository in the file LICENSE-ENTERPRISE.
//
// Unless required by applicable law or agreed to in writing, this software is
// distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// either express or implied.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use api::v1::{Rows, SemanticType};
use bytes::Bytes;
use common_base::Plugins;
use common_recordbatch::RecordBatches;
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use parquet::file::metadata::ParquetMetaData;
use store_api::metadata::ColumnMetadata;
use store_api::region_engine::{RegionEngine, RegionRole};
use store_api::region_request::{
    AddColumn, AlterKind, RegionAlterRequest, RegionRequest, RegionTruncateRequest,
    SetRegionOption, UnsetRegionOption,
};
use store_api::storage::{FileId, RegionId};

use super::{PublicationOutcome, TableCompactionSnapshot, is_table_compaction_metadata_compatible};
use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::lease_test::promote_to_await_leader_lease;
use crate::engine::region_hook::{RegionHook, RegionHookRef, VerifiedSstFileInfo};
use crate::error::Error;
use crate::manifest::action::{RegionEdit, RegionMetaAction, RegionMetaActionList};
use crate::region::{MitoRegionRef, RegionLeaderState};
use crate::request::{RegionEditRequest, WorkerRequest};
use crate::sst::file::{
    ColumnIndexMetadata, FileMeta, IndexType, LEVEL_SHARED, RowSequenceProvenance,
    SHARED_LEVEL_SLOT,
};
use crate::sst::location;
use crate::test_util::sst_util::new_sparse_primary_key;
use crate::test_util::{
    CreateRequestBuilder, TestEnv, build_rows, flush_region, put_rows, reopen_region, rows_schema,
    sparse_metric_create_request, sparse_metric_put,
};

fn config() -> MitoConfig {
    MitoConfig {
        schedule_compaction_after_edit: false,
        manifest_checkpoint_distance: 0,
        ..Default::default()
    }
}

async fn copy_sst(region: &MitoRegionRef, source: &FileMeta, level: u8) -> FileMeta {
    let mut output = source.clone();
    output.file_id = FileId::random();
    output.level = level;
    output.dedup_marker_trusted = false;
    let access = &region.access_layer;
    let path = |file: &FileMeta| {
        location::sst_file_path(access.table_dir(), file.file_id(), access.path_type())
    };
    access
        .object_store()
        .copy(&path(source), &path(&output))
        .await
        .unwrap();
    if source.index_file_size > 0 {
        let path = |file: &FileMeta| {
            location::index_file_path(access.table_dir(), file.index_id(), access.path_type())
        };
        access
            .object_store()
            .copy(&path(source), &path(&output))
            .await
            .unwrap();
    }
    output
}

/// Input admission is deliberately separate from the compaction API.
async fn seed(engine: &MitoEngine, region_id: RegionId) -> (TableCompactionSnapshot, FileMeta) {
    let (snapshot, outputs) = seed_shared_inputs(engine, region_id, &[(0, 3)], false).await;
    let output = outputs.into_iter().next().unwrap();
    (snapshot, output)
}

/// Writes each row range as a flushed SST, promotes the flushed files to shared
/// level, and returns one region-local output per shared input under the snapshot.
async fn seed_shared_inputs(
    engine: &MitoEngine,
    region_id: RegionId,
    row_ranges: &[(usize, usize)],
    trusted_inputs: bool,
) -> (TableCompactionSnapshot, Vec<FileMeta>) {
    let create = CreateRequestBuilder::new().build();
    engine
        .handle_request(region_id, RegionRequest::Create(create.clone()))
        .await
        .unwrap();
    for &(start, end) in row_ranges {
        put_rows(
            engine,
            region_id,
            Rows {
                schema: rows_schema(&create),
                rows: build_rows(start, end),
            },
        )
        .await;
        flush_region(engine, region_id, None).await;
    }
    promote_flushed_files(engine, region_id, row_ranges.len(), trusted_inputs).await
}

async fn promote_flushed_files(
    engine: &MitoEngine,
    region_id: RegionId,
    file_count: usize,
    trusted_inputs: bool,
) -> (TableCompactionSnapshot, Vec<FileMeta>) {
    let region = engine.get_region(region_id).unwrap();
    let originals = region.version().ssts.levels()[0]
        .files()
        .map(|file| file.meta_ref().clone())
        .collect::<Vec<_>>();
    assert_eq!(file_count, originals.len());
    let mut shared = Vec::with_capacity(originals.len());
    for original in &originals {
        let mut file = copy_sst(&region, original, LEVEL_SHARED).await;
        file.dedup_marker_trusted = trusted_inputs && original.dedup_marker_trusted;
        shared.push(file);
    }
    let edit = RegionEdit {
        files_to_add: shared,
        files_to_remove: originals,
        ..Default::default()
    };
    if trusted_inputs {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let request = RegionEditRequest::new(region_id, edit, false, tx).for_copy_region();
        engine
            .inner
            .workers
            .submit_to_worker(region_id, WorkerRequest::EditRegion(request))
            .await
            .unwrap();
        rx.await.unwrap().unwrap();
    } else {
        engine.edit_region(region_id, edit).await.unwrap();
    }
    let snapshot = engine.table_compaction_snapshot(region_id).unwrap();
    assert_eq!(file_count, snapshot.inputs.len());
    let mut outputs = Vec::with_capacity(snapshot.inputs.len());
    for input in &snapshot.inputs {
        outputs.push(copy_sst(&region, input, 0).await);
    }
    (snapshot, outputs)
}

#[rstest::rstest]
#[case::older_snapshot(true, false, false, PublicationOutcome::Applied)]
#[case::unproven_manifest(false, true, false, PublicationOutcome::StaleInputs)]
#[case::changed_rows(true, false, true, PublicationOutcome::StaleInputs)]
#[tokio::test]
async fn test_table_compaction_snapshot_dedup_marker_compatibility(
    #[case] manifest_trusted: bool,
    #[case] snapshot_trusted: bool,
    #[case] changed_rows: bool,
    #[case] expected: PublicationOutcome,
) {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    let (mut snapshot, outputs) =
        seed_shared_inputs(&engine, region_id, &[(0, 3)], manifest_trusted).await;
    let region = engine.get_region(region_id).unwrap();
    let manifest = region.manifest_ctx.manifest().await;
    let input = &mut snapshot.inputs[0];
    assert_eq!(input, manifest.files[&input.file_id].as_ref());
    assert_eq!(input.dedup_marker_trusted, manifest_trusted);
    input.dedup_marker_trusted = snapshot_trusted;
    if changed_rows {
        input.num_rows += 1;
    }
    assert_eq!(
        engine
            .publish_table_compaction(region_id, snapshot, outputs)
            .await
            .unwrap(),
        expected
    );
    assert_eq!(row_count(&engine, region_id).await, 3);
}

async fn row_count(engine: &MitoEngine, region_id: RegionId) -> usize {
    RecordBatches::try_collect(
        engine
            .scan_to_stream(region_id, Default::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap()
    .iter()
    .map(|batch| batch.num_rows())
    .sum()
}

#[rstest::rstest]
#[case::fresh(false)]
#[case::replay(true)]
#[tokio::test]
async fn test_publication_refused_awaiting_leader_lease(#[case] replay: bool) {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    let (snapshot, output) = seed(&engine, region_id).await;
    if replay {
        assert_eq!(
            PublicationOutcome::Applied,
            engine
                .publish_table_compaction(region_id, snapshot.clone(), vec![output.clone()])
                .await
                .unwrap()
        );
    }
    engine.require_write_lease();
    engine.freeze_lease_clock(Instant::now());
    promote_to_await_leader_lease(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let version = region.manifest_ctx.manifest_version().await;

    let err = engine
        .publish_table_compaction(region_id, snapshot.clone(), vec![output.clone()])
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::EditRegion { source, .. }
            if matches!(source.as_ref(), Error::RegionLeaseNotReceived { .. })),
        "{err:?}"
    );
    assert_eq!(region.manifest_ctx.manifest_version().await, version);

    engine
        .set_region_role_with_lease(
            region_id,
            RegionRole::Leader,
            Instant::now(),
            Instant::now() + Duration::from_secs(10),
            None,
        )
        .unwrap();
    assert_eq!(
        PublicationOutcome::Applied,
        engine
            .publish_table_compaction(region_id, snapshot, vec![output])
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn test_duplicate_publication_and_later_replacement_do_not_readmit_inputs() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    let (snapshot, output) = seed(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let sequence = region.version_control.committed_sequence();
    let version = region.manifest_ctx.manifest_version().await;
    let (first, second) = tokio::join!(
        engine.publish_table_compaction(region_id, snapshot.clone(), vec![output.clone()]),
        engine.publish_table_compaction(region_id, snapshot.clone(), vec![output.clone()])
    );
    assert_eq!(
        [PublicationOutcome::Applied; 2],
        [first.unwrap(), second.unwrap()]
    );
    assert_eq!(version + 1, region.manifest_ctx.manifest_version().await);
    assert_eq!(sequence, region.version_control.committed_sequence());
    assert_eq!(sequence, region.version_control.current().last_sequence);
    assert_eq!(3, row_count(&engine, region_id).await);
    let manifest = region.manifest_ctx.manifest().await;
    let encoded = serde_json::to_value(manifest.as_ref()).unwrap();
    assert!(encoded.get("table_compaction").is_none() && encoded.get("extensions").is_none());

    // Publish a later ordinary compaction, then remove the old output object.
    // A late retry must reject its obsolete inputs before trying to verify C.
    let replacement = copy_sst(&region, &output, 0).await;
    let edit = RegionEdit {
        files_to_remove: vec![output.clone()],
        files_to_add: vec![FileMeta {
            dedup_marker_trusted: true,
            ..replacement.clone()
        }],
        ..Default::default()
    };
    region
        .manifest_ctx
        .update_manifest_for_compaction(RegionMetaActionList::with_action(RegionMetaAction::Edit(
            edit.clone(),
        )))
        .await
        .unwrap();
    region
        .version_control
        .apply_edit(Some(edit), &[], region.file_purger.clone());
    let store = region.access_layer.object_store();
    let path = location::sst_file_path(
        region.access_layer.table_dir(),
        output.file_id(),
        region.path_type(),
    );
    // `apply_edit` drops the retired version, whose purger deletes this same
    // object concurrently, so whichever delete runs second sees it absent.
    if let Err(err) = store.delete(&path).await {
        assert_eq!(
            object_store::ErrorKind::NotFound,
            err.kind(),
            "unexpected error deleting the retired output {path}: {err:?}"
        );
    }
    let replacement_path = location::sst_file_path(
        region.access_layer.table_dir(),
        replacement.file_id(),
        region.path_type(),
    );
    assert!(!store.exists(&path).await.unwrap(), "{path} still exists");
    assert!(
        store.exists(&replacement_path).await.unwrap(),
        "{replacement_path} is missing"
    );
    // Neither the removed file nor the new file with its proof omitted matches a replay.
    for retry_output in [output.clone(), replacement.clone()] {
        assert_eq!(
            PublicationOutcome::StaleInputs,
            engine
                .publish_table_compaction(region_id, snapshot.clone(), vec![retry_output])
                .await
                .unwrap()
        );
    }
    let manifest = region.manifest_ctx.manifest().await;
    assert_eq!(1, manifest.files.len());
    assert!(manifest.files[&replacement.file_id].dedup_marker_trusted);
    assert!(!manifest.files.contains_key(&output.file_id));
    reopen_region(&engine, region_id, "test".into(), true, Default::default()).await;
    assert_eq!(3, row_count(&engine, region_id).await);
}

#[tokio::test]
async fn test_replay_requires_all_inputs_absent_and_all_outputs_matching() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    let (snapshot, outputs) =
        seed_shared_inputs(&engine, region_id, &[(0, 3), (3, 6)], false).await;
    let mut subset = snapshot.clone();
    subset.inputs.truncate(1);
    let output = outputs[0].clone();
    assert_eq!(
        PublicationOutcome::Applied,
        engine
            .publish_table_compaction(region_id, subset.clone(), vec![output.clone()])
            .await
            .unwrap()
    );
    let region = engine.get_region(region_id).unwrap();
    let version = region.manifest_ctx.manifest_version().await;
    let different = FileMeta {
        file_size: output.file_size + 1,
        ..output.clone()
    };
    for (request, expected_outputs) in [
        (snapshot, vec![output]),
        (subset.clone(), outputs),
        (subset, vec![different]),
    ] {
        assert_eq!(
            PublicationOutcome::StaleInputs,
            engine
                .publish_table_compaction(region_id, request, expected_outputs)
                .await
                .unwrap()
        );
    }
    assert_eq!(version, region.manifest_ctx.manifest_version().await);
    assert_eq!(6, row_count(&engine, region_id).await);
}

#[tokio::test]
async fn test_partial_success_can_retry_both_regions_without_duplicate_files() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let a = RegionId::new(1, 1);
    let b = RegionId::new(1, 2);
    let (snapshot_a, output_a) = seed(&engine, a).await;
    let (snapshot_b, output_b) = seed(&engine, b).await;
    let invalid = FileMeta {
        file_size: output_b.file_size + 1,
        ..output_b.clone()
    };
    let (first_a, first_b) = tokio::join!(
        engine.publish_table_compaction(a, snapshot_a.clone(), vec![output_a.clone()]),
        engine.publish_table_compaction(b, snapshot_b.clone(), vec![invalid])
    );
    assert_eq!(PublicationOutcome::Applied, first_a.unwrap());
    assert!(first_b.is_err());
    assert_eq!(
        snapshot_b.inputs,
        engine.table_compaction_snapshot(b).unwrap().inputs
    );
    let (retry_a, retry_b) = tokio::join!(
        engine.publish_table_compaction(a, snapshot_a, vec![output_a.clone()]),
        engine.publish_table_compaction(b, snapshot_b, vec![output_b.clone()])
    );
    assert_eq!(PublicationOutcome::Applied, retry_a.unwrap());
    assert_eq!(PublicationOutcome::Applied, retry_b.unwrap());
    for (id, output) in [(a, output_a), (b, output_b)] {
        let region = engine.get_region(id).unwrap();
        let manifest = region.manifest_ctx.manifest().await;
        assert_eq!(1, manifest.files.len());
        assert_eq!(&output, manifest.files[&output.file_id].as_ref());
        assert_eq!(3, row_count(&engine, id).await);
    }
}

#[tokio::test]
async fn test_invalid_results_preserve_inputs_and_reopen_can_replan() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    let (snapshot, output) = seed(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let version = region.manifest_ctx.manifest_version().await;
    // Snapshot-level and footer-derived mutations must all fail output admission
    // with the specific reason, leaving the manifest, inputs and rows untouched.
    #[derive(Clone, Copy)]
    enum ExpectedError {
        InvalidRequest(&'static str),
        OpenDal,
    }
    let statistics_mismatch =
        ExpectedError::InvalidRequest("Output statistics differ from its footer");
    let invalid_output = ExpectedError::InvalidRequest("Invalid region-local compaction output");
    let timestamp_mismatch = ExpectedError::InvalidRequest("Output timestamp range mismatch");
    let cases = [
        (
            FileMeta {
                file_size: output.file_size + 1,
                ..output.clone()
            },
            ExpectedError::InvalidRequest("Output SST size mismatch"),
        ),
        (
            FileMeta {
                num_rows: output.num_rows + 1,
                ..output.clone()
            },
            statistics_mismatch,
        ),
        (
            FileMeta {
                num_row_groups: output.num_row_groups + 1,
                ..output.clone()
            },
            statistics_mismatch,
        ),
        (
            FileMeta {
                max_row_group_uncompressed_size: output.max_row_group_uncompressed_size + 1,
                ..output.clone()
            },
            statistics_mismatch,
        ),
        (
            FileMeta {
                max_row_group_decoded_size: output.max_row_group_decoded_size + 1,
                ..output.clone()
            },
            statistics_mismatch,
        ),
        (
            FileMeta {
                primary_key_min: Some(Bytes::from_static(b"not-the-footer-minimum")),
                ..output.clone()
            },
            statistics_mismatch,
        ),
        (
            FileMeta {
                primary_key_max: Some(Bytes::from_static(b"not-the-footer-maximum")),
                ..output.clone()
            },
            statistics_mismatch,
        ),
        (
            FileMeta {
                time_range: (
                    Timestamp::new(output.time_range.0.value() + 1, output.time_range.0.unit()),
                    output.time_range.1,
                ),
                ..output.clone()
            },
            timestamp_mismatch,
        ),
        (
            FileMeta {
                time_range: (
                    output.time_range.0,
                    Timestamp::new(output.time_range.1.value(), TimeUnit::Second),
                ),
                ..output.clone()
            },
            timestamp_mismatch,
        ),
        (
            FileMeta {
                file_id: FileId::random(),
                ..output.clone()
            },
            ExpectedError::OpenDal,
        ),
        (
            FileMeta {
                sequence: None,
                ..output.clone()
            },
            invalid_output,
        ),
        (
            FileMeta {
                dedup_marker_trusted: true,
                ..output.clone()
            },
            invalid_output,
        ),
        (
            FileMeta {
                available_indexes: smallvec::smallvec![IndexType::InvertedIndex],
                ..output.clone()
            },
            ExpectedError::InvalidRequest("Output advertises indexes without an index object"),
        ),
        (
            FileMeta {
                indexes: vec![ColumnIndexMetadata {
                    column_id: 0,
                    created_indexes: smallvec::smallvec![IndexType::InvertedIndex],
                    ..Default::default()
                }],
                ..output.clone()
            },
            ExpectedError::InvalidRequest("Output advertises indexes without an index object"),
        ),
        (
            FileMeta {
                file_id: snapshot.inputs[0].file_id,
                ..output.clone()
            },
            invalid_output,
        ),
    ];
    for (invalid, expected) in cases {
        let error = engine
            .publish_table_compaction(region_id, snapshot.clone(), vec![invalid])
            .await
            .unwrap_err();
        let source = match error {
            crate::error::Error::EditRegion { source, .. } => source,
            other => panic!("unexpected error: {other}"),
        };
        match expected {
            ExpectedError::InvalidRequest(reason) => assert!(
                matches!(source.as_ref(), crate::error::Error::InvalidRequest { reason: actual, .. } if actual == reason),
                "unexpected error: {source}"
            ),
            ExpectedError::OpenDal => assert!(
                matches!(source.as_ref(), crate::error::Error::OpenDal { .. }),
                "unexpected error: {source}"
            ),
        }
        assert_eq!(version, region.manifest_ctx.manifest_version().await);
        assert_eq!(
            snapshot.inputs,
            engine.table_compaction_snapshot(region_id).unwrap().inputs
        );
        assert_eq!(3, row_count(&engine, region_id).await);
    }
    // A real footer written for another region's metadata must reach the footer
    // check; the stale-input shortcut must not mask it.
    let foreign_region_id = RegionId::new(1, 2);
    let (_, foreign_output) = seed(&engine, foreign_region_id).await;
    let foreign_region = engine.get_region(foreign_region_id).unwrap();
    let mut foreign = foreign_output;
    assert_eq!(0, foreign.index_file_size);
    let foreign_path = location::sst_file_path(
        foreign_region.access_layer.table_dir(),
        foreign.file_id(),
        foreign_region.access_layer.path_type(),
    );
    foreign.file_id = FileId::random();
    foreign.region_id = region_id;
    foreign.sequence = output.sequence;
    let target_path = location::sst_file_path(
        region.access_layer.table_dir(),
        foreign.file_id(),
        region.access_layer.path_type(),
    );
    foreign_region
        .access_layer
        .object_store()
        .copy(&foreign_path, &target_path)
        .await
        .unwrap();
    let error = engine
        .publish_table_compaction(region_id, snapshot.clone(), vec![foreign])
        .await
        .unwrap_err();
    let source = match error {
        crate::error::Error::EditRegion { source, .. } => source,
        other => panic!("unexpected error: {other}"),
    };
    assert!(
        matches!(source.as_ref(), crate::error::Error::InvalidRequest { reason, .. }
            if reason == "Output footer schema or partition mismatch"),
        "unexpected error: {source}"
    );
    assert_eq!(version, region.manifest_ctx.manifest_version().await);
    assert_eq!(
        snapshot.inputs,
        engine.table_compaction_snapshot(region_id).unwrap().inputs
    );
    assert_eq!(3, row_count(&engine, region_id).await);
    let mut stale_input = snapshot.clone();
    stale_input.inputs[0].index_version += 1;
    assert_eq!(
        PublicationOutcome::StaleInputs,
        engine
            .publish_table_compaction(region_id, stale_input, vec![output.clone()])
            .await
            .unwrap()
    );
    let mut duplicate = snapshot.clone();
    duplicate.inputs.push(snapshot.inputs[0].clone());
    assert!(
        engine
            .publish_table_compaction(region_id, duplicate, vec![output.clone()])
            .await
            .is_err()
    );
    let mut malformed = snapshot.clone();
    malformed.options = serde_json::json!({ "append_mode": "not-a-bool" });
    let error = engine
        .publish_table_compaction(region_id, malformed, vec![output.clone()])
        .await
        .unwrap_err();
    assert!(matches!(error, crate::error::Error::SerdeJson { .. }));
    assert_eq!(version, region.manifest_ctx.manifest_version().await);
    assert_eq!(
        snapshot.inputs,
        engine.table_compaction_snapshot(region_id).unwrap().inputs
    );
    reopen_region(&engine, region_id, "test".into(), true, Default::default()).await;
    // V1 refreshes the snapshot after restart instead of resuming a Prepared task.
    // The public snapshot contract is JSON, so a serde round trip must still publish.
    let fresh = engine.table_compaction_snapshot(region_id).unwrap();
    let mut fresh: TableCompactionSnapshot =
        serde_json::from_value(serde_json::to_value(&fresh).unwrap()).unwrap();
    fresh.options["append_mode"] = serde_json::json!(true);
    // Writers of older versions leave the decoded size unknown.
    assert!(output.max_row_group_decoded_size > 0);
    let legacy_output = FileMeta {
        max_row_group_decoded_size: 0,
        ..output
    };
    assert_eq!(
        PublicationOutcome::Applied,
        engine
            .publish_table_compaction(region_id, fresh, vec![legacy_output])
            .await
            .unwrap()
    );
    assert_eq!(3, row_count(&engine, region_id).await);
}

/// An output carrying a real index object written by flush is accepted.
#[tokio::test]
async fn test_indexed_output_with_real_index_object_publishes() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new().build_with_index();
    engine
        .handle_request(region_id, RegionRequest::Create(create.clone()))
        .await
        .unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: rows_schema(&create),
            rows: build_rows(0, 3),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    let region = engine.get_region(region_id).unwrap();
    let original = region.version().ssts.levels()[0]
        .files()
        .next()
        .unwrap()
        .meta_ref()
        .clone();
    assert!(original.index_file_size > 0);
    assert!(!original.available_indexes.is_empty());
    assert!(!original.indexes.is_empty());
    let shared = copy_sst(&region, &original, LEVEL_SHARED).await;
    engine
        .edit_region(
            region_id,
            RegionEdit {
                files_to_add: vec![shared],
                files_to_remove: vec![original],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let snapshot = engine.table_compaction_snapshot(region_id).unwrap();
    let output = copy_sst(&region, &snapshot.inputs[0], 0).await;
    assert!(output.index_file_size > 0);
    assert!(!output.available_indexes.is_empty());
    assert!(!output.indexes.is_empty());
    assert_eq!(
        PublicationOutcome::Applied,
        engine
            .publish_table_compaction(region_id, snapshot, vec![output.clone()])
            .await
            .unwrap()
    );
    let manifest = region.manifest_ctx.manifest().await;
    assert_eq!(
        Some(&output),
        manifest.files.get(&output.file_id).map(AsRef::as_ref)
    );
    assert_eq!(3, row_count(&engine, region_id).await);
}

async fn set_sequence_preservation(engine: &MitoEngine, region_id: RegionId, enabled: bool) {
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::SetRegionOptions {
                    options: vec![SetRegionOption::PreserveRowSequence(enabled)],
                },
            }),
        )
        .await
        .unwrap();
}

async fn seed_sequence_inputs(engine: &MitoEngine, region_id: RegionId, mixed: bool) {
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option(
            "preserve_row_sequence",
            if mixed { "false" } else { "true" },
        )
        .build();
    engine
        .handle_request(region_id, RegionRequest::Create(create.clone()))
        .await
        .unwrap();
    let flush_rows = async |start, end| {
        put_rows(
            engine,
            region_id,
            Rows {
                schema: rows_schema(&create),
                rows: build_rows(start, end),
            },
        )
        .await;
        flush_region(engine, region_id, None).await;
    };
    if mixed {
        flush_rows(0, 5).await;
        set_sequence_preservation(engine, region_id, true).await;
        flush_rows(5, 10).await;
    } else {
        flush_rows(0, 3).await;
    }
    let region = engine.get_region(region_id).unwrap();
    let originals: Vec<_> = region.version().ssts.levels()[0]
        .files()
        .map(|file| file.meta_ref().clone())
        .collect();
    // A generic import clears the trust marker. Keep both the marker and the flush sequence.
    let mut shared = Vec::new();
    for original in &originals {
        shared.push(copy_sst(&region, original, LEVEL_SHARED).await);
    }
    let edit = RegionEdit {
        files_to_add: shared,
        files_to_remove: originals,
        ..Default::default()
    };
    region
        .manifest_ctx
        .update_manifest_for_compaction(RegionMetaActionList::with_action(RegionMetaAction::Edit(
            edit.clone(),
        )))
        .await
        .unwrap();
    region
        .version_control
        .apply_edit(Some(edit), &[], region.file_purger.clone());
}

#[tokio::test]
async fn test_preserve_row_sequence_option_drives_output_admission() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    seed_sequence_inputs(&engine, region_id, false).await;
    let region = engine.get_region(region_id).unwrap();
    let snapshot = engine.table_compaction_snapshot(region_id).unwrap();
    assert_eq!(
        Some(true),
        snapshot.options["preserve_row_sequence"].as_bool()
    );
    let output = copy_sst(&region, &snapshot.inputs[0], 0).await;
    assert!(output.preserve_row_sequence);
    let untrusted = FileMeta {
        preserve_row_sequence: false,
        ..output.clone()
    };
    let version = region.manifest_ctx.manifest_version().await;
    let error = engine
        .publish_table_compaction(region_id, snapshot.clone(), vec![untrusted])
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        crate::error::Error::EditRegion { source, .. }
            if matches!(source.as_ref(), crate::error::Error::InvalidRequest { reason, .. }
                if reason == "Invalid region-local compaction output")
    ));
    assert_eq!(version, region.manifest_ctx.manifest_version().await);
    assert_eq!(
        snapshot.inputs,
        engine.table_compaction_snapshot(region_id).unwrap().inputs
    );
    assert_eq!(
        PublicationOutcome::Applied,
        engine
            .publish_table_compaction(region_id, snapshot, vec![output.clone()])
            .await
            .unwrap()
    );
    let manifest = region.manifest_ctx.manifest().await;
    assert_eq!(
        Some(&output),
        manifest.files.get(&output.file_id).map(AsRef::as_ref)
    );
    assert_eq!(3, row_count(&engine, region_id).await);
}

#[rstest::rstest]
#[case::fresh(false, false)]
#[case::mixed(false, true)]
#[case::replay(true, false)]
#[case::mixed_replay(true, true)]
#[tokio::test]
async fn test_publication_after_enabling_sequence_preservation(
    #[case] replay: bool,
    #[case] mixed: bool,
) {
    use store_api::storage::ScanRequest;

    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    seed_sequence_inputs(&engine, region_id, mixed).await;
    let region = engine.get_region(region_id).unwrap();
    set_sequence_preservation(&engine, region_id, false).await;
    let snapshot = engine.table_compaction_snapshot(region_id).unwrap();
    let max_sequence = snapshot
        .inputs
        .iter()
        .map(|file| file.sequence.unwrap())
        .max()
        .unwrap();
    let mut outputs = Vec::new();
    for input in &snapshot.inputs {
        let mut output = copy_sst(&region, input, 0).await;
        output.preserve_row_sequence = false;
        output.sequence = Some(max_sequence);
        outputs.push(output);
    }
    let publish = || engine.publish_table_compaction(region_id, snapshot.clone(), outputs.clone());
    if replay {
        assert_eq!(PublicationOutcome::Applied, publish().await.unwrap());
    }
    set_sequence_preservation(&engine, region_id, true).await;
    let version = region.manifest_ctx.manifest_version().await;
    if replay {
        assert_eq!(PublicationOutcome::Applied, publish().await.unwrap());
    } else {
        let scan = async || {
            let stream = engine
                .scan_to_stream(
                    region_id,
                    ScanRequest {
                        exact_sequence_range: true,
                        memtable_min_sequence: Some(if mixed { 5 } else { 0 }),
                        memtable_max_sequence: Some(max_sequence.get()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            RecordBatches::try_collect(stream).await.unwrap()
        };
        let before = scan().await;
        assert_eq!(
            if mixed { 5 } else { 3 },
            before.iter().map(|batch| batch.num_rows()).sum::<usize>()
        );
        assert_eq!(PublicationOutcome::StaleInputs, publish().await.unwrap());

        // A stale job must be told to replan even if its output object is gone.
        let access = &region.access_layer;
        let path =
            location::sst_file_path(access.table_dir(), outputs[0].file_id(), access.path_type());
        access.object_store().delete(&path).await.unwrap();
        assert_eq!(PublicationOutcome::StaleInputs, publish().await.unwrap());
        assert_eq!(
            before.pretty_print().unwrap(),
            scan().await.pretty_print().unwrap()
        );
    }
    assert_eq!(version, region.manifest_ctx.manifest_version().await);
}

#[tokio::test]
async fn test_empty_target_replacement_preserves_other_shared_reference() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let source = RegionId::new(1, 1);
    let target = RegionId::new(1, 2);
    let (source_snapshot, _) = seed(&engine, source).await;
    let expr =
        partition::expr::col("tag_0").eq(datatypes::value::Value::String("not-in-source".into()));
    let create = CreateRequestBuilder::new()
        .partition_expr_json(Some(expr.as_json_str().unwrap()))
        .build();
    engine
        .handle_request(target, RegionRequest::Create(create))
        .await
        .unwrap();
    let copy = store_api::region_engine::MitoCopyRegionFromRequest {
        source_region_id: source,
        parallelism: 1,
    };
    engine.copy_region_from(target, copy.clone()).await.unwrap();
    engine.copy_region_from(target, copy).await.unwrap();
    let snapshot = engine.table_compaction_snapshot(target).unwrap();
    assert_eq!(1, snapshot.inputs.len());
    assert_eq!(
        source_snapshot.inputs[0].file_id(),
        snapshot.inputs[0].file_id()
    );
    let region = engine.get_region(target).unwrap();
    assert_eq!(1, region.version_control.current().last_sequence);
    assert_eq!(0, row_count(&engine, target).await);
    assert_eq!(
        PublicationOutcome::Applied,
        engine
            .publish_table_compaction(target, snapshot.clone(), vec![])
            .await
            .unwrap()
    );
    assert_eq!(
        PublicationOutcome::StaleInputs,
        engine
            .publish_table_compaction(target, snapshot, vec![])
            .await
            .unwrap()
    );
    assert_eq!(1, region.version_control.current().last_sequence);
    assert_eq!(0, row_count(&engine, target).await);
    assert_eq!(3, row_count(&engine, source).await);
}

#[tokio::test]
async fn test_snapshot_during_edit_and_alter() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    let (expected, _) = seed(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    region.set_editing(RegionLeaderState::Writable).unwrap();
    assert_eq!(
        expected.inputs,
        engine.table_compaction_snapshot(region_id).unwrap().inputs
    );
    region.switch_state_to_writable(RegionLeaderState::Editing);

    region.set_altering().unwrap();
    assert_eq!(
        expected.inputs,
        engine.table_compaction_snapshot(region_id).unwrap().inputs
    );
    region.switch_state_to_writable(RegionLeaderState::Altering);
}

#[tokio::test]
async fn test_staging_rejects_publication_without_changing_files() {
    use store_api::region_request::{EnterStagingRequest, StagingPartitionDirective};
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    let (snapshot, output) = seed(&engine, region_id).await;
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                partition_directive: StagingPartitionDirective::RejectAllWrites,
            }),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = region.manifest_ctx.manifest_version().await;
    assert!(
        engine
            .publish_table_compaction(region_id, snapshot, vec![output])
            .await
            .is_err()
    );
    assert!(region.is_staging());
    region.set_editing(RegionLeaderState::Staging).unwrap();
    assert!(matches!(
        engine.table_compaction_snapshot(region_id),
        Err(Error::RegionBusy { .. })
    ));
    region.switch_state_to_staging(RegionLeaderState::Editing);
    assert_eq!(version, region.manifest_ctx.manifest_version().await);
    assert_eq!(
        1,
        region.version().ssts.levels()[SHARED_LEVEL_SLOT]
            .files
            .len()
    );
}

#[rstest::rstest]
#[case::before_persist(false)]
#[case::lost_ack(true)]
#[tokio::test]
async fn test_uncertain_write_recovers_files_before_retry(#[case] persisted: bool) {
    use object_store::layers::mock::{
        Buffer, Error, ErrorKind, Metadata, MockLayerBuilder, Result, oio,
    };
    struct FailManifestWrite {
        inner: oio::Writer,
        pending: Vec<Buffer>,
        armed: Arc<AtomicBool>,
        persisted: bool,
    }
    impl oio::Write for FailManifestWrite {
        async fn write(&mut self, bytes: Buffer) -> Result<()> {
            // Buffer at the I/O boundary so the pre-persist case never depends
            // on whether the backing filesystem supports aborting a writer.
            self.pending.push(bytes);
            Ok(())
        }
        async fn close(&mut self) -> Result<Metadata> {
            let fail = self.armed.swap(false, Ordering::SeqCst);
            if fail && !self.persisted {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "injected failure before persistence",
                ));
            }
            for bytes in self.pending.drain(..) {
                self.inner.write(bytes).await?;
            }
            let metadata = self.inner.close().await?;
            if fail {
                Err(Error::new(
                    ErrorKind::Unexpected,
                    "lost manifest acknowledgement",
                ))
            } else {
                Ok(metadata)
            }
        }
        async fn abort(&mut self) -> Result<()> {
            self.inner.abort().await
        }
    }
    let armed = Arc::new(AtomicBool::new(false));
    let fault = armed.clone();
    let layer = MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _, inner| {
            if path.contains("/manifest/") {
                Box::new(FailManifestWrite {
                    inner,
                    pending: Vec::new(),
                    armed: fault.clone(),
                    persisted,
                }) as oio::Writer
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    let (snapshot, output) = seed(&engine, region_id).await;
    let access = engine.get_region(region_id).unwrap().access_layer.clone();
    armed.store(true, Ordering::SeqCst);
    assert!(
        engine
            .publish_table_compaction(region_id, snapshot.clone(), vec![output.clone()])
            .await
            .is_err()
    );
    assert!(!armed.load(Ordering::SeqCst));
    assert!(engine.get_region(region_id).is_none());
    let path = location::sst_file_path(access.table_dir(), output.file_id(), access.path_type());
    assert!(access.object_store().exists(&path).await.unwrap());
    reopen_region(&engine, region_id, "test".into(), true, Default::default()).await;
    let fresh = engine.table_compaction_snapshot(region_id).unwrap();
    assert_eq!(!persisted, !fresh.inputs.is_empty());
    let region = engine.get_region(region_id).unwrap();
    let version = region.manifest_ctx.manifest_version().await;
    assert_eq!(
        PublicationOutcome::Applied,
        engine
            .publish_table_compaction(region_id, snapshot, vec![output])
            .await
            .unwrap()
    );
    assert_eq!(
        version + u64::from(!persisted),
        region.manifest_ctx.manifest_version().await
    );
    assert_eq!(3, row_count(&engine, region_id).await);
}

#[derive(Debug)]
struct PublicationBarrier {
    after_commit: bool,
    armed: AtomicBool,
    entered: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

impl PublicationBarrier {
    async fn pause(&self) {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
    }
}

#[async_trait::async_trait]
impl RegionHook for PublicationBarrier {
    async fn on_sst_files_verified(
        &self,
        _: RegionId,
        _: &store_api::metadata::RegionMetadataRef,
        _: &[VerifiedSstFileInfo<'_>],
    ) {
        if !self.after_commit {
            self.pause().await;
        }
    }
    async fn on_manifest_updated(
        &self,
        _: RegionId,
        actions: &RegionMetaActionList,
        _: store_api::ManifestVersion,
    ) {
        if self.after_commit && actions.actions.iter().any(|action| matches!(action,
            RegionMetaAction::Edit(edit) if edit.files_to_remove.iter().any(|file| file.level == LEVEL_SHARED))) {
            self.pause().await;
        }
    }
}

#[rstest::rstest]
#[case::verification(false)]
#[case::completion(true)]
#[tokio::test]
async fn test_close_reopen_fences_old_publication(#[case] after_commit: bool) {
    let hook = Arc::new(PublicationBarrier {
        after_commit,
        armed: AtomicBool::new(false),
        entered: Default::default(),
        resume: Default::default(),
    });
    let plugins = Plugins::new();
    plugins.insert(hook.clone() as RegionHookRef);
    let mut env = TestEnv::new().await;
    let engine = env.create_engine_with_plugins(config(), plugins).await;
    let region_id = RegionId::new(1, 1);
    let (snapshot, output) = seed(&engine, region_id).await;
    hook.armed.store(true, Ordering::SeqCst);
    let (late, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(
            engine.publish_table_compaction(region_id, snapshot.clone(), vec![output.clone()]),
            async {
                hook.entered.notified().await;
                reopen_region(&engine, region_id, "test".into(), true, Default::default()).await;
                engine
                    .handle_request(
                        region_id,
                        RegionRequest::Truncate(RegionTruncateRequest::All),
                    )
                    .await
                    .unwrap();
                hook.resume.notify_one();
            }
        )
    })
    .await
    .unwrap();
    assert!(late.is_err());
    let region = engine.get_region(region_id).unwrap();
    assert!(region.manifest_ctx.manifest().await.files.is_empty());
    assert!(
        region
            .version()
            .ssts
            .levels()
            .iter()
            .all(|level| level.files.is_empty())
    );
    assert_eq!(
        PublicationOutcome::StaleInputs,
        engine
            .publish_table_compaction(region_id, snapshot, vec![output])
            .await
            .unwrap()
    );
    assert_eq!(0, row_count(&engine, region_id).await);
}

/// Records one notification per verification, keeping verified footers only as
/// weak references, and checks those references again when the publication's
/// manifest update is announced. `on_manifest_updated` runs after the commit, so
/// this catches footers retained across it; it does not claim the hook fires
/// before the commit. Nothing else in the test keeps the footers alive.
#[derive(Debug, Default)]
struct VerificationRecorder {
    verified_files: AtomicUsize,
    notifications: AtomicUsize,
    manifest_updates: AtomicUsize,
    released_by_commit: AtomicBool,
    footers: std::sync::Mutex<Vec<Weak<ParquetMetaData>>>,
}

#[async_trait::async_trait]
impl RegionHook for VerificationRecorder {
    async fn on_sst_files_verified(
        &self,
        _: RegionId,
        _: &store_api::metadata::RegionMetadataRef,
        files: &[VerifiedSstFileInfo<'_>],
    ) {
        let mut footers = self.footers.lock().unwrap();
        footers.extend(files.iter().map(|file| Arc::downgrade(file.footer)));
        self.verified_files.fetch_add(files.len(), Ordering::SeqCst);
        self.notifications.fetch_add(1, Ordering::SeqCst);
    }

    async fn on_manifest_updated(
        &self,
        _: RegionId,
        actions: &RegionMetaActionList,
        _: store_api::ManifestVersion,
    ) {
        let is_compaction = actions.actions.iter().any(|action| matches!(action,
            RegionMetaAction::Edit(edit) if edit.files_to_remove.iter().any(|file| file.level == LEVEL_SHARED)));
        if !is_compaction {
            return;
        }
        let footers = self.footers.lock().unwrap();
        self.released_by_commit.store(
            !footers.is_empty() && footers.iter().all(|footer| footer.upgrade().is_none()),
            Ordering::SeqCst,
        );
        self.manifest_updates.fetch_add(1, Ordering::SeqCst);
    }
}

#[rstest::rstest]
#[case::without_hook(false)]
#[case::with_hook(true)]
#[tokio::test]
async fn test_multiple_outputs_verify_notify_once_and_release_footers(#[case] with_hook: bool) {
    let recorder = Arc::new(VerificationRecorder::default());
    let mut env = TestEnv::new().await;
    let engine = if with_hook {
        let plugins = Plugins::new();
        plugins.insert(recorder.clone() as RegionHookRef);
        env.create_engine_with_plugins(config(), plugins).await
    } else {
        env.create_engine(config()).await
    };
    let region_id = RegionId::new(1, 1);
    let (snapshot, outputs) =
        seed_shared_inputs(&engine, region_id, &[(0, 3), (3, 6)], false).await;
    let publish = || engine.publish_table_compaction(region_id, snapshot.clone(), outputs.clone());
    assert_eq!(PublicationOutcome::Applied, publish().await.unwrap());
    let region = engine.get_region(region_id).unwrap();
    let installed = region.version();
    assert_eq!(PublicationOutcome::Applied, publish().await.unwrap());
    assert!(Arc::ptr_eq(&installed, &region.version()));
    let expected_notifications = usize::from(with_hook);
    assert_eq!(
        expected_notifications * outputs.len(),
        recorder.verified_files.load(Ordering::SeqCst)
    );
    assert_eq!(
        expected_notifications,
        recorder.notifications.load(Ordering::SeqCst)
    );
    if with_hook {
        assert_eq!(1, recorder.manifest_updates.load(Ordering::SeqCst));
        assert!(recorder.released_by_commit.load(Ordering::SeqCst));
        assert!(
            recorder
                .footers
                .lock()
                .unwrap()
                .iter()
                .all(|footer| footer.upgrade().is_none())
        );
    } else {
        assert_eq!(0, recorder.manifest_updates.load(Ordering::SeqCst));
    }
    let manifest = region.manifest_ctx.manifest().await;
    assert_eq!(outputs.len(), manifest.files.len());
    for output in &outputs {
        assert_eq!(
            Some(output),
            manifest.files.get(&output.file_id).map(AsRef::as_ref)
        );
    }
    assert_eq!(6, row_count(&engine, region_id).await);
}

#[tokio::test]
async fn test_failed_verification_does_not_notify_hook() {
    let recorder = Arc::new(VerificationRecorder::default());
    let plugins = Plugins::new();
    plugins.insert(recorder.clone() as RegionHookRef);
    let mut env = TestEnv::new().await;
    let engine = env.create_engine_with_plugins(config(), plugins).await;
    let region_id = RegionId::new(1, 1);
    let (snapshot, outputs) =
        seed_shared_inputs(&engine, region_id, &[(0, 3), (3, 6)], false).await;
    let region = engine.get_region(region_id).unwrap();
    let version = region.manifest_ctx.manifest_version().await;
    let invalid = FileMeta {
        file_size: outputs[1].file_size + 1,
        ..outputs[1].clone()
    };
    let error = engine
        .publish_table_compaction(
            region_id,
            snapshot.clone(),
            vec![outputs[0].clone(), invalid],
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        crate::error::Error::EditRegion { source, .. }
            if matches!(source.as_ref(), crate::error::Error::InvalidRequest { reason, .. }
                if reason == "Output SST size mismatch")
    ));
    assert_eq!(0, recorder.verified_files.load(Ordering::SeqCst));
    assert_eq!(0, recorder.notifications.load(Ordering::SeqCst));
    assert_eq!(version, region.manifest_ctx.manifest_version().await);
    assert_eq!(
        snapshot.inputs,
        engine.table_compaction_snapshot(region_id).unwrap().inputs
    );
    assert_eq!(6, row_count(&engine, region_id).await);
}

#[tokio::test]
async fn test_table_compaction_publication_after_nullable_tag_added() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(sparse_metric_create_request("flat")),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let key = new_sparse_primary_key(&["old"], &region.metadata(), 42, 7);
    engine
        .handle_request(region_id, sparse_metric_put(key, 1000, Some(1.0)))
        .await
        .unwrap();
    flush_region(&engine, region_id, None).await;
    let (snapshot, outputs) = promote_flushed_files(&engine, region_id, 1, false).await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Alter(RegionAlterRequest {
                kind: AlterKind::AddColumns {
                    columns: vec![AddColumn {
                        column_metadata: ColumnMetadata {
                            column_schema: ColumnSchema::new(
                                "new_tag",
                                ConcreteDataType::string_datatype(),
                                true,
                            ),
                            semantic_type: SemanticType::Tag,
                            column_id: 3,
                        },
                        location: None,
                    }],
                },
            }),
        )
        .await
        .unwrap();
    // The second publication models a lost acknowledgement after installing the output.
    for _ in 0..2 {
        assert_eq!(
            PublicationOutcome::Applied,
            engine
                .publish_table_compaction(region_id, snapshot.clone(), outputs.clone())
                .await
                .unwrap()
        );
    }
    let batches = RecordBatches::try_collect(
        engine
            .scan_to_stream(region_id, Default::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        1,
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>()
    );
    for batch in batches.iter() {
        let tag = batch.column_by_name("new_tag").unwrap();
        assert_eq!(tag.len(), tag.null_count());
    }
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_publication_after_drop_field_and_option_changes() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    let (snapshot, output) = seed(&engine, region_id).await;
    let alter =
        |kind| engine.handle_request(region_id, RegionRequest::Alter(RegionAlterRequest { kind }));
    alter(AlterKind::DropColumns {
        names: vec!["field_0".into()],
    })
    .await
    .unwrap();
    alter(AlterKind::SetRegionOptions {
        options: vec![SetRegionOption::CompactionOutputParallelism(Some(2))],
    })
    .await
    .unwrap();

    let scan = || async {
        RecordBatches::try_collect(
            engine
                .scan_to_stream(region_id, Default::default())
                .await
                .unwrap(),
        )
        .await
        .unwrap()
    };
    let before = scan().await;
    assert_eq!(
        3,
        before.iter().map(|batch| batch.num_rows()).sum::<usize>()
    );
    assert!(
        before
            .iter()
            .all(|batch| batch.column_by_name("field_0").is_none())
    );
    let publish =
        || engine.publish_table_compaction(region_id, snapshot.clone(), vec![output.clone()]);
    assert_eq!(PublicationOutcome::Applied, publish().await.unwrap());
    alter(AlterKind::UnsetRegionOptions {
        keys: vec![UnsetRegionOption::CompactionOutputParallelism],
    })
    .await
    .unwrap();
    assert_eq!(PublicationOutcome::Applied, publish().await.unwrap());
    assert_eq!(
        before.pretty_print().unwrap(),
        scan().await.pretty_print().unwrap()
    );

    let mut changed = (*snapshot.metadata).clone();
    changed.set_partition_expr(Some("changed".into()));
    assert!(!is_table_compaction_metadata_compatible(
        &snapshot.metadata,
        &changed
    ));
    let mut stale = snapshot;
    stale.metadata = Arc::new(changed);
    assert_eq!(
        PublicationOutcome::StaleInputs,
        engine
            .publish_table_compaction(region_id, stale, vec![output])
            .await
            .unwrap()
    );
    engine.stop().await.unwrap();
}

/// Publication keeps an unknown statement unknown: an unproved inventory still
/// publishes without a claim, and no replay can turn that into one.
#[tokio::test]
async fn test_unknown_row_sequence_provenance_is_never_promoted() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(config()).await;
    let region_id = RegionId::new(1, 1);
    let (snapshot, output) = seed(&engine, region_id).await;
    assert_eq!(None, output.physical_row_sequence_proof());
    assert!(!snapshot.inputs[0].has_original_row_sequences());

    assert_eq!(
        PublicationOutcome::Applied,
        engine
            .publish_table_compaction(region_id, snapshot.clone(), vec![output.clone()])
            .await
            .unwrap()
    );
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(
        None,
        region.manifest_ctx.manifest().await.files[&output.file_id].physical_row_sequence_proof()
    );
    assert_eq!(
        PublicationOutcome::Applied,
        engine
            .publish_table_compaction(region_id, snapshot.clone(), vec![output.clone()])
            .await
            .unwrap()
    );
    assert_eq!(
        None,
        region.manifest_ctx.manifest().await.files[&output.file_id].physical_row_sequence_proof()
    );

    let forged = FileMeta {
        row_sequence_provenance: Some(RowSequenceProvenance::original(region_id, output.file_id)),
        ..output.clone()
    };
    assert_eq!(
        PublicationOutcome::StaleInputs,
        engine
            .publish_table_compaction(region_id, snapshot, vec![forged])
            .await
            .unwrap()
    );
    assert_eq!(
        None,
        region.manifest_ctx.manifest().await.files[&output.file_id].physical_row_sequence_proof()
    );
    assert_eq!(3, row_count(&engine, region_id).await);
}

#[cfg(feature = "enterprise")]
mod multi_region_proof {
    use std::collections::{BTreeMap, HashSet};
    use std::num::NonZeroU64;

    use datatypes::arrow::array::UInt64Array;
    use datatypes::value::Value;
    use partition::expr::col;
    use partition::multi_dim::MultiDimPartitionRule;
    use store_api::region_request::RegionCreateRequest;
    use store_api::storage::{CursorShard, ScanRequest};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::cache::CacheManager;
    use crate::compaction::multi_region::{
        MultiRegionCompactionContext, MultiRegionCompactionPlan, MultiRegionTarget, compact_regions,
    };
    use crate::engine::scan_slice_test::{scan_error, scan_row_sequences};
    use crate::region::options::RegionOptions;
    use crate::sst::FormatType;
    use crate::sst::file::{FileHandle, UncommittedSsts};
    use crate::sst::file_purger::NoopFilePurger;

    fn tag_range(start: &str, end: &str) -> String {
        col("tag_0")
            .gt_eq(Value::String(start.into()))
            .and(col("tag_0").lt(Value::String(end.into())))
            .as_json_str()
            .unwrap()
    }

    /// Creates an append-only region whose flushes prove the numbering they write.
    async fn create_proving_region(
        engine: &MitoEngine,
        region_id: RegionId,
    ) -> RegionCreateRequest {
        let create = CreateRequestBuilder::new()
            .insert_option("append_mode", "true")
            .insert_option("preserve_row_sequence", "true")
            .insert_option("sst_format", "primary_key")
            .build();
        engine
            .handle_request(region_id, RegionRequest::Create(create.clone()))
            .await
            .unwrap();
        create
    }

    /// Writes `rows` and flushes them, returning the file whose bytes state the
    /// flush's own numbering.
    async fn flush_proving_rows(
        engine: &MitoEngine,
        region_id: RegionId,
        create: &RegionCreateRequest,
        rows: (usize, usize),
    ) -> FileMeta {
        flush_rows(engine, region_id, create, build_rows(rows.0, rows.1)).await
    }

    /// Writes exactly `rows` and flushes them, returning the file that carries them.
    async fn flush_rows(
        engine: &MitoEngine,
        region_id: RegionId,
        create: &RegionCreateRequest,
        rows: Vec<api::v1::Row>,
    ) -> FileMeta {
        put_rows(
            engine,
            region_id,
            Rows {
                schema: rows_schema(create),
                rows,
            },
        )
        .await;
        flush_region(engine, region_id, None).await;
        let file = engine
            .get_region(region_id)
            .unwrap()
            .version()
            .ssts
            .levels()[0]
            .files()
            .next()
            .unwrap()
            .meta_ref()
            .clone();
        assert!(
            file.has_original_row_sequences(),
            "a preserving flush proves the numbering its bytes carry"
        );
        file
    }

    /// Moves `file` to the shared level without moving its bytes, so the handle
    /// keeps the statement the flush wrote.
    async fn share_file(engine: &MitoEngine, region_id: RegionId, file: FileMeta) {
        engine
            .edit_region(
                region_id,
                RegionEdit {
                    files_to_add: vec![FileMeta {
                        level: LEVEL_SHARED,
                        ..file
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }

    /// Adopts a shared reference to a foreign file, retaining its source's proof.
    async fn adopt_foreign_file(engine: &MitoEngine, region_id: RegionId, file: FileMeta) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let request = RegionEditRequest::new(
            region_id,
            RegionEdit {
                files_to_add: vec![FileMeta {
                    level: LEVEL_SHARED,
                    ..file
                }],
                ..Default::default()
            },
            false,
            tx,
        )
        .for_copy_region();
        engine
            .inner
            .workers
            .submit_to_worker(region_id, WorkerRequest::EditRegion(request))
            .await
            .unwrap();
        rx.await.unwrap().unwrap();
    }

    fn compaction_context(
        engine: &MitoEngine,
        region: &MitoRegionRef,
    ) -> MultiRegionCompactionContext {
        let access = region.access_layer.clone();
        MultiRegionCompactionContext {
            index_kind_provider: None,
            access_layer: access.clone(),
            cache: Arc::new(CacheManager::default()),
            config: engine.inner.config.clone(),
            protection: Arc::new(UncommittedSsts::new(region.region_id, access, None)),
            cancellation: CancellationToken::new(),
        }
    }

    /// Routes every selected source to `creator` and `foreign`, re-basing each
    /// source at the target's own sequence domain.
    fn routing_plan(
        snapshot: &TableCompactionSnapshot,
        creator: RegionId,
        foreign: RegionId,
        creator_expr: &str,
        foreign_expr: &str,
    ) -> MultiRegionCompactionPlan {
        let mut targets = BTreeMap::new();
        for (id, rebase) in [(creator, false), (foreign, true)] {
            let mut metadata = (*snapshot.metadata).clone();
            metadata.region_id = id;
            let inputs = snapshot
                .inputs
                .iter()
                .cloned()
                .map(|mut input| {
                    if rebase {
                        input.sequence = NonZeroU64::new(100 + id.region_sequence() as u64);
                    }
                    (input.file_id(), input)
                })
                .collect();
            targets.insert(
                id,
                MultiRegionTarget {
                    metadata: Arc::new(metadata),
                    options: RegionOptions {
                        append_mode: true,
                        preserve_row_sequence: true,
                        sst_format: Some(FormatType::PrimaryKey),
                        ..Default::default()
                    },
                    inputs,
                },
            );
        }
        let exprs = [creator_expr, foreign_expr]
            .into_iter()
            .map(|expr| {
                crate::region::parse_partition_expr(Some(expr))
                    .unwrap()
                    .unwrap()
            })
            .collect();
        let partition_rule = Arc::new(
            MultiDimPartitionRule::try_new(
                vec!["tag_0".into()],
                vec![creator.region_sequence(), foreign.region_sequence()],
                exprs,
                false,
            )
            .unwrap(),
        );
        MultiRegionCompactionPlan {
            partition_rule,
            sources: snapshot.inputs.clone(),
            targets,
            memory_limit: 192 * 1024 * 1024,
            max_output_file_size: 1024 * 1024,
            window_start: 0,
            window_seconds: 3600,
        }
    }

    /// The writer keeps a positively proved flush's own numbers for the allocating
    /// target, and publication hands that statement to the reopened region.
    #[tokio::test]
    async fn test_creator_output_publishes_original_row_sequences() {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(config()).await;
        let creator = RegionId::new(1, 1);
        let foreign = RegionId::new(1, 2);
        let creator_expr = tag_range("0", "2");
        let foreign_expr = tag_range("2", "9");
        let create = create_proving_region(&engine, creator).await;
        let flushed = flush_proving_rows(&engine, creator, &create, (0, 3)).await;
        share_file(&engine, creator, flushed.clone()).await;

        let snapshot = engine.table_compaction_snapshot(creator).unwrap();
        assert_eq!(1, snapshot.inputs.len());
        assert_eq!(flushed.file_id, snapshot.inputs[0].file_id);
        assert!(snapshot.inputs[0].has_original_row_sequences());

        let plan = routing_plan(&snapshot, creator, foreign, &creator_expr, &foreign_expr);
        let region = engine.get_region(creator).unwrap();
        let output = compact_regions(plan, compaction_context(&engine, &region))
            .await
            .unwrap();

        let creator_files = &output.files[&creator];
        assert_eq!(1, creator_files.len());
        let proved = &creator_files[0];
        assert_eq!(
            Some(RowSequenceProvenance::original(creator, proved.file_id)),
            proved.row_sequence_provenance
        );
        assert!(proved.has_original_row_sequences());
        assert!(!output.files[&foreign].is_empty());
        for file in &output.files[&foreign] {
            assert!(!file.has_original_row_sequences());
            assert_eq!(
                Some(RowSequenceProvenance::substituted_up_to(
                    foreign,
                    file.file_id,
                    100 + foreign.region_sequence() as u64,
                )),
                file.physical_row_sequence_proof(),
                "the foreign target replaces every row at its own barrier"
            );
            assert_eq!(
                NonZeroU64::new(100 + foreign.region_sequence() as u64),
                file.sequence,
                "the foreign target re-bases its rows at its own barrier"
            );
        }

        assert_eq!(
            PublicationOutcome::Applied,
            engine
                .publish_table_compaction(creator, snapshot, creator_files.clone())
                .await
                .unwrap()
        );
        assert_eq!(
            Some(RowSequenceProvenance::original(creator, proved.file_id)),
            region.manifest_ctx.manifest().await.files[&proved.file_id].row_sequence_provenance
        );

        reopen_region(
            &engine,
            creator,
            "test".into(),
            true,
            create.options.clone(),
        )
        .await;
        let reopened = engine.get_region(creator).unwrap();
        assert!(
            reopened.manifest_ctx.manifest().await.files[&proved.file_id]
                .has_original_row_sequences()
        );
        let rows = scan_row_sequences(
            &engine,
            creator,
            ScanRequest {
                exact_sequence_range: true,
                read_row_sequence: true,
                memtable_min_sequence: Some(0),
                memtable_max_sequence: Some(3),
                creator_cursor_shards: Some(Arc::new(BTreeMap::from([(
                    creator.as_u64(),
                    vec![CursorShard::whole_domain(0)],
                )]))),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(
            vec![(0, 1), (1_000, 2)],
            rows,
            "the published output is bounded by the numbers its allocator assigned"
        );
    }

    /// A foreign input's rows reach the creator target at its barrier, so its output states
    /// the cut those rows were replaced at, never `Original`, and publication rejects an
    /// `Original` claim.
    #[tokio::test]
    async fn test_foreign_barrier_output_cannot_claim_original_row_sequences() {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(config()).await;
        let creator = RegionId::new(1, 1);
        let foreign = RegionId::new(1, 2);
        let creator_expr = tag_range("0", "2");
        let foreign_expr = tag_range("2", "9");
        let creator_create = create_proving_region(&engine, creator).await;
        let creator_file = flush_proving_rows(&engine, creator, &creator_create, (0, 3)).await;
        share_file(&engine, creator, creator_file).await;
        let foreign_create = create_proving_region(&engine, foreign).await;
        let foreign_file = flush_proving_rows(&engine, foreign, &foreign_create, (0, 3)).await;
        adopt_foreign_file(&engine, creator, foreign_file).await;

        let snapshot = engine.table_compaction_snapshot(creator).unwrap();
        assert_eq!(2, snapshot.inputs.len());
        assert!(
            snapshot
                .inputs
                .iter()
                .all(FileMeta::has_original_row_sequences)
        );
        assert!(
            snapshot
                .inputs
                .iter()
                .any(|input| input.region_id == foreign)
        );

        let plan = routing_plan(&snapshot, creator, foreign, &creator_expr, &foreign_expr);
        let region = engine.get_region(creator).unwrap();
        let version = region.manifest_ctx.manifest_version().await;
        let output = compact_regions(plan, compaction_context(&engine, &region))
            .await
            .unwrap();

        // The foreign input's own bound is the constant the routing replaced its rows with.
        let replaced_at = snapshot
            .inputs
            .iter()
            .find(|input| input.region_id == foreign)
            .and_then(|input| input.sequence)
            .unwrap()
            .get();
        let creator_files = &output.files[&creator];
        assert!(!creator_files.is_empty());
        for file in creator_files {
            assert!(!file.has_original_row_sequences());
            assert_eq!(
                Some(RowSequenceProvenance::substituted_up_to(
                    creator,
                    file.file_id,
                    replaced_at,
                )),
                file.physical_row_sequence_proof(),
                "the foreign rows reach this target at the input's own bound"
            );
        }

        let forged = creator_files
            .iter()
            .map(|file| FileMeta {
                row_sequence_provenance: Some(RowSequenceProvenance::original(
                    creator,
                    file.file_id,
                )),
                ..file.clone()
            })
            .collect::<Vec<_>>();
        let error = engine
            .publish_table_compaction(creator, snapshot.clone(), forged)
            .await
            .unwrap_err();
        let source = match error {
            crate::error::Error::EditRegion { source, .. } => source,
            other => panic!("unexpected error: {other}"),
        };
        assert!(
            matches!(source.as_ref(), crate::error::Error::InvalidRequest { reason, .. }
                if reason == "Original row sequences are unprovable for this input inventory"),
            "unexpected error: {source}"
        );
        assert_eq!(version, region.manifest_ctx.manifest_version().await);
        assert_eq!(
            snapshot.inputs,
            engine.table_compaction_snapshot(creator).unwrap().inputs
        );

        assert_eq!(
            PublicationOutcome::Applied,
            engine
                .publish_table_compaction(creator, snapshot, output.files[&creator].clone())
                .await
                .unwrap()
        );
        let manifest = region.manifest_ctx.manifest().await;
        for file in &output.files[&creator] {
            assert_eq!(
                Some(RowSequenceProvenance::substituted_up_to(
                    creator,
                    file.file_id,
                    replaced_at,
                )),
                manifest.files[&file.file_id].physical_row_sequence_proof(),
                "publication installs the cut the inventory accounts for"
            );
        }
        assert_eq!(4, row_count(&engine, creator).await);
    }

    /// A target's selected inputs bound it whether or not they contribute a row: a selected
    /// foreign file writes its rows for the other target, and routing cannot attribute an object's
    /// rows to the input they came from. The creator's objects therefore state the bound their
    /// inputs carry, and the exact read refuses them instead of guessing.
    #[tokio::test]
    async fn test_a_selected_foreign_input_bounds_the_creator_target() {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(config()).await;
        let creator = RegionId::new(1, 1);
        let foreign = RegionId::new(1, 2);
        let creator_expr = tag_range("0", "2");
        let foreign_expr = tag_range("2", "9");
        let creator_create = create_proving_region(&engine, creator).await;
        let creator_file = flush_proving_rows(&engine, creator, &creator_create, (0, 3)).await;
        share_file(&engine, creator, creator_file).await;
        let foreign_create = create_proving_region(&engine, foreign).await;
        // Only tags 2, 3 and 4, all of which the foreign target admits.
        let foreign_file = flush_proving_rows(&engine, foreign, &foreign_create, (2, 5)).await;
        adopt_foreign_file(&engine, creator, foreign_file).await;

        let snapshot = engine.table_compaction_snapshot(creator).unwrap();
        assert_eq!(2, snapshot.inputs.len());
        let barrier = snapshot
            .inputs
            .iter()
            .find(|file| file.region_id == foreign)
            .and_then(|file| file.sequence)
            .expect("an adopted file states the barrier it was admitted at")
            .get();
        let plan = routing_plan(&snapshot, creator, foreign, &creator_expr, &foreign_expr);
        let region = engine.get_region(creator).unwrap();
        let output = compact_regions(plan, compaction_context(&engine, &region))
            .await
            .unwrap();

        let creator_files = &output.files[&creator];
        assert_eq!(
            2,
            creator_files.iter().map(|file| file.num_rows).sum::<u64>()
        );
        for file in creator_files {
            assert_eq!(
                Some(RowSequenceProvenance::substituted_up_to(
                    creator,
                    file.file_id,
                    barrier
                )),
                file.physical_row_sequence_proof(),
                "a selected foreign input bounds every object of the target it was selected for"
            );
            assert!(!file.has_original_row_sequences());
        }

        assert_eq!(
            PublicationOutcome::Applied,
            engine
                .publish_table_compaction(creator, snapshot, creator_files.clone())
                .await
                .unwrap()
        );
        let manifest = region.manifest_ctx.manifest().await;
        for file in creator_files {
            assert_eq!(
                Some(RowSequenceProvenance::substituted_up_to(
                    creator,
                    file.file_id,
                    barrier
                )),
                manifest.files[&file.file_id].physical_row_sequence_proof(),
                "publication installs the statement the object carries"
            );
        }
        assert_eq!(2, row_count(&engine, creator).await);

        let error = scan_error(
            &engine,
            creator,
            ScanRequest {
                exact_sequence_range: true,
                read_row_sequence: true,
                memtable_min_sequence: Some(0),
                memtable_max_sequence: Some(3),
                creator_cursor_shards: Some(Arc::new(BTreeMap::from([(
                    creator.as_u64(),
                    vec![CursorShard::whole_domain(0)],
                )]))),
                ..Default::default()
            },
        )
        .await;
        assert!(
            matches!(&error, crate::error::Error::SequenceRangeUnsupported { .. }),
            "a bounded output must fail the physical-sequence read: {error}"
        );
    }

    /// The cut the objects state comes from the target's selected inputs, and a hand-made claim
    /// publishes the statement it carries: a wrong one only over-refuses an exact read of the
    /// object, so publication has nothing to reject it against.
    #[tokio::test]
    async fn test_published_cut_comes_from_the_selected_inputs() {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(config()).await;
        let creator = RegionId::new(1, 1);
        let foreign = RegionId::new(1, 2);
        let creator_create = create_proving_region(&engine, creator).await;
        let creator_file = flush_proving_rows(&engine, creator, &creator_create, (0, 3)).await;
        share_file(&engine, creator, creator_file).await;
        let foreign_create = create_proving_region(&engine, foreign).await;
        let foreign_file = flush_proving_rows(&engine, foreign, &foreign_create, (0, 3)).await;
        adopt_foreign_file(&engine, creator, foreign_file).await;

        let snapshot = engine.table_compaction_snapshot(creator).unwrap();
        let plan = routing_plan(
            &snapshot,
            creator,
            foreign,
            &tag_range("0", "2"),
            &tag_range("2", "9"),
        );
        let region = engine.get_region(creator).unwrap();
        let output = compact_regions(plan, compaction_context(&engine, &region))
            .await
            .unwrap();

        let creator_files = &output.files[&creator];
        assert_eq!(1, creator_files.len());
        let cut = match creator_files[0].physical_row_sequence_proof() {
            Some(RowSequenceProvenance::SubstitutedUpTo { cut, .. }) => cut,
            proof => panic!("the replaced foreign rows must bound the creator object: {proof:?}"),
        };
        assert!(cut > 0, "a lowered cut stays representable: {cut}");
        assert_eq!(
            PublicationOutcome::Applied,
            engine
                .publish_table_compaction(creator, snapshot, creator_files.clone())
                .await
                .unwrap()
        );
        let manifest = region.manifest_ctx.manifest().await;
        for file in creator_files {
            assert_eq!(
                Some(RowSequenceProvenance::substituted_up_to(
                    creator,
                    file.file_id,
                    cut
                )),
                manifest.files[&file.file_id].physical_row_sequence_proof(),
                "publication installs the cut the object states"
            );
        }
    }

    /// The published cut is what the exact read refuses: the file states that its own rows may
    /// carry substituted numbers, so no cursor can say which of them a read already consumed, and
    /// the refusal names that file and the window it covers. The ordinary scan still sees every
    /// row. The replaced row sits at 1, below the creator's own 2 and 3.
    #[tokio::test]
    async fn test_published_cut_refuses_the_exact_read() {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(config()).await;
        let creator = RegionId::new(1, 1);
        let foreign = RegionId::new(1, 2);
        let creator_create = create_proving_region(&engine, creator).await;
        let foreign_create = create_proving_region(&engine, foreign).await;
        // The foreign region numbers its single row at 1 in its own domain.
        let foreign_file = flush_proving_rows(&engine, foreign, &foreign_create, (0, 1)).await;
        // Taking the file in is the creator's first admission, so the creator stamps its own
        // barrier 1 on it. That barrier, not the foreign flush's own bound, is the number the
        // routing writes for the foreign row.
        adopt_foreign_file(&engine, creator, foreign_file).await;
        // The creator's own rows are numbered above that barrier: 2 and 3.
        let creator_file = flush_proving_rows(&engine, creator, &creator_create, (1, 3)).await;
        share_file(&engine, creator, creator_file).await;

        let snapshot = engine.table_compaction_snapshot(creator).unwrap();
        let barrier = snapshot
            .inputs
            .iter()
            .find(|file| file.region_id == foreign)
            .and_then(|file| file.sequence)
            .expect("an adopted file states the barrier it was admitted at")
            .get();
        assert_eq!(
            1, barrier,
            "the creator's first admission numbers the adopted row at 1"
        );
        // The creator keeps its own 2 and 3 and replaces the foreign row at 1.
        let plan = routing_plan(
            &snapshot,
            creator,
            foreign,
            &tag_range("0", "3"),
            &tag_range("3", "9"),
        );
        let region = engine.get_region(creator).unwrap();
        let output = compact_regions(plan, compaction_context(&engine, &region))
            .await
            .unwrap();
        let creator_files = &output.files[&creator];
        assert_eq!(1, creator_files.len());
        assert_eq!(
            Some(RowSequenceProvenance::substituted_up_to(
                creator,
                creator_files[0].file_id,
                barrier
            )),
            creator_files[0].physical_row_sequence_proof()
        );
        // The object's own bytes, not its statement, say which rows a cut may cover: the
        // replaced row carries the barrier and the creator's own rows carry 2 and 3.
        let mut stamped = raw_output_sequences(&region, creator_files[0].clone()).await;
        stamped.sort_unstable();
        assert_eq!(
            vec![(0, barrier), (1_000, 2), (2_000, 3)],
            stamped,
            "only the replaced row sits at the barrier; the creator's own rows sit above it"
        );
        assert_eq!(
            PublicationOutcome::Applied,
            engine
                .publish_table_compaction(creator, snapshot, creator_files.clone())
                .await
                .unwrap()
        );

        let err = scan_error(&engine, creator, exact_request(creator)).await;
        let Error::SequenceRangeUnsupported { reason, .. } = &err else {
            panic!("an exact read of the published output must be refused, got {err}");
        };
        assert!(
            reason.contains(&creator_files[0].file_id.to_string()),
            "the refusal names the published file: {reason}"
        );
        assert!(
            reason.contains(&format!(
                "[{:?}, {:?}]",
                creator_files[0].time_range.0, creator_files[0].time_range.1
            )),
            "the refusal names the window the published file covers: {reason}"
        );
        assert_eq!(
            3,
            row_count(&engine, creator).await,
            "an ordinary scan still sees every row"
        );
    }

    /// A rollover splits one target into several objects, and every object states the bound of the
    /// target's inputs: routing cannot attribute an object's rows to the input they came from, so
    /// one replaced row bounds them all and only over-refuses an exact read of a sibling.
    #[tokio::test]
    async fn test_rollover_objects_all_state_the_bound_of_their_inputs() {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(config()).await;
        let creator = RegionId::new(1, 1);
        let foreign = RegionId::new(1, 2);
        let creator_create = create_proving_region(&engine, creator).await;
        let foreign_create = create_proving_region(&engine, foreign).await;
        let foreign_file = flush_proving_rows(&engine, foreign, &foreign_create, (0, 1)).await;
        // Taking the file in is the creator's first admission, so the creator stamps its own
        // barrier 1 on the row it replaces.
        adopt_foreign_file(&engine, creator, foreign_file).await;
        // Two series. The first holds more rows than the largest row group the target writer can
        // buffer (`MAX_ROW_GROUP_SIZE`), so it always completes one and flushes its bytes before
        // the series boundary arrives, which is where the target rolls over.
        let rows = crate::test_util::build_rows_for_key("0", 0, 1200, 0)
            .into_iter()
            .chain(crate::test_util::build_rows_for_key("1", 0, 1, 0))
            .collect::<Vec<_>>();
        let creator_file = flush_rows(&engine, creator, &creator_create, rows).await;
        share_file(&engine, creator, creator_file).await;

        let snapshot = engine.table_compaction_snapshot(creator).unwrap();
        let barrier = snapshot
            .inputs
            .iter()
            .find(|file| file.region_id == foreign)
            .and_then(|file| file.sequence)
            .expect("an adopted file states the barrier it was admitted at")
            .get();
        assert_eq!(
            1, barrier,
            "the creator's first admission numbers the adopted row at 1"
        );
        let mut plan = routing_plan(
            &snapshot,
            creator,
            foreign,
            &tag_range("0", "2"),
            &tag_range("2", "9"),
        );
        // Keep row groups far below the first series, whichever of the two limits the writer
        // settles on, so the bytes it has flushed exceed the 1-byte limit before the boundary.
        for target in plan.targets.values_mut() {
            target.options.max_row_group_row_count = Some(16);
        }
        plan.max_output_file_size = 1;
        let region = engine.get_region(creator).unwrap();
        let output = compact_regions(plan, compaction_context(&engine, &region))
            .await
            .unwrap();

        let creator_files = &output.files[&creator];
        assert!(
            creator_files.len() > 1,
            "the target physically rolls into several SSTs: {}",
            creator_files.len()
        );
        assert_eq!(
            creator_files.len(),
            output.sst_infos[&creator].len(),
            "every object was finalized into its own SST"
        );
        assert_eq!(
            1202,
            creator_files.iter().map(|file| file.num_rows).sum::<u64>(),
            "every routed row is written exactly once"
        );
        let input_ids = snapshot
            .inputs
            .iter()
            .map(|file| file.file_id)
            .collect::<HashSet<_>>();
        assert!(
            creator_files
                .iter()
                .all(|file| !input_ids.contains(&file.file_id)),
            "the writer wrote new objects instead of passing its inputs through"
        );
        for file in creator_files {
            assert_eq!(
                Some(RowSequenceProvenance::substituted_up_to(
                    creator,
                    file.file_id,
                    barrier
                )),
                file.physical_row_sequence_proof(),
                "the replaced row of the target's inputs bounds every object it wrote"
            );
        }

        assert_eq!(
            PublicationOutcome::Applied,
            engine
                .publish_table_compaction(creator, snapshot, creator_files.clone())
                .await
                .unwrap()
        );
        let manifest = region.manifest_ctx.manifest().await;
        for file in creator_files {
            assert_eq!(
                Some(RowSequenceProvenance::substituted_up_to(
                    creator,
                    file.file_id,
                    barrier
                )),
                manifest.files[&file.file_id].physical_row_sequence_proof(),
                "publication installs the statement the object carries"
            );
        }
    }

    /// Reads one output object's bytes with no admission barrier and no statement applied: the
    /// timestamps the rows were written with, paired with the `__sequence` values they carry.
    async fn raw_output_sequences(region: &MitoRegionRef, mut file: FileMeta) -> Vec<(i64, u64)> {
        file.sequence = None;
        file.preserve_row_sequence = true;
        let mut reader = region
            .access_layer
            .read_sst(FileHandle::new(file, Arc::new(NoopFilePurger)))
            .expected_metadata(Some(region.metadata()))
            .build()
            .await
            .unwrap()
            .unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = reader.next_record_batch().await.unwrap() {
            let sequences = batch
                .column(batch.num_columns() - 2)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("the sequence column");
            let timestamps = crate::read::timestamp_array_to_i64_slice(
                batch.column_by_name("ts").expect("the time index column"),
            );
            rows.extend(
                timestamps
                    .iter()
                    .zip(sequences.values().iter())
                    .map(|(timestamp, sequence)| (*timestamp, *sequence)),
            );
        }
        rows
    }

    /// The exact-sequence request the creator regression uses: nothing consumed, every row owed.
    fn exact_request(region: RegionId) -> ScanRequest {
        ScanRequest {
            exact_sequence_range: true,
            read_row_sequence: true,
            memtable_min_sequence: Some(0),
            memtable_max_sequence: Some(100),
            creator_cursor_shards: Some(Arc::new(BTreeMap::from([(
                region.as_u64(),
                vec![CursorShard::whole_domain(0)],
            )]))),
            ..Default::default()
        }
    }
}
