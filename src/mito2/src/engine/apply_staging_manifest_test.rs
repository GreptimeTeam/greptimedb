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
use std::time::{Duration, Instant};
use std::{assert_matches, fs};

use api::region::RegionResponse;
use api::v1::Rows;
use api::v1::region::{StrictWindow, compact_request};
use common_error::ext::{BoxedError, ErrorExt, RetryHint};
use common_function::utils::partition_expr_version;
use common_recordbatch::RecordBatches;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datatypes::arrow::array::{AsArray, UInt64Array};
use datatypes::arrow::datatypes::Float64Type;
use datatypes::series::samples::SampleRef;
use datatypes::value::Value;
use futures::TryStreamExt;
use partition::expr::{PartitionExpr, col};
use store_api::metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME;
use store_api::region_engine::{
    BoundTag, QueryScanContext, RawLabelSource, RegionEngine, RegionRole, RemapManifestsRequest,
    SettableRegionRoleState, SplitPhase,
};
use store_api::region_request::{
    ApplyStagingManifestRequest, EnterStagingRequest, PRIVATE_SPLIT_OPTION, PathType,
    RegionCloseRequest, RegionCompactRequest, RegionCreateRequest, RegionFlushRequest,
    RegionPutRequest, RegionRequest, RegionRequirements, StagingPartitionDirective,
};
use store_api::storage::{FileId, RegionId, TimeSeriesDistribution};

use super::ScanRequest;
use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::error::Error;
use crate::manifest::action::{
    RegionChange, RegionEdit, RegionManifest, RegionMetaAction, RegionMetaActionList,
    RemapStagingBlob,
};
use crate::region::{IndexBuildSource, IndexPublication};
use crate::remap_manifest::split_manifest_prefix;
use crate::sst::FormatType;
use crate::sst::file::FileMeta;
use crate::sst::file_metadata::MetadataRef;
use crate::test_util::sst_util::new_sparse_primary_key;
use crate::test_util::{
    CreateRequestBuilder, DeltaFaults, TestEnv, build_delete_rows_for_key, build_rows,
    build_rows_for_key, delete_rows, delete_rows_schema, flush_region, put_rows, reopen_region,
    rows_schema, sparse_metric_create_request, sparse_metric_put,
};

fn range_expr(col_name: &str, start: i64, end: i64) -> PartitionExpr {
    col(col_name)
        .gt_eq(Value::Int64(start))
        .and(col(col_name).lt(Value::Int64(end)))
}

#[rstest::rstest]
#[case::matching(10.0, Some(3), 3, false)]
#[case::narrowed(2.0, None, 2, false)]
#[case::matching_existing_index(10.0, Some(3), 3, true)]
#[case::narrowed_existing_index(2.0, None, 2, true)]
#[tokio::test]
async fn test_apply_staging_manifest_preserves_metadata_aggr_evidence(
    #[case] target_upper_bound: f64,
    #[case] expected_exact: Option<usize>,
    #[case] expected_rows: usize,
    #[case] existing_index: bool,
) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            experimental_metadata_aggr: true,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let source = RegionId::new(1, 1);
    let target = RegionId::new(1, 2);
    let source_expr = col("field_0").lt(Value::from(10.0));
    let create = CreateRequestBuilder::new()
        .partition_expr_json(Some(source_expr.as_json_str().unwrap()))
        .build_with_index();
    let schema = rows_schema(&create);
    engine
        .handle_request(source, RegionRequest::Create(create))
        .await
        .unwrap();
    super::compaction_test::put_and_flush(&engine, source, &schema, 0..3).await;
    let source_manifest = engine
        .get_region(source)
        .unwrap()
        .region_ctx
        .manifest()
        .await;
    let source_file = source_manifest.files.values().next().unwrap();
    assert!(source_file.dedup_marker_trusted);

    engine
        .set_region_role_state_gracefully(source, SettableRegionRoleState::StagingLeader)
        .await
        .unwrap();
    let target_partition = col("field_0").lt(Value::from(target_upper_bound));
    let target_expr = target_partition.as_json_str().unwrap();
    let remapped = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
            region_id: source,
            input_regions: vec![source],
            region_mapping: [(source, vec![target])].into_iter().collect(),
            new_partition_exprs: [(target, target_expr.clone())].into_iter().collect(),
        })
        .await
        .unwrap();
    engine
        .handle_request(
            target,
            RegionRequest::Create(CreateRequestBuilder::new().build_with_index()),
        )
        .await
        .unwrap();
    if existing_index {
        assert!(source_file.exists_index());
        engine
            .edit_region(
                target,
                RegionEdit {
                    files_to_add: vec![
                        FileMeta {
                            partition_expr: Some(target_partition.into()),
                            ..source_file.as_ref().clone()
                        }
                        .into(),
                    ],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let target_version = engine.get_region(target).unwrap().version();
        let handle = &target_version.ssts.levels()[0].files[&source_file.file_id];
        assert!(!handle.dedup_marker_trusted());
        assert_eq!(handle.index_id(), source_file.index_id());
    }
    engine
        .handle_request(
            target,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    target_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();
    engine
        .handle_request(
            target,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: target_expr,
                central_region_id: source,
                manifest_path: remapped.manifest_paths[&target].clone(),
            }),
        )
        .await
        .unwrap();

    let region = engine.get_region(target).unwrap();
    let manifest = region.region_ctx.manifest().await;
    let imported = &manifest.files[&source_file.file_id];
    assert!(imported.dedup_marker_trusted);
    assert_eq!(imported.partition_expr.as_deref(), Some(&source_expr));
    let version = region.version();
    let handle = &version.ssts.levels()[0].files[&source_file.file_id];
    assert_eq!(imported.as_ref(), handle.meta_ref());
    let request = ScanRequest {
        metadata_aggr_hint: Some(store_api::storage::MetadataAggrHint::row_count()),
        ..Default::default()
    };
    let scan = engine.handle_query(target, request.clone()).await.unwrap();
    assert_eq!(scan.properties().exact_num_rows(), expected_exact);
    let rows = RecordBatches::try_collect(engine.scan_to_stream(target, request).await.unwrap())
        .await
        .unwrap();
    assert_eq!(
        rows.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        expected_rows
    );
}

/// The regions of a private split share files, so none of them may delete a file on its own.
fn private_split_config() -> MitoConfig {
    let mut config = MitoConfig::default();
    config.gc.enable = true;
    config
}

/// Returns the reason of the rejection.
fn assert_rejected(result: std::result::Result<RegionResponse, BoxedError>) -> String {
    let error = result.unwrap_err().into_inner();
    match error.as_any().downcast_ref::<Error>() {
        Some(Error::InvalidRequest { reason, .. }) => reason.clone(),
        _ => panic!("unexpected error: {error:?}"),
    }
}

/// Splits `source` by tag at `m`, and at `t` for a third target.
async fn prepare_private_pass<const N: usize>(
    engine: &MitoEngine,
    source: RegionId,
    targets: [RegionId; N],
    create: &RegionCreateRequest,
    phase: SplitPhase,
) -> RemapManifestsRequest {
    let expressions: [String; N] = std::array::from_fn(|i| {
        let lower = col("tag_0").gt_eq(Value::from(["a", "m", "t"][i]));
        let expr = if i + 1 < N {
            lower.and(col("tag_0").lt(Value::from(["m", "t"][i])))
        } else {
            lower
        };
        expr.as_json_str().unwrap()
    });
    match phase {
        SplitPhase::Base => {
            for (target, expr) in targets.into_iter().zip(&expressions) {
                let mut request = create.clone();
                request.partition_expr_json = Some(expr.clone());
                request
                    .options
                    .insert(PRIVATE_SPLIT_OPTION.into(), "true".into());
                engine
                    .handle_request(target, RegionRequest::Create(request))
                    .await
                    .unwrap();
            }
        }
        SplitPhase::Delta => {
            engine
                .handle_request(
                    source,
                    RegionRequest::EnterStaging(EnterStagingRequest {
                        partition_directive: StagingPartitionDirective::RejectAllWrites,
                        requirements: RegionRequirements::empty(),
                    }),
                )
                .await
                .unwrap();
        }
    }
    RemapManifestsRequest {
        region_id: source,
        input_regions: vec![source],
        region_mapping: [(source, targets.to_vec())].into(),
        new_partition_exprs: targets.into_iter().zip(expressions).collect(),
        validate_only: false,
        use_remap_staging_blob: false,
        split_phase: Some(phase),
    }
}

async fn remap_private_pass<const N: usize>(
    engine: &MitoEngine,
    targets: [RegionId; N],
    request: RemapManifestsRequest,
) -> [ApplyStagingManifestRequest; N] {
    let source = request.region_id;
    let mut expressions = targets.map(|id| request.new_partition_exprs[&id].clone());
    let mut response = engine.remap_manifests(request).await.unwrap();
    std::array::from_fn(|i| ApplyStagingManifestRequest {
        partition_expr: std::mem::take(&mut expressions[i]),
        central_region_id: source,
        manifest_path: response.manifest_paths.remove(&targets[i]).unwrap(),
    })
}

/// The old owner wrote a high physical sequence, but the source admitted its
/// file at sequence 1. A split must not resurrect that physical row.
async fn import_older_history(engine: &MitoEngine, source: RegionId, create: &RegionCreateRequest) {
    let origin = RegionId::new(source.table_id(), 0);
    engine
        .handle_request(origin, RegionRequest::Create(create.clone()))
        .await
        .unwrap();
    put_rows(
        engine,
        origin,
        Rows {
            schema: rows_schema(create),
            rows: vec![build_rows_for_key("a", 0, 1, 99).pop().unwrap(); 32],
        },
    )
    .await;
    flush_region(engine, origin, None).await;
    engine
        .set_region_role_state_gracefully(origin, SettableRegionRoleState::StagingLeader)
        .await
        .unwrap();
    let expr = col("tag_0").gt_eq(Value::from("a")).as_json_str().unwrap();
    let result = engine
        .remap_manifests(RemapManifestsRequest {
            region_id: origin,
            input_regions: vec![origin],
            region_mapping: [(origin, vec![source])].into(),
            new_partition_exprs: [(source, expr.clone())].into(),
            ..Default::default()
        })
        .await
        .unwrap();
    engine
        .handle_request(
            source,
            RegionRequest::EnterStaging(EnterStagingRequest {
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(expr.clone()),
                requirements: RegionRequirements::empty(),
            }),
        )
        .await
        .unwrap();
    engine
        .handle_request(
            source,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: expr,
                central_region_id: origin,
                manifest_path: result.manifest_paths[&source].clone(),
            }),
        )
        .await
        .unwrap();
    assert_target_value(engine, source, 99.0).await;
}

#[rstest::rstest]
#[tokio::test]
async fn test_private_split_orders_overwrites_and_deletes(#[values(false, true)] flat: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat,
            min_compaction_interval: Duration::from_secs(3600),
            schedule_compaction_after_edit: false,
            ..private_split_config()
        })
        .await;
    let source = RegionId::new(1, 1);
    let targets @ [left, right] = [RegionId::new(1, 2), RegionId::new(1, 3)];
    let create = CreateRequestBuilder::new().build();
    engine
        .handle_request(source, RegionRequest::Create(create.clone()))
        .await
        .unwrap();
    import_older_history(&engine, source, &create).await;
    let puts = |key: &str, end, value| Rows {
        schema: rows_schema(&create),
        rows: build_rows_for_key(key, 0, end, value),
    };
    let deletes = |key: &str, start, end| Rows {
        schema: delete_rows_schema(&create),
        rows: build_delete_rows_for_key(key, start, end),
    };
    let apply =
        |id, request| engine.handle_request(id, RegionRequest::ApplyStagingManifest(request));

    // Each operation has its own SST. Only timestamp 0 is reinserted.
    let pause = engine.pause_compaction(source).await.unwrap();
    put_rows(&engine, source, puts("a", 3, 20)).await;
    flush_region(&engine, source, None).await;
    delete_rows(&engine, source, deletes("a", 0, 2)).await;
    flush_region(&engine, source, None).await;
    put_rows(&engine, source, puts("a", 1, 30)).await;
    flush_region(&engine, source, None).await;
    drop(pause);
    let base = prepare_private_pass(&engine, source, targets, &create, SplitPhase::Base).await;
    let [base_left, base_right] = remap_private_pass(&engine, targets, base).await;
    let mut other_range = base_left.clone();
    other_range.partition_expr = base_right.partition_expr.clone();
    assert_rejected(apply(left, other_range.clone()).await);
    apply(left, base_left.clone()).await.unwrap();
    assert_rejected(apply(left, other_range).await);
    // The replies are lost, so metasrv sends the requests again.
    prepare_private_pass(&engine, source, targets, &create, SplitPhase::Base).await;
    apply(left, base_left.clone()).await.unwrap();
    assert_eq!(
        1,
        engine
            .get_region(left)
            .unwrap()
            .region_ctx
            .manifest_version()
            .await
    );
    let put = RegionPutRequest {
        skip_wal: false,
        rows: puts("a", 1, 99),
        hint: None,
        partition_expr_version: None,
    };
    let error = engine
        .handle_request(left, RegionRequest::Put(put))
        .await
        .unwrap_err();
    assert_matches!(
        error.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RejectWriteInStaging { .. }
    );

    // Delete the left child's remaining base row and rewrite the right child
    // while the source is writable. EnterStaging flushes the last put.
    delete_rows(&engine, source, deletes("a", 2, 3)).await;
    put_rows(&engine, source, puts("z", 2, 40)).await;
    flush_region(&engine, source, None).await;
    delete_rows(&engine, source, deletes("z", 0, 2)).await;
    flush_region(&engine, source, None).await;
    put_rows(&engine, source, puts("z", 1, 50)).await;
    let delta = prepare_private_pass(&engine, source, targets, &create, SplitPhase::Delta).await;
    // Lose the first reply. Apply only the paths returned by the retry.
    engine.remap_manifests(delta.clone()).await.unwrap();
    let [delta_left, delta_right] = remap_private_pass(&engine, targets, delta).await;
    let reason = assert_rejected(apply(right, delta_right.clone()).await);
    assert!(reason.contains("nothing"), "{reason}");
    apply(right, base_right).await.unwrap();
    apply(right, delta_right.clone()).await.unwrap();
    apply(left, delta_left.clone()).await.unwrap();
    let region = engine.get_region(left).unwrap();
    let version = region.region_ctx.manifest_version().await;
    apply(left, delta_left.clone()).await.unwrap();
    let reason = assert_rejected(apply(left, base_left).await);
    assert!(reason.ends_with(&delta_left.manifest_path), "{reason}");
    assert_eq!(version, region.region_ctx.manifest_version().await);
    drop(region);

    // Another export is not a retry of the imported one.
    let store = engine
        .get_region(right)
        .unwrap()
        .region_ctx
        .manifest_lock_for_test()
        .read()
        .await
        .store();
    let blobs = store.staging_storage().blob_storage();
    let mut other = delta_right;
    let bytes = blobs.get(&other.manifest_path).await.unwrap();
    other.manifest_path = split_manifest_prefix(SplitPhase::Delta, source) + "other";
    blobs.put(&other.manifest_path, bytes).await.unwrap();
    assert_rejected(apply(right, other).await);

    let frontier = engine.get_region(source).unwrap().find_committed_sequence();
    for (id, expected) in [(left, 30.0), (right, 50.0)] {
        engine
            .set_region_role_state_gracefully(id, SettableRegionRoleState::Leader)
            .await
            .unwrap();
        assert_target_value(&engine, id, expected).await;
        reopen_region(
            &engine,
            id,
            create.table_dir.clone(),
            true,
            create.options.clone(),
        )
        .await;
        assert_target_value(&engine, id, expected).await;
        let reopened = engine.get_region(id).unwrap();
        assert_eq!(frontier, reopened.find_committed_sequence());
        assert_eq!(frontier, reopened.flushed_sequence());
        assert_eq!(0, reopened.version_control.current().last_entry_id);
    }
    assert_rejected(apply(left, delta_left).await);

    engine
        .handle_request(
            left,
            RegionRequest::Compact(RegionCompactRequest {
                options: compact_request::Options::StrictWindow(StrictWindow {
                    window_seconds: 60,
                }),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert_eq!(1, current_file_ids(&engine, left).len());
    assert_target_value(&engine, left, 30.0).await;

    // An open or closed region that is in use does not become the target of a split again.
    let mut again = create.clone();
    again.partition_expr_json = engine
        .get_region(right)
        .unwrap()
        .metadata()
        .partition_expr
        .clone();
    again
        .options
        .insert(PRIVATE_SPLIT_OPTION.into(), "true".into());
    let create_again = async || {
        let request = RegionRequest::Create(again.clone());
        engine.handle_request(right, request).await
    };
    assert_rejected(create_again().await);
    let close = RegionRequest::Close(RegionCloseRequest::default());
    engine.handle_request(right, close).await.unwrap();
    assert_rejected(create_again().await);

    // The first target WAL entry must survive replay and beat the imported history.
    put_rows(&engine, left, puts("a", 1, 60)).await;
    assert_target_value(&engine, left, 60.0).await;
    let written = engine.get_region(left).unwrap().version_control.current();
    assert_eq!(1, written.last_entry_id);
    assert_eq!(frontier + 1, written.committed_sequence);
    reopen_region(&engine, left, create.table_dir, true, create.options).await;
    assert_target_value(&engine, left, 60.0).await;
}

#[tokio::test]
async fn test_private_split_into_three_targets() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(private_split_config()).await;
    let source = RegionId::new(1, 1);
    let targets = [2, 3, 4].map(|number| RegionId::new(1, number));
    let create = CreateRequestBuilder::new().build();
    engine
        .handle_request(source, RegionRequest::Create(create.clone()))
        .await
        .unwrap();
    let put = async |key: &str, value| {
        let rows = Rows {
            schema: rows_schema(&create),
            rows: build_rows_for_key(key, 0, 1, value),
        };
        put_rows(&engine, source, rows).await;
    };
    for (key, value) in [("a", 1), ("m", 2), ("z", 3)] {
        put(key, value).await;
    }
    flush_region(&engine, source, None).await;
    let region = engine.get_region(source).unwrap();
    let manifest = region.region_ctx.manifest().await;
    let indexed = FileMeta::clone(manifest.files.values().next().unwrap());

    // Only the middle target's row changes after the base.
    let expected = [1.0, 4.0, 3.0];
    let mut last_import = None;
    for phase in [SplitPhase::Base, SplitPhase::Delta] {
        if phase == SplitPhase::Delta {
            put("m", 4).await;
            // An index build of the base file also finishes after the base.
            let updated = FileMeta {
                index_version: indexed.index_version + 1,
                ..indexed.clone()
            };
            let schema_version = region.version().metadata.schema_version;
            let index_source = IndexBuildSource::new(indexed.clone(), schema_version);
            let published = region
                .region_ctx
                .manifest_writer()
                .index(&index_source, updated)
                .await
                .unwrap();
            assert_matches!(published, IndexPublication::Committed { .. });
        }
        let request = prepare_private_pass(&engine, source, targets, &create, phase).await;
        let applies = remap_private_pass(&engine, targets, request).await;
        for (target, apply) in targets.into_iter().zip(applies) {
            let import = RegionRequest::ApplyStagingManifest(apply.clone());
            engine.handle_request(target, import).await.unwrap();
            last_import = Some(apply);
        }
    }
    for (target, expected) in targets.into_iter().zip(expected) {
        engine
            .set_region_role_state_gracefully(target, SettableRegionRoleState::Leader)
            .await
            .unwrap();
        assert_target_value(&engine, target, expected).await;
        let region = engine.get_region(target).unwrap();
        let manifest = region.region_ctx.manifest().await;
        let version = region.version();
        let handle = version.ssts.levels()[0].files.get(&indexed.file_id);
        for file in [
            &*manifest.files[&indexed.file_id],
            handle.unwrap().meta_ref(),
        ] {
            assert_eq!(indexed.index_version + 1, file.index_version);
        }
    }

    // A later staging of a published target is not part of the split.
    enter_staging(
        &engine,
        targets[2],
        StagingPartitionDirective::RejectAllWrites,
    )
    .await;
    let late = RegionRequest::ApplyStagingManifest(last_import.unwrap());
    assert_rejected(engine.handle_request(targets[2], late).await);
}

#[tokio::test]
async fn test_private_split_target_must_be_new() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(private_split_config()).await;
    let create = CreateRequestBuilder::new().build();
    let mut private = create.clone();
    private
        .options
        .insert(PRIVATE_SPLIT_OPTION.into(), "true".into());
    let requests = [create.clone(), private.clone()];
    // Neither region changed its manifest after its creation.
    for (id, request) in [RegionId::new(1, 1), RegionId::new(1, 2)]
        .into_iter()
        .zip(requests)
    {
        engine
            .handle_request(id, RegionRequest::Create(request))
            .await
            .unwrap();
        let close = RegionRequest::Close(RegionCloseRequest::default());
        engine.handle_request(id, close).await.unwrap();
        let again = RegionRequest::Create(private.clone());
        assert_rejected(engine.handle_request(id, again).await);
        assert!(engine.get_region(id).is_none());
    }
}

#[tokio::test]
async fn test_private_split_requires_gc() {
    let id = RegionId::new(1, 1);
    let create = CreateRequestBuilder::new()
        .insert_option(PRIVATE_SPLIT_OPTION, "true")
        .build();
    // GC leaves the files of a metadata region to the region.
    let mut metadata = create.clone();
    metadata.path_type = PathType::Metadata;
    for (config, create) in [
        (MitoConfig::default(), create),
        (private_split_config(), metadata),
    ] {
        let mut env = TestEnv::new().await;
        let engine = env.create_engine(config).await;
        let result = engine.handle_request(id, RegionRequest::Create(create));
        assert_rejected(result.await);
        assert!(engine.get_region(id).is_none());
    }
}

#[tokio::test]
async fn test_private_split_rejects_imports() {
    let faults = DeltaFaults::default();
    let mut env = TestEnv::with_prefix("private-split-imports")
        .await
        .with_mock_layer(faults.layer());
    let engine = env.create_engine(private_split_config()).await;
    let source = RegionId::new(1, 1);
    let targets @ [left, right] = [RegionId::new(1, 2), RegionId::new(1, 3)];
    let create = CreateRequestBuilder::new().build();
    engine
        .handle_request(source, RegionRequest::Create(create.clone()))
        .await
        .unwrap();
    let rows = Rows {
        schema: rows_schema(&create),
        rows: build_rows_for_key("a", 0, 1, 1),
    };
    put_rows(&engine, source, rows).await;
    flush_region(&engine, source, None).await;
    let pass = prepare_private_pass(&engine, source, targets, &create, SplitPhase::Base).await;
    let [base, base_right] = remap_private_pass(&engine, targets, pass).await;
    let apply = |request: &ApplyStagingManifestRequest| {
        engine.handle_request(left, RegionRequest::ApplyStagingManifest(request.clone()))
    };
    let mut wrong_source = base.clone();
    wrong_source.central_region_id = right;
    assert_rejected(apply(&wrong_source).await);
    apply(&base).await.unwrap();
    // The base came from another source.
    wrong_source.manifest_path = split_manifest_prefix(SplitPhase::Delta, right) + "other";
    assert_rejected(apply(&wrong_source).await);

    // A target that is opened again does not know what it imported, even if it leads.
    let options = create.options.clone();
    reopen_region(&engine, right, create.table_dir.clone(), true, options).await;
    let import = RegionRequest::ApplyStagingManifest(base_right);
    assert_rejected(engine.handle_request(right, import).await);
    assert!(
        engine.get_region(right).unwrap().version().ssts.levels()[0]
            .files
            .is_empty()
    );

    let region = engine.get_region(left).unwrap();
    let store = region
        .region_ctx
        .manifest_lock_for_test()
        .read()
        .await
        .store();
    let blobs = store.staging_storage().blob_storage();
    let exported = blobs.get(&base.manifest_path).await.unwrap();
    let exported = RegionManifest::decode(&exported).unwrap();
    let imported = region.region_ctx.manifest().await;
    // Each one spoils a manifest that brings a newer index of the base file.
    let changes: [fn(&mut RegionManifest, &mut FileId, &mut FileMeta); 9] = [
        // The base file without a newer index.
        |_, _, file| file.index_version -= 1,
        // Other rows.
        |_, _, file| file.num_rows += 1,
        // A file of the target.
        |_, id, file| {
            *id = FileId::random();
            file.region_id = RegionId::new(1, 2);
            file.file_id = *id;
        },
        // A file under the ID of another one.
        |_, id, _| *id = FileId::random(),
        // The manifest of another target, or of another range.
        |manifest, _, _| Arc::make_mut(&mut manifest.metadata).region_id = RegionId::new(1, 3),
        |manifest, _, _| Arc::make_mut(&mut manifest.metadata).partition_expr = None,
        |manifest, _, _| manifest.sst_format = FormatType::Narthex,
        |manifest, _, _| manifest.committed_sequence = None,
        |manifest, _, _| manifest.committed_sequence = Some(0),
    ];
    let mut delta = base.clone();
    delta.manifest_path = split_manifest_prefix(SplitPhase::Delta, source) + "bad";
    for change in changes {
        let mut manifest = exported.clone();
        let mut file = FileMeta::clone(manifest.files.values().next().unwrap());
        let mut id = file.file_id;
        file.index_version += 1;
        change(&mut manifest, &mut id, &mut file);
        manifest.files = [(id, file.into())].into_iter().collect();
        let bytes = serde_json::to_vec(&manifest).unwrap();
        blobs.put(&delta.manifest_path, bytes).await.unwrap();
        assert_rejected(apply(&delta).await);
    }
    assert_eq!(imported, region.region_ctx.manifest().await);

    // The region cannot tell whether it holds the delta after this, so it accepts no request.
    let pass = prepare_private_pass(&engine, source, targets, &create, SplitPhase::Delta).await;
    let [delta, _] = remap_private_pass(&engine, targets, pass).await;
    faults.lose_next_response();
    let error = apply(&delta).await.unwrap_err().into_inner();
    let error = error.as_any().downcast_ref::<Error>().unwrap();
    assert!(error.may_have_persisted_manifest_update());
    for request in [delta, base] {
        assert_rejected(apply(&request).await);
    }
}

#[rstest::rstest]
#[tokio::test]
async fn test_private_split_then_ordinary_split_keeps_visible_sequences(
    #[values(false, true)] flat: bool,
) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat,
            min_compaction_interval: Duration::from_secs(3600),
            schedule_compaction_after_edit: false,
            ..private_split_config()
        })
        .await;
    engine.require_write_lease();
    let now = Instant::now();
    engine.freeze_lease_clock(now);
    engine.renew_node_lease(now + Duration::from_secs(10));

    let source = RegionId::new(1, 1);
    let targets @ [left, _] = [RegionId::new(1, 2), RegionId::new(1, 3)];
    let fresh = RegionId::new(1, 4);
    let create = CreateRequestBuilder::new().build();
    engine
        .handle_request(source, RegionRequest::Create(create.clone()))
        .await
        .unwrap();
    import_older_history(&engine, source, &create).await;

    let later = now + Duration::from_secs(15);
    let deadline = later + Duration::from_secs(10);
    let grant = |id, role| {
        let sent = Instant::now();
        let granted = engine.set_region_role_with_lease(id, role, sent, deadline, None);
        assert!(granted.unwrap());
    };
    // The base has a foreign admission barrier. The delta has the source's own
    // rows, which the private children read with their physical sequences.
    for phase in [SplitPhase::Base, SplitPhase::Delta] {
        if phase == SplitPhase::Delta {
            // The first leases ran out. Metasrv renews those of a split with this role.
            engine.freeze_lease_clock(later);
            engine.renew_node_lease(deadline);
            for id in [source, targets[0], targets[1]] {
                grant(id, RegionRole::StagingLeader);
            }
            let mut rows = build_rows_for_key("a", 0, 2, 20);
            rows.extend(build_rows_for_key("h", 0, 1, 40));
            put_rows(
                &engine,
                source,
                Rows {
                    schema: rows_schema(&create),
                    rows,
                },
            )
            .await;
        }
        let request = prepare_private_pass(&engine, source, targets, &create, phase).await;
        let requests = remap_private_pass(&engine, targets, request).await;
        for (id, request) in targets.into_iter().zip(requests) {
            engine
                .handle_request(id, RegionRequest::ApplyStagingManifest(request))
                .await
                .unwrap();
        }
    }
    // The staging directory is cleared by the promotion, not when a lease runs out before it.
    let region = engine.get_region(left).unwrap();
    let store = region
        .region_ctx
        .manifest_lock_for_test()
        .read()
        .await
        .store();
    let blobs = store.staging_storage().blob_storage();
    let has_blobs = async || {
        let entries = blobs.object_store().list(blobs.path()).await.unwrap();
        entries.iter().any(|e| e.metadata().is_file())
    };
    engine.set_region_role(left, RegionRole::Follower).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(has_blobs().await);
    for id in targets {
        grant(id, RegionRole::Leader);
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while has_blobs().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the imported manifests stayed in the staging directory");
    put_rows(
        &engine,
        left,
        Rows {
            schema: rows_schema(&create),
            rows: build_rows_for_key("a", 0, 1, 60),
        },
    )
    .await;
    delete_rows(
        &engine,
        left,
        Rows {
            schema: delete_rows_schema(&create),
            rows: build_delete_rows_for_key("a", 1, 2),
        },
    )
    .await;
    flush_region(&engine, left, None).await;
    let region = engine.get_region(left).unwrap();
    let before = region.region_ctx.manifest().await;
    assert!(before.files.values().any(|f| f.inherits_source_sequence));
    assert!(before.files.values().any(|f| !f.uses_local_sequence(left)));

    // Ordinary repartition reuses the left child and sends it the full inventory.
    let partitions = [(left, "a", "g"), (fresh, "g", "m")].map(|(id, start, end)| {
        let expr = col("tag_0")
            .gt_eq(Value::from(start))
            .and(col("tag_0").lt(Value::from(end)));
        (id, expr.as_json_str().unwrap())
    });
    let mut request = create.clone();
    request.partition_expr_json = Some(partitions[1].1.clone());
    engine
        .handle_request(fresh, RegionRequest::Create(request))
        .await
        .unwrap();
    for (id, expr) in &partitions {
        engine
            .handle_request(
                *id,
                RegionRequest::EnterStaging(EnterStagingRequest {
                    partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                        expr.clone(),
                    ),
                    requirements: RegionRequirements::empty(),
                }),
            )
            .await
            .unwrap();
    }
    let result = engine
        .remap_manifests(RemapManifestsRequest {
            region_id: left,
            input_regions: vec![left],
            region_mapping: [(left, vec![left, fresh])].into(),
            new_partition_exprs: partitions.clone().into(),
            ..Default::default()
        })
        .await
        .unwrap();
    // Apply to the new region before the central region cleans up its staging directory.
    for (id, partition_expr) in partitions.into_iter().rev() {
        engine
            .handle_request(
                id,
                RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                    partition_expr,
                    central_region_id: left,
                    manifest_path: result.manifest_paths[&id].clone(),
                }),
            )
            .await
            .unwrap();
    }

    for (id, value) in [(left, 60.0), (fresh, 40.0)] {
        assert_target_value(&engine, id, value).await;
        reopen_region(
            &engine,
            id,
            create.table_dir.clone(),
            false,
            create.options.clone(),
        )
        .await;
        assert_target_value(&engine, id, value).await;
    }
    let reopened = engine.get_region(left).unwrap();
    assert_eq!(before.files, reopened.region_ctx.manifest().await.files);
}

#[rstest::rstest]
#[tokio::test]
async fn test_private_split_exact_sequences_with_empty_pass(
    #[values(false, true)] empty_base: bool,
) {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(private_split_config()).await;
    let source = RegionId::new(1, 1);
    let targets @ [left, right] = [RegionId::new(1, 2), RegionId::new(1, 3)];
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    engine
        .handle_request(source, RegionRequest::Create(create.clone()))
        .await
        .unwrap();
    let write_phase = if empty_base {
        SplitPhase::Delta
    } else {
        SplitPhase::Base
    };
    for phase in [SplitPhase::Base, SplitPhase::Delta] {
        if phase == write_phase {
            put_rows(
                &engine,
                source,
                Rows {
                    schema: rows_schema(&create),
                    rows: build_rows_for_key("a", 0, 3, 0),
                },
            )
            .await;
            flush_region(&engine, source, None).await;
        }
        let request = prepare_private_pass(&engine, source, targets, &create, phase).await;
        let requests = remap_private_pass(&engine, targets, request).await;
        for (id, request) in targets.into_iter().zip(requests) {
            engine
                .handle_request(id, RegionRequest::ApplyStagingManifest(request.clone()))
                .await
                .unwrap();
            if phase == SplitPhase::Delta {
                engine
                    .handle_request(id, RegionRequest::ApplyStagingManifest(request))
                    .await
                    .unwrap();
                engine
                    .set_region_role_state_gracefully(id, SettableRegionRoleState::Leader)
                    .await
                    .unwrap();
            }
        }
    }
    reopen_region(&engine, left, create.table_dir, true, create.options).await;
    let scan = ScanRequest {
        exact_sequence_range: true,
        memtable_min_sequence: Some(1),
        memtable_max_sequence: Some(2),
        ..Default::default()
    };
    assert_scan_value(&engine, left, scan, 1.0).await;
    let batches = RecordBatches::try_collect(
        engine
            .scan_to_stream(right, ScanRequest::default())
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(0, batches.iter().map(|b| b.num_rows()).sum::<usize>());
}

#[tokio::test]
async fn test_apply_staging_manifest_sequence_domain() {
    common_telemetry::init_default_ut_logging();
    for flat_format in [false, true] {
        test_apply_staging_manifest_sequence_domain_with_format(flat_format, false).await;
        test_apply_staging_manifest_sequence_domain_with_format(flat_format, true).await;
    }
}

async fn test_apply_staging_manifest_sequence_domain_with_format(
    flat_format: bool,
    preserve_row_sequence: bool,
) {
    let mut env = TestEnv::with_prefix("apply-staging-sequence-domain").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let source = RegionId::new(1, 1);
    let target = RegionId::new(1, 2);
    let mut request_builder = CreateRequestBuilder::new();
    if preserve_row_sequence {
        request_builder = request_builder
            .insert_option("append_mode", "true")
            .insert_option("preserve_row_sequence", "true");
    }
    let request = request_builder.build();
    let schema = rows_schema(&request);

    engine
        .handle_request(source, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    if preserve_row_sequence {
        put_rows(
            &engine,
            source,
            Rows {
                schema: schema.clone(),
                rows: build_rows_for_key("0", 0, 3, 0),
            },
        )
        .await;
    } else {
        for value in 0..3 {
            put_rows(
                &engine,
                source,
                Rows {
                    schema: schema.clone(),
                    rows: build_rows_for_key("0", 0, 1, value),
                },
            )
            .await;
        }
    }
    engine
        .handle_request(source, RegionRequest::Flush(RegionFlushRequest::default()))
        .await
        .unwrap();
    let source_manifest = engine
        .get_region(source)
        .unwrap()
        .region_ctx
        .manifest()
        .await;
    assert_eq!(source_manifest.files.len(), 1);
    assert_eq!(
        source_manifest.files.values().next().unwrap().sequence,
        Some(std::num::NonZeroU64::new(3).unwrap())
    );

    engine
        .set_region_role_state_gracefully(source, SettableRegionRoleState::StagingLeader)
        .await
        .unwrap();
    let partition_expr = float_range_expr("field_0", 0.1, 100.1)
        .as_json_str()
        .unwrap();
    let result = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
            region_id: source,
            input_regions: vec![source],
            region_mapping: [(source, vec![target])].into_iter().collect(),
            new_partition_exprs: [(target, partition_expr.clone())].into_iter().collect(),
        })
        .await
        .unwrap();
    engine
        .handle_request(target, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    engine
        .handle_request(
            target,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    partition_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();
    engine
        .handle_request(
            target,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr,
                central_region_id: source,
                manifest_path: result.manifest_paths[&target].clone(),
            }),
        )
        .await
        .unwrap();

    let manifest = engine
        .get_region(target)
        .unwrap()
        .region_ctx
        .manifest()
        .await;
    assert_eq!(manifest.files.len(), 1);
    assert_eq!(manifest.committed_sequence, Some(1));
    let imported_file = manifest.files.values().next().unwrap();
    assert_eq!(imported_file.region_id, source);
    assert_eq!(
        imported_file.sequence,
        Some(std::num::NonZeroU64::new(1).unwrap())
    );

    put_rows(
        &engine,
        target,
        Rows {
            schema: schema.clone(),
            rows: build_rows_for_key(
                if preserve_row_sequence { "1" } else { "0" },
                if preserve_row_sequence { 3 } else { 0 },
                if preserve_row_sequence { 4 } else { 1 },
                99,
            ),
        },
    )
    .await;
    if !preserve_row_sequence {
        assert_target_value(&engine, target, 99.0).await;
    }

    engine
        .handle_request(target, RegionRequest::Flush(RegionFlushRequest::default()))
        .await
        .unwrap();
    let input_ids = current_file_ids(&engine, target);
    assert_eq!(
        input_ids.len(),
        2,
        "imported and target-write SSTs must both exist"
    );

    engine
        .handle_request(
            target,
            RegionRequest::Compact(RegionCompactRequest {
                options: compact_request::Options::StrictWindow(StrictWindow {
                    window_seconds: 60,
                }),
                parallelism: None,
                time_range: None,
            }),
        )
        .await
        .unwrap();
    let output_version = engine.get_region(target).unwrap().version();
    let output_files = output_version
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .collect::<Vec<_>>();
    let output_ids = output_files
        .iter()
        .map(|file| file.meta_ref().file_id)
        .collect::<HashSet<_>>();
    assert_eq!(output_ids.len(), 1);
    assert!(
        output_files
            .iter()
            .all(|file| file.meta_ref().region_id == target)
    );
    assert!(
        input_ids.iter().all(|id| !output_ids.contains(id)),
        "real compaction must replace both input SSTs"
    );
    if !preserve_row_sequence {
        assert_target_value(&engine, target, 99.0).await;
    }

    if preserve_row_sequence {
        let output = output_files
            .iter()
            .find(|file| output_ids.contains(&file.meta_ref().file_id))
            .expect("target-owned compaction output");
        assert!(output.meta_ref().preserve_row_sequence);
        // The imported rows are virtualized at target barrier 1 and the local
        // row has physical sequence 2, so the output frontier is 2.
        assert_eq!(
            Some(std::num::NonZeroU64::new(2).unwrap()),
            output.meta_ref().sequence
        );

        let mut reader = engine
            .get_region(target)
            .unwrap()
            .access_layer
            .read_sst((**output).clone())
            .build()
            .await
            .unwrap()
            .expect("compaction output reader");
        let batch = reader
            .next_record_batch()
            .await
            .unwrap()
            .expect("output batch");
        let sequences = batch
            .column(batch.num_columns() - 2)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("sequence column");
        // The target partition excludes source field_0 = 0, leaving two
        // imported rows at barrier 1 and the local row at sequence 2.
        assert_eq!(
            2,
            sequences.values().iter().filter(|&&seq| seq == 1).count()
        );
        assert_eq!(
            1,
            sequences.values().iter().filter(|&&seq| seq == 2).count()
        );

        for (min, max, expected_rows) in [(0, 1, 2), (1, 2, 1)] {
            let stream = engine
                .scan_to_stream(
                    target,
                    ScanRequest {
                        exact_sequence_range: true,
                        memtable_min_sequence: Some(min),
                        memtable_max_sequence: Some(max),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let batches = RecordBatches::try_collect(stream).await.unwrap();
            assert_eq!(
                expected_rows,
                batches.iter().map(|batch| batch.num_rows()).sum::<usize>()
            );
        }
    }
}

/// A repartition publishes the source's files by reference, so the holder states the numbering of
/// the region that allocated it, before and after a reopen.
#[tokio::test]
async fn test_apply_staging_manifest_keeps_the_creator_row_sequence_proof() {
    let mut env = TestEnv::with_prefix("apply-staging-row-sequence-proof").await;
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let source = RegionId::new(1, 1);
    let target = RegionId::new(1, 2);
    let request = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .insert_option("preserve_row_sequence", "true")
        .build();
    let schema = rows_schema(&request);
    engine
        .handle_request(source, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    put_rows(
        &engine,
        source,
        Rows {
            schema,
            rows: build_rows_for_key("0", 0, 5, 0),
        },
    )
    .await;
    engine
        .handle_request(source, RegionRequest::Flush(RegionFlushRequest::default()))
        .await
        .unwrap();
    let source_file = engine.get_region(source).unwrap().version().ssts.levels()[0]
        .files()
        .next()
        .expect("the preserving flush writes one file")
        .meta_ref()
        .clone();
    assert!(source_file.has_original_row_sequences());

    engine
        .set_region_role_state_gracefully(source, SettableRegionRoleState::StagingLeader)
        .await
        .unwrap();
    let partition_expr = col("field_0").lt(Value::from(100.0)).as_json_str().unwrap();
    let remapped = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
            region_id: source,
            input_regions: vec![source],
            region_mapping: [(source, vec![target])].into_iter().collect(),
            new_partition_exprs: [(target, partition_expr.clone())].into_iter().collect(),
        })
        .await
        .unwrap();
    engine
        .handle_request(target, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    engine
        .handle_request(
            target,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    partition_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();
    engine
        .handle_request(
            target,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr,
                central_region_id: source,
                manifest_path: remapped.manifest_paths[&target].clone(),
            }),
        )
        .await
        .unwrap();

    let installed = engine.get_region(target).unwrap().version();
    let imported = installed.ssts.levels()[0].files[&source_file.file_id].meta_ref();
    assert_eq!(source, imported.region_id);
    assert_eq!(
        source_file.row_sequence_provenance, imported.row_sequence_provenance,
        "the holder references the creator's object, so it states the creator's own proof"
    );
    assert!(imported.has_original_row_sequences());

    reopen_region(
        &engine,
        target,
        request.table_dir.clone(),
        false,
        request.options.clone(),
    )
    .await;
    let reopened = engine.get_region(target).unwrap();
    let manifest = reopened.region_ctx.manifest().await;
    assert_eq!(
        source_file.row_sequence_provenance,
        manifest.files[&source_file.file_id].row_sequence_provenance,
        "the proof is persisted, so a reopen states the creator's own proof"
    );
    assert!(manifest.files[&source_file.file_id].has_original_row_sequences());
}

fn current_file_ids(engine: &crate::engine::MitoEngine, region_id: RegionId) -> HashSet<FileId> {
    engine
        .get_region(region_id)
        .unwrap()
        .version()
        .ssts
        .levels()
        .iter()
        .flat_map(|level| level.files.values())
        .map(|file| file.meta_ref().file_id)
        .collect()
}

async fn assert_target_value(
    engine: &crate::engine::MitoEngine,
    region_id: RegionId,
    expected: f64,
) {
    assert_scan_value(engine, region_id, ScanRequest::default(), expected).await;
}

async fn assert_scan_value(
    engine: &MitoEngine,
    region_id: RegionId,
    request: ScanRequest,
    expected: f64,
) {
    let values = scan_values(engine, region_id, request).await;
    assert_eq!(values, [expected]);
}

fn float_range_expr(col_name: &str, start: f64, end: f64) -> PartitionExpr {
    col(col_name)
        .gt_eq(Value::Float64(start.into()))
        .and(col(col_name).lt(Value::Float64(end.into())))
}

#[tokio::test]
async fn test_apply_staging_manifest_invalid_region_state() {
    common_telemetry::init_default_ut_logging();
    test_apply_staging_manifest_invalid_region_state_with_format(false).await;
    test_apply_staging_manifest_invalid_region_state_with_format(true).await;
}

async fn test_apply_staging_manifest_invalid_region_state_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("invalid-region-state").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .partition_expr_json(Some(range_expr("x", 0, 50).as_json_str().unwrap()))
        .build();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Region is in leader state, apply staging manifest request should fail.
    let err = engine
        .handle_request(
            region_id,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: range_expr("x", 0, 100).as_json_str().unwrap(),
                central_region_id: RegionId::new(1, 0),
                manifest_path: "manifest.json".to_string(),
            }),
        )
        .await
        .unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RegionState { .. }
    );

    // Region is in leader state, apply staging manifest request should fail.
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let err = engine
        .handle_request(
            region_id,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: range_expr("x", 0, 100).as_json_str().unwrap(),
                central_region_id: RegionId::new(1, 0),
                manifest_path: "manifest.json".to_string(),
            }),
        )
        .await
        .unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RegionState { .. }
    );
}

#[tokio::test]
async fn test_apply_staging_manifest_mismatched_partition_expr() {
    common_telemetry::init_default_ut_logging();
    test_apply_staging_manifest_mismatched_partition_expr_with_format(false).await;
    test_apply_staging_manifest_mismatched_partition_expr_with_format(true).await;
}

async fn test_apply_staging_manifest_mismatched_partition_expr_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("mismatched-partition-expr").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    range_expr("x", 0, 50).as_json_str().unwrap(),
                ),
            }),
        )
        .await
        .unwrap();

    let err = engine
        .handle_request(
            region_id,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: range_expr("x", 0, 100).as_json_str().unwrap(),
                central_region_id: RegionId::new(1, 0),
                manifest_path: "dummy".to_string(),
            }),
        )
        .await
        .unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::StagingPartitionExprMismatch { .. }
    );

    // If staging manifest's partition expr is different from the request.
    let result = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
            region_id,
            input_regions: vec![region_id],
            region_mapping: [(region_id, vec![region_id])].into_iter().collect(),
            new_partition_exprs: [(region_id, range_expr("x", 0, 49).as_json_str().unwrap())]
                .into_iter()
                .collect(),
        })
        .await
        .unwrap();

    let err = engine
        .handle_request(
            region_id,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: range_expr("x", 0, 50).as_json_str().unwrap(),
                central_region_id: region_id,
                manifest_path: result.manifest_paths[&region_id].clone(),
            }),
        )
        .await
        .unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::StagingPartitionExprMismatch { .. }
    );
}

#[tokio::test]
async fn test_apply_staging_manifest_success() {
    common_telemetry::init_default_ut_logging();
    test_apply_staging_manifest_success_with_format(false).await;
    test_apply_staging_manifest_success_with_format(true).await;
}

async fn test_apply_staging_manifest_success_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("success").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new()
        .partition_expr_json(Some(range_expr("tag_0", 0, 100).as_json_str().unwrap()))
        .build();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let new_region_id_1 = RegionId::new(1, 2);
    let new_region_id_2 = RegionId::new(1, 3);
    // Generate some data
    for i in 0..3 {
        let rows_data = Rows {
            schema: column_schemas.clone(),
            rows: build_rows(i * 10, (i + 1) * 10),
        };
        put_rows(&engine, region_id, rows_data).await;
        engine
            .handle_request(
                region_id,
                RegionRequest::Flush(RegionFlushRequest::default()),
            )
            .await
            .unwrap();
    }
    engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::StagingLeader)
        .await
        .unwrap();
    let result = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
            region_id,
            input_regions: vec![region_id],
            region_mapping: [(region_id, vec![new_region_id_1, new_region_id_2])]
                .into_iter()
                .collect(),
            new_partition_exprs: [
                (
                    new_region_id_1,
                    range_expr("tag_0", 0, 50).as_json_str().unwrap(),
                ),
                (
                    new_region_id_2,
                    range_expr("tag_0", 50, 100).as_json_str().unwrap(),
                ),
            ]
            .into_iter()
            .collect(),
        })
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let manager = region.region_ctx.manifest_lock_for_test().write().await;
    let manifest_storage = manager.store();
    let blob_store = manifest_storage.staging_storage().blob_storage();

    assert_eq!(result.manifest_paths.len(), 2);
    common_telemetry::debug!("manifest paths: {:?}", result.manifest_paths);
    let new_manifest_1 = blob_store
        .get(&result.manifest_paths[&new_region_id_1])
        .await
        .unwrap();
    let new_manifest_2 = blob_store
        .get(&result.manifest_paths[&new_region_id_2])
        .await
        .unwrap();
    let new_manifest_1 = serde_json::from_slice::<RegionManifest>(&new_manifest_1).unwrap();
    let new_manifest_2 = serde_json::from_slice::<RegionManifest>(&new_manifest_2).unwrap();
    assert_eq!(new_manifest_1.files.len(), 3);
    assert_eq!(new_manifest_2.files.len(), 3);
    drop(manager);

    let request = CreateRequestBuilder::new().build();
    engine
        .handle_request(new_region_id_1, RegionRequest::Create(request))
        .await
        .unwrap();
    engine
        .handle_request(
            new_region_id_1,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    range_expr("tag_0", 0, 50).as_json_str().unwrap(),
                ),
            }),
        )
        .await
        .unwrap();
    // Before apply staging manifest, the files should be empty
    let region = engine.get_region(new_region_id_1).unwrap();
    let manifest = region.region_ctx.manifest().await;
    assert_eq!(manifest.files.len(), 0);
    let staging_manifest = region.region_ctx.staged_manifest().await.unwrap();
    assert_eq!(staging_manifest.files.len(), 0);
    // A delta that an older binary left in the staging directory goes when staging ends.
    let data_home = env.data_home();
    let region_dir = format!("{}/data/test/1_0000000002", data_home.display());
    let staging_manifest_dir = format!("{}/staging/manifest", region_dir);
    fs::create_dir_all(&staging_manifest_dir).unwrap();
    fs::write(
        format!("{staging_manifest_dir}/00000000000000000001.json"),
        "{}",
    )
    .unwrap();

    engine
        .handle_request(
            new_region_id_1,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: range_expr("tag_0", 0, 50).as_json_str().unwrap(),
                central_region_id: region_id,
                manifest_path: result.manifest_paths[&new_region_id_1].clone(),
            }),
        )
        .await
        .unwrap();
    // After apply staging manifest, the files should be the same as the new manifest
    let region = engine.get_region(new_region_id_1).unwrap();
    let manifest = region.region_ctx.manifest().await;
    assert_eq!(manifest.files.len(), 3);
    assert!(region.is_writable());
    assert!(!region.is_staging());
    // The manifest partition expr should be the same as the request.
    assert_eq!(
        manifest.metadata.partition_expr.as_ref().unwrap(),
        &range_expr("tag_0", 0, 50).as_json_str().unwrap()
    );
    // The staging manifest should be cleared.
    let staging_manifest = region.region_ctx.staged_manifest().await;
    assert!(staging_manifest.is_none());
    // The staging partition expr should be cleared.
    assert!(region.state_control().staging_partition_info().is_none());
    // The staging manifest directory should be empty.
    let staging_files = fs::read_dir(&staging_manifest_dir)
        .map(|entries| {
            entries
                .filter(|e| e.as_ref().unwrap().metadata().unwrap().is_file())
                .collect::<Result<Vec<_>, _>>()
                .unwrap_or_default()
        })
        .unwrap_or_default();
    assert_eq!(staging_files.len(), 0, "staging_files: {:?}", staging_files);

    let region = engine.get_region(region_id).unwrap();
    let manager = region.region_ctx.manifest_lock_for_test().write().await;
    let manifest_storage = manager.store();
    let blob_store = manifest_storage.staging_storage().blob_storage();

    let new_manifest_1 = blob_store
        .get(&result.manifest_paths[&new_region_id_1])
        .await
        .unwrap();
    let mut new_manifest_1 = serde_json::from_slice::<RegionManifest>(&new_manifest_1).unwrap();

    // Try to modify the file sequence.
    let file_id = FileId::random();
    new_manifest_1.files.insert(
        file_id,
        crate::sst::file::FileMetaRef::from(FileMeta {
            region_id,
            file_id,
            ..Default::default()
        }),
    );
    blob_store
        .put(
            &result.manifest_paths[&new_region_id_1],
            serde_json::to_vec(&new_manifest_1).unwrap(),
        )
        .await
        .unwrap();
    drop(manager);
    // This request will be ignored.
    engine
        .handle_request(
            new_region_id_1,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: range_expr("tag_0", 0, 50).as_json_str().unwrap(),
                central_region_id: region_id,
                manifest_path: result.manifest_paths[&new_region_id_1].clone(),
            }),
        )
        .await
        .unwrap();
    // The files number should not change.
    let region = engine.get_region(new_region_id_1).unwrap();
    let manifest = region.region_ctx.manifest().await;
    assert_eq!(manifest.files.len(), 3);
}

#[tokio::test]
async fn test_apply_staging_manifest_invalid_files_to_add() {
    common_telemetry::init_default_ut_logging();
    test_apply_staging_manifest_invalid_files_to_add_with_format(false).await;
    test_apply_staging_manifest_invalid_files_to_add_with_format(true).await;
}

async fn test_apply_staging_manifest_invalid_files_to_add_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("invalid-files-to-add").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    range_expr("tag_0", 0, 50).as_json_str().unwrap(),
                ),
            }),
        )
        .await
        .unwrap();
    // Apply staging manifest with not exists manifest path.
    let err = engine
        .handle_request(
            region_id,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: range_expr("tag_0", 0, 50).as_json_str().unwrap(),
                central_region_id: RegionId::new(1, 0),
                manifest_path: "dummy".to_string(),
            }),
        )
        .await
        .unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::OpenDal { .. }
    );

    // Apply staging manifest with invalid bytes.
    let region = engine.get_region(region_id).unwrap();
    let manager = region.region_ctx.manifest_lock_for_test().write().await;
    let manifest_storage = manager.store();
    let blob_store = manifest_storage.staging_storage().blob_storage();
    blob_store
        .put("invalid_bytes", b"invalid_bytes".to_vec())
        .await
        .unwrap();
    drop(manager);
    let err = engine
        .handle_request(
            region_id,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: range_expr("tag_0", 0, 50).as_json_str().unwrap(),
                central_region_id: region_id,
                manifest_path: "invalid_bytes".to_string(),
            }),
        )
        .await
        .unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::SerdeJson { .. }
    );
}

#[tokio::test]
async fn test_apply_staging_manifest_change_edit_different_columns_fails() {
    test_apply_staging_manifest_change_edit_different_columns_fails_with_format(false).await;
    test_apply_staging_manifest_change_edit_different_columns_fails_with_format(true).await;
}

async fn test_apply_staging_manifest_change_edit_different_columns_fails_with_format(
    flat_format: bool,
) {
    let mut env = TestEnv::with_prefix("apply-change-edit-different-columns").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(2, 2);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let rows_data = Rows {
        schema: column_schemas,
        rows: build_rows(0, 3),
    };
    put_rows(&engine, region_id, rows_data).await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();

    let partition_expr = range_expr("tag_0", 0, 50).as_json_str().unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    partition_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();

    let remap_result = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
            region_id,
            input_regions: vec![region_id],
            region_mapping: [(region_id, vec![region_id])].into_iter().collect(),
            new_partition_exprs: [(region_id, partition_expr.clone())].into_iter().collect(),
        })
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    let mut manager = region.region_ctx.manifest_lock_for_test().write().await;
    let manifest_storage = manager.store();
    let blob_store = manifest_storage.staging_storage().blob_storage();
    let remap_manifest_path = remap_result.manifest_paths[&region_id].clone();
    let remap_manifest_bytes = blob_store.get(&remap_manifest_path).await.unwrap();
    manager.clear_staging_manifest_and_dir().await.unwrap();

    let mut changed_metadata = region.version().metadata.as_ref().clone();
    changed_metadata.column_metadatas.rotate_left(1);

    manager
        .update(
            RegionMetaActionList::new(vec![
                RegionMetaAction::Change(RegionChange {
                    metadata: Arc::new(changed_metadata),
                    sst_format: FormatType::PrimaryKey,
                    append_mode: None,
                }),
                RegionMetaAction::Edit(RegionEdit {
                    files_to_add: Vec::new(),
                    files_to_remove: Vec::new(),
                    timestamp_ms: None,
                    compaction_time_window: None,
                    flushed_entry_id: None,
                    flushed_sequence: None,
                    committed_sequence: None,
                    ..Default::default()
                }),
            ]),
            true,
        )
        .await
        .unwrap();
    blob_store
        .put(&remap_manifest_path, remap_manifest_bytes)
        .await
        .unwrap();
    drop(manager);

    let err = engine
        .handle_request(
            region_id,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr,
                central_region_id: region_id,
                manifest_path: remap_manifest_path,
            }),
        )
        .await
        .unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::Unexpected { .. }
    );
}

#[tokio::test]
async fn test_apply_staging_manifest_preserves_unflushed_memtable() {
    test_apply_staging_manifest_preserves_unflushed_memtable_with_format(false).await;
    test_apply_staging_manifest_preserves_unflushed_memtable_with_format(true).await;
}

async fn test_apply_staging_manifest_preserves_unflushed_memtable_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("apply-preserve-memtable").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(3, 1);
    let origin_partition_expr = float_range_expr("field_0", 0., 50.).as_json_str().unwrap();
    let request = CreateRequestBuilder::new()
        .partition_expr_json(Some(origin_partition_expr))
        .build();
    let column_schemas = rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let base_rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(0, 3),
    };
    put_rows(&engine, region_id, base_rows).await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();

    let partition_expr = float_range_expr("field_0", 0., 100.).as_json_str().unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    partition_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();

    let expected_version = partition_expr_version(Some(&partition_expr));
    let unflushed_rows = Rows {
        schema: column_schemas,
        rows: build_rows(3, 6),
    };
    engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows: unflushed_rows,
                hint: None,
                partition_expr_version: Some(expected_version),
            }),
        )
        .await
        .unwrap();

    let remap_result = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
            region_id,
            input_regions: vec![region_id],
            region_mapping: [(region_id, vec![region_id])].into_iter().collect(),
            new_partition_exprs: [(region_id, partition_expr.clone())].into_iter().collect(),
        })
        .await
        .unwrap();

    engine
        .handle_request(
            region_id,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr,
                central_region_id: region_id,
                manifest_path: remap_result.manifest_paths[&region_id].clone(),
            }),
        )
        .await
        .unwrap();

    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    assert!(
        scanner.num_memtables() > 0,
        "unflushed memtable should be preserved after apply staging manifest"
    );
    let batches = RecordBatches::try_collect(scanner.scan().await.unwrap())
        .await
        .unwrap();
    let total_rows: usize = batches.iter().map(|rb| rb.num_rows()).sum();
    assert_eq!(total_rows, 6, "rows from memtable should remain readable");
}

#[rstest::rstest]
#[case::standalone(false)]
#[case::shared(true)]
#[tokio::test]
async fn test_split_preserves_partition_filtering(#[case] use_remap_staging_blob: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("split-duplicate").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let source_region_id = RegionId::new(1, 1);
    let target_region_id_1 = RegionId::new(1, 1);
    let target_region_id_2 = RegionId::new(1, 3);

    // Use field_0 (i64) for partitioning.
    let source_partition_expr = col("field_0").lt(Value::from(10.00));
    let target_partition_expr_1 = col("field_0").lt(Value::from(5.00));
    let target_partition_expr_2 = col("field_0")
        .gt_eq(Value::from(5.00))
        .and(col("field_0").lt(Value::from(10.00)));

    let request = CreateRequestBuilder::new()
        .partition_expr_json(Some(source_partition_expr.as_json_str().unwrap()))
        .build();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(source_region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Insert 0..10
    let rows_data = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(0, 10),
    };
    put_rows(&engine, source_region_id, rows_data).await;
    engine
        .handle_request(
            source_region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();

    let source_region = engine.get_region(source_region_id).unwrap();
    let source_manifest = source_region.region_ctx.manifest().await;
    let source_file_count = source_manifest.files.len();
    assert_eq!(source_file_count, 1);

    engine
        .handle_request(
            source_region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    target_partition_expr_1.as_json_str().unwrap(),
                ),
            }),
        )
        .await
        .unwrap();

    let remap_result = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob,
            split_phase: None,
            region_id: source_region_id,
            input_regions: vec![source_region_id],
            region_mapping: [(
                source_region_id,
                vec![target_region_id_1, target_region_id_2],
            )]
            .into_iter()
            .collect(),
            new_partition_exprs: [
                (
                    target_region_id_1,
                    target_partition_expr_1.as_json_str().unwrap(),
                ),
                (
                    target_region_id_2,
                    target_partition_expr_2.as_json_str().unwrap(),
                ),
            ]
            .into_iter()
            .collect(),
        })
        .await
        .unwrap();

    assert_eq!(
        remap_result.manifest_paths[&target_region_id_1]
            == remap_result.manifest_paths[&target_region_id_2],
        use_remap_staging_blob
    );

    let request = CreateRequestBuilder::new()
        .partition_expr_json(Some(target_partition_expr_2.as_json_str().unwrap()))
        .build();
    engine
        .handle_request(target_region_id_2, RegionRequest::Create(request))
        .await
        .unwrap();

    engine
        .handle_request(
            target_region_id_2,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    target_partition_expr_2.as_json_str().unwrap(),
                ),
            }),
        )
        .await
        .unwrap();

    engine
        .handle_request(
            target_region_id_2,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: target_partition_expr_2.as_json_str().unwrap(),
                central_region_id: source_region_id,
                manifest_path: remap_result.manifest_paths[&target_region_id_2].clone(),
            }),
        )
        .await
        .unwrap();

    engine
        .handle_request(
            target_region_id_1,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: target_partition_expr_1.as_json_str().unwrap(),
                central_region_id: source_region_id,
                manifest_path: remap_result.manifest_paths[&target_region_id_1].clone(),
            }),
        )
        .await
        .unwrap();

    let target_region_1 = engine.get_region(target_region_id_1).unwrap();
    let target_region_2 = engine.get_region(target_region_id_2).unwrap();
    let manifest_1 = target_region_1.region_ctx.manifest().await;
    let manifest_2 = target_region_2.region_ctx.manifest().await;

    assert_eq!(manifest_1.files.len(), source_file_count);
    assert_eq!(manifest_2.files.len(), source_file_count);

    let file_id = *source_manifest.files.keys().next().unwrap();
    let historical_expr = source_manifest.files[&file_id]
        .partition_expr
        .as_ref()
        .unwrap();
    for (region, manifest) in [
        (&target_region_1, &manifest_1),
        (&target_region_2, &manifest_2),
    ] {
        let meta = &manifest.files[&file_id];
        assert_eq!(Some(&source_partition_expr), meta.partition_expr.as_deref());
        assert!(MetadataRef::ptr_eq(
            historical_expr,
            meta.partition_expr.as_ref().unwrap()
        ));
        let version = region.version();
        let handle = version
            .ssts
            .levels()
            .iter()
            .flat_map(|level| level.files())
            .find(|file| file.file_id() == meta.file_id())
            .unwrap();
        assert!(std::ptr::eq(meta.as_ref(), handle.meta_ref()));
    }

    // Each target must return only the rows in its partition.
    let scan_request = ScanRequest::default();
    let stream = engine
        .scan_to_stream(target_region_id_1, scan_request)
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();

    let expected = "+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 0     | 0.0     | 1970-01-01T00:00:00 |
| 1     | 1.0     | 1970-01-01T00:00:01 |
| 2     | 2.0     | 1970-01-01T00:00:02 |
| 3     | 3.0     | 1970-01-01T00:00:03 |
| 4     | 4.0     | 1970-01-01T00:00:04 |
+-------+---------+---------------------+";
    assert_eq!(
        batches.pretty_print().unwrap(),
        expected,
        "actual: {}",
        batches.pretty_print().unwrap()
    );

    let stream = engine
        .scan_to_stream(target_region_id_2, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();

    let expected = "+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 5     | 5.0     | 1970-01-01T00:00:05 |
| 6     | 6.0     | 1970-01-01T00:00:06 |
| 7     | 7.0     | 1970-01-01T00:00:07 |
| 8     | 8.0     | 1970-01-01T00:00:08 |
| 9     | 9.0     | 1970-01-01T00:00:09 |
+-------+---------+---------------------+";
    assert_eq!(
        batches.pretty_print().unwrap(),
        expected,
        "actual: {}",
        batches.pretty_print().unwrap()
    );
    // Independent manifest recovery must preserve the SST's historical expression.
    for region_id in [target_region_id_1, target_region_id_2] {
        reopen_region(
            &engine,
            region_id,
            "test".to_string(),
            true,
            Default::default(),
        )
        .await;
    }
    let recovered_1 = engine
        .get_region(target_region_id_1)
        .unwrap()
        .region_ctx
        .manifest()
        .await;
    let recovered_2 = engine
        .get_region(target_region_id_2)
        .unwrap()
        .region_ctx
        .manifest()
        .await;
    assert!(MetadataRef::ptr_eq(
        recovered_1.files[&file_id].partition_expr.as_ref().unwrap(),
        recovered_2.files[&file_id].partition_expr.as_ref().unwrap(),
    ));
    assert_eq!(
        Some(&source_partition_expr),
        recovered_2.files[&file_id].partition_expr.as_deref()
    );
    let stream = engine
        .scan_to_stream(target_region_id_2, ScanRequest::default())
        .await
        .unwrap();
    let recovered_batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(expected, recovered_batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_merge_repartition_data_integrity() {
    common_telemetry::init_default_ut_logging();

    let mut env = TestEnv::with_prefix("merge-data").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    // Merge R1 and R2 into R1.
    let source_region_id_1 = RegionId::new(1, 1);
    let source_region_id_2 = RegionId::new(1, 2);
    // Target is same as Source 1
    let target_region_id = source_region_id_1;

    let source_partition_expr_1 = col("field_0")
        .gt_eq(Value::from(0.00))
        .and(col("field_0").lt(Value::from(10.00)));
    let source_partition_expr_2 = col("field_0").gt_eq(Value::from(10.00));
    // Target covers both
    let target_partition_expr = col("field_0").gt_eq(Value::from(0.00));

    let request = CreateRequestBuilder::new()
        .partition_expr_json(Some(source_partition_expr_1.as_json_str().unwrap()))
        .build();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(source_region_id_1, RegionRequest::Create(request))
        .await
        .unwrap();

    let request = CreateRequestBuilder::new()
        .partition_expr_json(Some(source_partition_expr_2.as_json_str().unwrap()))
        .build();
    engine
        .handle_request(source_region_id_2, RegionRequest::Create(request))
        .await
        .unwrap();

    // Insert data into R1: 0..5
    let rows_data = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(0, 5),
    };
    put_rows(&engine, source_region_id_1, rows_data).await;
    engine
        .handle_request(
            source_region_id_1,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();

    // Insert data into R2: 10..15
    let rows_data = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(10, 15),
    };
    put_rows(&engine, source_region_id_2, rows_data).await;
    engine
        .handle_request(
            source_region_id_2,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();

    let source_region_1 = engine.get_region(source_region_id_1).unwrap();
    let source_region_2 = engine.get_region(source_region_id_2).unwrap();
    let source_manifest_1 = source_region_1.region_ctx.manifest().await;
    let source_manifest_2 = source_region_2.region_ctx.manifest().await;
    let source_1_file_count = source_manifest_1.files.len();
    let source_2_file_count = source_manifest_2.files.len();
    assert_eq!(source_1_file_count, 1);
    assert_eq!(source_2_file_count, 1);

    // Enter staging for target (R1)
    engine
        .handle_request(
            target_region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    target_partition_expr.as_json_str().unwrap(),
                ),
            }),
        )
        .await
        .unwrap();

    // Remap: R1 -> R1, R2 -> R1
    let remap_result = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: true,
            split_phase: None,
            region_id: target_region_id,
            input_regions: vec![source_region_id_1, source_region_id_2],
            region_mapping: [
                (source_region_id_1, vec![target_region_id]),
                (source_region_id_2, vec![target_region_id]),
            ]
            .into_iter()
            .collect(),
            new_partition_exprs: [(
                target_region_id,
                target_partition_expr.as_json_str().unwrap(),
            )]
            .into_iter()
            .collect(),
        })
        .await
        .unwrap();

    assert_eq!(remap_result.manifest_paths.len(), 1);

    let target_region = engine.get_region(target_region_id).unwrap();
    let manager = target_region
        .region_ctx
        .manifest_lock_for_test()
        .write()
        .await;
    let manifest_storage = manager.store();
    let blob_store = manifest_storage.staging_storage().blob_storage();

    let blob_bytes = blob_store
        .get(&remap_result.manifest_paths[&target_region_id])
        .await
        .unwrap();
    let blob = serde_json::from_slice::<RemapStagingBlob>(&blob_bytes).unwrap();
    assert_eq!(
        blob.partition_exprs,
        [(
            target_region_id,
            target_partition_expr.as_json_str().unwrap()
        )]
        .into()
    );

    assert_eq!(
        blob.files.len(),
        source_1_file_count + source_2_file_count,
        "Staging blob should have all files from both source regions"
    );

    drop(manager);

    engine
        .handle_request(
            target_region_id,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: target_partition_expr.as_json_str().unwrap(),
                central_region_id: target_region_id,
                manifest_path: remap_result.manifest_paths[&target_region_id].clone(),
            }),
        )
        .await
        .unwrap();

    let target_region = engine.get_region(target_region_id).unwrap();
    let manifest = target_region.region_ctx.manifest().await;

    assert_eq!(
        manifest.files.len(),
        source_1_file_count + source_2_file_count,
        "After applying staging manifest, target region should have all files"
    );

    // A table-scoped pool must preserve both source partition expressions after merge.
    for source in [&source_manifest_1, &source_manifest_2] {
        for (file_id, source_meta) in &source.files {
            let imported = &manifest.files[file_id];
            assert_eq!(source_meta.partition_expr, imported.partition_expr);
            assert!(MetadataRef::ptr_eq(
                source_meta.partition_expr.as_ref().unwrap(),
                imported.partition_expr.as_ref().unwrap(),
            ));
        }
    }

    let scan_request = ScanRequest::default();
    let stream = engine
        .scan_to_stream(target_region_id, scan_request)
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();

    let expected = "+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 0     | 0.0     | 1970-01-01T00:00:00 |
| 1     | 1.0     | 1970-01-01T00:00:01 |
| 2     | 2.0     | 1970-01-01T00:00:02 |
| 3     | 3.0     | 1970-01-01T00:00:03 |
| 4     | 4.0     | 1970-01-01T00:00:04 |
| 10    | 10.0    | 1970-01-01T00:00:10 |
| 11    | 11.0    | 1970-01-01T00:00:11 |
| 12    | 12.0    | 1970-01-01T00:00:12 |
| 13    | 13.0    | 1970-01-01T00:00:13 |
| 14    | 14.0    | 1970-01-01T00:00:14 |
+-------+---------+---------------------+";
    assert_eq!(
        batches.pretty_print().unwrap(),
        expected,
        "actual: {}",
        batches.pretty_print().unwrap()
    );
}

/// The end commit fails after its delta landed (a lost response) or before. The retry writes the
/// same delta at the next version, and a reopen sees one commit.
#[rstest::rstest]
#[case::landed(true)]
#[case::not_landed(false)]
#[tokio::test]
async fn test_apply_staging_manifest_retries_failed_commit(#[case] landed: bool) {
    let faults = DeltaFaults::default();
    let mut env = TestEnv::with_prefix("apply-failed-commit")
        .await
        .with_mock_layer(faults.layer());
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(2, 2);
    let request = CreateRequestBuilder::new().build();
    let table_dir = request.table_dir.clone();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: build_rows(0, 3),
        },
    )
    .await;
    engine
        .handle_request(region_id, RegionRequest::Flush(Default::default()))
        .await
        .unwrap();
    let partition_expr = range_expr("tag_0", 0, 50).as_json_str().unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    partition_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();
    let remap_result = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
            region_id,
            input_regions: vec![region_id],
            region_mapping: [(region_id, vec![region_id])].into_iter().collect(),
            new_partition_exprs: [(region_id, partition_expr.clone())].into_iter().collect(),
        })
        .await
        .unwrap();
    let apply = || {
        RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
            partition_expr: partition_expr.clone(),
            central_region_id: region_id,
            manifest_path: remap_result.manifest_paths[&region_id].clone(),
        })
    };
    let region = engine.get_region(region_id).unwrap();
    let version = region.region_ctx.manifest_version().await;

    if landed {
        faults.lose_next_response();
    } else {
        faults.fail_next_write();
    }
    // The region stays staging and keeps its edits for a retry.
    let err = engine.handle_request(region_id, apply()).await.unwrap_err();
    assert_eq!(RetryHint::Retryable, err.retry_hint());
    assert!(region.is_staging());
    // Until the retry, another edit is refused without closing the region.
    let edit = RegionEdit {
        files_to_add: vec![
            FileMeta {
                region_id,
                file_id: FileId::random(),
                ..Default::default()
            }
            .into(),
        ],
        ..Default::default()
    };
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let edit = crate::request::RegionEditRequest::new(region_id, edit, true, sender)
        .for_staging(partition_expr.clone());
    engine
        .inner
        .workers
        .submit_to_worker(region_id, crate::request::WorkerRequest::EditRegion(edit))
        .await
        .unwrap();
    let err = receiver.await.unwrap().unwrap_err();
    assert_eq!(RetryHint::Retryable, err.retry_hint());
    assert!(region.is_staging());
    assert!(
        !region
            .region_ctx
            .manifest_lock_for_test()
            .read()
            .await
            .is_stopped()
    );

    // The retry writes the same delta at the next version.
    engine.handle_request(region_id, apply()).await.unwrap();
    assert!(!region.is_staging());
    let committed = region.region_ctx.manifest().await;
    assert_eq!(version + 2, committed.manifest_version);
    assert_eq!(
        Some(partition_expr.as_str()),
        committed.metadata.partition_expr.as_deref()
    );
    let deltas = region
        .region_ctx
        .manifest_lock_for_test()
        .read()
        .await
        .store()
        .fetch_manifests(version + 1, version + 3)
        .await
        .unwrap();
    if landed {
        assert_eq!(
            vec![version + 1, version + 2],
            deltas.iter().map(|(v, _)| *v).collect::<Vec<_>>()
        );
        assert_eq!(deltas[0].1, deltas[1].1);
    } else {
        assert_eq!(
            vec![version + 2],
            deltas.iter().map(|(v, _)| *v).collect::<Vec<_>>()
        );
    }

    // A reopen replays the deltas as one commit.
    reopen_region(&engine, region_id, table_dir, true, Default::default()).await;
    let reopened = engine
        .get_region(region_id)
        .unwrap()
        .region_ctx
        .manifest()
        .await;
    assert_eq!(version + 2, reopened.manifest_version);
    assert_eq!(committed.files, reopened.files);
    assert_eq!(
        committed.metadata.partition_expr,
        reopened.metadata.partition_expr
    );
}

fn tag_below(end: &str) -> String {
    col("tag_0").lt(Value::from(end)).as_json_str().unwrap()
}

fn tag_between(start: &str, end: &str) -> String {
    col("tag_0")
        .gt_eq(Value::from(start))
        .and(col("tag_0").lt(Value::from(end)))
        .as_json_str()
        .unwrap()
}

async fn create_partition(
    engine: &crate::engine::MitoEngine,
    region_id: RegionId,
    partition_expr: &str,
    options: &[(&str, &str)],
) {
    let mut builder =
        CreateRequestBuilder::new().partition_expr_json(Some(partition_expr.to_string()));
    for (key, value) in options {
        builder = builder.insert_option(key, value);
    }
    engine
        .handle_request(region_id, RegionRequest::Create(builder.build()))
        .await
        .unwrap();
}

/// Writes `value` at second 0 for `tag`.
async fn put_partition(
    engine: &crate::engine::MitoEngine,
    region_id: RegionId,
    partition_expr: &str,
    tag: &str,
    value: usize,
) {
    let request = RegionPutRequest {
        skip_wal: false,
        rows: Rows {
            schema: rows_schema(&CreateRequestBuilder::new().build()),
            rows: build_rows_for_key(tag, 0, 1, value),
        },
        hint: None,
        partition_expr_version: Some(partition_expr_version(Some(partition_expr))),
    };
    engine
        .handle_request(region_id, RegionRequest::Put(request))
        .await
        .unwrap();
}

async fn enter_staging(
    engine: &crate::engine::MitoEngine,
    region_id: RegionId,
    partition_directive: StagingPartitionDirective,
) {
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                partition_directive,
                requirements: RegionRequirements::empty(),
            }),
        )
        .await
        .unwrap();
}

/// Remaps the files of `sources` to `targets` and imports them. The first target is the central
/// region.
async fn import_files(
    engine: &crate::engine::MitoEngine,
    sources: &[RegionId],
    targets: &[(RegionId, &str)],
) {
    let central_region_id = targets[0].0;
    let target_ids = targets.iter().map(|(id, _)| *id).collect::<Vec<_>>();
    let paths = engine
        .remap_manifests(RemapManifestsRequest {
            region_id: central_region_id,
            input_regions: sources.to_vec(),
            region_mapping: sources
                .iter()
                .map(|source| (*source, target_ids.clone()))
                .collect(),
            new_partition_exprs: targets
                .iter()
                .map(|(id, expr)| (*id, expr.to_string()))
                .collect(),
            use_remap_staging_blob: true,
            split_phase: None,
            validate_only: false,
        })
        .await
        .unwrap()
        .manifest_paths;
    for (region_id, partition_expr) in targets.iter().rev() {
        engine
            .handle_request(
                *region_id,
                RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                    partition_expr: partition_expr.to_string(),
                    central_region_id,
                    manifest_path: paths[region_id].clone(),
                }),
            )
            .await
            .unwrap();
    }
}

/// Splits `source` into itself and `new_region` without concurrent writes.
async fn split_region(
    engine: &crate::engine::MitoEngine,
    source: (RegionId, &str),
    new_region: (RegionId, &str),
) {
    for (region_id, partition_expr) in [source, new_region] {
        let directive = StagingPartitionDirective::UpdatePartitionExpr(partition_expr.to_string());
        enter_staging(engine, region_id, directive).await;
    }
    import_files(engine, &[source.0], &[source, new_region]).await;
}

/// Returns the sequence of the only file of `region_id` that `creator` wrote.
async fn file_sequence(
    engine: &crate::engine::MitoEngine,
    region_id: RegionId,
    creator: RegionId,
) -> u64 {
    let region = engine.get_region(region_id).unwrap();
    let manifest = region.region_ctx.manifest().await;
    let mut files = manifest
        .files
        .values()
        .filter(|file| file.region_id == creator);
    let sequence = files.next().unwrap().sequence.unwrap().get();
    assert!(files.next().is_none());
    sequence
}

/// Returns the values of `field_0`, sorted.
async fn scan_values(
    engine: &crate::engine::MitoEngine,
    region_id: RegionId,
    request: ScanRequest,
) -> Vec<f64> {
    let stream = engine.scan_to_stream(region_id, request).await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let mut values = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("field_0")
                .unwrap()
                .as_primitive::<Float64Type>()
                .values()
                .to_vec()
        })
        .collect::<Vec<_>>();
    values.sort_by(f64::total_cmp);
    values
}

#[rstest::rstest]
#[case::flat(true)]
#[case::primary_key(false)]
#[tokio::test]
async fn test_split_import_keeps_newer_target_rows(#[case] flat_format: bool) {
    let mut env = TestEnv::with_prefix("split-import-order").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let (source, target) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let (all, low, high) = (tag_below("z"), tag_below("m"), tag_between("m", "z"));
    create_partition(&engine, source, &all, &[]).await;
    put_partition(&engine, source, &all, "a", 1).await;
    flush_region(&engine, source, None).await;

    // The new region takes writes before it enters staging.
    create_partition(&engine, target, &low, &[]).await;
    put_partition(&engine, target, &low, "a", 90).await;
    split_region(&engine, (source, &high), (target, &low)).await;

    assert_eq!(file_sequence(&engine, target, source).await, 1);
    assert_eq!(file_sequence(&engine, target, target).await, 2);
    assert_target_value(&engine, target, 90.0).await;
    reopen_region(
        &engine,
        target,
        "test".to_string(),
        true,
        Default::default(),
    )
    .await;
    assert_target_value(&engine, target, 90.0).await;
}

#[rstest::rstest]
#[case::flat(true)]
#[case::primary_key(false)]
#[tokio::test]
async fn test_merge_import_keeps_newer_target_rows(#[case] flat_format: bool) {
    let mut env = TestEnv::with_prefix("merge-import-order").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let (target, source) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let (all, low, high) = (tag_below("z"), tag_below("m"), tag_between("m", "z"));
    create_partition(&engine, target, &low, &[]).await;
    create_partition(&engine, source, &high, &[]).await;
    put_partition(&engine, source, &high, "x", 1).await;
    put_partition(&engine, source, &high, "y", 5).await;
    flush_region(&engine, source, None).await;

    let directive = StagingPartitionDirective::UpdatePartitionExpr(all.clone());
    enter_staging(&engine, target, directive).await;
    enter_staging(&engine, source, StagingPartitionDirective::RejectAllWrites).await;
    put_partition(&engine, target, &all, "x", 90).await;
    import_files(&engine, &[target, source], &[(target, &all)]).await;

    let values = scan_values(&engine, target, ScanRequest::default()).await;
    assert_eq!(values, [5.0, 90.0]);
    reopen_region(
        &engine,
        target,
        "test".to_string(),
        true,
        Default::default(),
    )
    .await;
    let values = scan_values(&engine, target, ScanRequest::default()).await;
    assert_eq!(values, [5.0, 90.0]);
}

/// The region holds imported files and newer rows of its own when it is split again.
#[tokio::test]
async fn test_second_split_keeps_order_of_existing_files() {
    let mut env = TestEnv::with_prefix("second-split-order").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let ids = [1, 2, 3].map(|number| RegionId::new(1, number));
    let (all, low, high) = (tag_below("z"), tag_below("m"), tag_between("m", "z"));
    create_partition(&engine, ids[0], &all, &[]).await;
    put_partition(&engine, ids[0], &all, "a", 1).await;
    flush_region(&engine, ids[0], None).await;
    create_partition(&engine, ids[1], &low, &[]).await;
    put_partition(&engine, ids[1], &low, "a", 90).await;
    split_region(&engine, (ids[0], &high), (ids[1], &low)).await;
    let imported = file_sequence(&engine, ids[1], ids[0]).await;
    let own = file_sequence(&engine, ids[1], ids[1]).await;

    let (kept, moved) = (tag_below("f"), tag_between("f", "m"));
    create_partition(&engine, ids[2], &moved, &[]).await;
    split_region(&engine, (ids[1], &kept), (ids[2], &moved)).await;

    assert_eq!(file_sequence(&engine, ids[1], ids[0]).await, imported);
    assert_eq!(file_sequence(&engine, ids[1], ids[1]).await, own);
    assert_target_value(&engine, ids[1], 90.0).await;
}

#[rstest::rstest]
#[case::before_first_write(true)]
#[case::after_first_write(false)]
#[tokio::test]
async fn test_import_after_target_reopen_keeps_newer_rows(#[case] reopen_first: bool) {
    let mut env = TestEnv::with_prefix("reopen-import-order").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let (source, target) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let (all, low, high) = (tag_below("z"), tag_below("m"), tag_between("m", "z"));
    create_partition(&engine, source, &all, &[]).await;
    put_partition(&engine, source, &all, "a", 1).await;
    flush_region(&engine, source, None).await;

    create_partition(&engine, target, &low, &[]).await;
    if !reopen_first {
        put_partition(&engine, target, &low, "a", 90).await;
    }
    reopen_region(
        &engine,
        target,
        "test".to_string(),
        true,
        Default::default(),
    )
    .await;
    if reopen_first {
        put_partition(&engine, target, &low, "a", 90).await;
    }
    split_region(&engine, (source, &high), (target, &low)).await;

    assert_eq!(file_sequence(&engine, target, source).await, 1);
    assert_eq!(file_sequence(&engine, target, target).await, 2);
    assert_target_value(&engine, target, 90.0).await;
}

/// An append-only Narthex region still drops duplicates when it reads raw series.
#[tokio::test]
async fn test_narthex_raw_read_after_split_keeps_newer_target_row() {
    let mut env = TestEnv::with_prefix("split-narthex-raw-read").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let (source, target) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let tsid = || col(DATA_SCHEMA_TSID_COLUMN_NAME);
    let all = tsid().lt(Value::UInt64(9)).as_json_str().unwrap();
    let low = tsid().lt(Value::UInt64(8)).as_json_str().unwrap();
    let high = tsid()
        .gt_eq(Value::UInt64(8))
        .and(tsid().lt(Value::UInt64(9)))
        .as_json_str()
        .unwrap();
    // Only the source has a sample at 2000.
    for (region_id, partition_expr, samples) in [
        (source, &all, vec![(1000, 1.0), (2000, 2.0)]),
        (target, &low, vec![(1000, 90.0)]),
    ] {
        let mut request = sparse_metric_create_request("narthex");
        request
            .options
            .insert("append_mode".to_string(), "true".to_string());
        request.partition_expr_json = Some(partition_expr.clone());
        engine
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        let metadata = engine.get_region(region_id).unwrap().metadata();
        let key = new_sparse_primary_key(&["a"], &metadata, 42, 7);
        for (ts, value) in samples {
            engine
                .handle_request(region_id, sparse_metric_put(key.clone(), ts, Some(value)))
                .await
                .unwrap();
        }
        flush_region(&engine, region_id, None).await;
    }
    split_region(&engine, (source, &high), (target, &low)).await;

    let request = ScanRequest {
        distribution: Some(TimeSeriesDistribution::PerSeries),
        ..Default::default()
    };
    let scanner = engine.handle_query(target, request).await.unwrap();
    let labels = RawLabelSource::PrimaryKey {
        metric_name: Arc::from("metric"),
        physical_metadata: scanner.metadata(),
        logical_tags: Arc::from([BoundTag {
            column_id: 0,
            name: Arc::from("tag_0"),
        }]),
    };
    let series = scanner
        .prepare_series(
            &QueryScanContext::default(),
            &ExecutionPlanMetricsSet::new(),
            &labels,
        )
        .await
        .unwrap()
        .unwrap();
    let chunks = series
        .read_series(0..series.num_series())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut samples = Vec::new();
    for chunk in &chunks {
        for row in 0..chunk.time.len() {
            let SampleRef::Float(value) = chunk.fields.get(0).unwrap().sample(row) else {
                panic!("expected a float");
            };
            samples.push((chunk.time.timestamp(row).unwrap(), value));
        }
    }
    assert_eq!(samples, [(1000, 90.0), (2000, 2.0)]);
}

/// An exact sequence scan that continues after the split reads the imported files. Files the
/// source keeps are not new and must not show up again.
#[tokio::test]
async fn test_incremental_scan_after_split_reads_imported_files() {
    let mut env = TestEnv::with_prefix("split-incremental-scan").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let (source, target) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let (all, low, high) = (tag_below("z"), tag_below("m"), tag_between("m", "z"));
    let options = [("append_mode", "true"), ("preserve_row_sequence", "true")];
    create_partition(&engine, source, &all, &options).await;
    put_partition(&engine, source, &all, "a", 1).await;
    put_partition(&engine, source, &all, "x", 2).await;
    flush_region(&engine, source, None).await;
    create_partition(&engine, target, &low, &options).await;
    put_partition(&engine, target, &low, "a", 80).await;

    let committed = |region_id| {
        engine
            .get_region(region_id)
            .unwrap()
            .find_committed_sequence()
    };
    let scan_after = |min| ScanRequest {
        exact_sequence_range: true,
        memtable_min_sequence: Some(min),
        memtable_max_sequence: Some(100),
        ..Default::default()
    };
    let target_checkpoint = committed(target);
    assert_eq!((committed(source), target_checkpoint), (2, 1));
    let values = scan_values(&engine, target, scan_after(0)).await;
    assert_eq!(values, [80.0]);

    split_region(&engine, (source, &high), (target, &low)).await;
    put_partition(&engine, target, &low, "a", 90).await;
    put_partition(&engine, source, &high, "x", 3).await;

    let values = scan_values(&engine, target, scan_after(target_checkpoint)).await;
    assert_eq!(values, [1.0, 90.0]);
    // Inside the range of the file the source keeps, so the scan needs its row sequences.
    let values = scan_values(&engine, source, scan_after(1)).await;
    assert_eq!(values, [2.0, 3.0]);
}
