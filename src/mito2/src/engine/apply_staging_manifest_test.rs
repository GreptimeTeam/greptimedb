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
use std::{assert_matches, fs};

use api::v1::Rows;
use api::v1::region::{StrictWindow, compact_request};
use common_error::ext::{ErrorExt, RetryHint};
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
    SettableRegionRoleState,
};
use store_api::region_request::{
    ApplyStagingManifestRequest, EnterStagingRequest, RegionCompactRequest, RegionFlushRequest,
    RegionPutRequest, RegionRequest, StagingPartitionDirective,
};
use store_api::storage::{FileId, RegionId, TimeSeriesDistribution};

use super::ScanRequest;
use crate::config::MitoConfig;
use crate::error::Error;
use crate::manifest::action::{
    RegionChange, RegionEdit, RegionManifest, RegionMetaAction, RegionMetaActionList,
    RemapStagingBlob,
};
use crate::sst::FormatType;
use crate::sst::file::FileMeta;
use crate::sst::file_metadata::MetadataRef;
use crate::test_util::sst_util::new_sparse_primary_key;
use crate::test_util::{
    CreateRequestBuilder, DeltaFaults, TestEnv, build_rows, build_rows_for_key, flush_region,
    put_rows, reopen_region, rows_schema, sparse_metric_create_request, sparse_metric_put,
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
        .manifest_ctx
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
    let manifest = region.manifest_ctx.manifest().await;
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
        .manifest_ctx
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
        .manifest_ctx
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
    let manifest = reopened.manifest_ctx.manifest().await;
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
    let values = scan_values(engine, region_id, ScanRequest::default()).await;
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
    let manager = region.manifest_ctx.manifest_manager.write().await;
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
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    range_expr("tag_0", 0, 50).as_json_str().unwrap(),
                ),
            }),
        )
        .await
        .unwrap();
    // Before apply staging manifest, the files should be empty
    let region = engine.get_region(new_region_id_1).unwrap();
    let manifest = region.manifest_ctx.manifest().await;
    assert_eq!(manifest.files.len(), 0);
    let staging_manifest = region.manifest_ctx.staging_manifest().await.unwrap();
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
    let manifest = region.manifest_ctx.manifest().await;
    assert_eq!(manifest.files.len(), 3);
    assert!(region.is_writable());
    assert!(!region.is_staging());
    // The manifest partition expr should be the same as the request.
    assert_eq!(
        manifest.metadata.partition_expr.as_ref().unwrap(),
        &range_expr("tag_0", 0, 50).as_json_str().unwrap()
    );
    // The staging manifest should be cleared.
    let staging_manifest = region.manifest_ctx.staging_manifest().await;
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
    let manager = region.manifest_ctx.manifest_manager.write().await;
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
    let manifest = region.manifest_ctx.manifest().await;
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
    let manager = region.manifest_ctx.manifest_manager.write().await;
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
    let mut manager = region.manifest_ctx.manifest_manager.write().await;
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
    let source_manifest = source_region.manifest_ctx.manifest().await;
    let source_file_count = source_manifest.files.len();
    assert_eq!(source_file_count, 1);

    engine
        .handle_request(
            source_region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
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
    let manifest_1 = target_region_1.manifest_ctx.manifest().await;
    let manifest_2 = target_region_2.manifest_ctx.manifest().await;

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
        .manifest_ctx
        .manifest()
        .await;
    let recovered_2 = engine
        .get_region(target_region_id_2)
        .unwrap()
        .manifest_ctx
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
    let source_manifest_1 = source_region_1.manifest_ctx.manifest().await;
    let source_manifest_2 = source_region_2.manifest_ctx.manifest().await;
    let source_1_file_count = source_manifest_1.files.len();
    let source_2_file_count = source_manifest_2.files.len();
    assert_eq!(source_1_file_count, 1);
    assert_eq!(source_2_file_count, 1);

    // Enter staging for target (R1)
    engine
        .handle_request(
            target_region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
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
    let manager = target_region.manifest_ctx.manifest_manager.write().await;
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
    let manifest = target_region.manifest_ctx.manifest().await;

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
    let version = region.manifest_ctx.manifest_version().await;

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
            .manifest_ctx
            .manifest_manager
            .read()
            .await
            .is_stopped()
    );

    // The retry writes the same delta at the next version.
    engine.handle_request(region_id, apply()).await.unwrap();
    assert!(!region.is_staging());
    let committed = region.manifest_ctx.manifest().await;
    assert_eq!(version + 2, committed.manifest_version);
    assert_eq!(
        Some(partition_expr.as_str()),
        committed.metadata.partition_expr.as_deref()
    );
    let deltas = region
        .manifest_ctx
        .manifest_manager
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
        .manifest_ctx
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
    let paths = stage_import_files(engine, sources, targets).await;
    let central_region_id = targets[0].0;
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

async fn stage_import_files(
    engine: &crate::engine::MitoEngine,
    sources: &[RegionId],
    targets: &[(RegionId, &str)],
) -> std::collections::HashMap<RegionId, String> {
    let central_region_id = targets[0].0;
    let target_ids = targets.iter().map(|(id, _)| *id).collect::<Vec<_>>();
    engine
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
        .manifest_paths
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
    let manifest = region.manifest_ctx.manifest().await;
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
async fn test_split_preserves_source_overwrite_order(#[case] flat_format: bool) {
    let mut env = TestEnv::with_prefix("split-source-overwrite-order").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;

    let (source, target) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let (all, low, high) = (tag_below("z"), tag_below("m"), tag_between("m", "z"));
    let options = [
        ("compaction.type", "twcs"),
        ("compaction.twcs.active_window.trigger_file_num", "100"),
        ("compaction.twcs.inactive_window.trigger_file_num", "100"),
    ];

    create_partition(&engine, source, &all, &options).await;
    for (low_value, high_value) in [(10, 11), (20, 21)] {
        put_partition(&engine, source, &all, "a", low_value).await;
        put_partition(&engine, source, &all, "x", high_value).await;
        flush_region(&engine, source, None).await;
    }

    let source_manifest = engine
        .get_region(source)
        .unwrap()
        .manifest_ctx
        .manifest()
        .await;
    assert_eq!(
        source_manifest.files.len(),
        2,
        "the two versions must still be in separate SSTs"
    );
    assert_eq!(
        scan_values(&engine, source, ScanRequest::default()).await,
        [20.0, 21.0]
    );

    create_partition(&engine, target, &low, &options).await;
    split_region(&engine, (source, &high), (target, &low)).await;

    for (region_id, expected) in [(source, 21.0), (target, 20.0)] {
        let after_split = scan_values(&engine, region_id, ScanRequest::default()).await;
        reopen_region(
            &engine,
            region_id,
            "test".to_string(),
            true,
            Default::default(),
        )
        .await;
        let after_reopen = scan_values(&engine, region_id, ScanRequest::default()).await;

        assert_eq!(
            after_split,
            [expected],
            "after splitting region {region_id}"
        );
        assert_eq!(
            after_reopen,
            [expected],
            "after reopening region {region_id}"
        );
    }

    let mut source_files = source_manifest.files.values().collect::<Vec<_>>();
    source_files.sort_unstable_by_key(|file| file.sequence);
    let target_manifest = engine
        .get_region(target)
        .unwrap()
        .manifest_ctx
        .manifest()
        .await;
    let imported_sequences = source_files
        .iter()
        .map(|file| {
            target_manifest.files[&file.file_id]
                .sequence
                .map(|seq| seq.get())
        })
        .collect::<Vec<_>>();
    assert_eq!(imported_sequences, [Some(1), Some(2)]);
    assert_eq!(target_manifest.committed_sequence, Some(2));

    put_partition(&engine, target, &low, "a", 30).await;
    assert_target_value(&engine, target, 30.0).await;
    flush_region(&engine, target, None).await;
    reopen_region(
        &engine,
        target,
        "test".to_string(),
        true,
        Default::default(),
    )
    .await;
    assert_target_value(&engine, target, 30.0).await;
}

#[rstest::rstest]
#[case::lost_response(true)]
#[case::failed_write(false)]
#[tokio::test]
async fn test_split_preserves_import_order_on_commit_retry(#[case] landed: bool) {
    let faults = DeltaFaults::default();
    let mut env = TestEnv::with_prefix("split-import-commit-retry")
        .await
        .with_mock_layer(faults.layer());
    let engine = env
        .create_engine(MitoConfig {
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let (source, target) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let (all, low, high) = (tag_below("z"), tag_below("m"), tag_between("m", "z"));
    create_partition(&engine, source, &all, &[]).await;
    for value in [10, 20] {
        put_partition(&engine, source, &all, "a", value).await;
        put_partition(&engine, source, &all, "x", value).await;
        flush_region(&engine, source, None).await;
    }
    create_partition(&engine, target, &low, &[]).await;
    for (id, expr) in [(source, &high), (target, &low)] {
        enter_staging(
            &engine,
            id,
            StagingPartitionDirective::UpdatePartitionExpr(expr.clone()),
        )
        .await;
    }

    let paths = stage_import_files(&engine, &[source], &[(source, &high), (target, &low)]).await;
    let apply = || {
        RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
            partition_expr: low.clone(),
            central_region_id: source,
            manifest_path: paths[&target].clone(),
        })
    };
    if landed {
        faults.lose_next_response();
    } else {
        faults.fail_next_write();
    }
    let error = engine.handle_request(target, apply()).await.unwrap_err();
    assert_eq!(error.retry_hint(), RetryHint::Retryable);

    engine.handle_request(target, apply()).await.unwrap();
    reopen_region(
        &engine,
        target,
        "test".to_string(),
        true,
        Default::default(),
    )
    .await;
    assert_eq!(
        scan_values(&engine, target, ScanRequest::default()).await,
        [20.0]
    );

    let region = engine.get_region(target).unwrap();
    let manifest = region.manifest_ctx.manifest().await;
    let mut sequences = manifest
        .files
        .values()
        .map(|file| file.sequence.unwrap().get())
        .collect::<Vec<_>>();
    sequences.sort_unstable();
    assert_eq!(sequences, [1, 2]);
    assert_eq!(manifest.committed_sequence, Some(2));
}

#[rstest::rstest]
#[case::flat(true)]
#[case::primary_key(false)]
#[tokio::test]
async fn test_split_preserves_mixed_row_sequences(#[case] flat_format: bool) {
    let mut env = TestEnv::with_prefix("split-mixed-row-sequences").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let [source, target, child] = [1, 2, 3].map(|number| RegionId::new(1, number));
    let (all, low, high) = (tag_below("z"), tag_below("m"), tag_between("m", "z"));
    let (left, middle) = (tag_below("f"), tag_between("f", "m"));
    let options = [
        ("merge_mode", "last_non_null"),
        ("compaction.type", "twcs"),
        ("compaction.twcs.active_window.trigger_file_num", "100"),
        ("compaction.twcs.inactive_window.trigger_file_num", "100"),
    ];
    create_partition(&engine, source, &all, &options).await;

    // LastNonNull flushes retain the per-row sequences of this first SST.
    for (tag, value) in [("a", 10), ("b", 11), ("x", 12)] {
        put_partition(&engine, source, &all, tag, value).await;
    }
    flush_region(&engine, source, None).await;
    let first_files = current_file_ids(&engine, source);
    assert_eq!(first_files.len(), 1);
    let mixed_file_id = *first_files.iter().next().unwrap();

    put_partition(&engine, source, &all, "a", 20).await;
    flush_region(&engine, source, None).await;
    assert_eq!(current_file_ids(&engine, source).len(), 2);
    let source_frontier = engine
        .get_region(source)
        .unwrap()
        .version_control
        .committed_sequence();
    assert_eq!(
        scan_values(&engine, source, ScanRequest::default()).await,
        [11.0, 12.0, 20.0]
    );

    create_partition(&engine, target, &low, &options).await;
    split_region(&engine, (source, &high), (target, &low)).await;
    for (id, expected) in [(source, vec![12.0]), (target, vec![11.0, 20.0])] {
        reopen_region(&engine, id, "test".to_string(), true, Default::default()).await;
        assert_eq!(
            scan_values(&engine, id, ScanRequest::default()).await,
            expected
        );
    }

    let manifest = engine
        .get_region(target)
        .unwrap()
        .manifest_ctx
        .manifest()
        .await;
    assert_eq!(manifest.files[&mixed_file_id].sequence, None);
    assert_eq!(manifest.committed_sequence, Some(source_frontier));
    assert!(manifest.files.values().any(|file| {
        file.file_id != mixed_file_id && file.sequence.map(|seq| seq.get()) == Some(source_frontier)
    }));

    // A later write and another split mix the inherited files with a local SST.
    put_partition(&engine, target, &low, "a", 30).await;
    flush_region(&engine, target, None).await;
    create_partition(&engine, child, &left, &options).await;
    split_region(&engine, (target, &middle), (child, &left)).await;
    reopen_region(&engine, child, "test".to_string(), true, Default::default()).await;
    assert_eq!(
        scan_values(&engine, child, ScanRequest::default()).await,
        [11.0, 30.0]
    );
    let manifest = engine
        .get_region(child)
        .unwrap()
        .manifest_ctx
        .manifest()
        .await;
    assert_eq!(manifest.files[&mixed_file_id].sequence, None);

    engine
        .handle_request(
            child,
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
    let manifest = engine
        .get_region(child)
        .unwrap()
        .manifest_ctx
        .manifest()
        .await;
    assert!(!manifest.files.contains_key(&mixed_file_id));
    reopen_region(&engine, child, "test".to_string(), true, Default::default()).await;
    assert_eq!(
        scan_values(&engine, child, ScanRequest::default()).await,
        [11.0, 30.0]
    );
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
