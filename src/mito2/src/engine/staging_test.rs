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

//! Integration tests for staging state functionality.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use std::{assert_matches, fs};

use api::v1::{ArrowIpc, ColumnSchema, Rows};
use async_trait::async_trait;
use common_error::ext::{BoxedError, ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use common_function::utils::partition_expr_version;
use common_grpc::flight;
use common_recordbatch::RecordBatches;
use common_time::util::current_time_millis;
use datatypes::arrow::array::{ArrayRef, Float64Array, StringArray, TimestampMillisecondArray};
use datatypes::arrow::record_batch::RecordBatch;
use datatypes::value::Value;
use object_store::Buffer;
use object_store::layers::mock::{
    Delete, Deleter, Entry, Error as MockError, ErrorKind, List, Lister, Metadata, MockLayer,
    MockLayerBuilder, OpDelete, Result as MockResult, Write, Writer,
};
use partition::expr::{PartitionExpr, col};
use store_api::mito_engine_options::WRITE_BUFFER_SIZE_KEY;
use store_api::region_engine::{
    RegionEngine, RegionRole, RemapManifestsRequest, SetRegionRoleStateResponse,
    SettableRegionRoleState, SplitPhase,
};
use store_api::region_request::{
    ApplyStagingManifestRequest, EnterStagingRequest, RegionAlterRequest, RegionBulkInsertsRequest,
    RegionCloseRequest, RegionDropRequest, RegionFlushReason, RegionFlushRequest, RegionPutRequest,
    RegionRequest, RegionRequirements, RegionTruncateRequest, StagingPartitionDirective,
};
use store_api::storage::{FileId, RegionId, ScanRequest};
use tokio::sync::Notify;

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::basic_test::build_bulk_insert_request;
use crate::engine::lease_test::promote_to_await_leader_lease;
use crate::engine::listener::{
    CountingStallListener, EventListener, FlushListener, NotifyEnterStagingResultListener,
};
use crate::error::Error;
use crate::flush::WriteBufferManager;
use crate::manifest::action::{
    RegionChange, RegionEdit, RegionManifest, RegionMetaAction, RegionMetaActionList,
    RegionPartitionExprChange,
};
use crate::region::{LeaderState, MitoRegionRef, RegionState, StagingCommitOutcome};
use crate::request::{BackgroundNotify, RegionEditRequest, WorkerRequest};
use crate::sst::FormatType;
use crate::sst::file::FileMeta;
use crate::test_util::{
    CheckpointTaskBlocker, CreateRequestBuilder, Gate, MockWriteBufferManager, TestEnv,
    build_delete_rows, build_rows, delete_rows, delete_rows_schema, flush_region, put_rows,
    reopen_region, rows_schema,
};
use crate::time_provider::mock::MockTimeProvider;
use crate::worker::DROPPING_MARKER_FILE;
use crate::worker::MAX_INITIAL_CHECK_DELAY_SECS;
use crate::worker::write_test_hooks;

fn range_expr(col_name: &str, start: i64, end: i64) -> PartitionExpr {
    col(col_name)
        .gt_eq(Value::Int64(start))
        .and(col(col_name).lt(Value::Int64(end)))
}

pub(crate) fn float_range_expr(col_name: &str, start: f64, end: f64) -> PartitionExpr {
    col(col_name)
        .gt_eq(Value::Float64(start.into()))
        .and(col(col_name).lt(Value::Float64(end.into())))
}

/// A staging region rejects ALTER and TRUNCATE and keeps its options and manifest.
#[rstest::rstest]
#[case::alter(true)]
#[case::truncate(false)]
#[tokio::test]
async fn test_staging_rejects_alter_and_truncate(#[case] alter: bool) {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    enter_staging(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let version = region.region_ctx.manifest_version().await;
    let ttl = region.version().options.ttl;

    let request = if alter {
        RegionRequest::Alter(RegionAlterRequest {
            kind: store_api::region_request::AlterKind::SetRegionOptions {
                options: vec![store_api::region_request::SetRegionOption::Ttl(Some(
                    Duration::from_secs(60).into(),
                ))],
            },
        })
    } else {
        RegionRequest::Truncate(RegionTruncateRequest::All)
    };
    let err = engine.handle_request(region_id, request).await.unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RegionState { .. }
    );
    assert_eq!(region.region_ctx.manifest_version().await, version);
    assert_eq!(region.version().options.ttl, ttl);
    assert!(region.is_staging());
}

// `cargo nextest run --workspace` compiles this test out: the dev-dependencies of `datanode` and
// `tests-integration` enable `test-shared-fs-region-migration`, which accepts file storage.
// Run it with `cargo nextest run -p mito2`.
#[tokio::test]
#[cfg(not(feature = "test-shared-fs-region-migration"))]
async fn test_enter_staging_rejects_file_storage_when_object_storage_required() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(2048, 0);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();

    let err = engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                partition_directive: StagingPartitionDirective::RejectAllWrites,
                requirements: RegionRequirements::object_storage(),
            }),
        )
        .await
        .unwrap_err();

    assert_eq!(err.status_code(), StatusCode::InvalidArguments);
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RegionRequirement { requirement, .. } if *requirement == "object storage"
    );
    assert_eq!(engine.role(region_id).unwrap(), RegionRole::Leader);
}

fn default_partition_expr() -> String {
    range_expr("a", 0, 100).as_json_str().unwrap()
}

#[tokio::test]
async fn test_staging_reject_all_writes_rejects_put_and_bulk() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let region_id = RegionId::new(2048, 0);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    enter_staging_reject_all_writes(&engine, region_id).await;

    let rows = Rows {
        schema: column_schemas,
        rows: build_rows(0, 2),
    };
    let payload = RecordBatch::try_from_iter([
        (
            "tag_0",
            Arc::new(StringArray::from(vec!["0", "1"])) as ArrayRef,
        ),
        (
            "field_0",
            Arc::new(Float64Array::from(vec![0.0, 1.0])) as ArrayRef,
        ),
        (
            "ts",
            Arc::new(TimestampMillisecondArray::from(vec![0, 1000])) as ArrayRef,
        ),
    ])
    .unwrap();
    let (schema, data_header, data) = flight::record_batch_to_ipc(payload.clone()).unwrap();
    for request in [
        RegionRequest::Put(RegionPutRequest {
            skip_wal: false,
            rows,
            hint: None,
            partition_expr_version: None,
        }),
        RegionRequest::BulkInserts(RegionBulkInsertsRequest {
            skip_wal: false,
            region_id,
            payload,
            raw_data: ArrowIpc {
                schema,
                data_header,
                payload: data,
            },
            partition_expr_version: None,
            aligned_schema_version: None,
        }),
    ] {
        let err = engine.handle_request(region_id, request).await.unwrap_err();
        assert_reject_write_in_staging(err);
    }
}

#[tokio::test]
async fn test_staging_write_partition_expr_version() {
    test_staging_write_partition_expr_version_with_format(false).await;
    test_staging_write_partition_expr_version_with_format(true).await;
}

async fn test_staging_write_partition_expr_version_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1024, 0);
    let origin_partition_expr = range_expr("a", 0, 50).as_json_str().unwrap();
    let request = CreateRequestBuilder::new()
        .partition_expr_json(Some(origin_partition_expr.clone()))
        .build();
    let column_schemas = rows_schema(&request);

    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let partition_expr = default_partition_expr();
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    partition_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();

    let expected_version = partition_expr_version(Some(&partition_expr));
    let origin_version = partition_expr_version(Some(&origin_partition_expr));
    common_telemetry::info!(
        "expected_version: {}, origin_version: {}",
        expected_version,
        origin_version
    );
    let bad_rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(0, 3),
    };
    let err = engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows: bad_rows,
                hint: None,
                partition_expr_version: Some(origin_version),
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::RequestOutdated);
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::PartitionExprVersionMismatch { .. }
    );

    let compat_rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(3, 6),
    };
    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows: compat_rows,
                hint: None,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap();
    assert_eq!(result.affected_rows, 3);

    let ok_rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(6, 9),
    };
    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows: ok_rows,
                hint: None,
                partition_expr_version: Some(expected_version),
            }),
        )
        .await
        .unwrap();
    assert_eq!(result.affected_rows, 3);

    let result = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
            region_id,
            input_regions: vec![region_id],
            region_mapping: [(region_id, vec![region_id])].into_iter().collect(),
            new_partition_exprs: [(region_id, default_partition_expr())]
                .into_iter()
                .collect(),
        })
        .await
        .unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                partition_expr: default_partition_expr(),
                central_region_id: region_id,
                manifest_path: result.manifest_paths[&region_id].clone(),
            }),
        )
        .await
        .unwrap();

    let exit_rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(9, 12),
    };
    let err = engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows: exit_rows,
                hint: None,
                partition_expr_version: Some(origin_version),
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::RequestOutdated);

    let compat_rows = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(12, 15),
    };
    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows: compat_rows,
                hint: None,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap();
    assert_eq!(result.affected_rows, 3);

    let committed_version = engine
        .get_region(region_id)
        .unwrap()
        .version()
        .metadata
        .partition_expr_version;
    assert_ne!(0, committed_version);
    assert_eq!(committed_version, expected_version,);

    let commit_rows = Rows {
        schema: column_schemas,
        rows: build_rows(15, 18),
    };
    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows: commit_rows,
                hint: None,
                partition_expr_version: Some(expected_version),
            }),
        )
        .await
        .unwrap();
    assert_eq!(result.affected_rows, 3);
}

#[tokio::test]
async fn test_staging_manifest_directory() {
    test_staging_manifest_directory_with_format(false).await;
    test_staging_manifest_directory_with_format(true).await;
}

async fn test_staging_manifest_directory_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let partition_expr = default_partition_expr();
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1024, 0);
    let request = CreateRequestBuilder::new().build();

    // Check manifest files after region creation (before staging mode)
    // Create region
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // Check that manifest files exist after region creation
    let data_home = env.data_home();

    let region_dir = format!("{}/data/test/1024_0000000000", data_home.display());
    let normal_manifest_dir = format!("{}/manifest", region_dir);
    assert!(
        fs::metadata(&normal_manifest_dir).is_ok(),
        "Normal manifest directory should exist"
    );
    let normal_files_before = fs::read_dir(&normal_manifest_dir).unwrap().count();

    // Now test staging mode manifest creation
    // Set region to staging mode using the engine API
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    partition_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let staging_partition_info = region.state_control().staging_partition_info();
    assert_eq!(
        staging_partition_info
            .unwrap()
            .partition_expr()
            .unwrap()
            .to_string(),
        partition_expr,
    );
    {
        let manager = region.region_ctx.manifest_lock_for_test().read().await;
        assert_eq!(
            manager
                .staging_manifest()
                .unwrap()
                .metadata
                .partition_expr
                .as_deref()
                .unwrap(),
            &partition_expr,
        );
        assert!(manager.manifest().metadata.partition_expr.is_none());
    }

    // Should be ok to enter staging mode again with the same partition expr
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    partition_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();

    // Should throw error if try to enter staging mode again with a different partition expr
    let err = engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr("".to_string()),
            }),
        )
        .await
        .unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::StagingPartitionExprMismatch { .. }
    );

    // Staging keeps its actions in memory: it writes no manifest file.
    let staging_manifest_dir = format!("{}/staging/manifest", region_dir);
    assert_eq!(
        fs::read_dir(&staging_manifest_dir)
            .map(|entries| entries.count())
            .unwrap_or_default(),
        0
    );
    assert_eq!(
        fs::read_dir(&normal_manifest_dir).unwrap().count(),
        normal_files_before
    );
}

#[tokio::test]
async fn test_staging_exit_success_with_manifests() {
    test_staging_exit_success_with_manifests_with_format(false).await;
    test_staging_exit_success_with_manifests_with_format(true).await;
}

async fn test_staging_exit_success_with_manifests_with_format(flat_format: bool) {
    common_telemetry::init_default_ut_logging();
    let partition_expr = float_range_expr("field_0", 0., 100.).as_json_str().unwrap();
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1024, 0);
    let request = CreateRequestBuilder::new().build();
    let column_schemas = rows_schema(&request);

    // Create region
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    // This data is flushed when entering staging mode.
    let rows_data = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(0, 3),
    };
    put_rows(&engine, region_id, rows_data).await;

    // Enter staging mode
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    partition_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();

    // Rows written during staging stay in the memtable.
    let rows_data = Rows {
        schema: column_schemas.clone(),
        rows: build_rows(3, 10),
    };
    put_rows(&engine, region_id, rows_data).await;

    // A source region provides the files that staging imports.
    let source_region_id = RegionId::new(1024, 1);
    engine
        .handle_request(
            source_region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    for (start, end) in [(10, 13), (13, 15)] {
        let rows_data = Rows {
            schema: column_schemas.clone(),
            rows: build_rows(start, end),
        };
        put_rows(&engine, source_region_id, rows_data).await;
        flush_region(&engine, source_region_id, None).await;
    }
    let source_files = engine
        .get_region(source_region_id)
        .unwrap()
        .region_ctx
        .manifest()
        .await
        .files
        .values()
        .cloned()
        .collect::<Vec<_>>();
    engine
        .handle_request(
            source_region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    for file in source_files {
        submit_staging_edit(
            &engine,
            region_id,
            file.as_ref().clone(),
            partition_expr.clone(),
        )
        .await
        .unwrap();
        let current = region.version_control.current();
        assert_eq!(current.last_sequence, 11);
        assert_eq!(current.committed_sequence, 11);
    }

    // Staging keeps its actions in memory and takes no version.
    let data_home = env.data_home();
    let region_dir = format!("{}/data/test/1024_0000000000", data_home.display());
    let version_before = region.region_ctx.manifest_version().await;
    {
        let manager = region.region_ctx.manifest_lock_for_test().read().await;
        // Entering staging and two edits.
        assert_eq!(manager.staged_actions().unwrap().actions.len(), 3);
        let staging_manifest = manager.staging_manifest().unwrap();
        assert_eq!(staging_manifest.files.len(), 3);
        // Above the 3 rows flushed before staging, below the rows written during staging.
        let imported = staging_manifest
            .files
            .values()
            .filter(|file| file.region_id == source_region_id)
            .map(|file| file.sequence.unwrap().get())
            .collect::<Vec<_>>();
        assert_eq!(imported, [4, 4]);
        assert_eq!(
            staging_manifest.metadata.partition_expr.as_ref().unwrap(),
            &partition_expr
        );
    }

    // Count normal manifest files before exit
    let normal_manifest_dir = format!("{}/manifest", region_dir);
    let normal_files_before = fs::read_dir(&normal_manifest_dir)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let normal_count_before = normal_files_before.len();
    assert_eq!(
        // One file for table creation
        // One file for flush operation
        normal_count_before,
        2,
        "Normal manifest directory should initially contain 2 files"
    );

    // Try read data before exiting staging, imported SST files should be invisible
    let request = ScanRequest::default();
    let scanner = engine.scanner(region_id, request).await.unwrap();
    assert_eq!(
        scanner.num_files(),
        1,
        "1 SST files should be scanned before exit"
    );
    assert_eq!(
        scanner.num_memtables(),
        1,
        "Memtables should be kept in staging before exit"
    );
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let total_rows: usize = batches.iter().map(|rb| rb.num_rows()).sum();
    assert_eq!(
        total_rows, 10,
        "10 rows should be readable before exit staging mode"
    );

    // Inspect SSTs from manifest
    let sst_entries = engine.all_ssts_from_manifest().await;
    assert_eq!(
        sst_entries.len(),
        3,
        "sst entries should be 3, got: {:?}",
        sst_entries
    );
    assert_eq!(sst_entries.iter().filter(|e| e.visible).count(), 1);
    assert_eq!(sst_entries.iter().filter(|e| !e.visible).count(), 2);

    let ingested_parquet_bytes = region.region_statistic().ingested_parquet_bytes;
    assert!(ingested_parquet_bytes > 0);

    // Streaming inspection must retain staging entries and their visibility.
    {
        use futures::StreamExt;

        let mut batches = engine.scan_ssts_from_manifest(
            &[datafusion_expr::col("region_id").eq(datafusion_expr::lit(region_id.as_u64()))],
            1,
        );
        let mut actual = Vec::new();
        while let Some(batch) = batches.next().await {
            assert_eq!(batch.len(), 1);
            actual.extend(batch);
        }
        actual.sort_unstable_by(|a, b| a.file_id.cmp(&b.file_id));
        let mut expected = sst_entries;
        expected.sort_unstable_by(|a, b| a.file_id.cmp(&b.file_id));
        assert_eq!(actual, expected);
    }

    // Staging metadata overrides the same file in the normal manifest. Filter
    // evaluation must use that winning metadata, even if it is not projected.
    {
        use futures::StreamExt;

        let region = engine.get_region(region_id).unwrap();
        let original = region
            .region_ctx
            .manifest()
            .await
            .files
            .values()
            .next()
            .unwrap()
            .clone();
        let mut overridden = original.as_ref().clone();
        overridden.file_size = u64::MAX - 1;
        for metadata in [overridden.into(), original.clone()] {
            let file_size = metadata.file_size;
            region
                .region_ctx
                .manifest_lock_for_test()
                .write()
                .await
                .update(
                    RegionMetaActionList::new(vec![RegionMetaAction::Edit(RegionEdit {
                        files_to_add: vec![metadata],
                        files_to_remove: vec![],
                        timestamp_ms: None,
                        compaction_time_window: None,
                        flushed_entry_id: None,
                        flushed_sequence: None,
                        committed_sequence: None,
                        ..Default::default()
                    })]),
                    true,
                )
                .await
                .unwrap();
            let entries = engine.all_ssts_from_manifest().await;
            assert_eq!(entries.len(), 3);
            let matches = entries
                .iter()
                .filter(|entry| entry.file_id == original.file_id.to_string())
                .collect::<Vec<_>>();
            assert_eq!(matches.len(), 1);
            assert_eq!(matches[0].file_size, file_size);
            assert!(matches[0].visible);

            let schema = store_api::sst_entry::ManifestSstEntry::schema();
            let projection = ["file_id", "visible"]
                .map(|name| {
                    schema
                        .column_schemas()
                        .iter()
                        .position(|c| c.name == name)
                        .unwrap()
                })
                .to_vec();
            let mut stream = engine.scan_ssts_from_manifest_projected(
                &[datafusion_expr::col("file_size").eq(datafusion_expr::lit(file_size))],
                1,
                Some(&projection),
            );
            let mut filtered = Vec::new();
            while let Some(batch) = stream.next().await {
                filtered.extend(batch);
            }
            assert!(
                filtered
                    .iter()
                    .any(|entry| entry.file_id == original.file_id.to_string())
            );
            if file_size == u64::MAX - 1 {
                assert_eq!(filtered.len(), 1);
            }
        }
    }

    // Exit staging mode successfully
    engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Leader)
        .await
        .unwrap();

    // Verify we're back in normal mode
    let workers = &engine.inner.workers;
    let region = workers.get_region(region_id).unwrap();
    let current = region.version_control.current();
    assert_eq!(
        (current.last_sequence, current.committed_sequence),
        (11, 11)
    );
    assert!(
        !region.is_staging(),
        "Region should no longer be in staging mode"
    );

    assert_eq!(
        region.region_statistic().ingested_parquet_bytes,
        ingested_parquet_bytes
    );

    // The end of staging commits the staged actions as the next version.
    assert_eq!(
        region.region_ctx.manifest_version().await,
        version_before + 1
    );
    let normal_files_after = fs::read_dir(&normal_manifest_dir)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(normal_files_after.len(), normal_count_before + 1);

    // Validate in-memory version reflects merged manifests (files visible in levels)
    let version = region.version();
    let levels = version.ssts.levels();
    assert!(
        !levels.is_empty() && !levels[0].files.is_empty(),
        "SST levels should have files after exiting staging"
    );

    // Also ensure scanner behavior reflects 2 SSTs
    let request = ScanRequest::default();
    let scanner = engine.scanner(region_id, request).await.unwrap();
    assert_eq!(
        scanner.num_files(),
        3,
        "SST files should be scanned after exit"
    );

    // Try reading data via scanner to ensure previous staged data is actually readable
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    let total_rows: usize = batches.iter().map(|rb| rb.num_rows()).sum();
    assert_eq!(total_rows, 15, "Expected to read all staged rows");

    // Inspect SSTs from manifest
    let sst_entries = engine.all_ssts_from_manifest().await;
    assert_eq!(sst_entries.len(), 3);
    assert!(sst_entries.iter().all(|e| e.visible));
}

#[tokio::test]
async fn test_enter_staging_writes_partition_expr_change_action() {
    test_enter_staging_writes_partition_expr_change_action_with_format(false).await;
    test_enter_staging_writes_partition_expr_change_action_with_format(true).await;
}

async fn test_enter_staging_writes_partition_expr_change_action_with_format(flat_format: bool) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(2000, 1);
    let request = CreateRequestBuilder::new().build();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let partition_expr = default_partition_expr();
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    partition_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    let manager = region.region_ctx.manifest_lock_for_test().read().await;
    let staged_actions = manager.staged_actions().unwrap();

    let mut found_partition_expr_change = false;
    let mut found_change = false;
    for action in &staged_actions.actions {
        match action {
            RegionMetaAction::PartitionExprChange(change) => {
                found_partition_expr_change = true;
                assert_eq!(change.partition_expr, Some(partition_expr.clone()));
            }
            RegionMetaAction::Change(_) => {
                found_change = true;
            }
            _ => {}
        }
    }

    assert!(found_partition_expr_change);
    assert!(!found_change);
}

#[tokio::test]
async fn test_staging_exit_conflict_partition_expr_change_and_change() {
    test_staging_exit_conflict_partition_expr_change_and_change_with_format(false).await;
    test_staging_exit_conflict_partition_expr_change_and_change_with_format(true).await;
}

async fn test_staging_exit_conflict_partition_expr_change_and_change_with_format(
    flat_format: bool,
) {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(2000, 2);
    let request = CreateRequestBuilder::new().build();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let partition_expr = default_partition_expr();
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    partition_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    let mut changed_metadata = region.version().metadata.as_ref().clone();
    changed_metadata.set_partition_expr(Some(partition_expr.clone()));

    let mut manager = region.region_ctx.manifest_lock_for_test().write().await;
    manager
        .update(
            RegionMetaActionList::new(vec![
                RegionMetaAction::PartitionExprChange(RegionPartitionExprChange {
                    partition_expr: Some(partition_expr),
                }),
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
    drop(manager);

    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Leader)
        .await
        .unwrap();
    match response {
        SetRegionRoleStateResponse::InvalidTransition(err) => {
            assert_matches!(
                err.as_any().downcast_ref::<Error>().unwrap(),
                Error::Unexpected { .. }
            );
        }
        _ => panic!("Expected InvalidTransition response, got: {response:?}"),
    }
}

#[derive(Clone, Copy)]
enum StalledWrite {
    Put,
    Bulk,
    BulkWithStaleVersion,
    BulkRejectAllWrites,
}

#[rstest::rstest]
#[case::put(StalledWrite::Put)]
#[case::bulk(StalledWrite::Bulk)]
#[case::stale_version(StalledWrite::BulkWithStaleVersion)]
#[case::reject_all_writes(StalledWrite::BulkRejectAllWrites)]
#[tokio::test]
async fn test_write_stall_on_enter_staging(
    #[case] write: StalledWrite,
    #[values(false, true)] flat_format: bool,
) {
    let mut env = TestEnv::new().await;
    let listener = Arc::new(NotifyEnterStagingResultListener::default());
    let engine = env
        .create_engine_with(
            MitoConfig {
                default_flat_format: flat_format,
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            None,
        )
        .await;

    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    let original_version = region.expected_partition_expr_version();
    let engine_cloned = engine.clone();
    let enter_job = tokio::spawn(async move {
        if matches!(write, StalledWrite::BulkRejectAllWrites) {
            enter_staging_reject_all_writes(&engine_cloned, region_id).await;
        } else {
            enter_staging(&engine_cloned, region_id).await;
        }
    });
    listener.wait_begin().await;

    // Hold the staging result until the worker has processed the write.
    let (paused, resume) = write_test_hooks::pause_after_round(&region);
    let engine_cloned = engine.clone();
    let write_job = tokio::spawn(async move {
        if matches!(write, StalledWrite::Put) {
            put_range(&engine_cloned, region_id, &schema, (0, 3)).await;
            return Ok(());
        }

        let mut request = build_bulk_insert_request(region_id, 3);
        if matches!(write, StalledWrite::BulkWithStaleVersion) {
            request.partition_expr_version = Some(original_version);
        }
        engine_cloned
            .handle_request(region_id, RegionRequest::BulkInserts(request))
            .await
            .map(|_| ())
    });
    tokio::time::timeout(Duration::from_secs(5), paused)
        .await
        .unwrap()
        .unwrap();
    assert!(!write_job.is_finished());
    assert!(region.version().memtables.is_empty());
    resume.send(()).unwrap();
    listener.wake_notify();
    enter_job.await.unwrap();
    let result = write_job.await.unwrap();

    let [first, second, third] = match write {
        StalledWrite::Put => ["0", "1", "2"],
        StalledWrite::Bulk => ["a0", "a1", "a2"],
        StalledWrite::BulkWithStaleVersion => {
            let err = result.unwrap_err();
            assert_eq!(err.status_code(), StatusCode::RequestOutdated);
            assert_eq!(err.retry_hint(), RetryHint::RetryAfterRouteRefresh);
            assert_matches!(
                err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
                Error::PartitionExprVersionMismatch { request_version, expected_version, .. }
                    if *request_version == original_version
                        && *expected_version == region.expected_partition_expr_version()
            );
            assert!(region.version().memtables.is_empty());
            return;
        }
        StalledWrite::BulkRejectAllWrites => {
            assert_reject_write_in_staging(result.unwrap_err());
            assert!(region.version().memtables.is_empty());
            return;
        }
    };
    result.unwrap();
    let expected = format!(
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| {first:<5} | 0.0     | 1970-01-01T00:00:00 |
| {second:<5} | 1.0     | 1970-01-01T00:00:01 |
| {third:<5} | 2.0     | 1970-01-01T00:00:02 |
+-------+---------+---------------------+"
    );
    let request = ScanRequest::default();
    let scanner = engine.scanner(region_id, request).await.unwrap();
    let stream = scanner.scan().await.unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    assert_eq!(expected, batches.pretty_print().unwrap());
}

#[tokio::test]
async fn test_demotion_before_enter_staging_result_clears_partition_info() {
    let mut env = TestEnv::new().await;
    let listener = Arc::new(NotifyEnterStagingResultListener::default());
    let engine = env
        .create_engine_with(MitoConfig::default(), None, Some(listener.clone()), None)
        .await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();

    let engine_cloned = engine.clone();
    let enter_job = tokio::spawn(async move {
        engine_cloned
            .handle_request(
                region_id,
                RegionRequest::EnterStaging(EnterStagingRequest {
                    requirements: RegionRequirements::empty(),
                    partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                        default_partition_expr(),
                    ),
                }),
            )
            .await
    });
    listener.wait_begin().await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    listener.wake_notify();

    let err = enter_job.await.unwrap().unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RegionState {
            expect: RegionState::Leader(LeaderState::ENTERING_STAGING),
            ..
        }
    );
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(RegionState::Follower, region.state());
    assert!(region.state_control().staging_partition_info().is_none());
}

/// A region whose first checkpoint is held before its publication, or by `blocker` during it.
struct PendingCheckpoint {
    engine: MitoEngine,
    region: MitoRegionRef,
    schema: Vec<ColumnSchema>,
    table_dir: String,
    before_publish: Arc<Gate>,
    wait_started: Arc<Notify>,
    blocker: Option<CheckpointTaskBlocker>,
    /// Owns the data directory of the region.
    env: TestEnv,
}

async fn region_with_pending_checkpoint(
    region_id: RegionId,
    block_io: Option<(CheckpointTaskBlocker, MockLayer)>,
) -> PendingCheckpoint {
    let env = TestEnv::new().await;
    let (mut env, blocker) = match block_io {
        Some((blocker, layer)) => (env.with_mock_layer(layer), Some(blocker)),
        None => (env, None),
    };
    let engine = env
        .create_engine(MitoConfig {
            manifest_checkpoint_distance: 1,
            ..Default::default()
        })
        .await;
    let request = CreateRequestBuilder::new().build();
    let table_dir = request.table_dir.clone();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let (before_publish, wait_started) = {
        let manager = region.region_ctx.manifest_lock_for_test().read().await;
        let checkpointer = manager.checkpointer();
        (
            checkpointer.before_publish(),
            checkpointer.pending_checkpoint_wait_started(),
        )
    };
    if blocker.is_none() {
        before_publish.arm();
    }
    put_range(&engine, region_id, &schema, (0, 1)).await;
    flush_region(&engine, region_id, None).await;
    if let Some(blocker) = &blocker {
        tokio::time::timeout(Duration::from_secs(5), blocker.wait_until_blocked())
            .await
            .expect("checkpoint task did not reach the configured block point");
    } else {
        before_publish.wait_entered().await;
    }
    PendingCheckpoint {
        engine,
        region,
        schema,
        table_dir,
        before_publish,
        wait_started,
        blocker,
        env,
    }
}

#[rstest::rstest]
#[case::before_publication(None)]
#[case::checkpoint_object(Some(CheckpointTaskBlocker::block_checkpoint_object_write()))]
#[case::checkpoint_pointer(Some(CheckpointTaskBlocker::block_last_checkpoint_write()))]
#[case::cleanup(Some(CheckpointTaskBlocker::block_cleanup()))]
#[tokio::test(flavor = "multi_thread")]
async fn test_enter_staging_handles_pending_checkpoint(
    #[case] block_io: Option<(CheckpointTaskBlocker, MockLayer)>,
) {
    let region_id = RegionId::new(1, 1);
    let PendingCheckpoint {
        engine,
        region,
        table_dir,
        before_publish,
        wait_started,
        blocker,
        env: _env,
        ..
    } = region_with_pending_checkpoint(region_id, block_io).await;

    let before = region.region_ctx.manifest().await;
    let published = blocker.is_some();
    if let Some(blocker) = blocker {
        let cloned_engine = engine.clone();
        let enter = tokio::spawn(async move { enter_staging(&cloned_engine, region_id).await });
        tokio::time::timeout(Duration::from_secs(5), wait_started.notified())
            .await
            .expect("EnterStaging did not start waiting for the checkpoint");
        assert_eq!(
            RegionState::Leader(LeaderState::ENTERING_STAGING),
            region.state()
        );
        assert!(!enter.is_finished());
        blocker.release();
        enter.await.unwrap();
    } else {
        tokio::time::timeout(Duration::from_secs(5), enter_staging(&engine, region_id))
            .await
            .expect("EnterStaging waited for a checkpoint it could still cancel");
    }
    assert_eq!(RegionState::Leader(LeaderState::STAGING), region.state());
    let store = {
        let manager = region.region_ctx.manifest_lock_for_test().read().await;
        assert_eq!(!published, manager.checkpointer().is_doing_checkpoint());
        manager.store()
    };

    // A retried EnterStaging must leave the same snapshot available to remap and reopen.
    enter_staging(&engine, region_id).await;
    let result = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
            region_id,
            input_regions: vec![region_id],
            region_mapping: [(region_id, vec![region_id])].into_iter().collect(),
            new_partition_exprs: [(
                region_id,
                float_range_expr("field_0", 0., 100.).as_json_str().unwrap(),
            )]
            .into_iter()
            .collect(),
        })
        .await
        .unwrap();
    let bytes = store
        .staging_storage()
        .blob_storage()
        .get(&result.manifest_paths[&region_id])
        .await
        .unwrap();
    let remapped: RegionManifest = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(before.manifest_version, remapped.manifest_version);
    assert_eq!(before.files, remapped.files);

    if !published {
        before_publish.release();
        let mut manager = region.region_ctx.manifest_lock_for_test().write().await;
        manager.wait_for_pending_checkpoint().await;
        assert_eq!(0, manager.checkpointer().last_checkpoint_version());
    }
    // Check both the pointer and LIST: a cancelled checkpoint must leave neither behind.
    for conditional in [false, true] {
        let mut reader = store
            .clone()
            .with_conditional_publication(conditional)
            .unwrap();
        assert_eq!(
            reader.load_last_checkpoint().await.unwrap().map(|(v, _)| v),
            published.then_some(before.manifest_version)
        );
    }
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    let reopened = engine
        .get_region(region_id)
        .unwrap()
        .region_ctx
        .manifest()
        .await;
    assert_eq!(before.manifest_version, reopened.manifest_version);
    assert_eq!(before.files, reopened.files);
}

/// Returns a request that exports a source of table 1 to two new regions, split by `field_0`.
pub(crate) fn split_export_request(source: RegionId, phase: SplitPhase) -> RemapManifestsRequest {
    let targets = [(2, 0., 50.), (3, 50., 100.)].map(|(number, start, end)| {
        let expr = float_range_expr("field_0", start, end);
        (RegionId::new(1, number), expr.as_json_str().unwrap())
    });
    RemapManifestsRequest {
        split_phase: Some(phase),
        region_id: source,
        input_regions: vec![source],
        region_mapping: [(source, targets.iter().map(|(id, _)| *id).collect())].into(),
        new_partition_exprs: targets.into(),
        ..Default::default()
    }
}

/// The base of a split cancels a checkpoint, or waits out its publication without blocking
/// flushes. No other one starts until a Leader lease that was sent after the base shows that the
/// split was abandoned. During a split the source receives StagingLeader leases.
#[rstest::rstest]
#[case::before_publication(None)]
#[case::checkpoint_object(Some(CheckpointTaskBlocker::block_checkpoint_object_write()))]
#[tokio::test(flavor = "multi_thread")]
async fn test_split_base_pauses_checkpoints(
    #[case] block_io: Option<(CheckpointTaskBlocker, MockLayer)>,
) {
    let region_id = RegionId::new(1, 1);
    let PendingCheckpoint {
        engine,
        region,
        schema,
        before_publish,
        wait_started,
        blocker,
        env: _env,
        ..
    } = region_with_pending_checkpoint(region_id, block_io).await;
    let write_and_flush = async |row| {
        put_range(&engine, region_id, &schema, (row, row + 1)).await;
        flush_region(&engine, region_id, None).await;
    };
    let last_checkpoint = async || {
        let mut manager = region.region_ctx.manifest_lock_for_test().write().await;
        manager.wait_for_pending_checkpoint().await;
        manager.checkpointer().last_checkpoint_version()
    };

    let publishing = blocker.is_some();
    let export = |request| {
        let engine = engine.clone();
        tokio::spawn(async move { engine.remap_manifests(request).await })
    };
    let wait_for_publication = async || {
        tokio::time::timeout(Duration::from_secs(5), wait_started.notified())
            .await
            .expect("the base did not wait for the publishing checkpoint")
    };
    let mut replaced = None;
    if publishing {
        let mut request = split_export_request(region_id, SplitPhase::Base);
        let exprs = request.new_partition_exprs.values_mut();
        exprs.for_each(|expr| *expr = expr.replace("50", "60"));
        replaced = Some(export(request));
        wait_for_publication().await;
    }
    let sent_before_base = std::time::Instant::now();
    let base = export(split_export_request(region_id, SplitPhase::Base));
    if let Some(blocker) = &blocker {
        wait_for_publication().await;
        assert!(!base.is_finished());
        tokio::time::timeout(Duration::from_secs(5), write_and_flush(1))
            .await
            .expect("the base blocked a flush");
        blocker.release();
    }
    let base = tokio::time::timeout(Duration::from_secs(5), base)
        .await
        .expect("the base waited for a checkpoint it could still cancel")
        .unwrap()
        .unwrap();
    if let (Some(replaced), Some(blocker)) = (replaced, blocker) {
        replaced.await.unwrap().unwrap_err();
        let staged = blocker.staging_blobs.load(Ordering::Relaxed);
        assert_eq!(staged, base.manifest_paths.len());
    }
    before_publish.release();
    let checkpoint = last_checkpoint().await;
    assert_eq!(publishing, checkpoint != 0);

    let promote = |sent_at| {
        region.state_control().apply_lease(
            RegionRole::Leader,
            sent_at,
            sent_at + Duration::from_secs(60),
            None,
        );
    };
    promote(sent_before_base);
    let now = std::time::Instant::now();
    let deadline = now + Duration::from_secs(60);
    engine
        .set_region_role_with_lease(region_id, RegionRole::StagingLeader, now, deadline, None)
        .unwrap();
    write_and_flush(2).await;
    assert_eq!(checkpoint, last_checkpoint().await);
    let request = split_export_request(region_id, SplitPhase::Base);
    let repeated = engine.remap_manifests(request).await.unwrap();
    assert_eq!(base.manifest_paths, repeated.manifest_paths);
    promote(std::time::Instant::now());
    write_and_flush(3).await;
    let version = region.region_ctx.manifest().await.manifest_version;
    assert_eq!(version, last_checkpoint().await);
    engine
        .handle_request(region_id, RegionRequest::Compact(Default::default()))
        .await
        .unwrap();

    // A late delta of the abandoned split finds no base.
    let request = EnterStagingRequest {
        partition_directive: StagingPartitionDirective::RejectAllWrites,
        requirements: RegionRequirements::empty(),
    };
    engine
        .handle_request(region_id, RegionRequest::EnterStaging(request))
        .await
        .unwrap();
    let error = engine
        .remap_manifests(split_export_request(region_id, SplitPhase::Delta))
        .await
        .unwrap_err();
    assert!(error.output_msg().contains("No split base was exported"));
}

#[tokio::test]
async fn test_enter_staging_clean_staging_manifest_error() {
    common_telemetry::init_default_ut_logging();
    test_enter_staging_clean_staging_manifest_error_with_format(false).await;
    test_enter_staging_clean_staging_manifest_error_with_format(true).await;
}

struct MockLister {
    path: String,
    inner: Lister,
}

impl List for MockLister {
    async fn next(&mut self) -> MockResult<Option<Entry>> {
        if self.path.contains("staging") {
            return Err(MockError::new(ErrorKind::Unexpected, "mock error"));
        }
        self.inner.next().await
    }
}

/// Fails closing the files whose path ends with `suffix` while `fail` is set.
struct SuffixFailWriter {
    path: String,
    suffix: &'static str,
    inner: Writer,
    fail: Arc<AtomicBool>,
}

impl Write for SuffixFailWriter {
    async fn write(&mut self, bs: Buffer) -> MockResult<()> {
        self.inner.write(bs).await
    }

    async fn close(&mut self) -> MockResult<Metadata> {
        if self.fail.load(Ordering::Relaxed) && self.path.ends_with(self.suffix) {
            return Err(MockError::new(ErrorKind::Unexpected, "mock error"));
        }
        self.inner.close().await
    }

    async fn abort(&mut self) -> MockResult<()> {
        self.inner.abort().await
    }
}

/// Injects failures only for drop marker writes while the flag is set.
pub(crate) fn drop_marker_failure_layer(writer_flag: Arc<AtomicBool>) -> MockLayer {
    MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _args, inner| {
            Box::new(SuffixFailWriter {
                path: path.to_string(),
                suffix: DROPPING_MARKER_FILE,
                inner,
                fail: writer_flag.clone(),
            })
        }))
        .build()
        .unwrap()
}

#[tokio::test]
async fn test_failed_drop_keeps_staging_session() {
    let fail = Arc::new(AtomicBool::new(true));
    let mock_layer = drop_marker_failure_layer(fail.clone());
    let mut env = TestEnv::new().await.with_mock_layer(mock_layer);
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 2);
    create_staging_region(&engine, region_id).await;
    let drop = || {
        RegionRequest::Drop(RegionDropRequest {
            fast_path: false,
            force: false,
            partial_drop: false,
        })
    };

    engine.handle_request(region_id, drop()).await.unwrap_err();
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(RegionState::Leader(LeaderState::STAGING), region.state());
    assert!(region.state_control().staging_partition_info().is_some());

    fail.store(false, Ordering::Relaxed);
    engine.handle_request(region_id, drop()).await.unwrap();
    assert!(engine.get_region(region_id).is_none());
}

struct MockDeleter {
    inner: Deleter,
}

impl Delete for MockDeleter {
    async fn delete(&mut self, path: &str, args: OpDelete) -> MockResult<()> {
        if path.contains("staging") {
            return Err(MockError::new(ErrorKind::Unexpected, "mock error"));
        }
        self.inner.delete(path, args).await
    }

    async fn close(&mut self) -> MockResult<()> {
        self.inner.close().await
    }
}

async fn test_enter_staging_error(env: &mut TestEnv, flat_format: bool) {
    let partition_expr = default_partition_expr();
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1024, 0);
    let request = CreateRequestBuilder::new().build();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();

    let err = engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    partition_expr.clone(),
                ),
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::StorageUnavailable);
    let region = engine.get_region(region_id).unwrap();
    assert!(
        region
            .region_ctx
            .manifest_lock_for_test()
            .read()
            .await
            .staging_manifest()
            .is_none()
    );
    let state = region.state();
    assert_eq!(state, RegionState::Leader(LeaderState::NORMAL));
}

async fn test_enter_staging_clean_staging_manifest_error_with_format(flat_format: bool) {
    let mock_layer = MockLayerBuilder::default()
        .lister_factory(Arc::new(|path, _args, lister| {
            Box::new(MockLister {
                path: path.to_string(),
                inner: lister,
            })
        }))
        .deleter_factory(Arc::new(|deleter| Box::new(MockDeleter { inner: deleter })))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(mock_layer);
    test_enter_staging_error(&mut env, flat_format).await;
}

pub(crate) async fn enter_staging(engine: &MitoEngine, region_id: RegionId) {
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    float_range_expr("field_0", 0., 100.).as_json_str().unwrap(),
                ),
            }),
        )
        .await
        .unwrap();
}

async fn enter_staging_reject_all_writes(engine: &MitoEngine, region_id: RegionId) {
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::RejectAllWrites,
            }),
        )
        .await
        .unwrap();
}

fn assert_reject_write_in_staging(err: BoxedError) {
    assert_eq!(err.status_code(), StatusCode::StorageUnavailable);
    assert_eq!(err.retry_hint(), RetryHint::RetryAfterRouteRefresh);
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RejectWriteInStaging { .. }
    );
}

/// Creates a region and enters staging, returning its schema and table dir.
async fn create_staging_region(
    engine: &MitoEngine,
    region_id: RegionId,
) -> (Vec<ColumnSchema>, String) {
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    enter_staging(engine, region_id).await;
    (schema, table_dir)
}

async fn create_writable_region(engine: &MitoEngine, region_id: RegionId) {
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
}

async fn put_range(
    engine: &MitoEngine,
    region_id: RegionId,
    schema: &[ColumnSchema],
    range: (usize, usize),
) {
    let rows = Rows {
        schema: schema.to_vec(),
        rows: build_rows(range.0, range.1),
    };
    put_rows(engine, region_id, rows).await;
}

/// Sends a put that the engine is expected to refuse with a retryable error.
async fn assert_put_rejected(engine: &MitoEngine, region_id: RegionId, schema: &[ColumnSchema]) {
    let err = engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                rows: Rows {
                    schema: schema.to_vec(),
                    rows: build_rows(50, 51),
                },
                hint: None,
                partition_expr_version: None,
                skip_wal: false,
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(RetryHint::Retryable, err.retry_hint());
}

async fn put_range_skip_wal(
    engine: &MitoEngine,
    region_id: RegionId,
    schema: &[ColumnSchema],
    range: (usize, usize),
) {
    engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                rows: Rows {
                    schema: schema.to_vec(),
                    rows: build_rows(range.0, range.1),
                },
                hint: None,
                partition_expr_version: None,
                skip_wal: true,
            }),
        )
        .await
        .unwrap();
}

/// Returns one of the files in the region's manifest.
pub(crate) async fn first_file(region: &MitoRegionRef) -> FileMeta {
    let manifest = region.region_ctx.manifest().await;
    manifest.files.values().next().unwrap().as_ref().clone()
}

fn edit_adding(file: FileMeta) -> RegionEdit {
    RegionEdit {
        files_to_add: vec![file.into()],
        files_to_remove: vec![],
        timestamp_ms: None,
        compaction_time_window: None,
        flushed_entry_id: None,
        flushed_sequence: None,
        committed_sequence: None,
        ..Default::default()
    }
}

/// Spawns an edit importing `file`, retaining the current staging binding when present.
fn spawn_edit(
    engine: &MitoEngine,
    region_id: RegionId,
    file: FileMeta,
) -> tokio::task::JoinHandle<crate::error::Result<()>> {
    let edit_engine = engine.clone();
    let partition_expr = engine
        .get_region(region_id)
        .unwrap()
        .state_control()
        .staging_partition_info()
        .and_then(|info| info.partition_expr().map(ToOwned::to_owned));
    tokio::spawn(async move {
        if let Some(partition_expr) = partition_expr {
            submit_staging_edit(&edit_engine, region_id, file, partition_expr).await
        } else {
            edit_engine.edit_region(region_id, edit_adding(file)).await
        }
    })
}

/// Starts an edit importing `file` and waits until the region is `Editing`.
/// The caller holds the manifest write lock so that the edit cannot finish.
async fn start_staged_edit(
    engine: &MitoEngine,
    region: &MitoRegionRef,
    file: FileMeta,
) -> tokio::task::JoinHandle<crate::error::Result<()>> {
    let edit = spawn_edit(engine, region.region_id, file);
    tokio::time::timeout(Duration::from_secs(5), async {
        while region.state() != RegionState::Leader(LeaderState::EDITING_IN_STAGING) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    edit
}

async fn count_rows(engine: &MitoEngine, region_id: RegionId) -> usize {
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(scanner.scan().await.unwrap())
        .await
        .unwrap();
    batches.iter().map(|batch| batch.num_rows()).sum()
}

/// Returns the numbers of SST files and memtables that a scan reads.
async fn scan_inputs(engine: &MitoEngine, region_id: RegionId) -> (usize, usize) {
    let scanner = engine
        .scanner(region_id, ScanRequest::default())
        .await
        .unwrap();
    (scanner.num_files(), scanner.num_memtables())
}

/// Asserts that no flush has been scheduled for the rows in the region's memtable.
async fn assert_unflushed(engine: &MitoEngine, region_id: RegionId) {
    let version = engine.get_region(region_id).unwrap().version();
    assert!(version.memtables.immutables().is_empty());
    assert_eq!((0, 1), scan_inputs(engine, region_id).await);
}

#[tokio::test]
async fn test_memory_pressure_keeps_staging_rows_after_rollback() {
    let mut write_buffer_manager = MockWriteBufferManager::default();
    write_buffer_manager.set_flush_limit(1 << 20);
    write_buffer_manager.reserve_mem(1 << 25);
    let write_buffer_manager = Arc::new(write_buffer_manager);
    let listener = Arc::new(FlushListener::default());
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 1,
                ..Default::default()
            },
            Some(write_buffer_manager.clone()),
            Some(listener.clone()),
            None,
        )
        .await;
    let staging_region_id = RegionId::new(1024, 0);
    let writable_region_id = RegionId::new(1024, 1);
    let (schema, table_dir) = create_staging_region(&engine, staging_region_id).await;
    create_writable_region(&engine, writable_region_id).await;
    put_range(&engine, writable_region_id, &schema, (0, 3)).await;
    put_range(&engine, staging_region_id, &schema, (0, 3)).await;

    write_buffer_manager.set_should_flush(true);
    put_range(&engine, staging_region_id, &schema, (3, 5)).await;
    listener.wait().await;
    write_buffer_manager.set_should_flush(false);

    assert_eq!((1, 0), scan_inputs(&engine, writable_region_id).await);
    assert_unflushed(&engine, staging_region_id).await;

    engine
        .set_region_role(staging_region_id, RegionRole::Leader)
        .unwrap();
    assert_eq!(5, count_rows(&engine, staging_region_id).await);
    reopen_region(&engine, staging_region_id, table_dir, true, HashMap::new()).await;
    assert_eq!(5, count_rows(&engine, staging_region_id).await);
}

/// The periodic flush skips a staging region and, with `awaiting_leader_lease`, a region that
/// awaits its Leader lease instead: either defers its flush.
#[rstest::rstest]
#[case::staging(false)]
#[case::awaiting_leader_lease(true)]
#[tokio::test]
async fn test_periodic_flush_skips_region_deferring_flush(#[case] awaiting_leader_lease: bool) {
    let listener = Arc::new(FlushListener::default());
    let now = current_time_millis();
    let time_provider = Arc::new(MockTimeProvider::new(now));
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine_with_time(
            MitoConfig {
                auto_flush_interval: Duration::from_secs(300),
                num_workers: 1,
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            time_provider.clone(),
        )
        .await;
    let deferring_region_id = RegionId::new(1024, 0);
    let writable_region_id = RegionId::new(1024, 1);
    let schema = if awaiting_leader_lease {
        create_writable_region(&engine, deferring_region_id).await;
        engine.require_write_lease();
        promote_to_await_leader_lease(&engine, deferring_region_id).await;
        rows_schema(&CreateRequestBuilder::new().build())
    } else {
        create_staging_region(&engine, deferring_region_id).await.0
    };
    create_writable_region(&engine, writable_region_id).await;
    if awaiting_leader_lease {
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        engine
            .set_region_role_with_lease(
                writable_region_id,
                RegionRole::Leader,
                std::time::Instant::now(),
                deadline,
                None,
            )
            .unwrap();
    }
    put_range(&engine, deferring_region_id, &schema, (0, 3)).await;
    put_range(&engine, writable_region_id, &schema, (0, 3)).await;

    time_provider.set_now(now + 600_000);
    time_provider.set_elapsed((MAX_INITIAL_CHECK_DELAY_SECS as i64 + 1) * 1000);
    tokio::time::timeout(Duration::from_secs(3), listener.wait())
        .await
        .unwrap();

    assert_eq!((1, 0), scan_inputs(&engine, writable_region_id).await);
    assert_unflushed(&engine, deferring_region_id).await;
}

#[tokio::test]
async fn test_region_write_buffer_limit_rejects_staging_writes_without_flush() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let request = CreateRequestBuilder::new()
        .insert_option(WRITE_BUFFER_SIZE_KEY, "1B")
        .build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    enter_staging(&engine, region_id).await;

    put_range(&engine, region_id, &schema, (0, 3)).await;
    assert_put_rejected(&engine, region_id, &schema).await;

    assert_unflushed(&engine, region_id).await;
}

#[tokio::test]
async fn test_region_write_buffer_limit_does_not_queue_staging_writes() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let probe_region_id = RegionId::new(1024, 0);
    let (schema, _) = create_staging_region(&engine, probe_region_id).await;
    put_range(&engine, probe_region_id, &schema, (0, 3)).await;
    let usage = engine
        .get_region(probe_region_id)
        .unwrap()
        .region_statistic()
        .memtable_size;

    let region_id = RegionId::new(1024, 1);
    let request = CreateRequestBuilder::new()
        .insert_option(WRITE_BUFFER_SIZE_KEY, &format!("{usage}B"))
        .build();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    enter_staging(&engine, region_id).await;
    put_range(&engine, region_id, &schema, (0, 3)).await;

    tokio::time::timeout(
        Duration::from_secs(5),
        put_range(&engine, region_id, &schema, (3, 6)),
    )
    .await
    .unwrap();
    assert_unflushed(&engine, region_id).await;
    assert_eq!(6, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_staging_memtable_cap_rejects_only_staging_writes() {
    let mut write_buffer_manager = MockWriteBufferManager::default();
    // Staging writes are rejected once the node's staging memtables hold one byte.
    write_buffer_manager.set_flush_limit(2);
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 2,
                ..Default::default()
            },
            Some(Arc::new(write_buffer_manager)),
            None,
            None,
        )
        .await;
    // The two staging regions belong to different workers.
    let first_region_id = RegionId::new(1024, 0);
    let second_region_id = RegionId::new(1024, 1);
    let writable_region_id = RegionId::new(1024, 2);
    let (schema, _) = create_staging_region(&engine, first_region_id).await;
    create_staging_region(&engine, second_region_id).await;
    create_writable_region(&engine, writable_region_id).await;

    put_range(&engine, first_region_id, &schema, (0, 3)).await;
    assert_put_rejected(&engine, second_region_id, &schema).await;
    put_range(&engine, writable_region_id, &schema, (0, 3)).await;

    engine
        .set_region_role(first_region_id, RegionRole::Leader)
        .unwrap();
    put_range(&engine, second_region_id, &schema, (0, 3)).await;
}

#[tokio::test]
async fn test_staging_memtable_cap_counts_region_during_staged_edit() {
    let mut write_buffer_manager = MockWriteBufferManager::default();
    write_buffer_manager.set_flush_limit(2);
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 2,
                ..Default::default()
            },
            Some(Arc::new(write_buffer_manager)),
            None,
            None,
        )
        .await;
    let edited_region_id = RegionId::new(1024, 0);
    let other_region_id = RegionId::new(1024, 1);
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    engine
        .handle_request(edited_region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_range(&engine, edited_region_id, &schema, (0, 3)).await;
    flush_region(&engine, edited_region_id, None).await;
    enter_staging(&engine, edited_region_id).await;
    put_range(&engine, edited_region_id, &schema, (3, 5)).await;
    create_staging_region(&engine, other_region_id).await;

    let region = engine.get_region(edited_region_id).unwrap();
    let file = first_file(&region).await;
    let manager = region.region_ctx.manifest_lock_for_test().write().await;
    let edit = start_staged_edit(&engine, &region, file).await;
    assert_put_rejected(&engine, other_region_id, &schema).await;

    drop(manager);
    edit.await.unwrap().unwrap();
    assert!(region.is_staging());
    assert_put_rejected(&engine, other_region_id, &schema).await;
}

#[tokio::test]
async fn test_flush_request_on_staging_region_with_data_is_retryable() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let (schema, _) = create_staging_region(&engine, region_id).await;
    flush_region(&engine, region_id, None).await;
    put_range(&engine, region_id, &schema, (0, 3)).await;

    for reason in [None, Some(RegionFlushReason::Repartition)] {
        let err = engine
            .handle_request(
                region_id,
                RegionRequest::Flush(RegionFlushRequest {
                    reason,
                    ..Default::default()
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(RetryHint::Retryable, err.retry_hint());
        assert_matches!(
            err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
            Error::RegionBusy { .. }
        );
    }

    assert_unflushed(&engine, region_id).await;
}

#[tokio::test]
async fn test_migration_and_wal_prune_flushes_leave_staging_region_unflushed() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let (schema, _) = create_staging_region(&engine, region_id).await;
    put_range(&engine, region_id, &schema, (0, 3)).await;

    for reason in [
        RegionFlushReason::RegionMigration,
        RegionFlushReason::RemoteWalPrune,
    ] {
        engine
            .handle_request(
                region_id,
                RegionRequest::Flush(RegionFlushRequest {
                    reason: Some(reason),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
    }

    assert_unflushed(&engine, region_id).await;
}

#[tokio::test]
async fn test_successful_staging_end_keeps_rows_of_rejected_flush() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_range(&engine, region_id, &schema, (0, 3)).await;
    enter_staging(&engine, region_id).await;
    put_range(&engine, region_id, &schema, (3, 5)).await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap_err();

    let imported_file = first_file(&engine.get_region(region_id).unwrap()).await;
    submit_staging_edit(
        &engine,
        region_id,
        imported_file,
        float_range_expr("field_0", 0., 100.).as_json_str().unwrap(),
    )
    .await
    .unwrap();
    engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Leader)
        .await
        .unwrap();

    assert_eq!(5, count_rows(&engine, region_id).await);
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    assert_eq!(5, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_downgrade_flushes_staging_rows_to_normal_manifest() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let (schema, table_dir) = create_staging_region(&engine, region_id).await;
    put_range(&engine, region_id, &schema, (0, 3)).await;

    engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::DowngradingLeader)
        .await
        .unwrap();
    flush_region(&engine, region_id, None).await;

    assert_eq!((1, 0), scan_inputs(&engine, region_id).await);
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_staging_rows_survive_restart() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let (schema, table_dir) = create_staging_region(&engine, region_id).await;
    put_range(&engine, region_id, &schema, (0, 3)).await;

    let engine = env.reopen_engine(engine, MitoConfig::default()).await;
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;

    assert_eq!(3, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_close_flushes_skip_wal_rows_of_staging_region() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let (schema, table_dir) = create_staging_region(&engine, region_id).await;
    put_range_skip_wal(&engine, region_id, &schema, (0, 3)).await;

    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;

    assert_eq!((1, 0), scan_inputs(&engine, region_id).await);
    assert_eq!(3, count_rows(&engine, region_id).await);
}

#[derive(Default)]
struct RequestCountListener {
    count: AtomicUsize,
    /// A flush waits here before it starts while a test holds the write side.
    flush_gate: tokio::sync::RwLock<()>,
}

impl RequestCountListener {
    /// Waits until a worker has received a request batch after the count reached `received`.
    async fn wait_received_after(&self, received: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.count.load(Ordering::Relaxed) == received {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    }
}

#[async_trait]
impl EventListener for RequestCountListener {
    fn on_recv_requests(&self, request_num: usize) {
        self.count.fetch_add(request_num, Ordering::Relaxed);
    }

    async fn on_flush_begin(&self, _region_id: RegionId) {
        let _open = self.flush_gate.read().await;
    }
}

#[tokio::test]
async fn test_unbound_edit_rejected_after_staging_leader_role() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_range(&engine, region_id, &schema, (0, 3)).await;
    flush_region(&engine, region_id, None).await;
    engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::StagingLeader)
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    let file = first_file(&region).await;
    let err = spawn_edit(&engine, region_id, file)
        .await
        .unwrap()
        .unwrap_err();
    assert_matches!(err, Error::RejectWriteInStaging { .. });
    assert!(region.is_staging());
}

#[tokio::test]
async fn test_staged_files_not_listed_after_leaving_staging() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_range(&engine, region_id, &schema, (0, 3)).await;
    flush_region(&engine, region_id, None).await;
    enter_staging(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let file = FileMeta {
        file_id: FileId::random(),
        ..first_file(&region).await
    };
    spawn_edit(&engine, region_id, file).await.unwrap().unwrap();
    assert_eq!(2, region.manifest_sst_entries().await.len());
    assert_eq!(2, region.all_manifest_files().await.0.len());

    // Leaving staging without a commit keeps the staged file out of a later Leader's listing.
    region.set_role(RegionRole::Follower);
    region.set_role(RegionRole::Leader);
    assert_eq!(1, region.manifest_sst_entries().await.len());
    assert_eq!(1, region.all_manifest_files().await.0.len());
}

#[tokio::test]
async fn test_close_time_flush_rejects_queued_and_late_edits() {
    let mut env = TestEnv::new().await;
    let listener = Arc::new(RequestCountListener::default());
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 1,
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            None,
        )
        .await;
    let region_id = RegionId::new(1024, 0);
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_range(&engine, region_id, &schema, (0, 3)).await;
    flush_region(&engine, region_id, None).await;
    enter_staging(&engine, region_id).await;
    put_range_skip_wal(&engine, region_id, &schema, (3, 5)).await;

    let region = engine.get_region(region_id).unwrap();
    let file = first_file(&region).await;
    let queued_file = FileMeta {
        file_id: FileId::random(),
        ..file.clone()
    };
    let late_file = FileMeta {
        file_id: FileId::random(),
        ..file.clone()
    };
    let flush_gate = listener.flush_gate.write().await;
    let manager = region.region_ctx.manifest_lock_for_test().write().await;
    let edit = start_staged_edit(&engine, &region, file).await;

    let received = listener.count.load(Ordering::Relaxed);
    let queued = spawn_edit(&engine, region_id, queued_file.clone());
    listener.wait_received_after(received).await;

    let received = listener.count.load(Ordering::Relaxed);
    let close_engine = engine.clone();
    let close = tokio::spawn(async move {
        close_engine
            .handle_request(
                region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
    });
    listener.wait_received_after(received).await;
    drop(manager);

    // The close-time flush is held back, so both edits arrive while the region waits for it.
    let _ = edit.await;
    let err = queued.await.unwrap().unwrap_err();
    assert_eq!(StatusCode::RegionNotFound, err.status_code());
    let err = spawn_edit(&engine, region_id, late_file.clone())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, err.status_code());

    drop(flush_gate);
    close.await.unwrap().unwrap();

    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    let region = engine.get_region(region_id).unwrap();
    let manifest = region.region_ctx.manifest().await;
    assert!(!manifest.files.contains_key(&queued_file.file_id));
    assert!(!manifest.files.contains_key(&late_file.file_id));
    assert_eq!(5, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_stale_staging_edit_rejected_after_close_time_flush_fails() {
    let fail_parquet = Arc::new(AtomicBool::new(false));
    let writer_flag = fail_parquet.clone();
    let mock_layer = MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _args, inner| {
            Box::new(SuffixFailWriter {
                path: path.to_string(),
                suffix: ".parquet",
                inner,
                fail: writer_flag.clone(),
            })
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(mock_layer);
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_range(&engine, region_id, &schema, (0, 3)).await;
    flush_region(&engine, region_id, None).await;
    enter_staging(&engine, region_id).await;
    put_range_skip_wal(&engine, region_id, &schema, (3, 5)).await;

    fail_parquet.store(true, Ordering::Relaxed);
    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap_err();

    // The close failed, so the region is open, writable and no longer in staging.
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(RegionState::Leader(LeaderState::NORMAL), region.state());
    let file = FileMeta {
        file_id: FileId::random(),
        ..first_file(&region).await
    };
    let file_id = file.file_id;
    let stale_expr = float_range_expr("field_0", 0., 100.).as_json_str().unwrap();
    // The flush task replies before the worker clears its close-time flush state.
    // Wait for that notification before checking the stale staging identity.
    // The busy check precedes the identity check, so retrying cannot hide a missed rejection.
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let result =
                submit_staging_edit(&engine, region_id, file.clone(), stale_expr.clone()).await;
            if !matches!(&result, Err(Error::RegionBusy { .. })) {
                break result;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert_matches!(result.unwrap_err(), Error::RegionState { .. });

    // A later staging for another partition expression does not take the stale edit either.
    fail_parquet.store(false, Ordering::Relaxed);
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    float_range_expr("field_0", 0., 50.).as_json_str().unwrap(),
                ),
            }),
        )
        .await
        .unwrap();
    let result = submit_staging_edit(&engine, region_id, file, stale_expr).await;
    assert_matches!(result.unwrap_err(), Error::RegionState { .. });

    let manager = region.region_ctx.manifest_lock_for_test().read().await;
    assert!(!manager.manifest().files.contains_key(&file_id));
    assert!(
        manager
            .staging_manifest()
            .is_none_or(|staging| !staging.files.contains_key(&file_id))
    );
}

pub(crate) async fn submit_staging_edit(
    engine: &MitoEngine,
    region_id: RegionId,
    file: FileMeta,
    partition_expr: String,
) -> crate::error::Result<()> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    engine
        .inner
        .workers
        .submit_to_worker(
            region_id,
            WorkerRequest::EditRegion(
                RegionEditRequest::new(region_id, edit_adding(file), false, tx)
                    .for_staging(partition_expr),
            ),
        )
        .await
        .unwrap();
    rx.await.unwrap()
}

#[tokio::test]
async fn test_close_during_staged_edit_flushes_skip_wal_rows() {
    let mut env = TestEnv::new().await;
    let listener = Arc::new(RequestCountListener::default());
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 1,
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            None,
        )
        .await;
    let region_id = RegionId::new(1024, 0);
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_range(&engine, region_id, &schema, (0, 3)).await;
    flush_region(&engine, region_id, None).await;
    enter_staging(&engine, region_id).await;
    put_range_skip_wal(&engine, region_id, &schema, (3, 5)).await;

    let region = engine.get_region(region_id).unwrap();
    let file = first_file(&region).await;
    let manager = region.region_ctx.manifest_lock_for_test().write().await;
    let edit = start_staged_edit(&engine, &region, file).await;
    let received = listener.count.load(Ordering::Relaxed);
    let close_engine = engine.clone();
    let close = tokio::spawn(async move {
        close_engine
            .handle_request(
                region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
    });
    // The worker has the close request before the edit, still waiting for the lock, can finish.
    listener.wait_received_after(received).await;
    drop(manager);
    close.await.unwrap().unwrap();
    let _ = edit.await;

    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    assert_eq!(5, count_rows(&engine, region_id).await);
}

/// Waits until a writer is queued on the region's manifest lock while the caller holds it shared.
async fn wait_for_queued_manifest_writer(region: &MitoRegionRef) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while region
            .region_ctx
            .manifest_lock_for_test()
            .try_read()
            .is_ok()
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn test_close_waits_for_manifest_lock_before_leaving_staging() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    create_staging_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    let manager = region.region_ctx.manifest_lock_for_test().read().await;
    let close_engine = engine.clone();
    let close = tokio::spawn(async move {
        close_engine
            .handle_request(
                region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
    });
    wait_for_queued_manifest_writer(&region).await;
    assert!(region.is_staging());

    drop(manager);
    close.await.unwrap().unwrap();
    assert!(!region.is_staging());
}

#[tokio::test]
async fn test_close_after_end_of_staging_is_queued_keeps_committed_result() {
    let mut env = TestEnv::new().await;
    let listener = Arc::new(RequestCountListener::default());
    let engine = env
        .create_engine_with(
            MitoConfig {
                num_workers: 1,
                ..Default::default()
            },
            None,
            Some(listener.clone()),
            None,
        )
        .await;
    let region_id = RegionId::new(1024, 0);
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_range(&engine, region_id, &schema, (0, 3)).await;
    enter_staging(&engine, region_id).await;
    put_range(&engine, region_id, &schema, (3, 5)).await;
    let region = engine.get_region(region_id).unwrap();
    let file = first_file(&region).await;
    submit_staging_edit(
        &engine,
        region_id,
        file,
        float_range_expr("field_0", 0., 100.).as_json_str().unwrap(),
    )
    .await
    .unwrap();

    let manager = region.region_ctx.manifest_lock_for_test().read().await;
    let end_engine = engine.clone();
    let end = tokio::spawn(async move {
        end_engine
            .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Leader)
            .await
    });
    wait_for_queued_manifest_writer(&region).await;
    let received = listener.count.load(Ordering::Relaxed);
    let close_engine = engine.clone();
    let close = tokio::spawn(async move {
        close_engine
            .handle_request(
                region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            )
            .await
    });
    listener.wait_received_after(received).await;
    drop(manager);

    end.await.unwrap().unwrap();
    close.await.unwrap().unwrap();
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    let reopened = engine.get_region(region_id).unwrap();
    assert_eq!(
        Some(float_range_expr("field_0", 0., 100.).as_json_str().unwrap()),
        reopened.metadata().partition_expr
    );
    assert_eq!(5, count_rows(&engine, region_id).await);
}

#[rstest::rstest]
#[case::committed(false)]
#[case::downgraded(true)]
#[tokio::test]
async fn test_writes_wait_while_staging_ends(#[case] downgrade: bool) {
    let mut env = TestEnv::new().await;
    let listener = Arc::new(CountingStallListener::default());
    let engine = env
        .create_engine_with(MitoConfig::default(), None, Some(listener.clone()), None)
        .await;
    let region_id = RegionId::new(1024, 0);
    let (schema, _) = create_staging_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    region.state_control().begin_staging_commit().unwrap();

    let put_engine = engine.clone();
    let put = tokio::spawn(async move {
        put_engine
            .handle_request(
                region_id,
                RegionRequest::Put(RegionPutRequest {
                    rows: Rows {
                        schema,
                        rows: build_rows(0, 3),
                    },
                    hint: None,
                    partition_expr_version: None,
                    skip_wal: false,
                }),
            )
            .await
    });
    wait_for_stalls(&listener, 1).await;
    assert!(region.version().memtables.is_empty());

    if downgrade {
        region.state_control().begin_downgrade();
    }
    region
        .state_control()
        .finish_staging_commit(StagingCommitOutcome::Committed);
    send_staging_ended(&engine, &region).await;

    // The drained write sees the state that the end of staging left: a downgrade refuses it.
    let result = put.await.unwrap();
    assert_eq!(downgrade, result.is_err());
    assert_eq!(downgrade, region.version().memtables.is_empty());
}

#[tokio::test]
async fn test_writes_after_staging_ends_wait_for_stalled_writes() {
    let mut env = TestEnv::new().await;
    let listener = Arc::new(CountingStallListener::default());
    let engine = env
        .create_engine_with(MitoConfig::default(), None, Some(listener.clone()), None)
        .await;
    let region_id = RegionId::new(1024, 0);
    let (schema, _) = create_staging_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    region.state_control().begin_staging_commit().unwrap();
    let put_engine = engine.clone();
    let rows = Rows {
        schema,
        rows: build_rows(0, 3),
    };
    let put = tokio::spawn(async move { put_rows(&put_engine, region_id, rows).await });
    wait_for_stalls(&listener, 1).await;

    // A delete of the same rows that arrives after staging ended, before the worker drains the
    // stalled put, waits behind it.
    region
        .state_control()
        .finish_staging_commit(StagingCommitOutcome::Committed);
    let delete_engine = engine.clone();
    let rows = Rows {
        schema: delete_rows_schema(&CreateRequestBuilder::new().build()),
        rows: build_delete_rows(0, 3),
    };
    let delete = tokio::spawn(async move { delete_rows(&delete_engine, region_id, rows).await });
    wait_for_stalls(&listener, 2).await;
    send_staging_ended(&engine, &region).await;
    put.await.unwrap();
    delete.await.unwrap();

    assert_eq!(0, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_bulk_writes_after_staging_ends_wait_for_stalled_writes() {
    let mut env = TestEnv::new().await;
    let listener = Arc::new(CountingStallListener::default());
    let engine = env
        .create_engine_with(MitoConfig::default(), None, Some(listener.clone()), None)
        .await;
    let region_id = RegionId::new(1024, 0);
    create_staging_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    region.state_control().begin_staging_commit().unwrap();
    let bulk_insert = |num_rows| {
        let engine = engine.clone();
        let request = RegionRequest::BulkInserts(build_bulk_insert_request(region_id, num_rows));
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };
    let first = bulk_insert(3);
    wait_for_stalls(&listener, 1).await;

    // A bulk write that arrives after staging ended, before the worker drains the stalled one,
    // waits behind it.
    region
        .state_control()
        .finish_staging_commit(StagingCommitOutcome::Committed);
    let second = bulk_insert(5);
    wait_for_stalls(&listener, 2).await;
    assert!(region.version().memtables.is_empty());
    send_staging_ended(&engine, &region).await;
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();

    assert_eq!(5, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_staging_drain_is_scoped_to_region_instance() {
    let mut env = TestEnv::new().await;
    let listener = Arc::new(CountingStallListener::default());
    let engine = env
        .create_engine_with(MitoConfig::default(), None, Some(listener.clone()), None)
        .await;
    let region_id = RegionId::new(1024, 0);
    let (schema, table_dir) = create_staging_region(&engine, region_id).await;
    let start_write = |region: &MitoRegionRef| {
        region.state_control().begin_staging_commit().unwrap();
        let engine = engine.clone();
        let request = RegionRequest::BulkInserts(build_bulk_insert_request(region_id, 3));
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };

    // Close after releasing the manifest lock but before notifying the worker.
    let old = engine.get_region(region_id).unwrap();
    let first = start_write(&old);
    wait_for_stalls(&listener, 1).await;
    old.state_control()
        .finish_staging_commit(StagingCommitOutcome::Committed);
    reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
    assert_eq!(
        StatusCode::RegionNotFound,
        first.await.unwrap().unwrap_err().status_code()
    );
    tokio::time::timeout(
        Duration::from_secs(5),
        put_range(&engine, region_id, &schema, (3, 6)),
    )
    .await
    .expect("the reopened region inherited the old staging drain");

    enter_staging(&engine, region_id).await;
    let current = engine.get_region(region_id).unwrap();
    let second = start_write(&current);
    wait_for_stalls(&listener, 2).await;
    current
        .state_control()
        .finish_staging_commit(StagingCommitOutcome::Committed);
    send_staging_ended(&engine, &old).await;
    assert!(current.version().memtables.is_empty());
    send_staging_ended(&engine, &current).await;
    second.await.unwrap().unwrap();
    assert_eq!(6, count_rows(&engine, region_id).await);
}

/// Waits until the engine of `listener` has stalled writes `n` times.
async fn wait_for_stalls(listener: &CountingStallListener, n: usize) {
    tokio::time::timeout(Duration::from_secs(5), listener.wait_for_count(n))
        .await
        .expect("the writes were not stalled");
}

/// Has the worker handle the writes it stalled while the region was ending staging.
async fn send_staging_ended(engine: &MitoEngine, region: &MitoRegionRef) {
    let region_id = region.region_id;
    let (drained, wait) = tokio::sync::oneshot::channel();
    engine
        .inner
        .workers
        .submit_to_worker(
            region_id,
            WorkerRequest::Background {
                region_id,
                notify: BackgroundNotify::StagingEnded(region.region_ctx.clone(), drained),
            },
        )
        .await
        .unwrap();
    wait.await.unwrap();
}

#[tokio::test]
async fn test_migration_flush_retries_while_staging_ends() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1024, 0);
    let (schema, _) = create_staging_region(&engine, region_id).await;
    put_range(&engine, region_id, &schema, (0, 3)).await;
    let region = engine.get_region(region_id).unwrap();
    let migration_flush = || {
        engine.handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest {
                reason: Some(RegionFlushReason::RegionMigration),
                ..Default::default()
            }),
        )
    };

    region.state_control().begin_staging_commit().unwrap();
    assert_eq!(Some(RegionRole::StagingLeader), engine.role(region_id));
    let error = migration_flush().await.unwrap_err();
    assert_eq!(RetryHint::Retryable, error.retry_hint());

    region
        .state_control()
        .finish_staging_commit(StagingCommitOutcome::Committed);
    assert_eq!(0, migration_flush().await.unwrap().affected_rows);
}

#[tokio::test]
async fn test_apply_staging_manifest_revalidates_after_close_during_read() {
    use object_store::layers::mock;
    use tokio::sync::Notify;

    #[derive(Default)]
    struct ReadGate {
        armed: AtomicBool,
        entered: Notify,
        release: Notify,
    }

    struct ManifestReader {
        inner: mock::Reader,
        is_staging_blob: bool,
        gate: Arc<ReadGate>,
    }

    impl ManifestReader {
        async fn pause(&self) {
            if self.is_staging_blob && self.gate.armed.swap(false, Ordering::Relaxed) {
                self.gate.entered.notify_one();
                self.gate.release.notified().await;
            }
        }
    }

    impl mock::Read for ManifestReader {
        async fn open(
            &self,
            range: mock::BytesRange,
        ) -> mock::Result<(mock::RpRead, Box<dyn mock::ReadStreamDyn>)> {
            let result = self.inner.open_dyn(range).await?;
            self.pause().await;
            Ok(result)
        }

        async fn read(&self, range: mock::BytesRange) -> mock::Result<(mock::RpRead, Buffer)> {
            // Retain a successful read across Close. A missing blob must not mask the worker's
            // late state/binding check by making the object-store read fail first.
            let result = self.inner.read_dyn(range).await?;
            self.pause().await;
            Ok(result)
        }
    }

    for reopen in [false, true] {
        let gate = Arc::new(ReadGate::default());
        let reader_gate = gate.clone();
        let layer = MockLayerBuilder::default()
            .reader_factory(Arc::new(move |path, _, inner| {
                Box::new(ManifestReader {
                    inner,
                    is_staging_blob: path.contains("/staging/blob/"),
                    gate: reader_gate.clone(),
                }) as mock::Reader
            }))
            .build()
            .unwrap();
        let mut env = TestEnv::new().await.with_mock_layer(layer);
        let engine = env
            .create_engine(MitoConfig {
                num_workers: 1,
                schedule_compaction_after_edit: false,
                ..Default::default()
            })
            .await;
        let region_id = RegionId::new(1024, 0);
        let create = CreateRequestBuilder::new().build();
        let schema = rows_schema(&create);
        let table_dir = create.table_dir.clone();
        engine
            .handle_request(region_id, RegionRequest::Create(create))
            .await
            .unwrap();
        put_range(&engine, region_id, &schema, (0, 3)).await;
        enter_staging(&engine, region_id).await;
        let old = engine.get_region(region_id).unwrap();
        let partition_expr = float_range_expr("field_0", 0., 100.).as_json_str().unwrap();
        let manifests = engine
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
        gate.armed.store(true, Ordering::Relaxed);
        let apply_engine = engine.clone();
        let apply = tokio::spawn(async move {
            apply_engine
                .handle_request(
                    region_id,
                    RegionRequest::ApplyStagingManifest(ApplyStagingManifestRequest {
                        partition_expr,
                        central_region_id: region_id,
                        manifest_path: manifests.manifest_paths[&region_id].clone(),
                    }),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            engine.handle_request(
                region_id,
                RegionRequest::Close(RegionCloseRequest::default()),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!apply.is_finished());
        let observed = if reopen {
            reopen_region(&engine, region_id, table_dir.clone(), true, HashMap::new()).await;
            let replacement = engine.get_region(region_id).unwrap();
            assert!(!Arc::ptr_eq(&old, &replacement));
            replacement
        } else {
            old.clone()
        };
        let before = observed.region_ctx.manifest().await;
        gate.release.notify_one();
        let error = tokio::time::timeout(Duration::from_secs(5), apply)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(
            if reopen {
                StatusCode::RegionNotReady
            } else {
                StatusCode::RegionNotFound
            },
            error.status_code()
        );
        let after = observed.region_ctx.manifest().await;
        assert_eq!(before.manifest_version, after.manifest_version);
        assert_eq!(before.files, after.files);
        if !reopen {
            assert!(!engine.is_region_exists(region_id));
            reopen_region(&engine, region_id, table_dir, true, HashMap::new()).await;
        }
        assert_eq!(3, count_rows(&engine, region_id).await);
        engine.stop().await.unwrap();
    }
}
