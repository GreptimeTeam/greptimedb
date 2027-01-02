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

use std::assert_matches;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use api::v1::Rows;
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use datatypes::value::Value;
use object_store::layers::mock::{
    Buffer, Error as MockError, ErrorKind, Metadata, MockLayer, MockLayerBuilder,
    Result as MockResult, Write, Writer,
};
use partition::expr::{PartitionExpr, col};
use store_api::region_engine::{
    RegionEngine, RegionRole, RemapManifestsRequest, SettableRegionRoleState, SplitPhase,
};
use store_api::region_request::{
    EnterStagingRequest, RegionFlushRequest, RegionRequest, RegionRequirements,
    StagingPartitionDirective,
};
use store_api::storage::{FileId, RegionId};

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::listener::CompactionListener;
use crate::error::Error;
use crate::manifest::action::{RegionEdit, RegionManifest, RegionMetaAction, RegionMetaActionList};
use crate::manifest::storage::manifest_dir;
use crate::manifest::storage::staging::{StagingBlobStorage, staging_blob_path};
use crate::region::{IndexBuildSource, IndexPublication, MitoRegionRef};
use crate::remap_manifest::RemapManifest;
use crate::request::WorkerRequest;
use crate::sst::file::FileMeta;
use crate::sst::location::region_dir_from_table_dir;
use crate::test_util::sst_util::new_sparse_primary_key;
use crate::test_util::{
    CheckpointTaskBlocker, CreateRequestBuilder, DeltaFaults, Gate, TestEnv, build_rows,
    encode_delta, flush_region, publish_delta, put_rows, reopen_region, rows_schema,
    sparse_metric_create_request, sparse_metric_put,
};

#[tokio::test]
async fn test_remap_manifests_invalid_partition_expr() {
    common_telemetry::init_default_ut_logging();
    test_remap_manifests_invalid_partition_expr_with_format(false).await;
    test_remap_manifests_invalid_partition_expr_with_format(true).await;
}

async fn test_remap_manifests_invalid_partition_expr_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("invalid-partition-expr").await;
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

    let err = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
            region_id,
            input_regions: vec![region_id],
            region_mapping: [(region_id, vec![region_id])].into_iter().collect(),
            new_partition_exprs: [(region_id, "invalid expr".to_string())]
                .into_iter()
                .collect(),
        })
        .await
        .unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::InvalidPartitionExpr { .. }
    )
}

#[tokio::test]
async fn test_remap_manifests_invalid_region_state() {
    common_telemetry::init_default_ut_logging();
    test_remap_manifests_invalid_region_state_with_format(false).await;
    test_remap_manifests_invalid_region_state_with_format(true).await;
}

fn range_expr(col_name: &str, start: i64, end: i64) -> PartitionExpr {
    col(col_name)
        .gt_eq(Value::Int64(start))
        .and(col(col_name).lt(Value::Int64(end)))
}

async fn test_remap_manifests_invalid_region_state_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("invalid-region-state").await;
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

    let err = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
            region_id,
            input_regions: vec![region_id],
            region_mapping: [(region_id, vec![region_id])].into_iter().collect(),
            new_partition_exprs: [(region_id, range_expr("x", 0, 100).as_json_str().unwrap())]
                .into_iter()
                .collect(),
        })
        .await
        .unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RegionState { .. }
    )
}

#[tokio::test]
async fn test_remap_manifests_invalid_input_regions() {
    common_telemetry::init_default_ut_logging();
    test_remap_manifests_invalid_input_regions_with_format(false).await;
    test_remap_manifests_invalid_input_regions_with_format(true).await;
}

async fn test_remap_manifests_invalid_input_regions_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("invalid-input-regions").await;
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
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::StagingLeader)
        .await
        .unwrap();
    let err = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
            region_id,
            input_regions: vec![region_id, RegionId::new(2, 1)],
            region_mapping: [(region_id, vec![region_id])].into_iter().collect(),
            new_partition_exprs: [(region_id, range_expr("x", 0, 100).as_json_str().unwrap())]
                .into_iter()
                .collect(),
        })
        .await
        .unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::InvalidRequest { .. }
    )
}

#[tokio::test]
async fn test_validate_only_checks_without_staging() {
    common_telemetry::init_default_ut_logging();
    test_validate_only_checks_without_staging_with_format(false).await;
    test_validate_only_checks_without_staging_with_format(true).await;
}

async fn test_validate_only_checks_without_staging_with_format(flat_format: bool) {
    // The repartition procedure asks the merge sources before it publishes the new routes, so the
    // region is not in staging yet. The instruction must still be answered: it inspects the
    // ordinary manifest, stages nothing, and returns no manifest paths.
    let mut env = TestEnv::with_prefix("validate-only").await;
    let engine = env
        .create_engine(MitoConfig {
            default_flat_format: flat_format,
            ..Default::default()
        })
        .await;

    let region_id = RegionId::new(1, 1);
    let expr_json = range_expr("tag_0", 0, 100).as_json_str().unwrap();
    let request = CreateRequestBuilder::new()
        .partition_expr_json(Some(expr_json.clone()))
        .build();
    let column_schemas = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    put_rows(
        &engine,
        region_id,
        Rows {
            schema: column_schemas,
            rows: build_rows(0, 10),
        },
    )
    .await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
        .unwrap();

    let validate_request = || RemapManifestsRequest {
        validate_only: true,
        use_remap_staging_blob: false,
        split_phase: None,
        region_id,
        input_regions: vec![region_id],
        region_mapping: [(region_id, vec![RegionId::new(1, 2)])]
            .into_iter()
            .collect(),
        new_partition_exprs: [(RegionId::new(1, 2), expr_json.clone())]
            .into_iter()
            .collect(),
    };
    let result = engine.remap_manifests(validate_request()).await.unwrap();
    assert!(
        result.manifest_paths.is_empty(),
        "{:?}",
        result.manifest_paths
    );

    // Nothing was staged: the same request without the flag is refused, which is the very error
    // a datanode that ignores the flag would hit.
    let err = engine
        .remap_manifests(RemapManifestsRequest {
            validate_only: false,
            ..validate_request()
        })
        .await
        .unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RegionState { .. }
    );
}

#[tokio::test]
async fn test_split_reuses_only_current_committed_manifest() {
    let reads = Arc::new(AtomicUsize::new(0));
    let observed = reads.clone();
    let exit_on_list = Arc::new(Mutex::new(None::<crate::region::MitoRegionRef>));
    let exit = exit_on_list.clone();
    let layer = MockLayerBuilder::default()
        .lister_factory(Arc::new(move |path, _, lister| {
            if path.contains("/manifest/")
                && let Some(region) = exit.lock().unwrap().take()
            {
                region.exit_staging().unwrap();
            }
            lister
        }))
        .reader_factory(Arc::new(move |path, _, reader| {
            if path.contains("/manifest/") {
                observed.fetch_add(1, Ordering::Relaxed);
            }
            reader
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 1);
    let target = RegionId::new(1, 2);
    let create = CreateRequestBuilder::new()
        .partition_expr_json(Some(range_expr("tag_0", 0, 100).as_json_str().unwrap()))
        .build();
    let schema = rows_schema(&create);
    engine
        .handle_request(source, RegionRequest::Create(create))
        .await
        .unwrap();
    super::compaction_test::put_and_flush(&engine, source, &schema, 0..3).await;
    let region = engine.get_region(source).unwrap();
    let committed = region.region_ctx.manifest().await;
    let left = range_expr("tag_0", 0, 50).as_json_str().unwrap();
    let right = range_expr("tag_0", 50, 100).as_json_str().unwrap();
    let request = RemapManifestsRequest {
        validate_only: false,
        use_remap_staging_blob: false,
        split_phase: None,
        region_id: source,
        input_regions: vec![source],
        region_mapping: [(source, vec![source, target])].into(),
        new_partition_exprs: [(source, left.clone()), (target, right)].into(),
    };
    engine
        .handle_request(
            source,
            RegionRequest::EnterStaging(EnterStagingRequest {
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(left),
                requirements: RegionRequirements::empty(),
            }),
        )
        .await
        .unwrap();

    // A previous Apply can already have changed the staging view on a retry.
    region
        .region_ctx
        .manifest_lock_for_test()
        .write()
        .await
        .update(add_file(source, FileId::random()), true)
        .await
        .unwrap();

    reads.store(0, Ordering::Relaxed);
    let result = engine.remap_manifests(request.clone()).await.unwrap();
    assert_eq!(0, reads.load(Ordering::Relaxed));
    let store = region
        .region_ctx
        .manifest_lock_for_test()
        .read()
        .await
        .store();
    let blobs = store.staging_storage().blob_storage();
    for id in [source, target] {
        let bytes = blobs.get(&result.manifest_paths[&id]).await.unwrap();
        let manifest = RegionManifest::decode(&bytes).unwrap();
        assert_eq!(committed.files, manifest.files);
        assert_eq!(
            manifest.metadata.partition_expr.as_ref(),
            Some(&request.new_partition_exprs[&id])
        );
    }

    // A different staging directive cannot authorize reuse of this snapshot.
    let mut other = request.clone();
    other
        .new_partition_exprs
        .insert(source, range_expr("tag_0", 0, 40).as_json_str().unwrap());
    reads.store(0, Ordering::Relaxed);
    engine.remap_manifests(other).await.unwrap();
    assert!(reads.load(Ordering::Relaxed) > 0);

    // A retried remap must see a commit that landed without updating the local view.
    let file_id = FileId::random();
    let version = committed.manifest_version + 1;
    publish_delta(
        &env.get_object_store().unwrap(),
        &region.access_layer().build_region_dir(source),
        version,
        encode_delta(add_file(source, file_id)).await,
    )
    .await;
    let result = engine.remap_manifests(request.clone()).await.unwrap();
    let bytes = blobs.get(&result.manifest_paths[&source]).await.unwrap();
    let manifest = RegionManifest::decode(&bytes).unwrap();
    assert_eq!(version, manifest.manifest_version);
    assert!(manifest.files.contains_key(&file_id));

    // Falling back to storage must not publish into an abandoned staging session.
    *exit_on_list.lock().unwrap() = Some(region);
    let err = engine.remap_manifests(request).await.unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RegionBusy { .. }
    );
}

#[rstest::rstest]
#[case::enter_staging(false)]
#[case::direct_promotion(true)]
#[tokio::test]
async fn test_merge_replay_cannot_overwrite_new_staging_session(#[case] direct: bool) {
    use object_store::layers::mock;

    use crate::test_util::Gate;

    struct HeldLister {
        inner: mock::Lister,
        gate: Arc<Gate>,
    }

    impl mock::List for HeldLister {
        async fn next(&mut self) -> mock::Result<Option<mock::Entry>> {
            self.gate.pass().await;
            self.inner.next().await
        }
    }

    let gate = Arc::new(Gate::default());
    let replay = gate.clone();
    let layer = MockLayerBuilder::default()
        .lister_factory(Arc::new(move |path, _, inner| {
            if path.contains("/manifest/") {
                Box::new(HeldLister {
                    inner,
                    gate: replay.clone(),
                })
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 1);
    let other = RegionId::new(1, 2);
    let target = RegionId::new(1, 3);
    for id in [source, other] {
        engine
            .handle_request(
                id,
                RegionRequest::Create(CreateRequestBuilder::new().build()),
            )
            .await
            .unwrap();
    }
    let enter = async || {
        if direct {
            engine
                .set_region_role_state_gracefully(source, SettableRegionRoleState::StagingLeader)
                .await
                .unwrap();
        } else {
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
    };
    let request = |end| RemapManifestsRequest {
        validate_only: false,
        use_remap_staging_blob: false,
        split_phase: None,
        region_id: source,
        input_regions: vec![source, other],
        region_mapping: [(source, vec![target]), (other, vec![target])].into(),
        new_partition_exprs: [(target, range_expr("tag_0", 0, end).as_json_str().unwrap())].into(),
    };
    enter().await;
    gate.arm();
    let old = request(50);
    let old_engine = engine.clone();
    let stale = tokio::spawn(async move { old_engine.remap_manifests(old).await });
    gate.wait_entered().await;

    // Publish a different expression at the same key before the old replay resumes.
    engine
        .set_region_role_state_gracefully(source, SettableRegionRoleState::Leader)
        .await
        .unwrap();
    let region = engine.get_region(source).unwrap();
    assert!(!region.is_staging());
    enter().await;
    let current = engine.remap_manifests(request(100)).await.unwrap();
    gate.release();
    let err = stale.await.unwrap().unwrap_err();
    assert_matches!(
        err.into_inner().as_any().downcast_ref::<Error>().unwrap(),
        Error::RegionBusy { .. }
    );
    let store = region
        .region_ctx
        .manifest_lock_for_test()
        .read()
        .await
        .store();
    let bytes = store
        .staging_storage()
        .blob_storage()
        .get(&current.manifest_paths[&target])
        .await
        .unwrap();
    let manifest = RegionManifest::decode(&bytes).unwrap();
    assert_eq!(
        manifest.metadata.partition_expr,
        Some(range_expr("tag_0", 0, 100).as_json_str().unwrap())
    );
}

fn add_file(region_id: RegionId, file_id: FileId) -> RegionMetaActionList {
    let file = FileMeta {
        region_id,
        file_id,
        ..Default::default()
    };
    RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
        files_to_add: vec![file.into()],
        ..Default::default()
    }))
}

#[tokio::test]
async fn test_remap_replays_lost_response_before_later_commit() {
    let faults = DeltaFaults::default();
    let mut env = TestEnv::new().await.with_mock_layer(faults.layer());
    let engine = env
        .create_engine(MitoConfig {
            manifest_checkpoint_distance: 0,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(1, 1);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let file_id = FileId::random();
    let (version, store) = {
        let mut manager = region.region_ctx.manifest_lock_for_test().write().await;
        faults.lose_next_response();
        let action = add_file(region_id, file_id);
        manager.update(action, false).await.unwrap_err();
        let version = manager
            .update(crate::test_util::nop_action(), false)
            .await
            .unwrap();
        assert_eq!(manager.manifest().manifest_version, version);
        assert!(!manager.manifest().files.contains_key(&file_id));
        (version, manager.store())
    };
    let expr = range_expr("tag_0", 0, 50).as_json_str().unwrap();
    engine
        .handle_request(
            region_id,
            RegionRequest::EnterStaging(EnterStagingRequest {
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(expr.clone()),
                requirements: RegionRequirements::empty(),
            }),
        )
        .await
        .unwrap();
    let result = engine
        .remap_manifests(RemapManifestsRequest {
            region_id,
            input_regions: vec![region_id],
            region_mapping: [(region_id, vec![region_id])].into(),
            new_partition_exprs: [(region_id, expr)].into(),
            validate_only: false,
            use_remap_staging_blob: false,
            split_phase: None,
        })
        .await
        .unwrap();
    let bytes = store
        .staging_storage()
        .blob_storage()
        .get(&result.manifest_paths[&region_id])
        .await
        .unwrap();
    let manifest = RegionManifest::decode(&bytes).unwrap();
    assert_eq!(version, manifest.manifest_version);
    assert!(manifest.files.contains_key(&file_id));
}

#[tokio::test]
async fn test_remap_manifests_success() {
    common_telemetry::init_default_ut_logging();
    test_remap_manifests_success_with_format(false).await;
    test_remap_manifests_success_with_format(true).await;
}

async fn test_remap_manifests_success_with_format(flat_format: bool) {
    let mut env = TestEnv::with_prefix("engine-stop").await;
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
}

struct FailStagingCloseWriter {
    inner: Writer,
    gate: Arc<Gate>,
    fails: bool,
    aborted: Arc<AtomicBool>,
}

impl Write for FailStagingCloseWriter {
    async fn write(&mut self, bytes: Buffer) -> MockResult<()> {
        self.inner.write(bytes).await
    }

    async fn close(&mut self) -> MockResult<Metadata> {
        self.gate.pass().await;
        if !self.fails {
            return self.inner.close().await;
        }
        Err(MockError::new(
            ErrorKind::Unexpected,
            "staging close failed",
        ))
    }

    async fn abort(&mut self) -> MockResult<()> {
        self.aborted.store(true, Ordering::Relaxed);
        self.inner.abort().await
    }
}

/// Holds the first staging upload at `gate` if it is armed, then fails it if `fails`.
fn hold_first_staging_close(gate: Arc<Gate>, fails: bool, aborted: Arc<AtomicBool>) -> MockLayer {
    let first = AtomicBool::new(true);
    MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _, inner| {
            if path.contains("/staging/blob/") && first.swap(false, Ordering::Relaxed) {
                Box::new(FailStagingCloseWriter {
                    inner,
                    gate: gate.clone(),
                    fails,
                    aborted: aborted.clone(),
                })
            } else {
                inner
            }
        }))
        .build()
        .unwrap()
}

const SPLIT_SOURCE: RegionId = RegionId::new(1, 1);
const SPLIT_TARGETS: [RegionId; 3] = [
    RegionId::new(1, 2),
    RegionId::new(1, 3),
    RegionId::new(1, 4),
];

fn split_request(phase: SplitPhase) -> RemapManifestsRequest {
    RemapManifestsRequest {
        region_id: SPLIT_SOURCE,
        input_regions: vec![SPLIT_SOURCE],
        region_mapping: [(SPLIT_SOURCE, SPLIT_TARGETS.to_vec())].into(),
        new_partition_exprs: SPLIT_TARGETS
            .into_iter()
            .zip([(0, 50), (50, 80), (80, 100)])
            .map(|(id, (start, end))| {
                let expr = range_expr("tag_0", start, end);
                (id, expr.as_json_str().unwrap())
            })
            .collect(),
        split_phase: Some(phase),
        ..Default::default()
    }
}

/// Returns the request of another split, which has only the first two targets.
fn split_in_two_request(phase: SplitPhase) -> RemapManifestsRequest {
    let mut request = split_request(phase);
    request.new_partition_exprs.remove(&SPLIT_TARGETS[2]);
    let targets = request.region_mapping.get_mut(&SPLIT_SOURCE).unwrap();
    targets.truncate(2);
    request
}

async fn export_split(engine: &MitoEngine, phase: SplitPhase) -> HashMap<RegionId, String> {
    let response = engine.remap_manifests(split_request(phase)).await.unwrap();
    response.manifest_paths
}

/// The timeout catches a request that waits for something the test holds, instead of being rejected.
async fn assert_split_rejected(engine: &MitoEngine, request: RemapManifestsRequest, reason: &str) {
    let error = tokio::time::timeout(Duration::from_secs(5), engine.remap_manifests(request))
        .await
        .unwrap_or_else(|_| panic!("not rejected with: {reason}"))
        .unwrap_err();
    let message = error.output_msg();
    assert!(message.contains(reason), "{message}");
}

/// Applies a Leader lease that was sent just now.
fn end_split_with_lease(engine: &MitoEngine) {
    let now = Instant::now();
    engine
        .get_region(SPLIT_SOURCE)
        .unwrap()
        .state_control()
        .apply_lease(RegionRole::Leader, now, now + Duration::from_secs(60), None);
}

/// Every target stages its own manifest, so that dropping the target also removes it.
fn target_staging(region: &MitoRegionRef, target: RegionId) -> StagingBlobStorage {
    let dir = region_dir_from_table_dir(region.table_dir(), target, region.path_type());
    StagingBlobStorage::new(
        staging_blob_path(&manifest_dir(&dir)),
        region.access_layer().object_store().clone(),
    )
}

async fn staged_split_manifests(
    region: &MitoRegionRef,
    paths: &HashMap<RegionId, String>,
    prefix: &str,
) -> Vec<RegionManifest> {
    assert_eq!(paths.len(), SPLIT_TARGETS.len());
    let exprs = split_request(SplitPhase::Base).new_partition_exprs;
    let mut manifests = Vec::new();
    for target in SPLIT_TARGETS {
        let storage = target_staging(region, target);
        // The caller recognizes a datanode that predates split phases by its paths.
        assert!(paths[&target].starts_with(prefix));
        let bytes = storage.get(&paths[&target]).await.unwrap();
        let manifest = RegionManifest::decode(&bytes).unwrap();
        assert_eq!(manifest.metadata.region_id, target);
        let expr = manifest.metadata.partition_expr.as_ref();
        assert_eq!(expr, Some(&exprs[&target]));
        manifests.push(manifest);
    }
    manifests
}

async fn assert_one_staged_file_per_target(region: &MitoRegionRef) {
    for target in SPLIT_TARGETS {
        let storage = target_staging(region, target);
        let entries = storage.object_store().list(storage.path()).await.unwrap();
        let files = entries.iter().filter(|entry| entry.metadata().is_file());
        assert_eq!(files.count(), 1);
    }
}

async fn enter_staging(engine: &MitoEngine, partition_directive: StagingPartitionDirective) {
    let request = EnterStagingRequest {
        partition_directive,
        requirements: RegionRequirements::empty(),
    };
    engine
        .handle_request(SPLIT_SOURCE, RegionRequest::EnterStaging(request))
        .await
        .unwrap();
}

async fn reject_writes_in_staging(engine: &MitoEngine) {
    enter_staging(engine, StagingPartitionDirective::RejectAllWrites).await;
}

#[tokio::test]
async fn test_split_export_rejects_other_shapes() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let create = RegionRequest::Create(CreateRequestBuilder::new().build());
    engine.handle_request(SPLIT_SOURCE, create).await.unwrap();

    fn replace_target(request: &mut RemapManifestsRequest, id: RegionId) {
        let targets = request.region_mapping.get_mut(&SPLIT_SOURCE).unwrap();
        let expr = request.new_partition_exprs.remove(&targets[1]).unwrap();
        targets[1] = id;
        request.new_partition_exprs.insert(id, expr);
    }
    // Each one is valid apart from a single change.
    type Change = fn(&mut RemapManifestsRequest);
    let not_new = "is not a new region in the table and group";
    let mismatched = "requires at least two distinct new regions with one partition expression";
    let invalid: [(Change, &str); 11] = [
        (|request| replace_target(request, SPLIT_SOURCE), not_new),
        (
            |request| replace_target(request, RegionId::new(2, 3)),
            not_new,
        ),
        // This region would have the directory of the first target.
        (
            |request| replace_target(request, RegionId::with_group_and_seq(1, 1, 2)),
            not_new,
        ),
        (
            |request| request.region_mapping.get_mut(&SPLIT_SOURCE).unwrap()[1] = SPLIT_TARGETS[0],
            mismatched,
        ),
        (
            |request| {
                // The number of expressions still matches.
                let exprs = &mut request.new_partition_exprs;
                let expr = exprs.remove(&SPLIT_TARGETS[1]).unwrap();
                exprs.insert(RegionId::new(1, 9), expr);
            },
            mismatched,
        ),
        (
            |request| {
                let exprs = &mut request.new_partition_exprs;
                let expr = exprs[&SPLIT_TARGETS[1]].clone();
                exprs.insert(RegionId::new(1, 9), expr);
            },
            mismatched,
        ),
        (
            |request| {
                let [only, ..] = SPLIT_TARGETS;
                request.region_mapping.insert(SPLIT_SOURCE, vec![only]);
                request.new_partition_exprs.retain(|id, _| *id == only);
            },
            mismatched,
        ),
        (
            |request| request.input_regions.push(RegionId::new(1, 9)),
            "reads only its source",
        ),
        (
            |request| {
                let other = (RegionId::new(1, 9), SPLIT_TARGETS.to_vec());
                request.region_mapping.extend([other]);
            },
            "maps only its source",
        ),
        (
            |request| {
                let targets = request.region_mapping.remove(&SPLIT_SOURCE).unwrap();
                request.region_mapping.insert(RegionId::new(1, 9), targets);
            },
            "maps only its source",
        ),
        (
            |request| request.validate_only = true,
            "no validate-only mode",
        ),
    ];
    for (change, reason) in invalid {
        let mut request = split_request(SplitPhase::Base);
        change(&mut request);
        assert_split_rejected(&engine, request, reason).await;
    }
    export_split(&engine, SplitPhase::Base).await;
}

async fn wait_compaction_held(listener: &CompactionListener) {
    tokio::time::timeout(Duration::from_secs(5), listener.wait_handle_finished())
        .await
        .expect("no compaction ran");
}

/// A refused base does not cancel the running compaction.
#[tokio::test]
async fn test_split_base_rejects_narthex_source() {
    let mut env = TestEnv::new().await;
    let listener = Arc::new(CompactionListener::default());
    let engine = env
        .create_engine_with(MitoConfig::default(), None, Some(listener.clone()), None)
        .await;
    let create = RegionRequest::Create(sparse_metric_create_request("narthex"));
    engine.handle_request(SPLIT_SOURCE, create).await.unwrap();
    let metadata = engine.get_region(SPLIT_SOURCE).unwrap().metadata();
    for ts in [0, 1000] {
        let key = new_sparse_primary_key(&["a"], &metadata, 42, 7);
        let put = sparse_metric_put(key, ts, Some(1.0));
        engine.handle_request(SPLIT_SOURCE, put).await.unwrap();
        flush_region(&engine, SPLIT_SOURCE, None).await;
    }

    let compact = RegionRequest::Compact(Default::default());
    let (compacted, ()) = tokio::join!(engine.handle_request(SPLIT_SOURCE, compact), async {
        wait_compaction_held(&listener).await;
        let base = split_request(SplitPhase::Base);
        let mut other_shape = base.clone();
        other_shape.input_regions.clear();
        assert_split_rejected(&engine, other_shape, "reads only its source").await;
        assert_split_rejected(&engine, base, "does not support Narthex").await;
        listener.wake();
    });
    compacted.unwrap();
}

/// A Leader lease can end the split while its base still waits for a compaction.
#[tokio::test]
async fn test_split_base_ended_during_compaction_stages_nothing() {
    let staged = Arc::new(AtomicBool::new(false));
    let opened = staged.clone();
    let layer = MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _, inner| {
            opened.fetch_or(path.contains("/staging/blob/"), Ordering::Relaxed);
            inner
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let listener = Arc::new(CompactionListener::default());
    let engine = env
        .create_engine_with(MitoConfig::default(), None, Some(listener.clone()), None)
        .await;
    let create = CreateRequestBuilder::new().build();
    let schema = rows_schema(&create);
    engine
        .handle_request(SPLIT_SOURCE, RegionRequest::Create(create))
        .await
        .unwrap();
    for rows in [0..3, 3..6] {
        super::compaction_test::put_and_flush(&engine, SPLIT_SOURCE, &schema, rows).await;
    }

    let compact = RegionRequest::Compact(Default::default());
    let (compacted, base) = tokio::join!(engine.handle_request(SPLIT_SOURCE, compact), async {
        wait_compaction_held(&listener).await;
        let base = engine.remap_manifests(split_request(SplitPhase::Base));
        let (base, ()) = tokio::join!(base, async {
            // The first request already runs.
            assert_split_rejected(&engine, split_request(SplitPhase::Base), "is busy").await;
            end_split_with_lease(&engine);
            listener.wake();
        });
        base
    });
    compacted.unwrap_err();
    base.unwrap_err();
    assert!(!staged.load(Ordering::Relaxed));
}

/// The source stays writable after the base, and the delta holds only what changed since.
#[tokio::test]
async fn test_split_export_stages_base_then_delta() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let create = CreateRequestBuilder::new().build();
    let schema = rows_schema(&create);
    engine
        .handle_request(SPLIT_SOURCE, RegionRequest::Create(create))
        .await
        .unwrap();
    let region = engine.get_region(SPLIT_SOURCE).unwrap();
    let write = async |start, end| {
        let rows = Rows {
            schema: schema.clone(),
            rows: build_rows(start, end),
        };
        put_rows(&engine, SPLIT_SOURCE, rows).await;
    };
    write(0, 1).await;
    flush_region(&engine, SPLIT_SOURCE, None).await;
    write(1, 2).await;
    flush_region(&engine, SPLIT_SOURCE, None).await;
    // The delta hands over this row, which no file holds yet.
    write(4, 5).await;

    let source = region.region_ctx.manifest().await;
    let base_files = source.files.clone();
    assert_eq!(base_files.len(), 2);
    assert!(source.flushed_sequence < region.find_committed_sequence());
    let base = export_split(&engine, SplitPhase::Base).await;
    for manifest in staged_split_manifests(&region, &base, "split-base-").await {
        assert_eq!(manifest.files, base_files);
        assert_eq!(manifest.committed_sequence, Some(source.flushed_sequence));
    }
    let compaction = engine
        .handle_request(SPLIT_SOURCE, RegionRequest::Compact(Default::default()))
        .await
        .unwrap_err();
    assert_matches!(
        compaction.into_inner().as_any().downcast_ref::<Error>(),
        Some(Error::CompactionCancelled { .. })
    );

    write(2, 3).await;
    flush_region(&engine, SPLIT_SOURCE, None).await;
    // The targets may have imported the base before its reply was lost.
    assert_eq!(export_split(&engine, SplitPhase::Base).await, base);
    // An index build can finish after the base. The targets need the new index version.
    let indexed = FileMeta::clone(base_files.values().next().unwrap());
    let updated = FileMeta {
        index_version: indexed.index_version + 1,
        ..indexed.clone()
    };
    let schema_version = region.version().metadata.schema_version;
    let published = region
        .region_ctx
        .manifest_writer()
        .index(
            &IndexBuildSource::new(indexed.clone(), schema_version),
            updated.clone(),
        )
        .await
        .unwrap();
    assert_matches!(published, IndexPublication::Committed { .. });
    write(3, 4).await;
    // Entering staging flushes the last write and then rejects new ones.
    reject_writes_in_staging(&engine).await;

    let mut changed = region.region_ctx.manifest().await.files.clone();
    for id in base_files.keys().filter(|id| **id != indexed.file_id) {
        changed.remove(id);
    }
    assert_eq!(changed.len(), 3);
    let mut other_ranges = split_request(SplitPhase::Delta);
    let [first, second, _] = SPLIT_TARGETS;
    let exprs = &mut other_ranges.new_partition_exprs;
    let swapped = [
        (first, exprs[&second].clone()),
        (second, exprs[&first].clone()),
    ];
    exprs.extend(swapped);
    assert_split_rejected(&engine, other_ranges, "No split base was exported").await;
    let delta = export_split(&engine, SplitPhase::Delta).await;
    for manifest in staged_split_manifests(&region, &delta, "split-delta-").await {
        assert_eq!(manifest.files, changed);
        assert_eq!(*manifest.files[&indexed.file_id], updated);
        let committed_sequence = region.find_committed_sequence();
        assert_eq!(manifest.committed_sequence, Some(committed_sequence));
    }

    // The targets may have imported the delta before its reply was lost: do not stage another.
    let storage = target_staging(&region, SPLIT_TARGETS[0]);
    let path = &delta[&SPLIT_TARGETS[0]];
    let full_path = format!("{}{path}", storage.path());
    storage.object_store().delete(&full_path).await.unwrap();
    assert_eq!(export_split(&engine, SplitPhase::Delta).await, delta);
    assert!(!storage.object_store().exists(&full_path).await.unwrap());

    // The base does not serve another staging session.
    reject_writes_in_staging(&engine).await;
    let late = split_request(SplitPhase::Delta);
    assert_split_rejected(&engine, late, "No split base was exported").await;
}

/// A queued base whose caller is gone does not replace the export of another one.
#[tokio::test]
async fn test_split_base_without_caller_changes_nothing() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let create = RegionRequest::Create(CreateRequestBuilder::new().build());
    engine.handle_request(SPLIT_SOURCE, create).await.unwrap();
    let base = export_split(&engine, SplitPhase::Base).await;

    let abandoned = split_in_two_request(SplitPhase::Base);
    let (abandoned, receiver) = WorkerRequest::try_from_remap_manifests_request(abandoned).unwrap();
    drop(receiver);
    let workers = &engine.inner.workers;
    workers
        .submit_to_worker(SPLIT_SOURCE, abandoned)
        .await
        .unwrap();
    assert_eq!(export_split(&engine, SplitPhase::Base).await, base);
}

/// The next split does not wait for a Leader lease to end the abandoned one. A delta needs a source
/// that rejects writes.
#[tokio::test]
async fn test_split_base_replaces_abandoned_split() {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let create = RegionRequest::Create(CreateRequestBuilder::new().build());
    engine.handle_request(SPLIT_SOURCE, create).await.unwrap();
    let region = engine.get_region(SPLIT_SOURCE).unwrap();

    let abandoned = split_in_two_request(SplitPhase::Base);
    let abandoned = engine.remap_manifests(abandoned).await.unwrap();
    let base = export_split(&engine, SplitPhase::Base).await;
    staged_split_manifests(&region, &base, "split-base-").await;
    for (target, path) in abandoned.manifest_paths {
        assert_ne!(base[&target], path);
    }
    reject_writes_in_staging(&engine).await;
    let abandoned = split_in_two_request(SplitPhase::Delta);
    assert_split_rejected(&engine, abandoned, "No split base was exported").await;
    export_split(&engine, SplitPhase::Delta).await;

    end_split_with_lease(&engine);
    export_split(&engine, SplitPhase::Base).await;
    let expr = range_expr("tag_0", 0, 100).as_json_str().unwrap();
    enter_staging(
        &engine,
        StagingPartitionDirective::UpdatePartitionExpr(expr),
    )
    .await;
    let delta = split_request(SplitPhase::Delta);
    assert_split_rejected(&engine, delta, "rejects all writes").await;
}

/// A Leader lease that was sent after the base ends the split, even if the source entered staging
/// before the lease arrived. A source whose lease ran out may already have moved to another node.
#[rstest::rstest]
#[case::ended_by_lease(false)]
#[case::lease_expired(true)]
#[tokio::test]
async fn test_split_that_ended_fails_running_delta(#[case] expired: bool) {
    let (blocker, layer) = CheckpointTaskBlocker::block_split_delta_write();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env.create_engine(MitoConfig::default()).await;
    let create = RegionRequest::Create(CreateRequestBuilder::new().build());
    engine.handle_request(SPLIT_SOURCE, create).await.unwrap();
    let region = engine.get_region(SPLIT_SOURCE).unwrap();
    let now = Instant::now();
    let deadline = now + Duration::from_secs(10);
    engine.require_write_lease();
    engine.freeze_lease_clock(now);
    engine
        .set_region_role_with_lease(SPLIT_SOURCE, RegionRole::Leader, now, deadline, None)
        .unwrap();
    export_split(&engine, SplitPhase::Base).await;
    let sent = Instant::now();
    reject_writes_in_staging(&engine).await;

    let delta = engine.remap_manifests(split_request(SplitPhase::Delta));
    let (delta, _) = tokio::join!(delta, async {
        tokio::time::timeout(Duration::from_secs(5), blocker.wait_until_blocked())
            .await
            .expect("the delta staged no manifest");
        assert_split_rejected(&engine, split_request(SplitPhase::Delta), "is busy").await;
        if expired {
            engine.freeze_lease_clock(deadline);
        } else {
            region
                .state_control()
                .apply_lease(RegionRole::Leader, sent, deadline, None);
        }
        blocker.release();
    });
    assert_eq!(delta.unwrap_err().status_code(), StatusCode::RegionBusy);
    assert!(region.is_staging());
    assert_one_staged_file_per_target(&region).await;
    if expired {
        // The paths of a completed delta are not returned either.
        engine.freeze_lease_clock(now);
        export_split(&engine, SplitPhase::Delta).await;
        engine.freeze_lease_clock(deadline);
        assert_split_rejected(&engine, split_request(SplitPhase::Delta), "is busy").await;
    }
}

/// When the response of a flush is lost, relative to the base.
enum LostFlush {
    Before,
    BeforeAndRetried,
    /// An update that cannot have landed follows the lost flush.
    BeforeRejectedUpdate,
    During,
    /// The base has failed to look for a newer manifest and tries to load the one in storage.
    DuringLoad,
    After,
}

/// Fails an update of the source that cannot have landed.
async fn reject_update(faults: &DeltaFaults, region: &MitoRegionRef) {
    faults.reject_next_write();
    let mut manager = region.region_ctx.manifest_lock_for_test().write().await;
    let update = manager.update(crate::test_util::nop_action(), false);
    update.await.unwrap_err();
}

/// A flush can fail although its update landed. Its rows then stay in the memtable and the next
/// flush writes them to another file, so storage lists them twice.
#[rstest::rstest]
#[case::before_base(LostFlush::Before, false)]
#[case::before_base_without_storage(LostFlush::Before, true)]
#[case::flushed_again_before_base(LostFlush::BeforeAndRetried, false)]
#[case::rejected_update_before_base(LostFlush::BeforeRejectedUpdate, false)]
#[case::during_base(LostFlush::During, false)]
#[case::during_base_without_storage(LostFlush::During, true)]
#[case::during_load(LostFlush::DuringLoad, false)]
#[case::during_load_without_storage(LostFlush::DuringLoad, true)]
#[case::after_base(LostFlush::After, false)]
#[tokio::test]
async fn test_split_exports_rows_of_lost_flush_once(
    #[case] lost_flush: LostFlush,
    #[case] base_cannot_read_storage: bool,
) {
    let faults = DeltaFaults::default();
    let mut env = TestEnv::new().await.with_mock_layer(faults.layer());
    let engine = env.create_engine(MitoConfig::default()).await;
    let create = CreateRequestBuilder::new()
        .insert_option("append_mode", "true")
        .build();
    let rows = Rows {
        schema: rows_schema(&create),
        rows: build_rows(0, 3),
    };
    let create = RegionRequest::Create(create);
    engine.handle_request(SPLIT_SOURCE, create).await.unwrap();
    let region = engine.get_region(SPLIT_SOURCE).unwrap();
    let lose_flush = async || {
        let lost = tokio::time::timeout(Duration::from_secs(5), async {
            put_rows(&engine, SPLIT_SOURCE, rows.clone()).await;
            faults.lose_next_response();
            let flush = RegionRequest::Flush(Default::default());
            engine.handle_request(SPLIT_SOURCE, flush).await
        });
        let lost = lost.await.expect("the write and flush did not finish");
        lost.unwrap_err();
        faults.fail_lists(base_cannot_read_storage);
    };

    let export_base = export_split(&engine, SplitPhase::Base);
    let base = match lost_flush {
        LostFlush::Before => {
            lose_flush().await;
            export_base.await
        }
        LostFlush::BeforeAndRetried => {
            lose_flush().await;
            flush_region(&engine, SPLIT_SOURCE, None).await;
            export_base.await
        }
        LostFlush::BeforeRejectedUpdate => {
            lose_flush().await;
            reject_update(&faults, &region).await;
            export_base.await
        }
        LostFlush::During => {
            faults.list_gate.arm();
            let (base, ()) = tokio::join!(export_base, async {
                // The base has read the installed manifest and looks for a newer one in storage.
                faults.list_gate.wait_entered().await;
                lose_flush().await;
                faults.list_gate.release();
            });
            base
        }
        LostFlush::DuringLoad => {
            faults.fail_lists(true);
            faults.list_gate.arm();
            let (base, ()) = tokio::join!(export_base, async {
                faults.list_gate.wait_entered().await;
                faults.list_gate.arm();
                faults.list_gate.release();
                faults.list_gate.wait_entered().await;
                lose_flush().await;
                faults.list_gate.release();
            });
            base
        }
        LostFlush::After => {
            let base = export_base.await;
            lose_flush().await;
            base
        }
    };
    faults.fail_lists(false);
    let at_base = region.region_ctx.manifest().await;
    reject_writes_in_staging(&engine).await;
    let delta = export_split(&engine, SplitPhase::Delta).await;
    let at_delta = region.region_ctx.manifest().await;

    let base = staged_split_manifests(&region, &base, "split-base-").await;
    let delta = staged_split_manifests(&region, &delta, "split-delta-").await;
    for (base, delta) in base.iter().zip(&delta) {
        assert_eq!(base.files, at_base.files);
        let ids: HashSet<_> = base.files.keys().chain(delta.files.keys()).collect();
        assert_eq!(ids, at_delta.files.keys().collect());
        let files = base.files.values().chain(delta.files.values());
        assert_eq!(files.map(|file| file.num_rows).sum::<u64>(), 3);
    }
}

/// Storage can hold a newer manifest although no update of this instance is missing from it. An
/// update that cannot have landed changes nothing about that.
#[rstest::rstest]
#[case::no_failed_update(false)]
#[case::rejected_update(true)]
#[tokio::test]
async fn test_split_export_reads_newer_manifest(#[case] rejected_update: bool) {
    let faults = DeltaFaults::default();
    let mut env = TestEnv::new().await.with_mock_layer(faults.layer());
    let engine = env.create_engine(MitoConfig::default()).await;
    let create = RegionRequest::Create(CreateRequestBuilder::new().build());
    engine.handle_request(SPLIT_SOURCE, create).await.unwrap();
    let region = engine.get_region(SPLIT_SOURCE).unwrap();
    let store = env.get_object_store().unwrap();
    let dir = region.access_layer().build_region_dir(SPLIT_SOURCE);
    let installed = region.region_ctx.manifest_version().await;
    if rejected_update {
        reject_update(&faults, &region).await;
    }
    let publish_file = async |version| {
        let file_id = FileId::random();
        let delta = encode_delta(add_file(SPLIT_SOURCE, file_id)).await;
        publish_delta(&store, &dir, version, delta).await;
        file_id
    };

    let file_id = publish_file(installed + 1).await;
    let base = export_split(&engine, SplitPhase::Base).await;
    for manifest in staged_split_manifests(&region, &base, "split-base-").await {
        assert_eq!(manifest.files.keys().collect::<Vec<_>>(), [&file_id]);
    }
    reject_writes_in_staging(&engine).await;
    let file_id = publish_file(installed + 2).await;
    let delta = export_split(&engine, SplitPhase::Delta).await;
    for manifest in staged_split_manifests(&region, &delta, "split-delta-").await {
        assert_eq!(manifest.files.keys().collect::<Vec<_>>(), [&file_id]);
    }
}

/// What precedes the next base in [test_split_base_retries_after_failure].
#[derive(Clone, Copy, PartialEq)]
enum FirstBase {
    Failed,
    EndedInFlight,
    ReplacedInFlight,
    ReopenedInFlight,
}

/// A failed base removes its own manifests only. The next one can stage manifests for the same
/// targets while an upload of the first is still in flight, if a Leader lease ended the first
/// split, the next one has other targets or the region was reopened. Then the first fails even if
/// its upload succeeds.
#[rstest::rstest]
#[case::after_failure(FirstBase::Failed)]
#[case::ended_in_flight(FirstBase::EndedInFlight)]
#[case::replaced_in_flight(FirstBase::ReplacedInFlight)]
#[case::reopened_in_flight(FirstBase::ReopenedInFlight)]
#[tokio::test]
async fn test_split_base_retries_after_failure(#[case] first_base: FirstBase) {
    let in_flight = first_base != FirstBase::Failed;
    let replaced = first_base == FirstBase::ReplacedInFlight;
    let upload_fails = matches!(first_base, FirstBase::Failed | FirstBase::EndedInFlight);
    let gate = Arc::new(Gate::default());
    if in_flight {
        gate.arm();
    }
    let layer = hold_first_staging_close(gate.clone(), upload_fails, Default::default());
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env
        .create_engine(MitoConfig {
            manifest_checkpoint_distance: 1,
            ..Default::default()
        })
        .await;
    let create = CreateRequestBuilder::new().build();
    let rows = Rows {
        schema: rows_schema(&create),
        rows: build_rows(0, 3),
    };
    let table_dir = create.table_dir.clone();
    let create = RegionRequest::Create(create);
    engine.handle_request(SPLIT_SOURCE, create).await.unwrap();

    let first = if replaced {
        split_in_two_request
    } else {
        split_request
    };
    let failed = engine.remap_manifests(first(SplitPhase::Base));
    let base = if in_flight {
        let (failed, base) = tokio::join!(failed, async {
            gate.wait_entered().await;
            // A retry does not start a second upload while the first may still finish.
            assert_split_rejected(&engine, first(SplitPhase::Base), "is busy").await;
            match first_base {
                FirstBase::EndedInFlight => end_split_with_lease(&engine),
                FirstBase::ReopenedInFlight => {
                    let (dir, options) = (table_dir.clone(), Default::default());
                    reopen_region(&engine, SPLIT_SOURCE, dir, true, options).await;
                }
                FirstBase::Failed | FirstBase::ReplacedInFlight => {}
            }
            let base = export_split(&engine, SplitPhase::Base);
            let base = tokio::time::timeout(Duration::from_secs(5), base)
                .await
                .expect("the next base waited for the upload of the first");
            gate.release();
            base
        });
        let busy = failed.unwrap_err().status_code() == StatusCode::RegionBusy;
        assert_eq!(busy, !upload_fails);
        base
    } else {
        failed.await.unwrap_err();
        // The failure alone lets checkpoints and compaction run again.
        put_rows(&engine, SPLIT_SOURCE, rows).await;
        flush_region(&engine, SPLIT_SOURCE, None).await;
        let region = engine.get_region(SPLIT_SOURCE).unwrap();
        let mut manager = region.region_ctx.manifest_lock_for_test().write().await;
        manager.wait_for_pending_checkpoint().await;
        let version = manager.manifest().manifest_version;
        assert_eq!(manager.checkpointer().last_checkpoint_version(), version);
        drop(manager);
        let compact = RegionRequest::Compact(Default::default());
        engine.handle_request(SPLIT_SOURCE, compact).await.unwrap();
        export_split(&engine, SplitPhase::Base).await
    };
    let region = engine.get_region(SPLIT_SOURCE).unwrap();
    staged_split_manifests(&region, &base, "split-base-").await;
    assert_one_staged_file_per_target(&region).await;
    // The failed attempt must not end the export that replaced it.
    reject_writes_in_staging(&engine).await;
    if replaced {
        let delta = first(SplitPhase::Delta);
        assert_split_rejected(&engine, delta, "No split base was exported").await;
    }
    export_split(&engine, SplitPhase::Delta).await;
}

#[tokio::test]
async fn test_remap_manifests_retry_after_failed_upload() {
    let gate = Arc::new(Gate::default());
    gate.arm();
    let aborted = Arc::new(AtomicBool::new(false));
    let layer = hold_first_staging_close(gate.clone(), true, aborted.clone());
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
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
            rows: build_rows(0, 10),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::StagingLeader)
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    let source = region.region_ctx.manifest().await;
    let targets = (1..=6).map(|n| RegionId::new(1, n)).collect::<Vec<_>>();
    let exprs = targets
        .iter()
        .enumerate()
        .map(|(i, &id)| (id, range_expr("tag_0", i as i64, i as i64 + 1)))
        .collect::<HashMap<_, _>>();
    let mapping = HashMap::from([(region_id, targets)]);
    let request = || RemapManifestsRequest {
        validate_only: false,
        use_remap_staging_blob: false,
        split_phase: None,
        region_id,
        input_regions: vec![region_id],
        region_mapping: mapping.clone(),
        new_partition_exprs: exprs
            .iter()
            .map(|(&id, expr)| (id, expr.as_json_str().unwrap()))
            .collect(),
    };

    let (failed, ()) = tokio::join!(engine.remap_manifests(request()), async {
        gate.wait_entered().await;
        // Staging cleanup cannot run while an upload is still outstanding.
        assert!(
            region
                .region_ctx
                .manifest_lock_for_test()
                .try_write()
                .is_err()
        );
        gate.release();
    });
    assert_matches!(
        failed
            .unwrap_err()
            .into_inner()
            .as_any()
            .downcast_ref::<Error>(),
        Some(Error::OpenDal { .. })
    );
    assert!(aborted.load(Ordering::Relaxed));

    let paths = engine
        .remap_manifests(request())
        .await
        .unwrap()
        .manifest_paths;
    let expected = RemapManifest::new(HashMap::from([(region_id, source)]), exprs, mapping)
        .remap_manifests()
        .unwrap();
    let manager = region.region_ctx.manifest_lock_for_test().read().await;
    let storage = manager.store();
    let blobs = storage.staging_storage().blob_storage();
    assert_eq!(paths.len(), expected.new_manifests.len());
    for (id, manifest) in expected.new_manifests {
        let bytes = blobs.get(&paths[&id]).await.unwrap();
        assert_eq!(RegionManifest::decode(&bytes).unwrap(), manifest);
    }
}

#[rstest::rstest]
#[case::idle(false)]
#[case::staged_edit(true)]
#[tokio::test]
async fn test_remap_reads_committed_manifest_during_staged_edit(#[case] editing: bool) {
    let mut env = TestEnv::new().await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let source = RegionId::new(1, 1);
    let target = RegionId::new(1, 2);
    let create = CreateRequestBuilder::new()
        .partition_expr_json(Some(range_expr("tag_0", 0, 100).as_json_str().unwrap()))
        .build();
    let schema = rows_schema(&create);
    engine
        .handle_request(source, RegionRequest::Create(create))
        .await
        .unwrap();
    super::compaction_test::put_and_flush(&engine, source, &schema, 0..3).await;
    let region = engine.get_region(source).unwrap();
    let left = range_expr("tag_0", 0, 50).as_json_str().unwrap();
    let right = range_expr("tag_0", 50, 100).as_json_str().unwrap();
    let request = RemapManifestsRequest {
        validate_only: false,
        use_remap_staging_blob: false,
        split_phase: None,
        region_id: source,
        input_regions: vec![source],
        region_mapping: [(source, vec![source, target])].into(),
        new_partition_exprs: [(source, left.clone()), (target, right)].into(),
    };
    engine
        .handle_request(
            source,
            RegionRequest::EnterStaging(EnterStagingRequest {
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(left),
                requirements: RegionRequirements::empty(),
            }),
        )
        .await
        .unwrap();
    let state = editing.then(|| region.state_control().begin_edit(true).unwrap());
    let result = engine.remap_manifests(request).await.unwrap();
    assert_eq!(result.manifest_paths.len(), 2);
    if let Some(state) = state {
        region.state_control().finish_operation(state);
    }
}
