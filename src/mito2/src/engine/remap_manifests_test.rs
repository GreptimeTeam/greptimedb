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
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use api::v1::Rows;
use datatypes::value::Value;
use object_store::layers::mock::{
    Buffer, Error as MockError, ErrorKind, Metadata, MockLayerBuilder, Result as MockResult, Write,
    Writer,
};
use partition::expr::{PartitionExpr, col};
use store_api::region_engine::{RegionEngine, RemapManifestsRequest, SettableRegionRoleState};
use store_api::region_request::{
    EnterStagingRequest, RegionFlushRequest, RegionRequest, StagingPartitionDirective,
};
use store_api::storage::{FileId, RegionId};

use crate::config::MitoConfig;
use crate::error::Error;
use crate::manifest::action::{RegionEdit, RegionManifest, RegionMetaAction, RegionMetaActionList};
use crate::remap_manifest::RemapManifest;
use crate::sst::file::FileMeta;
use crate::test_util::{
    CreateRequestBuilder, DeltaFaults, Gate, TestEnv, build_rows, encode_delta, flush_region,
    publish_delta, put_rows, rows_schema,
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
    let committed = region.manifest_ctx.manifest().await;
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
            }),
        )
        .await
        .unwrap();

    // A previous Apply can already have changed the staging view on a retry.
    let add_file = |file_id| {
        RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
            files_to_add: vec![
                FileMeta {
                    region_id: source,
                    file_id,
                    ..Default::default()
                }
                .into(),
            ],
            ..Default::default()
        }))
    };
    region
        .manifest_ctx
        .manifest_manager
        .write()
        .await
        .update(add_file(FileId::random()), true)
        .await
        .unwrap();

    reads.store(0, Ordering::Relaxed);
    let result = engine.remap_manifests(request.clone()).await.unwrap();
    assert_eq!(0, reads.load(Ordering::Relaxed));
    let store = region.manifest_ctx.manifest_manager.read().await.store();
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
        encode_delta(add_file(file_id)).await,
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
    let store = region.manifest_ctx.manifest_manager.read().await.store();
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
    let edit = RegionEdit {
        files_to_add: vec![
            FileMeta {
                region_id,
                file_id,
                ..Default::default()
            }
            .into(),
        ],
        ..Default::default()
    };
    let (version, store) = {
        let mut manager = region.manifest_ctx.manifest_manager.write().await;
        faults.lose_next_response();
        let action = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit));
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
}

struct FailStagingCloseWriter {
    inner: Writer,
    gate: Arc<Gate>,
    aborted: Arc<AtomicBool>,
}

impl Write for FailStagingCloseWriter {
    async fn write(&mut self, bytes: Buffer) -> MockResult<()> {
        self.inner.write(bytes).await
    }

    async fn close(&mut self) -> MockResult<Metadata> {
        self.gate.pass().await;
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

#[tokio::test]
async fn test_remap_manifests_retry_after_failed_upload() {
    let gate = Arc::new(Gate::default());
    gate.arm();
    let aborted = Arc::new(AtomicBool::new(false));
    let layer = MockLayerBuilder::default()
        .writer_factory(Arc::new({
            let gate = gate.clone();
            let aborted = aborted.clone();
            let fail = AtomicBool::new(true);
            move |path, _, inner| {
                if path.contains("/staging/blob/") && fail.swap(false, Ordering::Relaxed) {
                    Box::new(FailStagingCloseWriter {
                        inner,
                        gate: gate.clone(),
                        aborted: aborted.clone(),
                    })
                } else {
                    inner
                }
            }
        }))
        .build()
        .unwrap();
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
    let source = region.manifest_ctx.manifest().await;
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
        assert!(region.manifest_ctx.manifest_manager.try_write().is_err());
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
    let manager = region.manifest_ctx.manifest_manager.read().await;
    let storage = manager.store();
    let blobs = storage.staging_storage().blob_storage();
    assert_eq!(paths.len(), expected.new_manifests.len());
    for (id, manifest) in expected.new_manifests {
        let bytes = blobs.get(&paths[&id]).await.unwrap();
        assert_eq!(RegionManifest::decode(&bytes).unwrap(), manifest);
    }
}
