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

//! Guards a bound staging edit against committing into the normal manifest after a role cycle.

use std::time::Duration;

use datatypes::value::Value;
use partition::expr::{PartitionExpr, col};
use store_api::region_engine::{RegionEngine, RegionRole};
use store_api::region_request::{EnterStagingRequest, RegionRequest, StagingPartitionDirective};
use store_api::storage::{FileId, RegionId};
use tokio::sync::oneshot;

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::error::Error;
use crate::manifest::action::{RegionEdit, RegionMetaAction};
use crate::region::{MitoRegionRef, RegionLeaderState, RegionRoleState};
use crate::request::{RegionEditRequest, WorkerRequest};
use crate::sst::file::FileMeta;
use crate::test_util::{CreateRequestBuilder, TestEnv};
use crate::worker::staging_binding_pause::ArmedPause;

const WAIT: Duration = Duration::from_secs(10);

fn float_range_expr(col_name: &str, start: f64, end: f64) -> PartitionExpr {
    col(col_name)
        .gt_eq(Value::Float64(start.into()))
        .and(col(col_name).lt(Value::Float64(end.into())))
}

/// Creates a region and enters staging for `float_range_expr("field_0", 0., 100.)`.
async fn create_staging_region(engine: &MitoEngine, region_id: RegionId) -> String {
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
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
    partition_expr
}

fn import_file(region_id: RegionId) -> FileMeta {
    FileMeta {
        region_id,
        file_id: FileId::random(),
        level: 0,
        ..Default::default()
    }
}

fn edit_adding(file: FileMeta) -> RegionEdit {
    RegionEdit {
        files_to_add: vec![file],
        files_to_remove: vec![],
        timestamp_ms: None,
        compaction_time_window: None,
        flushed_entry_id: None,
        flushed_sequence: None,
        committed_sequence: None,
        ..Default::default()
    }
}

/// Submits a staged edit bound to `partition_expr`, as the staging manifest application does.
async fn submit_bound_edit(
    engine: &MitoEngine,
    region_id: RegionId,
    file: FileMeta,
    partition_expr: String,
) -> oneshot::Receiver<crate::error::Result<()>> {
    let (tx, rx) = oneshot::channel();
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
    rx
}

fn staging_expr(region: &MitoRegionRef) -> Option<String> {
    region
        .manifest_ctx
        .staging_partition_info()
        .and_then(|info| info.partition_expr().map(ToOwned::to_owned))
}

fn has_staged_edit(actions: &crate::manifest::action::RegionMetaActionList) -> bool {
    actions
        .actions
        .iter()
        .any(|action| matches!(action, RegionMetaAction::Edit(_)))
}

fn has_partition_expr_change(actions: &crate::manifest::action::RegionMetaActionList) -> bool {
    actions
        .actions
        .iter()
        .any(|action| matches!(action, RegionMetaAction::PartitionExprChange(_)))
}

#[tokio::test]
async fn test_bound_staging_edit_is_rejected_across_role_cycle() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            num_workers: 1,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(7301, 3);
    let partition_expr = create_staging_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    // The region is staging for the expression the edit below binds to.
    assert_eq!(
        RegionRoleState::Leader(RegionLeaderState::Staging),
        region.state()
    );
    assert_eq!(Some(partition_expr.clone()), staging_expr(&region));

    let file = import_file(region_id);
    let file_id = file.file_id;

    // Stops the worker after the binding check and before the writability check.
    let pause = ArmedPause::arm(region_id);
    let rx = submit_bound_edit(&engine, region_id, file, partition_expr.clone()).await;
    pause.wait_until_paused().await;

    // The bound edit passed the staging identity check while the region was still staging.
    assert_eq!(
        RegionRoleState::Leader(RegionLeaderState::Staging),
        region.state()
    );
    assert_eq!(Some(partition_expr.clone()), staging_expr(&region));

    // Another thread demotes the region and promotes it again while the worker is paused.
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    assert_eq!(RegionRoleState::Follower, region.state());
    assert_eq!(None, staging_expr(&region));
    assert!(!region.in_staging_session());

    engine
        .set_region_role(region_id, RegionRole::Leader)
        .unwrap();
    assert_eq!(
        RegionRoleState::Leader(RegionLeaderState::Writable),
        region.state()
    );
    assert!(region.is_writable());
    assert!(!region.is_staging());

    pause.release();

    let result = tokio::time::timeout(WAIT, rx)
        .await
        .expect("the bound edit did not complete")
        .unwrap();
    let (state, expect) = match result {
        Err(Error::EditRegion { source, .. }) => match source.as_ref() {
            Error::RegionState { state, expect, .. } => (*state, *expect),
            other => panic!("unexpected edit error: {other:?}"),
        },
        other => panic!("the bound edit was not rejected: {other:?}"),
    };
    assert_eq!(RegionRoleState::Leader(RegionLeaderState::Writable), state);
    assert_eq!(RegionRoleState::Leader(RegionLeaderState::Staging), expect);

    // The rejected edit entered neither manifest, and the partition expr change of its staging
    // session is still the only staged action.
    let manager = region.manifest_ctx.manifest_manager.read().await;
    assert!(
        !manager.manifest().files.contains_key(&file_id),
        "the rejected bound edit entered the normal manifest"
    );
    assert!(
        manager
            .staging_manifest()
            .is_none_or(|staging| !staging.files.contains_key(&file_id)),
        "the rejected bound edit entered the staging manifest"
    );
    let staged = manager
        .staged_actions()
        .expect("the staging session's partition expr change was dropped");
    assert!(has_partition_expr_change(staged));
    assert!(
        !has_staged_edit(staged),
        "a staged edit was recorded for the rejected bound edit"
    );
    drop(manager);

    assert!(
        !region.version().ssts.levels()[0]
            .files
            .contains_key(&file_id),
        "the rejected edit was applied to the region version"
    );
    assert_eq!(
        RegionRoleState::Leader(RegionLeaderState::Writable),
        region.state()
    );

    // A bound edit reaching the worker after the staging ended is rejected.
    let stale_file = import_file(region_id);
    let stale_file_id = stale_file.file_id;
    let rx = submit_bound_edit(&engine, region_id, stale_file, partition_expr).await;
    let stale = tokio::time::timeout(WAIT, rx)
        .await
        .expect("the stale bound edit did not complete")
        .unwrap();
    assert!(
        matches!(stale, Err(Error::RegionState { .. })),
        "stale bound edit was not rejected: {stale:?}"
    );
    let manager = region.manifest_ctx.manifest_manager.read().await;
    assert!(!manager.manifest().files.contains_key(&stale_file_id));
}

#[tokio::test]
async fn test_bound_staging_edit_without_role_cycle_stays_staged() {
    let mut env = TestEnv::new().await;
    let engine = env
        .create_engine(MitoConfig {
            num_workers: 1,
            schedule_compaction_after_edit: false,
            ..Default::default()
        })
        .await;
    let region_id = RegionId::new(7301, 4);
    let partition_expr = create_staging_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    let file = import_file(region_id);
    let file_id = file.file_id;

    // The same bound edit without a role cycle stays in the staging manifest.
    let rx = submit_bound_edit(&engine, region_id, file, partition_expr).await;
    let result = tokio::time::timeout(WAIT, rx)
        .await
        .expect("the bound edit did not complete")
        .unwrap();
    assert!(result.is_ok(), "bound edit failed: {:?}", result.err());

    assert_eq!(
        RegionRoleState::Leader(RegionLeaderState::Staging),
        region.state()
    );
    let manager = region.manifest_ctx.manifest_manager.read().await;
    assert!(!manager.manifest().files.contains_key(&file_id));
    assert!(
        manager
            .staging_manifest()
            .is_some_and(|staging| staging.files.contains_key(&file_id)),
        "the bound edit did not reach the staging manifest"
    );
    let staged = manager.staged_actions().unwrap();
    assert!(has_staged_edit(staged));
    assert!(has_partition_expr_change(staged));
}
