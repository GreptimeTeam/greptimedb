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

use std::collections::HashMap;

use api::v1::region::StrictWindow;
use api::v1::region::compact_request::Options;
use api::v1::{Rows, SemanticType};
use common_error::ext::{BoxedError, ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use common_time::Timestamp;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnDefaultConstraint, ColumnSchema};
use rstest::rstest;
use store_api::logstore::provider::RaftEngineProvider;
use store_api::metadata::ColumnMetadata;
use store_api::metric_engine_consts::METRIC_ENGINE_NAME;
use store_api::region_engine::{
    RegionEngine, RegionRole, SetRegionRoleStateResponse, SettableRegionRoleState,
};
use store_api::region_request::{
    AddColumn, AlterKind, EnterStagingRequest, PathType, RegionAlterRequest, RegionCloseRequest,
    RegionCompactRequest, RegionCreateRequest, RegionDropRequest, RegionFlushReason,
    RegionFlushRequest, RegionOpenRequest, RegionRequest, RegionTruncateRequest, SetRegionOption,
    StagingPartitionDirective,
};
use store_api::storage::{RegionId, ScanRequest};

use crate::config::MitoConfig;
use crate::engine::object_store_wal_test::{
    create_leased_region_on, create_region, new_engine, next_manifest_version, open_request,
    wal_config, wal_options,
};
use crate::engine::{MITO_ENGINE_NAME, MitoEngine};
use crate::error::Error;
use crate::manifest::action::{
    HandoffFloor, PendingTail, RegionEdit, RegionMetaAction, RegionMetaActionList, UptoKind,
};
use crate::manifest::storage::{LAST_CHECKPOINT_FILE, delta_file, manifest_dir};
use crate::region::LeaderState;
use crate::sst::location::region_dir_from_table_dir;
use crate::test_util::{
    CreateRequestBuilder, LogStoreImpl, TestEnv, build_rows, encode_delta, flush_region,
    pending_tails_edit, publish_delta, put_rows, reopen_region, rows_schema, tail,
};
use crate::wal::EntryId;

const NODE_ID: u64 = 1;

/// Creates a region and writes one row in each of WAL entries `1..=num_entries`.
async fn create_region_with_entries(
    engine: &MitoEngine,
    region_id: RegionId,
    num_entries: usize,
) -> RegionCreateRequest {
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request.clone()))
        .await
        .unwrap();
    for i in 0..num_entries {
        let rows = Rows {
            schema: schema.clone(),
            rows: build_rows(i, i + 1),
        };
        put_rows(engine, region_id, rows).await;
    }
    request
}

pub(crate) async fn commit_edit(engine: &MitoEngine, region_id: RegionId, edit: RegionEdit) {
    let region = engine.get_region(region_id).unwrap();
    region
        .region_ctx
        .update_committed(
            LeaderState::NORMAL,
            RegionMetaActionList::with_action(RegionMetaAction::Edit(edit.clone())),
        )
        .await
        .unwrap();
    region
        .version_control
        .apply_edit(Some(edit), &[], region.file_purger.clone());
}

pub(crate) async fn set_pending_tails(
    engine: &MitoEngine,
    region_id: RegionId,
    pending_tails: Vec<PendingTail>,
) {
    commit_edit(engine, region_id, pending_tails_edit(pending_tails)).await;
}

async fn reopen(engine: &MitoEngine, region_id: RegionId, request: RegionCreateRequest) {
    reopen_region(engine, region_id, request.table_dir, false, request.options).await;
}

fn wal_span(env: &TestEnv, region_id: RegionId) -> (Option<EntryId>, Option<EntryId>) {
    let Some(LogStoreImpl::RaftEngine(log_store)) = env.get_log_store() else {
        unreachable!()
    };
    log_store.span(&RaftEngineProvider::new(region_id.into()))
}

#[rstest]
#[case::own_tail(vec![tail(NODE_ID, 0, 2)], None, 1)]
#[case::other_node_tail(vec![tail(NODE_ID + 1, 0, 2)], None, 3)]
#[case::own_floor(vec![], Some(NODE_ID), 1)]
#[case::other_node_floor(vec![], Some(NODE_ID + 1), 3)]
#[tokio::test]
async fn test_open_replays_wal_after_own_tails_and_floor(
    #[case] pending_tails: Vec<PendingTail>,
    #[case] floor_node_id: Option<u64>,
    #[case] replayed_rows: u64,
) {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = create_region_with_entries(&engine, region_id, 3).await;
    let has_pending_tails = !pending_tails.is_empty();
    let mut edit = pending_tails_edit(pending_tails);
    edit.wal_recovery.handoff_floor = floor_node_id.map(|node_id| HandoffFloor {
        node_id,
        entry_id: 2,
    });
    commit_edit(&engine, region_id, edit).await;

    reopen(&engine, region_id, request).await;

    let region = engine.get_region(region_id).unwrap();
    assert_eq!(replayed_rows, region.version().memtables.num_rows());
    let scan = engine.scanner(region_id, ScanRequest::default()).await;
    assert_eq!(
        has_pending_tails,
        matches!(scan, Err(Error::RegionPendingTails { .. }))
    );
}

#[tokio::test]
async fn test_open_keeps_last_entry_id_at_flushed_entry_id() {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = create_region_with_entries(&engine, region_id, 3).await;
    flush_region(&engine, region_id, None).await;
    let listed = PendingTail {
        node_id: NODE_ID,
        after: 3,
        upto: 100,
        upto_kind: UptoKind::Listed,
    };
    set_pending_tails(&engine, region_id, vec![listed]).await;

    reopen(&engine, region_id, request).await;

    let region = engine.get_region(region_id).unwrap();
    assert_eq!(3, region.version_control.current().last_entry_id);
}

#[tokio::test]
async fn test_flush_keeps_wal_after_own_tails() {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    create_region_with_entries(&engine, region_id, 3).await;
    set_pending_tails(&engine, region_id, vec![tail(NODE_ID, 1, 2)]).await;

    flush_region(&engine, region_id, None).await;

    assert_eq!((Some(2), Some(3)), wal_span(&env, region_id));
}

#[tokio::test]
async fn test_open_keeps_wal_after_own_tails() {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let request = create_region_with_entries(&engine, region_id, 3).await;
    set_pending_tails(&engine, region_id, vec![tail(NODE_ID, 1, 3)]).await;

    reopen(&engine, region_id, request).await;

    assert_eq!((Some(2), Some(3)), wal_span(&env, region_id));
}

#[tokio::test]
async fn test_drop_releases_wal_with_pending_tails() {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    create_region_with_entries(&engine, region_id, 3).await;
    set_pending_tails(&engine, region_id, vec![tail(NODE_ID, 0, 3)]).await;

    engine
        .handle_request(
            region_id,
            RegionRequest::Drop(RegionDropRequest {
                fast_path: false,
                force: false,
                partial_drop: false,
            }),
        )
        .await
        .unwrap();

    assert_eq!((None, None), wal_span(&env, region_id));
}

/// Creates a region with rows in WAL entries `1..=num_entries` and one pending tail.
async fn region_with_pending_tails(num_entries: usize) -> (TestEnv, MitoEngine, RegionId) {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let engine = env.create_engine(MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    create_region_with_entries(&engine, region_id, num_entries).await;
    set_pending_tails(&engine, region_id, vec![tail(NODE_ID, 0, 1)]).await;
    (env, engine, region_id)
}

fn assert_pending_tails_error(err: &BoxedError) {
    let err = err.as_any().downcast_ref::<Error>();
    assert!(
        matches!(err, Some(Error::RegionPendingTails { .. })),
        "{err:?}"
    );
}

pub(crate) fn add_field(default_constraint: Option<ColumnDefaultConstraint>) -> AlterKind {
    let column_schema = ColumnSchema::new("field_1", ConcreteDataType::float64_datatype(), true)
        .with_default_constraint(default_constraint)
        .unwrap();
    AlterKind::AddColumns {
        columns: vec![AddColumn {
            column_metadata: ColumnMetadata {
                column_schema,
                semantic_type: SemanticType::Field,
                column_id: 10,
            },
            location: None,
        }],
    }
}

#[tokio::test]
async fn test_scan_rejects_region_with_pending_tails() {
    let (_env, engine, region_id) = region_with_pending_tails(1).await;

    let Err(err) = engine.scanner(region_id, ScanRequest::default()).await else {
        panic!("scan succeeded with pending tails");
    };

    assert!(matches!(err, Error::RegionPendingTails { .. }), "{err:?}");
    assert_eq!(StatusCode::RegionNotReady, err.status_code());
    assert_eq!(RetryHint::Retryable, err.retry_hint());
}

#[tokio::test]
async fn test_memtable_and_sst_stats_reject_region_with_pending_tails() {
    let (_env, engine, region_id) = region_with_pending_tails(1).await;

    let result = engine.find_memtable_and_sst_stats(region_id);

    assert!(matches!(result, Err(Error::RegionPendingTails { .. })));
}

#[tokio::test]
async fn test_manual_compaction_skips_region_with_pending_tails() {
    let (_env, engine, region_id) = region_with_pending_tails(1).await;
    flush_region(&engine, region_id, None).await;
    let rows = Rows {
        schema: rows_schema(&CreateRequestBuilder::new().build()),
        rows: build_rows(1, 2),
    };
    put_rows(&engine, region_id, rows).await;
    flush_region(&engine, region_id, None).await;

    let request = RegionCompactRequest {
        options: Options::StrictWindow(StrictWindow {
            window_seconds: 3600,
        }),
        ..Default::default()
    };
    engine
        .handle_request(region_id, RegionRequest::Compact(request))
        .await
        .unwrap();

    let region = engine.get_region(region_id).unwrap();
    assert_eq!(2, region.version().ssts.statistics(region_id).num_files);
}

#[rstest]
#[case::all(RegionTruncateRequest::All)]
#[case::unflushed(RegionTruncateRequest::Unflushed)]
#[case::by_time_ranges(RegionTruncateRequest::ByTimeRanges {
    time_ranges: vec![(Timestamp::new_millisecond(0), Timestamp::new_millisecond(1000))],
})]
#[tokio::test]
async fn test_truncate_rejects_region_with_pending_tails(#[case] request: RegionTruncateRequest) {
    let (_env, engine, region_id) = region_with_pending_tails(1).await;

    let err = engine
        .handle_request(region_id, RegionRequest::Truncate(request))
        .await
        .unwrap_err();

    assert_pending_tails_error(&err);
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(1, region.version().memtables.num_rows());
}

#[rstest]
#[case::nullable_column(add_field(None), true)]
#[case::region_options(AlterKind::SetRegionOptions {
    options: vec![SetRegionOption::AppendMode(true)],
}, true)]
#[case::default_null_column(add_field(Some(ColumnDefaultConstraint::null_value())), false)]
#[case::drop_column(AlterKind::DropColumns {
    names: vec!["field_0".to_string()],
}, false)]
#[tokio::test]
async fn test_alter_with_pending_tails(#[case] kind: AlterKind, #[case] allowed: bool) {
    let (_env, engine, region_id) = region_with_pending_tails(1).await;
    let metadata = engine.get_region(region_id).unwrap().metadata();

    let result = engine
        .handle_request(region_id, RegionRequest::Alter(RegionAlterRequest { kind }))
        .await;

    if allowed {
        result.unwrap();
    } else {
        assert_pending_tails_error(&result.unwrap_err());
        let region = engine.get_region(region_id).unwrap();
        assert_eq!(metadata, region.metadata());
        assert_eq!(1, region.version().memtables.num_rows());
    }
}

#[tokio::test]
async fn test_alter_rejects_no_op_with_pending_tails() {
    let (_env, engine, region_id) = region_with_pending_tails(1).await;
    let column_metadatas = engine
        .get_region(region_id)
        .unwrap()
        .metadata()
        .column_metadatas
        .clone();

    let kind = AlterKind::SyncColumns {
        primary_key: vec![],
        column_metadatas,
    };
    let err = engine
        .handle_request(region_id, RegionRequest::Alter(RegionAlterRequest { kind }))
        .await
        .unwrap_err();

    assert_pending_tails_error(&err);
}

#[tokio::test]
async fn test_enter_staging_rejects_region_with_pending_tails() {
    let (_env, engine, region_id) = region_with_pending_tails(1).await;

    let request = EnterStagingRequest {
        requirements: store_api::region_request::RegionRequirements::empty(),
        partition_directive: StagingPartitionDirective::RejectAllWrites,
    };
    let err = engine
        .handle_request(region_id, RegionRequest::EnterStaging(request))
        .await
        .unwrap_err();

    assert_pending_tails_error(&err);
    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::StagingLeader)
        .await
        .unwrap();
    let SetRegionRoleStateResponse::InvalidTransition(err) = response else {
        panic!("{response:?}");
    };
    assert_pending_tails_error(&err);
    let region = engine.get_region(region_id).unwrap();
    assert!(!region.is_staging());
    assert_eq!(1, region.version().memtables.num_rows());
}

#[tokio::test]
async fn test_repartition_flush_rejects_region_with_pending_tails() {
    let (_env, engine, region_id) = region_with_pending_tails(0).await;

    let request = RegionFlushRequest {
        reason: Some(RegionFlushReason::Repartition),
        ..Default::default()
    };
    let err = engine
        .handle_request(region_id, RegionRequest::Flush(request))
        .await
        .unwrap_err();

    assert_pending_tails_error(&err);
}

#[tokio::test]
async fn test_close_with_flush_rejects_region_with_pending_tails() {
    let (_env, engine, region_id) = region_with_pending_tails(1).await;

    let request = RegionCloseRequest {
        flush_on_close: true,
    };
    let err = engine
        .handle_request(region_id, RegionRequest::Close(request))
        .await
        .unwrap_err();

    assert_pending_tails_error(&err);
    assert!(engine.get_region(region_id).is_some());
}

/// Returns the request that opens the region [create_region] creates in `table_dir`.
fn mito_open_request(table_dir: String) -> RegionOpenRequest {
    RegionOpenRequest {
        engine: MITO_ENGINE_NAME.to_string(),
        ..open_request(table_dir)
    }
}

/// Creates a region on the object store WAL with `pending_tails` and demotes it, so this node no
/// longer writes its WAL. Returns the engine, the region and its table dir.
async fn create_follower_region(
    env: &mut TestEnv,
    pending_tails: Vec<PendingTail>,
) -> (MitoEngine, RegionId, String) {
    let (engine, _) = new_engine(env).await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, _) = create_region(&engine, region_id).await;
    set_pending_tails(&engine, region_id, pending_tails).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    (engine, region_id, table_dir)
}

#[tokio::test]
async fn test_wal_release_bound_caps_at_own_tails() {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let tails = vec![
        tail(NODE_ID, 5, 6),
        tail(NODE_ID, 9, 10),
        tail(NODE_ID + 1, 2, 3),
    ];
    let (engine, region_id, table_dir) = create_follower_region(&mut env, tails).await;

    let bound = engine
        .wal_release_bound(region_id, mito_open_request(table_dir), 20)
        .await
        .unwrap();

    assert_eq!(Some(5), bound);
}

#[tokio::test]
async fn test_wal_release_bound_reads_legacy_history_with_a_gap() {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let (engine, region_id, table_dir) = create_follower_region(&mut env, vec![]).await;
    // Without a lease the region publishes in legacy mode, whose history can skip a version.
    let skipped = next_manifest_version(&engine.get_region(region_id).unwrap()).await;
    let edit = RegionMetaAction::Edit(pending_tails_edit(vec![tail(NODE_ID, 4, 5)]));
    let delta = encode_delta(RegionMetaActionList::with_action(edit)).await;
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    publish_delta(
        &env.get_object_store().unwrap(),
        &region_dir,
        skipped + 1,
        delta,
    )
    .await;

    let bound = engine
        .wal_release_bound(region_id, mito_open_request(table_dir), 20)
        .await
        .unwrap();

    assert_eq!(Some(4), bound);
}

#[tokio::test]
async fn test_wal_release_bound_without_manifest_is_none() {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let (engine, _) = new_engine(&mut env).await;

    let bound = engine
        .wal_release_bound(
            RegionId::new(1, 1),
            mito_open_request("absent/".to_string()),
            20,
        )
        .await
        .unwrap();

    assert_eq!(None, bound);
}

#[tokio::test]
async fn test_wal_release_bound_of_unreadable_manifest_fails() {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let (engine, _) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    let region_dir = region_dir_from_table_dir("unreadable/", region_id, PathType::Bare);
    publish_delta(
        &env.get_object_store().unwrap(),
        &region_dir,
        0,
        b"not gzip".to_vec(),
    )
    .await;

    let result = engine
        .wal_release_bound(region_id, mito_open_request("unreadable/".to_string()), 20)
        .await;

    assert!(
        matches!(result, Err(Error::DecompressObject { .. })),
        "{result:?}"
    );
}

#[tokio::test]
async fn test_wal_release_bound_sanitizes_options_as_open() {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let (engine, region_id, table_dir) = create_follower_region(&mut env, vec![]).await;
    let mut request = mito_open_request(table_dir);
    request.options.extend(
        [("append_mode", "true"), ("merge_mode", "last_non_null")]
            .map(|(key, value)| (key.to_string(), value.to_string())),
    );

    let bound = engine
        .wal_release_bound(region_id, request, 20)
        .await
        .unwrap();

    assert_eq!(Some(20), bound);
}

#[rstest]
#[case::other_engine(METRIC_ENGINE_NAME, wal_options())]
#[case::other_wal(MITO_ENGINE_NAME, HashMap::new())]
#[tokio::test]
async fn test_wal_release_bound_rejects_request(
    #[case] engine_name: &str,
    #[case] options: HashMap<String, String>,
) {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let (engine, region_id, table_dir) = create_follower_region(&mut env, vec![]).await;
    let request = RegionOpenRequest {
        engine: engine_name.to_string(),
        options,
        ..open_request(table_dir)
    };

    let err = engine
        .wal_release_bound(region_id, request, 20)
        .await
        .unwrap_err();

    assert!(matches!(err, Error::InvalidRequest { .. }), "{err:?}");
}

#[tokio::test]
async fn test_wal_release_bound_after_close() {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let (engine, region_id, table_dir) =
        create_follower_region(&mut env, vec![tail(NODE_ID, 5, 6)]).await;
    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();
    assert!(engine.get_region(region_id).is_none());

    let bound = engine
        .wal_release_bound(region_id, mito_open_request(table_dir), 20)
        .await
        .unwrap();
    assert_eq!(Some(5), bound);
}

#[tokio::test]
async fn test_wal_release_bound_requires_node_id() {
    let mut env = TestEnv::new().await;
    let (engine, _) = new_engine(&mut env).await;
    let err = engine
        .wal_release_bound(
            RegionId::new(1, 1),
            mito_open_request("absent/".to_string()),
            20,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Unexpected { .. }), "{err:?}");
}

#[tokio::test]
async fn test_wal_release_bound_reads_highest_checkpoint() {
    let mut env = TestEnv::new().await.with_node_id(NODE_ID);
    let config = MitoConfig {
        manifest_checkpoint_distance: 1,
        ..Default::default()
    };
    let (engine, _) = env
        .create_engine_with_object_store_wal(config, &wal_config())
        .await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, _, _) = create_leased_region_on(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let wait_for_checkpoint = || async {
        let mut manager = region.region_ctx.manifest_lock_for_test().write().await;
        manager.wait_for_pending_checkpoint().await;
    };
    let manifest_dir = manifest_dir(&region_dir_from_table_dir(
        &table_dir,
        region_id,
        PathType::Bare,
    ));
    let pointer = format!("{manifest_dir}{LAST_CHECKPOINT_FILE}");
    let store = env.get_object_store().unwrap();
    commit_edit(&engine, region_id, RegionEdit::default()).await;
    wait_for_checkpoint().await;
    let stale_pointer = store.read(&pointer).await.unwrap().to_vec();
    // Checkpoints cover the delta that added the tail and delete it.
    let tail_version = next_manifest_version(&region).await;
    set_pending_tails(&engine, region_id, vec![tail(NODE_ID, 7, 8)]).await;
    wait_for_checkpoint().await;
    commit_edit(&engine, region_id, RegionEdit::default()).await;
    wait_for_checkpoint().await;
    store.write(&pointer, stale_pointer).await.unwrap();
    let tail_delta = delta_file(tail_version);
    let deltas = store.list(&manifest_dir).await.unwrap();
    assert!(
        deltas
            .iter()
            .all(|entry| !entry.name().starts_with(&tail_delta))
    );
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();

    let bound = engine
        .wal_release_bound(region_id, mito_open_request(table_dir), 20)
        .await
        .unwrap();

    assert_eq!(Some(7), bound);
}
