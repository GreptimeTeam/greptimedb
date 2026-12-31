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

//! Tests that a region acknowledges only writes whose WAL append completed within its leader
//! lease, that Leader grants for heartbeats sent before a downgrade do not make it writable
//! again, and what a region a catchup made writable may commit before a later lease confirms it.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use api::region::RegionResponse;
use api::v1::region::{StrictWindow, compact_request};
use api::v1::{ColumnSchema, Rows};
use common_base::readable_size::ReadableSize;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_recordbatch::RecordBatches;
use common_time::Timestamp;
use object_store::layers::mock::MockLayerBuilder;
use rstest::rstest;
use rstest_reuse::apply;
use store_api::region_engine::{
    RegionEngine, RegionRole, RemapManifestsRequest, SetRegionRoleStateResponse,
    SettableRegionRoleState, SplitPhase,
};
use store_api::region_request::{
    EnterStagingRequest, RegionAlterRequest, RegionBuildIndexRequest, RegionCatchupRequest,
    RegionCloseRequest, RegionCompactRequest, RegionDropRequest, RegionFlushRequest,
    RegionPutRequest, RegionRequest, RegionTruncateRequest, StagingPartitionDirective,
};
use store_api::storage::{FileId, RegionId, ScanRequest};
use tokio::task::JoinHandle;

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::basic_test::build_bulk_insert_request;
use crate::engine::index_build_test::async_build_mode_config;
use crate::engine::listener::{
    CompactionListener, CountingStallListener, EventListener, EventListenerRef,
    FlushCancellationListener, WriteWalListener,
};
use crate::engine::object_store_wal_test::{CANDIDATE_LEASE_ID, wait_until};
use crate::engine::open_test::open_region_with_backfilled_partition_expr;
use crate::engine::pending_tail_test::add_field;
use crate::engine::staging_test::{
    enter_staging, first_file, float_range_expr, split_export_request, submit_staging_edit,
};
use crate::error::Error;
use crate::flush::FlushReason;
use crate::lease::GrantedLease;
use crate::manifest::action::RegionEdit;
use crate::metrics::{FLUSH_FAILURE_TOTAL, FLUSH_REQUESTS_TOTAL};
use crate::region::{LeaderState, RegionState};
use crate::request::{
    BackgroundNotify, BuildIndexRequest, DdlRequest, OptionOutputTx, SenderDdlRequest,
    WorkerRequest,
};
use crate::sst::file::{FileMeta, IndexType};
use crate::sst::index::{IndexBuildOutcome, IndexBuildType, ResultMpscSender};
use crate::test_util::{
    CreateRequestBuilder, DeltaFaults, Gate, LogStoreFactory, TestEnv, build_rows, flush_region,
    kafka_log_store_factory, multiple_log_store_factories, prepare_test_for_kafka_log_store,
    put_rows, raft_engine_log_store_factory, reopen_region, rows_schema,
};

const LEASE: Duration = Duration::from_secs(10);
const REGION_ID: RegionId = RegionId::new(1, 1);

/// Creates [REGION_ID] on an engine whose writes need a lease. The node has no lease yet, and
/// the clock of the lease checks stands still until a test moves it.
async fn create_region(
    env: &mut TestEnv,
    topic: Option<String>,
) -> (Arc<WriteWalListener>, MitoEngine, Vec<ColumnSchema>) {
    let listener = Arc::new(WriteWalListener::default());
    let (engine, schema) =
        create_region_with_config(env, topic, MitoConfig::default(), listener.clone()).await;
    (listener, engine, schema)
}

/// As [create_region], on an engine of `config` with `listener`.
async fn create_region_with_config(
    env: &mut TestEnv,
    topic: Option<String>,
    config: MitoConfig,
    listener: EventListenerRef,
) -> (MitoEngine, Vec<ColumnSchema>) {
    let engine = env
        .create_engine_with(config, None, Some(listener), None)
        .await;
    engine.require_write_lease();
    engine.freeze_lease_clock(Instant::now());
    let request = CreateRequestBuilder::new().kafka_topic(topic).build();
    let schema = rows_schema(&request);
    engine
        .handle_request(REGION_ID, RegionRequest::Create(request))
        .await
        .unwrap();
    (engine, schema)
}

fn grant(engine: &MitoEngine, role: RegionRole, deadline: Instant) {
    engine
        .set_region_role_with_lease(REGION_ID, role, Instant::now(), deadline, None)
        .unwrap();
}

/// Grants `role` with `candidate_lease_id` for a heartbeat sent at `sent_at`, and returns whether
/// the region applied the role.
fn grant_at(
    engine: &MitoEngine,
    role: RegionRole,
    sent_at: Instant,
    candidate_lease_id: Option<u64>,
) -> bool {
    engine
        .set_region_role_with_lease(
            REGION_ID,
            role,
            sent_at,
            Instant::now() + LEASE,
            candidate_lease_id,
        )
        .unwrap()
}

/// Returns the latest lease the region recorded.
fn granted_lease(engine: &MitoEngine) -> Option<GrantedLease> {
    engine.inner.workers.granted_leases().get(REGION_ID)
}

/// Returns a request that writes rows `start..start + 3`.
fn put_request(schema: &[ColumnSchema], start: usize) -> RegionRequest {
    let rows = Rows {
        schema: schema.to_vec(),
        rows: build_rows(start, start + 3),
    };
    RegionRequest::Put(RegionPutRequest {
        rows,
        hint: None,
        partition_expr_version: None,
        skip_wal: false,
    })
}

fn put(
    engine: &MitoEngine,
    region_id: RegionId,
    schema: &[ColumnSchema],
    start: usize,
) -> JoinHandle<Result<RegionResponse, BoxedError>> {
    let engine = engine.clone();
    let request = put_request(schema, start);
    tokio::spawn(async move { engine.handle_request(region_id, request).await })
}

/// Sends `request` to [REGION_ID] and waits until it is held after its WAL append.
async fn hold(
    listener: &WriteWalListener,
    engine: &MitoEngine,
    request: RegionRequest,
) -> JoinHandle<Result<RegionResponse, BoxedError>> {
    listener.pause_next();
    let engine = engine.clone();
    let mut write = tokio::spawn(async move { engine.handle_request(REGION_ID, request).await });
    tokio::select! {
        () = listener.wait_appended() => {}
        result = &mut write => panic!("the write finished before its WAL append: {result:?}"),
    }
    write
}

async fn count_rows(engine: &MitoEngine) -> usize {
    let stream = engine
        .scan_to_stream(REGION_ID, ScanRequest::default())
        .await
        .unwrap();
    let batches = RecordBatches::try_collect(stream).await.unwrap();
    batches.iter().map(|batch| batch.num_rows()).sum()
}

fn assert_retryable(result: Result<RegionResponse, BoxedError>, expected: fn(&Error) -> bool) {
    let err = result.unwrap_err();
    assert!(err.retry_hint().is_retryable(), "{err:?}");
    let err = err.into_inner();
    let err = match err.as_any().downcast_ref::<Error>().unwrap() {
        Error::WriteGroup { source } => source.as_ref(),
        err => err,
    };
    assert!(expected(err), "{err:?}");
}

fn lease_expired(err: &Error) -> bool {
    matches!(err, Error::RegionLeaseExpired { .. })
}

fn unacknowledged(err: &Error) -> bool {
    matches!(err, Error::UnacknowledgedWrite { .. })
}

#[apply(multiple_log_store_factories)]
async fn test_lease_expires_while_writing_wal(factory: Option<LogStoreFactory>) {
    common_telemetry::init_default_ut_logging();
    let Some(factory) = factory else {
        return;
    };
    let mut env = TestEnv::with_prefix("lease-expires-while-writing-wal")
        .await
        .with_log_store_factory(factory.clone());
    let topic = prepare_test_for_kafka_log_store(&factory).await;
    let (listener, engine, schema) = create_region(&mut env, topic).await;
    let deadline = Instant::now() + LEASE;
    grant(&engine, RegionRole::Leader, deadline);

    let write = hold(&listener, &engine, put_request(&schema, 0)).await;
    engine.freeze_lease_clock(deadline);
    listener.resume();
    assert_retryable(write.await.unwrap(), unacknowledged);
    // The write is in the WAL, so it is applied rather than undone.
    assert_eq!(3, count_rows(&engine).await);

    // A new write fails before it reaches the WAL.
    assert_retryable(
        put(&engine, REGION_ID, &schema, 3).await.unwrap(),
        lease_expired,
    );
    assert_eq!(3, count_rows(&engine).await);

    // The same holds for a bulk insert.
    let deadline = deadline + LEASE;
    grant(&engine, RegionRole::Leader, deadline);
    let bulk_insert = RegionRequest::BulkInserts(build_bulk_insert_request(REGION_ID, 3));
    let write = hold(&listener, &engine, bulk_insert).await;
    let committed_sequence = || {
        let region = engine.get_region(REGION_ID).unwrap();
        region.version_control.current().committed_sequence
    };
    let sequence = committed_sequence();
    engine.freeze_lease_clock(deadline);
    listener.resume();
    assert_retryable(write.await.unwrap(), unacknowledged);
    assert_eq!(6, count_rows(&engine).await);
    assert!(committed_sequence() > sequence);
}

#[tokio::test]
async fn test_lease_renewed_while_writing_wal() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("lease-renewed-while-writing-wal").await;
    let (listener, engine, schema) = create_region(&mut env, None).await;
    let deadline = Instant::now() + LEASE;
    grant(&engine, RegionRole::Leader, deadline);

    let write = hold(&listener, &engine, put_request(&schema, 0)).await;
    // The grant keeps the region writable rather than staging, and still extends the deadline.
    grant(&engine, RegionRole::StagingLeader, deadline + LEASE);
    engine.freeze_lease_clock(deadline);
    listener.resume();
    assert_eq!(3, write.await.unwrap().unwrap().affected_rows);
}

#[rstest]
#[case::within_leader_lease(false)]
#[case::after_leader_lease(true)]
#[tokio::test]
async fn test_downgrade_while_writing_wal(#[case] lease_expires: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("downgrade-while-writing-wal").await;
    let (listener, engine, schema) = create_region(&mut env, None).await;
    let deadline = Instant::now() + LEASE;
    grant(&engine, RegionRole::Leader, deadline);

    let write = hold(&listener, &engine, put_request(&schema, 0)).await;
    // The metasrv renews the lease as DowngradingLeader once the route marks the region as
    // downgrading. A write already in the WAL is acknowledged, but only within the Leader
    // deadline, which such grants do not extend.
    grant(&engine, RegionRole::DowngradingLeader, deadline + LEASE);
    if lease_expires {
        engine.freeze_lease_clock(deadline);
    }
    listener.resume();
    let result = write.await.unwrap();
    if lease_expires {
        assert_retryable(result, unacknowledged);
    } else {
        assert_eq!(3, result.unwrap().affected_rows);
    }
}

#[tokio::test]
async fn test_created_region_writes_under_node_lease() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("created-region-node-lease").await;
    let (_listener, engine, schema) = create_region(&mut env, None).await;
    let bulk_insert = |region_id| {
        engine.handle_request(
            region_id,
            RegionRequest::BulkInserts(build_bulk_insert_request(region_id, 3)),
        )
    };
    // Created before the node has a lease, the region has no deadline.
    assert_retryable(
        put(&engine, REGION_ID, &schema, 0).await.unwrap(),
        lease_expired,
    );
    assert_retryable(bulk_insert(REGION_ID).await, lease_expired);

    // Renewing the node lease does not extend the deadline of a region created before.
    engine.renew_node_lease(Instant::now() + LEASE);
    assert!(put(&engine, REGION_ID, &schema, 0).await.unwrap().is_err());

    // A region created under the node lease takes writes before its first Leader grant.
    let region_id = RegionId::new(1, 2);
    engine
        .handle_request(
            region_id,
            RegionRequest::Create(CreateRequestBuilder::new().build()),
        )
        .await
        .unwrap();
    put(&engine, region_id, &schema, 0).await.unwrap().unwrap();
    bulk_insert(region_id).await.unwrap();
}

#[tokio::test]
async fn test_upgraded_region_writes_before_leader_grant() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("upgraded-region-node-lease").await;
    let (_listener, engine, schema) = create_region(&mut env, None).await;
    // A migration candidate is a follower until the upgrade.
    grant(&engine, RegionRole::Follower, Instant::now() + LEASE);
    engine.renew_node_lease(Instant::now() + LEASE);

    let request = RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        ..Default::default()
    };
    engine
        .handle_request(REGION_ID, RegionRequest::Catchup(request))
        .await
        .unwrap();
    put(&engine, REGION_ID, &schema, 0).await.unwrap().unwrap();
}

#[rstest]
#[case::downgrading(SettableRegionRoleState::DowngradingLeader)]
#[case::follower(SettableRegionRoleState::Follower)]
#[tokio::test]
async fn test_stale_leader_grant_after_downgrade(#[case] downgraded_to: SettableRegionRoleState) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("stale-leader-grant").await;
    let (_listener, engine, _schema) = create_region(&mut env, None).await;
    let sent_before = Instant::now() - Duration::from_millis(1);
    engine
        .set_region_role_state_gracefully(REGION_ID, downgraded_to)
        .await
        .unwrap();
    let downgraded = engine.get_region(REGION_ID).unwrap().state();
    // Another downgrade raises the gate again, though the role does not change.
    let sent_between = Instant::now();
    engine
        .set_region_role_state_gracefully(REGION_ID, downgraded_to)
        .await
        .unwrap();

    // Grants for heartbeats sent before either downgrade arrive late.
    assert!(!grant_at(&engine, RegionRole::Leader, sent_before, None));
    assert!(!grant_at(&engine, RegionRole::Leader, sent_between, None));
    assert_eq!(downgraded, engine.get_region(REGION_ID).unwrap().state());

    assert!(grant_at(&engine, RegionRole::Leader, Instant::now(), None));
    assert!(engine.get_region(REGION_ID).unwrap().is_writable());
}

#[rstest]
#[case::catchup(false)]
#[case::close_and_open(true)]
#[tokio::test]
async fn test_reopened_region_ignores_earlier_grants(#[case] close: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("reopened-region-grant").await;
    let (_listener, engine, schema) = create_region(&mut env, None).await;
    grant(&engine, RegionRole::Leader, Instant::now() + LEASE);
    // The memtable is not empty, so the catchup below reopens the region.
    put(&engine, REGION_ID, &schema, 0).await.unwrap().unwrap();
    let sent_before = Instant::now() - Duration::from_millis(1);
    let region = engine.get_region(REGION_ID).unwrap();
    if close {
        let table_dir = CreateRequestBuilder::new().build().table_dir;
        reopen_region(&engine, REGION_ID, table_dir, false, HashMap::new()).await;
    } else {
        engine
            .set_region_role_state_gracefully(REGION_ID, SettableRegionRoleState::Follower)
            .await
            .unwrap();
        let request = RegionRequest::Catchup(RegionCatchupRequest::default());
        engine.handle_request(REGION_ID, request).await.unwrap();
    }
    assert!(!Arc::ptr_eq(
        &region,
        &engine.get_region(REGION_ID).unwrap()
    ));

    assert!(!grant_at(&engine, RegionRole::Leader, sent_before, None));
    assert!(!engine.get_region(REGION_ID).unwrap().is_writable());

    grant(&engine, RegionRole::Leader, Instant::now() + LEASE);
    assert!(engine.get_region(REGION_ID).unwrap().is_writable());
}

#[rstest]
#[case::valid(false)]
#[case::expired(true)]
#[tokio::test]
async fn test_local_remap_rechecks_lease_before_upload(#[case] expire: bool) {
    let uploads = Arc::new(AtomicUsize::new(0));
    let observed = uploads.clone();
    let layer = MockLayerBuilder::default()
        .writer_factory(Arc::new(move |path, _, writer| {
            if path.contains("/staging/blob/") {
                observed.fetch_add(1, Ordering::Relaxed);
            }
            writer
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let (_, engine, _) = create_region(&mut env, None).await;
    let deadline = Instant::now() + LEASE;
    grant(&engine, RegionRole::Leader, deadline);
    enter_staging(&engine, REGION_ID).await;
    let region = engine.get_region(REGION_ID).unwrap();
    let session_id = region
        .state_control()
        .staging_session_id_for_remap()
        .unwrap();
    let expr = float_range_expr("field_0", 0., 100.).as_json_str().unwrap();
    let request = RemapManifestsRequest {
        validate_only: false,
        use_remap_staging_blob: false,
        split_phase: None,
        region_id: REGION_ID,
        input_regions: vec![REGION_ID],
        region_mapping: [(REGION_ID, vec![REGION_ID])].into(),
        new_partition_exprs: [(REGION_ID, expr)].into(),
    };

    // Allow the snapshot read. Tokio's write-preferring lock blocks new readers
    // once the remap queues for the write lock after the version lookup.
    let manager = region.region_ctx.manifest_lock_for_test();
    let guard = manager.read().await;
    let remap_engine = engine.clone();
    let remap = tokio::spawn(async move { remap_engine.remap_manifests(request).await });
    wait_until(|| manager.try_read().is_err()).await;
    assert!(region.state_control().has_valid_leader_lease());
    if expire {
        engine.freeze_lease_clock(deadline);
    }
    drop(guard);

    let result = remap.await.unwrap();
    assert_eq!(
        Some(session_id),
        region.state_control().staging_session_id_for_remap()
    );
    if expire {
        let err = result.unwrap_err();
        assert_eq!(StatusCode::RegionBusy, err.status_code(), "{err:?}");
        assert_eq!(0, uploads.load(Ordering::Relaxed));
    } else {
        result.unwrap();
        assert_eq!(1, uploads.load(Ordering::Relaxed));
    }
}

/// A source whose Leader lease expired refuses the base of a split and keeps its compaction and
/// checkpoints.
#[tokio::test]
async fn test_split_base_needs_leader_lease() {
    let mut env = TestEnv::new().await;
    let listener = Arc::new(CompactionListener::default());
    let (engine, schema) =
        create_region_with_config(&mut env, None, MitoConfig::default(), listener.clone()).await;
    let deadline = Instant::now() + LEASE;
    grant(&engine, RegionRole::Leader, deadline);
    for start in [0, 3] {
        put(&engine, REGION_ID, &schema, start)
            .await
            .unwrap()
            .unwrap();
        flush(&engine).await.unwrap();
    }
    let split = || engine.remap_manifests(split_export_request(REGION_ID, SplitPhase::Base));
    let request = RegionRequest::Compact(Default::default());
    let (compacted, ()) = tokio::join!(engine.handle_request(REGION_ID, request), async {
        tokio::time::timeout(Duration::from_secs(5), listener.wait_handle_finished())
            .await
            .expect("no compaction ran");
        engine.freeze_lease_clock(deadline);
        let err = tokio::time::timeout(Duration::from_secs(5), split())
            .await
            .expect("the base was not refused")
            .unwrap_err();
        assert_eq!(StatusCode::RegionBusy, err.status_code(), "{err:?}");
        let region = engine.get_region(REGION_ID).unwrap();
        let manager = region.region_ctx.manifest_lock_for_test().read().await;
        assert!(!manager.checkpointer().paused().load(Ordering::Relaxed));
        grant(&engine, RegionRole::Leader, deadline + LEASE);
        listener.wake();
    });
    compacted.unwrap();
    split().await.unwrap();
}

#[tokio::test]
async fn test_leader_grant_exits_staging() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("staging-leader-grant").await;
    let (_listener, engine, _schema) = create_region(&mut env, None).await;
    // Later than the region's creation, which ignores grants sent before it, and earlier than
    // the staging entry below.
    let sent_before = Instant::now();
    let request = EnterStagingRequest {
        requirements: store_api::region_request::RegionRequirements::empty(),
        partition_directive: StagingPartitionDirective::RejectAllWrites,
    };
    engine
        .handle_request(REGION_ID, RegionRequest::EnterStaging(request))
        .await
        .unwrap();
    let state = || engine.get_region(REGION_ID).unwrap().state();
    assert_eq!(RegionState::Leader(LeaderState::STAGING), state());

    // A grant for a heartbeat sent before staging began may predate the staging route.
    assert!(!grant_at(&engine, RegionRole::Leader, sent_before, None));
    assert_eq!(RegionState::Leader(LeaderState::STAGING), state());

    // A rolled back repartition leaves the region staging, and the next one repeats the entry.
    let sent_before_repeat = Instant::now();
    let request = EnterStagingRequest {
        requirements: store_api::region_request::RegionRequirements::empty(),
        partition_directive: StagingPartitionDirective::RejectAllWrites,
    };
    engine
        .handle_request(REGION_ID, RegionRequest::EnterStaging(request))
        .await
        .unwrap();
    assert!(!grant_at(
        &engine,
        RegionRole::Leader,
        sent_before_repeat,
        None
    ));
    assert_eq!(RegionState::Leader(LeaderState::STAGING), state());

    grant(&engine, RegionRole::Leader, Instant::now() + LEASE);
    assert_eq!(RegionState::Leader(LeaderState::NORMAL), state());
}

/// The datanode finalizes a promotion from a Leader lease after applying the lease. A staging
/// entry may finish in between; the finalization must not end it, and the worker defers the
/// save it could not do.
#[tokio::test]
async fn test_promotion_finalization_keeps_new_staging() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("promotion-finalization-staging").await;
    let listener = Arc::new(LeaseWaitEndedListener::default());
    let (engine, _schema) =
        create_region_with_config(&mut env, None, MitoConfig::default(), listener.clone()).await;
    engine
        .set_region_role_state_gracefully(REGION_ID, SettableRegionRoleState::Follower)
        .await
        .unwrap();
    assert!(grant_at(&engine, RegionRole::Leader, Instant::now(), None));
    let request = EnterStagingRequest {
        requirements: store_api::region_request::RegionRequirements::empty(),
        partition_directive: StagingPartitionDirective::RejectAllWrites,
    };
    engine
        .handle_request(REGION_ID, RegionRequest::EnterStaging(request))
        .await
        .unwrap();

    engine.persist_backfilled_metadata(REGION_ID).await.unwrap();
    assert_eq!(
        RegionState::Leader(LeaderState::STAGING),
        engine.get_region(REGION_ID).unwrap().state()
    );
    listener.wait_for_backfill_deferrals(1).await;
}

#[tokio::test]
async fn test_granted_lease_keeps_latest_heartbeat_across_catchup_reopen() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("granted-lease-reopen").await;
    let (_listener, engine, schema) = create_region(&mut env, None).await;
    grant(&engine, RegionRole::Leader, Instant::now() + LEASE);
    // The memtable is not empty, so the catchup below reopens the region.
    put(&engine, REGION_ID, &schema, 0).await.unwrap().unwrap();
    // After the first grant and before the downgrade.
    let sent_before = Instant::now();
    engine
        .set_region_role_state_gracefully(REGION_ID, SettableRegionRoleState::Follower)
        .await
        .unwrap();

    // A Leader lease the region ignores still counts as the latest one received.
    assert!(!grant_at(&engine, RegionRole::Leader, sent_before, Some(9)));
    let latest = GrantedLease {
        candidate_lease_id: Some(9),
        sent_at: sent_before,
    };
    assert_eq!(granted_lease(&engine), Some(latest));
    // A lease of an earlier or the same heartbeat that arrives late does not replace it.
    let earlier = sent_before - Duration::from_millis(1);
    grant_at(&engine, RegionRole::Follower, earlier, Some(1));
    assert_eq!(granted_lease(&engine), Some(latest));
    grant_at(&engine, RegionRole::Follower, sent_before, None);
    assert_eq!(granted_lease(&engine), Some(latest));

    let region = engine.get_region(REGION_ID).unwrap();
    let request = RegionRequest::Catchup(RegionCatchupRequest::default());
    engine.handle_request(REGION_ID, request).await.unwrap();
    assert!(!Arc::ptr_eq(
        &region,
        &engine.get_region(REGION_ID).unwrap()
    ));
    assert_eq!(granted_lease(&engine), Some(latest));

    let later = Instant::now();
    grant_at(&engine, RegionRole::Follower, later, None);
    assert_eq!(
        granted_lease(&engine),
        Some(GrantedLease {
            candidate_lease_id: None,
            sent_at: later,
        })
    );
}

#[rstest]
#[case::close(RegionRequest::Close(RegionCloseRequest::default()))]
#[case::close_after_flush(RegionRequest::Close(RegionCloseRequest { flush_on_close: true }))]
#[case::drop(RegionRequest::Drop(RegionDropRequest {
    fast_path: false,
    force: false,
    partial_drop: false,
}))]
#[tokio::test]
async fn test_granted_lease_removed_with_region(#[case] request: RegionRequest) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("granted-lease-removed").await;
    let (_listener, engine, schema) = create_region(&mut env, None).await;
    grant(&engine, RegionRole::Leader, Instant::now() + LEASE);
    // The memtable is not empty, so a close with `flush_on_close` closes after the flush.
    put(&engine, REGION_ID, &schema, 0).await.unwrap().unwrap();
    assert!(granted_lease(&engine).is_some());

    engine.handle_request(REGION_ID, request).await.unwrap();

    assert!(!engine.is_region_exists(REGION_ID));
    assert_eq!(granted_lease(&engine), None);
    // A lease that arrives after the removal is not recorded.
    let _ = engine.set_region_role_with_lease(
        REGION_ID,
        RegionRole::Follower,
        Instant::now(),
        Instant::now() + LEASE,
        Some(3),
    );
    assert_eq!(granted_lease(&engine), None);
}

#[tokio::test]
async fn test_granted_lease_removed_on_engine_stop() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("granted-lease-stop").await;
    let (_listener, engine, _schema) = create_region(&mut env, None).await;
    grant_at(&engine, RegionRole::Follower, Instant::now(), Some(7));
    assert!(granted_lease(&engine).is_some());

    engine.stop().await.unwrap();

    assert_eq!(granted_lease(&engine), None);
}

/// Demotes `region_id` on an engine whose writes need a lease and makes it writable again by a
/// catchup, after which it awaits its Leader lease.
pub(crate) async fn promote_to_await_leader_lease(engine: &MitoEngine, region_id: RegionId) {
    engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
        .await
        .unwrap();
    // The lease the catchup seeds never runs out.
    engine.freeze_lease_clock(Instant::now());
    engine.renew_node_lease(Instant::now() + LEASE);
    catchup_region(engine, region_id).await.unwrap();
    let region = engine.get_region(region_id).unwrap();
    assert!(region.is_writable());
    assert!(region.state_control().awaits_leader_lease());
}

async fn catchup(engine: &MitoEngine) -> Result<RegionResponse, BoxedError> {
    catchup_region(engine, REGION_ID).await
}

async fn catchup_region(
    engine: &MitoEngine,
    region_id: RegionId,
) -> Result<RegionResponse, BoxedError> {
    let request = RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        ..Default::default()
    };
    engine
        .handle_request(region_id, RegionRequest::Catchup(request))
        .await
}

fn add_field_request() -> RegionRequest {
    RegionRequest::Alter(RegionAlterRequest {
        kind: add_field(None),
    })
}

async fn flush(engine: &MitoEngine) -> Result<RegionResponse, BoxedError> {
    engine
        .handle_request(
            REGION_ID,
            RegionRequest::Flush(RegionFlushRequest::default()),
        )
        .await
}

async fn manifest_files(engine: &MitoEngine) -> Vec<u64> {
    let manifest = engine
        .get_region(REGION_ID)
        .unwrap()
        .region_ctx
        .manifest()
        .await;
    manifest.files.values().map(|file| file.num_rows).collect()
}

fn lease_not_received(err: &Error) -> bool {
    matches!(err, Error::RegionLeaseNotReceived { .. })
}

#[tokio::test]
async fn test_catchup_without_write_lease_does_not_await_leader_lease() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("catchup-without-write-lease").await;
    let engine = env.create_engine(MitoConfig::default()).await;
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    engine
        .handle_request(REGION_ID, RegionRequest::Create(request))
        .await
        .unwrap();
    engine
        .set_region_role_state_gracefully(REGION_ID, SettableRegionRoleState::Follower)
        .await
        .unwrap();
    catchup(&engine).await.unwrap();

    let region = engine.get_region(REGION_ID).unwrap();
    assert!(region.is_writable());
    assert!(!region.state_control().awaits_leader_lease());
    put(&engine, REGION_ID, &schema, 0).await.unwrap().unwrap();
    flush(&engine).await.unwrap();
    assert_eq!(manifest_files(&engine).await, vec![3]);
}

#[tokio::test]
async fn test_region_awaiting_leader_lease_flushes_after_it() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("catchup-flush-after-lease").await;
    let (_listener, engine, schema) = create_region(&mut env, None).await;
    let sent_before_catchup = Instant::now();
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    put(&engine, REGION_ID, &schema, 0).await.unwrap().unwrap();

    let err = flush(&engine).await.unwrap_err();
    assert_eq!(err.status_code(), StatusCode::RegionBusy, "{err:?}");
    assert!(manifest_files(&engine).await.is_empty());

    // A lease of a heartbeat sent before the catchup does not end the wait.
    grant_at(&engine, RegionRole::Leader, sent_before_catchup, None);
    assert!(flush(&engine).await.is_err());
    assert!(manifest_files(&engine).await.is_empty());

    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    flush(&engine).await.unwrap();
    assert_eq!(manifest_files(&engine).await, vec![3]);
}

/// A change the region commits through its manifest is refused while it awaits its Leader
/// lease, and the region stays writable.
#[rstest]
#[case::alter(true)]
#[case::truncate(false)]
#[tokio::test]
async fn test_region_awaiting_leader_lease_commits_no_change(#[case] alter: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("catchup-change-before-lease").await;
    let (_listener, engine, _schema) = create_region(&mut env, None).await;
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    let region = engine.get_region(REGION_ID).unwrap();
    let version = region.region_ctx.manifest_version().await;
    let change = || match alter {
        true => add_field_request(),
        false => RegionRequest::Truncate(RegionTruncateRequest::All),
    };

    assert_retryable(
        engine.handle_request(REGION_ID, change()).await,
        lease_not_received,
    );
    assert_eq!(region.region_ctx.manifest_version().await, version);
    assert_eq!(region.state(), RegionState::Leader(LeaderState::NORMAL));

    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    engine.handle_request(REGION_ID, change()).await.unwrap();
    assert_eq!(region.region_ctx.manifest_version().await, version + 1);
}

#[tokio::test]
async fn test_staging_leader_lease_ends_wait_for_leader_lease() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("staging-lease-ends-wait").await;
    let (_listener, engine, schema) = create_region(&mut env, None).await;
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    put(&engine, REGION_ID, &schema, 0).await.unwrap().unwrap();

    grant_at(&engine, RegionRole::StagingLeader, Instant::now(), None);

    let region = engine.get_region(REGION_ID).unwrap();
    assert!(!region.state_control().awaits_leader_lease());
    // The lease does not change the role of a writable leader.
    assert_eq!(region.state(), RegionState::Leader(LeaderState::NORMAL));
    flush(&engine).await.unwrap();
    assert_eq!(manifest_files(&engine).await, vec![3]);
}

/// ALTER and EnterStaging flush the rows first, which a region that awaits its Leader lease
/// cannot commit, so they start no flush.
#[rstest]
#[case::alter(FlushReason::Alter)]
#[case::enter_staging(FlushReason::EnterStaging)]
#[tokio::test]
async fn test_ddl_flush_refused_awaiting_leader_lease(#[case] reason: FlushReason) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("ddl-flush-awaiting-lease").await;
    let (_listener, engine, schema) = create_region(&mut env, None).await;
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    put(&engine, REGION_ID, &schema, 0).await.unwrap().unwrap();
    let request = || match reason {
        FlushReason::Alter => add_field_request(),
        _ => RegionRequest::EnterStaging(EnterStagingRequest {
            requirements: store_api::region_request::RegionRequirements::empty(),
            partition_directive: StagingPartitionDirective::RejectAllWrites,
        }),
    };
    let reason_label: &'static str = (&reason).into();
    let flushes = || {
        FLUSH_REQUESTS_TOTAL
            .with_label_values(&[reason_label])
            .get()
    };
    let before = flushes();

    assert_retryable(
        engine.handle_request(REGION_ID, request()).await,
        lease_not_received,
    );
    assert_eq!(flushes(), before);
    assert!(manifest_files(&engine).await.is_empty());

    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    engine.handle_request(REGION_ID, request()).await.unwrap();
    assert_eq!(flushes(), before + 1);
    assert_eq!(manifest_files(&engine).await, vec![3]);
}

/// A close of a region that awaits its Leader lease, such as the close of a shutdown, keeps rows
/// that are not in the WAL: it flushes them as a downgrade does. Rows in the WAL need no flush.
#[rstest]
#[case::wal_rows(false, false)]
#[case::flush_on_close(false, true)]
#[case::skip_wal_rows(true, false)]
#[tokio::test]
async fn test_close_of_region_awaiting_leader_lease_keeps_rows(
    #[case] skip_wal: bool,
    #[case] flush_on_close: bool,
) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("close-awaiting-lease").await;
    let (_listener, engine, schema) = create_region(&mut env, None).await;
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    let mut request = put_request(&schema, 0);
    if let RegionRequest::Put(put) = &mut request {
        put.skip_wal = skip_wal;
    }
    engine.handle_request(REGION_ID, request).await.unwrap();

    let close = RegionRequest::Close(RegionCloseRequest { flush_on_close });
    engine.handle_request(REGION_ID, close).await.unwrap();
    assert!(engine.get_region(REGION_ID).is_none());

    let engine = env.reopen_engine(engine, MitoConfig::default()).await;
    let table_dir = CreateRequestBuilder::new().build().table_dir;
    reopen_region(&engine, REGION_ID, table_dir, false, HashMap::new()).await;
    let flushed = skip_wal || flush_on_close;
    assert_eq!(manifest_files(&engine).await.len(), usize::from(flushed));
    assert_eq!(count_rows(&engine).await, 3);
}

#[tokio::test]
async fn test_staging_of_region_awaiting_leader_lease_ends_after_lease() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("end-staging-awaiting-lease").await;
    let (_listener, engine, schema) = create_region(&mut env, None).await;
    grant(&engine, RegionRole::Leader, Instant::now() + LEASE);
    put(&engine, REGION_ID, &schema, 0).await.unwrap().unwrap();
    flush(&engine).await.unwrap();
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    // Staged changes stay in memory, which a region that awaits its Leader lease may do.
    enter_staging(&engine, REGION_ID).await;
    let region = engine.get_region(REGION_ID).unwrap();
    submit_staging_edit(
        &engine,
        REGION_ID,
        first_file(&region).await,
        float_range_expr("field_0", 0., 100.).as_json_str().unwrap(),
    )
    .await
    .unwrap();
    let version = region.region_ctx.manifest_version().await;
    let end_staging =
        || engine.set_region_role_state_gracefully(REGION_ID, SettableRegionRoleState::Leader);

    let SetRegionRoleStateResponse::InvalidTransition(err) = end_staging().await.unwrap() else {
        panic!("the end of staging must fail before the Leader lease");
    };
    let err = err.into_inner();
    assert!(
        lease_not_received(err.as_any().downcast_ref::<Error>().unwrap()),
        "{err:?}"
    );
    assert!(region.is_staging());
    assert_eq!(region.region_ctx.manifest_version().await, version);

    grant_at(&engine, RegionRole::StagingLeader, Instant::now(), None);
    assert!(matches!(
        end_staging().await.unwrap(),
        SetRegionRoleStateResponse::Success(_)
    ));
    assert!(!region.is_staging());
    assert!(region.region_ctx.manifest_version().await > version);
}

#[tokio::test]
async fn test_downgrade_flushes_region_awaiting_leader_lease() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("downgrade-awaiting-lease").await;
    let (_listener, engine, schema) = create_region(&mut env, None).await;
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    // Rows that are not in the WAL survive the migration only through the downgrade's flush.
    let mut request = put_request(&schema, 0);
    if let RegionRequest::Put(put) = &mut request {
        put.skip_wal = true;
    }
    engine.handle_request(REGION_ID, request).await.unwrap();

    engine
        .set_region_role_state_gracefully(REGION_ID, SettableRegionRoleState::DowngradingLeader)
        .await
        .unwrap();
    assert!(
        engine
            .get_region(REGION_ID)
            .unwrap()
            .state_control()
            .awaits_leader_lease()
    );
    flush(&engine).await.unwrap();

    assert_eq!(manifest_files(&engine).await, vec![3]);
}

/// A catchup again keeps a region whose flush is in flight, as the flush of a downgrade of a
/// region that awaits its Leader lease can be, and answers busy.
#[tokio::test]
async fn test_catchup_again_keeps_region_with_flush_in_flight() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("catchup-again-flush-in-flight").await;
    let listener = Arc::new(FlushCancellationListener::default());
    let (engine, schema) =
        create_region_with_config(&mut env, None, MitoConfig::default(), listener.clone()).await;
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    engine
        .handle_request(REGION_ID, put_request(&schema, 0))
        .await
        .unwrap();
    engine
        .set_region_role_state_gracefully(REGION_ID, SettableRegionRoleState::DowngradingLeader)
        .await
        .unwrap();
    let region = engine.get_region(REGION_ID).unwrap();
    let flush = {
        let engine = engine.clone();
        tokio::spawn(async move { flush(&engine).await })
    };
    listener.wait_flush_started().await;

    let error = catchup(&engine).await.unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    assert!(Arc::ptr_eq(&region, &engine.get_region(REGION_ID).unwrap()));
    listener.resume_flush();
    flush.await.unwrap().unwrap();
    assert_eq!(count_rows(&engine).await, 3);
}

/// Under a local WAL, which replays nothing, a successful catchup again drops the region's
/// unflushed rows.
#[tokio::test]
async fn test_catchup_again_drops_unflushed_rows_under_local_wal() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("catchup-again-local-wal").await;
    let (_listener, engine, schema) = create_region(&mut env, None).await;
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    put(&engine, REGION_ID, &schema, 0).await.unwrap().unwrap();
    let region = engine.get_region(REGION_ID).unwrap();
    assert_eq!(count_rows(&engine).await, 3);

    catchup(&engine).await.unwrap();
    assert!(!Arc::ptr_eq(
        &region,
        &engine.get_region(REGION_ID).unwrap()
    ));
    assert_eq!(count_rows(&engine).await, 0);
}

/// A candidate lease leaves a region that awaits its Leader lease writable, also the replacement a
/// catchup again swapped in; other Follower leases, and candidate leases after the Leader lease,
/// demote it.
#[rstest]
#[case::awaiting_leader_lease(false, false)]
#[case::caught_up_again(false, true)]
#[case::leader_lease_received(true, false)]
#[tokio::test]
async fn test_candidate_lease_after_catchup(
    #[case] leader_lease_received: bool,
    #[case] catch_up_again: bool,
) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("candidate-lease-after-catchup").await;
    let (_listener, engine, _schema) = create_region(&mut env, None).await;
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    if catch_up_again {
        let region = engine.get_region(REGION_ID).unwrap();
        catchup(&engine).await.unwrap();
        assert!(!Arc::ptr_eq(
            &region,
            &engine.get_region(REGION_ID).unwrap()
        ));
    }
    if leader_lease_received {
        grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    }
    let region = engine.get_region(REGION_ID).unwrap();

    assert!(grant_at(
        &engine,
        RegionRole::Follower,
        Instant::now(),
        Some(7)
    ));
    assert_eq!(region.is_writable(), !leader_lease_received);
    assert_eq!(
        region.state_control().awaits_leader_lease(),
        !leader_lease_received
    );

    grant_at(&engine, RegionRole::Follower, Instant::now(), None);
    assert!(region.is_follower());
}

/// Opens a region whose opener filled in the partition expression its manifest lacks and makes
/// it writable by a catchup, after which it awaits its Leader lease. Returns the engine and the
/// expression.
async fn catchup_region_with_backfill(
    env: &mut TestEnv,
    listener: Option<EventListenerRef>,
) -> (MitoEngine, String) {
    let (engine, expr_json, _) =
        open_region_with_backfilled_partition_expr(env, REGION_ID, listener).await;
    engine.require_write_lease();
    engine.freeze_lease_clock(Instant::now());
    engine.renew_node_lease(Instant::now() + LEASE);
    catchup(&engine).await.unwrap();
    // The catchup cannot commit it before the Leader lease.
    assert_eq!(persisted_partition_expr(&engine).await, None);
    (engine, expr_json)
}

async fn persisted_partition_expr(engine: &MitoEngine) -> Option<String> {
    let region = engine.get_region(REGION_ID).unwrap();
    region
        .region_ctx
        .manifest()
        .await
        .metadata
        .partition_expr
        .clone()
}

async fn wait_persisted_partition_expr(engine: &MitoEngine) -> String {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(expr) = persisted_partition_expr(engine).await {
                return expr;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[rstest]
#[case::leader(RegionRole::Leader)]
#[case::staging_leader(RegionRole::StagingLeader)]
#[tokio::test]
async fn test_leader_lease_after_catchup_persists_backfilled_partition_expr(
    #[case] role: RegionRole,
) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("lease-persists-backfill").await;
    let (engine, expr_json) = catchup_region_with_backfill(&mut env, None).await;

    grant_at(&engine, role, Instant::now(), None);

    assert_eq!(wait_persisted_partition_expr(&engine).await, expr_json);
}

/// Counts the ends of a region's wait for its Leader lease, once the worker handled them, the
/// persisting of backfilled metadata the worker spawned and the notifications that the region
/// became writable the worker handled. It can park the spawned persisting before its manifest
/// lock and the result of an EnterStaging.
#[derive(Default)]
struct LeaseWaitEndedListener {
    wait_ends: AtomicUsize,
    backfill_persists: AtomicUsize,
    became_writable: AtomicUsize,
    backfill_deferrals: AtomicUsize,
    rebuilds_admitted: AtomicUsize,
    park_backfill: Gate,
    park_change_result: Gate,
    park_enter_staging_result: Gate,
    park_deferred_work: Gate,
    park_rebuild_admitted: Gate,
}

#[async_trait::async_trait]
impl EventListener for LeaseWaitEndedListener {
    fn on_leader_lease_wait_ended(&self, _region_id: RegionId) {
        // Releases the counts recorded before it, which the test acquires with `wait_ends`.
        self.wait_ends.fetch_add(1, Ordering::Release);
    }

    fn on_persist_backfilled_metadata_begin(&self, _region_id: RegionId) {
        self.backfill_persists.fetch_add(1, Ordering::Relaxed);
    }

    async fn on_persist_backfilled_metadata_lock_begin(&self, _region_id: RegionId) {
        self.park_backfill.pass().await;
    }

    fn on_region_became_writable(&self, _region_id: RegionId) {
        self.became_writable.fetch_add(1, Ordering::Release);
    }

    async fn on_enter_staging_result_begin(&self, _region_id: RegionId) {
        self.park_enter_staging_result.pass().await;
    }

    async fn on_notify_region_change_result_begin(&self, _region_id: RegionId) {
        self.park_change_result.pass().await;
    }

    async fn on_deferred_lease_work_begin(&self, _region_id: RegionId) {
        self.park_deferred_work.pass().await;
    }

    async fn on_rebuild_index_admitted(&self, _region_id: RegionId) {
        self.rebuilds_admitted.fetch_add(1, Ordering::Relaxed);
        self.park_rebuild_admitted.pass().await;
    }

    fn on_backfill_deferred(&self, _region_id: RegionId) {
        self.backfill_deferrals.fetch_add(1, Ordering::Release);
    }
}

impl LeaseWaitEndedListener {
    async fn wait_for_end(&self) {
        self.wait_for_ends(1).await;
    }

    async fn wait_for_ends(&self, ends: usize) {
        wait_until(|| self.wait_ends.load(Ordering::Acquire) >= ends).await;
    }

    fn backfill_persists(&self) -> usize {
        self.backfill_persists.load(Ordering::Relaxed)
    }

    async fn wait_for_backfill_deferrals(&self, deferrals: usize) {
        wait_until(|| self.backfill_deferrals.load(Ordering::Acquire) >= deferrals).await;
    }

    async fn wait_for_backfill_persists(&self, persists: usize) {
        wait_until(|| self.backfill_persists() >= persists).await;
        assert_eq!(self.backfill_persists(), persists);
    }
}

/// A Follower or DowngradingLeader lease during the wait leaves the region waiting. The next
/// Leader lease promotes it and ends the wait, after which the worker persists the backfilled
/// metadata once.
#[rstest]
#[case::follower(RegionRole::Follower)]
#[case::downgrading_leader(RegionRole::DowngradingLeader)]
#[tokio::test]
async fn test_leader_lease_after_demotion_ends_wait(#[case] role: RegionRole) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("lease-after-demotion").await;
    let listener = Arc::new(LeaseWaitEndedListener::default());
    let (engine, expr_json) = catchup_region_with_backfill(&mut env, Some(listener.clone())).await;
    let region = engine.get_region(REGION_ID).unwrap();

    grant_at(&engine, role, Instant::now(), None);
    assert!(!region.is_writable());
    assert!(region.state_control().awaits_leader_lease());

    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    assert!(region.is_writable());
    listener.wait_for_end().await;
    listener.wait_for_backfill_persists(1).await;
    assert_eq!(wait_persisted_partition_expr(&engine).await, expr_json);
}

/// A change of a region that awaits its Leader lease, held at the manifest lock.
#[derive(Clone, Copy, Debug, PartialEq)]
enum HeldChange {
    Alter,
    FailedEnterStaging,
    Truncate,
    /// Truncates the rows of `build_rows(100, 103)`.
    TruncateRange,
    Discard,
}

impl HeldChange {
    fn fails(self) -> bool {
        matches!(self, Self::FailedEnterStaging)
    }

    fn state(self) -> LeaderState {
        match self {
            Self::Alter => LeaderState::ALTERING,
            Self::FailedEnterStaging => LeaderState::ENTERING_STAGING,
            _ => LeaderState::TRUNCATING,
        }
    }

    /// Sends the change to [REGION_ID] of `engine`.
    async fn send(self, engine: &MitoEngine) -> std::result::Result<(), BoxedError> {
        let request = match self {
            Self::Alter => add_field_request(),
            Self::FailedEnterStaging => RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::UpdatePartitionExpr(
                    float_range_expr("field_0", 0., 100.).as_json_str().unwrap(),
                ),
            }),
            Self::Truncate => RegionRequest::Truncate(RegionTruncateRequest::All),
            Self::TruncateRange => RegionRequest::Truncate(RegionTruncateRequest::ByTimeRanges {
                time_ranges: vec![(
                    Timestamp::new_millisecond(100_000),
                    Timestamp::new_millisecond(102_000),
                )],
            }),
            Self::Discard => RegionRequest::Truncate(RegionTruncateRequest::Unflushed),
        };
        engine.handle_request(REGION_ID, request).await.map(|_| ())
    }
}

/// A lease that ends the wait in the middle of a change defers the index builds and the save of
/// the backfilled metadata, which the end of the change runs, whether it succeeds or fails.
#[rstest]
#[case::alter(HeldChange::Alter)]
#[case::failed_enter_staging(HeldChange::FailedEnterStaging)]
#[case::discard(HeldChange::Discard)]
#[tokio::test]
async fn test_lease_during_change_defers_work_to_its_end(#[case] change: HeldChange) {
    common_telemetry::init_default_ut_logging();
    let faults = DeltaFaults::default();
    let mut env = TestEnv::with_prefix("lease-during-change")
        .await
        .with_mock_layer(faults.layer());
    let listener = Arc::new(LeaseWaitEndedListener::default());
    let (engine, expr_json) = catchup_region_with_backfill(&mut env, Some(listener.clone())).await;
    let region = engine.get_region(REGION_ID).unwrap();
    if matches!(change, HeldChange::Discard) {
        let schema = rows_schema(&CreateRequestBuilder::new().build());
        put(&engine, REGION_ID, &schema, 0).await.unwrap().unwrap();
    }
    // The change takes the lock after the lease, so it commits as the region's Leader.
    let manager = region.region_ctx.manifest_lock_for_test().write().await;
    let request = {
        let engine = engine.clone();
        tokio::spawn(async move { change.send(&engine).await })
    };
    wait_until(|| region.state() == RegionState::Leader(change.state())).await;

    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    listener.wait_for_end().await;
    assert_eq!(listener.backfill_persists(), 0);

    if change.fails() {
        faults.fail_next_staging_delete();
    }
    drop(manager);
    assert_eq!(
        request.await.unwrap().is_err(),
        change.fails(),
        "{change:?}"
    );
    // The save is the check: an ALTER persists the backfilled expression itself.
    listener.wait_for_backfill_persists(1).await;
    assert_eq!(wait_persisted_partition_expr(&engine).await, expr_json);
}

/// A lease that ends the wait of a staging or downgrading region defers the work until the
/// region is a writable leader again, however it becomes one.
#[derive(Clone, Copy, Debug)]
enum LeaderAgain {
    /// Staging ends gracefully, in the worker.
    EndStaging,
    /// A Leader lease leaves staging, outside the worker.
    LeaderLeaseInStaging,
    /// A Leader lease promotes a downgrading region, outside the worker.
    LeaderLeaseDowngraded,
}

#[rstest]
#[case::end_staging(LeaderAgain::EndStaging)]
#[case::leader_lease_in_staging(LeaderAgain::LeaderLeaseInStaging)]
#[case::leader_lease_downgraded(LeaderAgain::LeaderLeaseDowngraded)]
#[tokio::test]
async fn test_lease_outside_writable_leader_defers_work(#[case] again: LeaderAgain) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("lease-outside-writable").await;
    let listener = Arc::new(LeaseWaitEndedListener::default());
    let (engine, expr_json) = catchup_region_with_backfill(&mut env, Some(listener.clone())).await;
    let region = engine.get_region(REGION_ID).unwrap();
    if matches!(again, LeaderAgain::LeaderLeaseDowngraded) {
        grant_at(&engine, RegionRole::DowngradingLeader, Instant::now(), None);
    } else {
        // Staging with nothing staged, so it ends without a commit.
        let request = RegionRequest::EnterStaging(EnterStagingRequest {
            requirements: store_api::region_request::RegionRequirements::empty(),
            partition_directive: StagingPartitionDirective::RejectAllWrites,
        });
        engine.handle_request(REGION_ID, request).await.unwrap();
    }

    grant_at(&engine, RegionRole::StagingLeader, Instant::now(), None);
    listener.wait_for_end().await;
    assert!(!region.state_control().awaits_leader_lease());
    assert_eq!(listener.backfill_persists(), 0);

    match again {
        LeaderAgain::EndStaging => {
            let response = engine
                .set_region_role_state_gracefully(REGION_ID, SettableRegionRoleState::Leader)
                .await
                .unwrap();
            assert!(matches!(response, SetRegionRoleStateResponse::Success(_)));
        }
        LeaderAgain::LeaderLeaseInStaging | LeaderAgain::LeaderLeaseDowngraded => {
            grant_at(&engine, RegionRole::Leader, Instant::now(), None);
        }
    }
    assert_eq!(region.state(), RegionState::Leader(LeaderState::NORMAL));
    listener.wait_for_backfill_persists(1).await;
    assert_eq!(wait_persisted_partition_expr(&engine).await, expr_json);
}

/// A direct promotion of a region that awaits its Leader lease counts as that lease, so it ends
/// the wait and runs the work the wait held back.
#[tokio::test]
async fn test_direct_promotion_ends_wait_and_runs_deferred_work() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("direct-promotion-ends-wait").await;
    let listener = Arc::new(LeaseWaitEndedListener::default());
    let (engine, expr_json) = catchup_region_with_backfill(&mut env, Some(listener.clone())).await;
    let region = engine.get_region(REGION_ID).unwrap();
    grant_at(&engine, RegionRole::DowngradingLeader, Instant::now(), None);
    assert!(region.state_control().awaits_leader_lease());

    engine
        .set_region_role(REGION_ID, RegionRole::Leader)
        .unwrap();
    assert!(!region.state_control().awaits_leader_lease());
    listener.wait_for_end().await;
    listener.wait_for_backfill_persists(1).await;
    assert_eq!(wait_persisted_partition_expr(&engine).await, expr_json);
}

/// Only a change that makes the region a writable leader tells the worker, not the Leader lease
/// that every heartbeat grants a writable leader.
#[tokio::test]
async fn test_leader_leases_of_writable_leader_notify_no_worker() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("steady-leader-leases").await;
    let listener = Arc::new(LeaseWaitEndedListener::default());
    let (engine, _schema) =
        create_region_with_config(&mut env, None, MitoConfig::default(), listener.clone()).await;
    let region = engine.get_region(REGION_ID).unwrap();
    let notifications = || {
        region
            .region_ctx
            .writable_notifications
            .load(Ordering::Relaxed)
    };
    for _ in 0..20 {
        grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    }
    assert_eq!(notifications(), 0);

    grant_at(&engine, RegionRole::Follower, Instant::now(), None);
    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    assert_eq!(notifications(), 1);
    wait_until(|| listener.became_writable.load(Ordering::Acquire) == 1).await;
}

/// A save of the backfilled metadata the end of the wait spawned may find the region in a change
/// the worker started after it. It saves nothing then, and the end of the change saves it.
#[tokio::test]
async fn test_backfill_save_finding_change_runs_at_its_end() {
    common_telemetry::init_default_ut_logging();
    let faults = DeltaFaults::default();
    let mut env = TestEnv::with_prefix("backfill-save-finds-change")
        .await
        .with_mock_layer(faults.layer());
    let listener = Arc::new(LeaseWaitEndedListener::default());
    let (engine, expr_json) = catchup_region_with_backfill(&mut env, Some(listener.clone())).await;
    let region = engine.get_region(REGION_ID).unwrap();
    listener.park_backfill.arm();
    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    listener.park_backfill.wait_entered().await;
    assert_eq!(listener.backfill_persists(), 1);

    // An EnterStaging that fails holds the region in EnteringStaging until the worker learns it.
    listener.park_enter_staging_result.arm();
    faults.fail_next_staging_delete();
    let request = {
        let engine = engine.clone();
        tokio::spawn(async move { HeldChange::FailedEnterStaging.send(&engine).await })
    };
    listener.park_enter_staging_result.wait_entered().await;
    listener.park_backfill.release();
    // The worker learns that the save found the region entering staging.
    listener.wait_for_backfill_deferrals(1).await;
    assert_eq!(persisted_partition_expr(&engine).await, None);

    listener.park_enter_staging_result.release();
    request.await.unwrap().unwrap_err();
    assert_eq!(region.state(), RegionState::Leader(LeaderState::NORMAL));
    listener.wait_for_backfill_persists(2).await;
    assert_eq!(wait_persisted_partition_expr(&engine).await, expr_json);
}

/// Duplicate notifications that a save found the region in a change run the deferred work once.
#[tokio::test]
async fn test_duplicate_backfill_deferrals_run_work_once() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("duplicate-backfill-deferrals").await;
    let listener = Arc::new(LeaseWaitEndedListener::default());
    let (engine, _) = catchup_region_with_backfill(&mut env, Some(listener.clone())).await;
    let region = engine.get_region(REGION_ID).unwrap();
    let manager = region.region_ctx.manifest_lock_for_test().write().await;
    let alter = {
        let engine = engine.clone();
        tokio::spawn(async move { HeldChange::Alter.send(&engine).await })
    };
    wait_until(|| region.state() == RegionState::Leader(LeaderState::ALTERING)).await;
    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    listener.wait_for_end().await;
    for _ in 0..2 {
        let request = WorkerRequest::Background {
            region_id: REGION_ID,
            notify: BackgroundNotify::BackfillDeferred {
                region: region.clone(),
            },
        };
        engine
            .inner
            .workers
            .submit_to_worker(REGION_ID, request)
            .await
            .unwrap();
    }

    drop(manager);
    alter.await.unwrap().unwrap();
    listener.wait_for_backfill_persists(1).await;
    // A later change finds no work due; the flush, handled after the truncate's batch and its
    // sweep, orders the check.
    HeldChange::Truncate.send(&engine).await.unwrap();
    flush(&engine).await.unwrap();
    assert_eq!(listener.backfill_persists(), 1);

    // A notification that arrives after the change ended runs the save at once.
    let request = WorkerRequest::Background {
        region_id: REGION_ID,
        notify: BackgroundNotify::BackfillDeferred { region },
    };
    let workers = &engine.inner.workers;
    workers.submit_to_worker(REGION_ID, request).await.unwrap();
    listener.wait_for_backfill_persists(2).await;
}

fn drop_request() -> RegionDropRequest {
    RegionDropRequest {
        fast_path: false,
        force: false,
        partial_drop: false,
    }
}

/// A close or a drop removes the work a region had due, so a later instance does not run it.
#[rstest]
#[case::close(true)]
#[case::drop(false)]
#[tokio::test]
async fn test_deferred_work_removed_with_region(#[case] close: bool) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("deferred-work-removed").await;
    let listener = Arc::new(LeaseWaitEndedListener::default());
    let (engine, _) = catchup_region_with_backfill(&mut env, Some(listener.clone())).await;
    enter_staging(&engine, REGION_ID).await;
    grant_at(&engine, RegionRole::StagingLeader, Instant::now(), None);
    listener.wait_for_end().await;

    if close {
        let request = RegionRequest::Close(RegionCloseRequest::default());
        engine.handle_request(REGION_ID, request).await.unwrap();
        let table_dir = CreateRequestBuilder::new().table_dir("t").build().table_dir;
        reopen_region(&engine, REGION_ID, table_dir, false, HashMap::new()).await;
        let notified = listener.became_writable.load(Ordering::Acquire);
        engine
            .set_region_role(REGION_ID, RegionRole::Leader)
            .unwrap();
        wait_until(|| listener.became_writable.load(Ordering::Acquire) > notified).await;
        worker_barrier(&engine).await;
    } else {
        let request = RegionRequest::Drop(drop_request());
        engine.handle_request(REGION_ID, request).await.unwrap();
        let request = CreateRequestBuilder::new().table_dir("t2").build();
        engine
            .handle_request(REGION_ID, RegionRequest::Create(request))
            .await
            .unwrap();
        engine
            .handle_request(REGION_ID, add_field_request())
            .await
            .unwrap();
        flush(&engine).await.unwrap();
    }
    assert_eq!(listener.backfill_persists(), 0);
}

/// Creates [REGION_ID] with an inverted index on an engine of `config` whose writes need a lease
/// and flushes a file of three rows for each of `starts`, with the region's Leader lease. Returns
/// the engine, its listener, the schema and the files sorted by time.
async fn create_index_region(
    env: &mut TestEnv,
    config: MitoConfig,
    starts: &[usize],
) -> (
    MitoEngine,
    Arc<LeaseWaitEndedListener>,
    Vec<ColumnSchema>,
    Vec<FileMeta>,
) {
    let listener = Arc::new(LeaseWaitEndedListener::default());
    let engine = env
        .create_engine_with(config, None, Some(listener.clone()), None)
        .await;
    engine.require_write_lease();
    engine.freeze_lease_clock(Instant::now());
    let request = CreateRequestBuilder::new().build_with_index();
    let schema = rows_schema(&request);
    engine
        .handle_request(REGION_ID, RegionRequest::Create(request))
        .await
        .unwrap();
    grant(&engine, RegionRole::Leader, Instant::now() + LEASE);
    for &start in starts {
        let rows = Rows {
            schema: schema.clone(),
            rows: build_rows(start, start + 3),
        };
        put_rows(&engine, REGION_ID, rows).await;
        flush_region(&engine, REGION_ID, None).await;
    }
    let region = engine.get_region(REGION_ID).unwrap();
    let mut files = region.all_manifest_files().await.0;
    files.sort_by_key(|file| file.time_range.0);
    (engine, listener, schema, files)
}

/// Marks the first of `files` as carrying an extension index, which the missing-index pass
/// leaves to its writer.
async fn mark_extension_index(engine: &MitoEngine, files: &mut [FileMeta]) {
    files[0].available_indexes.push(IndexType::HllIndex);
    let edit = RegionEdit {
        files_to_add: files.iter().cloned().map(Into::into).collect(),
        ..Default::default()
    };
    engine.edit_region(REGION_ID, edit).await.unwrap();
}

/// Sends the worker the retry a publication that found the schema changed sends.
async fn submit_index_build_retry(
    engine: &MitoEngine,
    files: Vec<FileMeta>,
    result_senders: Vec<ResultMpscSender>,
) {
    let notify = BackgroundNotify::IndexBuildRetry(BuildIndexRequest {
        region_id: REGION_ID,
        build_type: IndexBuildType::Manual,
        file_metas: files.into_iter().map(Into::into).collect(),
        result_senders,
    });
    let request = WorkerRequest::Background {
        region_id: REGION_ID,
        notify,
    };
    let workers = &engine.inner.workers;
    workers.submit_to_worker(REGION_ID, request).await.unwrap();
}

/// Returns whether each of `files` has an inverted index.
fn has_inverted_index(engine: &MitoEngine, files: &[FileId]) -> bool {
    let version = engine.get_region(REGION_ID).unwrap().version();
    let ssts = &version.ssts.levels()[0].files;
    files.iter().all(|file_id| {
        ssts[file_id]
            .meta_ref()
            .available_indexes
            .contains(&IndexType::InvertedIndex)
    })
}

/// Sends the worker a request it handles after everything sent before, which `engine`'s region
/// refuses unless it is a writable leader with its lease.
async fn worker_barrier(engine: &MitoEngine) {
    let build = RegionRequest::BuildIndex(RegionBuildIndexRequest::default());
    let _ = engine.handle_request(REGION_ID, build).await;
}

/// A role change outside the worker while it runs the deferred work keeps what is left due, here
/// the retry of a file that the missing-index pass leaves since its writer built an extension
/// index.
#[tokio::test]
async fn test_deferred_work_kept_across_role_change_while_it_runs() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("deferred-work-role-change").await;
    let (engine, listener, _, mut files) =
        create_index_region(&mut env, async_build_mode_config(false), &[0]).await;
    mark_extension_index(&engine, &mut files).await;
    let file_ids: Vec<_> = files.iter().map(|file| file.file_id).collect();
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    submit_index_build_retry(&engine, files, Vec::new()).await;
    let request = RegionRequest::EnterStaging(EnterStagingRequest {
        requirements: store_api::region_request::RegionRequirements::empty(),
        partition_directive: StagingPartitionDirective::RejectAllWrites,
    });
    engine.handle_request(REGION_ID, request).await.unwrap();
    grant_at(&engine, RegionRole::StagingLeader, Instant::now(), None);
    listener.wait_for_end().await;

    // Leaving staging starts the work, and a demotion lands before it builds.
    listener.park_deferred_work.arm();
    engine
        .set_region_role(REGION_ID, RegionRole::Leader)
        .unwrap();
    listener.park_deferred_work.wait_entered().await;
    engine
        .set_region_role(REGION_ID, RegionRole::Follower)
        .unwrap();
    listener.park_deferred_work.release();
    worker_barrier(&engine).await;
    assert_eq!(listener.backfill_persists(), 0);
    assert!(!has_inverted_index(&engine, &file_ids));

    engine
        .set_region_role(REGION_ID, RegionRole::Leader)
        .unwrap();
    wait_until(|| has_inverted_index(&engine, &file_ids)).await;
}

/// A save that reports its deferral leaves only the save due, not the missing-index pass that
/// ran before it.
#[tokio::test]
async fn test_backfill_deferral_reruns_only_the_save() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("backfill-deferral-only-save").await;
    let (engine, listener, _, _) =
        create_index_region(&mut env, async_build_mode_config(false), &[0]).await;
    let region = engine.get_region(REGION_ID).unwrap();
    let admitted = listener.rebuilds_admitted.load(Ordering::Relaxed);

    let request = WorkerRequest::Background {
        region_id: REGION_ID,
        notify: BackgroundNotify::BackfillDeferred { region },
    };
    let workers = &engine.inner.workers;
    workers.submit_to_worker(REGION_ID, request).await.unwrap();
    listener.wait_for_backfill_persists(1).await;
    assert_eq!(listener.rebuilds_admitted.load(Ordering::Relaxed), admitted);
}

/// The end of the wait and an ALTER in one batch: the work runs after the ALTER the batch
/// started, not before it.
#[tokio::test]
async fn test_lease_end_work_runs_after_change_in_same_batch() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("lease-end-same-batch").await;
    let mut config = async_build_mode_config(false);
    config.num_workers = 1;
    let (engine, listener, _, _) = create_index_region(&mut env, config, &[0]).await;
    // A second region whose index build parks the only worker.
    let other = RegionId::new(1, 2);
    let request = CreateRequestBuilder::new().build_with_index();
    engine
        .handle_request(other, RegionRequest::Create(request))
        .await
        .unwrap();
    let now = Instant::now();
    engine
        .set_region_role_with_lease(other, RegionRole::Leader, now, now + LEASE, None)
        .unwrap();
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    listener.park_rebuild_admitted.arm();
    let build = {
        let engine = engine.clone();
        let request = RegionRequest::BuildIndex(RegionBuildIndexRequest::default());
        tokio::spawn(async move { engine.handle_request(other, request).await })
    };
    listener.park_rebuild_admitted.wait_entered().await;

    // The lease ends the wait, and its notification and an ALTER queue behind the build.
    let region = engine.get_region(REGION_ID).unwrap();
    assert!(
        region
            .state_control()
            .end_leader_lease_wait_for_test()
            .is_some()
    );
    let workers = &engine.inner.workers;
    let notify = WorkerRequest::Background {
        region_id: REGION_ID,
        notify: BackgroundNotify::LeaderLeaseWaitEnded,
    };
    workers.submit_to_worker(REGION_ID, notify).await.unwrap();
    let (tx, altered) = tokio::sync::oneshot::channel();
    let alter = WorkerRequest::Ddl(SenderDdlRequest {
        region_id: REGION_ID,
        sender: OptionOutputTx::from(tx),
        request: DdlRequest::Alter(RegionAlterRequest {
            kind: add_field(None),
        }),
    });
    workers.submit_to_worker(REGION_ID, alter).await.unwrap();
    listener.park_change_result.arm();
    listener.park_rebuild_admitted.release();
    build.await.unwrap().unwrap();
    listener.park_change_result.wait_entered().await;
    // A BuildIndex on REGION_ID would wait for the ALTER held by this test.
    // The other region shares the worker and can acknowledge the batch independently.
    crate::test_util::flush_region(&engine, other, None).await;
    assert_eq!(listener.backfill_persists(), 0);

    listener.park_change_result.release();
    altered.await.unwrap().unwrap();
    listener.wait_for_backfill_persists(1).await;
}

/// Where the state of the region refuses an index build retry.
#[derive(Clone, Copy, Debug)]
enum RetryRefusal {
    /// A demotion after the worker admitted the retry, while it reads the manifest.
    AfterAdmission,
    /// The region is already a follower.
    Follower,
    /// The region is already staging.
    Staging,
    /// The region awaits its Leader lease.
    AwaitingLease,
}

/// The state of the region that refuses an index build retry keeps the retry until the region is
/// a writable leader with its lease, whether it refuses it before or after admitting it, and the
/// retry's caller learns at once that the build stopped. Only the wait for the lease also defers
/// the missing-index pass and the backfill save.
#[rstest]
#[case::after_admission(RetryRefusal::AfterAdmission)]
#[case::follower(RetryRefusal::Follower)]
#[case::staging(RetryRefusal::Staging)]
#[case::awaiting_lease(RetryRefusal::AwaitingLease)]
#[tokio::test]
async fn test_refused_index_build_retry_is_kept(#[case] refusal: RetryRefusal) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("refused-index-retry-kept").await;
    let (engine, listener, _, files) =
        create_index_region(&mut env, async_build_mode_config(false), &[0]).await;
    let file_ids: Vec<_> = files.iter().map(|file| file.file_id).collect();
    match refusal {
        RetryRefusal::AfterAdmission => listener.park_rebuild_admitted.arm(),
        RetryRefusal::Follower => engine
            .set_region_role(REGION_ID, RegionRole::Follower)
            .unwrap(),
        RetryRefusal::Staging => {
            let request = RegionRequest::EnterStaging(EnterStagingRequest {
                requirements: store_api::region_request::RegionRequirements::empty(),
                partition_directive: StagingPartitionDirective::RejectAllWrites,
            });
            engine.handle_request(REGION_ID, request).await.unwrap();
        }
        RetryRefusal::AwaitingLease => promote_to_await_leader_lease(&engine, REGION_ID).await,
    }
    let (caller, mut result) = tokio::sync::mpsc::channel(1);
    submit_index_build_retry(&engine, files, vec![caller]).await;
    if matches!(refusal, RetryRefusal::AfterAdmission) {
        listener.park_rebuild_admitted.wait_entered().await;
        engine
            .set_region_role(REGION_ID, RegionRole::Follower)
            .unwrap();
        listener.park_rebuild_admitted.release();
    }
    worker_barrier(&engine).await;
    assert!(matches!(
        result.try_recv(),
        Ok(Ok(IndexBuildOutcome::Aborted(_)))
    ));
    assert!(!has_inverted_index(&engine, &file_ids));

    let admitted = listener.rebuilds_admitted.load(Ordering::Relaxed);
    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    wait_until(|| has_inverted_index(&engine, &file_ids)).await;
    let lease_wait = usize::from(matches!(refusal, RetryRefusal::AwaitingLease));
    // The retry, after the missing-index pass when the wait deferred one.
    assert_eq!(
        listener.rebuilds_admitted.load(Ordering::Relaxed) - admitted,
        1 + lease_wait
    );
    assert_eq!(listener.backfill_persists(), lease_wait);
}

/// A save that a closed instance spawned reports its deferral late, which does not give the
/// region opened after the close the work the close removed.
#[tokio::test]
async fn test_late_backfill_deferral_of_closed_region_adds_no_work() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("late-backfill-deferral").await;
    let listener = Arc::new(LeaseWaitEndedListener::default());
    let (engine, _) = catchup_region_with_backfill(&mut env, Some(listener.clone())).await;
    listener.park_backfill.arm();
    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    listener.park_backfill.wait_entered().await;
    assert_eq!(listener.backfill_persists(), 1);

    engine
        .set_region_role(REGION_ID, RegionRole::Follower)
        .unwrap();
    let request = RegionRequest::Close(RegionCloseRequest::default());
    engine.handle_request(REGION_ID, request).await.unwrap();
    let table_dir = CreateRequestBuilder::new().table_dir("t").build().table_dir;
    reopen_region(&engine, REGION_ID, table_dir, false, HashMap::new()).await;
    listener.park_backfill.release();
    listener.wait_for_backfill_deferrals(1).await;

    let notified = listener.became_writable.load(Ordering::Acquire);
    engine
        .set_region_role(REGION_ID, RegionRole::Leader)
        .unwrap();
    wait_until(|| listener.became_writable.load(Ordering::Acquire) > notified).await;
    worker_barrier(&engine).await;
    assert_eq!(listener.backfill_persists(), 1);
}

/// Work deferred past the end of one wait stays due through the region's next wait, which no
/// change ends, and runs when that wait ends.
#[tokio::test]
async fn test_deferred_work_waits_for_next_leader_lease() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("deferred-work-next-wait").await;
    let listener = Arc::new(LeaseWaitEndedListener::default());
    let (engine, _) = catchup_region_with_backfill(&mut env, Some(listener.clone())).await;
    let old = engine.get_region(REGION_ID).unwrap();
    enter_staging(&engine, REGION_ID).await;
    grant_at(&engine, RegionRole::StagingLeader, Instant::now(), None);
    listener.wait_for_end().await;
    // Rows in the memtable make the next catchup reopen the region.
    let schema = rows_schema(&CreateRequestBuilder::new().build());
    put(&engine, REGION_ID, &schema, 0).await.unwrap().unwrap();
    grant_at(&engine, RegionRole::Follower, Instant::now(), None);

    catchup(&engine).await.unwrap();
    let region = engine.get_region(REGION_ID).unwrap();
    assert!(!Arc::ptr_eq(&old, &region));
    assert!(region.state_control().awaits_leader_lease());
    // The end of a refused change finds the region awaiting its lease.
    assert_retryable(
        engine.handle_request(REGION_ID, add_field_request()).await,
        lease_not_received,
    );
    engine
        .handle_request(
            REGION_ID,
            RegionRequest::BuildIndex(RegionBuildIndexRequest::default()),
        )
        .await
        .unwrap_err();
    assert_eq!(listener.backfill_persists(), 0);

    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    listener.wait_for_ends(2).await;
    // The refused index build is answered before the sweep of its batch, which may already find the
    // lease and start the save. The end of the second wait then starts it again.
    wait_until(|| listener.backfill_persists() >= 1).await;
}

/// A kept retry, which the missing-index pass cannot replace, survives a catchup that reopens
/// the region or, while the region still awaits its Leader lease, catches it up again.
#[rstest]
#[case::reopen(true)]
#[case::catch_up_again(false)]
#[tokio::test]
async fn test_kept_retry_survives_catchup_replacement(#[case] reopen: bool) {
    let mut env = TestEnv::with_prefix("kept-retry-replacement").await;
    let (engine, listener, schema, mut files) =
        create_index_region(&mut env, async_build_mode_config(false), &[0]).await;
    mark_extension_index(&engine, &mut files).await;
    let file_ids: Vec<_> = files.iter().map(|file| file.file_id).collect();
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    submit_index_build_retry(&engine, files, Vec::new()).await;
    if reopen {
        enter_staging(&engine, REGION_ID).await;
        grant_at(&engine, RegionRole::StagingLeader, Instant::now(), None);
        listener.wait_for_end().await;
        // Rows in the memtable make the next catchup reopen the region.
        let rows = Rows {
            schema,
            rows: build_rows(10, 13),
        };
        put_rows(&engine, REGION_ID, rows).await;
        grant_at(&engine, RegionRole::Follower, Instant::now(), None);
    }
    let old = engine.get_region(REGION_ID).unwrap();
    catchup(&engine).await.unwrap();
    assert!(!Arc::ptr_eq(&old, &engine.get_region(REGION_ID).unwrap()));
    worker_barrier(&engine).await;
    assert!(!has_inverted_index(&engine, &file_ids));
    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    wait_until(|| has_inverted_index(&engine, &file_ids)).await;
}

/// The replayed and new rows of a region that awaits its Leader lease stay in its memtable until
/// the lease ends the wait. A write the engine's full buffer stalls completes after the lease
/// with no other write; a write the region's own buffer would stall is rejected, since only the
/// lease could release it.
#[rstest]
#[case::engine_full(FlushReason::EngineFull)]
#[case::region_full(FlushReason::RegionFull)]
#[tokio::test]
async fn test_full_write_buffer_waits_for_leader_lease_to_flush(#[case] reason: FlushReason) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("full-buffer-awaiting-lease").await;
    let engine_full = reason == FlushReason::EngineFull;
    let config = if engine_full {
        // Any row fills it.
        MitoConfig {
            global_write_buffer_size: ReadableSize(1),
            global_write_buffer_reject_size: ReadableSize::mb(64),
            ..Default::default()
        }
    } else {
        // One put of three rows (167 bytes) fills it.
        MitoConfig {
            default_region_write_buffer_size: ReadableSize(100),
            ..Default::default()
        }
    };
    let listener = Arc::new(CountingStallListener::default());
    let (engine, schema) =
        create_region_with_config(&mut env, None, config, listener.clone()).await;
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    put(&engine, REGION_ID, &schema, 0).await.unwrap().unwrap();
    let flush_failures = FLUSH_FAILURE_TOTAL.get();
    let reason_label: &'static str = (&reason).into();
    let reason_flushes = || {
        FLUSH_REQUESTS_TOTAL
            .with_label_values(&[reason_label])
            .get()
    };
    let flushes = reason_flushes();

    // The buffer is full and the region starts no flush to free it.
    let second = put(&engine, REGION_ID, &schema, 3);
    let stalled = if engine_full {
        tokio::time::timeout(Duration::from_secs(10), listener.wait_for_count(1))
            .await
            .unwrap();
        assert!(!second.is_finished());
        Some(second)
    } else {
        let err = tokio::time::timeout(Duration::from_secs(10), second)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::StorageUnavailable, "{err:?}");
        None
    };
    assert_eq!(reason_flushes(), flushes);
    assert!(manifest_files(&engine).await.is_empty());

    // The lease starts the flush. Its completion releases a stalled write, and frees the
    // region's buffer for the write it rejected.
    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    if let Some(stalled) = stalled {
        tokio::time::timeout(Duration::from_secs(10), stalled)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    } else {
        // The manifest can be visible before the worker removes the flushed memtables.
        let region = engine.get_region(REGION_ID).unwrap();
        wait_until(|| region.version().flushed_entry_id > 0).await;
        put(&engine, REGION_ID, &schema, 3).await.unwrap().unwrap();
    }
    // The released write may fill the buffer and start another flush.
    assert!(reason_flushes() > flushes);
    assert!(!manifest_files(&engine).await.is_empty());
    assert_eq!(FLUSH_FAILURE_TOTAL.get(), flush_failures);
}

#[tokio::test]
async fn test_compaction_skipped_awaiting_leader_lease() {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("compaction-awaiting-lease").await;
    let (_listener, engine, schema) = create_region(&mut env, None).await;
    grant(&engine, RegionRole::Leader, Instant::now() + LEASE);
    for start in [0, 3] {
        put(&engine, REGION_ID, &schema, start)
            .await
            .unwrap()
            .unwrap();
        flush(&engine).await.unwrap();
    }
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    let compact = || {
        RegionRequest::Compact(RegionCompactRequest {
            options: compact_request::Options::StrictWindow(StrictWindow { window_seconds: 0 }),
            ..Default::default()
        })
    };

    engine.handle_request(REGION_ID, compact()).await.unwrap();
    assert_eq!(manifest_files(&engine).await.len(), 2);

    grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    engine.handle_request(REGION_ID, compact()).await.unwrap();
    assert_eq!(manifest_files(&engine).await, vec![6]);
}

/// An index build retry that the wait refuses is built when the lease ends the wait, also for a
/// file that the lease-end pass leaves since its writer built an extension index. A lease that
/// ends the wait while the region truncates some files or discards its unflushed rows keeps the
/// retry until that ends, after it retired the builds queued before it: with one build at a
/// time, the retry queues the build of its second file.
#[rstest]
#[case::writable(None)]
#[case::truncating(Some(HeldChange::TruncateRange))]
#[case::discarding(Some(HeldChange::Discard))]
#[tokio::test]
async fn test_index_build_retry_refused_awaiting_leader_lease_runs_after_it(
    #[case] change: Option<HeldChange>,
) {
    common_telemetry::init_default_ut_logging();
    let mut env = TestEnv::with_prefix("index-retry-awaiting-lease").await;
    let mut config = async_build_mode_config(false);
    // With one build at a time, a second file to retry, and a third one for the truncate.
    let starts: &[usize] = match change {
        Some(_) => {
            config.max_background_index_builds = 1;
            &[0, 10, 100]
        }
        None => &[0],
    };
    let (engine, listener, schema, mut files) = create_index_region(&mut env, config, starts).await;
    mark_extension_index(&engine, &mut files).await;
    files.truncate(2);
    let retried: Vec<_> = files.iter().map(|file| file.file_id).collect();
    promote_to_await_leader_lease(&engine, REGION_ID).await;
    submit_index_build_retry(&engine, files, Vec::new()).await;
    // The worker handled the retry before this request.
    let build = RegionRequest::BuildIndex(RegionBuildIndexRequest::default());
    assert_retryable(
        engine.handle_request(REGION_ID, build).await,
        lease_not_received,
    );
    assert!(!has_inverted_index(&engine, &retried));

    if let Some(change) = change {
        if change == HeldChange::Discard {
            let rows = Rows {
                schema,
                rows: build_rows(3, 6),
            };
            put_rows(&engine, REGION_ID, rows).await;
        }
        let region = engine.get_region(REGION_ID).unwrap();
        let manager = region.region_ctx.manifest_lock_for_test().write().await;
        let request = {
            let engine = engine.clone();
            tokio::spawn(async move { change.send(&engine).await })
        };
        wait_until(|| region.state() == RegionState::Leader(LeaderState::TRUNCATING)).await;
        grant_at(&engine, RegionRole::Leader, Instant::now(), None);
        listener.wait_for_end().await;
        assert!(!has_inverted_index(&engine, &retried));
        drop(manager);
        request.await.unwrap().unwrap();
    } else {
        grant_at(&engine, RegionRole::Leader, Instant::now(), None);
    }
    wait_until(|| has_inverted_index(&engine, &retried)).await;
}
