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

//! Tests for writes whose WAL append is in flight while the worker handles other requests.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use api::v1::{ColumnSchema, Row, Rows, SemanticType};
use common_base::readable_size::ReadableSize;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_time::util::current_time_millis;
use common_wal::config::object_store::FIXED_DIRECTORY_GENERATION;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema as DtColumnSchema;
use log_store::ObjectStoreLogStore;
use log_store::noop::log_store::NoopLogStore;
use object_store::ObjectStore;
use object_store::services::Memory;
use store_api::logstore::LogStore;
use store_api::metadata::ColumnMetadata;
use store_api::region_engine::{RegionEngine, SetRegionRoleStateResponse, SettableRegionRoleState};
use store_api::region_request::{
    AddColumn, AddColumnLocation, AffectedRows, AlterKind, RegionAlterRequest, RegionCloseRequest,
    RegionFlushRequest, RegionPutRequest, RegionRequest,
};
use store_api::storage::RegionId;
use tokio::task::JoinHandle;

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::object_store_wal_test::{
    count_rows, create_region, scan_rows, stored_entry_ids, wait_until, wal_config, wal_options,
};
use crate::metrics::WRITE_INFLIGHT_BATCHES;
use crate::region::MitoRegionRef;
use crate::test_util::{
    CreateRequestBuilder, TestEnv, build_rows, build_rows_for_key, put_rows, reopen_region,
    rows_schema,
};
use crate::time_provider::mock::MockTimeProvider;
use crate::worker::CHECK_REGION_INTERVAL;
use crate::worker::write_test_hooks as test_hooks;

/// How long a test waits to see that something does not happen.
const SETTLE: Duration = Duration::from_millis(200);

async fn new_log_store() -> Arc<ObjectStoreLogStore> {
    ObjectStoreLogStore::try_new(
        ObjectStore::new(Memory::default()).unwrap(),
        &wal_config(),
        0,
        FIXED_DIRECTORY_GENERATION,
    )
    .await
    .unwrap()
}

/// Creates an engine with one worker on a durable object store WAL.
async fn new_engine(
    env: &mut TestEnv,
    config: MitoConfig,
) -> (MitoEngine, Arc<ObjectStoreLogStore>) {
    let config = MitoConfig {
        num_workers: 1,
        ..config
    };
    env.create_engine_with_object_store_wal(config, &wal_config())
        .await
}

fn put(
    engine: &MitoEngine,
    region_id: RegionId,
    rows: Rows,
    skip_wal: bool,
) -> JoinHandle<Result<AffectedRows, BoxedError>> {
    let engine = engine.clone();
    tokio::spawn(async move {
        engine
            .handle_request(
                region_id,
                RegionRequest::Put(RegionPutRequest {
                    skip_wal,
                    rows,
                    hint: None,
                    partition_expr_version: None,
                }),
            )
            .await
            .map(|output| output.affected_rows)
    })
}

fn put_range(
    engine: &MitoEngine,
    region_id: RegionId,
    schema: &[ColumnSchema],
    start: usize,
    end: usize,
) -> JoinHandle<Result<AffectedRows, BoxedError>> {
    put(
        engine,
        region_id,
        rows_of(schema, build_rows(start, end)),
        false,
    )
}

fn rows_of(schema: &[ColumnSchema], rows: Vec<Row>) -> Rows {
    Rows {
        schema: schema.to_vec(),
        rows,
    }
}

/// Asserts that the task has not finished after a while.
async fn assert_pending<T>(task: &JoinHandle<T>) {
    tokio::time::sleep(SETTLE).await;
    assert!(!task.is_finished());
}

fn inflight_batches() -> i64 {
    WRITE_INFLIGHT_BATCHES.with_label_values(&["0"]).get()
}

fn last_entry_id(region: &MitoRegionRef) -> u64 {
    region.version_control.current().last_entry_id
}

#[tokio::test]
async fn test_inflight_write_is_invisible_until_durable() {
    let mut env = TestEnv::with_prefix("pipeline-invisible").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    log_store.hold_creates();
    let write = put_range(&engine, region_id, &schema, 0, 3);
    log_store.wait_for_parked_creates(1).await.unwrap();
    assert_pending(&write).await;
    assert_eq!(0, count_rows(&engine, region_id).await);
    assert_eq!(0, region.version_control.committed_sequence());
    assert_eq!(1, inflight_batches());

    log_store.release_creates();
    assert_eq!(3, write.await.unwrap().unwrap());
    assert_eq!(3, count_rows(&engine, region_id).await);
    assert_eq!(3, region.version_control.committed_sequence());
    assert_eq!(0, inflight_batches());
}

#[tokio::test]
async fn test_worker_submits_while_a_write_is_in_flight() {
    let mut env = TestEnv::with_prefix("pipeline-admits").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let (a, b) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let (_, schema) = create_region(&engine, a).await;
    create_region(&engine, b).await;

    log_store.hold_creates();
    let write_a = put_range(&engine, a, &schema, 0, 3);
    log_store.wait_for_parked_creates(1).await.unwrap();
    // The worker submits the second write while the first is in flight, so the store seals
    // and creates a second object.
    let write_b = put_range(&engine, b, &schema, 0, 2);
    log_store.wait_for_parked_creates(2).await.unwrap();
    assert_eq!(2, inflight_batches());
    assert!(!write_a.is_finished());
    assert!(!write_b.is_finished());
    assert_eq!(0, count_rows(&engine, b).await);

    log_store.release_creates();
    assert_eq!(3, write_a.await.unwrap().unwrap());
    assert_eq!(2, write_b.await.unwrap().unwrap());
    assert_eq!(2, count_rows(&engine, b).await);
}

#[tokio::test]
async fn test_failed_append_fails_every_inflight_write() {
    let mut env = TestEnv::with_prefix("pipeline-append-fails").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    log_store.hold_creates();
    let write_a = put_range(&engine, region_id, &schema, 0, 3);
    log_store.wait_for_parked_creates(1).await.unwrap();
    let write_b = put_range(&engine, region_id, &schema, 3, 5);
    log_store.wait_for_parked_creates(2).await.unwrap();
    log_store.fail_creates();
    log_store.release_creates();
    write_a.await.unwrap().unwrap_err();
    write_b.await.unwrap().unwrap_err();
    assert_eq!(0, count_rows(&engine, region_id).await);
    assert_eq!(0, region.version_control.committed_sequence());
    assert_eq!(0, last_entry_id(&region));

    log_store.allow_creates();
    assert_eq!(
        1,
        put_range(&engine, region_id, &schema, 5, 6)
            .await
            .unwrap()
            .unwrap()
    );
    reopen_region(&engine, region_id, table_dir, true, wal_options()).await;
    let rows = scan_rows(&engine, region_id).await;
    assert_eq!(1, count_rows(&engine, region_id).await, "{rows}");
    assert!(rows.contains("| 5     |"), "{rows}");
}

#[tokio::test]
async fn test_later_inflight_write_of_a_key_wins() {
    let mut env = TestEnv::with_prefix("pipeline-key-order").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema) = create_region(&engine, region_id).await;

    log_store.hold_creates();
    let first = put(
        &engine,
        region_id,
        rows_of(&schema, build_rows_for_key("a", 0, 1, 1)),
        false,
    );
    log_store.wait_for_parked_creates(1).await.unwrap();
    let second = put(
        &engine,
        region_id,
        rows_of(&schema, build_rows_for_key("a", 0, 1, 2)),
        false,
    );
    log_store.wait_for_parked_creates(2).await.unwrap();
    log_store.release_creates();
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();

    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| a     | 2.0     | 1970-01-01T00:00:00 |
+-------+---------+---------------------+";
    assert_eq!(expected, scan_rows(&engine, region_id).await);
    reopen_region(&engine, region_id, table_dir, true, wal_options()).await;
    assert_eq!(expected, scan_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_skip_wal_write_behind_inflight_write() {
    let mut env = TestEnv::with_prefix("pipeline-skip-wal").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    log_store.hold_creates();
    let logged = put_range(&engine, region_id, &schema, 0, 3);
    log_store.wait_for_parked_creates(1).await.unwrap();
    let skipped = put(&engine, region_id, rows_of(&schema, build_rows(3, 5)), true);
    // The skip-WAL write waits behind the logged one.
    assert_pending(&skipped).await;

    log_store.release_creates();
    logged.await.unwrap().unwrap();
    skipped.await.unwrap().unwrap();
    assert_eq!(5, count_rows(&engine, region_id).await);
    assert_eq!(5, region.version_control.committed_sequence());
    let entry_ids = stored_entry_ids(&log_store, region_id).await;
    assert_eq!(entry_ids.last().copied(), Some(last_entry_id(&region)));
}

/// A memtable freeze while a write is in flight leaves the write to the new mutable memtable.
#[tokio::test]
async fn test_freeze_while_a_write_is_in_flight() {
    let mut env = TestEnv::with_prefix("pipeline-freeze").await;
    let config = MitoConfig {
        num_workers: 2,
        global_write_buffer_size: ReadableSize::mb(4),
        global_write_buffer_reject_size: ReadableSize::gb(1),
        ..Default::default()
    };
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(config, &wal_config())
        .await;
    // `region_id` and `trigger` share a worker; `filler` runs on the other one.
    let (region_id, trigger, filler) = (
        RegionId::new(1, 1),
        RegionId::new(1, 3),
        RegionId::new(1, 2),
    );
    let (table_dir, schema) = create_region(&engine, region_id).await;
    create_region(&engine, trigger).await;
    create_region(&engine, filler).await;
    let region = engine.get_region(region_id).unwrap();
    put_rows(&engine, region_id, rows_of(&schema, build_rows(0, 3))).await;
    let flushed_through = last_entry_id(&region);

    log_store.hold_creates();
    let write = put_range(&engine, region_id, &schema, 3, 5);
    log_store.wait_for_parked_creates(1).await.unwrap();
    // Rows that skip the WAL fill the engine's write buffer, so the next write of the worker
    // flushes the region.
    put(
        &engine,
        filler,
        rows_of(&schema, build_rows(0, 40_000)),
        true,
    )
    .await
    .unwrap()
    .unwrap();
    let trigger_write = put(&engine, trigger, rows_of(&schema, build_rows(0, 1)), true);
    wait_until(|| !region.version().memtables.immutables().is_empty()).await;

    log_store.release_creates();
    write.await.unwrap().unwrap();
    trigger_write.await.unwrap().unwrap();
    wait_until(|| region.version().memtables.immutables().is_empty()).await;
    let flushed_entry_id = region.version().flushed_entry_id;
    assert_eq!(flushed_through, flushed_entry_id);
    assert!(flushed_entry_id < last_entry_id(&region));
    assert_eq!(5, count_rows(&engine, region_id).await);
    reopen_region(&engine, region_id, table_dir, true, wal_options()).await;
    assert_eq!(5, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_downgrade_waits_for_inflight_write() {
    let mut env = TestEnv::with_prefix("pipeline-downgrade").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    log_store.hold_creates();
    let write = put_range(&engine, region_id, &schema, 0, 3);
    log_store.wait_for_parked_creates(1).await.unwrap();
    let downgrade = {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .set_region_role_state_gracefully(
                    region_id,
                    SettableRegionRoleState::DowngradingLeader,
                )
                .await
        })
    };
    assert_pending(&downgrade).await;
    assert!(!write.is_finished());

    log_store.release_creates();
    assert_eq!(3, write.await.unwrap().unwrap());
    let written_through = last_entry_id(&region);
    downgrade.await.unwrap().unwrap();
    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
        .await
        .unwrap();
    let SetRegionRoleStateResponse::Success(success) = response else {
        panic!("unexpected response {response:?}");
    };
    assert!(success.last_entry_id().unwrap() >= written_through);
    let error = put_range(&engine, region_id, &schema, 3, 4)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(StatusCode::RegionNotReady, error.status_code(), "{error:?}");
}

#[tokio::test]
async fn test_alter_waits_for_inflight_write() {
    let mut env = TestEnv::with_prefix("pipeline-alter").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;

    log_store.hold_creates();
    let write = put_range(&engine, region_id, &schema, 0, 1);
    log_store.wait_for_parked_creates(1).await.unwrap();
    let alter = {
        let engine = engine.clone();
        let request = RegionAlterRequest {
            kind: AlterKind::AddColumns {
                columns: vec![AddColumn {
                    column_metadata: ColumnMetadata {
                        column_schema: DtColumnSchema::new(
                            "tag_1",
                            ConcreteDataType::string_datatype(),
                            true,
                        ),
                        semantic_type: SemanticType::Tag,
                        column_id: 3,
                    },
                    location: Some(AddColumnLocation::First),
                }],
            },
        };
        tokio::spawn(async move {
            engine
                .handle_request(region_id, RegionRequest::Alter(request))
                .await
        })
    };
    assert_pending(&alter).await;

    log_store.release_creates();
    write.await.unwrap().unwrap();
    alter.await.unwrap().unwrap();
    let expected = "\
+-------+-------+---------+---------------------+
| tag_1 | tag_0 | field_0 | ts                  |
+-------+-------+---------+---------------------+
|       | 0     | 0.0     | 1970-01-01T00:00:00 |
+-------+-------+---------+---------------------+";
    assert_eq!(expected, scan_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_close_waits_for_inflight_write() {
    let mut env = TestEnv::with_prefix("pipeline-close").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema) = create_region(&engine, region_id).await;

    log_store.hold_creates();
    let write = put_range(&engine, region_id, &schema, 0, 3);
    log_store.wait_for_parked_creates(1).await.unwrap();
    let close = {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Close(RegionCloseRequest::default()),
                )
                .await
        })
    };
    assert_pending(&close).await;

    log_store.release_creates();
    assert_eq!(3, write.await.unwrap().unwrap());
    close.await.unwrap().unwrap();
    reopen_region(&engine, region_id, table_dir, true, wal_options()).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
}

/// The writes of a batch with a DDL request are answered before the DDL runs.
#[tokio::test]
async fn test_writes_of_a_batch_precede_its_ddl() {
    let mut env = TestEnv::with_prefix("pipeline-batch-ddl").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let (region_id, other) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let (_, schema) = create_region(&engine, region_id).await;
    create_region(&engine, other).await;
    let region = engine.get_region(region_id).unwrap();

    log_store.hold_creates();
    let held = put_range(&engine, other, &schema, 0, 1);
    log_store.wait_for_parked_creates(1).await.unwrap();
    let flush = |region_id| {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .handle_request(
                    region_id,
                    RegionRequest::Flush(RegionFlushRequest::default()),
                )
                .await
        })
    };
    // The worker waits for the held write before it flushes `other`, so the write and the
    // flush below wait in its channel and arrive in one batch.
    let blocker = flush(other);
    tokio::time::sleep(SETTLE).await;
    let write = put_range(&engine, region_id, &schema, 0, 3);
    tokio::time::sleep(SETTLE).await;
    let flushed = flush(region_id);
    tokio::time::sleep(SETTLE).await;

    log_store.release_creates();
    held.await.unwrap().unwrap();
    blocker.await.unwrap().unwrap();
    write.await.unwrap().unwrap();
    flushed.await.unwrap().unwrap();
    assert_eq!(last_entry_id(&region), region.version().flushed_entry_id);
    assert!(region.version().memtables.is_empty());
}

/// Log stores that append before they return the ticket leave no write in flight.
#[tokio::test]
async fn test_completed_tickets_leave_nothing_in_flight() {
    let mut env = TestEnv::with_prefix("pipeline-completed-tickets").await;
    let config = MitoConfig {
        num_workers: 1,
        ..Default::default()
    };
    let raft_engine = env.create_engine(config.clone()).await;
    check_nothing_in_flight(&raft_engine).await;
    raft_engine.stop().await.unwrap();
    let noop = env
        .create_engine_with_log_store(config, Arc::new(NoopLogStore))
        .await;
    check_nothing_in_flight(&noop).await;
}

async fn check_nothing_in_flight(engine: &MitoEngine) {
    let region_id = RegionId::new(1, 1);
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let writes: Vec<_> = (0..8)
        .map(|i| put_range(engine, region_id, &schema, i * 2, i * 2 + 2))
        .collect();
    for write in writes {
        assert_eq!(2, write.await.unwrap().unwrap());
        assert_eq!(0, inflight_batches());
    }
    assert_eq!(16, count_rows(engine, region_id).await);
}

/// The latest entry id of a region's topic, which a region with empty memtables raises to the
/// WAL's latest entry, does not pass a write whose append completed but which is not applied.
#[tokio::test]
async fn test_topic_latest_entry_id_waits_for_inflight_write() {
    let mut env = TestEnv::with_prefix("pipeline-topic-latest").await;
    let time_provider = Arc::new(MockTimeProvider::new(current_time_millis()));
    let log_store = new_log_store().await;
    let config = MitoConfig {
        num_workers: 1,
        ..Default::default()
    };
    let engine = env
        .create_engine_with_log_store_and_time(
            config,
            log_store.clone(),
            time_provider.clone(),
            None,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    let (paused, resume) = test_hooks::pause_after_inflight_round(region_id);
    log_store.hold_creates();
    let write = put_range(&engine, region_id, &schema, 0, 3);
    paused.await.unwrap();
    log_store.release_creates();
    // The append completes while the worker is paused before its periodical tasks.
    wait_until(|| log_store.latest_entry_id(&region.provider).unwrap() > 0).await;
    time_provider.set_elapsed(CHECK_REGION_INTERVAL.as_millis() as i64);
    resume.send(()).unwrap();
    write.await.unwrap().unwrap();
    tokio::time::sleep(SETTLE).await;

    assert_eq!(0, region.version().flushed_entry_id);
    let topic_latest_entry_id = region.topic_latest_entry_id.load(Ordering::Relaxed);
    assert!(
        topic_latest_entry_id < last_entry_id(&region),
        "the topic's latest entry id {topic_latest_entry_id} passes an unflushed write"
    );
}
