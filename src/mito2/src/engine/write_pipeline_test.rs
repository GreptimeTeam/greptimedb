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
use std::time::{Duration, Instant};

use api::v1::{ColumnSchema, OpType, Row, Rows, SemanticType};
use common_base::readable_size::ReadableSize;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_time::util::current_time_millis;
use common_wal::config::object_store::{AckMode, FIXED_DIRECTORY_GENERATION, ObjectStoreWalConfig};
use common_wal::options::WAL_OPTIONS_KEY;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema as DtColumnSchema;
use log_store::ObjectStoreLogStore;
use log_store::error::{IllegalStateSnafu, Result as LogStoreResult};
use log_store::noop::log_store::NoopLogStore;
use object_store::ObjectStore;
use object_store::services::Memory;
use store_api::logstore::{AppendBatchResponse, LogStore};
use store_api::metadata::ColumnMetadata;
use store_api::region_engine::{
    RegionEngine, RegionRole, SetRegionRoleStateResponse, SettableRegionRoleState,
};
use store_api::region_request::{
    AddColumn, AddColumnLocation, AffectedRows, AlterKind, RegionAlterRequest, RegionCloseRequest,
    RegionDeleteRequest, RegionDropRequest, RegionFlushRequest, RegionPutRequest, RegionRequest,
    RegionTruncateRequest,
};
use store_api::storage::RegionId;
use tokio::sync::oneshot;
use tokio::sync::oneshot::error::TryRecvError;
use tokio::task::JoinHandle;

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::basic_test::build_bulk_insert_request;
use crate::engine::flush_test::set_write_buffer_size_to_current_usage;
use crate::engine::lease_test::promote_to_await_leader_lease;
use crate::engine::listener::{
    EventListener, EventListenerRef, FlushCancellationListener, FlushListener,
};
use crate::engine::object_store_wal_test::{
    count_rows, create_region, fence, new_log_store, scan_rows, sorted_lines, stored_entry_ids,
    wait_until, wal_config, wal_options,
};
use crate::engine::row_selector_test::scan_last_row;
use crate::engine::staging_test::{enter_staging, first_file, submit_staging_edit};
use crate::memtable::bulk::part::UNORDERED_PART_THRESHOLD;
use crate::metrics::{WRITE_APPLY_BATCHES, WRITE_ROWS_TOTAL, WRITE_STAGE_ELAPSED};
use crate::region::MitoRegionRef;
use crate::region_write_ctx::test_hooks::{
    WriteBarrier, arm_bulk_install_barrier, arm_conversion_barrier,
};
use crate::request::{BackgroundNotify, WorkerRequest, WriteRequest};
use crate::test_util::memtable_util::{EmptyMemtable, SingleMemtableBuilder};
use crate::test_util::{
    CreateRequestBuilder, TestEnv, build_delete_rows_for_key, build_rows, build_rows_for_key,
    flush_region, put_rows, reopen_region, rows_schema,
};
use crate::time_provider::StdTimeProvider;
use crate::time_provider::mock::MockTimeProvider;
use crate::worker::write_test_hooks as test_hooks;
use crate::worker::{CHECK_REGION_INTERVAL, MockLogStore};

const WAIT: Duration = Duration::from_secs(10);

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

/// Creates an engine with one worker on a durable object store WAL, which seals on
/// `max_batch_bytes` or on request. The worker splits a round into appends of about the log
/// store's max append size.
async fn new_splitting_engine(
    env: &mut TestEnv,
    config: MitoConfig,
    max_batch_bytes: u64,
    listener: Option<EventListenerRef>,
) -> (MitoEngine, Arc<ObjectStoreLogStore>) {
    let config = MitoConfig {
        num_workers: 1,
        ..config
    };
    let wal_config = ObjectStoreWalConfig {
        max_batch_bytes: ReadableSize(max_batch_bytes),
        flush_interval: Duration::from_secs(3600),
        ..wal_config()
    };
    let log_store = ObjectStoreLogStore::try_new(
        ObjectStore::new(Memory::default()).unwrap(),
        &wal_config,
        0,
        FIXED_DIRECTORY_GENERATION,
    )
    .await
    .unwrap();
    let engine = env
        .create_engine_with_log_store_and_time(
            config,
            log_store.clone(),
            Arc::new(StdTimeProvider),
            listener,
        )
        .await;
    (engine, log_store)
}

/// Creates a mock log store that asks for an append for each request.
fn new_splitting_mock() -> Arc<MockLogStore> {
    let mut log_store = MockLogStore::default();
    log_store.max_append_bytes = Some(1);
    Arc::new(log_store)
}

/// Pauses the worker of `region_id` and queues the requests to the region, in order. Returns the
/// receivers of their results and the sender that lets the worker take them in one round.
async fn queue_round(
    engine: &MitoEngine,
    region_id: RegionId,
    requests: Vec<RegionRequest>,
) -> (
    Vec<oneshot::Receiver<crate::error::Result<AffectedRows>>>,
    oneshot::Sender<()>,
) {
    let region = engine.get_region(region_id).unwrap();
    let worker = engine.inner.workers.worker(region_id);
    let (paused, resume) = test_hooks::pause_after_round(&region);
    // A write without rows starts a round and leaves nothing behind.
    let schema = rows_schema(&CreateRequestBuilder::new().build());
    let empty = put_request(rows_of(&schema, Vec::new()), false);
    let empty = send_to_worker(engine, &region, empty).await;
    wait_paused(paused).await;
    assert_eq!(0, wait_answered(empty).await);
    let mut results = Vec::new();
    for request in requests {
        results.push(send_to_worker(engine, &region, request).await);
    }
    assert_eq!(results.len(), worker.queued_requests());
    (results, resume)
}

/// Creates a region with a memtable that takes rows as they are. Its writes never wait for a
/// conversion, so those whose appends have completed are always applied in one round.
async fn create_time_series_region(engine: &MitoEngine, region_id: RegionId) -> Vec<ColumnSchema> {
    let request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY])
        .insert_option("sst_format", "primary_key")
        .insert_option("memtable.type", "time_series")
        .build();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    schema
}

/// Sends a request on its own task, which returns the affected rows.
fn send_request(
    engine: &MitoEngine,
    region_id: RegionId,
    request: RegionRequest,
) -> JoinHandle<Result<AffectedRows, BoxedError>> {
    let engine = engine.clone();
    tokio::spawn(async move {
        let response = engine.handle_request(region_id, request).await?;
        Ok(response.affected_rows)
    })
}

fn put(
    engine: &MitoEngine,
    region_id: RegionId,
    rows: Rows,
    skip_wal: bool,
) -> JoinHandle<Result<AffectedRows, BoxedError>> {
    send_request(engine, region_id, put_request(rows, skip_wal))
}

fn put_request(rows: Rows, skip_wal: bool) -> RegionRequest {
    RegionRequest::Put(RegionPutRequest {
        skip_wal,
        rows,
        hint: None,
        partition_expr_version: None,
    })
}

/// Sends a request to the region's worker and returns once it is in the worker's channel.
async fn submit_to_worker(engine: &MitoEngine, region_id: RegionId, request: WorkerRequest) {
    let workers = &engine.inner.workers;
    workers.submit_to_worker(region_id, request).await.unwrap();
}

fn flush(engine: &MitoEngine, region_id: RegionId) -> JoinHandle<Result<AffectedRows, BoxedError>> {
    let request = RegionRequest::Flush(RegionFlushRequest::default());
    send_request(engine, region_id, request)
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

/// Waits until the store holds `n` appends.
async fn wait_parked(log_store: &ObjectStoreLogStore, n: usize) {
    tokio::time::timeout(WAIT, log_store.wait_for_parked_creates(n))
        .await
        .unwrap_or_else(|_| panic!("the worker never submitted append {n}"))
        .unwrap();
}

/// Waits until the worker pauses, and returns the number of batches it has in flight.
async fn wait_paused(paused: test_hooks::ArmedHook<usize>) -> usize {
    tokio::time::timeout(WAIT, paused)
        .await
        .expect("the worker never paused")
        .unwrap()
}

/// Writes rows `0..rows` to `region_id` with the append held, then sends the request of `send`
/// and returns once the region's worker waits for the write to handle it.
async fn write_then_send<T>(
    engine: &MitoEngine,
    log_store: &ObjectStoreLogStore,
    region_id: RegionId,
    schema: &[ColumnSchema],
    rows: usize,
    send: impl FnOnce() -> JoinHandle<T>,
) -> (JoinHandle<Result<AffectedRows, BoxedError>>, JoinHandle<T>) {
    let worker = engine.inner.workers.worker(region_id);
    let region = engine.get_region(region_id).unwrap();
    let (paused, resume) = test_hooks::pause_after_round(&region);
    log_store.hold_creates();
    let write = put_range(engine, region_id, schema, 0, rows);
    assert_eq!(1, wait_paused(paused).await);
    let request = send();
    wait_until(|| worker.queued_requests() == 1).await;
    let drain = test_hooks::drain_started(&region);
    resume.send(()).unwrap();
    wait_drain(drain).await;
    (write, request)
}

/// Waits until the worker waits for the writes in flight.
async fn wait_drain(drain: test_hooks::ArmedHook<()>) {
    tokio::time::timeout(WAIT, drain)
        .await
        .expect("the worker never waited for its writes in flight")
        .unwrap();
}

/// Sends a request to the region's worker and returns the receiver of its result.
async fn send_to_worker(
    engine: &MitoEngine,
    region: &MitoRegionRef,
    request: RegionRequest,
) -> oneshot::Receiver<crate::error::Result<AffectedRows>> {
    let (region_id, metadata) = (region.region_id, region.metadata());
    let (request, result) =
        WorkerRequest::try_from_region_request(region_id, request, Some(metadata)).unwrap();
    submit_to_worker(engine, region_id, request).await;
    result
}

/// Sends a write to `region_id` and returns the receiver of its result once the worker has
/// submitted it and has `inflight` batches in flight.
async fn submit_write(
    engine: &MitoEngine,
    region_id: RegionId,
    request: RegionRequest,
    inflight: usize,
) -> oneshot::Receiver<crate::error::Result<AffectedRows>> {
    let region = engine.get_region(region_id).unwrap();
    let (paused, resume) = test_hooks::pause_after_round(&region);
    let write = send_to_worker(engine, &region, request).await;
    assert_eq!(inflight, wait_paused(paused).await);
    resume.send(()).unwrap();
    write
}

/// Makes the next submission return a ticket that completes with what the sender sends.
fn hold_next_ticket(
    log_store: &MockLogStore,
) -> oneshot::Sender<LogStoreResult<AppendBatchResponse>> {
    let (ticket, pending) = oneshot::channel();
    *log_store.pending_ticket.lock().unwrap() = Some(pending);
    ticket
}

fn appended(region_id: RegionId, last_entry_id: u64) -> LogStoreResult<AppendBatchResponse> {
    Ok(AppendBatchResponse {
        last_entry_ids: [(region_id, last_entry_id)].into_iter().collect(),
    })
}

/// Waits until a write that may stall finishes, and returns its affected rows.
async fn wait_written(write: JoinHandle<Result<AffectedRows, BoxedError>>) -> AffectedRows {
    let result = tokio::time::timeout(WAIT, write).await;
    result.expect("the write never went on").unwrap().unwrap()
}

/// Waits until the worker answers a write that succeeds, and returns its affected rows.
async fn wait_answered(
    write: oneshot::Receiver<crate::error::Result<AffectedRows>>,
) -> AffectedRows {
    let result = tokio::time::timeout(WAIT, write).await;
    result
        .expect("the write is never answered")
        .unwrap()
        .unwrap()
}

/// Waits until a write fails with `code`.
async fn wait_refused(write: JoinHandle<Result<AffectedRows, BoxedError>>, code: StatusCode) {
    let result = tokio::time::timeout(WAIT, write).await;
    let error = result.expect("the write never failed").unwrap();
    let error = error.unwrap_err();
    assert_eq!(code, error.status_code(), "{error:?}");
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
    let (paused, resume) = test_hooks::pause_after_round(&region);
    let request = put_request(rows_of(&schema, build_rows(0, 3)), false);
    let (request, mut write) =
        WorkerRequest::try_from_region_request(region_id, request, Some(region.metadata()))
            .unwrap();
    submit_to_worker(&engine, region_id, request).await;
    assert_eq!(1, wait_paused(paused).await);
    assert!(write.try_recv().is_err());
    assert_eq!(0, count_rows(&engine, region_id).await);
    assert_eq!(0, region.version_control.committed_sequence());
    resume.send(()).unwrap();

    log_store.release_creates();
    assert_eq!(3, write.await.unwrap().unwrap());
    assert_eq!(3, count_rows(&engine, region_id).await);
    assert_eq!(3, region.version_control.committed_sequence());
}

/// The writes of a round go into several appends, in request order, and a bulk insert goes with
/// the last of them.
#[tokio::test]
async fn test_round_splits_into_appends() {
    let mut env = TestEnv::with_prefix("pipeline-splits").await;
    let row = |key, value| build_rows_for_key(key, 0, 1, value);
    let two_rows = 2 * estimated_size(row("a", 1));
    let (engine, log_store) =
        new_splitting_engine(&mut env, MitoConfig::default(), two_rows, None).await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    log_store.hold_creates();
    let mut requests = vec![RegionRequest::BulkInserts(build_bulk_insert_request(
        region_id, 3,
    ))];
    // The appends take two writes, then the large one, then two writes, and the last with the bulk insert.
    for rows in [
        row("a", 1),
        row("c", 1),
        build_rows_for_key("b", 0, 5, 0),
        row("c", 2),
        row("a", 2),
        row("a", 3),
    ] {
        requests.push(put_request(rows_of(&schema, rows), false));
    }
    let (mut writes, start) = queue_round(&engine, region_id, requests).await;
    let (paused, resume) = test_hooks::pause_after_round(&region);
    start.send(()).unwrap();
    assert_eq!(4, wait_paused(paused).await);
    for write in &mut writes {
        assert_eq!(TryRecvError::Empty, write.try_recv().unwrap_err());
    }
    assert_eq!(0, count_rows(&engine, region_id).await);
    resume.send(()).unwrap();

    log_store.release_creates();
    log_store.seal_open_batch().await.unwrap();
    for (write, rows) in writes.into_iter().zip([3, 1, 1, 5, 1, 1, 1]) {
        assert_eq!(rows, wait_answered(write).await);
    }
    assert_eq!(13, region.version_control.committed_sequence());
    let expected = scan_rows(&engine, region_id).await;
    // The later write of a key wins.
    assert!(expected.contains("| a     | 3.0     |"), "{expected}");
    assert!(expected.contains("| c     | 2.0     |"), "{expected}");
    // An append has one entry of the region.
    let entry_ids = stored_entry_ids(&log_store, region_id).await;
    assert_eq!(4, entry_ids.len());
    assert_eq!(entry_ids.last().copied(), Some(last_entry_id(&region)));
    reopen_region(&engine, region_id, table_dir, true, wal_options()).await;
    assert_eq!(expected, scan_rows(&engine, region_id).await);
}

/// A part of a round stays below the batch size of the WAL, so it waits in the open batch until the
/// next part joins and fills it. The last part waits there for a later seal.
#[tokio::test]
async fn test_two_parts_of_a_round_share_an_object() {
    let mut env = TestEnv::with_prefix("pipeline-shared-object").await;
    // Every row has the same size.
    let rows = |i: usize| build_rows_for_key("a", 1000 + i * 100, 1100 + i * 100, 1);
    let max_batch_bytes = estimated_size(rows(0)) * 5 / 2;
    let (engine, log_store) =
        new_splitting_engine(&mut env, MitoConfig::default(), max_batch_bytes, None).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    log_store.hold_creates();
    let requests = (0..9)
        .map(|i| put_request(rows_of(&schema, rows(i)), false))
        .collect();
    let (mut writes, start) = queue_round(&engine, region_id, requests).await;
    let (paused, resume) = test_hooks::pause_after_round(&region);
    start.send(()).unwrap();
    // Four appends of two writes and one of a single write.
    assert_eq!(5, wait_paused(paused).await);
    resume.send(()).unwrap();
    // The two objects upload at the same time.
    wait_parked(&log_store, 2).await;

    log_store.release_creates();
    let mut last = writes.pop().unwrap();
    for write in writes {
        assert_eq!(100, wait_answered(write).await);
    }
    // An append has one entry of the region, whose id starts with the sequence of its object.
    let entry_ids = stored_entry_ids(&log_store, region_id).await;
    let objects = entry_ids.iter().map(|id| id >> 20).collect::<Vec<_>>();
    let first = objects[0];
    assert_eq!(vec![first, first, first + 1, first + 1], objects);
    assert_eq!(TryRecvError::Empty, last.try_recv().unwrap_err());
    log_store.seal_open_batch().await.unwrap();
    assert_eq!(100, wait_answered(last).await);
    assert_eq!(5, stored_entry_ids(&log_store, region_id).await.len());
    assert_eq!(900, count_rows(&engine, region_id).await);
}

/// Stalled writes of a region are split into appends too.
#[tokio::test]
async fn test_stalled_writes_split_into_appends() {
    let mut env = TestEnv::with_prefix("pipeline-splits-stalled").await;
    let listener = Arc::new(FlushCancellationListener::default());
    let config = MitoConfig {
        global_write_buffer_size: ReadableSize::mb(1),
        global_write_buffer_reject_size: ReadableSize::gb(1),
        ..Default::default()
    };
    let (engine, log_store) =
        new_splitting_engine(&mut env, config, 1, Some(listener.clone())).await;
    let (region_id, filler) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let (_, schema) = create_region(&engine, region_id).await;
    create_region(&engine, filler).await;
    let rows = rows_of(&schema, build_rows(0, 40_000));
    put(&engine, filler, rows, true).await.unwrap().unwrap();
    // The first write that stalls also starts a flush of the filler, which waits until all of
    // them have stalled.
    let mut writes = Vec::new();
    for i in 0..3 {
        writes.push(put_range(&engine, region_id, &schema, i, i + 1));
        wait_until(|| engine.stalling_count(region_id) == i as i64 + 1).await;
    }
    listener.wait_flush_started().await;
    listener.resume_flush();

    for write in writes {
        assert_eq!(1, wait_written(write).await);
    }
    assert_eq!(3, count_rows(&engine, region_id).await);
    assert_eq!(3, stored_entry_ids(&log_store, region_id).await.len());
}

/// The writes of a failed append fail, and a later append of the round that succeeds still
/// applies.
#[tokio::test]
async fn test_failed_append_of_a_split_round() {
    let mut env = TestEnv::with_prefix("pipeline-split-fails").await;
    let log_store = new_splitting_mock();
    let engine = env
        .create_engine_with_log_store(MitoConfig::default(), log_store.clone())
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    let requests = (0..2)
        .map(|i| put_request(rows_of(&schema, build_rows(i, i + 1)), false))
        .collect();
    let (mut writes, start) = queue_round(&engine, region_id, requests).await;
    // The first ticket completes before the second is issued.
    let ticket = hold_next_ticket(&log_store);
    ticket.send(IllegalStateSnafu {}.fail()).unwrap();
    start.send(()).unwrap();
    assert_eq!(1, wait_answered(writes.pop().unwrap()).await);
    writes.pop().unwrap().await.unwrap().unwrap_err();
    let rows = scan_rows(&engine, region_id).await;
    assert_eq!(1, count_rows(&engine, region_id).await, "{rows}");
    assert!(rows.contains("| 1     |"), "{rows}");
    assert_eq!(2, region.version_control.committed_sequence());
    assert_eq!(2, last_entry_id(&region));
}

/// ALTER waits for every preceding append in the round. A later write waits for ALTER.
#[rstest::rstest]
#[case::between_writes(1)]
#[case::after_both_writes(2)]
#[tokio::test]
async fn test_alter_waits_for_preceding_appends(#[case] writes_before_alter: usize) {
    let mut env = TestEnv::with_prefix("pipeline-split-alter").await;
    let (engine, log_store) = new_splitting_engine(&mut env, MitoConfig::default(), 1, None).await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    log_store.hold_creates();
    let put = |i| put_request(rows_of(&schema, build_rows(i, i + 1)), false);
    let mut requests = vec![put(0), put(1)];
    requests.insert(writes_before_alter, add_tag_request());
    let (mut results, start) = queue_round(&engine, region_id, requests).await;
    let drain = test_hooks::drain_started(&region);
    start.send(()).unwrap();
    wait_drain(drain).await;
    // Only writes before ALTER are in flight under the old schema.
    wait_parked(&log_store, writes_before_alter).await;
    let bytes = (0..writes_before_alter)
        .map(|i| estimated_size(build_rows(i, i + 1)) as usize)
        .sum::<usize>();
    assert_eq!(bytes, region.region_stats.inflight_write_bytes());
    assert_eq!(3, region.metadata().column_metadatas.len());
    for result in &mut results {
        assert_eq!(TryRecvError::Empty, result.try_recv().unwrap_err());
    }

    log_store.release_creates();
    let mut expected_rows = [1, 1, 1];
    expected_rows[writes_before_alter] = 0;
    for (result, rows) in results.into_iter().zip(expected_rows) {
        assert_eq!(rows, wait_answered(result).await);
    }
    let expected = "\
+-------+-------+---------+---------------------+
| tag_1 | tag_0 | field_0 | ts                  |
+-------+-------+---------+---------------------+
|       | 0     | 0.0     | 1970-01-01T00:00:00 |
|       | 1     | 1.0     | 1970-01-01T00:00:01 |
+-------+-------+---------+---------------------+";
    assert_eq!(expected, scan_rows(&engine, region_id).await);
    reopen_region(&engine, region_id, table_dir, true, wal_options()).await;
    assert_eq!(expected, scan_rows(&engine, region_id).await);
}

/// The worker takes the writes as one batch, so they convert into one part.
#[tokio::test]
async fn test_small_writes_converted_together_keep_the_last_value() {
    let mut env = TestEnv::with_prefix("pipeline-small-writes").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let worker = engine.inner.workers.worker(region_id);

    let put_row = |key, value| {
        put_request(
            rows_of(&schema, build_rows_for_key(key, 7, 8, value)),
            false,
        )
    };
    let mut keys = schema.clone();
    keys.retain(|column| column.semantic_type != SemanticType::Field as i32);
    let delete_rows = |key, start, end| {
        RegionRequest::Delete(RegionDeleteRequest {
            rows: rows_of(&keys, build_delete_rows_for_key(key, start, end)),
            hint: None,
            partition_expr_version: None,
        })
    };
    let delete_row = |key| delete_rows(key, 7, 8);
    let num_filler_rows = UNORDERED_PART_THRESHOLD - 1;
    let requests = [
        put_row("a", 1),
        put_row("b", 2),
        put_row("a", 3),
        put_row("b", 4),
        delete_row("a"),
        put_row("a", 5),
        put_row("c", 6),
        delete_row("c"),
        // Deletes nothing. With its rows the shared part has too many for the memtable to buffer.
        delete_rows("d", 1000, 1000 + num_filler_rows),
    ];
    log_store.hold_creates();
    let (paused, resume) = test_hooks::pause_after_round(&region);
    let mut writes = vec![put_range(&engine, region_id, &schema, 0, 1)];
    assert_eq!(1, wait_paused(paused).await);
    for (i, request) in requests.into_iter().enumerate() {
        writes.push(send_request(&engine, region_id, request));
        wait_until(|| worker.queued_requests() == i + 1).await;
    }
    let (paused, resume_second) = test_hooks::pause_after_round(&region);
    resume.send(()).unwrap();
    assert_eq!(2, wait_paused(paused).await);
    resume_second.send(()).unwrap();
    log_store.release_creates();
    let filler = writes.pop().unwrap();
    for write in writes {
        assert_eq!(1, wait_written(write).await);
    }
    assert_eq!(num_filler_rows, wait_written(filler).await);

    let committed_sequence = region.version_control.committed_sequence();
    assert_eq!(9 + num_filler_rows as u64, committed_sequence);
    // The memtable buffers the first write and has the shared part. It would buffer all writes if
    // each had its own part.
    let memtables = region.version().memtables.list_memtables();
    let num_ranges = memtables.iter().map(|memtable| memtable.stats().num_ranges);
    assert_eq!(vec![2], num_ranges.collect::<Vec<_>>());
    let table = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 0     | 0.0     | 1970-01-01T00:00:00 |
| a     | 5.0     | 1970-01-01T00:00:07 |
| b     | 4.0     | 1970-01-01T00:00:07 |
+-------+---------+---------------------+";
    let expected = sorted_lines(table);
    let written = scan_rows(&engine, region_id).await;
    assert_eq!(expected, sorted_lines(&written));
    reopen_region(&engine, region_id, table_dir, true, wal_options()).await;
    let replayed = scan_rows(&engine, region_id).await;
    assert_eq!(expected, sorted_lines(&replayed));
}

/// A scan picks the last row of a file before the merge only if nothing may delete it. After a
/// converted delete of that row it must return the older one.
#[tokio::test]
async fn test_last_row_after_a_converted_delete() {
    const DAY: usize = 86_400;
    for is_shared in [false, true] {
        let mut env = TestEnv::with_prefix("pipeline-converted-delete").await;
        let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
        let region_id = RegionId::new(1, 1);
        let (_, schema) = create_region(&engine, region_id).await;
        let region = engine.get_region(region_id).unwrap();
        let put_key = |key, start, end| rows_of(&schema, build_rows_for_key(key, start, end, 1));
        put_rows(&engine, region_id, put_key("a", 1, 3)).await;
        put_rows(&engine, region_id, put_key("b", DAY + 1, DAY + 3)).await;
        flush_region(&engine, region_id, None).await;

        let mut keys = schema.clone();
        keys.retain(|column| column.semantic_type != SemanticType::Field as i32);
        let delete = |rows| {
            RegionRequest::Delete(RegionDeleteRequest {
                rows: rows_of(&keys, rows),
                hint: None,
                partition_expr_version: None,
            })
        };
        let delete_b = build_delete_rows_for_key("b", DAY + 2, DAY + 3);
        let (requests, num_rows, expected) = if is_shared {
            // The delete is neither the first nor the last write of the shared part.
            let put = |key| put_request(put_key(key, DAY + 2, DAY + 3), false);
            let expected = vec![
                "| a     | 2.0     | 1970-01-01T00:00:02 |",
                "| b     | 1.0     | 1970-01-02T00:00:01 |",
                "| c     | 1.0     | 1970-01-02T00:00:02 |",
                "| d     | 1.0     | 1970-01-02T00:00:02 |",
            ];
            (vec![put("c"), delete(delete_b), put("d")], 1, expected)
        } else {
            // The rows of the delete go to two time partitions.
            let rows = [build_delete_rows_for_key("a", 2, 3), delete_b].concat();
            let expected = vec![
                "| a     | 1.0     | 1970-01-01T00:00:01 |",
                "| b     | 1.0     | 1970-01-02T00:00:01 |",
            ];
            (vec![delete(rows)], 2, expected)
        };

        log_store.hold_creates();
        let mut barrier = arm_conversion_barrier(region_id, region.version_control.clone());
        // The worker takes the requests as one batch.
        let (writes, resume) = queue_round(&engine, region_id, requests).await;
        resume.send(()).unwrap();
        wait_conversion(&mut barrier).await;
        barrier.release();
        log_store.release_creates();
        for write in writes {
            assert_eq!(num_rows, wait_answered(write).await);
        }

        let table = scan_last_row(&engine, region_id, Vec::new()).await;
        let last_rows = table.lines().filter(|line| line.contains("1970"));
        let last_rows = last_rows.collect::<Vec<_>>();
        assert_eq!(expected, last_rows, "is_shared: {is_shared}");
    }
}

/// The rows still go to the memtable, but the client must not take the write as done.
#[tokio::test]
async fn test_lease_expires_while_a_converted_write_is_in_flight() {
    let mut env = TestEnv::with_prefix("pipeline-lease-expires").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    engine.require_write_lease();
    let now = Instant::now();
    let deadline = now + WAIT;
    engine.freeze_lease_clock(now);
    engine
        .set_region_role_with_lease(region_id, RegionRole::Leader, now, deadline, None)
        .unwrap();

    log_store.hold_creates();
    let mut barrier = arm_conversion_barrier(region_id, region.version_control.clone());
    let (paused, resume) = test_hooks::pause_after_round(&region);
    let write = put_range(&engine, region_id, &schema, 0, 3);
    assert_eq!(1, wait_paused(paused).await);
    wait_conversion(&mut barrier).await;
    barrier.release();
    engine.freeze_lease_clock(deadline);
    resume.send(()).unwrap();
    log_store.release_creates();

    wait_refused(write, StatusCode::RegionNotReady).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
}

/// In the `enqueued` mode the append completes before the write is in flight, so the worker applies
/// the write in the call that submits it.
#[tokio::test]
async fn test_enqueued_write_waits_for_no_conversion() {
    let mut env = TestEnv::with_prefix("pipeline-enqueued").await;
    let config = MitoConfig {
        num_workers: 1,
        ..Default::default()
    };
    let wal_config = ObjectStoreWalConfig {
        ack_mode: AckMode::Enqueued,
        ..wal_config()
    };
    let (engine, _log_store) = env
        .create_engine_with_object_store_wal(config, &wal_config)
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let barrier = arm_conversion_barrier(region_id, region.version_control.clone());

    let request = put_request(rows_of(&schema, build_rows(0, 3)), false);
    let write = submit_write(&engine, region_id, request, 0).await;
    assert_eq!(3, wait_answered(write).await);
    assert!(!barrier.is_reached());
    assert_eq!(3, count_rows(&engine, region_id).await);
}

/// Waits until a conversion of the region pauses.
async fn wait_conversion(barrier: &mut WriteBarrier) {
    tokio::time::timeout(WAIT, barrier.wait_until_reached())
        .await
        .expect("no conversion started")
}

/// Four writes convert at a time. The next one starts once the worker has applied a write, or
/// has handled a round, while its own append is still pending.
#[tokio::test]
async fn test_free_conversion_slots_go_to_waiting_writes() {
    for applies_front in [true, false] {
        let mut env = TestEnv::with_prefix("pipeline-conversion-slots").await;
        let log_store = Arc::new(MockLogStore::default());
        let config = MitoConfig {
            num_workers: 1,
            ..Default::default()
        };
        let engine = env
            .create_engine_with_log_store(config, log_store.clone())
            .await;
        let [first, fourth, last] = [1, 2, 3].map(|number| RegionId::new(1, number));
        let (_, schema) = create_region(&engine, first).await;
        create_region(&engine, fourth).await;
        create_region(&engine, last).await;
        let [mut converting, mut converting_fourth, mut waiting] =
            [first, fourth, last].map(|region_id| {
                let region = engine.get_region(region_id).unwrap();
                arm_conversion_barrier(region_id, region.version_control.clone())
            });

        let put = |start, end| put_request(rows_of(&schema, build_rows(start, end)), false);
        let (mut tickets, mut writes) = (Vec::new(), Vec::new());
        let regions = [first, first, first, fourth, last];
        for (i, region_id) in regions.into_iter().enumerate() {
            tickets.push((region_id, hold_next_ticket(&log_store)));
            writes.push(submit_write(&engine, region_id, put(i, i + 1), i + 1).await);
        }
        wait_conversion(&mut converting).await;
        wait_conversion(&mut converting_fourth).await;
        // A round without a free slot starts nothing.
        submit_write(&engine, first, put(0, 0), 5).await;
        let mut tickets = tickets.into_iter();
        if applies_front {
            let (region_id, ticket) = tickets.next().unwrap();
            ticket.send(appended(region_id, 1)).unwrap();
        }
        assert!(!waiting.is_reached());

        converting.release();
        converting_fourth.release();
        if applies_front {
            assert_eq!(1, wait_answered(writes.remove(0)).await);
        } else {
            // Nothing tells the worker that a conversion ended, so it takes a round to see it.
            let rounds = async {
                while !waiting.is_reached() {
                    submit_write(&engine, first, put(0, 0), 5).await;
                }
            };
            tokio::time::timeout(WAIT, rounds).await.unwrap();
        }
        wait_conversion(&mut waiting).await;
        waiting.release();
        for write in &mut writes {
            assert_eq!(Some(TryRecvError::Empty), write.try_recv().err());
        }
        assert_eq!(0, count_rows(&engine, last).await);

        for (i, (region_id, ticket)) in tickets.enumerate() {
            ticket.send(appended(region_id, i as u64 + 2)).unwrap();
        }
        for write in writes {
            assert_eq!(1, wait_answered(write).await);
        }
        assert_eq!(3, count_rows(&engine, first).await);
        assert_eq!(1, count_rows(&engine, fourth).await);
        assert_eq!(1, count_rows(&engine, last).await);
    }
}

/// The append completes first, so the worker waits for the conversion before it changes the
/// region.
#[tokio::test]
async fn test_region_changes_wait_for_a_running_conversion() {
    let mut env = TestEnv::with_prefix("pipeline-converting").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let add_column = RegionAlterRequest {
        kind: AlterKind::AddColumns {
            columns: vec![AddColumn {
                column_metadata: ColumnMetadata {
                    column_schema: DtColumnSchema::new(
                        "field_1",
                        ConcreteDataType::float64_datatype(),
                        true,
                    ),
                    semantic_type: SemanticType::Field,
                    column_id: 3,
                },
                location: None,
            }],
        },
    };
    let requests = [
        RegionRequest::Close(RegionCloseRequest::default()),
        RegionRequest::Drop(RegionDropRequest {
            fast_path: false,
            force: false,
            partial_drop: false,
        }),
        RegionRequest::Alter(add_column),
        RegionRequest::Truncate(RegionTruncateRequest::All),
    ]
    .map(Some)
    .into_iter()
    .chain([None]);
    for (i, request) in requests.enumerate() {
        let region_id = RegionId::new(1, i as u32);
        let (_, schema) = create_region(&engine, region_id).await;
        let region = engine.get_region(region_id).unwrap();
        let mut barrier = arm_conversion_barrier(region_id, region.version_control.clone());
        let (write, change) = write_then_send(&engine, &log_store, region_id, &schema, 3, || {
            if let Some(request) = request {
                return send_request(&engine, region_id, request);
            }
            let engine = engine.clone();
            tokio::spawn(async move {
                let state = SettableRegionRoleState::Follower;
                engine
                    .set_region_role_state_gracefully(region_id, state)
                    .await
                    .map(|_| 0)
            })
        })
        .await;
        wait_conversion(&mut barrier).await;
        log_store.release_creates();
        wait_until_stored(&log_store, region_id).await;
        assert!(!write.is_finished(), "request {i}");
        assert!(!change.is_finished(), "request {i}");
        assert!(region.version().memtables.is_empty(), "request {i}");
        assert_eq!(0, region.version_control.committed_sequence());

        barrier.release();
        assert_eq!(3, wait_written(write).await, "request {i}");
        wait_written(change).await;
        assert_eq!(3, region.version_control.committed_sequence());
        match i {
            0 | 1 => assert!(engine.get_region(region_id).is_none()),
            2 | 4 => assert_eq!(3, count_rows(&engine, region_id).await),
            _ => assert_eq!(0, count_rows(&engine, region_id).await),
        }
    }
}

/// Waits until the store has the append of the region.
async fn wait_until_stored(log_store: &ObjectStoreLogStore, region_id: RegionId) {
    let stored = async {
        while stored_entry_ids(log_store, region_id).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(WAIT, stored).await.unwrap();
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
    wait_parked(&log_store, 1).await;
    // The worker submits the second write while the first is in flight, so the store seals
    // and creates a second object.
    let write_b = put_range(&engine, b, &schema, 0, 2);
    wait_parked(&log_store, 2).await;
    assert!(!write_a.is_finished());
    assert!(!write_b.is_finished());
    assert_eq!(0, count_rows(&engine, b).await);

    log_store.release_creates();
    assert_eq!(3, write_a.await.unwrap().unwrap());
    assert_eq!(2, write_b.await.unwrap().unwrap());
    assert_eq!(2, count_rows(&engine, b).await);
}

/// A failed append fails its own write, and a skip-WAL write behind it still applies.
#[tokio::test]
async fn test_failed_append_fails_its_write() {
    let mut env = TestEnv::with_prefix("pipeline-append-fails").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema) = create_region(&engine, region_id).await;
    let other = RegionId::new(1, 2);
    create_region(&engine, other).await;
    let region = engine.get_region(region_id).unwrap();

    log_store.hold_creates();
    let write_a = put_range(&engine, region_id, &schema, 0, 3);
    wait_parked(&log_store, 1).await;
    let write_b = put_range(&engine, region_id, &schema, 3, 5);
    wait_parked(&log_store, 2).await;
    let (paused, resume) = test_hooks::pause_after_round(&engine.get_region(other).unwrap());
    let skipped = put(&engine, other, rows_of(&schema, build_rows(0, 1)), true);
    assert_eq!(3, wait_paused(paused).await);
    resume.send(()).unwrap();
    log_store.fail_creates();
    log_store.release_creates();
    write_a.await.unwrap().unwrap_err();
    write_b.await.unwrap().unwrap_err();
    assert_eq!(1, wait_written(skipped).await);
    assert_eq!(1, count_rows(&engine, other).await);
    assert_eq!(0, count_rows(&engine, region_id).await);
    assert_eq!(0, region.version_control.committed_sequence());
    assert_eq!(0, last_entry_id(&region));

    log_store.allow_creates();
    assert_eq!(
        1,
        wait_written(put_range(&engine, region_id, &schema, 5, 6)).await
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
    wait_parked(&log_store, 1).await;
    let second = put(
        &engine,
        region_id,
        rows_of(&schema, build_rows_for_key("a", 0, 1, 2)),
        false,
    );
    wait_parked(&log_store, 2).await;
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

/// A write prepared while a skip-WAL write waits behind a write in flight takes later sequences.
#[tokio::test]
async fn test_skip_wal_write_behind_inflight_write() {
    let mut env = TestEnv::with_prefix("pipeline-skip-wal").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    let submit = |rows, skip_wal| {
        let paused = test_hooks::pause_after_round(&region);
        (
            paused,
            put(&engine, region_id, rows_of(&schema, rows), skip_wal),
        )
    };
    log_store.hold_creates();
    let mut writes = Vec::new();
    for (inflight, rows, skip_wal) in [
        (1, build_rows(0, 3), false),
        (2, build_rows_for_key("a", 0, 1, 1), true),
        (3, build_rows_for_key("a", 0, 1, 2), false),
        // A trailing skip-WAL write publishes the entry id the logged write before it published.
        (4, build_rows_for_key("b", 0, 1, 1), true),
    ] {
        let ((paused, resume), write) = submit(rows, skip_wal);
        assert_eq!(inflight, wait_paused(paused).await);
        resume.send(()).unwrap();
        writes.push(write);
    }
    // A write without rows is answered at once and adds nothing in flight.
    for skip_wal in [true, false] {
        let ((paused, resume), empty) = submit(Vec::new(), skip_wal);
        assert_eq!(4, wait_paused(paused).await);
        resume.send(()).unwrap();
        assert_eq!(0, wait_written(empty).await);
    }

    log_store.release_creates();
    for write in writes {
        write.await.unwrap().unwrap();
    }
    assert_eq!(6, region.version_control.committed_sequence());
    let rows = scan_rows(&engine, region_id).await;
    assert!(rows.contains("| a     | 2.0     |"), "{rows}");
    let entry_ids = stored_entry_ids(&log_store, region_id).await;
    assert_eq!(entry_ids.last().copied(), Some(last_entry_id(&region)));
}

/// Writes of a region whose appends have completed go to the memtable together, and count toward
/// the write buffer until all their rows are there.
#[tokio::test]
async fn test_completed_writes_share_a_memtable_write() {
    let mut env = TestEnv::with_prefix("pipeline-shared-apply").await;
    let log_store = Arc::new(MockLogStore::default());
    let engine = env
        .create_engine_with_log_store(MitoConfig::default(), log_store.clone())
        .await;
    let region_id = RegionId::new(1, 1);
    let schema = create_time_series_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    let put = |rows| put_request(rows_of(&schema, rows), false);
    let requests = [
        RegionRequest::BulkInserts(build_bulk_insert_request(region_id, 3)),
        put(build_rows_for_key("a", 0, 1, 1)),
        put(build_rows_for_key("a", 0, 1, 2)),
        put(build_rows(10, 12)),
    ];
    let (mut tickets, mut writes) = (Vec::new(), Vec::new());
    for (i, request) in requests.into_iter().enumerate() {
        tickets.push(hold_next_ticket(&log_store));
        writes.push(submit_write(&engine, region_id, request, i + 1).await);
    }
    let size = region.region_stats.inflight_write_bytes();
    let write_wal = WRITE_STAGE_ELAPSED.with_label_values(&["write_wal"]);
    let wal_writes = write_wal.get_sample_count();
    let (rounds, batches) = applied();
    let mut barrier = arm_bulk_install_barrier(region_id, region.version_control.clone());

    // The worker waits for the first append, which completes last.
    for (i, ticket) in tickets.into_iter().enumerate().rev() {
        ticket.send(appended(region_id, i as u64 + 1)).unwrap();
    }
    tokio::time::timeout(WAIT, barrier.wait_until_reached())
        .await
        .expect("the worker never reached the bulk insert");
    // A memtable write installs the bulk inserts last.
    assert_eq!(4, region.version().memtables.num_rows());
    for write in &mut writes {
        assert_eq!(Some(TryRecvError::Empty), write.try_recv().err());
    }
    assert_eq!(size, region.region_stats.inflight_write_bytes());
    assert_eq!(0, region.version_control.committed_sequence());
    assert_eq!(0, last_entry_id(&region));
    barrier.release();

    for (affected_rows, write) in [3, 1, 1, 2].into_iter().zip(writes) {
        assert_eq!(affected_rows, wait_answered(write).await);
    }
    assert_eq!((rounds + 1, batches + 4.0), applied());
    assert_eq!(wal_writes + 4, write_wal.get_sample_count());
    assert_eq!(7, region.version_control.committed_sequence());
    assert_eq!(4, last_entry_id(&region));
    let rows = scan_rows(&engine, region_id).await;
    assert!(rows.contains("| a     | 2.0     |"), "{rows}");
    assert_eq!(6, count_rows(&engine, region_id).await);
}

/// In a round, the region with most of the load keeps several parts to convert in parallel, and the
/// one with little load merges its writes.
#[tokio::test]
async fn test_small_writes_share_parts_by_load() {
    let mut env = TestEnv::with_prefix("pipeline-load").await;
    let config = MitoConfig {
        num_workers: 1,
        ..Default::default()
    };
    let log_store = Arc::new(MockLogStore::default());
    let engine = env.create_engine_with_log_store(config, log_store).await;
    let (busy, light) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let mut memtables = Vec::new();
    let mut schema = Vec::new();
    for region_id in [busy, light] {
        (_, schema) = create_region(&engine, region_id).await;
        let region = engine.get_region(region_id).unwrap();
        let version = region.version();
        let memtable = Arc::new(EmptyMemtable::new(0).fail_first_bulk_write());
        region.version_control.alter_schema_and_format(
            version.metadata.clone(),
            version.options.clone(),
            Arc::new(SingleMemtableBuilder(memtable.clone())),
        );
        memtables.push(memtable);
    }

    let put = |num_rows| put_request(rows_of(&schema, build_rows(0, num_rows)), false);
    let requests = (0..8).map(|_| put(50)).collect();
    let (mut writes, start) = queue_round(&engine, busy, requests).await;
    let region = engine.get_region(light).unwrap();
    for _ in 0..8 {
        writes.push(send_to_worker(&engine, &region, put(1)).await);
    }
    start.send(()).unwrap();
    for write in writes {
        // The memtables refuse their first part.
        let _ = tokio::time::timeout(WAIT, write).await.unwrap().unwrap();
    }
    let num_parts = memtables
        .iter()
        .map(|memtable| memtable.bulk_writes().len());
    assert_eq!(vec![4, 1], num_parts.collect::<Vec<_>>());
}

/// Writes whose appends have completed are applied up to the first incomplete one. A failed
/// append fails only the writes submitted with it, and a WAL entry that can't be built only those
/// of its region. The region's last entry id never goes back.
#[tokio::test]
async fn test_completed_writes_keep_their_own_results() {
    let mut env = TestEnv::with_prefix("pipeline-own-results").await;
    let (region_id, failing) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let mut log_store = MockLogStore::default();
    log_store.failing_region = Some(failing);
    let log_store = Arc::new(log_store);
    let config = MitoConfig {
        num_workers: 1,
        ..Default::default()
    };
    let engine = env
        .create_engine_with_log_store(config, log_store.clone())
        .await;
    let schema = create_time_series_region(&engine, region_id).await;
    create_time_series_region(&engine, failing).await;
    let region = engine.get_region(region_id).unwrap();

    let (mut tickets, mut writes) = (Vec::new(), Vec::new());
    for (i, (region_id, skip_wal)) in [
        (region_id, false),
        // The append of this write fails.
        (region_id, false),
        (failing, true),
        // The log store refuses to build the WAL entry of this write.
        (failing, false),
        (region_id, false),
        (region_id, true),
        // The append of this write completes after all others.
        (region_id, false),
        (region_id, false),
    ]
    .into_iter()
    .enumerate()
    {
        if region_id != failing && !skip_wal {
            tickets.push(hold_next_ticket(&log_store));
        }
        let request = put_request(rows_of(&schema, build_rows(i, i + 1)), skip_wal);
        writes.push(submit_write(&engine, region_id, request, i + 1).await);
    }
    let [first, failed, second, incomplete, last] = tickets.try_into().unwrap();
    let (rounds, batches) = applied();
    let put_rows = WRITE_ROWS_TOTAL.with_label_values(&["put"]);
    let rows = put_rows.get();
    last.send(appended(region_id, 4)).unwrap();
    second.send(appended(region_id, 2)).unwrap();
    failed.send(IllegalStateSnafu {}.fail()).unwrap();
    first.send(appended(region_id, 1)).unwrap();

    let mut behind = writes.split_off(6);
    for (i, write) in writes.into_iter().enumerate() {
        let result = tokio::time::timeout(WAIT, write).await;
        let result = result.expect("a completed write is never answered");
        assert_eq!(i != 1 && i != 3, result.unwrap().is_ok(), "write {i}");
    }
    assert_eq!((rounds + 1, batches + 4.0), applied());
    for write in &mut behind {
        assert_eq!(Some(TryRecvError::Empty), write.try_recv().err());
    }
    assert_eq!(3, count_rows(&engine, region_id).await);
    assert_eq!(1, count_rows(&engine, failing).await);
    assert_eq!(2, last_entry_id(&region));
    let size = 2 * estimated_size(build_rows(6, 7)) as usize;
    wait_until(|| region.region_stats.inflight_write_bytes() == size).await;
    assert_eq!(rows + 4, put_rows.get());

    incomplete.send(appended(region_id, 3)).unwrap();
    for write in behind {
        assert_eq!(1, wait_answered(write).await);
    }
    assert_eq!(5, count_rows(&engine, region_id).await);
    assert_eq!(4, last_entry_id(&region));

    // A round without a write to apply.
    let applied_before = applied();
    let request = put_request(rows_of(&schema, build_rows(8, 9)), false);
    let refused = submit_write(&engine, failing, request, 0).await;
    let refused = tokio::time::timeout(WAIT, refused).await;
    assert!(
        refused
            .expect("the write is never answered")
            .unwrap()
            .is_err()
    );
    assert_eq!(applied_before, applied());

    // Writes to two regions submitted together are one batch.
    let skip_wal_put = |i| put_request(rows_of(&schema, build_rows(i, i + 1)), true);
    let (paused, resume) = test_hooks::pause_after_round(&region);
    let before = send_to_worker(&engine, &region, skip_wal_put(9)).await;
    assert_eq!(0, wait_paused(paused).await);
    let (rounds, batches) = applied();
    let failing_region = engine.get_region(failing).unwrap();
    let first = send_to_worker(&engine, &region, skip_wal_put(10)).await;
    let second = send_to_worker(&engine, &failing_region, skip_wal_put(11)).await;
    resume.send(()).unwrap();
    for write in [before, first, second] {
        assert_eq!(1, wait_answered(write).await);
    }
    assert_eq!((rounds + 1, batches + 1.0), applied());
}

/// Returns the number of rounds that applied writes and the number of batches they applied.
fn applied() -> (u64, f64) {
    (
        WRITE_APPLY_BATCHES.get_sample_count(),
        WRITE_APPLY_BATCHES.get_sample_sum(),
    )
}

/// Returns the size by which the write buffer accounts for a write of `rows`.
fn estimated_size(rows: Vec<Row>) -> u64 {
    let schema = rows_schema(&CreateRequestBuilder::new().build());
    let request = WriteRequest::new(
        RegionId::new(1, 1),
        OpType::Put,
        rows_of(&schema, rows),
        None,
    );
    request.unwrap().estimated_size() as u64
}

/// Writes in flight in every worker, rows or bulk inserts, count toward the engine's write
/// buffer rejection.
#[tokio::test]
async fn test_inflight_writes_of_all_workers_reject_writes() {
    let mut env = TestEnv::with_prefix("pipeline-reject-engine").await;
    let size = estimated_size(build_rows(0, 50));
    let config = MitoConfig {
        num_workers: 2,
        global_write_buffer_size: ReadableSize(size / 2),
        global_write_buffer_reject_size: ReadableSize(size + 1),
        ..Default::default()
    };
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(config, &wal_config())
        .await;
    // `a` and `c` share a worker; `b` runs on the other one.
    let (a, b, c) = (
        RegionId::new(1, 1),
        RegionId::new(1, 2),
        RegionId::new(1, 3),
    );
    let (_, schema) = create_region(&engine, a).await;
    create_region(&engine, b).await;
    create_region(&engine, c).await;

    log_store.hold_creates();
    let (paused, resume) = test_hooks::pause_after_round(&engine.get_region(a).unwrap());
    let write_a = put_range(&engine, a, &schema, 0, 50);
    assert_eq!(1, wait_paused(paused).await);
    resume.send(()).unwrap();
    let (paused, resume) = test_hooks::pause_after_round(&engine.get_region(b).unwrap());
    let request = RegionRequest::BulkInserts(build_bulk_insert_request(b, 50));
    let write_b = send_request(&engine, b, request);
    assert_eq!(1, wait_paused(paused).await);
    let rejected = put_range(&engine, c, &schema, 0, 50);
    wait_refused(rejected, StatusCode::StorageUnavailable).await;
    resume.send(()).unwrap();

    log_store.release_creates();
    write_a.await.unwrap().unwrap();
    write_b.await.unwrap().unwrap();
    assert_eq!(50, count_rows(&engine, b).await);
    for region_id in [a, b] {
        flush(&engine, region_id).await.unwrap().unwrap();
    }
    assert_eq!(
        50,
        wait_written(put_range(&engine, c, &schema, 0, 50)).await
    );
}

/// A write in flight counts only the requests it took toward the write buffer rejection.
#[tokio::test]
async fn test_inflight_write_counts_only_requests_it_took() {
    let mut env = TestEnv::with_prefix("pipeline-reject-taken").await;
    let big = build_rows(0, 1000);
    let size = estimated_size(big.clone());
    let config = MitoConfig {
        global_write_buffer_size: ReadableSize(size / 2),
        global_write_buffer_reject_size: ReadableSize(size),
        ..Default::default()
    };
    let (engine, log_store) = new_engine(&mut env, config).await;
    let (region_id, missing) = (RegionId::new(1, 1), RegionId::new(1, 9));
    let (_, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let worker = engine.inner.workers.worker(region_id);

    let (paused, resume) = test_hooks::pause_after_round(&region);
    log_store.hold_creates();
    let first = put_range(&engine, region_id, &schema, 0, 1);
    assert_eq!(1, wait_paused(paused).await);
    wait_parked(&log_store, 1).await;
    // The worker takes the next two writes in one batch and drops the one of a missing region.
    let second = put_range(&engine, region_id, &schema, 1, 2);
    wait_until(|| worker.queued_requests() == 1).await;
    let dropped = put(&engine, missing, rows_of(&schema, big), false);
    wait_until(|| worker.queued_requests() == 2).await;
    resume.send(()).unwrap();
    wait_refused(dropped, StatusCode::RegionNotFound).await;
    wait_parked(&log_store, 2).await;
    let third = put_range(&engine, region_id, &schema, 2, 3);
    wait_parked(&log_store, 3).await;

    log_store.release_creates();
    for write in [first, second, third] {
        assert_eq!(1, write.await.unwrap().unwrap());
    }
}

/// A round whose write requests of a region all fail their checks queues nothing.
#[tokio::test]
async fn test_rejected_write_leaves_nothing_in_flight() {
    let mut env = TestEnv::with_prefix("pipeline-rejected").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    log_store.hold_creates();
    let (paused, resume) = test_hooks::pause_after_round(&region);
    let held = put_range(&engine, region_id, &schema, 0, 1);
    assert_eq!(1, wait_paused(paused).await);
    resume.send(()).unwrap();
    // A write without rows passes the same checks.
    for rows in [build_rows(1, 2), Vec::new()] {
        let (paused, resume) = test_hooks::pause_after_round(&region);
        let request = RegionPutRequest {
            skip_wal: false,
            rows: rows_of(&schema, rows),
            hint: None,
            partition_expr_version: Some(u64::MAX),
        };
        let rejected = send_request(&engine, region_id, RegionRequest::Put(request));
        assert_eq!(1, wait_paused(paused).await);
        resume.send(()).unwrap();
        wait_refused(rejected, StatusCode::RequestOutdated).await;
    }

    log_store.release_creates();
    assert_eq!(1, held.await.unwrap().unwrap());
}

/// Another worker's flush retries a stalled write without blocking the worker on its append.
#[tokio::test]
async fn test_stalled_write_retry_does_not_block_worker() {
    let mut env = TestEnv::with_prefix("pipeline-stall-retry").await;
    let listener = Arc::new(FlushCancellationListener::default());
    let log_store = new_log_store().await;
    let config = MitoConfig {
        num_workers: 2,
        global_write_buffer_size: ReadableSize::mb(1),
        global_write_buffer_reject_size: ReadableSize::gb(1),
        ..Default::default()
    };
    let engine = env
        .create_engine_with_log_store_and_time(
            config,
            log_store.clone(),
            Arc::new(StdTimeProvider),
            Some(listener.clone()),
        )
        .await;
    // `filler` runs on the other worker.
    let (region_id, filler) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let (_, schema) = create_region(&engine, region_id).await;
    create_region(&engine, filler).await;
    put(
        &engine,
        filler,
        rows_of(&schema, build_rows(0, 40_000)),
        true,
    )
    .await
    .unwrap()
    .unwrap();
    let stalled = put_range(&engine, region_id, &schema, 0, 1);
    wait_until(|| engine.stalling_count(region_id) == 1).await;
    let flushed = flush(&engine, filler);
    listener.wait_flush_started().await;

    log_store.hold_creates();
    listener.resume_flush();
    flushed.await.unwrap().unwrap();
    wait_parked(&log_store, 1).await;
    let later = put_range(&engine, region_id, &schema, 1, 2);
    wait_parked(&log_store, 2).await;

    log_store.release_creates();
    assert_eq!(1, stalled.await.unwrap().unwrap());
    assert_eq!(1, later.await.unwrap().unwrap());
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

    log_store.hold_creates();
    let write = put_range(&engine, region_id, &schema, 3, 5);
    wait_parked(&log_store, 1).await;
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

    let (write, downgrade) = write_then_send(&engine, &log_store, region_id, &schema, 3, || {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .set_region_role_state_gracefully(
                    region_id,
                    SettableRegionRoleState::DowngradingLeader,
                )
                .await
        })
    })
    .await;
    assert!(!downgrade.is_finished());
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
    let refused = put_range(&engine, region_id, &schema, 3, 4);
    wait_refused(refused, StatusCode::RegionNotReady).await;
}

/// Returns a request that adds the tag `tag_1`.
fn add_tag_request() -> RegionRequest {
    RegionRequest::Alter(RegionAlterRequest {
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
    })
}

#[tokio::test]
async fn test_alter_waits_for_inflight_write() {
    let mut env = TestEnv::with_prefix("pipeline-alter").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;

    let (write, alter) = write_then_send(&engine, &log_store, region_id, &schema, 1, || {
        send_request(&engine, region_id, add_tag_request())
    })
    .await;
    assert!(!alter.is_finished());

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

    let (write, close) = write_then_send(&engine, &log_store, region_id, &schema, 3, || {
        let request = RegionRequest::Close(RegionCloseRequest::default());
        send_request(&engine, region_id, request)
    })
    .await;
    assert!(!close.is_finished());

    log_store.release_creates();
    assert_eq!(3, write.await.unwrap().unwrap());
    close.await.unwrap().unwrap();
    reopen_region(&engine, region_id, table_dir, true, wal_options()).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
}

/// A worker that leaves its loop with a write in flight waits for the append, and a failed
/// append fails the write.
#[tokio::test]
async fn test_stop_waits_for_inflight_write() {
    let mut env = TestEnv::with_prefix("pipeline-stop").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();

    let (paused, resume) = test_hooks::pause_after_round(&region);
    log_store.hold_creates();
    let write = put_range(&engine, region_id, &schema, 0, 3);
    assert_eq!(1, wait_paused(paused).await);
    let stop = {
        let engine = engine.clone();
        tokio::spawn(async move { engine.stop().await })
    };
    // The stop request waits in the channel once the worker no longer runs, so the worker
    // leaves its loop when it resumes.
    let worker = engine.inner.workers.worker(region_id);
    wait_until(|| worker.queued_requests() == 1).await;
    let drain = test_hooks::drain_started(&region);
    resume.send(()).unwrap();
    wait_drain(drain).await;
    assert!(!stop.is_finished());
    assert!(!write.is_finished());

    log_store.fail_creates();
    log_store.release_creates();
    write.await.unwrap().unwrap_err();
    stop.await.unwrap().unwrap();
}

/// Only a flush of the written region separates the two writes into distinct WAL entries.
#[rstest::rstest]
#[case::same_region(true)]
#[case::other_region(false)]
#[tokio::test]
async fn test_write_batch_across_flush(#[case] same_region: bool) {
    let mut env = TestEnv::with_prefix("pipeline-flush-order").await;
    let engine = env
        .create_engine(MitoConfig {
            num_workers: 1,
            ..Default::default()
        })
        .await;
    let id = RegionId::new(1, 1);
    let other = RegionId::new(1, 2);
    let create = CreateRequestBuilder::new().build();
    let schema = rows_schema(&create);
    for region_id in [id, other] {
        engine
            .handle_request(region_id, RegionRequest::Create(create.clone()))
            .await
            .unwrap();
    }
    let region = engine.get_region(id).unwrap();
    let target = engine
        .get_region(if same_region { id } else { other })
        .unwrap();
    // Hold the worker so all three requests arrive in the same batch.
    let (paused, resume) = test_hooks::pause_after_round(&region);
    let warmup = put_range(&engine, id, &schema, 0, 1);
    assert_eq!(0, wait_paused(paused).await);
    let before = last_entry_id(&region);
    let write = |i| put_request(rows_of(&schema, build_rows(i, i + 1)), false);
    let first = send_to_worker(&engine, &region, write(1)).await;
    let flush = send_to_worker(
        &engine,
        &target,
        RegionRequest::Flush(RegionFlushRequest::default()),
    )
    .await;
    let second = send_to_worker(&engine, &region, write(2)).await;
    resume.send(()).unwrap();

    assert_eq!(1, wait_written(warmup).await);
    assert_eq!(1, wait_answered(first).await);
    assert_eq!(0, wait_answered(flush).await);
    assert_eq!(1, wait_answered(second).await);
    assert_eq!(before + 1 + u64::from(same_region), last_entry_id(&region));
    assert_eq!(
        if same_region { before + 1 } else { 0 },
        region.version().flushed_entry_id
    );
    assert_eq!(3, count_rows(&engine, id).await);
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
    let worker = engine.inner.workers.worker(region_id);
    let (paused, resume) = test_hooks::pause_after_round(&engine.get_region(other).unwrap());
    log_store.hold_creates();
    let held = put_range(&engine, other, &schema, 0, 1);
    assert_eq!(1, wait_paused(paused).await);
    wait_parked(&log_store, 1).await;
    // The write and the flush wait in the channel of the paused worker, so they arrive in one
    // batch, which submits the write before it waits for both writes.
    let write = put_range(&engine, region_id, &schema, 0, 3);
    wait_until(|| worker.queued_requests() == 1).await;
    let flushed = flush(&engine, region_id);
    wait_until(|| worker.queued_requests() == 2).await;
    resume.send(()).unwrap();
    wait_parked(&log_store, 2).await;

    log_store.release_creates();
    held.await.unwrap().unwrap();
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
    let region = engine.get_region(region_id).unwrap();
    let (rounds, batches) = applied();
    for i in 0..4 {
        let (paused, resume) = test_hooks::pause_after_round(&region);
        let write = put_range(engine, region_id, &schema, i * 2, i * 2 + 2);
        assert_eq!(0, wait_paused(paused).await);
        resume.send(()).unwrap();
        assert_eq!(2, write.await.unwrap().unwrap());
    }
    assert_eq!((rounds + 4, batches + 4.0), applied());
    assert_eq!(8, count_rows(engine, region_id).await);
}

/// The periodic check does not raise the latest entry id of a region's topic past a write whose
/// append completed but which is not applied. It waits for an append only to reload a region.
#[tokio::test]
async fn test_periodic_check_while_a_write_is_in_flight() {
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
    let (region_id, fenced) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let (_, schema) = create_region(&engine, region_id).await;
    create_region(&engine, fenced).await;
    let region = engine.get_region(region_id).unwrap();
    let fenced = engine.get_region(fenced).unwrap();

    let (paused, resume) = test_hooks::pause_after_round(&region);
    log_store.hold_creates();
    let write = put_range(&engine, region_id, &schema, 0, 3);
    assert_eq!(1, wait_paused(paused).await);
    log_store.release_creates();
    // The append completes while the worker is paused before its periodical tasks.
    wait_until(|| log_store.latest_entry_id(&region.provider).unwrap() > 0).await;
    time_provider.set_elapsed(CHECK_REGION_INTERVAL.as_millis() as i64);
    resume.send(()).unwrap();
    write.await.unwrap().unwrap();

    assert_eq!(0, region.version().flushed_entry_id);
    let topic_latest_entry_id = region.topic_latest_entry_id.load(Ordering::Relaxed);
    assert!(
        topic_latest_entry_id < last_entry_id(&region),
        "the topic's latest entry id {topic_latest_entry_id} passes an unflushed write"
    );

    // The next check runs with an append held and a region that is still a leader while it is
    // being fenced, and the worker goes on submitting.
    time_provider.set_elapsed(0);
    fenced.state_control().set_reload_pending_for_test();
    log_store.hold_creates();
    let (paused, resume) = test_hooks::pause_after_round(&region);
    let held = put_range(&engine, region_id, &schema, 3, 4);
    assert_eq!(1, wait_paused(paused).await);
    let (paused, resume_next) = test_hooks::pause_after_round(&region);
    time_provider.set_elapsed(CHECK_REGION_INTERVAL.as_millis() as i64);
    resume.send(()).unwrap();
    let next = put_range(&engine, region_id, &schema, 4, 5);
    assert_eq!(2, wait_paused(paused).await);
    resume_next.send(()).unwrap();
    log_store.release_creates();
    assert_eq!(1, held.await.unwrap().unwrap());
    assert_eq!(1, next.await.unwrap().unwrap());

    // The next check runs once the region is fenced and reloads it, so it waits for the append.
    time_provider.set_elapsed(0);
    log_store.hold_creates();
    let (paused, resume) = test_hooks::pause_after_round(&region);
    let held = put_range(&engine, region_id, &schema, 5, 6);
    assert_eq!(1, wait_paused(paused).await);
    // Fencing it earlier would let the previous check reload it with nothing in flight.
    fence(&fenced).await;
    let drain = test_hooks::drain_started(&region);
    time_provider.set_elapsed(CHECK_REGION_INTERVAL.as_millis() as i64);
    resume.send(()).unwrap();
    wait_drain(drain).await;
    log_store.release_creates();
    assert_eq!(1, held.await.unwrap().unwrap());
}

/// A finished flush retries the writes its region stalled and waits for them before it ends, as a
/// later request of the same batch may change the region.
#[tokio::test]
async fn test_finished_flush_waits_for_the_writes_it_retries() {
    let mut env = TestEnv::with_prefix("pipeline-flush-retry").await;
    let listener = Arc::new(FlushListener::default());
    let log_store = new_log_store().await;
    let config = MitoConfig {
        num_workers: 1,
        ..Default::default()
    };
    let engine = env
        .create_engine_with_log_store_and_time(
            config,
            log_store.clone(),
            Arc::new(StdTimeProvider),
            Some(listener.clone()),
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    wait_written(put_range(&engine, region_id, &schema, 0, 2)).await;
    set_write_buffer_size_to_current_usage(&engine, region_id).await;

    log_store.hold_creates();
    let drain = test_hooks::drain_started(&region);
    // The write stalls and flushes its region, whose flush retries it.
    let stalled = put_range(&engine, region_id, &schema, 2, 3);
    wait_parked(&log_store, 1).await;
    wait_drain(drain).await;
    assert_eq!(0, listener.success_count());

    log_store.release_creates();
    assert_eq!(1, stalled.await.unwrap().unwrap());
    assert_eq!(3, count_rows(&engine, region_id).await);
}

/// Rows whose first row is much larger than the others, so the write buffer accounts for far
/// more than the memtables take.
fn rows_with_large_first_row() -> Vec<Row> {
    let mut rows = build_rows_for_key(&"a".repeat(100_000), 0, 1, 0);
    rows.extend(build_rows_for_key("b", 1, 50, 0));
    rows
}

/// A region's writes in flight count toward its write buffer, and a write they stall goes on
/// once they move to the memtables.
#[tokio::test]
async fn test_inflight_writes_count_toward_region_write_buffer() {
    let mut env = TestEnv::with_prefix("pipeline-region-buffer").await;
    let rows = rows_with_large_first_row();
    let config = MitoConfig {
        default_region_write_buffer_size: ReadableSize(estimated_size(rows.clone())),
        global_write_buffer_size: ReadableSize::mb(64),
        global_write_buffer_reject_size: ReadableSize::gb(1),
        ..Default::default()
    };
    let (engine, log_store) = new_engine(&mut env, config).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;

    log_store.hold_creates();
    let held = put(&engine, region_id, rows_of(&schema, rows), false);
    wait_parked(&log_store, 1).await;
    let stalled = put_range(&engine, region_id, &schema, 100, 101);
    wait_until(|| engine.stalling_count(region_id) == 1).await;

    log_store.release_creates();
    assert_eq!(50, held.await.unwrap().unwrap());
    assert_eq!(1, wait_written(stalled).await);
    assert_eq!(51, count_rows(&engine, region_id).await);
}

/// A write stalled by its region's writes in flight goes on without another request when they
/// move to the memtables and make the engine's write buffer stall.
#[tokio::test]
async fn test_stalled_write_goes_on_when_applied_writes_stall_engine() {
    let mut env = TestEnv::with_prefix("pipeline-region-buffer-engine-stall").await;
    let rows = build_rows(0, 500);
    let config = MitoConfig {
        default_region_write_buffer_size: ReadableSize(estimated_size(rows.clone())),
        global_write_buffer_size: ReadableSize::kb(1),
        global_write_buffer_reject_size: ReadableSize::gb(1),
        ..Default::default()
    };
    let (engine, log_store) = new_engine(&mut env, config).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;

    log_store.hold_creates();
    let held = put(&engine, region_id, rows_of(&schema, rows), false);
    wait_parked(&log_store, 1).await;
    let stalled = put_range(&engine, region_id, &schema, 500, 501);
    wait_until(|| engine.stalling_count(region_id) == 1).await;

    log_store.release_creates();
    assert_eq!(500, held.await.unwrap().unwrap());
    assert_eq!(1, wait_written(stalled).await);
    assert_eq!(501, count_rows(&engine, region_id).await);
}

/// A write stalled by its region's write in flight goes on once that write is applied together
/// with an earlier write of another region.
#[tokio::test]
async fn test_stalled_write_goes_on_when_applied_behind_another_region() {
    let mut env = TestEnv::with_prefix("pipeline-retry-behind").await;
    let rows = rows_with_large_first_row();
    let config = MitoConfig {
        num_workers: 1,
        default_region_write_buffer_size: ReadableSize(estimated_size(rows.clone())),
        ..Default::default()
    };
    let log_store = Arc::new(MockLogStore::default());
    let engine = env
        .create_engine_with_log_store(config, log_store.clone())
        .await;
    let (other, region_id) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let (_, schema) = create_region(&engine, other).await;
    create_region(&engine, region_id).await;

    let first_ticket = hold_next_ticket(&log_store);
    let request = put_request(rows_of(&schema, build_rows(0, 1)), false);
    let first = submit_write(&engine, other, request, 1).await;
    let second_ticket = hold_next_ticket(&log_store);
    let request = put_request(rows_of(&schema, rows), false);
    let second = submit_write(&engine, region_id, request, 2).await;
    let stalled = put_range(&engine, region_id, &schema, 100, 101);
    wait_until(|| engine.stalling_count(region_id) == 1).await;

    second_ticket.send(appended(region_id, 1)).unwrap();
    first_ticket.send(appended(other, 1)).unwrap();
    for write in [first, second] {
        wait_answered(write).await;
    }
    wait_written(stalled).await;
}

/// Applying the write of one region during the retry of another lets the stalled write of the
/// former go on too, without another request.
#[tokio::test]
async fn test_stalled_write_goes_on_when_a_retry_applies_its_region() {
    let mut env = TestEnv::with_prefix("pipeline-retry-in-retry").await;
    let rows = rows_with_large_first_row();
    let config = MitoConfig {
        num_workers: 1,
        default_region_write_buffer_size: ReadableSize(estimated_size(rows.clone())),
        ..Default::default()
    };
    let log_store = Arc::new(MockLogStore::default());
    let engine = env
        .create_engine_with_log_store(config, log_store.clone())
        .await;
    let regions = [RegionId::new(1, 1), RegionId::new(1, 2)];
    let (_, schema) = create_region(&engine, regions[0]).await;
    create_region(&engine, regions[1]).await;
    let (mut tickets, mut writes) = (Vec::new(), Vec::new());
    for region_id in regions {
        // The region stalls behind a write whose ticket is pending.
        let (ticket, pending) = oneshot::channel();
        *log_store.pending_ticket.lock().unwrap() = Some(pending);
        writes.push(put(
            &engine,
            region_id,
            rows_of(&schema, rows.clone()),
            false,
        ));
        wait_until(|| log_store.pending_ticket.lock().unwrap().is_none()).await;
        let last_entry_ids = [(region_id, 1)].into_iter().collect();
        tickets.push((ticket, AppendBatchResponse { last_entry_ids }));
    }
    for (i, region_id) in regions.into_iter().enumerate() {
        writes.push(put_range(&engine, region_id, &schema, 100, 101));
        wait_until(|| engine.stalling_count(region_id) == i as i64 + 1).await;
    }

    // The retry of the first region's stalled write completes the ticket of the second region.
    *log_store.completed_by_submit.lock().unwrap() = tickets.pop();
    let (ticket, response) = tickets.pop().unwrap();
    ticket.send(Ok(response)).unwrap();
    for write in writes {
        wait_written(write).await;
    }
}

/// A write counts before its submission returns.
#[tokio::test]
async fn test_write_counts_while_its_submission_waits() {
    let mut env = TestEnv::with_prefix("pipeline-held-submit").await;
    let log_store = Arc::new(MockLogStore::default());
    let engine = env
        .create_engine_with_log_store(MitoConfig::default(), log_store.clone())
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let stats = &engine.get_region(region_id).unwrap().region_stats;

    let (release, held) = oneshot::channel();
    *log_store.held_submit.lock().unwrap() = Some(held);
    let write = put_range(&engine, region_id, &schema, 0, 3);
    wait_until(|| log_store.held_submit.lock().unwrap().is_none()).await;
    let size = estimated_size(build_rows(0, 3)) as usize;
    assert_eq!(size, stats.inflight_write_bytes());
    release.send(()).unwrap();
    assert_eq!(3, write.await.unwrap().unwrap());
    wait_until(|| stats.inflight_write_bytes() == 0).await;
}

/// The writes of a round count from the start, though they go into several appends.
#[tokio::test]
async fn test_split_round_counts_while_its_first_submission_waits() {
    let mut env = TestEnv::with_prefix("pipeline-split-counts").await;
    let log_store = new_splitting_mock();
    let engine = env
        .create_engine_with_log_store(MitoConfig::default(), log_store.clone())
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    let stats = &engine.get_region(region_id).unwrap().region_stats;
    let bulk = || RegionRequest::BulkInserts(build_bulk_insert_request(region_id, 3));

    // The size of the bulk insert on its own.
    let (release, held) = oneshot::channel();
    *log_store.held_submit.lock().unwrap() = Some(held);
    let write = send_request(&engine, region_id, bulk());
    wait_until(|| log_store.held_submit.lock().unwrap().is_none()).await;
    let bulk_size = stats.inflight_write_bytes();
    release.send(()).unwrap();
    wait_written(write).await;

    let put = |i| put_request(rows_of(&schema, build_rows(i, i + 1)), false);
    let requests = vec![put(1), put(2), put(3), bulk()];
    let (writes, start) = queue_round(&engine, region_id, requests).await;
    let (release, held) = oneshot::channel();
    *log_store.held_submit.lock().unwrap() = Some(held);
    let submissions = log_store.submissions.load(Ordering::Relaxed);
    start.send(()).unwrap();
    wait_until(|| log_store.held_submit.lock().unwrap().is_none()).await;
    let size = (1..4).map(|i| estimated_size(build_rows(i, i + 1)) as usize);
    assert_eq!(
        size.sum::<usize>() + bulk_size,
        stats.inflight_write_bytes()
    );

    release.send(()).unwrap();
    for (write, rows) in writes.into_iter().zip([1, 1, 1, 3]) {
        assert_eq!(rows, wait_answered(write).await);
    }
    assert_eq!(
        submissions + 3,
        log_store.submissions.load(Ordering::Relaxed)
    );
    wait_until(|| stats.inflight_write_bytes() == 0).await;
}

/// The writes in flight of a region count toward the memtables staging regions may hold until
/// the region leaves staging.
#[tokio::test]
async fn test_inflight_writes_count_toward_staging_limit() {
    let mut env = TestEnv::with_prefix("pipeline-staging-limit").await;
    let size = estimated_size(build_rows(0, 50));
    let config = MitoConfig {
        num_workers: 2,
        // Staging regions may hold half of the flush limit, a quarter of this.
        global_write_buffer_size: ReadableSize(size * 2),
        global_write_buffer_reject_size: ReadableSize::gb(1),
        ..Default::default()
    };
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(config, &wal_config())
        .await;
    // `other` runs on the other worker.
    let (region_id, other) = (RegionId::new(1, 1), RegionId::new(1, 2));
    let (_, schema) = create_region(&engine, region_id).await;
    create_region(&engine, other).await;
    enter_staging(&engine, region_id).await;
    enter_staging(&engine, other).await;

    log_store.hold_creates();
    let held = put_range(&engine, region_id, &schema, 0, 50);
    wait_parked(&log_store, 1).await;
    let rejected = put_range(&engine, other, &schema, 0, 1);
    wait_refused(rejected, StatusCode::StorageUnavailable).await;

    engine
        .set_region_role(region_id, RegionRole::Leader)
        .unwrap();
    let admitted = put_range(&engine, other, &schema, 0, 1);
    wait_parked(&log_store, 2).await;

    log_store.release_creates();
    assert_eq!(50, held.await.unwrap().unwrap());
    assert_eq!(1, admitted.await.unwrap().unwrap());
}

/// Staging ends outside the worker, so it may change the region's partition expression while a
/// write is in flight.
#[tokio::test]
async fn test_staging_ends_with_write_in_flight() {
    let mut env = TestEnv::with_prefix("pipeline-end-staging").await;
    let (engine, log_store) = new_engine(&mut env, MitoConfig::default()).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    put_rows(&engine, region_id, rows_of(&schema, build_rows(0, 3))).await;
    let region = engine.get_region(region_id).unwrap();
    let before = region.metadata();
    enter_staging(&engine, region_id).await;
    let staging = region.state_control().staging_partition_info().unwrap();
    let partition_expr = staging.partition_expr().unwrap().to_string();
    let file = first_file(&region).await;
    submit_staging_edit(&engine, region_id, file, partition_expr)
        .await
        .unwrap();

    // The end of staging waits for the manifest lock until the write is in flight.
    let manifest = region.region_ctx.manifest_lock_for_test();
    let locked = manifest.read().await;
    let role_engine = engine.clone();
    let role = SettableRegionRoleState::Leader;
    let end_staging = tokio::spawn(async move {
        role_engine
            .set_region_role_state_gracefully(region_id, role)
            .await
    });
    wait_until(|| manifest.try_read().is_err()).await;
    log_store.hold_creates();
    let write = put_range(&engine, region_id, &schema, 3, 6);
    wait_parked(&log_store, 1).await;
    let drain = test_hooks::drain_started(&region);
    drop(locked);
    // The request itself waits for the write.
    wait_drain(drain).await;
    assert_ne!(before.partition_expr, region.metadata().partition_expr);
    assert!(!end_staging.is_finished());

    log_store.release_creates();
    assert_eq!(3, wait_written(write).await);
    let response = end_staging.await.unwrap().unwrap();
    let SetRegionRoleStateResponse::Success(success) = response else {
        panic!("unexpected response {response:?}");
    };
    assert_eq!(Some(last_entry_id(&region)), success.last_entry_id());
    assert_eq!(6, count_rows(&engine, region_id).await);
}

/// Records the committed sequence of a region when the work it deferred until its Leader lease
/// begins.
#[derive(Default)]
struct DeferredWorkListener {
    region: std::sync::Mutex<Option<MitoRegionRef>>,
    committed_sequence: std::sync::OnceLock<u64>,
}

#[async_trait::async_trait]
impl EventListener for DeferredWorkListener {
    async fn on_deferred_lease_work_begin(&self, _region_id: RegionId) {
        let region = self.region.lock().unwrap().clone().unwrap();
        let _ = self
            .committed_sequence
            .set(region.version_control.committed_sequence());
    }
}

/// The work a region deferred until its Leader lease waits for a write the same round submitted.
#[tokio::test]
async fn test_deferred_lease_work_waits_for_inflight_write() {
    let mut env = TestEnv::with_prefix("pipeline-deferred-lease-work").await;
    let listener = Arc::new(DeferredWorkListener::default());
    let log_store = new_log_store().await;
    let config = MitoConfig {
        num_workers: 1,
        ..Default::default()
    };
    let engine = env
        .create_engine_with_log_store_and_time(
            config,
            log_store.clone(),
            Arc::new(StdTimeProvider),
            Some(listener.clone()),
        )
        .await;
    engine.require_write_lease();
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    promote_to_await_leader_lease(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    *listener.region.lock().unwrap() = Some(region.clone());

    // A write that skips the WAL pauses the worker with nothing in flight.
    log_store.hold_creates();
    let (paused, resume) = test_hooks::pause_after_round(&region);
    let skipped = put(&engine, region_id, rows_of(&schema, build_rows(0, 1)), true);
    assert_eq!(0, wait_paused(paused).await);
    // The end of the wait and a write arrive in one batch.
    assert!(
        region
            .state_control()
            .end_leader_lease_wait_for_test()
            .is_some()
    );
    let notify = WorkerRequest::Background {
        region_id,
        notify: BackgroundNotify::LeaderLeaseWaitEnded,
    };
    submit_to_worker(&engine, region_id, notify).await;
    let request = put_request(rows_of(&schema, build_rows(1, 4)), false);
    let (request, write) =
        WorkerRequest::try_from_region_request(region_id, request, Some(region.metadata()))
            .unwrap();
    submit_to_worker(&engine, region_id, request).await;
    let drain = test_hooks::drain_started(&region);
    resume.send(()).unwrap();
    wait_drain(drain).await;

    log_store.release_creates();
    assert_eq!(1, skipped.await.unwrap().unwrap());
    assert_eq!(3, write.await.unwrap().unwrap());
    wait_until(|| listener.committed_sequence.get().is_some()).await;
    assert_eq!(Some(&4), listener.committed_sequence.get());
}
