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

//! Recovery tests for regions on a real [`ObjectStoreLogStore`] over an
//! in-memory object store. The store seals objects only through its testing
//! hooks, so every test controls which entries are durable.
//!
//! Every open of the store writes a start object above every present object,
//! so the first data object of a store opened on an empty prefix has
//! sequence 1.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use api::v1::Rows;
use common_base::readable_size::ReadableSize;
use common_error::ext::{BoxedError, ErrorExt, RetryHint};
use common_error::status_code::StatusCode;
use common_recordbatch::RecordBatches;
use common_wal::config::object_store::{
    AckMode, CorruptedSegmentAction, FIXED_DIRECTORY_GENERATION, ObjectStoreWalConfig,
};
use common_wal::options::{ObjectStoreWalOptions, WAL_OPTIONS_KEY, WalOptions};
use futures::TryStreamExt;
use log_store::ObjectStoreLogStore;
use log_store::metrics::{
    METRIC_OBJECT_STORE_WAL_FAILING, METRIC_OBJECT_STORE_WAL_MISSING_HISTORY_ACCEPTED_TOTAL,
};
use log_store::object_store_wal::{WalHole, entry_id};
use object_store::ObjectStore;
use object_store::layers::mock::{self, MockLayerBuilder, oio};
use object_store::services::Memory;
use object_store::util::with_retry_layers;
use rstest::rstest;
use store_api::logstore::LogStore;
use store_api::logstore::provider::Provider;
use store_api::mito_engine_options::SKIP_WAL_KEY;
use store_api::region_engine::{RegionEngine, RegionManifestInfo, RegionRole};
use store_api::region_request::{
    PathType, RegionCatchupRequest, RegionCloseRequest, RegionDropRequest, RegionFlushRequest,
    RegionOpenRequest, RegionPutRequest, RegionRequest, RegionTruncateRequest, ReplayCheckpoint,
};
use store_api::storage::{RegionId, ScanRequest};

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::lease_test::promote_to_await_leader_lease;
use crate::engine::object_store_wal_test::{
    CANDIDATE_LEASE_ID, is_replaced, next_manifest_version, wait_until,
};
use crate::engine::pending_tail_test::set_pending_tails;
use crate::manifest::action::{
    PendingTail, RegionEdit, RegionMetaAction, RegionMetaActionList, UptoKind,
};
use crate::region::{MitoRegionRef, RegionLeaderState, RegionRoleState};
use crate::request::WorkerRequest;
use crate::sst::location::region_dir_from_table_dir;
use crate::test_util::{
    CreateRequestBuilder, TestEnv, build_rows, build_rows_for_key, encode_delta, flush_region,
    nop_action, publish_delta, put_rows, rows_schema, tail,
};
use crate::wal::entry_distributor::WalEntryReceiver;

/// The root the store derives its node prefix from.
const ROOT: &str = "cluster-a/wal";
/// The node prefix of datanode 0 in the standalone generation under [`ROOT`].
const PREFIX: &str = "cluster-a/wal/datanodes/0/epochs/0";
/// The engine runs two workers and these regions map to different ones, so
/// their writes can be admitted into the same open batch.
const REGION_A: RegionId = RegionId::new(1, 1);
const REGION_B: RegionId = RegionId::new(1, 2);
const WAIT: Duration = Duration::from_secs(30);

fn memory_store() -> ObjectStore {
    ObjectStore::new(Memory::default()).unwrap()
}

/// The configuration of a store with `ack_mode` that never seals a batch on
/// its own.
fn store_config(ack_mode: AckMode) -> ObjectStoreWalConfig {
    ObjectStoreWalConfig {
        storage_provider: String::new(),
        prefix: ROOT.to_string(),
        flush_interval: Duration::from_secs(3600),
        max_batch_bytes: ReadableSize(u64::MAX),
        ack_mode,
        ..Default::default()
    }
}

/// Opens a store under [`PREFIX`] with `ack_mode` that never seals a batch
/// on its own.
async fn open_store(object_store: &ObjectStore, ack_mode: AckMode) -> Arc<ObjectStoreLogStore> {
    ObjectStoreLogStore::try_new(
        object_store.clone(),
        &store_config(ack_mode),
        0,
        FIXED_DIRECTORY_GENERATION,
    )
    .await
    .unwrap()
}

async fn new_engine(env: &mut TestEnv, store: Arc<ObjectStoreLogStore>) -> MitoEngine {
    let config = MitoConfig {
        num_workers: 2,
        ..Default::default()
    };
    env.create_engine_with_log_store(config, store).await
}

fn wal_options() -> HashMap<String, String> {
    let options = WalOptions::ObjectStore(ObjectStoreWalOptions::new(PREFIX.to_string()));
    HashMap::from([(
        WAL_OPTIONS_KEY.to_string(),
        serde_json::to_string(&options).unwrap(),
    )])
}

fn provider(region_id: RegionId) -> Provider {
    Provider::object_store_provider(region_id, PREFIX.to_string())
}

/// Creates a region on the object store WAL with `extra_options` and returns
/// its table dir and row schema.
async fn create_region(
    engine: &MitoEngine,
    region_id: RegionId,
    extra_options: &[(&str, &str)],
) -> (String, Vec<api::v1::ColumnSchema>) {
    let mut builder =
        CreateRequestBuilder::new().insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY]);
    for (key, value) in extra_options {
        builder = builder.insert_option(key, value);
    }
    let request = builder.build();
    let table_dir = request.table_dir.clone();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    (table_dir, schema)
}

/// Opens a region whose options select the object store WAL under
/// [`PREFIX`] plus `extra_options`, and makes it writable.
async fn open_region(
    engine: &MitoEngine,
    region_id: RegionId,
    table_dir: &str,
    extra_options: &[(&str, &str)],
) -> std::result::Result<(), BoxedError> {
    let mut options = wal_options();
    options.extend(
        extra_options
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string())),
    );
    engine
        .handle_request(
            region_id,
            RegionRequest::Open(RegionOpenRequest {
                engine: String::new(),
                table_dir: table_dir.to_string(),
                options,
                skip_wal_replay: false,
                path_type: PathType::Bare,
                checkpoint: None,
                requirements: Default::default(),
            }),
        )
        .await?;
    engine.set_region_role(region_id, RegionRole::Leader)
}

fn rows(schema: &[api::v1::ColumnSchema], start: usize, end: usize) -> Rows {
    Rows {
        schema: schema.to_vec(),
        rows: build_rows(start, end),
    }
}

/// Returns every row of the region as a table, so two scans can be compared
/// row by row.
async fn scan_rows(engine: &MitoEngine, region_id: RegionId) -> String {
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    RecordBatches::try_collect(stream)
        .await
        .unwrap()
        .pretty_print()
        .unwrap()
}

fn region(engine: &MitoEngine, region_id: RegionId) -> MitoRegionRef {
    engine.get_region(region_id).unwrap()
}

/// The entry ids a region tracks in memory and in its manifest, and the
/// rows its memtables hold.
#[derive(Debug, PartialEq, Eq)]
struct RegionRecoveryState {
    flushed_entry_id: u64,
    last_entry_id: u64,
    topic_latest_entry_id: u64,
    manifest_flushed_entry_id: u64,
    memtable_rows: u64,
}

async fn region_recovery_state(engine: &MitoEngine, region_id: RegionId) -> RegionRecoveryState {
    let region = region(engine, region_id);
    let current = region.version_control.current();
    let manifest = region.manifest_ctx.manifest().await;
    RegionRecoveryState {
        flushed_entry_id: current.version.flushed_entry_id,
        last_entry_id: current.last_entry_id,
        topic_latest_entry_id: region.topic_latest_entry_id.load(Ordering::Relaxed),
        manifest_flushed_entry_id: manifest.flushed_entry_id,
        memtable_rows: current.version.memtables.num_rows(),
    }
}

const EMPTY_RECOVERY_STATE: RegionRecoveryState = RegionRecoveryState {
    flushed_entry_id: 0,
    last_entry_id: 0,
    topic_latest_entry_id: 0,
    manifest_flushed_entry_id: 0,
    memtable_rows: 0,
};

/// Writes rows through the engine and seals them into one WAL object.
///
/// A put in the `durable` mode blocks until its entries are durable, so the
/// writes run in the background until the store has admitted all of them and
/// the batch is sealed by hand.
struct SealedWriter {
    store: Arc<ObjectStoreLogStore>,
    admitted: usize,
}

impl SealedWriter {
    fn new(store: &Arc<ObjectStoreLogStore>) -> Self {
        Self {
            store: store.clone(),
            admitted: 0,
        }
    }

    async fn put_and_seal(&mut self, engine: &MitoEngine, writes: Vec<(RegionId, Rows)>) {
        let handles = writes
            .into_iter()
            .map(|(region_id, rows)| {
                let engine = engine.clone();
                tokio::spawn(async move { put_rows(&engine, region_id, rows).await })
            })
            .collect::<Vec<_>>();
        self.admitted += handles.len();
        tokio::time::timeout(WAIT, self.store.wait_for_admitted_appends(self.admitted))
            .await
            .expect("writes must reach the store")
            .unwrap();
        self.store.seal_open_batch().await.unwrap();
        for handle in handles {
            handle.await.unwrap();
        }
    }
}

fn latest(store: &ObjectStoreLogStore, region_id: RegionId) -> u64 {
    store.latest_entry_id(&provider(region_id)).unwrap()
}

/// Returns the sequences of the WAL objects under the prefix, in order.
async fn wal_object_seqs(object_store: &ObjectStore) -> Vec<u64> {
    let mut seqs = object_store
        .list(&format!("{PREFIX}/objects/"))
        .await
        .unwrap()
        .into_iter()
        .filter(|entry| entry.metadata().is_file())
        .map(|entry| {
            let path = entry.path();
            path.rsplit('/')
                .next()
                .and_then(|name| name.strip_suffix(".wal"))
                .and_then(|seq| seq.parse().ok())
                .unwrap_or_else(|| panic!("unexpected WAL object key {path}"))
        })
        .collect::<Vec<u64>>();
    seqs.sort_unstable();
    seqs
}

#[rstest]
#[case(AckMode::Durable)]
#[case(AckMode::Enqueued)]
#[tokio::test]
async fn test_reopen_after_partial_flush_replays_only_unflushed_regions(#[case] ack_mode: AckMode) {
    let mut env = TestEnv::with_prefix("object-store-wal-partial-flush").await;
    let object_store = memory_store();
    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir_a, schema_a) = create_region(&engine, REGION_A, &[]).await;
    let (table_dir_b, schema_b) = create_region(&engine, REGION_B, &[]).await;

    // Objects 1 and 2 each hold one entry of both regions: the ids of a
    // region are its position under the sequence of its object.
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(
            &engine,
            vec![
                (REGION_A, rows(&schema_a, 0, 2)),
                (REGION_B, rows(&schema_b, 0, 3)),
            ],
        )
        .await;
    writer
        .put_and_seal(
            &engine,
            vec![
                (REGION_B, rows(&schema_b, 3, 5)),
                (REGION_A, rows(&schema_a, 2, 4)),
            ],
        )
        .await;
    assert_eq!(entry_id(2, 1), latest(&store, REGION_A));
    assert_eq!(entry_id(2, 1), latest(&store, REGION_B));

    // Flushing empties the memtables, so the topic latest entry id follows
    // the store.
    flush_region(&engine, REGION_A, None).await;
    let flushed_a = RegionRecoveryState {
        flushed_entry_id: entry_id(2, 1),
        last_entry_id: entry_id(2, 1),
        topic_latest_entry_id: entry_id(2, 1),
        manifest_flushed_entry_id: entry_id(2, 1),
        memtable_rows: 0,
    };
    assert_eq!(flushed_a, region_recovery_state(&engine, REGION_A).await);
    let rows_a = scan_rows(&engine, REGION_A).await;
    let rows_b = scan_rows(&engine, REGION_B).await;

    engine.stop().await.unwrap();
    drop(engine);
    drop(writer);
    drop(store);

    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir_a, &[])
        .await
        .unwrap();
    open_region(&engine, REGION_B, &table_dir_b, &[])
        .await
        .unwrap();

    // Region A replays nothing: it flushed both entries, so the topic latest
    // entry id comes from the store. Region B replays both of its entries.
    assert_eq!(flushed_a, region_recovery_state(&engine, REGION_A).await);
    assert_eq!(
        RegionRecoveryState {
            last_entry_id: entry_id(2, 1),
            memtable_rows: 5,
            ..EMPTY_RECOVERY_STATE
        },
        region_recovery_state(&engine, REGION_B).await
    );
    assert_eq!(entry_id(2, 1), latest(&store, REGION_A));
    assert_eq!(entry_id(2, 1), latest(&store, REGION_B));
    assert_eq!(rows_a, scan_rows(&engine, REGION_A).await);
    assert_eq!(rows_b, scan_rows(&engine, REGION_B).await);
    assert_eq!(4, engine.get_region_statistic(REGION_A).unwrap().num_rows);
    assert_eq!(5, engine.get_region_statistic(REGION_B).unwrap().num_rows);
}

/// Waits until no WAL object delete is in flight.
async fn wait_for_collection(store: &ObjectStoreLogStore) {
    tokio::time::timeout(WAIT, store.wait_for_garbage_collection())
        .await
        .expect("collection must complete");
}

#[rstest]
#[case(AckMode::Durable)]
#[case(AckMode::Enqueued)]
#[tokio::test]
async fn test_flush_collects_objects_below_the_watermark(#[case] ack_mode: AckMode) {
    let mut env = TestEnv::with_prefix("object-store-wal-collection").await;
    let object_store = memory_store();
    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir_a, schema_a) = create_region(&engine, REGION_A, &[]).await;
    let (table_dir_b, schema_b) = create_region(&engine, REGION_B, &[]).await;

    // Object 1 holds entries of both regions, object 2 of region A and
    // object 3 of region B. Object 1 carries the boundary past the start
    // object, which is collected.
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(
            &engine,
            vec![
                (REGION_A, rows(&schema_a, 0, 2)),
                (REGION_B, rows(&schema_b, 0, 3)),
            ],
        )
        .await;
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema_a, 2, 4))])
        .await;
    writer
        .put_and_seal(&engine, vec![(REGION_B, rows(&schema_b, 3, 5))])
        .await;
    wait_for_collection(&store).await;
    assert_eq!(vec![1, 2, 3], wal_object_seqs(&object_store).await);

    // Region B has no watermark and still needs object 1, so flushing
    // region A collects nothing.
    flush_region(&engine, REGION_A, None).await;
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema_a, 4, 6))])
        .await;
    wait_for_collection(&store).await;
    assert_eq!(vec![1, 2, 3, 4], wal_object_seqs(&object_store).await);

    // Once region B is flushed, the first object a region needs is object 4,
    // the unflushed entry of region A; object 5 carries that boundary.
    flush_region(&engine, REGION_B, None).await;
    writer
        .put_and_seal(&engine, vec![(REGION_B, rows(&schema_b, 5, 7))])
        .await;
    wait_for_collection(&store).await;
    assert_eq!(vec![4, 5], wal_object_seqs(&object_store).await);
    let rows_a = scan_rows(&engine, REGION_A).await;
    let rows_b = scan_rows(&engine, REGION_B).await;
    engine.stop().await.unwrap();
    drop(engine);
    drop(writer);
    drop(store);

    // Recovery stops at the boundary and each region replays its entry above
    // its flushed id.
    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir_a, &[])
        .await
        .unwrap();
    open_region(&engine, REGION_B, &table_dir_b, &[])
        .await
        .unwrap();
    for (region_id, flushed_entry_id, last_entry_id) in [
        (REGION_A, entry_id(2, 1), entry_id(4, 1)),
        (REGION_B, entry_id(3, 1), entry_id(5, 1)),
    ] {
        let state = region_recovery_state(&engine, region_id).await;
        assert_eq!(flushed_entry_id, state.flushed_entry_id);
        assert_eq!(last_entry_id, state.last_entry_id);
        assert_eq!(2, state.memtable_rows);
    }
    assert_eq!(rows_a, scan_rows(&engine, REGION_A).await);
    assert_eq!(rows_b, scan_rows(&engine, REGION_B).await);
    assert_eq!(6, engine.get_region_statistic(REGION_A).unwrap().num_rows);
    assert_eq!(7, engine.get_region_statistic(REGION_B).unwrap().num_rows);
    wait_for_collection(&store).await;
    assert_eq!(vec![4, 5, 6], wal_object_seqs(&object_store).await);
}

#[rstest]
#[case(AckMode::Durable)]
#[case(AckMode::Enqueued)]
#[tokio::test]
async fn test_reopen_after_crash_replays_durable_entries_once(
    #[case] ack_mode: AckMode,
    #[values(false, true)] replay_in_catchup: bool,
) {
    let mut env = TestEnv::with_prefix("object-store-wal-crash").await;
    let object_store = memory_store();
    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;

    // The entry is durable as an object but the manifest never learns of it.
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema, 0, 3))])
        .await;
    assert_eq!(entry_id(1, 1), latest(&store, REGION_A));
    let rows_before = scan_rows(&engine, REGION_A).await;

    drop(writer);
    crash(engine, store).await;

    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    if replay_in_catchup {
        engine
            .handle_request(
                REGION_A,
                RegionRequest::Open(RegionOpenRequest {
                    skip_wal_replay: true,
                    ..open_request(&table_dir)
                }),
            )
            .await
            .unwrap();
        assert_eq!(0, engine.heartbeat_statistic(REGION_A).unwrap().num_rows);
        catchup_result(spawn_catchup(&engine, false, None))
            .await
            .unwrap();
    } else {
        open_region(&engine, REGION_A, &table_dir, &[])
            .await
            .unwrap();
    }

    assert_eq!(
        RegionRecoveryState {
            last_entry_id: entry_id(1, 1),
            memtable_rows: 3,
            ..EMPTY_RECOVERY_STATE
        },
        region_recovery_state(&engine, REGION_A).await
    );
    assert_eq!(entry_id(1, 1), latest(&store, REGION_A));
    assert_eq!(rows_before, scan_rows(&engine, REGION_A).await);
    assert_replayed_heartbeat_stats(&engine);
}

#[rstest]
#[case(CorruptedSegmentAction::Skip)]
#[case(CorruptedSegmentAction::Fail)]
#[tokio::test]
async fn test_reopen_with_a_corrupted_segment(
    #[case] on_corrupted_segment: CorruptedSegmentAction,
) {
    let mut env = TestEnv::with_prefix("object-store-wal-corrupted-segment").await;
    let object_store = memory_store();
    let store = open_store(&object_store, AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir_a, schema_a) = create_region(&engine, REGION_A, &[]).await;
    let (table_dir_b, schema_b) = create_region(&engine, REGION_B, &[]).await;

    // Objects 1 and 2 each hold one entry of both regions; nothing is flushed.
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(
            &engine,
            vec![
                (REGION_A, rows(&schema_a, 0, 2)),
                (REGION_B, rows(&schema_b, 0, 3)),
            ],
        )
        .await;
    writer
        .put_and_seal(
            &engine,
            vec![
                (REGION_A, rows(&schema_a, 2, 4)),
                (REGION_B, rows(&schema_b, 3, 5)),
            ],
        )
        .await;
    let rows_b = scan_rows(&engine, REGION_B).await;
    engine.stop().await.unwrap();

    // The segment of region A in object 1 is damaged.
    let (path, segment) = store
        .segment_location(&provider(REGION_A), 1)
        .unwrap()
        .unwrap();
    let mut bytes = object_store.read(&path).await.unwrap().to_vec();
    bytes[segment.end as usize - 1] ^= 1;
    object_store.write(&path, bytes).await.unwrap();
    drop(engine);
    drop(writer);
    drop(store);

    let config = ObjectStoreWalConfig {
        on_corrupted_segment,
        ..store_config(AckMode::Durable)
    };
    let store =
        ObjectStoreLogStore::try_new(object_store.clone(), &config, 0, FIXED_DIRECTORY_GENERATION)
            .await
            .unwrap();
    let engine = new_engine(&mut env, store.clone()).await;

    // Region B replays both of its entries whatever the damage does to A.
    open_region(&engine, REGION_B, &table_dir_b, &[])
        .await
        .unwrap();
    assert_eq!(rows_b, scan_rows(&engine, REGION_B).await);
    assert_eq!(5, engine.get_region_statistic(REGION_B).unwrap().num_rows);
    assert!(store.wal_holes(&provider(REGION_B)).unwrap().is_empty());

    let opened = open_region(&engine, REGION_A, &table_dir_a, &[]).await;
    match on_corrupted_segment {
        // Region A replays the entry of object 2 alone and records the
        // segment of object 1 as a hole.
        CorruptedSegmentAction::Skip => {
            opened.unwrap();
            assert_eq!(
                RegionRecoveryState {
                    last_entry_id: entry_id(2, 1),
                    memtable_rows: 2,
                    ..EMPTY_RECOVERY_STATE
                },
                region_recovery_state(&engine, REGION_A).await
            );
            assert_eq!(2, engine.get_region_statistic(REGION_A).unwrap().num_rows);
            assert_eq!(
                vec![WalHole {
                    path,
                    object_seq: 1,
                    min_entry_id: entry_id(1, 1),
                    max_entry_id: entry_id(1, 1),
                }],
                store.wal_holes(&provider(REGION_A)).unwrap()
            );
        }
        // The read fails, so the region does not open.
        CorruptedSegmentAction::Fail => {
            let message = opened.unwrap_err().output_msg();
            assert!(
                message.contains("checksum mismatch"),
                "unexpected error: {message}"
            );
            assert!(!engine.is_region_exists(REGION_A));
            assert!(store.wal_holes(&provider(REGION_A)).unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn test_open_region_rejects_mismatched_wal_prefix() {
    let mut env = TestEnv::with_prefix("object-store-wal-prefix-mismatch").await;
    let object_store = memory_store();
    let store = open_store(&object_store, AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema, 0, 3))])
        .await;

    engine.stop().await.unwrap();
    drop(engine);
    drop(writer);
    drop(store);

    // The process now runs its store under the next generation while the
    // region still persists the prefix it was created with.
    let config = store_config(AckMode::Durable);
    let other_prefix = config.node_prefix(0, FIXED_DIRECTORY_GENERATION + 1);
    let store = ObjectStoreLogStore::try_new(
        object_store.clone(),
        &config,
        0,
        FIXED_DIRECTORY_GENERATION + 1,
    )
    .await
    .unwrap();
    let engine = new_engine(&mut env, store).await;
    let err = open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap_err();
    assert_eq!(StatusCode::InvalidArguments, err.status_code());
    let message = err.output_msg();
    assert!(
        message.contains(PREFIX) && message.contains(&other_prefix),
        "unexpected error: {message}"
    );
    assert!(!engine.is_region_exists(REGION_A));
}

/// Opens a store under [`PREFIX`] like [`open_store`] that lets a region
/// open although the prefix does not hold its WAL history.
async fn open_store_accepting_missing_history(
    object_store: &ObjectStore,
) -> Arc<ObjectStoreLogStore> {
    let config = ObjectStoreWalConfig {
        accept_missing_history: true,
        ..store_config(AckMode::Durable)
    };
    ObjectStoreLogStore::try_new(object_store.clone(), &config, 0, FIXED_DIRECTORY_GENERATION)
        .await
        .unwrap()
}

/// Copies every WAL object under [`PREFIX`] from `from` to the same key in
/// `to`, which is how the WAL moves to another location.
async fn copy_wal_objects(from: &ObjectStore, to: &ObjectStore) {
    for object_seq in wal_object_seqs(from).await {
        let path = format!("{PREFIX}/objects/{object_seq:020}.wal");
        let bytes = from.read(&path).await.unwrap().to_vec();
        to.write(&path, bytes).await.unwrap();
    }
}

/// The request that opens a region under [`PREFIX`] and replays its WAL.
fn open_request(table_dir: &str) -> RegionOpenRequest {
    RegionOpenRequest {
        engine: String::new(),
        table_dir: table_dir.to_string(),
        options: wal_options(),
        skip_wal_replay: false,
        path_type: PathType::Bare,
        checkpoint: None,
        requirements: Default::default(),
    }
}

async fn close_region(engine: &MitoEngine, region_id: RegionId) {
    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();
}

/// Asserts that an open of `region_id` failed because the WAL does not hold
/// its history for `reason`, with the ways forward named.
fn assert_missing_history(err: &BoxedError, region_id: RegionId, reason: &str) {
    assert_eq!(StatusCode::InvalidArguments, err.status_code());
    let message = err.output_msg();
    for expected in [
        &region_id.to_string(),
        PREFIX,
        "the default storage (memory",
        reason,
        "copy every object under the prefix",
        "`[wal].accept_missing_history = true`",
    ] {
        assert!(message.contains(expected), "unexpected error: {message}");
    }
}

#[tokio::test]
async fn test_open_on_an_empty_prefix_requires_accepting_the_missing_history() {
    let mut env = TestEnv::with_prefix("object-store-wal-empty-prefix").await;
    let store = open_store(&memory_store(), AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    // Region A never writes; region B skips the WAL and flushes its rows.
    let (table_dir_a, schema_a) = create_region(&engine, REGION_A, &[]).await;
    let (table_dir_b, schema_b) = create_region(&engine, REGION_B, &[(SKIP_WAL_KEY, "true")]).await;
    put_rows(&engine, REGION_B, rows(&schema_b, 0, 3)).await;
    flush_region(&engine, REGION_B, None).await;
    let rows_b = scan_rows(&engine, REGION_B).await;

    engine.stop().await.unwrap();
    drop(engine);
    drop(store);

    // A fresh object store holds no object under the prefix. Region B keeps
    // no history in the WAL and opens from its SST alone. Nothing tells
    // region A, which never wrote, from a region whose unflushed entries
    // were left behind, so it does not open, and the refused open deletes
    // the start object it wrote: a second start, as an orchestrator that
    // restarts a failed process makes, finds the prefix empty again and
    // refuses region A the same way.
    let new_location = memory_store();
    for _ in 0..2 {
        let store = open_store(&new_location, AckMode::Durable).await;
        let engine = new_engine(&mut env, store.clone()).await;
        open_region(&engine, REGION_B, &table_dir_b, &[(SKIP_WAL_KEY, "true")])
            .await
            .unwrap();
        assert_eq!(rows_b, scan_rows(&engine, REGION_B).await);
        let err = open_region(&engine, REGION_A, &table_dir_a, &[])
            .await
            .unwrap_err();
        assert_missing_history(
            &err,
            REGION_A,
            "the prefix held no object when the prefix was listed",
        );
        assert!(!engine.is_region_exists(REGION_A));
        assert!(wal_object_seqs(&new_location).await.is_empty());
        engine.stop().await.unwrap();
        drop(engine);
        drop(store);
    }

    // Accepting the missing history opens region A without it, counted
    // once; region B is not checked.
    let object_store = memory_store();
    let store = open_store_accepting_missing_history(&object_store).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let accepted = METRIC_OBJECT_STORE_WAL_MISSING_HISTORY_ACCEPTED_TOTAL.get();
    open_region(&engine, REGION_A, &table_dir_a, &[])
        .await
        .unwrap();
    open_region(&engine, REGION_B, &table_dir_b, &[(SKIP_WAL_KEY, "true")])
        .await
        .unwrap();
    assert_eq!(
        accepted + 1,
        METRIC_OBJECT_STORE_WAL_MISSING_HISTORY_ACCEPTED_TOTAL.get()
    );

    assert_eq!(0, latest(&store, REGION_A));
    assert_eq!(0, latest(&store, REGION_B));
    assert_eq!(
        EMPTY_RECOVERY_STATE,
        region_recovery_state(&engine, REGION_A).await
    );
    // Region B keeps the object store provider but wrote nothing to it; its
    // rows come back from the SST alone.
    assert_eq!(provider(REGION_B), region(&engine, REGION_B).provider);
    assert_eq!(
        0,
        region_recovery_state(&engine, REGION_B).await.memtable_rows
    );
    assert_eq!(rows_b, scan_rows(&engine, REGION_B).await);

    // The region is usable and its first entry lands in the first object
    // after the start object, which carries the boundary past the start
    // object.
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema_a, 0, 2))])
        .await;
    wait_for_collection(&store).await;
    assert_eq!(vec![1], wal_object_seqs(&object_store).await);
    assert_eq!(entry_id(1, 1), latest(&store, REGION_A));
    assert_eq!(
        entry_id(1, 1),
        region_recovery_state(&engine, REGION_A).await.last_entry_id
    );
    assert_eq!(2, engine.get_region_statistic(REGION_A).unwrap().num_rows);
}

#[tokio::test]
async fn test_create_after_a_withdrawal_leaves_no_manifest() {
    let mut env = TestEnv::with_prefix("object-store-wal-create-after-withdrawal").await;
    let store = open_store(&memory_store(), AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir_a, _) = create_region(&engine, REGION_A, &[]).await;
    engine.stop().await.unwrap();
    drop(engine);
    drop(store);

    // On a new location the refused open of region A gives up the start
    // object, and a create of region B after it fails before it writes a
    // manifest.
    let new_location = memory_store();
    let store = open_store(&new_location, AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir_a, &[])
        .await
        .unwrap_err();
    let request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY])
        .build();
    let err = engine
        .handle_request(REGION_B, RegionRequest::Create(request.clone()))
        .await
        .unwrap_err();
    assert!(
        format!("{err:?}").contains("gave up its start object"),
        "unexpected error: {err:?}"
    );
    assert!(!engine.is_region_exists(REGION_B));
    engine.stop().await.unwrap();
    drop(engine);
    drop(store);

    // The next start creates region B, which a manifest left behind would
    // have turned into an existing region without its history.
    let store = open_store(&new_location, AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    engine
        .handle_request(REGION_B, RegionRequest::Create(request))
        .await
        .unwrap();
    assert!(engine.is_region_exists(REGION_B));
    engine.stop().await.unwrap();
}

#[tokio::test]
async fn test_reopen_a_region_created_on_an_empty_prefix_without_writes() {
    let mut env = TestEnv::with_prefix("object-store-wal-created-region").await;
    let store = open_store(&memory_store(), AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir, _) = create_region(&engine, REGION_A, &[]).await;

    // The region's history starts in this store, so it opens again on it,
    // directly and through a catch-up, although it holds no entry.
    close_region(&engine, REGION_A).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    close_region(&engine, REGION_A).await;
    engine
        .handle_request(
            REGION_A,
            RegionRequest::Open(RegionOpenRequest {
                skip_wal_replay: true,
                ..open_request(&table_dir)
            }),
        )
        .await
        .unwrap();
    engine
        .handle_request(
            REGION_A,
            RegionRequest::Catchup(RegionCatchupRequest {
                set_writable: true,
                candidate_lease_id: Some(CANDIDATE_LEASE_ID),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert!(region(&engine, REGION_A).is_writable());
    assert_eq!(
        EMPTY_RECOVERY_STATE,
        region_recovery_state(&engine, REGION_A).await
    );
}

#[tokio::test]
async fn test_moving_the_wal_keeps_the_history_only_with_its_objects() {
    let mut env = TestEnv::with_prefix("object-store-wal-move").await;
    let old_location = memory_store();
    let store = open_store(&old_location, AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;
    // Object 1 holds the region's rows, which are never flushed.
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema, 0, 10))])
        .await;
    let rows_before = scan_rows(&engine, REGION_A).await;
    engine.stop().await.unwrap();
    drop(engine);
    drop(writer);
    drop(store);

    // On a location without the objects the region opens neither directly
    // nor through a catch-up after an open that skipped the replay.
    let store = open_store(&memory_store(), AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let reason = "the prefix held no object when the prefix was listed";
    let err = open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap_err();
    assert_missing_history(&err, REGION_A, reason);
    engine
        .handle_request(
            REGION_A,
            RegionRequest::Open(RegionOpenRequest {
                skip_wal_replay: true,
                ..open_request(&table_dir)
            }),
        )
        .await
        .unwrap();
    let err = engine
        .handle_request(
            REGION_A,
            RegionRequest::Catchup(RegionCatchupRequest {
                set_writable: true,
                candidate_lease_id: Some(CANDIDATE_LEASE_ID),
                ..Default::default()
            }),
        )
        .await
        .unwrap_err();
    assert_missing_history(&err, REGION_A, reason);
    assert!(!region(&engine, REGION_A).is_writable());
    // A repeated create of the existing region fails the same way rather
    // than creating the region again over its manifest.
    close_region(&engine, REGION_A).await;
    let request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY])
        .build();
    assert_eq!(table_dir, request.table_dir);
    let err = engine
        .handle_request(REGION_A, RegionRequest::Create(request))
        .await
        .unwrap_err();
    assert_missing_history(&err, REGION_A, reason);
    assert!(!engine.is_region_exists(REGION_A));
    engine.stop().await.unwrap();
    drop(engine);
    drop(store);

    // Moving the WAL means copying every object: the region replays all of
    // its rows on the new location.
    let new_location = memory_store();
    copy_wal_objects(&old_location, &new_location).await;
    let store = open_store(&new_location, AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(rows_before, scan_rows(&engine, REGION_A).await);
    assert_eq!(10, engine.get_region_statistic(REGION_A).unwrap().num_rows);
}

/// A catchup whose source reported entries above the flushed entry id cannot replay them from this
/// node's WAL, so it hands nothing over: it fails, and so do one without a reported entry id and
/// one that does not make the region writable, also after a restart. A writable catchup of a
/// region that skips the WAL hands nothing over either.
#[tokio::test]
async fn test_catchups_that_hand_nothing_over() {
    let mut env = TestEnv::with_prefix("object-store-wal-no-handoff").await;
    let config = ObjectStoreWalConfig {
        flush_interval: Duration::from_millis(10),
        ..store_config(AckMode::Durable)
    };
    let open_store = |object_store: ObjectStore| {
        let config = config.clone();
        async move {
            ObjectStoreLogStore::try_new(object_store, &config, 0, FIXED_DIRECTORY_GENERATION)
                .await
                .unwrap()
        }
    };
    let engine = new_engine(&mut env, open_store(memory_store()).await).await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;
    let (table_dir_b, _) = create_region(&engine, REGION_B, &[(SKIP_WAL_KEY, "true")]).await;
    put_rows(&engine, REGION_A, rows(&schema, 0, 3)).await;
    flush_region(&engine, REGION_A, None).await;
    let flushed_entry_id = region(&engine, REGION_A).version().flushed_entry_id;
    put_rows(&engine, REGION_A, rows(&schema, 3, 5)).await;
    let reported_entry_id = region(&engine, REGION_A)
        .version_control
        .current()
        .last_entry_id;
    engine.stop().await.unwrap();
    drop(engine);

    let location = memory_store();
    let catchup = |set_writable, entry_id| {
        RegionRequest::Catchup(RegionCatchupRequest {
            set_writable,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            entry_id,
            ..Default::default()
        })
    };
    let skip_replay = || {
        RegionRequest::Open(RegionOpenRequest {
            skip_wal_replay: true,
            ..open_request(&table_dir)
        })
    };
    for (set_writable, entry_id) in [
        (true, Some(reported_entry_id)),
        (true, None),
        (false, Some(flushed_entry_id)),
    ] {
        let store = open_store(location.clone()).await;
        let engine = new_engine(&mut env, store.clone()).await;
        engine
            .handle_request(REGION_A, skip_replay())
            .await
            .unwrap();
        let error = engine
            .handle_request(REGION_A, catchup(set_writable, entry_id))
            .await
            .unwrap_err();
        assert!(
            matches!(
                error.as_any().downcast_ref::<crate::error::Error>(),
                Some(crate::error::Error::CheckWalHistory { .. })
            ),
            "{set_writable} {entry_id:?}: {error:?}"
        );
        crash(engine, store).await;
    }

    let store = open_store(location.clone()).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_B, &table_dir_b, &[(SKIP_WAL_KEY, "true")])
        .await
        .unwrap();
    engine
        .set_region_role(REGION_B, RegionRole::Follower)
        .unwrap();
    let objects = wal_object_seqs(&location).await;
    engine
        .handle_request(REGION_B, catchup(true, Some(0)))
        .await
        .unwrap();
    assert_eq!(objects, wal_object_seqs(&location).await);
}

/// A catchup that makes a region writable with the last entry id its source reported hands the
/// region over to this node's WAL, whose location held no object when the store opened: the
/// catchup passes the WAL history check, the region opens again after a crash right after it,
/// its new entries take ids above the entry id its source reported, and after another crash the
/// region opens with every row.
#[tokio::test]
async fn test_catchup_with_reported_entry_id_hands_the_region_over() {
    let mut env = TestEnv::with_prefix("object-store-wal-handoff").await;
    // Seals on its own, as a datanode's store does.
    let config = ObjectStoreWalConfig {
        flush_interval: Duration::from_millis(10),
        ..store_config(AckMode::Durable)
    };
    let open_store = |object_store: ObjectStore| {
        let config = config.clone();
        async move {
            ObjectStoreLogStore::try_new(object_store, &config, 0, FIXED_DIRECTORY_GENERATION)
                .await
                .unwrap()
        }
    };
    let source = open_store(memory_store()).await;
    let engine = new_engine(&mut env, source).await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;
    // One durable append per row puts the flushed entry id in a later object of the source than
    // a fresh destination reaches with its first writes without the hand-off.
    for row in 0..5 {
        put_rows(&engine, REGION_A, rows(&schema, row, row + 1)).await;
    }
    flush_region(&engine, REGION_A, None).await;
    let reported_entry_id = region(&engine, REGION_A).version().flushed_entry_id;
    engine.stop().await.unwrap();
    drop(engine);

    let location = memory_store();
    let store = open_store(location.clone()).await;
    let engine = new_engine(&mut env, store.clone()).await;
    engine
        .handle_request(
            REGION_A,
            RegionRequest::Open(RegionOpenRequest {
                skip_wal_replay: true,
                ..open_request(&table_dir)
            }),
        )
        .await
        .unwrap();
    engine
        .handle_request(
            REGION_A,
            RegionRequest::Catchup(RegionCatchupRequest {
                set_writable: true,
                candidate_lease_id: Some(CANDIDATE_LEASE_ID),
                entry_id: Some(reported_entry_id),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert!(region(&engine, REGION_A).is_writable());
    // The hand-off's object alone holds the region's history here after a crash.
    crash(engine, store).await;
    let store = open_store(location.clone()).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    put_rows(&engine, REGION_A, rows(&schema, 5, 8)).await;
    let last_entry_id = region(&engine, REGION_A)
        .version_control
        .current()
        .last_entry_id;
    assert!(last_entry_id > reported_entry_id, "{last_entry_id}");
    let rows_before = scan_rows(&engine, REGION_A).await;
    crash(engine, store).await;

    let store = open_store(location).await;
    let engine = new_engine(&mut env, store).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(rows_before, scan_rows(&engine, REGION_A).await);
    assert_eq!(8, engine.get_region_statistic(REGION_A).unwrap().num_rows);
}

#[tokio::test]
async fn test_open_region_fails_when_its_watermark_is_above_the_wal_objects() {
    let mut env = TestEnv::with_prefix("object-store-wal-watermark-above").await;
    let store = open_store(&memory_store(), AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir_a, schema_a) = create_region(&engine, REGION_A, &[]).await;
    let (table_dir_b, schema_b) = create_region(&engine, REGION_B, &[]).await;
    // Region A flushes its entry of object 2, region B is truncated after its
    // entry of object 3.
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema_a, 0, 2))])
        .await;
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema_a, 2, 4))])
        .await;
    flush_region(&engine, REGION_A, None).await;
    writer
        .put_and_seal(&engine, vec![(REGION_B, rows(&schema_b, 0, 2))])
        .await;
    engine
        .handle_request(
            REGION_B,
            RegionRequest::Truncate(RegionTruncateRequest::All),
        )
        .await
        .unwrap();
    let manifest_a = region(&engine, REGION_A).manifest_ctx.manifest().await;
    assert_eq!(entry_id(2, 1), manifest_a.flushed_entry_id);
    let manifest_b = region(&engine, REGION_B).manifest_ctx.manifest().await;
    assert_eq!(Some(entry_id(3, 1)), manifest_b.truncated_entry_id);
    engine.stop().await.unwrap();
    drop(engine);
    drop(writer);
    drop(store);

    // The other location holds the start object 0 and object 1 of region C.
    let other_location = memory_store();
    let store = open_store(&other_location, AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let region_c = RegionId::new(1, 3);
    let (table_dir_c, schema_c) = create_region(&engine, region_c, &[]).await;
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(&engine, vec![(region_c, rows(&schema_c, 0, 3))])
        .await;
    engine.stop().await.unwrap();
    drop(engine);
    drop(writer);
    drop(store);

    // Its prefix held entries only in objects below 2, so neither watermark
    // can name one of its objects, while region C, whose history it holds,
    // opens. Every start adds a start object, which holds no entry, so a
    // second start after the refused one refuses the regions as well.
    for _ in 0..2 {
        let store = open_store(&other_location, AckMode::Durable).await;
        let engine = new_engine(&mut env, store.clone()).await;
        for (region_id, table_dir, watermark) in [
            (REGION_A, &table_dir_a, entry_id(2, 1)),
            (REGION_B, &table_dir_b, entry_id(3, 1)),
        ] {
            let err = open_region(&engine, region_id, table_dir, &[])
                .await
                .unwrap_err();
            let reason = format!(
                "its watermark, entry {watermark}, names object {}, but the prefix held entries only in objects below 2 when the prefix was listed",
                watermark >> 20
            );
            assert_missing_history(&err, region_id, &reason);
            assert!(!engine.is_region_exists(region_id));
        }
        open_region(&engine, region_c, &table_dir_c, &[])
            .await
            .unwrap();
        assert_eq!(3, engine.get_region_statistic(region_c).unwrap().num_rows);
        engine.stop().await.unwrap();
        drop(engine);
        drop(store);
    }
}

#[tokio::test]
async fn test_reopen_after_collection_left_only_the_newest_object() {
    let mut env = TestEnv::with_prefix("object-store-wal-newest-object").await;
    let object_store = memory_store();
    let store = open_store(&object_store, AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir_a, schema_a) = create_region(&engine, REGION_A, &[]).await;
    let (table_dir_b, schema_b) = create_region(&engine, REGION_B, &[]).await;
    // Region A flushes object 1; object 2 of region B carries the boundary
    // past it, so once region B flushes too only object 2 is left.
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema_a, 0, 2))])
        .await;
    flush_region(&engine, REGION_A, None).await;
    writer
        .put_and_seal(&engine, vec![(REGION_B, rows(&schema_b, 0, 3))])
        .await;
    flush_region(&engine, REGION_B, None).await;
    wait_for_collection(&store).await;
    assert_eq!(vec![2], wal_object_seqs(&object_store).await);
    engine.stop().await.unwrap();
    drop(engine);
    drop(writer);
    drop(store);

    // The object region A flushed is gone, but the newest object stays and
    // keeps the next sequence above it, so both regions open.
    let store = open_store(&object_store, AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir_a, &[])
        .await
        .unwrap();
    open_region(&engine, REGION_B, &table_dir_b, &[])
        .await
        .unwrap();
    assert_eq!(
        entry_id(1, 1),
        region_recovery_state(&engine, REGION_A)
            .await
            .flushed_entry_id
    );
    assert_eq!(2, engine.get_region_statistic(REGION_A).unwrap().num_rows);
    assert_eq!(3, engine.get_region_statistic(REGION_B).unwrap().num_rows);
}

#[rstest]
#[case(AckMode::Durable)]
#[case(AckMode::Enqueued)]
#[tokio::test]
async fn test_entry_ids_continue_across_two_restarts(#[case] ack_mode: AckMode) {
    let mut env = TestEnv::with_prefix("object-store-wal-two-restarts").await;
    let object_store = memory_store();
    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;

    // The entry of object 1 is flushed, the entry of object 2 is not.
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema, 0, 2))])
        .await;
    flush_region(&engine, REGION_A, None).await;
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema, 2, 4))])
        .await;
    assert_eq!(entry_id(2, 1), latest(&store, REGION_A));
    engine.stop().await.unwrap();
    drop(engine);
    drop(writer);
    drop(store);

    // The first restart writes start object 3 and replays the entry of
    // object 2 only.
    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(
        RegionRecoveryState {
            flushed_entry_id: entry_id(1, 1),
            last_entry_id: entry_id(2, 1),
            topic_latest_entry_id: entry_id(1, 1),
            manifest_flushed_entry_id: entry_id(1, 1),
            memtable_rows: 2,
        },
        region_recovery_state(&engine, REGION_A).await
    );
    assert_eq!(4, engine.get_region_statistic(REGION_A).unwrap().num_rows);

    // The sequence continues at object 4, whose entry is flushed; the entry
    // of object 5 is not.
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema, 4, 6))])
        .await;
    assert_eq!(entry_id(4, 1), latest(&store, REGION_A));
    assert_eq!(
        entry_id(4, 1),
        region_recovery_state(&engine, REGION_A).await.last_entry_id
    );
    flush_region(&engine, REGION_A, None).await;
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema, 6, 8))])
        .await;
    assert_eq!(entry_id(5, 1), latest(&store, REGION_A));
    let rows_before = scan_rows(&engine, REGION_A).await;
    engine.stop().await.unwrap();
    drop(engine);
    drop(writer);
    drop(store);

    // The second restart replays the entry of object 5 only.
    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(
        RegionRecoveryState {
            flushed_entry_id: entry_id(4, 1),
            last_entry_id: entry_id(5, 1),
            topic_latest_entry_id: entry_id(4, 1),
            manifest_flushed_entry_id: entry_id(4, 1),
            memtable_rows: 2,
        },
        region_recovery_state(&engine, REGION_A).await
    );
    assert_eq!(entry_id(5, 1), latest(&store, REGION_A));
    assert_eq!(rows_before, scan_rows(&engine, REGION_A).await);
    assert_eq!(8, engine.get_region_statistic(REGION_A).unwrap().num_rows);
    assert_eq!(
        8,
        region(&engine, REGION_A)
            .version_control
            .committed_sequence()
    );
}

/// Sends a put without asserting its result.
async fn try_put(
    engine: &MitoEngine,
    region_id: RegionId,
    rows: Rows,
) -> std::result::Result<(), BoxedError> {
    engine
        .handle_request(
            region_id,
            RegionRequest::Put(RegionPutRequest {
                skip_wal: false,
                rows,
                hint: None,
                partition_expr_version: None,
            }),
        )
        .await
        .map(|_| ())
}

#[tokio::test]
async fn test_reopen_after_a_failed_create_shows_only_the_acknowledged_write() {
    let mut env = TestEnv::with_prefix("object-store-wal-failed-create").await;
    let object_store = memory_store();
    let store = open_store(&object_store, AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;
    let key_rows = |value| Rows {
        schema: schema.clone(),
        rows: build_rows_for_key("k", 0, 1, value),
    };

    // Object 1 is stored, but its create is reported as failed, so the write
    // fails.
    let failed = {
        let engine = engine.clone();
        let rows = key_rows(1);
        tokio::spawn(async move { try_put(&engine, REGION_A, rows).await })
    };
    tokio::time::timeout(WAIT, store.wait_for_admitted_appends(1))
        .await
        .unwrap()
        .unwrap();
    store.fail_next_create_after_write();
    store.seal_open_batch().await.unwrap_err();
    assert!(failed.await.unwrap().is_err());
    assert_eq!(vec![0, 1], wal_object_seqs(&object_store).await);
    assert_eq!(0, latest(&store, REGION_A));

    assert_eq!(
        1,
        region(&engine, REGION_A)
            .version_control
            .current()
            .last_sequence
    );
    assert_eq!(
        0,
        region(&engine, REGION_A)
            .version_control
            .committed_sequence()
    );

    // Write the same key and timestamp with a higher sequence in object 2.
    let mut writer = SealedWriter {
        store: store.clone(),
        admitted: 1,
    };
    writer
        .put_and_seal(&engine, vec![(REGION_A, key_rows(2))])
        .await;
    // Object 2 carries the boundary past the start object, which is
    // collected.
    wait_for_collection(&store).await;
    assert_eq!(vec![1, 2], wal_object_seqs(&object_store).await);
    assert_eq!(entry_id(2, 1), latest(&store, REGION_A));
    let region_a = region(&engine, REGION_A);
    assert_eq!(2, region_a.version_control.committed_sequence());
    let expected = "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| k     | 2.0     | 1970-01-01T00:00:00 |
+-------+---------+---------------------+";
    assert_eq!(expected, scan_rows(&engine, REGION_A).await);

    engine.stop().await.unwrap();
    drop(engine);
    drop(writer);
    drop(store);

    // Object 1 is off the chain, so only the acknowledged write replays.
    let store = open_store(&object_store, AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(
        RegionRecoveryState {
            last_entry_id: entry_id(2, 1),
            memtable_rows: 1,
            ..EMPTY_RECOVERY_STATE
        },
        region_recovery_state(&engine, REGION_A).await
    );
    assert_eq!(expected, scan_rows(&engine, REGION_A).await);
}

/// Requests a flush of the region in the background and returns its handle;
/// the result is up to the caller.
fn spawn_flush(
    engine: &MitoEngine,
    region_id: RegionId,
) -> tokio::task::JoinHandle<std::result::Result<(), BoxedError>> {
    let engine = engine.clone();
    tokio::spawn(async move {
        engine
            .handle_request(
                region_id,
                RegionRequest::Flush(RegionFlushRequest {
                    row_group_size: None,
                    reason: None,
                }),
            )
            .await
            .map(|_| ())
    })
}

/// Seals the open batch in the background; with creates held, the seal
/// returns only once they are released.
fn spawn_seal(
    store: &Arc<ObjectStoreLogStore>,
) -> tokio::task::JoinHandle<log_store::error::Result<()>> {
    let store = store.clone();
    tokio::spawn(async move { store.seal_open_batch().await })
}

/// Waits until a testing hook of the store observes the state it waits for.
async fn wait_for(hook: impl Future<Output = log_store::error::Result<()>>) {
    tokio::time::timeout(WAIT, hook)
        .await
        .expect("the store must reach the state")
        .unwrap();
}

/// Tears the engine and its store down as a crash of the process would: the
/// store writes nothing more and fails every caller still waiting for it,
/// then the engine stops. Returns once nothing holds the store any more, so a
/// store reopened on the prefix never runs beside the old one.
async fn crash(engine: MitoEngine, store: Arc<ObjectStoreLogStore>) {
    store.crash().await;
    engine.stop().await.unwrap();
    drop(engine);
    let released = Arc::downgrade(&store);
    drop(store);
    tokio::time::timeout(WAIT, async {
        while released.strong_count() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("nothing may hold the crashed store");
}

#[tokio::test]
async fn test_flush_waits_until_the_wal_is_durable() {
    let mut env = TestEnv::with_prefix("object-store-wal-flush-barrier").await;
    let object_store = memory_store();
    let store = open_store(&object_store, AckMode::Enqueued).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (_, schema) = create_region(&engine, REGION_A, &[]).await;

    // The write is acknowledged on admission; its object is not created
    // while creates are held.
    store.hold_creates();
    put_rows(&engine, REGION_A, rows(&schema, 0, 3)).await;
    assert_eq!(
        RegionRecoveryState {
            last_entry_id: entry_id(1, 1),
            memtable_rows: 3,
            ..EMPTY_RECOVERY_STATE
        },
        region_recovery_state(&engine, REGION_A).await
    );
    assert_eq!(0, latest(&store, REGION_A));

    // The flush writes its SST, then waits for the entry to be durable
    // before it records the entry as flushed in the manifest.
    let flush = spawn_flush(&engine, REGION_A);
    let seal = spawn_seal(&store);
    wait_for(store.wait_for_parked_creates(1)).await;
    wait_for(store.wait_for_durability_waits(1)).await;
    assert!(!flush.is_finished());
    assert!(!seal.is_finished());
    assert_eq!(
        0,
        region_recovery_state(&engine, REGION_A)
            .await
            .manifest_flushed_entry_id
    );
    assert_eq!(vec![0], wal_object_seqs(&object_store).await);

    store.release_creates();
    tokio::time::timeout(WAIT, seal)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, flush)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(entry_id(1, 1), latest(&store, REGION_A));
    assert_eq!(
        RegionRecoveryState {
            flushed_entry_id: entry_id(1, 1),
            last_entry_id: entry_id(1, 1),
            topic_latest_entry_id: entry_id(1, 1),
            manifest_flushed_entry_id: entry_id(1, 1),
            memtable_rows: 0,
        },
        region_recovery_state(&engine, REGION_A).await
    );
    assert_eq!(3, engine.get_region_statistic(REGION_A).unwrap().num_rows);
}

/// A region that a catchup made writable and that awaits its Leader lease, holding rows 0..3:
/// durable ones, or with `AckMode::Enqueued` ones acknowledged on admission whose object is not
/// created while creates are held.
struct WaitingRegion {
    env: TestEnv,
    location: ObjectStore,
    store: Arc<ObjectStoreLogStore>,
    engine: MitoEngine,
    schema: Vec<api::v1::ColumnSchema>,
    table_dir: String,
    waiting: MitoRegionRef,
}

async fn waiting_region(prefix: &str, ack_mode: AckMode) -> WaitingRegion {
    let mut env = TestEnv::with_prefix(prefix).await;
    let location = memory_store();
    let store = open_store(&location, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    engine.require_write_lease();
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;
    promote_to_await_leader_lease(&engine, REGION_A).await;
    if ack_mode == AckMode::Enqueued {
        store.hold_creates();
        put_rows(&engine, REGION_A, rows(&schema, 0, 3)).await;
    } else {
        SealedWriter::new(&store)
            .put_and_seal(&engine, vec![(REGION_A, rows(&schema, 0, 3))])
            .await;
    }
    let waiting = region(&engine, REGION_A);
    WaitingRegion {
        env,
        location,
        store,
        engine,
        schema,
        table_dir,
        waiting,
    }
}

type CatchupHandle = tokio::task::JoinHandle<Result<api::region::RegionResponse, BoxedError>>;

fn spawn_catchup(engine: &MitoEngine, set_writable: bool, entry_id: Option<u64>) -> CatchupHandle {
    let engine = engine.clone();
    tokio::spawn(async move {
        let request = RegionCatchupRequest {
            set_writable,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            entry_id,
            ..Default::default()
        };
        engine
            .handle_request(REGION_A, RegionRequest::Catchup(request))
            .await
    })
}

async fn catchup_result(catchup: CatchupHandle) -> Result<api::region::RegionResponse, BoxedError> {
    tokio::time::timeout(WAIT, catchup).await.unwrap().unwrap()
}

/// Starts a catchup of a region with held creates and returns it, and the seal of the held batch,
/// once the catchup waits for that batch to be durable.
async fn spawn_catchup_waiting_for_durability(
    w: &WaitingRegion,
    set_writable: bool,
) -> (
    CatchupHandle,
    tokio::task::JoinHandle<log_store::error::Result<()>>,
) {
    let catchup = spawn_catchup(&w.engine, set_writable, None);
    let seal = spawn_seal(&w.store);
    wait_for(w.store.wait_for_parked_creates(1)).await;
    wait_for(w.store.wait_for_durability_waits(1)).await;
    (catchup, seal)
}

/// Lets the held batch be created, which ends the durability wait.
async fn release_held_batch(
    store: &ObjectStoreLogStore,
    seal: tokio::task::JoinHandle<log_store::error::Result<()>>,
) {
    store.release_creates();
    tokio::time::timeout(WAIT, seal)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// Grants a Leader lease of a heartbeat sent at `sent_at`.
fn grant_leader_lease(engine: &MitoEngine, sent_at: Instant, deadline: Instant) -> bool {
    engine
        .set_region_role_with_lease(REGION_A, RegionRole::Leader, sent_at, deadline, None)
        .unwrap()
}

async fn memtable_rows(engine: &MitoEngine) -> u64 {
    region_recovery_state(engine, REGION_A).await.memtable_rows
}

/// Checks the first heartbeat after recovering the three durable rows of [`REGION_A`].
fn assert_replayed_heartbeat_stats(engine: &MitoEngine) {
    let live = engine.region_statistic(REGION_A).unwrap();
    assert_eq!(3, live.num_rows);
    assert!(live.memtable_size > 0);
    let heartbeat = engine.heartbeat_statistic(REGION_A).unwrap();
    assert_eq!(live.num_rows, heartbeat.num_rows);
    assert_eq!(live.memtable_size, heartbeat.memtable_size);
    assert_eq!(live.min_timestamp, heartbeat.min_timestamp);
    assert_eq!(live.max_timestamp, heartbeat.max_timestamp);
}

/// Writes row 3 to [REGION_A] without the WAL.
async fn put_row_without_wal(engine: &MitoEngine, schema: &[api::v1::ColumnSchema]) {
    let request = RegionPutRequest {
        skip_wal: true,
        rows: rows(schema, 3, 4),
        hint: None,
        partition_expr_version: None,
    };
    engine
        .handle_request(REGION_A, RegionRequest::Put(request))
        .await
        .unwrap();
}

/// Asserts that a catchup failed because its replay ended below the entries it had to reach.
fn assert_replay_short(error: &BoxedError) {
    assert!(
        matches!(
            error.as_any().downcast_ref::<crate::error::Error>(),
            Some(crate::error::Error::Unexpected { reason, .. })
                if reason.contains("it was expected to replay to")
        ),
        "{error:?}"
    );
}

/// A Leader lease that arrives while a catchup again waits for the durability of the entries the
/// region acknowledged does not promote the region and ends no wait, nor does a StagingLeader
/// lease, and a second catchup meanwhile answers busy. If the wait fails, the region keeps its
/// instance with its rows and a later lease promotes it; otherwise the instance the catchup
/// replayed into replaces it and becomes writable when the catchup ends.
#[rstest]
#[case::wait_fails(true)]
#[case::wait_succeeds(false)]
#[tokio::test]
async fn test_leader_lease_during_durability_wait_does_not_promote(#[case] wait_fails: bool) {
    let w = waiting_region(
        "object-store-wal-lease-during-durability-wait",
        AckMode::Enqueued,
    )
    .await;
    let (engine, waiting) = (&w.engine, &w.waiting);
    let sent_before_catchup = Instant::now();
    let (catchup, seal) = spawn_catchup_waiting_for_durability(&w, true).await;

    let deadline = Instant::now() + WAIT;
    assert!(!grant_leader_lease(engine, Instant::now(), deadline));
    // The demoted instance stays registered while the catchup runs.
    assert!(Arc::ptr_eq(waiting, &region(engine, REGION_A)));
    assert!(waiting.is_follower());
    assert!(waiting.manifest_ctx.awaits_leader_lease());
    engine
        .set_region_role_with_lease(
            REGION_A,
            RegionRole::StagingLeader,
            Instant::now(),
            deadline,
            None,
        )
        .unwrap();
    assert!(waiting.is_follower());
    assert!(waiting.manifest_ctx.awaits_leader_lease());
    let error = catchup_result(spawn_catchup(engine, true, None))
        .await
        .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");

    if wait_fails {
        w.store.crash().await;
        let error = catchup_result(catchup).await.unwrap_err();
        assert!(
            matches!(
                error.as_any().downcast_ref::<crate::error::Error>(),
                Some(crate::error::Error::WaitWalDurable { .. })
            ),
            "{error:?}"
        );
        assert!(seal.await.unwrap().is_err());
        assert!(!engine.is_region_catching_up(REGION_A));
        // The region keeps its instance. The failed catchup no longer holds leases back: one sent
        // before it still does not promote the region, one sent after it does.
        assert!(Arc::ptr_eq(waiting, &region(engine, REGION_A)));
        assert!(!grant_leader_lease(engine, sent_before_catchup, deadline));
        assert!(waiting.is_follower());
        assert!(grant_leader_lease(engine, Instant::now(), deadline));
        assert!(waiting.is_writable());
    } else {
        assert!(!catchup.is_finished());
        release_held_batch(&w.store, seal).await;
        catchup_result(catchup).await.unwrap();
        let caught_up = region(engine, REGION_A);
        assert!(!Arc::ptr_eq(waiting, &caught_up));
        assert!(caught_up.is_writable());
        // The leases held back during the wait end no wait: the catchup's promotion starts one.
        assert!(caught_up.manifest_ctx.awaits_leader_lease());
    }
    assert_eq!(3, memtable_rows(engine).await);
}

/// A manifest version that another writer published before a catchup again does not keep the
/// region's instance: the replacement opens from that version. Without `set_writable` the
/// replacement stays a follower and ignores a Leader lease of a heartbeat sent before the swap,
/// while it replayed; a later lease promotes it.
#[tokio::test]
async fn test_catchup_again_replaces_region_behind_published_manifest() {
    let w = waiting_region("object-store-wal-catchup-again-foreign", AckMode::Enqueued).await;
    let engine = &w.engine;
    let version = next_manifest_version(&w.waiting).await;
    let region_dir = region_dir_from_table_dir(&w.table_dir, REGION_A, PathType::Bare);
    publish_delta(
        &w.env.get_object_store().unwrap(),
        &region_dir,
        version,
        encode_delta(nop_action()).await,
    )
    .await;
    let (catchup, seal) = spawn_catchup_waiting_for_durability(&w, false).await;
    let sent_during_replay = Instant::now();
    release_held_batch(&w.store, seal).await;
    catchup_result(catchup).await.unwrap();

    let caught_up = region(engine, REGION_A);
    assert!(!Arc::ptr_eq(&w.waiting, &caught_up));
    assert_eq!(version, caught_up.manifest_ctx.manifest_version().await);
    assert_eq!(3, memtable_rows(engine).await);
    let deadline = Instant::now() + WAIT;
    assert!(!grant_leader_lease(engine, sent_during_replay, deadline));
    assert!(caught_up.is_follower());
    assert!(grant_leader_lease(engine, Instant::now(), deadline));
    assert!(caught_up.is_writable());
}

/// A catchup again with `set_writable` and the entry id its source reported hands the region over
/// and commits the next manifest version before it replaces the region: the replacement holds that
/// version, the replaced instance does not, and the hand-off's record lies above the reported
/// entry id.
#[tokio::test]
async fn test_catchup_again_hands_over_and_commits_before_the_swap() {
    let w = waiting_region("object-store-wal-catchup-again-commit", AckMode::Durable).await;
    let engine = &w.engine;
    let version = next_manifest_version(&w.waiting).await;
    // Above every entry of the region, so only the hand-off puts its new entries above it.
    let reported_entry_id = entry_id(100, 1);
    let request = RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        entry_id: Some(reported_entry_id),
        checkpoint: Some(ReplayCheckpoint {
            entry_id: reported_entry_id,
            metadata_entry_id: None,
        }),
        ..Default::default()
    };
    let catchup = {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .handle_request(REGION_A, RegionRequest::Catchup(request))
                .await
        })
    };
    // The store seals no batch on its own, and the hand-off answers once its record is durable.
    tokio::time::timeout(WAIT, async {
        while !catchup.is_finished() {
            w.store.seal_open_batch().await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    catchup_result(catchup).await.unwrap();

    let caught_up = region(engine, REGION_A);
    assert!(!Arc::ptr_eq(&w.waiting, &caught_up));
    assert!(caught_up.is_writable());
    assert_eq!(version, caught_up.manifest_ctx.manifest_version().await);
    assert_eq!(version, next_manifest_version(&w.waiting).await);
    // The hand-off's record went into an object above the reported entry id; the end of the
    // replay raises the next object sequence too, but writes no object.
    let seqs = wal_object_seqs(&w.location).await;
    assert!(seqs.iter().any(|seq| *seq > 100), "{seqs:?}");
}

/// A catchup again whose commit conflicts with a version another writer published while it
/// replayed keeps the region's instance with its rows and fails retryably; a retry opens the
/// replacement from that version and replaces the region.
#[tokio::test]
async fn test_catchup_again_commit_conflict_keeps_the_region() {
    let w = waiting_region("object-store-wal-catchup-again-conflict", AckMode::Enqueued).await;
    let (engine, waiting) = (&w.engine, &w.waiting);
    let version = next_manifest_version(waiting).await;
    let (catchup, seal) = spawn_catchup_waiting_for_durability(&w, true).await;
    // Other content than the catchup's empty edit.
    let other = RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
        timestamp_ms: Some(1),
        ..Default::default()
    }));
    let region_dir = region_dir_from_table_dir(&w.table_dir, REGION_A, PathType::Bare);
    publish_delta(
        &w.env.get_object_store().unwrap(),
        &region_dir,
        version,
        encode_delta(other).await,
    )
    .await;
    release_held_batch(&w.store, seal).await;

    let error = catchup_result(catchup).await.unwrap_err();
    assert!(
        matches!(
            error.as_any().downcast_ref::<crate::error::Error>(),
            Some(crate::error::Error::ManifestVersionConflict { .. })
        ),
        "{error:?}"
    );
    assert!(error.retry_hint().is_retryable(), "{error:?}");
    assert!(!engine.is_region_catching_up(REGION_A));
    assert!(Arc::ptr_eq(waiting, &region(engine, REGION_A)));
    assert!(waiting.is_follower());
    assert_eq!(3, memtable_rows(engine).await);

    catchup_result(spawn_catchup(engine, true, None))
        .await
        .unwrap();
    let caught_up = region(engine, REGION_A);
    assert!(!Arc::ptr_eq(waiting, &caught_up));
    assert!(caught_up.is_writable());
    assert_eq!(version + 1, caught_up.manifest_ctx.manifest_version().await);
}

/// What happens to the waiting region while its catchup again waits for durability.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Interference {
    /// It becomes writable and acknowledges a write without the WAL.
    SkipWalWrite,
    /// It commits a manifest action of its own.
    OwnCommit,
    /// It is fenced for a reload.
    ReloadPending,
    /// It is closed, and the wait then succeeds.
    Close,
    /// It is closed, and the wait then fails.
    CloseWaitFails,
}

/// A catchup again keeps the region's instance and answers busy if, while the replacement
/// replayed, the instance took a write without the WAL, committed, or was fenced for a reload:
/// the replay may miss the write, and the replacement the commit. A region closed meanwhile is not
/// registered again, also when the wait fails, and the catchup answers RegionNotFound.
#[rstest]
#[case::skip_wal_write(Interference::SkipWalWrite)]
#[case::own_commit(Interference::OwnCommit)]
#[case::reload_pending(Interference::ReloadPending)]
#[case::close(Interference::Close)]
#[case::close_wait_fails(Interference::CloseWaitFails)]
#[tokio::test]
async fn test_catchup_again_region_changed_during_durability_wait(
    #[case] interference: Interference,
) {
    let w = waiting_region("object-store-wal-catchup-again-changed", AckMode::Enqueued).await;
    let (engine, waiting) = (&w.engine, &w.waiting);
    let (catchup, seal) = spawn_catchup_waiting_for_durability(&w, true).await;

    match interference {
        Interference::SkipWalWrite => {
            // Stands in for an edit that fails while the region is Editing: the registered
            // instance becomes writable during the replay and acknowledges a write.
            engine
                .set_region_role(REGION_A, RegionRole::Leader)
                .unwrap();
            put_row_without_wal(engine, &w.schema).await;
        }
        Interference::OwnCommit => {
            let mut manager = waiting.manifest_ctx.manifest_manager.write().await;
            manager.update(nop_action(), false).await.unwrap();
        }
        Interference::ReloadPending => {
            let mut manager = waiting.manifest_ctx.manifest_manager.write().await;
            waiting
                .manifest_ctx
                .fence_for_reload(&mut manager, REGION_A)
                .await;
        }
        Interference::Close | Interference::CloseWaitFails => {
            let request = RegionRequest::Close(RegionCloseRequest::default());
            engine.handle_request(REGION_A, request).await.unwrap();
        }
    }
    if interference == Interference::CloseWaitFails {
        w.store.crash().await;
        assert!(seal.await.unwrap().is_err());
    } else {
        release_held_batch(&w.store, seal).await;
    }
    let error = catchup_result(catchup).await.unwrap_err();
    match interference {
        Interference::SkipWalWrite => {
            assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
            assert!(!engine.is_region_catching_up(REGION_A));
            assert!(Arc::ptr_eq(waiting, &region(engine, REGION_A)));
            assert_eq!(4, memtable_rows(engine).await);
        }
        Interference::OwnCommit => {
            assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
            assert!(!engine.is_region_catching_up(REGION_A));
            assert!(Arc::ptr_eq(waiting, &region(engine, REGION_A)));
            assert_eq!(3, memtable_rows(engine).await);
        }
        Interference::ReloadPending => {
            assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
            // The worker reloads the kept, fenced instance once the catchup ends.
            wait_until(|| is_replaced(engine, waiting)).await;
            assert!(!engine.is_region_catching_up(REGION_A));
            assert_eq!(3, memtable_rows(engine).await);
        }
        Interference::Close | Interference::CloseWaitFails => {
            assert_eq!(StatusCode::RegionNotFound, error.status_code(), "{error:?}");
            assert!(!engine.is_region_catching_up(REGION_A));
            assert!(engine.get_region(REGION_A).is_none());
            assert!(!waiting.is_writable());
        }
    }
}

/// A successful catchup again replaces the region with an instance that holds only the rows its
/// WAL replays: an unflushed row written without the WAL is dropped.
#[tokio::test]
async fn test_catchup_again_drops_rows_written_without_wal() {
    let w = waiting_region("object-store-wal-catchup-again-skip-wal", AckMode::Durable).await;
    let engine = &w.engine;
    put_row_without_wal(engine, &w.schema).await;
    assert_eq!(4, memtable_rows(engine).await);

    catchup_result(spawn_catchup(engine, true, None))
        .await
        .unwrap();
    assert!(is_replaced(engine, &w.waiting));
    assert_eq!(3, memtable_rows(engine).await);
    assert_replayed_heartbeat_stats(engine);
}

/// A catchup again whose replay falls short keeps the region's instance with its rows, and a
/// manifest sync of the kept instance answers busy; a retry that reaches the leader's last entry
/// replaces it. The replay falls short of the leader's last entry, or, reading nothing past the
/// flushed entry, of the entries the region acknowledged.
#[rstest]
#[case::entry_beyond(false)]
#[case::empty_replay(true)]
#[tokio::test]
async fn test_catchup_again_failed_replay_keeps_rows(#[case] empty_replay: bool) {
    let w = waiting_region(
        "object-store-wal-catchup-again-failed-replay",
        AckMode::Durable,
    )
    .await;
    let (engine, waiting) = (&w.engine, &w.waiting);
    let last_entry_id = waiting.version_control.current().last_entry_id;
    let error = if empty_replay {
        let (entry_sender, entry_receiver) = tokio::sync::mpsc::channel(1);
        let (start_sender, _start_receiver) = tokio::sync::oneshot::channel();
        let (request, response) = WorkerRequest::new_catchup_region_request(
            REGION_A,
            RegionCatchupRequest {
                set_writable: true,
                candidate_lease_id: Some(CANDIDATE_LEASE_ID),
                ..Default::default()
            },
            Some(WalEntryReceiver::new(entry_receiver, start_sender)),
            None,
        );
        // The replay reads no entry.
        drop(entry_sender);
        let workers = &engine.inner.workers;
        workers.submit_to_worker(REGION_A, request).await.unwrap();
        let result = tokio::time::timeout(WAIT, response).await.unwrap().unwrap();
        BoxedError::new(result.unwrap_err())
    } else {
        // The WAL holds no entry up to this one.
        let beyond = Some(last_entry_id + 10);
        catchup_result(spawn_catchup(engine, true, beyond))
            .await
            .unwrap_err()
    };
    assert_replay_short(&error);
    assert!(Arc::ptr_eq(waiting, &region(engine, REGION_A)));
    assert!(waiting.is_follower());
    assert!(!engine.is_region_catching_up(REGION_A));
    assert_eq!(3, memtable_rows(engine).await);
    let version = waiting.manifest_ctx.manifest_version().await;
    let error = engine
        .sync_region(REGION_A, RegionManifestInfo::mito(version, 0, 0).into())
        .await
        .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");

    catchup_result(spawn_catchup(engine, true, Some(last_entry_id)))
        .await
        .unwrap();
    let caught_up = region(engine, REGION_A);
    assert!(!Arc::ptr_eq(waiting, &caught_up));
    assert!(caught_up.is_writable());
    assert_eq!(3, memtable_rows(engine).await);
}

#[tokio::test]
async fn test_enqueued_crash_before_the_object_exists_replays_durable_entries() {
    let mut env = TestEnv::with_prefix("object-store-wal-enqueued-crash").await;
    let object_store = memory_store();
    let store = open_store(&object_store, AckMode::Enqueued).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;

    // The entry is acknowledged and a flush is attempted, but its object is
    // never created: the flush waits and the manifest keeps watermark 0.
    store.hold_creates();
    put_rows(&engine, REGION_A, rows(&schema, 0, 3)).await;
    assert_eq!(
        entry_id(1, 1),
        region_recovery_state(&engine, REGION_A).await.last_entry_id
    );
    let flush = spawn_flush(&engine, REGION_A);
    let seal = spawn_seal(&store);
    wait_for(store.wait_for_parked_creates(1)).await;
    wait_for(store.wait_for_durability_waits(1)).await;
    assert!(!flush.is_finished());
    assert_eq!(
        0,
        region_recovery_state(&engine, REGION_A)
            .await
            .manifest_flushed_entry_id
    );
    assert_eq!(vec![0], wal_object_seqs(&object_store).await);

    // The process dies with the create still held: the waiting flush and
    // the seal fail, and the object is never written.
    store.crash().await;
    assert!(flush.await.unwrap().is_err());
    assert!(seal.await.unwrap().is_err());
    crash(engine, store).await;
    assert_eq!(vec![0], wal_object_seqs(&object_store).await);

    // Nothing is durable, so nothing replays. The restart writes start
    // object 1 and the region's next entry lands in object 2; the lost entry
    // was inside the unpersisted backlog.
    let store = open_store(&object_store, AckMode::Enqueued).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(
        EMPTY_RECOVERY_STATE,
        region_recovery_state(&engine, REGION_A).await
    );
    assert_eq!(0, latest(&store, REGION_A));
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema, 3, 5))])
        .await;
    assert_eq!(entry_id(2, 1), latest(&store, REGION_A));
    assert_eq!(
        entry_id(2, 1),
        region_recovery_state(&engine, REGION_A).await.last_entry_id
    );
    // Opening the region recorded its watermark, so object 2 carries the
    // boundary past both start objects.
    wait_for_collection(&store).await;
    assert_eq!(vec![2], wal_object_seqs(&object_store).await);
    let rows_before = scan_rows(&engine, REGION_A).await;
    assert_eq!(2, engine.get_region_statistic(REGION_A).unwrap().num_rows);
    drop(writer);
    crash(engine, store).await;

    // The second restart replays the entry that became durable and skips
    // nothing: the manifest never named an entry that was not durable.
    let store = open_store(&object_store, AckMode::Enqueued).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(
        RegionRecoveryState {
            last_entry_id: entry_id(2, 1),
            memtable_rows: 2,
            ..EMPTY_RECOVERY_STATE
        },
        region_recovery_state(&engine, REGION_A).await
    );
    assert_eq!(entry_id(2, 1), latest(&store, REGION_A));
    assert_eq!(rows_before, scan_rows(&engine, REGION_A).await);
    assert_eq!(2, engine.get_region_statistic(REGION_A).unwrap().num_rows);
}

#[tokio::test]
async fn test_drop_cancels_a_flush_waiting_for_wal_durability() {
    let mut env = TestEnv::with_prefix("object-store-wal-flush-barrier-drop").await;
    let object_store = memory_store();
    let store = open_store(&object_store, AckMode::Enqueued).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (_, schema) = create_region(&engine, REGION_A, &[]).await;

    // The flush reaches the durability barrier and waits for a create that
    // is held.
    store.hold_creates();
    put_rows(&engine, REGION_A, rows(&schema, 0, 3)).await;
    let flush = spawn_flush(&engine, REGION_A);
    let seal = spawn_seal(&store);
    wait_for(store.wait_for_parked_creates(1)).await;
    wait_for(store.wait_for_durability_waits(1)).await;
    assert!(!flush.is_finished());

    // The drop cancels the flush instead of waiting behind the upload. Its
    // release of the region then waits for its own object, which is created
    // after the upload.
    let dropped = spawn_drop(&engine, REGION_A);
    assert!(
        tokio::time::timeout(WAIT, flush)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    wait_for(store.wait_for_parked_creates(2)).await;
    assert!(!dropped.is_finished());
    assert_eq!(vec![0], wal_object_seqs(&object_store).await);

    store.release_creates();
    tokio::time::timeout(WAIT, dropped)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!engine.is_region_exists(REGION_A));
    tokio::time::timeout(WAIT, seal)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

fn spawn_drop(
    engine: &MitoEngine,
    region_id: RegionId,
) -> tokio::task::JoinHandle<std::result::Result<(), BoxedError>> {
    let engine = engine.clone();
    tokio::spawn(async move {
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
            .map(|_| ())
    })
}

#[rstest]
#[case::graceful(false, false)]
#[case::abrupt(true, false)]
#[case::failed_release(false, true)]
#[tokio::test]
async fn test_restart_after_a_drop_collects_the_objects_of_the_dropped_region(
    #[case] abrupt: bool,
    #[case] release_fails: bool,
) {
    let mut env = TestEnv::with_prefix("object-store-wal-drop-restart").await;
    let object_store = memory_store();
    let store = open_store(&object_store, AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (_, schema_a) = create_region(&engine, REGION_A, &[]).await;
    let (table_dir_b, schema_b) = create_region(&engine, REGION_B, &[]).await;

    // Object 1 holds entries of both regions and object 2 of region A. The
    // drop releases region A in object 3, and region B, which is not
    // flushed, holds the boundary at object 1.
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(
            &engine,
            vec![
                (REGION_A, rows(&schema_a, 0, 2)),
                (REGION_B, rows(&schema_b, 0, 3)),
            ],
        )
        .await;
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema_a, 2, 4))])
        .await;
    if release_fails {
        store.fail_creates();
    }
    let dropped = tokio::time::timeout(WAIT, spawn_drop(&engine, REGION_A))
        .await
        .unwrap()
        .unwrap();
    // A drop whose release fails succeeds all the same, and the stop creates
    // the record in object 4.
    dropped.unwrap();
    assert!(!engine.is_region_exists(REGION_A));
    store.allow_creates();
    wait_for_collection(&store).await;
    let released_in = if release_fails { 4 } else { 3 };
    drop(writer);
    if abrupt {
        crash(engine, store).await;
    } else {
        engine.stop().await.unwrap();
        drop(engine);
        store.stop().await.unwrap();
        drop(store);
    }
    assert_eq!(
        vec![1, 2, released_in],
        wal_object_seqs(&object_store).await
    );

    // Nothing is written before the restart, and region A is never opened
    // again.
    let store = open_store(&object_store, AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_B, &table_dir_b, &[])
        .await
        .unwrap();

    // Once region B is flushed no object holds a live segment, and the next
    // object carries the boundary past all of them.
    flush_region(&engine, REGION_B, None).await;
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(&engine, vec![(REGION_B, rows(&schema_b, 3, 5))])
        .await;
    wait_for_collection(&store).await;
    assert_eq!(vec![released_in + 2], wal_object_seqs(&object_store).await);
    assert_eq!(5, engine.get_region_statistic(REGION_B).unwrap().num_rows);
}

#[rstest]
#[case(RegionTruncateRequest::All)]
#[case(RegionTruncateRequest::Unflushed)]
#[tokio::test]
async fn test_enqueued_truncate_waits_until_the_wal_is_durable(
    #[case] request: RegionTruncateRequest,
) {
    let mut env = TestEnv::with_prefix("object-store-wal-truncate-barrier").await;
    let object_store = memory_store();
    let store = open_store(&object_store, AckMode::Enqueued).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;

    // The entry is acknowledged and a truncate is attempted, but its object
    // is never created: the truncate waits and the manifest keeps frontier 0.
    store.hold_creates();
    put_rows(&engine, REGION_A, rows(&schema, 0, 3)).await;
    assert_eq!(
        entry_id(1, 1),
        region_recovery_state(&engine, REGION_A).await.last_entry_id
    );
    let truncate = {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .handle_request(REGION_A, RegionRequest::Truncate(request))
                .await
                .map(|_| ())
        })
    };
    let seal = spawn_seal(&store);
    wait_for(store.wait_for_parked_creates(1)).await;
    wait_for(store.wait_for_durability_waits(1)).await;
    assert!(!truncate.is_finished());
    let manifest = region(&engine, REGION_A).manifest_ctx.manifest().await;
    assert_eq!(0, manifest.flushed_entry_id);
    assert_eq!(None, manifest.truncated_entry_id);
    assert_eq!(vec![0], wal_object_seqs(&object_store).await);

    // The process dies with the create still held: the waiting truncate and
    // the seal fail.
    store.crash().await;
    assert!(truncate.await.unwrap().is_err());
    assert!(seal.await.unwrap().is_err());
    crash(engine, store).await;

    // Nothing is durable and the manifest names no entry, so the region
    // starts over after start object 1, and its next entry becomes durable
    // in object 2.
    let store = open_store(&object_store, AckMode::Enqueued).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(
        EMPTY_RECOVERY_STATE,
        region_recovery_state(&engine, REGION_A).await
    );
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema, 3, 5))])
        .await;
    assert_eq!(entry_id(2, 1), latest(&store, REGION_A));
    let rows_before = scan_rows(&engine, REGION_A).await;
    drop(writer);
    crash(engine, store).await;

    // The second restart replays the durable entry instead of skipping it.
    let store = open_store(&object_store, AckMode::Enqueued).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(
        RegionRecoveryState {
            last_entry_id: entry_id(2, 1),
            memtable_rows: 2,
            ..EMPTY_RECOVERY_STATE
        },
        region_recovery_state(&engine, REGION_A).await
    );
    assert_eq!(rows_before, scan_rows(&engine, REGION_A).await);
    assert_eq!(2, engine.get_region_statistic(REGION_A).unwrap().num_rows);
}

#[rstest]
#[case(RegionTruncateRequest::All)]
#[case(RegionTruncateRequest::Unflushed)]
#[tokio::test]
async fn test_enqueued_truncate_completes_once_the_wal_is_durable(
    #[case] request: RegionTruncateRequest,
) {
    let mut env = TestEnv::with_prefix("object-store-wal-truncate-durable").await;
    let object_store = memory_store();
    let store = open_store(&object_store, AckMode::Enqueued).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;
    let truncated_entry_id =
        matches!(request, RegionTruncateRequest::All).then_some(entry_id(1, 1));

    // The truncate waits for the acknowledged entry, then records it once
    // its object is created.
    store.hold_creates();
    put_rows(&engine, REGION_A, rows(&schema, 0, 3)).await;
    let truncate = {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .handle_request(REGION_A, RegionRequest::Truncate(request))
                .await
                .map(|_| ())
        })
    };
    let seal = spawn_seal(&store);
    wait_for(store.wait_for_parked_creates(1)).await;
    wait_for(store.wait_for_durability_waits(1)).await;
    assert!(!truncate.is_finished());
    store.release_creates();
    tokio::time::timeout(WAIT, seal)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, truncate)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let manifest = region(&engine, REGION_A).manifest_ctx.manifest().await;
    assert_eq!(entry_id(1, 1), manifest.flushed_entry_id);
    assert_eq!(truncated_entry_id, manifest.truncated_entry_id);
    assert_eq!(0, engine.get_region_statistic(REGION_A).unwrap().num_rows);
    engine.stop().await.unwrap();
    drop(engine);
    drop(store);

    // The restart replays nothing: the discarded rows stay discarded.
    let store = open_store(&object_store, AckMode::Enqueued).await;
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(
        RegionRecoveryState {
            flushed_entry_id: entry_id(1, 1),
            last_entry_id: entry_id(1, 1),
            topic_latest_entry_id: entry_id(1, 1),
            manifest_flushed_entry_id: entry_id(1, 1),
            memtable_rows: 0,
        },
        region_recovery_state(&engine, REGION_A).await
    );
    assert_eq!(0, engine.get_region_statistic(REGION_A).unwrap().num_rows);
}

#[tokio::test]
async fn test_flush_does_not_publish_a_frontier_for_a_lost_enqueued_backlog() {
    let mut env = TestEnv::with_prefix("object-store-wal-lost-backlog").await;
    let object_store = memory_store();
    let store = open_store(&object_store, AckMode::Enqueued).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (_, schema) = create_region(&engine, REGION_A, &[]).await;

    // The entry is acknowledged, then its create fails while stop has begun
    // but the stop command is not handled yet: the backlog is lost.
    store.hold_creates();
    store.fail_creates();
    put_rows(&engine, REGION_A, rows(&schema, 0, 3)).await;
    let seal = spawn_seal(&store);
    wait_for(store.wait_for_parked_creates(1)).await;
    store.begin_stop();
    store.release_creates();
    assert!(
        tokio::time::timeout(WAIT, seal)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert_eq!(vec![0], wal_object_seqs(&object_store).await);

    // A flush in that window fails at the barrier instead of recording the
    // lost entry as flushed.
    let flush = spawn_flush(&engine, REGION_A);
    assert!(
        tokio::time::timeout(WAIT, flush)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert_eq!(
        0,
        region_recovery_state(&engine, REGION_A)
            .await
            .manifest_flushed_entry_id
    );
    assert_eq!(
        engine
            .get_region_statistic(REGION_A)
            .unwrap()
            .ingested_parquet_bytes,
        0
    );
    assert!(store.stop().await.is_err());
}

/// An in-memory object store behind the retry layer object storage has in
/// production, whose writes fail with denied access while `denied` is set.
fn denying_store(denied: Arc<AtomicBool>) -> ObjectStore {
    let mock = MockLayerBuilder::default()
        .writer_factory(Arc::new(move |_, _, inner| {
            if denied.load(Ordering::SeqCst) {
                Box::new(DeniedWriter)
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    with_retry_layers(memory_store().layer(mock))
}

struct DeniedWriter;

impl oio::Write for DeniedWriter {
    async fn write(&mut self, _buffer: mock::Buffer) -> mock::Result<()> {
        Ok(())
    }

    async fn close(&mut self) -> mock::Result<mock::Metadata> {
        Err(mock::Error::new(
            mock::ErrorKind::PermissionDenied,
            "access denied",
        ))
    }

    async fn abort(&mut self) -> mock::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn test_enqueued_writes_fail_fast_while_the_object_store_refuses_the_backlog() {
    let mut env = TestEnv::with_prefix("object-store-wal-refused-backlog").await;
    let denied = Arc::new(AtomicBool::new(false));
    let store = open_store(&denying_store(denied.clone()), AckMode::Enqueued).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (_, schema) = create_region(&engine, REGION_A, &[]).await;

    // The write is acknowledged, then the object store denies the create of
    // its object, which the store keeps.
    denied.store(true, Ordering::SeqCst);
    put_rows(&engine, REGION_A, rows(&schema, 0, 3)).await;
    let seal = spawn_seal(&store);
    tokio::time::timeout(WAIT, async {
        while METRIC_OBJECT_STORE_WAL_FAILING.get() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the store must fail");

    // A later write fails at once with a retryable error that names the
    // refusal, and takes no entry id.
    let error = try_put(&engine, REGION_A, rows(&schema, 3, 5))
        .await
        .unwrap_err();
    assert_eq!(StatusCode::StorageUnavailable, error.status_code());
    assert_eq!(RetryHint::Retryable, error.retry_hint());
    assert!(
        format!("{error:?}").contains("PermissionDenied"),
        "{error:?}"
    );
    assert_eq!(
        entry_id(1, 1),
        region_recovery_state(&engine, REGION_A).await.last_entry_id
    );

    // A flush waits for the acknowledged entry instead of failing.
    let flush = spawn_flush(&engine, REGION_A);
    wait_for(store.wait_for_durability_waits(1)).await;
    assert!(!flush.is_finished());

    // Once the object store accepts writes again, the backlog is uploaded,
    // the flush records the entry and writes are accepted again.
    denied.store(false, Ordering::SeqCst);
    tokio::time::timeout(WAIT, seal)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, flush)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    put_rows(&engine, REGION_A, rows(&schema, 3, 5)).await;
    assert_eq!(
        RegionRecoveryState {
            flushed_entry_id: entry_id(1, 1),
            last_entry_id: entry_id(2, 1),
            topic_latest_entry_id: entry_id(1, 1),
            manifest_flushed_entry_id: entry_id(1, 1),
            memtable_rows: 2,
        },
        region_recovery_state(&engine, REGION_A).await
    );
}

#[rstest]
#[case(AckMode::Durable)]
#[case(AckMode::Enqueued)]
#[tokio::test]
async fn test_close_persists_bounded_release_without_losing_unflushed_rows(
    #[case] ack_mode: AckMode,
) {
    let mut env = TestEnv::with_prefix("close-bounded-release").await;
    let object_store = memory_store();
    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;
    let (other_dir, other_schema) = create_region(&engine, REGION_B, &[]).await;
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(
            &engine,
            vec![
                (REGION_A, rows(&schema, 0, 3)),
                (REGION_B, rows(&other_schema, 0, 2)),
            ],
        )
        .await;
    flush_region(&engine, REGION_A, None).await;
    writer
        .put_and_seal(&engine, vec![(REGION_A, rows(&schema, 3, 6))])
        .await;
    let expected = scan_rows(&engine, REGION_A).await;
    let expected_other = scan_rows(&engine, REGION_B).await;
    // Region B pins the shared object: reclaim-boundary recovery alone cannot
    // discard region A's flushed entries without the close release record.
    let before = wal_object_seqs(&object_store).await;
    tokio::time::timeout(WAIT, close_region(&engine, REGION_A))
        .await
        .unwrap();
    assert_eq!(before, wal_object_seqs(&object_store).await);
    // The close completes without an upload; sealing persists its bounded release.
    store.seal_open_batch().await.unwrap();
    drop(writer);
    crash(engine, store).await;
    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    // Recovery uses the release even before this region is reopened.
    let batches = store.read(&provider(REGION_A), 0).await.unwrap();
    let entries: Vec<_> = batches.try_collect().await.unwrap();
    assert_eq!(1, entries.iter().map(|batch| batch.len()).sum::<usize>());
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(expected, scan_rows(&engine, REGION_A).await);
    open_region(&engine, REGION_B, &other_dir, &[])
        .await
        .unwrap();
    assert_eq!(expected_other, scan_rows(&engine, REGION_B).await);
    engine.stop().await.unwrap();
}

#[rstest]
#[case::local_tail(true)]
#[case::foreign_tail(false)]
#[tokio::test]
async fn test_close_bounded_release_preserves_pending_tails(
    #[case] local_tail: bool,
    #[values(AckMode::Durable, AckMode::Enqueued)] ack_mode: AckMode,
) {
    let mut env = TestEnv::with_prefix("close-pending-tails")
        .await
        .with_node_id(0);
    let object_store = memory_store();
    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;
    let (_, other_schema) = create_region(&engine, REGION_B, &[]).await;
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(
            &engine,
            vec![
                (REGION_A, rows(&schema, 0, 1)),
                (REGION_B, rows(&other_schema, 0, 1)),
            ],
        )
        .await;
    for i in 1..3 {
        writer
            .put_and_seal(&engine, vec![(REGION_A, rows(&schema, i, i + 1))])
            .await;
    }
    // A foreign tail with a lower bound must not cap this node's release.
    let mut tails = vec![tail(1, 0, entry_id(3, 1))];
    if local_tail {
        tails.push(tail(0, entry_id(2, 1), entry_id(3, 1)));
        tails.push(tail(0, entry_id(1, 1), entry_id(2, 1)));
    }
    set_pending_tails(&engine, REGION_A, tails.clone()).await;
    flush_region(&engine, REGION_A, None).await;
    assert_eq!(
        entry_id(3, 1),
        engine
            .get_region(REGION_A)
            .unwrap()
            .version()
            .flushed_entry_id
    );
    close_region(&engine, REGION_A).await;
    store.seal_open_batch().await.unwrap();
    drop(writer);
    crash(engine, store).await;

    let store = open_store(&object_store, ack_mode).await;
    let batches: Vec<_> = store
        .read(&provider(REGION_A), 0)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let ids: Vec<_> = batches
        .into_iter()
        .flatten()
        .map(|entry| entry.entry_id())
        .collect();
    let expected = if local_tail {
        vec![entry_id(2, 1), entry_id(3, 1)]
    } else {
        vec![]
    };
    assert_eq!(expected, ids);
    let engine = new_engine(&mut env, store).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(
        tails,
        engine.get_region(REGION_A).unwrap().version().pending_tails
    );
    engine.stop().await.unwrap();
}

#[rstest]
#[case(AckMode::Durable)]
#[case(AckMode::Enqueued)]
#[tokio::test]
async fn test_close_reopens_after_its_release_record_is_collected(#[case] ack_mode: AckMode) {
    let mut env = TestEnv::with_prefix("close-collected-release").await;
    let object_store = memory_store();
    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (dir_a, schema_a) = create_region(&engine, REGION_A, &[]).await;
    let (dir_b, schema_b) = create_region(&engine, REGION_B, &[]).await;
    let mut writer = SealedWriter::new(&store);
    for i in 0..9 {
        let (region_id, schema) = if i < 5 {
            (REGION_A, &schema_a)
        } else {
            (REGION_B, &schema_b)
        };
        writer
            .put_and_seal(&engine, vec![(region_id, rows(schema, i, i + 1))])
            .await;
    }
    let expected_a = scan_rows(&engine, REGION_A).await;
    let expected_b = scan_rows(&engine, REGION_B).await;
    // A's unflushed data pins the prefix while the higher-watermark B closes.
    flush_region(&engine, REGION_B, None).await;
    assert_eq!(
        entry_id(9, 1),
        region(&engine, REGION_B).version().flushed_entry_id
    );
    close_region(&engine, REGION_B).await;
    store.seal_open_batch().await.unwrap();
    wait_for_collection(&store).await;
    assert!(wal_object_seqs(&object_store).await.contains(&10));
    flush_region(&engine, REGION_A, None).await;
    assert_eq!(
        entry_id(5, 1),
        region(&engine, REGION_A).version().flushed_entry_id
    );
    close_region(&engine, REGION_A).await;
    store.seal_open_batch().await.unwrap();
    wait_for_collection(&store).await;
    // Only A's release remains: neither B's entries nor its release can
    // short-circuit the history check after restart.
    assert_eq!(vec![11], wal_object_seqs(&object_store).await);
    drop(writer);
    crash(engine, store).await;
    for _ in 0..2 {
        let store = open_store(&object_store, ack_mode).await;
        let engine = new_engine(&mut env, store.clone()).await;
        open_region(&engine, REGION_B, &dir_b, &[]).await.unwrap();
        open_region(&engine, REGION_A, &dir_a, &[]).await.unwrap();
        assert_eq!(expected_b, scan_rows(&engine, REGION_B).await);
        assert_eq!(expected_a, scan_rows(&engine, REGION_A).await);
        crash(engine, store).await;
    }
}

#[rstest]
#[case::stopped(true)]
#[case::poisoned(false)]
#[tokio::test]
async fn test_close_handles_unavailable_bounded_release(#[case] stopped: bool) {
    let mut env = TestEnv::with_prefix("close-release-admission-failure").await;
    let store = open_store(&memory_store(), AckMode::Durable).await;
    let engine = new_engine(&mut env, store.clone()).await;
    create_region(&engine, REGION_A, &[]).await;
    if stopped {
        store.stop().await.unwrap();
    } else {
        // Exhausting the sequence poisons the live actor: this is a real
        // admission failure, unlike the expected stop-before-close order.
        assert!(
            store
                .obsolete(&provider(REGION_A), REGION_A, u64::MAX)
                .await
                .is_err()
        );
    }
    let failures = crate::metrics::WAL_RELEASE_ADMISSION_FAILURE_TOTAL.get();
    close_region(&engine, REGION_A).await;
    assert!(engine.get_region(REGION_A).is_none());
    assert_eq!(
        failures + u64::from(!stopped),
        crate::metrics::WAL_RELEASE_ADMISSION_FAILURE_TOTAL.get()
    );
    engine.stop().await.unwrap();
}

#[rstest]
#[case(AckMode::Durable)]
#[case(AckMode::Enqueued)]
#[tokio::test]
async fn test_flush_on_close_persists_bounded_release(#[case] ack_mode: AckMode) {
    let mut env = TestEnv::with_prefix("flush-on-close-bounded-release").await;
    let object_store = memory_store();
    let store = open_store(&object_store, ack_mode).await;
    let engine = new_engine(&mut env, store.clone()).await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;
    let (_, other_schema) = create_region(&engine, REGION_B, &[]).await;
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(
            &engine,
            vec![
                (REGION_A, rows(&schema, 0, 3)),
                (REGION_B, rows(&other_schema, 0, 2)),
            ],
        )
        .await;
    let expected = scan_rows(&engine, REGION_A).await;
    tokio::time::timeout(
        WAIT,
        engine.handle_request(
            REGION_A,
            RegionRequest::Close(RegionCloseRequest {
                flush_on_close: true,
            }),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(engine.get_region(REGION_A).is_none());
    store.seal_open_batch().await.unwrap();
    drop(writer);
    crash(engine, store).await;
    let store = open_store(&object_store, ack_mode).await;
    // B pins the shared object. Before A is reopened, only the persisted
    // release can hide its entries; the manifest has not supplied its floor.
    let entries: Vec<_> = store
        .read(&provider(REGION_A), 0)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert!(entries.iter().all(Vec::is_empty));
    let entries: Vec<_> = store
        .read(&provider(REGION_B), 0)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(1, entries.iter().map(Vec::len).sum::<usize>());
    let engine = new_engine(&mut env, store.clone()).await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(expected, scan_rows(&engine, REGION_A).await);
    engine.stop().await.unwrap();
}

/// Reports the actual scheduler state before the worker can process flush
/// completion. This distinguishes skipped admission from a later commit failure.
struct PressureAdmissionListener {
    checked: tokio::sync::mpsc::UnboundedSender<(RegionId, bool)>,
}

#[async_trait::async_trait]
impl crate::engine::listener::EventListener for PressureAdmissionListener {
    fn on_wal_pressure_checked(&self, region_id: RegionId, flush_requested: bool) {
        let _ = self.checked.send((region_id, flush_requested));
    }
}

async fn wait_for_pressure_admission(
    checked: &mut tokio::sync::mpsc::UnboundedReceiver<(RegionId, bool)>,
    region_id: RegionId,
) -> bool {
    tokio::time::timeout(WAIT, async {
        loop {
            let (id, requested) = checked.recv().await.unwrap();
            if id == region_id {
                return requested;
            }
        }
    })
    .await
    .expect("worker must process the pressure snapshot")
}

/// Exercises the production threshold, worker timers, flush and WAL release.
/// Both regions pin the oldest object and belong to different workers.
/// With `awaiting_leader_lease`, region A is a writable leader that awaits its Leader lease.
#[rstest]
#[case::writable(RegionRoleState::Leader(RegionLeaderState::Writable), false)]
#[case::follower(RegionRoleState::Follower, false)]
#[case::staging(RegionRoleState::Leader(RegionLeaderState::Staging), false)]
#[case::awaiting_leader_lease(RegionRoleState::Leader(RegionLeaderState::Writable), true)]
#[tokio::test]
async fn test_wal_pressure_flushes_blockers_across_workers(
    #[case] state: RegionRoleState,
    #[case] awaiting_leader_lease: bool,
) {
    use crate::time_provider::mock::MockTimeProvider;

    let mut env = TestEnv::new().await;
    let object_store = memory_store();
    let store = open_store(&object_store, AckMode::Durable).await;
    let clock = Arc::new(MockTimeProvider::new(
        common_time::util::current_time_millis(),
    ));
    let (checked, mut observations) = tokio::sync::mpsc::unbounded_channel();
    let listener = Arc::new(PressureAdmissionListener { checked });
    let engine = env
        .create_engine_with_log_store_and_time(
            MitoConfig {
                num_workers: 2,
                auto_flush_interval: Duration::from_secs(3600),
                ..Default::default()
            },
            store.clone(),
            clock.clone(),
            Some(listener),
        )
        .await;
    let (_, schema_a) = create_region(&engine, REGION_A, &[]).await;
    let (_, schema_b) = create_region(&engine, REGION_B, &[]).await;
    let mut writer = SealedWriter::new(&store);
    writer
        .put_and_seal(
            &engine,
            vec![
                (
                    REGION_A,
                    Rows {
                        schema: schema_a,
                        rows: build_rows(0, 1),
                    },
                ),
                (
                    REGION_B,
                    Rows {
                        schema: schema_b.clone(),
                        rows: build_rows(0, 1),
                    },
                ),
            ],
        )
        .await;
    // Fill the retained suffix without advancing the periodic clock.
    for i in 1..1_200 {
        writer
            .put_and_seal(
                &engine,
                vec![(
                    REGION_B,
                    Rows {
                        schema: schema_b.clone(),
                        rows: build_rows(i, i + 1),
                    },
                )],
            )
            .await;
    }
    assert!(store.flush_candidates().is_empty());
    let now = common_time::util::current_time_millis();
    clock.set_now(now + 120_000);
    clock.set_elapsed(120_000);
    let premature_flush = tokio::time::timeout(Duration::from_millis(200), async {
        loop {
            if [REGION_A, REGION_B]
                .iter()
                .any(|&id| region(&engine, id).version().flushed_entry_id != 0)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        premature_flush.is_err(),
        "the threshold itself must not trigger a flush"
    );
    writer
        .put_and_seal(
            &engine,
            vec![(
                REGION_B,
                Rows {
                    schema: schema_b.clone(),
                    rows: build_rows(1_200, 1_201),
                },
            )],
        )
        .await;
    assert_eq!(vec![REGION_A, REGION_B], store.flush_candidates());
    for id in [REGION_A, REGION_B] {
        assert_eq!(0, region(&engine, id).version().flushed_entry_id);
    }
    let expected_a = latest(&store, REGION_A);
    let expected_b = latest(&store, REGION_B);
    let region_a = region(&engine, REGION_A);
    match state {
        RegionRoleState::Follower => engine
            .set_region_role(REGION_A, RegionRole::Follower)
            .unwrap(),
        RegionRoleState::Leader(RegionLeaderState::Staging) => {
            let mut manager = region_a.manifest_ctx.manifest_manager.write().await;
            region_a.set_staging(&mut manager).await.unwrap();
        }
        RegionRoleState::Leader(RegionLeaderState::Writable) => {}
        _ => unreachable!(),
    }
    let lease_deadline = std::time::Instant::now() + Duration::from_secs(600);
    if awaiting_leader_lease {
        region(&engine, REGION_B)
            .manifest_ctx
            .leader_deadline
            .extend(lease_deadline);
        region_a
            .manifest_ctx
            .start_leader_lease_wait_for_test(REGION_A, None);
    }
    clock.set_now(now + 240_000);
    if state != RegionRoleState::Leader(RegionLeaderState::Writable) || awaiting_leader_lease {
        // Observe admission itself: a failed manifest commit would also leave
        // the watermark unchanged, but must not make this assertion pass.
        assert!(!wait_for_pressure_admission(&mut observations, REGION_A).await);
        // The other worker must make progress while A is not eligible.
        tokio::time::timeout(WAIT, async {
            while region(&engine, REGION_B).version().flushed_entry_id != expected_b {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        // Publish distinct snapshots and wait for A's worker to process each.
        for offset in [360_000, 480_000] {
            clock.set_now(now + offset);
            assert!(!wait_for_pressure_admission(&mut observations, REGION_A).await);
        }
        assert_eq!(0, region_a.version().flushed_entry_id);
        assert_eq!(vec![REGION_A], store.flush_candidates());
        if region_a.is_staging() {
            region_a.exit_staging().unwrap();
        } else if awaiting_leader_lease {
            let sent_at = std::time::Instant::now();
            engine
                .set_region_role_with_lease(
                    REGION_A,
                    RegionRole::Leader,
                    sent_at,
                    lease_deadline,
                    None,
                )
                .unwrap();
        } else {
            engine
                .set_region_role(REGION_A, RegionRole::Leader)
                .unwrap();
        }
        // A previously skipped candidate is retried on the next refresh.
        clock.set_now(now + 600_000);
        assert!(wait_for_pressure_admission(&mut observations, REGION_A).await);
    }
    tokio::time::timeout(WAIT, async {
        loop {
            if region(&engine, REGION_A).version().flushed_entry_id == expected_a
                && region(&engine, REGION_B).version().flushed_entry_id == expected_b
                && store.flush_candidates().is_empty()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // A subsequent object persists the new reclaim boundary, allowing the
    // store to delete the whole old suffix without an explicit flush request.
    writer
        .put_and_seal(&engine, vec![(REGION_B, rows(&schema_b, 1_201, 1_202))])
        .await;
    wait_for_collection(&store).await;
    assert_eq!(vec![1_202], wal_object_seqs(&object_store).await);
    assert_eq!(
        expected_a,
        region_recovery_state(&engine, REGION_A)
            .await
            .manifest_flushed_entry_id
    );
    assert_eq!(
        expected_b,
        region_recovery_state(&engine, REGION_B)
            .await
            .manifest_flushed_entry_id
    );
    engine.stop().await.unwrap();
    store.stop().await.unwrap();
}

/// Pressure leaves alone a region whose own pending tail starts at or below its flushed entry id,
/// since a flush cannot move its WAL release past that tail, and flushes any other region.
#[rstest]
#[case::own_tail(0, 0, false)]
#[case::own_tail_ahead(0, 1, true)]
#[case::other_node_tail(1, 0, true)]
#[tokio::test]
async fn test_wal_pressure_skips_regions_capped_by_own_tails(
    #[case] node_id: u64,
    #[case] after: u64,
    #[case] flushed: bool,
) {
    use crate::time_provider::mock::MockTimeProvider;

    let mut env = TestEnv::new().await.with_node_id(0);
    let store = open_store(&memory_store(), AckMode::Durable).await;
    let now = common_time::util::current_time_millis();
    let clock = Arc::new(MockTimeProvider::new(now));
    let (checked, mut observations) = tokio::sync::mpsc::unbounded_channel();
    let engine = env
        .create_engine_with_log_store_and_time(
            MitoConfig {
                auto_flush_interval: Duration::from_secs(3600),
                ..Default::default()
            },
            store.clone(),
            clock.clone(),
            Some(Arc::new(PressureAdmissionListener { checked })),
        )
        .await;
    let (_, schema) = create_region(&engine, REGION_A, &[]).await;
    let mut writer = SealedWriter::new(&store);
    for i in 0..=1_200 {
        writer
            .put_and_seal(&engine, vec![(REGION_A, rows(&schema, i, i + 1))])
            .await;
    }
    assert_eq!(vec![REGION_A], store.flush_candidates());
    let tail = PendingTail {
        node_id,
        after,
        upto: latest(&store, REGION_A),
        upto_kind: UptoKind::Reported,
    };
    set_pending_tails(&engine, REGION_A, vec![tail]).await;

    clock.set_now(now + 120_000);
    clock.set_elapsed(120_000);

    assert_eq!(
        flushed,
        wait_for_pressure_admission(&mut observations, REGION_A).await
    );
}

/// Different regions pin successive old objects. One refresh must flush all
/// blockers, including while new objects arrive, rather than advance one pin
/// per minute. Repeat after reclamation to exercise ongoing pressure.
#[tokio::test]
async fn test_wal_pressure_flushes_separate_objects_under_continued_writes() {
    use crate::time_provider::mock::MockTimeProvider;

    let mut env = TestEnv::new().await;
    let objects = memory_store();
    let store = open_store(&objects, AckMode::Durable).await;
    let now = common_time::util::current_time_millis();
    let clock = Arc::new(MockTimeProvider::new(now));
    let engine = env
        .create_engine_with_log_store_and_time(
            pressure_config(),
            store.clone(),
            clock.clone(),
            None,
        )
        .await;
    let ids = [REGION_A, REGION_B, RegionId::new(1, 3), RegionId::new(1, 4)];
    let mut schemas = Vec::new();
    for id in ids {
        schemas.push(create_region(&engine, id, &[]).await.1);
    }
    let mut writer = SealedWriter::new(&store);
    for round in 0..2 {
        for i in 0..1_204 {
            let index = if i < 3 { i } else { 3 };
            let row = round * 2_000 + i;
            writer
                .put_and_seal(
                    &engine,
                    vec![(ids[index], rows(&schemas[index], row, row + 1))],
                )
                .await;
        }
        let expected = ids.map(|id| latest(&store, id));
        clock.set_now(now + (round as i64 + 1) * 120_000);
        clock.set_elapsed((round as i64 + 1) * 120_000);
        // Continue appending after publishing pressure, without another clock
        // advance: recovery must not require another candidate refresh.
        for i in 1_204..1_236 {
            let row = round * 2_000 + i;
            writer
                .put_and_seal(&engine, vec![(ids[3], rows(&schemas[3], row, row + 1))])
                .await;
        }
        tokio::time::timeout(WAIT, async {
            loop {
                if ids
                    .iter()
                    .zip(expected)
                    .all(|(&id, upto)| region(&engine, id).version().flushed_entry_id >= upto)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("one refresh must flush all old-object blockers");
        for (id, upto) in ids.into_iter().zip(expected) {
            assert!(
                region_recovery_state(&engine, id)
                    .await
                    .manifest_flushed_entry_id
                    >= upto
            );
        }
        // Persist the advanced reclaim boundary and wait for physical deletion.
        let row = round * 2_000 + 1_236;
        writer
            .put_and_seal(&engine, vec![(ids[3], rows(&schemas[3], row, row + 1))])
            .await;
        wait_for_collection(&store).await;
        assert!(wal_object_seqs(&objects).await.len() <= 1_200);
        assert!(store.flush_candidates().is_empty());
    }
    engine.stop().await.unwrap();
    store.stop().await.unwrap();
}

/// Builds actual WAL objects without allowing the ordinary hourly flush to run.
async fn fill_pressure_objects(
    engine: &MitoEngine,
    store: &Arc<ObjectStoreLogStore>,
    schema: &[api::v1::ColumnSchema],
) {
    let mut writer = SealedWriter::new(store);
    for i in 0..1_201 {
        writer
            .put_and_seal(engine, vec![(REGION_A, rows(schema, i, i + 1))])
            .await;
    }
    assert_eq!(vec![REGION_A], store.flush_candidates());
    assert_eq!(0, region(engine, REGION_A).version().flushed_entry_id);
}

fn pressure_config() -> MitoConfig {
    MitoConfig {
        num_workers: 2,
        auto_flush_interval: Duration::from_secs(3600),
        ..Default::default()
    }
}

async fn wait_for_pressure_flush(engine: &MitoEngine, store: &ObjectStoreLogStore, expected: u64) {
    tokio::time::timeout(WAIT, async {
        while region(engine, REGION_A).version().flushed_entry_id != expected
            || !store.flush_candidates().is_empty()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("WAL pressure must flush the region");
    assert_eq!(
        expected,
        region_recovery_state(engine, REGION_A)
            .await
            .manifest_flushed_entry_id
    );
}

#[rstest]
#[case::sst(".parquet")]
#[case::manifest(".json")]
#[tokio::test]
async fn test_wal_pressure_retries_failed_persistence(#[case] suffix: &'static str) {
    use crate::time_provider::mock::MockTimeProvider;

    let denied = Arc::new(AtomicBool::new(false));
    let failed = Arc::new(tokio::sync::Notify::new());
    let layer = MockLayerBuilder::default()
        .writer_factory(Arc::new({
            let denied = denied.clone();
            let failed = failed.clone();
            move |path, _, inner| {
                if path.contains(suffix) && denied.load(Ordering::SeqCst) {
                    failed.notify_one();
                    Box::new(DeniedWriter)
                } else {
                    inner
                }
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::new().await.with_mock_layer(layer);
    let objects = memory_store();
    let store = open_store(&objects, AckMode::Durable).await;
    let now = common_time::util::current_time_millis();
    let clock = Arc::new(MockTimeProvider::new(now));
    let engine = env
        .create_engine_with_log_store_and_time(
            pressure_config(),
            store.clone(),
            clock.clone(),
            None,
        )
        .await;
    let (_, schema) = create_region(&engine, REGION_A, &[]).await;
    fill_pressure_objects(&engine, &store, &schema).await;
    let expected = latest(&store, REGION_A);
    let before = wal_object_seqs(&objects).await;
    let expected_rows = scan_rows(&engine, REGION_A).await;
    denied.store(true, Ordering::SeqCst);
    clock.set_now(now + 120_000);
    clock.set_elapsed(120_000);
    tokio::time::timeout(WAIT, failed.notified())
        .await
        .expect("pressure flush must reach the failing persistence layer");
    assert_eq!(
        0,
        region_recovery_state(&engine, REGION_A)
            .await
            .manifest_flushed_entry_id
    );
    assert_eq!(0, region(&engine, REGION_A).version().flushed_entry_id);
    assert_eq!(vec![REGION_A], store.flush_candidates());
    assert_eq!(before, wal_object_seqs(&objects).await);
    denied.store(false, Ordering::SeqCst);
    // Advance subsequent refreshes until the worker has processed the failure.
    // No manual flush or additional user write may drive the retry.
    tokio::time::timeout(WAIT, async {
        let mut tick = now + 240_000;
        while region(&engine, REGION_A).version().flushed_entry_id != expected {
            clock.set_now(tick);
            // Stay below the hourly automatic flush even on a slow machine.
            tick = (tick + 60_000).min(now + 1_800_000);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a later pressure refresh must retry the failed flush");
    wait_for_pressure_flush(&engine, &store, expected).await;
    assert!(store.flush_candidates().is_empty());
    assert_eq!(expected_rows, scan_rows(&engine, REGION_A).await);
    engine.stop().await.unwrap();
    store.stop().await.unwrap();
}

#[rstest]
#[case(AckMode::Durable)]
#[case(AckMode::Enqueued)]
#[tokio::test]
async fn test_wal_pressure_survives_restart(#[case] ack_mode: AckMode) {
    use crate::time_provider::mock::MockTimeProvider;

    let mut env = TestEnv::new().await;
    let objects = memory_store();
    let store = open_store(&objects, ack_mode).await;
    let now = common_time::util::current_time_millis();
    let clock = Arc::new(MockTimeProvider::new(now));
    let engine = env
        .create_engine_with_log_store_and_time(
            pressure_config(),
            store.clone(),
            clock.clone(),
            None,
        )
        .await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;
    fill_pressure_objects(&engine, &store, &schema).await;
    let expected = latest(&store, REGION_A);
    let expected_rows = scan_rows(&engine, REGION_A).await;
    crash(engine, store).await;

    let store = open_store(&objects, ack_mode).await;
    assert_eq!(vec![REGION_A], store.flush_candidates());
    let engine = env
        .create_engine_with_log_store_and_time(
            pressure_config(),
            store.clone(),
            clock.clone(),
            None,
        )
        .await;
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(expected_rows, scan_rows(&engine, REGION_A).await);
    assert_eq!(0, region(&engine, REGION_A).version().flushed_entry_id);
    clock.set_now(now + 120_000);
    clock.set_elapsed(120_000);
    wait_for_pressure_flush(&engine, &store, expected).await;
    assert!(store.flush_candidates().is_empty());
    assert_eq!(expected_rows, scan_rows(&engine, REGION_A).await);
    engine.stop().await.unwrap();
    store.stop().await.unwrap();
}

#[derive(Default)]
struct PressureFlushGate {
    started: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl crate::engine::listener::EventListener for PressureFlushGate {
    async fn on_flush_begin(&self, _: RegionId) {
        self.started.notify_one();
        self.resume.notified().await;
    }
}

#[tokio::test]
async fn test_wal_pressure_flush_races_with_close() {
    use crate::time_provider::mock::MockTimeProvider;

    let mut env = TestEnv::new().await;
    let objects = memory_store();
    let store = open_store(&objects, AckMode::Durable).await;
    let now = common_time::util::current_time_millis();
    let clock = Arc::new(MockTimeProvider::new(now));
    let gate = Arc::new(PressureFlushGate::default());
    let engine = env
        .create_engine_with_log_store_and_time(
            pressure_config(),
            store.clone(),
            clock.clone(),
            Some(gate.clone()),
        )
        .await;
    let (table_dir, schema) = create_region(&engine, REGION_A, &[]).await;
    fill_pressure_objects(&engine, &store, &schema).await;
    let expected_rows = scan_rows(&engine, REGION_A).await;
    let region_a = region(&engine, REGION_A);
    clock.set_now(now + 120_000);
    clock.set_elapsed(120_000);
    tokio::time::timeout(WAIT, gate.started.notified())
        .await
        .unwrap();
    tokio::time::timeout(WAIT, close_region(&engine, REGION_A))
        .await
        .unwrap();
    assert!(!engine.is_region_exists(REGION_A));
    gate.resume.notify_one();
    assert_eq!(
        0,
        region_a
            .manifest_ctx
            .manifest_manager
            .read()
            .await
            .manifest()
            .flushed_entry_id
    );
    assert_eq!(vec![REGION_A], store.flush_candidates());
    // Reopening must replay every row retained by the cancelled flush.
    open_region(&engine, REGION_A, &table_dir, &[])
        .await
        .unwrap();
    assert_eq!(expected_rows, scan_rows(&engine, REGION_A).await);
    clock.set_now(now + 240_000);
    tokio::time::timeout(WAIT, gate.started.notified())
        .await
        .unwrap();
    gate.resume.notify_one();
    wait_for_pressure_flush(&engine, &store, latest(&store, REGION_A)).await;
    assert!(store.flush_candidates().is_empty());
    engine.stop().await.unwrap();
    store.stop().await.unwrap();
}
