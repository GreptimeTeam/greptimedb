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

//! Tests for regions whose WAL options select the object store WAL.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use api::v1::region::{StrictWindow, compact_request};
use api::v1::{ColumnSchema, Rows};
use async_trait::async_trait;
use common_base::Plugins;
use common_base::readable_size::ReadableSize;
use common_datasource::compression::CompressionType;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_recordbatch::RecordBatches;
use common_time::util::current_time_millis;
use common_wal::config::object_store::{AckMode, FIXED_DIRECTORY_GENERATION, ObjectStoreWalConfig};
use common_wal::options::{ObjectStoreWalOptions, WAL_OPTIONS_KEY, WalOptions};
use datatypes::value::Value;
use futures::future::BoxFuture;
use futures::{FutureExt, TryStreamExt};
use log_store::ObjectStoreLogStore;
use log_store::noop::log_store::NoopLogStore;
use object_store::ObjectStore;
use object_store::layers::mock::{self, BytesRange, MockLayerBuilder, RpRead, oio};
use object_store::services::Memory;
use partition::expr::col;
use rstest::rstest;
use store_api::ManifestVersion;
use store_api::logstore::LogStore;
use store_api::logstore::provider::Provider;
use store_api::region_engine::{
    RegionEngine, RegionManifestInfo, RegionRole, SetRegionRoleStateResponse,
    SettableRegionRoleState, SyncRegionFromResponse,
};
use store_api::region_request::{
    EnterStagingRequest, PathType, RegionCatchupRequest, RegionCleanUpRequest, RegionCloseRequest,
    RegionCompactRequest, RegionDropRequest, RegionFlushReason, RegionFlushRequest,
    RegionOpenRequest, RegionPutRequest, RegionRequest, RegionTruncateRequest,
    StagingPartitionDirective,
};
use store_api::storage::{FileId, RegionId, ScanRequest};
use tokio::sync::{Notify, Semaphore, oneshot};

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::lease_test::promote_to_await_leader_lease;
use crate::engine::listener::{EventListener, FlushCancellationListener};
use crate::engine::open_test::new_dummy_fetcher;
use crate::engine::region_hook::{RegionHook, RegionHookRef};
use crate::error::Error;
use crate::manifest::action::{RegionEdit, RegionMetaAction, RegionMetaActionList};
use crate::manifest::manager::ManifestTarget;
use crate::manifest::storage::{checkpoint_file, delta_file, gen_path, manifest_dir};
use crate::region::MitoRegionRef;
use crate::request::{BackgroundNotify, RegionEditRequest, WorkerRequest};
use crate::sst::file::FileMeta;
use crate::sst::location::region_dir_from_table_dir;
use crate::test_util::{
    CheckpointTaskBlocker, CreateRequestBuilder, TestEnv, build_rows, encode_delta, flush_region,
    nop_action, publish_delta, put_rows, reopen_region, rows_schema, set_skip_wal_request,
};
use crate::time_provider::StdTimeProvider;
use crate::time_provider::mock::MockTimeProvider;
use crate::wal::EntryId;
use crate::wal::entry_distributor::WalSource;
use crate::wal::raw_entry_reader::{EntryStream, RawEntryReader, RegionEntryStream};
use crate::worker::CHECK_REGION_INTERVAL;

pub(crate) fn wal_config() -> ObjectStoreWalConfig {
    ObjectStoreWalConfig {
        prefix: "cluster-a/wal".to_string(),
        ..Default::default()
    }
}

/// The node prefix a standalone datanode derives from the configured root,
/// which the regions persist in their WAL options.
fn node_prefix() -> String {
    wal_config().node_prefix(0, FIXED_DIRECTORY_GENERATION)
}

pub(crate) fn wal_options() -> HashMap<String, String> {
    let options = WalOptions::ObjectStore(ObjectStoreWalOptions::new(node_prefix()));
    HashMap::from([(
        WAL_OPTIONS_KEY.to_string(),
        serde_json::to_string(&options).unwrap(),
    )])
}

fn object_store_provider(region_id: RegionId) -> Provider {
    Provider::object_store_provider(region_id, node_prefix())
}

pub(crate) fn open_request(table_dir: String) -> RegionOpenRequest {
    RegionOpenRequest {
        engine: String::new(),
        table_dir,
        options: wal_options(),
        skip_wal_replay: false,
        path_type: PathType::Bare,
        checkpoint: None,
        requirements: Default::default(),
    }
}

pub(crate) async fn new_engine(env: &mut TestEnv) -> (MitoEngine, Arc<ObjectStoreLogStore>) {
    env.create_engine_with_object_store_wal(MitoConfig::default(), &wal_config())
        .await
}

/// Creates a region with object store WAL options and returns its table dir and row schema.
pub(crate) async fn create_region(
    engine: &MitoEngine,
    region_id: RegionId,
) -> (String, Vec<api::v1::ColumnSchema>) {
    create_region_at(engine, region_id, PathType::Bare).await
}

/// As [create_region], at a path of `path_type`.
pub(crate) async fn create_region_at(
    engine: &MitoEngine,
    region_id: RegionId,
    path_type: PathType,
) -> (String, Vec<api::v1::ColumnSchema>) {
    let mut request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY])
        .build();
    request.path_type = path_type;
    let table_dir = request.table_dir.clone();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    (table_dir, schema)
}

/// Creates a region and writes rows `[start, end)` to it in one WAL entry.
async fn create_region_with_rows(
    engine: &MitoEngine,
    region_id: RegionId,
    start: usize,
    end: usize,
) -> String {
    let (table_dir, schema) = create_region(engine, region_id).await;
    put_rows(
        engine,
        region_id,
        Rows {
            schema,
            rows: build_rows(start, end),
        },
    )
    .await;
    table_dir
}

/// Syncs the manifest of `region_id` to `version`, failing if the sync waits more than 10 s.
async fn sync_within_timeout(
    engine: &MitoEngine,
    region_id: RegionId,
    version: ManifestVersion,
) -> Result<SyncRegionFromResponse, BoxedError> {
    tokio::time::timeout(
        Duration::from_secs(10),
        engine.sync_region(region_id, RegionManifestInfo::mito(version, 0, 0).into()),
    )
    .await
    .unwrap()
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

pub(crate) async fn count_rows(engine: &MitoEngine, region_id: RegionId) -> usize {
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    RecordBatches::try_collect(stream)
        .await
        .unwrap()
        .iter()
        .map(|batch| batch.num_rows())
        .sum()
}

/// Returns every row of the region as a table. The scan order is unspecified, so
/// compare tables through [`sorted_lines`].
pub(crate) async fn scan_rows(engine: &MitoEngine, region_id: RegionId) -> String {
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

/// Returns the lines of a table that [scan_rows] printed in sorted order, since the order of a
/// scan's rows is unspecified.
pub(crate) fn sorted_lines(table: &str) -> Vec<&str> {
    let mut lines: Vec<_> = table.lines().collect();
    lines.sort_unstable();
    lines
}

/// Returns the ids of the entries the store still hands out for `region_id`.
pub(crate) async fn stored_entry_ids(
    log_store: &ObjectStoreLogStore,
    region_id: RegionId,
) -> Vec<EntryId> {
    log_store
        .read(&object_store_provider(region_id), 0)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .into_iter()
        .flatten()
        .map(|entry| entry.entry_id())
        .collect()
}

#[tokio::test]
async fn test_create_and_reopen_region_with_object_store_wal() {
    let mut env = TestEnv::with_prefix("object-store-wal-reopen").await;
    let (engine, log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    let provider = object_store_provider(region_id);

    let table_dir = create_region_with_rows(&engine, region_id, 0, 3).await;
    assert_eq!(provider, engine.get_region(region_id).unwrap().provider);
    let last_entry_id = log_store.latest_entry_id(&provider).unwrap();
    assert_eq!(
        vec![last_entry_id],
        stored_entry_ids(&log_store, region_id).await
    );

    reopen_region(&engine, region_id, table_dir, true, wal_options()).await;
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(provider, region.provider);
    assert_eq!(
        last_entry_id,
        region.version_control.current().last_entry_id
    );
    assert_eq!(3, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_root_prefix_create_reopen_and_offline_cleanup() {
    let mut env = TestEnv::with_prefix("object-store-wal-root-prefix").await;
    let (engine, log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    let provider = object_store_provider(region_id);
    let options = HashMap::from([(
        WAL_OPTIONS_KEY.to_string(),
        serde_json::to_string(&WalOptions::ObjectStore(ObjectStoreWalOptions::new(
            wal_config().prefix,
        )))
        .unwrap(),
    )]);
    let request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &options[WAL_OPTIONS_KEY])
        .build();
    let table_dir = request.table_dir.clone();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    assert_eq!(provider, engine.get_region(region_id).unwrap().provider);
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: build_rows(0, 3),
        },
    )
    .await;
    let last_entry_id = log_store.latest_entry_id(&provider).unwrap();

    reopen_region(&engine, region_id, table_dir.clone(), true, options.clone()).await;
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(provider, region.provider);
    assert_eq!(
        last_entry_id,
        region.version_control.current().last_entry_id
    );
    assert_eq!(3, count_rows(&engine, region_id).await);
    let object_store = region.access_layer.object_store().clone();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    assert!(!object_store.list(&region_dir).await.unwrap().is_empty());
    drop(region);

    close_region(&engine, region_id).await;
    assert_eq!(
        vec![last_entry_id],
        stored_entry_ids(&log_store, region_id).await
    );
    engine
        .handle_request(
            region_id,
            RegionRequest::CleanUp(RegionCleanUpRequest {
                engine: String::new(),
                table_dir,
                path_type: PathType::Bare,
                options,
            }),
        )
        .await
        .unwrap();
    assert!(stored_entry_ids(&log_store, region_id).await.is_empty());
    assert!(object_store.list(&region_dir).await.unwrap().is_empty());
}

#[tokio::test]
async fn test_topic_latest_entry_id_follows_replay() {
    let mut env = TestEnv::with_prefix("object-store-wal-latest-entry-id").await;
    let (engine, log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    let provider = object_store_provider(region_id);

    let (table_dir, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(0, region.version_control.current().version.flushed_entry_id);
    assert_eq!(0, region.topic_latest_entry_id.load(Ordering::Relaxed));

    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: build_rows(0, 3),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    let flushed_entry_id = region.version_control.current().version.flushed_entry_id;
    assert_eq!(
        flushed_entry_id,
        log_store.latest_entry_id(&provider).unwrap()
    );
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: build_rows(3, 5),
        },
    )
    .await;
    let latest_entry_id = log_store.latest_entry_id(&provider).unwrap();
    assert!(latest_entry_id > flushed_entry_id);

    // Replay refills the memtable with the unflushed entry, so the topic latest
    // entry id stays at the replay start.
    reopen_region(&engine, region_id, table_dir.clone(), true, wal_options()).await;
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(
        flushed_entry_id,
        region.version_control.current().version.flushed_entry_id
    );
    assert_eq!(
        latest_entry_id,
        region.version_control.current().last_entry_id
    );
    assert_eq!(
        flushed_entry_id,
        region.topic_latest_entry_id.load(Ordering::Relaxed)
    );
    assert_eq!(5, count_rows(&engine, region_id).await);

    // Nothing is replayed after a flush, so the topic latest entry id comes from the store.
    flush_region(&engine, region_id, None).await;
    reopen_region(&engine, region_id, table_dir, true, wal_options()).await;
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(
        latest_entry_id,
        region.version_control.current().version.flushed_entry_id
    );
    assert_eq!(
        latest_entry_id,
        region.topic_latest_entry_id.load(Ordering::Relaxed)
    );
    assert_eq!(5, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_open_region_replays_only_its_own_entries() {
    let mut env = TestEnv::with_prefix("object-store-wal-isolation").await;
    let (engine, log_store) = new_engine(&mut env).await;
    let region_a = RegionId::new(1, 1);
    let region_b = RegionId::new(1, 2);

    let table_dir_a = create_region_with_rows(&engine, region_a, 0, 3).await;
    let table_dir_b = create_region_with_rows(&engine, region_b, 0, 5).await;
    close_region(&engine, region_a).await;
    close_region(&engine, region_b).await;
    // The store holds the entries of both regions under the same prefix.
    assert_eq!(1, stored_entry_ids(&log_store, region_a).await.len());
    assert_eq!(1, stored_entry_ids(&log_store, region_b).await.len());

    engine
        .handle_request(region_a, RegionRequest::Open(open_request(table_dir_a)))
        .await
        .unwrap();
    assert_eq!(3, count_rows(&engine, region_a).await);
    assert!(!engine.is_region_exists(region_b));

    engine
        .handle_request(region_b, RegionRequest::Open(open_request(table_dir_b)))
        .await
        .unwrap();
    assert_eq!(5, count_rows(&engine, region_b).await);
    assert_eq!(3, count_rows(&engine, region_a).await);
}

/// Counts the reads of several regions.
struct RegionsReader(Arc<dyn RawEntryReader>, Arc<AtomicUsize>);

impl RawEntryReader for RegionsReader {
    fn read(&self, provider: &Provider, id: EntryId) -> Result<EntryStream<'static>, Error> {
        self.0.read(provider, id)
    }

    fn read_regions(
        &self,
        regions: Vec<(RegionId, Provider, EntryId)>,
    ) -> BoxFuture<'_, Result<RegionEntryStream<'static>, Error>> {
        self.1.fetch_add(1, Ordering::Relaxed);
        self.0.read_regions(regions)
    }
}

/// Opens regions in one batch, first while the last object with entries of region 2 is missing.
/// Region 3 has entries after that object.
#[rstest]
#[tokio::test]
async fn test_batch_open_regions_with_object_store_wal(#[values(1, 4)] parallelism: usize) {
    let mut env = TestEnv::with_prefix("object-store-wal-batch-open").await;
    let wal = ObjectStore::new(Memory::default()).unwrap();
    let log_store =
        ObjectStoreLogStore::try_new(wal.clone(), &wal_config(), 0, FIXED_DIRECTORY_GENERATION)
            .await
            .unwrap();
    let engine = env
        .create_engine_with_log_store(MitoConfig::default(), log_store)
        .await;

    let mut regions = Vec::new();
    for i in [1, 3, 2] {
        let region_id = RegionId::new(1, i);
        let num_rows = i as usize + 1;
        let table_dir = create_region_with_rows(&engine, region_id, 0, num_rows).await;
        regions.push((region_id, table_dir, num_rows));
    }
    let broken = RegionId::new(1, 2);
    let schema = rows_schema(&CreateRequestBuilder::new().build());
    put_range(&engine, broken, &schema, 3, 5).await;
    regions[2].2 = 5;
    let objects = wal
        .list_with("cluster-a/wal/")
        .recursive(true)
        .await
        .unwrap();
    let lost = objects.iter().map(|object| object.path()).max().unwrap();
    let content = wal.read(lost).await.unwrap();
    wal.delete(lost).await.unwrap();
    put_range(&engine, regions[1].0, &schema, 4, 6).await;
    regions[1].2 = 6;

    let reads = Arc::new(AtomicUsize::new(0));
    let reader = RegionsReader(engine.inner.wal_raw_entry_reader().unwrap(), reads.clone());
    *engine.inner.wal_raw_entry_reader.write().unwrap() = Some(Arc::new(reader));
    let requests = regions
        .iter()
        .map(|(region_id, table_dir, _)| (*region_id, open_request(table_dir.clone())))
        .collect::<Vec<_>>();
    for is_lost in [true, false] {
        for (region_id, _, _) in &regions {
            close_region(&engine, *region_id).await;
        }
        let responses = engine.handle_batch_open_requests(parallelism, requests.clone());
        let responses = tokio::time::timeout(Duration::from_secs(60), responses)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(regions.len(), responses.len());
        for (region_id, response) in responses {
            let is_open = !is_lost || region_id != broken;
            assert_eq!(is_open, response.is_ok(), "{region_id}: {response:?}");
            assert_eq!(is_open, engine.is_region_exists(region_id));
        }
        for (region_id, _, num_rows) in &regions {
            if !is_lost || *region_id != broken {
                let provider = object_store_provider(*region_id);
                assert_eq!(provider, engine.get_region(*region_id).unwrap().provider);
                assert_eq!(*num_rows, count_rows(&engine, *region_id).await);
            }
        }
        wal.write(lost, content.clone()).await.unwrap();
    }

    // Each batch took one read, and a region on its own takes none.
    close_region(&engine, broken).await;
    let alone = engine.handle_batch_open_requests(parallelism, requests[2..].to_vec());
    alone.await.unwrap().remove(0).1.unwrap();
    assert_eq!(5, count_rows(&engine, broken).await);
    assert_eq!(2, reads.load(Ordering::Relaxed));
}

/// Holds a read of a manifest file until it gets a permit, then fails it.
struct HeldManifestReader(Arc<Semaphore>);

impl oio::StreamRead for HeldManifestReader {
    async fn open(&self, range: BytesRange) -> mock::Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let _permit = self.0.acquire().await.unwrap();
        FailedManifestReader.open(range).await
    }
}

/// With one permit, the second region of a batch is not submitted before the first asks for its
/// entries or fails.
#[tokio::test]
async fn test_batch_open_holds_regions_back_without_a_permit() {
    let held = Arc::new(Mutex::new(None));
    let release = Arc::new(Semaphore::new(0));
    let (held_dir, gate) = (held.clone(), release.clone());
    let layer = MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _args, inner| {
            match held_dir.lock().unwrap().as_deref() {
                Some(dir) if path.contains("/manifest/") && path.contains(dir) => {
                    Box::new(oio::StreamReader::new(HeldManifestReader(gate.clone())))
                }
                _ => inner,
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::with_prefix("object-store-wal-open-permits")
        .await
        .with_mock_layer(layer);
    let (engine, _) = new_engine(&mut env).await;
    let mut requests = Vec::new();
    for region_id in [RegionId::new(1, 1), RegionId::new(1, 2)] {
        let table_dir = create_region_with_rows(&engine, region_id, 0, 3).await;
        close_region(&engine, region_id).await;
        requests.push((region_id, open_request(table_dir)));
    }
    let (first, request) = &requests[0];
    let dir = region_dir_from_table_dir(&request.table_dir, *first, PathType::Bare);
    *held.lock().unwrap() = Some(dir);
    let batch = engine.inner.open_regions_together(
        WalSource::PerRegion,
        requests.clone(),
        Arc::new(Semaphore::new(1)),
    );
    let mut batch = Box::pin(batch);
    assert!(batch.as_mut().now_or_never().is_none());

    // Had the batch submitted the second region, this open would wait for the first one too.
    let wait = Duration::from_secs(10);
    let (second, request) = requests[1].clone();
    let alone = engine.handle_request(second, RegionRequest::Open(request));
    tokio::time::timeout(wait, alone).await.unwrap().unwrap();
    assert_eq!(3, count_rows(&engine, second).await);

    release.add_permits(1);
    let mut responses = tokio::time::timeout(wait, batch).await.unwrap().unwrap();
    assert_eq!(
        (second, 0),
        responses.pop().map(|(id, r)| (id, r.unwrap())).unwrap()
    );
    let (region_id, response) = responses.pop().unwrap();
    assert_eq!(*first, region_id);
    response.unwrap_err();
    assert!(!engine.is_region_exists(region_id));
}

/// Regions with object store WAL options open in one batch on a log store without entries.
#[tokio::test]
async fn test_batch_open_regions_with_noop_wal() {
    let mut env = TestEnv::with_prefix("noop-wal-batch-open").await;
    let engine = env
        .create_engine_with_log_store(MitoConfig::default(), Arc::new(NoopLogStore))
        .await;
    let mut requests = Vec::new();
    for region_id in [RegionId::new(1, 1), RegionId::new(1, 2)] {
        requests.push((
            region_id,
            open_request(create_region(&engine, region_id).await.0),
        ));
        close_region(&engine, region_id).await;
    }
    let responses = engine.handle_batch_open_requests(1, requests.clone());
    let responses = tokio::time::timeout(Duration::from_secs(60), responses).await;
    let responses = responses.unwrap().unwrap();
    assert_eq!(requests.len(), responses.len());
    for ((expected, _), (region_id, response)) in requests.iter().zip(responses) {
        assert_eq!(*expected, region_id);
        response.unwrap();
        assert!(engine.is_region_exists(region_id));
    }
}

#[tokio::test]
async fn test_drop_and_offline_cleanup_with_object_store_wal() {
    let mut env = TestEnv::with_prefix("object-store-wal-cleanup").await;
    let (engine, log_store) = new_engine(&mut env).await;
    let region_a = RegionId::new(1, 1);
    let region_b = RegionId::new(1, 2);

    let _ = create_region_with_rows(&engine, region_a, 0, 3).await;
    let table_dir_b = create_region_with_rows(&engine, region_b, 0, 3).await;

    engine
        .handle_request(
            region_a,
            RegionRequest::Drop(RegionDropRequest {
                fast_path: false,
                force: false,
                partial_drop: false,
            }),
        )
        .await
        .unwrap();
    // The drop obsoletes the entries of region A only.
    assert!(stored_entry_ids(&log_store, region_a).await.is_empty());
    assert_eq!(1, stored_entry_ids(&log_store, region_b).await.len());

    close_region(&engine, region_b).await;
    engine
        .handle_request(
            region_b,
            RegionRequest::CleanUp(RegionCleanUpRequest {
                engine: String::new(),
                table_dir: table_dir_b,
                path_type: PathType::Bare,
                options: wal_options(),
            }),
        )
        .await
        .unwrap();
    assert!(stored_entry_ids(&log_store, region_b).await.is_empty());
}

#[tokio::test]
async fn test_object_store_wal_options_reject_raft_engine_log_store() {
    let mut env = TestEnv::with_prefix("object-store-wal-raft-engine").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY])
        .build();
    let err = engine
        .handle_request(RegionId::new(1, 1), RegionRequest::Create(request))
        .await
        .unwrap_err();
    assert_eq!(StatusCode::InvalidArguments, err.status_code());
}

/// Returns a config that starts a checkpoint on every commit.
fn checkpoint_every_commit_config() -> MitoConfig {
    MitoConfig {
        manifest_checkpoint_distance: 1,
        ..Default::default()
    }
}

/// Creates a region whose writes require a lease. Returns the lease deadline, which the frozen
/// clock of the lease checks has not reached.
async fn create_leased_region(
    env: &mut TestEnv,
    region_id: RegionId,
) -> (
    MitoEngine,
    Arc<ObjectStoreLogStore>,
    String,
    Vec<ColumnSchema>,
    Instant,
) {
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(checkpoint_every_commit_config(), &wal_config())
        .await;
    let (table_dir, schema, deadline) = create_leased_region_on(&engine, region_id).await;
    (engine, log_store, table_dir, schema, deadline)
}

/// Creates a region whose writes require a lease on `engine`. Returns its table dir, row schema
/// and lease deadline, which the frozen clock of the lease checks has not reached.
pub(crate) async fn create_leased_region_on(
    engine: &MitoEngine,
    region_id: RegionId,
) -> (String, Vec<ColumnSchema>, Instant) {
    create_leased_region_at(engine, region_id, PathType::Bare).await
}

/// As [create_leased_region_on], at a path of `path_type`.
pub(crate) async fn create_leased_region_at(
    engine: &MitoEngine,
    region_id: RegionId,
    path_type: PathType,
) -> (String, Vec<ColumnSchema>, Instant) {
    engine.require_write_lease();
    engine.freeze_lease_clock(Instant::now());
    let (table_dir, schema) = create_region_at(engine, region_id, path_type).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    engine
        .set_region_role_with_lease(
            region_id,
            RegionRole::Leader,
            Instant::now(),
            deadline,
            None,
        )
        .unwrap();
    (table_dir, schema, deadline)
}

pub(crate) async fn count_ssts(store: &ObjectStore, region_dir: &str) -> usize {
    let entries = store.list(region_dir).await.unwrap();
    entries
        .iter()
        .filter(|e| e.name().ends_with(".parquet"))
        .count()
}

/// What the old leader commits late.
enum StaleCommit {
    /// The manifest commit of a region request.
    Request(RegionRequest),
    /// The staged edit, committed when a Leader role change ends staging.
    EndStaging,
}

/// A commit is stale because the Leader deadline of its writer passes while it is written, or,
/// with `awaiting_leader_lease`, because a catchup made its writer writable and no Leader lease
/// confirmed it. The cases cover the commits a stale writer still makes: a flush, a compaction,
/// a truncate, or the staged edit of a Leader role change while the deadline passes; a flush
/// while downgrading, or the flush of a close, while it awaits the lease. Meanwhile a new
/// holder commits the same version with a catchup, acknowledges rows that stay in the WAL, and
/// checkpoint cleanup deletes the version's name.
#[rstest]
#[case::flush(
    StaleCommit::Request(RegionRequest::Flush(RegionFlushRequest::default())),
    1,
    false
)]
#[case::compaction(
    StaleCommit::Request(RegionRequest::Compact(RegionCompactRequest {
        options: compact_request::Options::StrictWindow(StrictWindow { window_seconds: 3600 }),
        ..Default::default()
    })),
    1,
    false
)]
#[case::truncate(
    StaleCommit::Request(RegionRequest::Truncate(RegionTruncateRequest::All)),
    0,
    false
)]
#[case::end_staging(StaleCommit::EndStaging, 0, false)]
#[case::flush_while_downgrading_awaiting_leader_lease(
    StaleCommit::Request(RegionRequest::Flush(RegionFlushRequest::default())),
    1,
    true
)]
#[case::close_flush_awaiting_leader_lease(
    StaleCommit::Request(RegionRequest::Close(RegionCloseRequest { flush_on_close: true })),
    1,
    true
)]
#[tokio::test]
async fn test_stale_commit_on_deleted_delta_name_conflicts(
    #[case] commit: StaleCommit,
    #[case] new_ssts: usize,
    #[case] awaiting_leader_lease: bool,
) {
    common_telemetry::init_default_ut_logging();
    // The creation is version 0, the flushes below are versions 1 and 2, and the catchup that
    // makes the region await its Leader lease commits version 3.
    let blocked_version = if awaiting_leader_lease { 4 } else { 3 };
    let (blocker, layer) = CheckpointTaskBlocker::block_delta_write(blocked_version);
    // Armed only for the late commit, so a setup step that writes the blocked version fails.
    blocker.set_armed(false);
    let mut env = TestEnv::with_prefix("stale-manifest-commit")
        .await
        .with_mock_layer(layer);
    let region_id = RegionId::new(1, 1);
    let (old_leader, log_store, table_dir, schema, deadline) =
        create_leased_region(&mut env, region_id).await;
    let rows = |start| Rows {
        schema: schema.clone(),
        rows: build_rows(start, start + 3),
    };
    for start in [0, 3] {
        put_rows(&old_leader, region_id, rows(start)).await;
        flush_region(&old_leader, region_id, None).await;
    }
    if awaiting_leader_lease {
        promote_to_await_leader_lease(&old_leader, region_id).await;
    }
    let region = old_leader.get_region(region_id).unwrap();
    if matches!(commit, StaleCommit::EndStaging) {
        stage_file_edit(&old_leader, &region).await;
    }
    put_rows(&old_leader, region_id, rows(6)).await;
    // A close turns the region downgrading itself.
    if awaiting_leader_lease && !matches!(commit, StaleCommit::Request(RegionRequest::Close(_))) {
        old_leader
            .set_region_role_state_gracefully(region_id, SettableRegionRoleState::DowngradingLeader)
            .await
            .unwrap();
    }

    let (manifest, checkpoint) = {
        let mut manager = region.region_ctx.manifest_lock_for_test().write().await;
        manager.wait_for_pending_checkpoint().await;
        (
            manager.manifest(),
            manager.checkpointer().last_checkpoint_version(),
        )
    };
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let ssts = count_ssts(&store, &region_dir).await;

    assert_eq!(blocked_version, next_manifest_version(&region).await);
    blocker.set_armed(true);
    let engine = old_leader.clone();
    let mut commit = tokio::spawn(async move {
        match commit {
            StaleCommit::Request(request) => {
                engine.handle_request(region_id, request).await.map(|_| ())
            }
            StaleCommit::EndStaging => match engine
                .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Leader)
                .await
                .unwrap()
            {
                SetRegionRoleStateResponse::Success(_) => Ok(()),
                SetRegionRoleStateResponse::InvalidTransition(error) => Err(error),
                SetRegionRoleStateResponse::NotFound => panic!("The region is not found"),
            },
        }
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            _ = blocker.wait_until_blocked() => {}
            result = &mut commit => panic!("The commit returned before its write: {result:?}"),
        }
    })
    .await
    .unwrap();
    let version = region.version_control.current().version;
    let last_entry_id = region.version_control.current().last_entry_id;

    let new_holder = env
        .create_engine_with_log_store(checkpoint_every_commit_config(), log_store.clone())
        .await;
    new_holder.require_write_lease();
    let open = RegionRequest::Open(open_request(table_dir.clone()));
    new_holder.handle_request(region_id, open).await.unwrap();
    // The empty edit of a catchup commits the blocked version, and a Leader lease promotes it.
    promote_to_await_leader_lease(&new_holder, region_id).await;
    let held = new_holder.get_region(region_id).unwrap();
    assert_eq!(blocked_version + 1, next_manifest_version(&held).await);
    let promoted = new_holder
        .set_region_role_with_lease(
            region_id,
            RegionRole::Leader,
            Instant::now(),
            Instant::now() + Duration::from_secs(10),
            None,
        )
        .unwrap();
    assert!(promoted);
    // Acknowledged in the default durable mode, the rows stay in the WAL.
    put_rows(&new_holder, region_id, rows(9)).await;
    let delta = gen_path(
        &manifest_dir(&region_dir),
        &delta_file(blocked_version),
        CompressionType::Gzip,
    );
    assert!(store.exists(&delta).await.unwrap());
    {
        // The catchup's commit starts no checkpoint, and cleanup keeps the deltas above the
        // previous checkpoint, so the checkpoint of the second no-op commit deletes the blocked
        // version's name.
        let mut manager = held.region_ctx.manifest_lock_for_test().write().await;
        for _ in 0..2 {
            manager
                .update_with_verification(nop_action(), ManifestTarget::Committed, true, || false)
                .await
                .unwrap();
            manager.wait_for_pending_checkpoint().await;
        }
    }
    assert!(!store.exists(&delta).await.unwrap());
    let held_manifest = held.region_ctx.manifest().await;
    // The old leader's rows 0..9 and the new holder's rows 9..12.
    let expected_rows = sorted_lines(
        "\
+-------+---------+---------------------+
| tag_0 | field_0 | ts                  |
+-------+---------+---------------------+
| 0     | 0.0     | 1970-01-01T00:00:00 |
| 1     | 1.0     | 1970-01-01T00:00:01 |
| 2     | 2.0     | 1970-01-01T00:00:02 |
| 3     | 3.0     | 1970-01-01T00:00:03 |
| 4     | 4.0     | 1970-01-01T00:00:04 |
| 5     | 5.0     | 1970-01-01T00:00:05 |
| 6     | 6.0     | 1970-01-01T00:00:06 |
| 7     | 7.0     | 1970-01-01T00:00:07 |
| 8     | 8.0     | 1970-01-01T00:00:08 |
| 9     | 9.0     | 1970-01-01T00:00:09 |
| 10    | 10.0    | 1970-01-01T00:00:10 |
| 11    | 11.0    | 1970-01-01T00:00:11 |
+-------+---------+---------------------+",
    );
    let rows = scan_rows(&new_holder, region_id).await;
    assert_eq!(expected_rows, sorted_lines(&rows));
    let entry_ids = stored_entry_ids(&log_store, region_id).await;
    // The WAL still holds the old leader's last rows.
    assert!(entry_ids.contains(&last_entry_id), "{entry_ids:?}");

    if awaiting_leader_lease {
        assert!(region.state_control().awaits_leader_lease());
        // A lease that ends the wait during the write does not lift the check.
        old_leader
            .set_region_role_with_lease(
                region_id,
                RegionRole::StagingLeader,
                Instant::now(),
                deadline,
                None,
            )
            .unwrap();
        assert!(!region.state_control().awaits_leader_lease());
    } else {
        old_leader.freeze_lease_clock(deadline);
    }
    blocker.release();
    let error = commit.await.unwrap().unwrap_err();
    assert!(error.retry_hint().is_retryable(), "{error:?}");
    assert!(format!("{error:?}").contains("conflicts"), "{error:?}");
    // The conflict fenced the old leader, which reloads the region from the shared WAL.
    wait_until(|| is_replaced(&old_leader, &region)).await;

    let manager = region.region_ctx.manifest_lock_for_test().read().await;
    assert_eq!(blocked_version - 1, manager.last_version());
    assert!(Arc::ptr_eq(&manifest, &manager.manifest()));
    assert_eq!(checkpoint, manager.checkpointer().last_checkpoint_version());
    assert!(!manager.checkpointer().is_doing_checkpoint());
    drop(manager);
    assert!(Arc::ptr_eq(
        &version,
        &region.version_control.current().version
    ));
    assert_eq!(ssts + new_ssts, count_ssts(&store, &region_dir).await);
    assert!(store.exists(&delta).await.unwrap());
    assert_eq!(entry_ids, stored_entry_ids(&log_store, region_id).await);

    // The reopen loads the new holder's checkpoint, which covers the late delta, so these checks
    // show only that the new holder is unaffected; the conflict above shows the guard.
    reopen_region(&new_holder, region_id, table_dir, false, wal_options()).await;
    let reopened = new_holder.get_region(region_id).unwrap();
    assert_eq!(*held_manifest, *reopened.region_ctx.manifest().await);
    let rows = scan_rows(&new_holder, region_id).await;
    assert_eq!(expected_rows, sorted_lines(&rows));
}

#[tokio::test]
async fn test_commit_crossing_deadline_applies_without_checkpoint() {
    common_telemetry::init_default_ut_logging();
    let (blocker, layer) = CheckpointTaskBlocker::block_delta_write(1);
    let mut env = TestEnv::with_prefix("commit-crossing-deadline")
        .await
        .with_mock_layer(layer);
    let region_id = RegionId::new(1, 1);
    let (engine, log_store, table_dir, schema, deadline) =
        create_leased_region(&mut env, region_id).await;
    let rows = Rows {
        schema,
        rows: build_rows(0, 3),
    };
    put_rows(&engine, region_id, rows).await;

    let flush = {
        let engine = engine.clone();
        tokio::spawn(async move {
            let request = RegionRequest::Flush(RegionFlushRequest::default());
            engine.handle_request(region_id, request).await
        })
    };
    blocker.wait_until_blocked().await;
    engine.freeze_lease_clock(deadline);
    blocker.release();
    flush.await.unwrap().unwrap();

    let region = engine.get_region(region_id).unwrap();
    let manager = region.region_ctx.manifest_lock_for_test().read().await;
    assert_eq!(1, manager.last_version());
    assert_eq!(1, region.version().ssts.levels()[0].files.len());
    assert_eq!(0, manager.checkpointer().last_checkpoint_version());
    assert!(!manager.checkpointer().is_doing_checkpoint());
    assert!(stored_entry_ids(&log_store, region_id).await.is_empty());
    drop(manager);

    reopen_region(&engine, region_id, table_dir, false, wal_options()).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
}

/// Returns a WAL config whose batches are sealed only by
/// [`ObjectStoreLogStore::seal_open_batch`] and whose writes are acknowledged once enqueued.
fn held_wal_config() -> ObjectStoreWalConfig {
    ObjectStoreWalConfig {
        flush_interval: Duration::from_secs(3600),
        max_batch_bytes: ReadableSize(u64::MAX),
        ack_mode: AckMode::Enqueued,
        ..wal_config()
    }
}

#[tokio::test]
async fn test_node_lease_fences_wal_and_renews_without_region_grants() {
    let mut env = TestEnv::with_prefix("wal-node-lease").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    engine.require_write_lease();
    log_store
        .set_io_permit(engine.object_store_wal_io_permit())
        .unwrap();
    let region_id = RegionId::new(1, 1);
    let (_, schema, deadline) = create_leased_region_on(&engine, region_id).await;
    engine.renew_node_lease(deadline);
    put_range(&engine, region_id, &schema, 0, 3).await;
    engine.freeze_lease_clock(deadline);
    let error = log_store.seal_open_batch().await.unwrap_err();
    assert_eq!(
        common_error::status_code::StatusCode::RegionNotReady,
        error.status_code()
    );
    assert_eq!(
        common_error::ext::RetryHint::RetryAfterRouteRefresh,
        error.retry_hint()
    );
    assert!(stored_entry_ids(&log_store, region_id).await.is_empty());

    // Node renewal, including an empty heartbeat grant list, unblocks WAL I/O
    // independently of this region's expired Leader grant.
    engine.renew_node_lease(deadline + Duration::from_secs(10));
    log_store.seal_open_batch().await.unwrap();
    assert_eq!(1, stored_entry_ids(&log_store, region_id).await.len());
    assert_eq!(3, count_rows(&engine, region_id).await);
    log_store.stop().await.unwrap();
    engine.stop().await.unwrap();
}

/// A region that closed while its acknowledged rows were not durable yet opens again with them,
/// and does not open if they cannot become durable.
#[rstest]
#[case::durable(false)]
#[case::lost(true)]
#[tokio::test]
async fn test_reopened_region_waits_for_acknowledged_rows(#[case] lost: bool) {
    let mut env = TestEnv::with_prefix("reopen-waits-for-rows").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    let region_id = RegionId::new(1, 1);
    let table_dir = create_region_with_rows(&engine, region_id, 0, 3).await;
    close_region(&engine, region_id).await;

    let open = RegionRequest::Open(open_request(table_dir));
    let mut open = std::pin::pin!(engine.handle_request(region_id, open));
    tokio::select! {
        biased;
        opened = &mut open => {
            opened.unwrap();
            let rows = count_rows(&engine, region_id).await;
            panic!("the region opened with {rows} rows before they were durable");
        }
        waiting = tokio::time::timeout(Duration::from_secs(10), log_store.wait_for_durability_waits(1)) => {
            waiting.unwrap().unwrap()
        }
    }
    if lost {
        log_store.crash().await;
        let error = open.await.unwrap_err();
        assert!(
            matches!(
                error.as_any().downcast_ref::<Error>(),
                Some(Error::OpenRegion { source, .. })
                    if matches!(source.as_ref(), Error::WaitWalDurable { .. })
            ),
            "{error:?}"
        );
        assert!(engine.get_region(region_id).is_none());
        return;
    }
    log_store.seal_open_batch().await.unwrap();
    open.await.unwrap();
    assert_eq!(3, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_wait_region_durable() {
    let mut env = TestEnv::with_prefix("wait-region-durable").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    let region_id = RegionId::new(1, 1);
    create_region_with_rows(&engine, region_id, 0, 3).await;

    let mut wait = std::pin::pin!(engine.wait_region_durable(region_id));
    tokio::select! {
        biased;
        _ = &mut wait => panic!("the write is not durable yet"),
        waiting = tokio::time::timeout(Duration::from_secs(10), log_store.wait_for_durability_waits(1)) => {
            waiting.unwrap().unwrap()
        }
    }
    // The wait outlives the region.
    tokio::time::timeout(Duration::from_secs(10), async {
        close_region(&engine, region_id).await;
        log_store.seal_open_batch().await.unwrap();
        wait.await.unwrap();
    })
    .await
    .unwrap();

    // A stopped engine no longer holds the log store.
    log_store.stop().await.unwrap();
    engine.stop().await.unwrap();
    assert_eq!(1, Arc::strong_count(&log_store));
}

#[tokio::test]
async fn test_wait_region_durable_returns_at_once() {
    let mut env = TestEnv::with_prefix("no-wait-region-durable").await;
    let (object_store_engine, _log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    create_region_with_rows(&object_store_engine, region_id, 0, 3).await;

    let mut env = TestEnv::with_prefix("no-wait-region-durable-raft-engine").await;
    let raft_engine = env.create_engine(MitoConfig::default()).await;
    let request = CreateRequestBuilder::new().build();
    let schema = rows_schema(&request);
    raft_engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    let rows = build_rows(0, 3);
    put_rows(&raft_engine, region_id, Rows { schema, rows }).await;

    for engine in [object_store_engine, raft_engine] {
        let wait = engine.wait_region_durable(region_id);
        wait.now_or_never().unwrap().unwrap();
    }
}

/// A region without a WAL provider hands nothing over: the object store WAL, which has no region
/// for it, is not called, and the given entry id is the bound.
#[tokio::test]
async fn test_handoff_of_a_region_without_a_wal_provider_does_nothing() {
    let log_store = new_log_store().await;
    let wal = crate::wal::Wal::new(log_store.clone());
    let bound = wal
        .handoff(RegionId::new(1, 1), &Provider::Noop, 42)
        .await
        .unwrap();
    assert_eq!(42, bound);
    log_store.stop().await.unwrap();
}

pub(crate) async fn new_log_store() -> Arc<ObjectStoreLogStore> {
    ObjectStoreLogStore::try_new(
        ObjectStore::new(Memory::default()).unwrap(),
        &wal_config(),
        0,
        FIXED_DIRECTORY_GENERATION,
    )
    .await
    .unwrap()
}

/// Holds the swap of a reloaded region until released.
#[derive(Default)]
struct ReloadSwapBlocker {
    entered: Notify,
    release: Notify,
}

#[async_trait]
impl EventListener for ReloadSwapBlocker {
    async fn on_region_reload_swap(&self, _region_id: RegionId) {
        self.entered.notify_one();
        self.release.notified().await;
    }
}

/// Holds a catchup before it reopens the region until released.
#[derive(Default)]
struct CatchupReopenBlocker {
    entered: Notify,
    release: Notify,
}

#[async_trait]
impl EventListener for CatchupReopenBlocker {
    async fn on_catchup_reopen_begin(&self, _region_id: RegionId) {
        self.entered.notify_one();
        self.release.notified().await;
    }
}

pub(crate) async fn put_range(
    engine: &MitoEngine,
    region_id: RegionId,
    schema: &[ColumnSchema],
    start: usize,
    end: usize,
) {
    let rows = Rows {
        schema: schema.to_vec(),
        rows: build_rows(start, end),
    };
    put_rows(engine, region_id, rows).await;
}

/// The candidate lease id of the test catchups, all of one migration unless a test says otherwise.
pub(crate) const CANDIDATE_LEASE_ID: u64 = 7;

pub(crate) async fn wait_until(condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

/// Returns whether the engine registers another instance of the region than `old`.
pub(crate) fn is_replaced(engine: &MitoEngine, old: &MitoRegionRef) -> bool {
    engine
        .get_region(old.region_id)
        .is_some_and(|region| !Arc::ptr_eq(&region, old))
}

pub(crate) async fn next_manifest_version(region: &MitoRegionRef) -> u64 {
    region
        .region_ctx
        .manifest_lock_for_test()
        .read()
        .await
        .last_version()
        + 1
}

/// Enters staging with a new partition expression, which saves a staging manifest.
fn enter_staging_request() -> RegionRequest {
    let partition_expr = col("field_0")
        .gt_eq(Value::Float64(0.0.into()))
        .and(col("field_0").lt(Value::Float64(100.0.into())))
        .as_json_str()
        .unwrap();
    RegionRequest::EnterStaging(EnterStagingRequest {
        partition_directive: StagingPartitionDirective::UpdatePartitionExpr(partition_expr),
    })
}

/// Enters staging and stages an edit that adds a file the region already has.
async fn stage_file_edit(engine: &MitoEngine, region: &MitoRegionRef) {
    let region_id = region.region_id;
    let file = region
        .region_ctx
        .manifest()
        .await
        .files
        .values()
        .next()
        .unwrap()
        .clone();
    engine
        .handle_request(region_id, enter_staging_request())
        .await
        .unwrap();
    let partition_expr = region
        .state_control()
        .staging_partition_info()
        .unwrap()
        .partition_expr()
        .unwrap()
        .to_string();
    let (sender, receiver) = oneshot::channel();
    engine
        .inner
        .workers
        .submit_to_worker(
            region_id,
            WorkerRequest::EditRegion(
                RegionEditRequest::new(
                    region_id,
                    edit_files(vec![file.as_ref().clone()], vec![]),
                    false,
                    sender,
                )
                .for_staging(partition_expr),
            ),
        )
        .await
        .unwrap();
    receiver.await.unwrap().unwrap();
}

/// Fences the region as a version conflict does, without notifying its worker.
pub(crate) async fn fence(region: &MitoRegionRef) {
    region.region_ctx.fence_for_reload().await;
}

/// Notifies the region's worker as a commit outside the worker that fenced it does.
async fn notify_fenced(engine: &MitoEngine, region_id: RegionId) {
    let notify = BackgroundNotify::RegionFenced;
    let request = WorkerRequest::Background { region_id, notify };
    engine
        .inner
        .workers
        .submit_to_worker(region_id, request)
        .await
        .unwrap();
}

/// Publishes the next manifest version as another writer, so that the next flush of the region
/// conflicts. Returns the instance the flush fenced.
async fn flush_into_conflict(
    engine: &MitoEngine,
    env: &TestEnv,
    table_dir: &str,
    region_id: RegionId,
) -> MitoRegionRef {
    let region = engine.get_region(region_id).unwrap();
    let region_dir = region_dir_from_table_dir(table_dir, region_id, PathType::Bare);
    let version = next_manifest_version(&region).await;
    let store = env.get_object_store().unwrap();
    publish_delta(
        &store,
        &region_dir,
        version,
        encode_delta(nop_action()).await,
    )
    .await;
    let flush = RegionRequest::Flush(RegionFlushRequest::default());
    let error = engine.handle_request(region_id, flush).await.unwrap_err();
    assert!(format!("{error:?}").contains("conflicts"), "{error:?}");
    region
}

#[rstest]
#[case::flush(RegionRequest::Flush(RegionFlushRequest::default()), 0)]
#[case::compaction(
    RegionRequest::Compact(RegionCompactRequest {
        options: compact_request::Options::StrictWindow(StrictWindow { window_seconds: 3600 }),
        ..Default::default()
    }),
    2
)]
#[tokio::test]
async fn test_commit_after_deadline_sends_nothing(
    #[case] commit: RegionRequest,
    #[case] flushes: usize,
) {
    let mut env = TestEnv::with_prefix("commit-after-deadline").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, schema, deadline) =
        create_leased_region(&mut env, region_id).await;
    for start in (0..flushes).map(|i| i * 3) {
        put_range(&engine, region_id, &schema, start, start + 3).await;
        flush_region(&engine, region_id, None).await;
    }
    put_range(&engine, region_id, &schema, 6, 9).await;
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await - 1;
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let ssts = count_ssts(&store, &region_dir).await;

    engine.freeze_lease_clock(deadline);
    let error = engine.handle_request(region_id, commit).await.unwrap_err();

    assert!(
        format!("{error:?}").contains("does not hold a valid leader lease"),
        "{error:?}"
    );
    assert_eq!(version + 1, next_manifest_version(&region).await);
    let delta = gen_path(
        &manifest_dir(&region_dir),
        &delta_file(version + 1),
        CompressionType::Gzip,
    );
    assert!(!store.exists(&delta).await.unwrap());
    assert_eq!(ssts, count_ssts(&store, &region_dir).await);
    assert!(!region.state_control().is_reload_pending());
    assert!(region.is_writable());
}

#[tokio::test]
async fn test_staging_save_after_deadline_sends_nothing() {
    let mut env = TestEnv::with_prefix("staging-after-deadline").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, _, deadline) = create_leased_region(&mut env, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;

    // The memtable is empty, so entering staging stages its change without a flush.
    engine.freeze_lease_clock(deadline);
    let error = engine
        .handle_request(region_id, enter_staging_request())
        .await
        .unwrap_err();

    assert!(
        format!("{error:?}").contains("does not hold a valid leader lease"),
        "{error:?}"
    );
    assert_eq!(version, next_manifest_version(&region).await);
    let manager = region.region_ctx.manifest_lock_for_test().read().await;
    assert!(manager.staged_actions().is_none());
    drop(manager);
    assert!(!region.state_control().is_reload_pending());
    assert!(region.is_writable());
}

#[tokio::test]
async fn test_end_of_staging_after_deadline_sends_nothing() {
    let mut env = TestEnv::with_prefix("end-staging-after-deadline").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, schema, deadline) =
        create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    flush_region(&engine, region_id, None).await;
    let region = engine.get_region(region_id).unwrap();
    stage_file_edit(&engine, &region).await;
    let version = next_manifest_version(&region).await;

    engine.freeze_lease_clock(deadline);
    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Leader)
        .await
        .unwrap();

    assert!(response.is_invalid_transition(), "{response:?}");
    assert_eq!(version, next_manifest_version(&region).await);
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let delta = gen_path(
        &manifest_dir(&region_dir),
        &delta_file(version),
        CompressionType::Gzip,
    );
    assert!(!store.exists(&delta).await.unwrap());
    assert!(region.is_follower());
    assert!(!region.state_control().is_reload_pending());
    // The staged edit leaves with staging.
    assert!(region.region_ctx.staged_manifest().await.is_none());
}

#[tokio::test]
async fn test_default_mode_commit_ignores_leader_deadline() {
    let mut env = TestEnv::with_prefix("default-mode-deadline").await;
    let (engine, _log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;

    // The region has no Leader deadline, which counts as passed.
    flush_region(&engine, region_id, None).await;

    let region = engine.get_region(region_id).unwrap();
    assert_eq!(1, region.version().ssts.levels()[0].files.len());
}

#[tokio::test]
async fn test_lease_on_fenced_region_only_extends_deadline() {
    let mut env = TestEnv::with_prefix("lease-on-fenced-region").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, _, deadline) = create_leased_region(&mut env, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    fence(&region).await;
    let fenced_deadline = region.state_control().leader_deadline();

    let later = deadline + Duration::from_secs(10);
    let promoted = engine
        .set_region_role_with_lease(region_id, RegionRole::Leader, Instant::now(), later, None)
        .unwrap();

    assert!(!promoted);
    assert!(region.state_control().leader_deadline() > fenced_deadline);
    assert!(region.is_follower());
}

#[rstest]
#[case::downgrading_leader(SettableRegionRoleState::DowngradingLeader)]
#[case::follower(SettableRegionRoleState::Follower)]
#[tokio::test]
async fn test_fenced_region_refuses_downgrade(#[case] state: SettableRegionRoleState) {
    let mut env = TestEnv::with_prefix("downgrade-fenced-region").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, _, _) = create_leased_region(&mut env, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    fence(&region).await;
    // The refusal comes before asking whether the caller gave up.
    let result = region.set_role_state_gracefully(state, async {}, || unreachable!());
    assert_eq!(
        StatusCode::RegionBusy,
        result.await.unwrap_err().status_code()
    );

    let response = engine
        .set_region_role_state_gracefully(region_id, state)
        .await
        .unwrap();

    let SetRegionRoleStateResponse::InvalidTransition(error) = response else {
        panic!("a fenced region reported a downgrade: {response:?}");
    };
    assert!(error.retry_hint().is_retryable(), "{error:?}");
}

#[tokio::test]
async fn test_fenced_region_refuses_upgrade() {
    let mut env = TestEnv::with_prefix("upgrade-fenced-region").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, _, _) = create_leased_region(&mut env, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    fence(&region).await;

    let catchup = RegionRequest::Catchup(RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        ..Default::default()
    });
    let error = engine.handle_request(region_id, catchup).await.unwrap_err();

    assert!(error.retry_hint().is_retryable(), "{error:?}");
    assert!(Arc::ptr_eq(&region, &engine.get_region(region_id).unwrap()));
    assert!(region.is_follower());
}

/// While a catchup is about to reopen the region, a commit that fences the region makes the
/// catchup refuse the reopen with a retryable error, and a Leader lease does not promote the
/// region, which the catchup promotes when it ends.
#[rstest]
#[case::fence(false)]
#[case::lease(true)]
#[tokio::test]
async fn test_fence_or_lease_during_catchup_reopen(#[case] lease: bool) {
    let mut env = TestEnv::with_prefix("fence-during-catchup").await;
    let listener = Arc::new(CatchupReopenBlocker::default());
    let engine = env
        .create_engine_with_log_store_and_time(
            MitoConfig::default(),
            new_log_store().await,
            Arc::new(StdTimeProvider),
            Some(listener.clone()),
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, _) = create_leased_region_on(&engine, region_id).await;
    // Rows left in the memtable make the catchup reopen the region.
    put_range(&engine, region_id, &schema, 0, 3).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let catchup = {
        let engine = engine.clone();
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };

    // The catchup passed its entry check.
    listener.entered.notified().await;
    if lease {
        let deadline = Instant::now() + Duration::from_secs(10);
        let promoted = engine
            .set_region_role_with_lease(
                region_id,
                RegionRole::Leader,
                Instant::now(),
                deadline,
                None,
            )
            .unwrap();
        assert!(!promoted);
        assert!(region.is_follower());
    } else {
        // A commit fences the region before the reopen.
        fence(&region).await;
    }
    listener.release.notify_one();

    let result = catchup.await.unwrap();
    if lease {
        result.unwrap();
        assert!(engine.get_region(region_id).unwrap().is_writable());
    } else {
        let error = result.unwrap_err();
        assert!(error.retry_hint().is_retryable(), "{error:?}");
        assert!(Arc::ptr_eq(&region, &engine.get_region(region_id).unwrap()));
    }
}

/// A Leader lease that arrives while a catchup waits for its hand-off to become durable does not
/// promote the region the catchup reopened; the catchup promotes it when it ends.
#[tokio::test]
async fn test_leader_lease_during_handoff_does_not_promote() {
    let mut env = TestEnv::with_prefix("lease-during-handoff")
        .await
        .with_node_id(1);
    let region_id = RegionId::new(1, 1);
    let (engine, log_store, table_dir, schema, deadline) =
        create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    flush_region(&engine, region_id, None).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let old = engine.get_region(region_id).unwrap();
    // A version another writer published makes the catchup reopen the region.
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let version = next_manifest_version(&old).await;
    publish_delta(
        &store,
        &region_dir,
        version,
        encode_delta(nop_action()).await,
    )
    .await;
    let reported_entry_id = old.version().flushed_entry_id;
    log_store.hold_creates();
    let catchup = {
        let engine = engine.clone();
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            entry_id: Some(reported_entry_id),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };

    // The hand-off of the reopened region waits for the object that carries its record.
    log_store.wait_for_parked_creates(1).await.unwrap();
    assert!(!catchup.is_finished());
    assert!(is_replaced(&engine, &old));
    let region = engine.get_region(region_id).unwrap();
    let promoted = engine
        .set_region_role_with_lease(
            region_id,
            RegionRole::Leader,
            Instant::now(),
            deadline,
            None,
        )
        .unwrap();
    assert!(!promoted);
    assert!(region.is_follower());

    log_store.release_creates();
    catchup.await.unwrap().unwrap();
    assert!(region.is_writable());
    assert_eq!(3, count_rows(&engine, region_id).await);
}

/// A catchup that makes a region writable first commits an empty edit as the version after the
/// manifest it read, as a Follower whose Leader deadline has passed.
#[tokio::test]
async fn test_catchup_commits_the_next_version_before_it_promotes() {
    let mut env = TestEnv::with_prefix("catchup-commits-next-version").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, _, deadline) = create_leased_region(&mut env, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    engine.freeze_lease_clock(deadline);
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    let files = region.version().ssts.levels()[0].files.len();
    let last_checkpoint_version = || async {
        let mut manager = region.region_ctx.manifest_lock_for_test().write().await;
        manager.wait_for_pending_checkpoint().await;
        manager.checkpointer().last_checkpoint_version()
    };
    let checkpoint = last_checkpoint_version().await;

    let catchup = RegionRequest::Catchup(RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        ..Default::default()
    });
    engine.handle_request(region_id, catchup).await.unwrap();

    assert!(region.is_writable());
    assert_eq!(version, next_manifest_version(&region).await - 1);
    assert_eq!(files, region.version().ssts.levels()[0].files.len());
    // Every commit checkpoints under this configuration, except the catchup's.
    assert_eq!(checkpoint, last_checkpoint_version().await);
}

/// When another writer committed other content as the version the catchup's empty edit takes,
/// the commit fails with a retryable error and leaves the region a Follower that is not fenced,
/// so the next catchup reopens it from the newer manifest and promotes it.
#[tokio::test]
async fn test_catchup_commit_conflict_keeps_the_region_a_follower() {
    let mut env = TestEnv::with_prefix("catchup-commit-conflict").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, _, _) = create_leased_region(&mut env, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    let other = RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
        timestamp_ms: Some(1),
        ..Default::default()
    }));
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    publish_delta(&store, &region_dir, version, encode_delta(other).await).await;

    let error = region
        .region_ctx
        .commit_catchup(|| false)
        .await
        .err()
        .unwrap();
    assert!(error.retry_hint().is_retryable(), "{error:?}");
    assert!(region.is_follower());
    assert!(!region.state_control().is_reload_pending());
    assert!(
        !region
            .region_ctx
            .manifest_lock_for_test()
            .read()
            .await
            .is_stopped()
    );

    let catchup = RegionRequest::Catchup(RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        ..Default::default()
    });
    engine.handle_request(region_id, catchup).await.unwrap();
    assert!(is_replaced(&engine, &region));
    let region = engine.get_region(region_id).unwrap();
    assert!(region.is_writable());
    assert_eq!(version + 2, next_manifest_version(&region).await);
}

/// A checkpoint that covers the version the catchup's empty edit took means a writer that already
/// cleaned that version name up, so the commit fails as a conflict and applies nothing.
#[tokio::test]
async fn test_catchup_commit_covered_by_a_checkpoint_conflicts() {
    let mut env = TestEnv::with_prefix("catchup-commit-checkpointed").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, _, _) = create_leased_region(&mut env, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let checkpoint = gen_path(
        &manifest_dir(&region_dir),
        &checkpoint_file(version),
        CompressionType::Gzip,
    );
    store.write(&checkpoint, Vec::<u8>::new()).await.unwrap();

    let error = region
        .region_ctx
        .commit_catchup(|| false)
        .await
        .err()
        .unwrap();
    assert!(
        matches!(error, Error::ManifestVersionConflict { .. }),
        "{error:?}"
    );
    assert_eq!(version, next_manifest_version(&region).await);
    assert!(region.is_follower());
}

/// A region that a stop already marked, while the stop still waits to stop its manifest manager,
/// commits nothing for its catchup.
#[tokio::test]
async fn test_catchup_commit_of_a_stopping_region_commits_nothing() {
    let mut env = TestEnv::with_prefix("catchup-commit-stopping").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, _, _) = create_leased_region(&mut env, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    region.region_ctx.mark_stopped_for_test();

    let error = region
        .region_ctx
        .commit_catchup(|| false)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, Error::RegionStopped { .. }), "{error:?}");
    assert_eq!(version, next_manifest_version(&region).await);
}

/// A catchup whose hand-off fails returns a retryable error before it replays or commits, and
/// leaves the region a Follower; the next catchup makes the region writable.
#[tokio::test]
async fn test_catchup_whose_handoff_fails_can_be_retried() {
    let mut env = TestEnv::with_prefix("catchup-handoff-fails")
        .await
        .with_node_id(1);
    let region_id = RegionId::new(1, 1);
    let (engine, log_store, _, _, _) = create_leased_region(&mut env, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    let catchup = || {
        RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            entry_id: Some(region.version().flushed_entry_id),
            ..Default::default()
        })
    };

    log_store.fail_creates();
    let error = engine
        .handle_request(region_id, catchup())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::HandoffWal { .. })
        ),
        "{error:?}"
    );
    assert!(error.retry_hint().is_retryable(), "{error:?}");
    assert!(region.is_follower());
    assert_eq!(version, next_manifest_version(&region).await);

    log_store.allow_creates();
    engine.handle_request(region_id, catchup()).await.unwrap();
    assert!(region.is_writable());
}

/// A region promoted directly while its catchup waits for the hand-off is no longer the Follower
/// the catchup commits for, so the catchup fails without committing.
#[tokio::test]
async fn test_catchup_of_a_region_promoted_meanwhile_commits_nothing() {
    let mut env = TestEnv::with_prefix("catchup-promoted-meanwhile")
        .await
        .with_node_id(1);
    let region_id = RegionId::new(1, 1);
    let (engine, log_store, _, _, _) = create_leased_region(&mut env, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    log_store.hold_creates();
    let catchup = {
        let engine = engine.clone();
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            entry_id: Some(region.version().flushed_entry_id),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };
    log_store.wait_for_parked_creates(1).await.unwrap();
    engine
        .set_region_role(region_id, RegionRole::Leader)
        .unwrap();

    log_store.release_creates();
    let error = catchup.await.unwrap().unwrap_err();
    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::RegionState { .. })
        ),
        "{error:?}"
    );
    assert_eq!(version, next_manifest_version(&region).await);
}

/// Without conditional publication the catchup commits nothing.
#[tokio::test]
async fn test_catchup_without_conditional_publication_commits_nothing() {
    let mut env = TestEnv::with_prefix("catchup-unconditional").await;
    let (engine, _log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    create_region(&engine, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;

    let catchup = RegionRequest::Catchup(RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        ..Default::default()
    });
    engine.handle_request(region_id, catchup).await.unwrap();

    assert!(region.is_writable());
    assert_eq!(version, next_manifest_version(&region).await);
}

/// Fails every read of a manifest file.
struct FailedManifestReader;

impl oio::StreamRead for FailedManifestReader {
    async fn open(&self, _: BytesRange) -> mock::Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        Err(mock::Error::new(
            mock::ErrorKind::Unexpected,
            "mock manifest read failure",
        ))
    }
}

#[derive(Clone, Copy, PartialEq)]
enum CatchupEnd {
    Failed,
    NotSetWritable,
    ReopenFails,
}

/// A catchup that ends without promoting the region, because it failed, its reopen failed or it
/// does not make the region writable, lets the next Leader lease promote it.
#[rstest]
#[case::failed(CatchupEnd::Failed)]
#[case::not_set_writable(CatchupEnd::NotSetWritable)]
#[case::reopen_fails(CatchupEnd::ReopenFails)]
#[tokio::test]
async fn test_leader_lease_after_catchup_without_promotion_promotes(#[case] end: CatchupEnd) {
    let fail_manifest_reads = Arc::new(AtomicBool::new(false));
    let armed = fail_manifest_reads.clone();
    let layer = MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _args, inner| {
            if armed.load(Ordering::Relaxed) && path.contains("/manifest/") {
                Box::new(oio::StreamReader::new(FailedManifestReader))
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::with_prefix("lease-after-catchup")
        .await
        .with_mock_layer(layer)
        .with_node_id(1);
    let region_id = RegionId::new(1, 1);
    let (engine, log_store, _, schema, deadline) = create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    // Only `ReopenFails` leaves rows in the memtable, which makes the catchup reopen the region.
    if end != CatchupEnd::ReopenFails {
        flush_region(&engine, region_id, None).await;
    }
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    let flushed_entry_id = region.version().flushed_entry_id;
    let request = RegionCatchupRequest {
        set_writable: end != CatchupEnd::NotSetWritable,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        entry_id: match end {
            // The catchup cannot hand over the entry its unknown source reported.
            CatchupEnd::Failed => Some(flushed_entry_id + 1),
            // A catchup that does not make the region writable hands nothing over.
            CatchupEnd::NotSetWritable => Some(flushed_entry_id),
            CatchupEnd::ReopenFails => None,
        },
        ..Default::default()
    };
    fail_manifest_reads.store(end == CatchupEnd::ReopenFails, Ordering::Relaxed);
    // The failed catchup fails before the hand-off, which would fail with a storage error.
    if end == CatchupEnd::Failed {
        log_store.fail_creates();
    }
    let caught_up = engine
        .handle_request(region_id, RegionRequest::Catchup(request))
        .await;
    fail_manifest_reads.store(false, Ordering::Relaxed);
    log_store.allow_creates();
    match end {
        CatchupEnd::Failed => {
            let error = caught_up.unwrap_err();
            assert!(
                matches!(
                    error.as_any().downcast_ref::<crate::error::Error>(),
                    Some(crate::error::Error::InvalidRequest { .. })
                ),
                "{error:?}"
            );
        }
        CatchupEnd::ReopenFails => {
            let error = caught_up.unwrap_err();
            assert!(
                format!("{error:?}").contains("mock manifest read failure"),
                "{error:?}"
            );
        }
        CatchupEnd::NotSetWritable => {
            caught_up.unwrap();
        }
    }
    assert!(Arc::ptr_eq(&region, &engine.get_region(region_id).unwrap()));
    assert!(region.is_follower());
    assert_eq!(version, next_manifest_version(&region).await);

    let promoted = engine
        .set_region_role_with_lease(
            region_id,
            RegionRole::Leader,
            Instant::now(),
            deadline,
            None,
        )
        .unwrap();
    assert!(promoted);
    assert!(region.is_writable());
}

#[tokio::test]
async fn test_conflict_reloads_region() {
    let mut env = TestEnv::with_prefix("conflict-reloads-region").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, schema, _) =
        create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    flush_region(&engine, region_id, None).await;
    put_range(&engine, region_id, &schema, 3, 6).await;

    let old = flush_into_conflict(&engine, &env, &table_dir, region_id).await;

    assert!(
        old.region_ctx
            .manifest_lock_for_test()
            .read()
            .await
            .is_stopped()
    );
    assert!(old.state_control().is_reload_pending());
    assert!(old.is_follower());
    wait_until(|| is_replaced(&engine, &old)).await;
    let region = engine.get_region(region_id).unwrap();
    assert!(region.is_follower());
    assert!(!region.state_control().is_reload_pending());
    assert_eq!(
        old.version_control.current().last_sequence,
        region.version_control.current().last_sequence
    );
    assert_eq!(6, count_rows(&engine, region_id).await);
    assert!(!engine.is_region_catching_up(region_id));
}

/// The persisting of backfilled metadata that the end of a wait for the Leader lease spawns
/// outside the worker asks the worker to reload the region it fenced on a newer manifest.
#[tokio::test]
async fn test_conflicting_backfill_asks_for_reload() {
    let region_id = RegionId::new(1, 1);
    let expr = r#"{"Expr":{"lhs":{"Column":"a"},"op":"GtEq","rhs":{"Value":{"UInt32":10}}}}"#;
    let mut env = TestEnv::with_prefix("backfill-conflict-reload")
        .await
        .with_partition_expr_fetcher(new_dummy_fetcher(region_id, expr.to_string()));
    let (engine, _log_store) = new_engine(&mut env).await;
    engine.require_write_lease();
    engine.freeze_lease_clock(Instant::now());
    let request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY])
        .partition_expr_json(None)
        .build();
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    close_region(&engine, region_id).await;
    let open = RegionRequest::Open(open_request(table_dir.clone()));
    engine.handle_request(region_id, open).await.unwrap();
    let now = Instant::now();
    engine
        .set_region_role_with_lease(
            region_id,
            RegionRole::Leader,
            now,
            now + Duration::from_secs(10),
            None,
        )
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let version = next_manifest_version(&region).await;
    let store = env.get_object_store().unwrap();
    publish_delta(
        &store,
        &region_dir,
        version,
        encode_delta(nop_action()).await,
    )
    .await;
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);

    crate::worker::persist_backfilled_metadata_and_notify_if_fenced(&sender, &region).await;

    assert!(region.state_control().is_reload_pending());
    let request = receiver.try_recv().unwrap().request;
    assert!(matches!(
        request,
        WorkerRequest::Background {
            region_id: notified,
            notify: BackgroundNotify::RegionFenced,
        } if notified == region_id
    ));
}

/// A fenced instance replies to queued requests even when its reload waits
/// indefinitely. Close still checks whether the caller requires a flush.
#[rstest]
#[case::drop(RegionRequest::Drop(RegionDropRequest {
    fast_path: false,
    force: false,
    partial_drop: false,
}), StatusCode::RegionBusy)]
#[case::close(RegionRequest::Close(RegionCloseRequest { flush_on_close: true }), StatusCode::RegionNotReady)]
#[case::flush(
    RegionRequest::Flush(RegionFlushRequest::default()),
    StatusCode::RegionNotFound
)]
#[tokio::test]
async fn test_fenced_region_replies_before_reload(
    #[case] request: RegionRequest,
    #[case] expected: StatusCode,
) {
    use super::edit_region_test::{test_region_edit, wait_until_region_is_in_editing};

    let mut env = TestEnv::with_prefix("fenced-region-requests").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(
            MitoConfig {
                num_workers: 1,
                ..Default::default()
            },
            &held_wal_config(),
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    let region = engine.get_region(region_id).unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    publish_delta(
        &env.get_object_store().unwrap(),
        &region_dir,
        next_manifest_version(&region).await,
        encode_delta(nop_action()).await,
    )
    .await;

    let guard = region.region_ctx.manifest_lock_for_test().write().await;
    let edit = {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .edit_region(region_id, test_region_edit(region_id, FileId::random()))
                .await
        })
    };
    wait_until_region_is_in_editing(&region).await;
    let (request, mut reply) =
        WorkerRequest::try_from_region_request(region_id, request, None).unwrap();
    engine
        .inner
        .workers
        .submit_to_worker(region_id, request)
        .await
        .unwrap();
    // A close of an absent region on the same worker acknowledges receipt.
    close_region(&engine, RegionId::new(1, 2)).await;
    assert!(matches!(
        reply.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    drop(guard);

    tokio::time::timeout(Duration::from_secs(10), async {
        edit.await.unwrap().unwrap_err();
        log_store.wait_for_durability_waits(1).await.unwrap();
        assert!(region.state_control().is_reload_pending());
        let error = reply.await.unwrap().unwrap_err();
        assert_eq!(expected, error.status_code(), "{error:?}");
        assert!(engine.is_region_exists(region_id));
        close_region(&engine, region_id).await;
        assert!(!engine.is_region_exists(region_id));
    })
    .await
    .unwrap();
    log_store.seal_open_batch().await.unwrap();
    wait_until(|| !engine.is_region_catching_up(region_id)).await;
    assert!(!engine.is_region_exists(region_id));
}

/// A manifest sync and a follower's skip-WAL change are refused while the reload runs, which
/// reopens the region with the options it read when it began, and the reloaded instance accepts
/// the change.
#[tokio::test]
async fn test_reload_waits_for_held_upload() {
    let mut env = TestEnv::with_prefix("reload-waits-for-upload").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    let old = engine.get_region(region_id).unwrap();
    fence(&old).await;

    notify_fenced(&engine, region_id).await;
    let waits = log_store.wait_for_durability_waits(1);
    tokio::time::timeout(Duration::from_secs(10), waits)
        .await
        .unwrap()
        .unwrap();
    assert!(!is_replaced(&engine, &old));
    let version = old.region_ctx.manifest_version().await;
    let sync_error = sync_within_timeout(&engine, region_id, version)
        .await
        .unwrap_err();
    assert_eq!(
        StatusCode::RegionBusy,
        sync_error.status_code(),
        "{sync_error:?}"
    );
    let error = tokio::time::timeout(
        Duration::from_secs(10),
        engine.handle_request(region_id, set_skip_wal_request(true)),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    log_store.seal_open_batch().await.unwrap();

    wait_until(|| is_replaced(&engine, &old)).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
    engine
        .handle_request(region_id, set_skip_wal_request(true))
        .await
        .unwrap();
    assert!(
        engine
            .get_region(region_id)
            .unwrap()
            .version()
            .options
            .skip_wal
    );
}

#[tokio::test]
async fn test_reload_waits_for_running_checkpoint() {
    let (blocker, layer) = CheckpointTaskBlocker::block_last_checkpoint_write();
    let mut env = TestEnv::with_prefix("reload-waits-for-running-checkpoint")
        .await
        .with_mock_layer(layer);
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, schema, _) = create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    // The flush starts a checkpoint, which blocks after it has created `_last_checkpoint`
    // and before it has written the pointer.
    flush_region(&engine, region_id, None).await;
    blocker.wait_until_blocked().await;
    let old = engine.get_region(region_id).unwrap();
    let wait_started = old
        .region_ctx
        .manifest_lock_for_test()
        .read()
        .await
        .checkpointer()
        .pending_checkpoint_wait_started();
    fence(&old).await;

    notify_fenced(&engine, region_id).await;
    tokio::time::timeout(Duration::from_secs(10), wait_started.notified())
        .await
        .expect("the reload does not wait for the checkpoint");
    // The worker takes the manifest lock of the fenced instance, for example to close it,
    // while the reload waits.
    let manager = tokio::time::timeout(
        Duration::from_secs(10),
        old.region_ctx.manifest_lock_for_test().write(),
    )
    .await
    .expect("the reload holds the manifest lock while it waits");
    drop(manager);
    assert!(!is_replaced(&engine, &old));
    blocker.release();

    wait_until(|| is_replaced(&engine, &old)).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_reload_waits_for_running_flush() {
    let mut env = TestEnv::with_prefix("reload-waits-for-flush").await;
    let listener = Arc::new(FlushCancellationListener::default());
    let engine = env
        .create_engine_with_log_store_and_time(
            MitoConfig::default(),
            new_log_store().await,
            Arc::new(StdTimeProvider),
            Some(listener.clone()),
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    let flush = tokio::spawn({
        let engine = engine.clone();
        let request = RegionRequest::Flush(RegionFlushRequest::default());
        async move { engine.handle_request(region_id, request).await }
    });
    listener.wait_flush_started().await;
    let old = engine.get_region(region_id).unwrap();
    fence(&old).await;

    notify_fenced(&engine, region_id).await;
    // The worker handles a background notification before the requests it receives with it.
    let catchup = RegionRequest::Catchup(RegionCatchupRequest::default());
    engine.handle_request(region_id, catchup).await.unwrap_err();
    assert!(!engine.is_region_catching_up(region_id));
    assert!(!is_replaced(&engine, &old));

    listener.resume_flush();
    flush.await.unwrap().unwrap_err();
    wait_until(|| is_replaced(&engine, &old)).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
}

/// Holds the next manifest hook call after it is armed until released.
#[derive(Debug, Default)]
struct BlockingManifestHook {
    armed: AtomicBool,
    entered: Notify,
    release: Notify,
    /// The version and actions of the call it held last.
    held: Mutex<Option<(ManifestVersion, RegionMetaActionList)>>,
}

#[async_trait]
impl RegionHook for BlockingManifestHook {
    async fn on_manifest_updated(
        &self,
        _region_id: RegionId,
        action_list: &RegionMetaActionList,
        manifest_version: ManifestVersion,
    ) {
        if self.armed.swap(false, Ordering::Relaxed) {
            *self.held.lock().unwrap() = Some((manifest_version, action_list.clone()));
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

/// A catchup's edit fires the manifest hook after the manifest lock is released and before the
/// region is promoted: the empty edit of a replay, or a handover's floor in the closed case,
/// where a close while the hook runs leaves the region unpromoted. While the hook runs, the
/// catchup refuses a manifest sync and a follower's option change, and a follower opened after
/// the close accepts both.
#[rstest]
#[case::promoted(false)]
#[case::closed(true)]
#[tokio::test]
async fn test_catchup_commit_fires_the_hook_after_unlocking(#[case] close: bool) {
    let mut env = TestEnv::with_prefix("catchup-commit-hook")
        .await
        .with_node_id(1);
    let hook = Arc::new(BlockingManifestHook::default());
    let plugins = Plugins::new();
    plugins.insert::<RegionHookRef>(hook.clone());
    let engine = env
        .create_engine_with_log_store_and_plugins(
            MitoConfig::default(),
            new_log_store().await,
            plugins,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, _, _) = create_leased_region_on(&engine, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    hook.armed.store(true, Ordering::Relaxed);
    let catchup = {
        let engine = engine.clone();
        // The closed case hands the region over, with a reported entry.
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            entry_id: close.then_some(0),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };

    tokio::time::timeout(Duration::from_secs(10), hook.entered.notified())
        .await
        .unwrap();
    let (held_version, actions) = hook.held.lock().unwrap().take().unwrap();
    assert_eq!(version, held_version);
    if close {
        // The handover's edit records only this node's handoff floor.
        assert!(
            matches!(actions.actions.as_slice(), [RegionMetaAction::Edit(edit)]
                if edit.wal_recovery.handoff_floor.as_ref().is_some_and(|floor| floor.node_id == 1)
                    && edit.wal_recovery.pending_tails.is_none()
                    && edit.committed_sequence.is_none()),
            "{actions:?}"
        );
    } else {
        assert_eq!(
            RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit::default())),
            actions
        );
    }
    // The hook runs without the manifest lock, before the promotion.
    let manager = tokio::time::timeout(
        Duration::from_secs(10),
        region.region_ctx.manifest_lock_for_test().read(),
    )
    .await
    .unwrap();
    assert_eq!(version, manager.manifest().manifest_version);
    drop(manager);
    assert!(region.is_follower());
    let sync_error = sync_within_timeout(&engine, region_id, version)
        .await
        .unwrap_err();
    let alter_error = tokio::time::timeout(
        Duration::from_secs(10),
        engine.handle_request(region_id, set_skip_wal_request(true)),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        StatusCode::RegionBusy,
        sync_error.status_code(),
        "{sync_error:?}"
    );
    assert_eq!(
        StatusCode::RegionBusy,
        alter_error.status_code(),
        "{alter_error:?}"
    );
    if close {
        close_region(&engine, region_id).await;
        // A follower opened after the close is not refused for the closed instance's catchup,
        // which is still registered.
        engine
            .handle_request(region_id, RegionRequest::Open(open_request(table_dir)))
            .await
            .unwrap();
        let worker = engine.inner.workers.worker(region_id);
        assert!(worker.catchup_regions().is_region_exists(region_id));
        let reopened = engine.get_region(region_id).unwrap();
        let current = reopened.region_ctx.manifest_version().await;
        sync_within_timeout(&engine, region_id, current)
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            engine.handle_request(region_id, set_skip_wal_request(true)),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(reopened.version().options.skip_wal);
    }

    hook.release.notify_one();
    let caught_up = catchup.await.unwrap();
    if close {
        let error = caught_up.unwrap_err();
        assert_eq!(StatusCode::RegionNotFound, error.status_code());
        assert!(region.is_follower());
    } else {
        caught_up.unwrap();
        assert!(region.is_writable());
    }
}

/// A catchup whose caller gives up after the catchup committed, here while the commit's hook runs,
/// still applies its edit and makes the region writable: the receiver is observed only before the
/// commit.
#[rstest]
#[case::replayed(false)]
#[case::handed_over(true)]
#[tokio::test]
async fn test_catchup_abandoned_after_its_commit_still_promotes(#[case] handover: bool) {
    let mut env = TestEnv::with_prefix("catchup-abandoned-after-commit")
        .await
        .with_node_id(1);
    let hook = Arc::new(BlockingManifestHook::default());
    let plugins = Plugins::new();
    plugins.insert::<RegionHookRef>(hook.clone());
    let engine = env
        .create_engine_with_log_store_and_plugins(
            MitoConfig::default(),
            new_log_store().await,
            plugins,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    create_leased_region_on(&engine, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    hook.armed.store(true, Ordering::Relaxed);
    let catchup = {
        let engine = engine.clone();
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            entry_id: handover.then_some(0),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };
    tokio::time::timeout(Duration::from_secs(10), hook.entered.notified())
        .await
        .unwrap();
    let (held_version, _) = hook.held.lock().unwrap().take().unwrap();
    assert_eq!(version, held_version);

    // The caller gives up, which drops the catchup's reply receiver.
    catchup.abort();
    assert!(catchup.await.unwrap_err().is_cancelled());
    hook.release.notify_one();

    wait_until(|| {
        !region.state_control().is_catching_up() && !engine.is_region_catching_up(region_id)
    })
    .await;
    assert!(Arc::ptr_eq(&region, &engine.get_region(region_id).unwrap()));
    assert!(region.is_writable());
    assert_eq!(version + 1, next_manifest_version(&region).await);
}

/// A catchup again fires the hook of its commit once it holds no manifest lock, so a hook that
/// reads the manifest is not queued behind a writer that waits for the old instance's lock, and
/// no Leader lease promotes the replacement while the hook runs.
#[tokio::test]
async fn test_catchup_again_fires_the_hook_without_manifest_locks() {
    let mut env = TestEnv::with_prefix("catchup-again-commit-hook").await;
    let hook = Arc::new(BlockingManifestHook::default());
    let plugins = Plugins::new();
    plugins.insert::<RegionHookRef>(hook.clone());
    let engine = env
        .create_engine_with_log_store_and_plugins(
            MitoConfig::default(),
            new_log_store().await,
            plugins,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, _, deadline) = create_leased_region_on(&engine, region_id).await;
    promote_to_await_leader_lease(&engine, region_id).await;
    let old = engine.get_region(region_id).unwrap();
    hook.armed.store(true, Ordering::Relaxed);
    let catchup = {
        let engine = engine.clone();
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };

    let wait = Duration::from_secs(10);
    tokio::time::timeout(wait, hook.entered.notified())
        .await
        .unwrap();
    // While the hook runs, a writer of the old instance and a reader of the registered one get
    // their locks.
    drop(
        tokio::time::timeout(wait, old.region_ctx.manifest_lock_for_test().write())
            .await
            .unwrap(),
    );
    let registered = engine.get_region(region_id).unwrap();
    drop(
        tokio::time::timeout(wait, registered.region_ctx.manifest_lock_for_test().read())
            .await
            .unwrap(),
    );
    // Nor does a Leader lease promote the registered replacement before its catchup ends.
    let promoted = engine
        .set_region_role_with_lease(
            region_id,
            RegionRole::Leader,
            Instant::now(),
            deadline,
            None,
        )
        .unwrap();
    assert!(!promoted);
    assert!(registered.is_follower());
    hook.release.notify_one();
    catchup.await.unwrap().unwrap();
    assert!(!Arc::ptr_eq(&old, &registered));
    assert!(registered.is_writable());
}

fn edit_files(files_to_add: Vec<FileMeta>, files_to_remove: Vec<FileMeta>) -> RegionEdit {
    RegionEdit {
        files_to_add: files_to_add.into_iter().map(Into::into).collect(),
        files_to_remove,
        ..Default::default()
    }
}

#[tokio::test]
async fn test_edit_conflict_reloads_region() {
    let mut env = TestEnv::with_prefix("edit-conflict").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, schema, _) =
        create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    flush_region(&engine, region_id, None).await;
    put_range(&engine, region_id, &schema, 3, 6).await;
    let old = engine.get_region(region_id).unwrap();
    let flushed = old
        .region_ctx
        .manifest()
        .await
        .files
        .values()
        .next()
        .unwrap()
        .clone();
    let added = FileMeta {
        file_id: FileId::random(),
        ..flushed.as_ref().clone()
    };
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let version = next_manifest_version(&old).await;
    let store = env.get_object_store().unwrap();
    publish_delta(
        &store,
        &region_dir,
        version,
        encode_delta(nop_action()).await,
    )
    .await;

    let edit = edit_files(vec![added], vec![]);
    engine.edit_region(region_id, edit).await.unwrap_err();

    wait_until(|| is_replaced(&engine, &old)).await;
    assert_eq!(6, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_reload_ignores_edit_of_replaced_instance() {
    let mut env = TestEnv::with_prefix("reload-stale-edit").await;
    let hook = Arc::new(BlockingManifestHook::default());
    let plugins = Plugins::new();
    plugins.insert::<RegionHookRef>(hook.clone());
    let engine = env
        .create_engine_with_log_store_and_plugins(
            MitoConfig {
                num_workers: 1,
                ..Default::default()
            },
            new_log_store().await,
            plugins,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    flush_region(&engine, region_id, None).await;
    let old = engine.get_region(region_id).unwrap();
    let flushed = old
        .region_ctx
        .manifest()
        .await
        .files
        .values()
        .next()
        .unwrap()
        .clone();
    let file = |file_id| FileMeta {
        file_id,
        ..flushed.as_ref().clone()
    };
    let added = file(FileId::random());

    let barrier_region_id = RegionId::new(1, 2);
    create_leased_region_on(&engine, barrier_region_id).await;
    hook.armed.store(true, Ordering::Relaxed);
    let committed = {
        let engine = engine.clone();
        let edit = edit_files(vec![added.clone()], vec![]);
        tokio::spawn(async move { engine.edit_region(region_id, edit).await })
    };
    hook.entered.notified().await;
    let (sender, queued) = oneshot::channel();
    let edit = edit_files(vec![file(FileId::random())], vec![]);
    let request = WorkerRequest::EditRegion(RegionEditRequest::new(region_id, edit, true, sender));
    engine
        .inner
        .workers
        .submit_to_worker(region_id, request)
        .await
        .unwrap();
    // An empty flush on the same worker acknowledges receipt without waiting for this edit.
    flush_region(&engine, barrier_region_id, None).await;
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let version = next_manifest_version(&old).await;
    let removal = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit_files(
        vec![],
        vec![added.clone()],
    )));
    let store = env.get_object_store().unwrap();
    publish_delta(&store, &region_dir, version, encode_delta(removal).await).await;
    fence(&old).await;
    notify_fenced(&engine, region_id).await;
    wait_until(|| is_replaced(&engine, &old)).await;
    // The fenced instance rejects the queued edit with the same error as a close.
    let error = queued.await.unwrap().unwrap_err();
    assert_eq!(StatusCode::RegionNotFound, error.status_code());

    hook.release.notify_one();
    committed.await.unwrap().unwrap_err();
    let region = engine.get_region(region_id).unwrap();
    let ssts = region.version().ssts.clone();
    assert!(
        !ssts
            .levels()
            .iter()
            .any(|level| level.files.contains_key(&added.file_id))
    );
}

#[tokio::test]
async fn test_reload_ignores_leases_sent_before_swap() {
    let mut env = TestEnv::with_prefix("reload-lease-fence").await;
    let listener = Arc::new(ReloadSwapBlocker::default());
    let engine = env
        .create_engine_with_log_store_and_time(
            MitoConfig::default(),
            new_log_store().await,
            Arc::new(StdTimeProvider),
            Some(listener.clone()),
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, deadline) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    let old = engine.get_region(region_id).unwrap();
    fence(&old).await;
    notify_fenced(&engine, region_id).await;

    // The reloaded instance exists and waits for the swap.
    listener.entered.notified().await;
    let sent_before_swap = Instant::now();
    listener.release.notify_one();
    wait_until(|| is_replaced(&engine, &old)).await;

    let lease = |sent_at| {
        engine.set_region_role_with_lease(region_id, RegionRole::Leader, sent_at, deadline, None)
    };
    assert!(!lease(sent_before_swap).unwrap());
    assert!(engine.get_region(region_id).unwrap().is_follower());
    assert!(lease(Instant::now()).unwrap());
    assert!(engine.get_region(region_id).unwrap().is_writable());
}

#[rstest]
#[case::close(false)]
#[case::reopen(true)]
#[tokio::test]
async fn test_region_change_during_reload_drops_reloaded_instance(#[case] reopen: bool) {
    let mut env = TestEnv::with_prefix("region-change-during-reload").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    fence(&engine.get_region(region_id).unwrap()).await;
    notify_fenced(&engine, region_id).await;
    wait_until(|| engine.is_region_catching_up(region_id)).await;

    close_region(&engine, region_id).await;
    let reopened = if reopen {
        let mut open = open_request(table_dir);
        // A replay would wait for the batch that holds the reload.
        open.skip_wal_replay = true;
        engine
            .handle_request(region_id, RegionRequest::Open(open))
            .await
            .unwrap();
        engine.get_region(region_id)
    } else {
        None
    };
    log_store.seal_open_batch().await.unwrap();
    wait_until(|| !engine.is_region_catching_up(region_id)).await;

    let registered = engine.get_region(region_id);
    match (reopened, registered) {
        (None, None) => {}
        (Some(reopened), Some(registered)) => assert!(Arc::ptr_eq(&reopened, &registered)),
        (reopened, registered) => panic!("reopened {reopened:?}, registered {registered:?}"),
    }
}

#[tokio::test]
async fn test_failed_reload_waits_for_backstop() {
    let region_id = RegionId::new(1, 1);
    // The region is created at version 0, so the conflicting flush commits version 1.
    let delta_name = format!("{}.gz", delta_file(1));
    let delta_reads = Arc::new(AtomicUsize::new(0));
    let layer = MockLayerBuilder::default()
        .reader_factory(Arc::new({
            let delta_reads = delta_reads.clone();
            move |path, _args, inner| {
                if path.ends_with(&delta_name) {
                    delta_reads.fetch_add(1, Ordering::Relaxed);
                }
                inner
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::with_prefix("failed-reload")
        .await
        .with_mock_layer(layer);
    let time_provider = Arc::new(MockTimeProvider::new(current_time_millis()));
    let engine = env
        .create_engine_with_log_store_and_time(
            MitoConfig::default(),
            new_log_store().await,
            time_provider.clone(),
            None,
        )
        .await;
    let (table_dir, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    let old = engine.get_region(region_id).unwrap();
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    publish_delta(&store, &region_dir, 1, b"not a delta".to_vec()).await;
    let flush = RegionRequest::Flush(RegionFlushRequest::default());
    engine.handle_request(region_id, flush).await.unwrap_err();

    // The commit read the delta back, and the reload failed to decode it.
    wait_until(|| {
        delta_reads.load(Ordering::Relaxed) >= 2 && !engine.is_region_catching_up(region_id)
    })
    .await;
    let reads = delta_reads.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(reads, delta_reads.load(Ordering::Relaxed));
    assert!(!is_replaced(&engine, &old));
    assert!(old.state_control().is_reload_pending());

    publish_delta(&store, &region_dir, 1, encode_delta(nop_action()).await).await;
    let interval = CHECK_REGION_INTERVAL.as_millis() as i64;
    time_provider.set_elapsed(interval);
    wait_until(|| is_replaced(&engine, &old)).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_end_of_staging_conflict_reloads_region() {
    let mut env = TestEnv::with_prefix("staging-conflict").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, schema, _) =
        create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    flush_region(&engine, region_id, None).await;
    let old = engine.get_region(region_id).unwrap();
    stage_file_edit(&engine, &old).await;
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let version = next_manifest_version(&old).await;
    let store = env.get_object_store().unwrap();
    publish_delta(
        &store,
        &region_dir,
        version,
        encode_delta(nop_action()).await,
    )
    .await;

    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Leader)
        .await
        .unwrap();

    assert!(response.is_invalid_transition(), "{response:?}");
    wait_until(|| is_replaced(&engine, &old)).await;
}

/// A downgrade's flush of a region whose manifest is published conditionally writes the memtable
/// only if it holds rows that are not in the WAL, also once its options skip the WAL, and the
/// region reports its last entry once the WAL holds it.
#[rstest]
#[case::logged(false, false)]
#[case::skip_wal(true, false)]
#[case::logged_then_skip_wal_option(false, true)]
#[tokio::test]
async fn test_downgrade_flushes_only_with_skip_wal_rows(
    #[case] skip_wal: bool,
    #[case] skip_wal_option: bool,
) {
    let mut env = TestEnv::with_prefix("downgrade-flushes-skip-wal-rows").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema, _) = create_leased_region_on(&engine, region_id).await;
    let put = RegionPutRequest {
        skip_wal,
        rows: Rows {
            schema,
            rows: build_rows(0, 3),
        },
        hint: None,
        partition_expr_version: None,
    };
    engine
        .handle_request(region_id, RegionRequest::Put(put))
        .await
        .unwrap();
    if skip_wal_option {
        engine
            .handle_request(region_id, set_skip_wal_request(true))
            .await
            .unwrap();
    }
    assert_eq!(skip_wal, engine.has_skip_wal_writes(region_id));

    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::DowngradingLeader)
        .await
        .unwrap();
    assert!(
        matches!(response, SetRegionRoleStateResponse::Success(_)),
        "{response:?}"
    );
    let flush = RegionFlushRequest {
        reason: Some(RegionFlushReason::Downgrading),
        ..Default::default()
    };
    // A flush of the logged rows would wait for the held upload.
    tokio::time::timeout(
        Duration::from_secs(10),
        engine.handle_request(region_id, RegionRequest::Flush(flush)),
    )
    .await
    .unwrap()
    .unwrap();
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    assert_eq!(usize::from(skip_wal), count_ssts(&store, &region_dir).await);
    assert!(!engine.has_skip_wal_writes(region_id));

    let region = engine.get_region(region_id).unwrap();
    let last_entry_id = region.version_control.current().last_entry_id;
    let to_follower = || {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
                .await
        })
    };
    let wait_for_durability_waits = |count| {
        tokio::time::timeout(
            Duration::from_secs(10),
            log_store.wait_for_durability_waits(count),
        )
    };
    let mut followers = vec![to_follower()];
    if !skip_wal {
        wait_for_durability_waits(1).await.unwrap().unwrap();
        // The wait holds no worker, which still answers the region's requests.
        tokio::time::timeout(
            Duration::from_secs(10),
            engine.handle_request(region_id, RegionRequest::Flush(Default::default())),
        )
        .await
        .unwrap()
        .unwrap_err();
        // A region that is already a Follower waits as well.
        followers.push(to_follower());
        wait_for_durability_waits(2).await.unwrap().unwrap();
        assert!(followers.iter().all(|follower| !follower.is_finished()));
        log_store.seal_open_batch().await.unwrap();
        assert_eq!(
            vec![last_entry_id],
            stored_entry_ids(&log_store, region_id).await
        );
    }
    for follower in followers {
        let response = follower.await.unwrap().unwrap();
        let SetRegionRoleStateResponse::Success(success) = response else {
            panic!("{response:?}");
        };
        assert_eq!(Some(last_entry_id), success.last_entry_id());
    }
}

/// A change to Follower whose last entry cannot become durable fails, and the region stays a
/// Follower.
#[tokio::test]
async fn test_follower_change_fails_if_its_last_entry_cannot_become_durable() {
    let mut env = TestEnv::with_prefix("follower-change-wal-crash").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;

    let follower = tokio::spawn({
        let engine = engine.clone();
        async move {
            engine
                .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
                .await
        }
    });
    tokio::time::timeout(
        Duration::from_secs(10),
        log_store.wait_for_durability_waits(1),
    )
    .await
    .unwrap()
    .unwrap();
    log_store.crash().await;

    let response = follower.await.unwrap().unwrap();
    assert!(response.is_invalid_transition(), "{response:?}");
    assert_eq!(Some(RegionRole::Follower), engine.role(region_id));
}

/// A downgrade's flush of a memtable that holds logged and skip-WAL rows persists both.
#[tokio::test]
async fn test_downgrade_flush_persists_logged_and_skip_wal_rows() {
    let mut env = TestEnv::with_prefix("downgrade-flush-mixed-rows").await;
    let (engine, _log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, _) = create_leased_region_on(&engine, region_id).await;
    for (skip_wal, start) in [(false, 0), (true, 3)] {
        let put = RegionPutRequest {
            skip_wal,
            rows: Rows {
                schema: schema.clone(),
                rows: build_rows(start, start + 3),
            },
            hint: None,
            partition_expr_version: None,
        };
        engine
            .handle_request(region_id, RegionRequest::Put(put))
            .await
            .unwrap();
    }

    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::DowngradingLeader)
        .await
        .unwrap();
    assert!(
        matches!(response, SetRegionRoleStateResponse::Success(_)),
        "{response:?}"
    );
    let flush = RegionFlushRequest {
        reason: Some(RegionFlushReason::Downgrading),
        ..Default::default()
    };
    engine
        .handle_request(region_id, RegionRequest::Flush(flush))
        .await
        .unwrap();
    let version = engine.get_region(region_id).unwrap().version();
    assert!(version.memtables.is_empty());
    let rows: u64 = version.ssts.levels()[0]
        .files()
        .map(|file| file.meta_ref().num_rows)
        .sum();
    assert_eq!(6, rows);
}

/// A region on the object store WAL whose writes need no lease publishes its manifest
/// unconditionally, so its downgrade still flushes the rows it logged.
#[tokio::test]
async fn test_downgrade_without_write_leases_flushes_logged_rows() {
    let mut env = TestEnv::with_prefix("downgrade-unleased-flush").await;
    let (engine, _log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema) = create_region(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;

    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::DowngradingLeader)
        .await
        .unwrap();
    assert!(
        matches!(response, SetRegionRoleStateResponse::Success(_)),
        "{response:?}"
    );
    let flush = RegionFlushRequest {
        reason: Some(RegionFlushReason::Downgrading),
        ..Default::default()
    };
    engine
        .handle_request(region_id, RegionRequest::Flush(flush))
        .await
        .unwrap();
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    assert_eq!(1, count_ssts(&store, &region_dir).await);
}

/// A change to Follower waits for its last entry to become durable without holding the region,
/// and stops waiting once nobody waits for its reply; the change, made under the manifest lock
/// while its caller still waited, stays complete.
#[tokio::test]
async fn test_abandoned_follower_change_stops_waiting() {
    let mut env = TestEnv::with_prefix("abandoned-follower-change").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    let region = engine.get_region(region_id).unwrap();
    let region_references = Arc::strong_count(&region);
    // The durability barrier and its wait each hold the log store.
    let references = Arc::strong_count(&log_store);

    let follower = tokio::spawn({
        let engine = engine.clone();
        async move {
            engine
                .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
                .await
        }
    });
    tokio::time::timeout(
        Duration::from_secs(10),
        log_store.wait_for_durability_waits(1),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(Arc::strong_count(&log_store) > references);
    wait_until(|| Arc::strong_count(&region) <= region_references).await;
    follower.abort();

    wait_until(|| Arc::strong_count(&log_store) <= references).await;
    assert_eq!(Some(RegionRole::Follower), engine.role(region_id));
}
