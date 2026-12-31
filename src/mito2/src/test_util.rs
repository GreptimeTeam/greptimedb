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

//! Utilities for testing.

pub mod batch_util;
pub mod bench_util;
pub mod memtable_util;
pub mod scheduler_util;
pub mod sst_util;
pub mod version_util;
pub mod wal_util;

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use api::greptime_proto::v1;
use api::helper::ColumnDataTypeWrapper;
use api::v1::column_def::options_from_column_schema;
use api::v1::helper::row;
use api::v1::value::ValueData;
use api::v1::{OpType, Row, Rows, SemanticType};
use common_base::Plugins;
use common_base::readable_size::ReadableSize;
use common_datasource::compression::CompressionType;
use common_meta::cache::{new_schema_cache, new_table_schema_cache};
use common_meta::instruction::SPLIT_DELTA_PREFIX;
use common_meta::key::{SchemaMetadataManager, SchemaMetadataManagerRef};
use common_meta::kv_backend::KvBackendRef;
use common_meta::kv_backend::memory::MemoryKvBackend;
use common_telemetry::{debug, warn};
use common_test_util::temp_dir::{TempDir, create_temp_dir};
use common_wal::config::object_store::{FIXED_DIRECTORY_GENERATION, ObjectStoreWalConfig};
use common_wal::options::{KafkaWalOptions, WAL_OPTIONS_KEY, WalOptions};
use datatypes::arrow::array::{TimestampMillisecondArray, UInt8Array, UInt64Array};
use datatypes::extension::json::{Json2ExtensionType, JsonExtensionType};
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::ColumnSchema;
use log_store::ObjectStoreLogStore;
use log_store::kafka::log_store::KafkaLogStore;
use log_store::raft_engine::log_store::RaftEngineLogStore;
use log_store::test_util::log_store_util;
use moka::future::CacheBuilder;
use object_store::ObjectStore;
use object_store::layers::mock::{
    Buffer, Deleter, Entry, Error as MockError, ErrorKind, Lister, Metadata, MockLayer,
    MockLayerBuilder, OpDelete, Result as MockResult, Writer,
};
use object_store::manager::{ObjectStoreManager, ObjectStoreManagerRef};
use object_store::services::{Fs, Memory};
use rskafka::client::partition::{Compression, UnknownTopicHandling};
use rskafka::client::{Client, ClientBuilder};
use rskafka::record::Record;
use rstest_reuse::template;
use store_api::ManifestVersion;
use store_api::logstore::{EntryId, LogStore};
use store_api::metadata::{ColumnMetadata, RegionMetadataRef};
use store_api::region_engine::{RegionEngine, RegionRole};
use store_api::region_request::{
    AlterKind, PathType, RegionAlterRequest, RegionCloseRequest, RegionCreateRequest,
    RegionDeleteRequest, RegionFlushRequest, RegionOpenRequest, RegionPutRequest, RegionRequest,
    SetRegionOption,
};
use store_api::storage::{ColumnId, RegionId};
use tokio::sync::Notify;

use crate::cache::write_cache::{WriteCache, WriteCacheRef};
use crate::config::MitoConfig;
use crate::engine::listener::EventListenerRef;
use crate::engine::{MITO_ENGINE_NAME, MitoEngine};
use crate::error::Result;
use crate::flush::{WriteBufferManager, WriteBufferManagerRef};
use crate::manifest::action::{
    PendingTail, RegionEdit, RegionMetaAction, RegionMetaActionList, RegionOwner, UptoKind,
    WalRecoveryEdit,
};
use crate::manifest::manager::{RegionManifestManager, RegionManifestOptions};
use crate::manifest::storage::{
    LAST_CHECKPOINT_FILE, delta_file, gen_path, is_checkpoint_file, is_delta_file, manifest_dir,
};
use crate::read::{Batch, BatchBuilder};
use crate::region::opener::{PartitionExprFetcher, PartitionExprFetcherRef};
use crate::sst::FormatType;
use crate::sst::file_purger::{FilePurgerRef, NoopFilePurger};
use crate::sst::file_ref::{FileReferenceManager, FileReferenceManagerRef};
use crate::sst::index::intermediate::IntermediateManager;
use crate::sst::index::puffin_manager::PuffinManagerFactory;
use crate::time_provider::{StdTimeProvider, TimeProviderRef};
use crate::worker::WorkerGroup;

/// Stores `bytes` as manifest version `version` of the region, as another writer would.
pub async fn publish_delta(store: &ObjectStore, region_dir: &str, version: u64, bytes: Vec<u8>) {
    let path = gen_path(
        &manifest_dir(region_dir),
        &delta_file(version),
        CompressionType::Gzip,
    );
    store.write(&path, bytes).await.unwrap();
}

/// Encodes `action_list` as the content of a manifest delta.
pub async fn encode_delta(action_list: RegionMetaActionList) -> Vec<u8> {
    CompressionType::Gzip
        .encode(&action_list.encode().unwrap()[..])
        .await
        .unwrap()
}

/// Returns a pending tail of node `node_id` whose upper bound a source reported.
pub fn tail(node_id: u64, after: EntryId, upto: EntryId) -> PendingTail {
    PendingTail {
        node_id,
        after,
        upto,
        upto_kind: UptoKind::Reported,
    }
}

/// Returns an edit that replaces the pending tails of a region with `pending_tails`.
pub fn pending_tails_edit(pending_tails: Vec<PendingTail>) -> RegionEdit {
    RegionEdit {
        wal_recovery: WalRecoveryEdit {
            pending_tails: Some(pending_tails),
            handoff_floor: None,
        },
        ..Default::default()
    }
}

/// Returns an edit that only sets the region owner.
pub(crate) fn owner_edit() -> RegionEdit {
    RegionEdit {
        owner: Some(RegionOwner {
            owner_term: 5,
            node_id: 1,
            node_epoch: 100,
        }),
        ..Default::default()
    }
}

/// Returns a manifest action list with one empty edit.
pub(crate) fn nop_action() -> RegionMetaActionList {
    RegionMetaActionList::new(vec![RegionMetaAction::Edit(RegionEdit {
        files_to_add: vec![],
        files_to_remove: vec![],
        timestamp_ms: None,
        compaction_time_window: None,
        flushed_entry_id: None,
        flushed_sequence: None,
        committed_sequence: None,
        ..Default::default()
    })])
}

/// Controls a mock object-store layer that blocks one manifest write or checkpoint cleanup.
#[derive(Clone)]
pub(crate) struct CheckpointTaskBlocker {
    entered: Arc<Notify>,
    release: Arc<Notify>,
    armed: Arc<AtomicBool>,
    /// Number of staging blobs opened for writing.
    pub(crate) staging_blobs: Arc<AtomicUsize>,
}

impl CheckpointTaskBlocker {
    /// Blocks normal manifest checkpoint cleanup at batch-delete close.
    pub(crate) fn block_cleanup() -> (Self, MockLayer) {
        let blocker = Self {
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
            armed: Arc::new(AtomicBool::new(true)),
            staging_blobs: Arc::default(),
        };
        let factory_blocker = blocker.clone();
        let layer = MockLayerBuilder::default()
            .deleter_factory(Arc::new(move |inner| {
                Box::new(BlockingCheckpointDeleter {
                    inner,
                    blocker: factory_blocker.clone(),
                    has_manifest_cleanup_target: false,
                })
            }))
            .build()
            .unwrap();
        (blocker, layer)
    }

    /// Blocks the first write to a checkpoint object.
    pub(crate) fn block_checkpoint_object_write() -> (Self, MockLayer) {
        Self::block_write(".checkpoint".to_string(), false)
    }

    /// Blocks publication of `_last_checkpoint` at writer close.
    pub(crate) fn block_last_checkpoint_write() -> (Self, MockLayer) {
        Self::block_write(LAST_CHECKPOINT_FILE.to_string(), true)
    }

    /// Blocks the first write of the delta of `version`, before any of its bytes reach storage.
    pub(crate) fn block_delta_write(version: ManifestVersion) -> (Self, MockLayer) {
        Self::block_write(delta_file(version), false)
    }

    /// Blocks the first delta that a split source stages, at writer close.
    pub(crate) fn block_split_delta_write() -> (Self, MockLayer) {
        Self::block_write(SPLIT_DELTA_PREFIX.to_string(), true)
    }

    pub(crate) async fn wait_until_blocked(&self) {
        self.entered.notified().await;
    }

    pub(crate) fn release(&self) {
        self.release.notify_one();
    }

    /// Arms or disarms the blocker for the next write or cleanup it blocks.
    pub(crate) fn set_armed(&self, armed: bool) {
        self.armed.store(armed, Ordering::Release);
    }

    fn block_write(file_name: String, at_close: bool) -> (Self, MockLayer) {
        let blocker = Self {
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
            armed: Arc::new(AtomicBool::new(true)),
            staging_blobs: Arc::default(),
        };
        let factory_blocker = blocker.clone();
        let layer = MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _args, inner| {
                if path.contains("/staging/blob/") {
                    let blobs = &factory_blocker.staging_blobs;
                    blobs.fetch_add(1, Ordering::Relaxed);
                }
                if path.contains(&file_name) {
                    Box::new(BlockingManifestWriter {
                        inner,
                        blocker: factory_blocker.clone(),
                        at_close,
                    })
                } else {
                    inner
                }
            }))
            .build()
            .unwrap();
        (blocker, layer)
    }

    async fn block_once(&self) {
        if self.armed.swap(false, Ordering::AcqRel) {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

struct BlockingCheckpointDeleter {
    inner: Deleter,
    blocker: CheckpointTaskBlocker,
    has_manifest_cleanup_target: bool,
}

impl object_store::layers::mock::Delete for BlockingCheckpointDeleter {
    async fn delete(&mut self, path: &str, args: OpDelete) -> MockResult<()> {
        self.inner.delete(path, args).await?;
        if is_manifest_checkpoint_file(path) {
            self.has_manifest_cleanup_target = true;
        }
        Ok(())
    }

    async fn close(&mut self) -> MockResult<()> {
        if self.has_manifest_cleanup_target {
            self.blocker.block_once().await;
        }
        self.inner.close().await
    }
}

fn is_manifest_checkpoint_file(path: &str) -> bool {
    // The mock deleter receives paths relative to the listed manifest
    // directory, so the normal/staging directory segments are unavailable.
    let path = Path::new(path);
    let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
        return false;
    };
    is_delta_file(file_name) || is_checkpoint_file(file_name)
}

struct BlockingManifestWriter {
    inner: Writer,
    blocker: CheckpointTaskBlocker,
    at_close: bool,
}

impl object_store::layers::mock::Write for BlockingManifestWriter {
    async fn write(&mut self, bs: Buffer) -> MockResult<()> {
        if !self.at_close {
            self.blocker.block_once().await;
        }
        self.inner.write(bs).await
    }

    async fn close(&mut self) -> MockResult<Metadata> {
        if self.at_close {
            self.blocker.block_once().await;
        }
        self.inner.close().await
    }

    async fn abort(&mut self) -> MockResult<()> {
        self.inner.abort().await
    }
}

/// Parks the first task that passes it once armed, until released.
#[derive(Debug, Default)]
pub(crate) struct Gate {
    armed: AtomicBool,
    entered: Notify,
    release: Notify,
}

impl Gate {
    pub(crate) fn arm(&self) {
        self.armed.store(true, Ordering::Relaxed);
    }

    pub(crate) async fn pass(&self) {
        if self.armed.swap(false, Ordering::Relaxed) {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }

    pub(crate) async fn wait_entered(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(10), self.entered.notified())
            .await
            .unwrap();
    }

    pub(crate) fn release(&self) {
        self.release.notify_one();
    }
}

/// Injects faults into the next manifest delta write of a mock object store.
#[derive(Clone, Default)]
pub struct DeltaFaults {
    /// Whether the next delta write lands but reports an error, like a lost response.
    lose_response: Arc<AtomicBool>,
    /// Whether the next delta write fails without landing.
    fail_write: Arc<AtomicBool>,
    /// Whether the next delta write is refused as unsupported, an error that cannot have landed.
    reject_write: Arc<AtomicBool>,
    /// Whether the next deletion of a staging path fails.
    fail_staging_delete: Arc<AtomicBool>,
    /// Holds the next listing if it is armed.
    pub(crate) list_gate: Arc<Gate>,
    /// Whether listings fail.
    fail_lists: Arc<AtomicBool>,
}

impl DeltaFaults {
    pub(crate) fn lose_next_response(&self) {
        self.lose_response.store(true, Ordering::Relaxed);
    }

    /// Fails the next manifest delta write before it lands.
    pub fn fail_next_write(&self) {
        self.fail_write.store(true, Ordering::Relaxed);
    }

    /// Refuses the next manifest delta write as unsupported.
    pub(crate) fn reject_next_write(&self) {
        self.reject_write.store(true, Ordering::Relaxed);
    }

    /// Fails the next deletion of a staging path, such as the clearing of the staging manifest
    /// that entering staging begins with.
    pub(crate) fn fail_next_staging_delete(&self) {
        self.fail_staging_delete.store(true, Ordering::Relaxed);
    }

    /// Sets whether listings fail, once they passed [`Self::list_gate`].
    pub(crate) fn fail_lists(&self, fail: bool) {
        self.fail_lists.store(fail, Ordering::Relaxed);
    }

    /// Builds the object-store layer controlled by these faults.
    pub fn layer(&self) -> MockLayer {
        let faults = self.clone();
        let fail_staging_delete = self.fail_staging_delete.clone();
        let (list_gate, fail_lists) = (self.list_gate.clone(), self.fail_lists.clone());
        MockLayerBuilder::default()
            .writer_factory(Arc::new(move |path, _args, inner| {
                if !is_delta_file(path.rsplit('/').next().unwrap_or_default()) {
                    inner
                } else if faults.fail_write.swap(false, Ordering::Relaxed) {
                    Box::new(FailedWriter(ErrorKind::Unexpected))
                } else if faults.reject_write.swap(false, Ordering::Relaxed) {
                    Box::new(FailedWriter(ErrorKind::Unsupported))
                } else {
                    Box::new(LostResponseWriter {
                        inner,
                        faults: faults.clone(),
                    })
                }
            }))
            .deleter_factory(Arc::new(move |inner| {
                Box::new(StagingDeleter {
                    inner,
                    fail: fail_staging_delete.clone(),
                })
            }))
            .lister_factory(Arc::new(move |_, _, inner| {
                Box::new(GatedLister {
                    inner,
                    gate: list_gate.clone(),
                    fails: fail_lists.clone(),
                })
            }))
            .build()
            .unwrap()
    }
}

/// A deleter whose next deletion of a staging path fails once `fail` is set.
struct StagingDeleter {
    inner: Deleter,
    fail: Arc<AtomicBool>,
}

impl object_store::layers::mock::Delete for StagingDeleter {
    async fn delete(&mut self, path: &str, args: OpDelete) -> MockResult<()> {
        if path.contains("staging") && self.fail.swap(false, Ordering::Relaxed) {
            return Err(MockError::new(ErrorKind::Unexpected, "mock failed delete"));
        }
        self.inner.delete(path, args).await
    }

    async fn close(&mut self) -> MockResult<()> {
        self.inner.close().await
    }
}

struct GatedLister {
    inner: Lister,
    gate: Arc<Gate>,
    fails: Arc<AtomicBool>,
}

impl object_store::layers::mock::List for GatedLister {
    async fn next(&mut self) -> MockResult<Option<Entry>> {
        self.gate.pass().await;
        if self.fails.load(Ordering::Relaxed) {
            return Err(MockError::new(ErrorKind::Unexpected, "mock failed list"));
        }
        self.inner.next().await
    }
}

struct LostResponseWriter {
    inner: Writer,
    faults: DeltaFaults,
}

impl object_store::layers::mock::Write for LostResponseWriter {
    async fn write(&mut self, bs: Buffer) -> MockResult<()> {
        self.inner.write(bs).await
    }

    async fn close(&mut self) -> MockResult<Metadata> {
        let metadata = self.inner.close().await?;
        if self.faults.lose_response.swap(false, Ordering::Relaxed) {
            return Err(MockError::new(ErrorKind::Unexpected, "mock lost response"));
        }
        Ok(metadata)
    }

    async fn abort(&mut self) -> MockResult<()> {
        self.inner.abort().await
    }
}

/// A write that fails with an error of its kind without touching the store.
pub(crate) struct FailedWriter(pub(crate) ErrorKind);

impl object_store::layers::mock::Write for FailedWriter {
    async fn write(&mut self, _: Buffer) -> MockResult<()> {
        Err(MockError::new(self.0, "mock failed write"))
    }

    async fn close(&mut self) -> MockResult<Metadata> {
        Err(MockError::new(self.0, "mock failed write"))
    }

    async fn abort(&mut self) -> MockResult<()> {
        Ok(())
    }
}

pub(crate) fn new_noop_file_purger() -> FilePurgerRef {
    Arc::new(NoopFilePurger)
}

pub(crate) fn raft_engine_log_store_factory() -> Option<LogStoreFactory> {
    Some(LogStoreFactory::RaftEngine(RaftEngineLogStoreFactory))
}

pub fn kafka_log_store_factory() -> Option<LogStoreFactory> {
    let _ = dotenv::dotenv();
    let Ok(broker_endpoints) = std::env::var("GT_KAFKA_ENDPOINTS") else {
        warn!("env GT_KAFKA_ENDPOINTS not found");
        return None;
    };

    let broker_endpoints = broker_endpoints
        .split(',')
        .map(|s| s.trim().to_string())
        .collect::<Vec<_>>();

    Some(LogStoreFactory::Kafka(KafkaLogStoreFactory {
        broker_endpoints,
    }))
}

pub(crate) fn noop_partition_expr_fetcher() -> PartitionExprFetcherRef {
    struct NoopPartitionExprFetcher;

    #[async_trait::async_trait]
    impl PartitionExprFetcher for NoopPartitionExprFetcher {
        async fn fetch_expr(&self, _region_id: RegionId) -> Option<String> {
            None
        }
    }

    Arc::new(NoopPartitionExprFetcher)
}

#[template]
#[rstest]
#[case::with_raft_engine(raft_engine_log_store_factory())]
#[case::with_kafka(kafka_log_store_factory())]
#[tokio::test]
pub(crate) fn multiple_log_store_factories(#[case] factory: Option<LogStoreFactory>) {}

#[template]
#[rstest]
#[case::with_kafka(kafka_log_store_factory())]
#[tokio::test(flavor = "multi_thread")]
pub(crate) fn single_kafka_log_store_factory(#[case] factory: Option<LogStoreFactory>) {}

#[template]
#[rstest]
#[case::with_raft_engine(raft_engine_log_store_factory())]
#[tokio::test]
pub(crate) fn single_raft_engine_log_store_factory(#[case] factory: Option<LogStoreFactory>) {}

#[derive(Clone)]
pub struct RaftEngineLogStoreFactory;

impl RaftEngineLogStoreFactory {
    async fn create_log_store<P: AsRef<Path>>(&self, wal_path: P) -> RaftEngineLogStore {
        log_store_util::create_tmp_local_file_log_store(wal_path).await
    }
}

pub async fn prepare_test_for_kafka_log_store(factory: &LogStoreFactory) -> Option<String> {
    if let LogStoreFactory::Kafka(factory) = factory {
        let topic = uuid::Uuid::new_v4().to_string();
        let client = factory.client().await;
        append_noop_record(&client, &topic).await;

        Some(topic)
    } else {
        None
    }
}

pub(crate) async fn append_noop_record(client: &Client, topic: &str) {
    let controller_client = client.controller_client().unwrap();
    controller_client
        .create_topic(topic, 1, 1, 5000)
        .await
        .unwrap();

    let partition_client = client
        .partition_client(topic, 0, UnknownTopicHandling::Retry)
        .await
        .unwrap();

    partition_client
        .produce(
            vec![Record {
                key: None,
                value: None,
                timestamp: rskafka::chrono::Utc::now(),
                headers: Default::default(),
            }],
            Compression::NoCompression,
        )
        .await
        .unwrap();
}
#[derive(Clone)]
pub struct KafkaLogStoreFactory {
    broker_endpoints: Vec<String>,
}

impl KafkaLogStoreFactory {
    async fn create_log_store(&self) -> KafkaLogStore {
        log_store_util::create_kafka_log_store(self.broker_endpoints.clone()).await
    }

    pub(crate) async fn client(&self) -> Client {
        ClientBuilder::new(self.broker_endpoints.clone())
            .build()
            .await
            .unwrap()
    }
}

#[derive(Clone)]
pub enum LogStoreFactory {
    RaftEngine(RaftEngineLogStoreFactory),
    Kafka(KafkaLogStoreFactory),
}

#[derive(Clone)]
pub(crate) enum LogStoreImpl {
    RaftEngine(Arc<RaftEngineLogStore>),
    Kafka(Arc<KafkaLogStore>),
}

/// Env to test mito engine.
pub struct TestEnv {
    /// Path to store data.
    data_home: TempDir,
    intermediate_manager: IntermediateManager,
    puffin_manager: PuffinManagerFactory,
    pub(crate) log_store: Option<LogStoreImpl>,
    log_store_factory: LogStoreFactory,
    pub(crate) object_store_manager: Option<ObjectStoreManagerRef>,
    schema_metadata_manager: SchemaMetadataManagerRef,
    file_ref_manager: FileReferenceManagerRef,
    kv_backend: KvBackendRef,
    partition_expr_fetcher: PartitionExprFetcherRef,
    object_store_mock_layer: Option<MockLayer>,
}

impl TestEnv {
    /// Returns a new env with empty prefix for test.
    pub async fn new() -> TestEnv {
        Self::with_prefix("").await
    }

    /// Returns a new env with specific `prefix` for test.
    pub async fn with_prefix(prefix: &str) -> TestEnv {
        Self::with_data_home(create_temp_dir(prefix)).await
    }

    /// Returns a new env with specific `data_home` for test.
    pub async fn with_data_home(data_home: TempDir) -> TestEnv {
        let (schema_metadata_manager, kv_backend) = mock_schema_metadata_manager();

        let index_aux_path = data_home.path().join("index_aux");
        let puffin_manager = PuffinManagerFactory::new(&index_aux_path, 4096, None, None)
            .await
            .unwrap();
        let intermediate_manager = IntermediateManager::init_fs(index_aux_path.to_str().unwrap())
            .await
            .unwrap();

        TestEnv {
            data_home,
            intermediate_manager,
            puffin_manager,
            log_store: None,
            log_store_factory: LogStoreFactory::RaftEngine(RaftEngineLogStoreFactory),
            object_store_manager: None,
            schema_metadata_manager,
            file_ref_manager: Arc::new(FileReferenceManager::new(None)),
            kv_backend,
            partition_expr_fetcher: noop_partition_expr_fetcher(),
            object_store_mock_layer: None,
        }
    }

    /// Sets the node identity used by engines created in this environment.
    pub fn with_node_id(mut self, node_id: u64) -> Self {
        self.file_ref_manager = Arc::new(FileReferenceManager::new(Some(node_id)));
        self
    }

    pub(crate) fn with_file_ref_manager(mut self, manager: FileReferenceManagerRef) -> Self {
        self.file_ref_manager = manager;
        self
    }

    /// Overwrites the original `log_store_factory`.
    pub fn with_log_store_factory(mut self, log_store_factory: LogStoreFactory) -> TestEnv {
        self.log_store_factory = log_store_factory;
        self
    }

    /// Uses `fetcher` for the partition expressions of regions whose manifest lacks one.
    pub(crate) fn with_partition_expr_fetcher(mut self, fetcher: PartitionExprFetcherRef) -> Self {
        self.partition_expr_fetcher = fetcher;
        self
    }

    /// Sets the original `object_store_mock_layer`.
    pub fn with_mock_layer(mut self, mock_layer: MockLayer) -> TestEnv {
        self.object_store_mock_layer = Some(mock_layer);
        self
    }

    pub fn get_object_store(&self) -> Option<ObjectStore> {
        self.object_store_manager
            .as_ref()
            .map(|manager| manager.default_object_store().clone())
    }

    pub fn data_home(&self) -> &Path {
        self.data_home.path()
    }

    pub fn get_object_store_manager(&self) -> Option<Arc<ObjectStoreManager>> {
        self.object_store_manager.clone()
    }

    pub(crate) async fn new_mito_engine(&self, config: MitoConfig) -> MitoEngine {
        self.new_mito_engine_with_plugins(config, Plugins::new())
            .await
    }

    pub(crate) async fn new_mito_engine_with_plugins(
        &self,
        config: MitoConfig,
        plugins: Plugins,
    ) -> MitoEngine {
        async fn create<S: LogStore>(
            zelf: &TestEnv,
            config: MitoConfig,
            log_store: Arc<S>,
            plugins: Plugins,
        ) -> MitoEngine {
            let data_home = zelf.data_home().display().to_string();
            MitoEngine::new(
                &data_home,
                config,
                log_store,
                zelf.object_store_manager.as_ref().unwrap().clone(),
                zelf.schema_metadata_manager.clone(),
                zelf.file_ref_manager.clone(),
                zelf.partition_expr_fetcher.clone(),
                plugins,
            )
            .await
            .unwrap()
        }

        match self.log_store.as_ref().unwrap().clone() {
            LogStoreImpl::RaftEngine(log_store) => create(self, config, log_store, plugins).await,
            LogStoreImpl::Kafka(log_store) => create(self, config, log_store, plugins).await,
        }
    }

    /// Creates a new engine with specific config under this env.
    pub async fn create_engine(&mut self, config: MitoConfig) -> MitoEngine {
        let (log_store, object_store_manager) = self.create_log_and_object_store_manager().await;

        let object_store_manager = Arc::new(object_store_manager);
        self.log_store = Some(log_store.clone());
        self.object_store_manager = Some(object_store_manager.clone());

        self.new_mito_engine(config).await
    }

    /// Creates a new engine with specific config and plugins.
    pub async fn create_engine_with_plugins(
        &mut self,
        config: MitoConfig,
        plugins: Plugins,
    ) -> MitoEngine {
        let (log_store, object_store_manager) = self.create_log_and_object_store_manager().await;

        let object_store_manager = Arc::new(object_store_manager);
        self.log_store = Some(log_store.clone());
        self.object_store_manager = Some(object_store_manager.clone());

        self.new_mito_engine_with_plugins(config, plugins).await
    }

    /// Creates a new engine with specific config on `log_store` under this env.
    pub async fn create_engine_with_log_store<S: LogStore>(
        &mut self,
        config: MitoConfig,
        log_store: Arc<S>,
    ) -> MitoEngine {
        self.create_engine_with_log_store_and_plugins(config, log_store, Plugins::new())
            .await
    }

    /// Creates a new engine with specific config and plugins on `log_store` under this env.
    pub(crate) async fn create_engine_with_log_store_and_plugins<S: LogStore>(
        &mut self,
        config: MitoConfig,
        log_store: Arc<S>,
        plugins: Plugins,
    ) -> MitoEngine {
        let object_store_manager = Arc::new(self.create_object_store_manager());
        self.object_store_manager = Some(object_store_manager.clone());

        let data_home = self.data_home().display().to_string();
        MitoEngine::new(
            &data_home,
            config,
            log_store,
            object_store_manager,
            self.schema_metadata_manager.clone(),
            self.file_ref_manager.clone(),
            self.partition_expr_fetcher.clone(),
            plugins,
        )
        .await
        .unwrap()
    }

    /// Creates an engine on the supplied WAL with a controllable periodic clock.
    pub(crate) async fn create_engine_with_log_store_and_time<S: LogStore>(
        &mut self,
        config: MitoConfig,
        log_store: Arc<S>,
        time_provider: TimeProviderRef,
        listener: Option<EventListenerRef>,
    ) -> MitoEngine {
        let object_store_manager = Arc::new(self.create_object_store_manager());
        self.object_store_manager = Some(object_store_manager.clone());
        MitoEngine::new_for_test(
            &self.data_home().display().to_string(),
            config,
            log_store,
            object_store_manager,
            None,
            listener,
            time_provider,
            self.schema_metadata_manager.clone(),
            self.file_ref_manager.clone(),
            self.partition_expr_fetcher.clone(),
        )
        .await
        .unwrap()
    }

    /// Creates a new engine with specific config on an [ObjectStoreLogStore] that
    /// keeps its objects in memory, opened as datanode 0 in the standalone
    /// generation. Returns the store so that a test can drive its testing hooks.
    pub(crate) async fn create_engine_with_object_store_wal(
        &mut self,
        config: MitoConfig,
        wal_config: &ObjectStoreWalConfig,
    ) -> (MitoEngine, Arc<ObjectStoreLogStore>) {
        let wal_object_store = ObjectStore::new(Memory::default()).unwrap();
        let log_store = ObjectStoreLogStore::try_new(
            wal_object_store,
            wal_config,
            0,
            FIXED_DIRECTORY_GENERATION,
        )
        .await
        .unwrap();
        let engine = self
            .create_engine_with_log_store(config, log_store.clone())
            .await;
        (engine, log_store)
    }

    /// Creates a new engine with specific config and existing logstore and object store manager.
    pub async fn create_follower_engine(&mut self, config: MitoConfig) -> MitoEngine {
        self.new_mito_engine(config).await
    }

    /// Creates a new engine with specific config and manager/listener/purge_scheduler under this env.
    pub async fn create_engine_with(
        &mut self,
        config: MitoConfig,
        manager: Option<WriteBufferManagerRef>,
        listener: Option<EventListenerRef>,
        partition_expr_fetcher: Option<PartitionExprFetcherRef>,
    ) -> MitoEngine {
        let (log_store, object_store_manager) = self.create_log_and_object_store_manager().await;

        let object_store_manager = Arc::new(object_store_manager);
        self.log_store = Some(log_store.clone());
        self.object_store_manager = Some(object_store_manager.clone());

        let data_home = self.data_home().display().to_string();

        let partition_expr_fetcher =
            partition_expr_fetcher.unwrap_or_else(noop_partition_expr_fetcher);
        self.partition_expr_fetcher = partition_expr_fetcher;

        match log_store {
            LogStoreImpl::RaftEngine(log_store) => MitoEngine::new_for_test(
                &data_home,
                config,
                log_store,
                object_store_manager,
                manager,
                listener,
                Arc::new(StdTimeProvider),
                self.schema_metadata_manager.clone(),
                self.file_ref_manager.clone(),
                self.partition_expr_fetcher.clone(),
            )
            .await
            .unwrap(),
            LogStoreImpl::Kafka(log_store) => MitoEngine::new_for_test(
                &data_home,
                config,
                log_store,
                object_store_manager,
                manager,
                listener,
                Arc::new(StdTimeProvider),
                self.schema_metadata_manager.clone(),
                self.file_ref_manager.clone(),
                self.partition_expr_fetcher.clone(),
            )
            .await
            .unwrap(),
        }
    }

    pub async fn create_engine_with_multiple_object_stores(
        &mut self,
        config: MitoConfig,
        manager: Option<WriteBufferManagerRef>,
        listener: Option<EventListenerRef>,
        custom_storage_names: &[&str],
    ) -> MitoEngine {
        let (log_store, mut object_store_manager) =
            self.create_log_and_object_store_manager().await;
        for storage_name in custom_storage_names {
            let data_path = self
                .data_home
                .path()
                .join("data")
                .join(storage_name)
                .as_path()
                .display()
                .to_string();
            let builder = Fs::default();
            let object_store = ObjectStore::new(builder.root(&data_path)).unwrap();
            object_store_manager.add(storage_name, object_store);
        }
        let object_store_manager = Arc::new(object_store_manager);
        self.log_store = Some(log_store.clone());
        self.object_store_manager = Some(object_store_manager.clone());
        let data_home = self.data_home().display().to_string();

        match log_store {
            LogStoreImpl::RaftEngine(log_store) => MitoEngine::new_for_test(
                &data_home,
                config,
                log_store,
                object_store_manager,
                manager,
                listener,
                Arc::new(StdTimeProvider),
                self.schema_metadata_manager.clone(),
                self.file_ref_manager.clone(),
                self.partition_expr_fetcher.clone(),
            )
            .await
            .unwrap(),
            LogStoreImpl::Kafka(log_store) => MitoEngine::new_for_test(
                &data_home,
                config,
                log_store,
                object_store_manager,
                manager,
                listener,
                Arc::new(StdTimeProvider),
                self.schema_metadata_manager.clone(),
                self.file_ref_manager.clone(),
                self.partition_expr_fetcher.clone(),
            )
            .await
            .unwrap(),
        }
    }

    /// Creates a new engine with specific config and manager/listener/time provider under this env.
    pub async fn create_engine_with_time(
        &mut self,
        config: MitoConfig,
        manager: Option<WriteBufferManagerRef>,
        listener: Option<EventListenerRef>,
        time_provider: TimeProviderRef,
    ) -> MitoEngine {
        let (log_store, object_store_manager) = self.create_log_and_object_store_manager().await;

        let object_store_manager = Arc::new(object_store_manager);
        self.log_store = Some(log_store.clone());
        self.object_store_manager = Some(object_store_manager.clone());

        let data_home = self.data_home().display().to_string();

        match log_store {
            LogStoreImpl::RaftEngine(log_store) => MitoEngine::new_for_test(
                &data_home,
                config,
                log_store,
                object_store_manager,
                manager,
                listener,
                time_provider.clone(),
                self.schema_metadata_manager.clone(),
                self.file_ref_manager.clone(),
                self.partition_expr_fetcher.clone(),
            )
            .await
            .unwrap(),
            LogStoreImpl::Kafka(log_store) => MitoEngine::new_for_test(
                &data_home,
                config,
                log_store,
                object_store_manager,
                manager,
                listener,
                time_provider.clone(),
                self.schema_metadata_manager.clone(),
                self.file_ref_manager.clone(),
                self.partition_expr_fetcher.clone(),
            )
            .await
            .unwrap(),
        }
    }

    /// Reopen the engine.
    pub async fn reopen_engine(&mut self, engine: MitoEngine, config: MitoConfig) -> MitoEngine {
        engine.stop().await.unwrap();
        self.new_mito_engine(config).await
    }

    /// Open the engine.
    pub async fn open_engine(&mut self, config: MitoConfig) -> MitoEngine {
        self.new_mito_engine(config).await
    }

    /// Only initializes the object store manager, returns the default object store.
    pub fn init_object_store_manager(&mut self) -> ObjectStore {
        self.object_store_manager = Some(Arc::new(self.create_object_store_manager()));
        self.get_object_store().unwrap()
    }

    /// Creates a new [WorkerGroup] with specific config under this env.
    pub(crate) async fn create_worker_group(&self, mut config: MitoConfig) -> WorkerGroup {
        let (log_store, object_store_manager) = self.create_log_and_object_store_manager().await;

        let data_home = self.data_home().display().to_string();
        config.sanitize(&data_home).unwrap();

        match log_store {
            LogStoreImpl::RaftEngine(log_store) => WorkerGroup::start(
                &data_home,
                Arc::new(config),
                log_store,
                Arc::new(object_store_manager),
                self.schema_metadata_manager.clone(),
                self.file_ref_manager.clone(),
                self.partition_expr_fetcher.clone(),
                Plugins::new(),
            )
            .await
            .unwrap(),
            LogStoreImpl::Kafka(log_store) => WorkerGroup::start(
                &data_home,
                Arc::new(config),
                log_store,
                Arc::new(object_store_manager),
                self.schema_metadata_manager.clone(),
                self.file_ref_manager.clone(),
                self.partition_expr_fetcher.clone(),
                Plugins::new(),
            )
            .await
            .unwrap(),
        }
    }

    /// Returns the log store and object store manager.
    async fn create_log_and_object_store_manager(&self) -> (LogStoreImpl, ObjectStoreManager) {
        let log_store = self.create_log_store().await;
        let object_store_manager = self.create_object_store_manager();

        (log_store, object_store_manager)
    }

    pub(crate) async fn create_log_store(&self) -> LogStoreImpl {
        let data_home = self.data_home.path();
        let wal_path = data_home.join("wal");

        match &self.log_store_factory {
            LogStoreFactory::RaftEngine(factory) => {
                let log_store = factory.create_log_store(wal_path).await;

                LogStoreImpl::RaftEngine(Arc::new(log_store))
            }
            LogStoreFactory::Kafka(factory) => {
                let log_store = factory.create_log_store().await;

                LogStoreImpl::Kafka(Arc::new(log_store))
            }
        }
    }

    pub(crate) fn create_object_store_manager(&self) -> ObjectStoreManager {
        let data_home = self.data_home.path();
        let data_path = data_home.join("data").as_path().display().to_string();
        let builder = Fs::default().root(&data_path);

        let object_store = if let Some(mock_layer) = self.object_store_mock_layer.as_ref() {
            debug!("create object store with mock layer");
            ObjectStore::new(builder).unwrap().layer(mock_layer.clone())
        } else {
            ObjectStore::new(builder).unwrap()
        };
        ObjectStoreManager::new("default", object_store)
    }

    pub(crate) fn create_in_memory_object_store_manager(&self) -> ObjectStoreManager {
        let builder = object_store::services::Memory::default();
        let object_store = ObjectStore::new(builder).unwrap();
        ObjectStoreManager::new("memory", object_store)
    }

    /// If `initial_metadata` is `Some`, creates a new manifest. If `initial_metadata`
    /// is `None`, opens an existing manifest and returns `None` if no such manifest.
    pub async fn create_manifest_manager(
        &self,
        compress_type: CompressionType,
        checkpoint_distance: u64,
        initial_metadata: Option<RegionMetadataRef>,
    ) -> Result<Option<RegionManifestManager>> {
        let data_home = self.data_home.path();
        let manifest_dir = data_home.join("manifest").as_path().display().to_string();

        let builder = Fs::default();
        let object_store = if let Some(mock_layer) = self.object_store_mock_layer.as_ref() {
            ObjectStore::new(builder.root(&manifest_dir))
                .unwrap()
                .layer(mock_layer.clone())
        } else {
            ObjectStore::new(builder.root(&manifest_dir)).unwrap()
        };

        // The "manifest_dir" here should be the relative path from the `object_store`'s root.
        // Otherwise the OpenDal's list operation would fail with "StripPrefixError". This is
        // because the `object_store`'s root path is "canonicalize"d; and under the Windows,
        // canonicalize a path will prepend "\\?\" to it. This behavior will cause the original
        // happen-to-be-working list on an absolute path failed on Windows.
        let manifest_dir = "/".to_string();

        let manifest_opts = RegionManifestOptions {
            file_metadata_interner: Default::default(),
            manifest_dir,
            object_store,
            compress_type,
            checkpoint_distance,
            remove_file_options: Default::default(),
            manifest_cache: None,
            conditional_publication: false,
        };

        if let Some(metadata) = initial_metadata {
            RegionManifestManager::new(
                metadata,
                0,
                manifest_opts,
                FormatType::PrimaryKey,
                false,
                &Default::default(),
            )
            .await
            .map(Some)
        } else {
            RegionManifestManager::open(manifest_opts, &Default::default()).await
        }
    }

    /// Creates a write cache with local store.
    pub async fn create_write_cache(
        &self,
        local_store: ObjectStore,
        capacity: ReadableSize,
    ) -> WriteCacheRef {
        let write_cache = WriteCache::new(
            local_store,
            capacity,
            None,
            None,
            true, // enable_background_worker
            self.puffin_manager.clone(),
            self.intermediate_manager.clone(),
            None, // manifest_cache
        )
        .await
        .unwrap();

        Arc::new(write_cache)
    }

    /// Creates a write cache from a path.
    pub async fn create_write_cache_from_path(
        &self,
        path: &str,
        capacity: ReadableSize,
    ) -> WriteCacheRef {
        let write_cache = WriteCache::new_fs(
            path,
            capacity,
            None,
            None,
            true, // enable_background_worker
            self.puffin_manager.clone(),
            self.intermediate_manager.clone(),
            ReadableSize::mb(0), // manifest_cache_capacity
        )
        .await
        .unwrap();

        Arc::new(write_cache)
    }

    pub fn get_schema_metadata_manager(&self) -> SchemaMetadataManagerRef {
        self.schema_metadata_manager.clone()
    }

    pub fn get_kv_backend(&self) -> KvBackendRef {
        self.kv_backend.clone()
    }

    pub(crate) fn get_log_store(&self) -> Option<LogStoreImpl> {
        self.log_store.as_ref().cloned()
    }

    pub fn get_puffin_manager(&self) -> PuffinManagerFactory {
        self.puffin_manager.clone()
    }

    pub fn get_intermediate_manager(&self) -> IntermediateManager {
        self.intermediate_manager.clone()
    }
}

/// Builder to mock a [RegionCreateRequest].
///
/// It builds schema like `[tag_0, tag_1, ..., field_0, field_1, ..., ts]`.
pub struct CreateRequestBuilder {
    table_dir: String,
    tag_num: usize,
    field_num: usize,
    field_datatype: ConcreteDataType,
    options: HashMap<String, String>,
    primary_key: Option<Vec<ColumnId>>,
    all_not_null: bool,
    engine: String,
    ts_type: ConcreteDataType,
    /// kafka topic name
    kafka_topic: Option<String>,
    partition_expr_json: Option<String>,
}

impl Default for CreateRequestBuilder {
    fn default() -> Self {
        CreateRequestBuilder {
            table_dir: "test".to_string(),
            tag_num: 1,
            field_num: 1,
            field_datatype: ConcreteDataType::float64_datatype(),
            options: HashMap::new(),
            primary_key: None,
            all_not_null: false,
            engine: MITO_ENGINE_NAME.to_string(),
            ts_type: ConcreteDataType::timestamp_millisecond_datatype(),
            kafka_topic: None,
            partition_expr_json: None,
        }
    }
}

impl CreateRequestBuilder {
    #[must_use]
    pub fn new() -> CreateRequestBuilder {
        CreateRequestBuilder::default()
    }

    #[must_use]
    pub fn table_dir(mut self, value: &str) -> Self {
        self.table_dir = value.to_string();
        self
    }

    #[must_use]
    pub fn tag_num(mut self, value: usize) -> Self {
        self.tag_num = value;
        self
    }

    #[must_use]
    pub fn field_num(mut self, value: usize) -> Self {
        self.field_num = value;
        self
    }

    pub(crate) fn field_datatype(mut self, value: ConcreteDataType) -> Self {
        self.field_datatype = value;
        self
    }

    #[must_use]
    pub fn primary_key(mut self, primary_key: Vec<ColumnId>) -> Self {
        self.primary_key = Some(primary_key);
        self
    }

    #[must_use]
    pub fn insert_option(mut self, key: &str, value: &str) -> Self {
        self.options.insert(key.to_string(), value.to_string());
        self
    }

    #[must_use]
    pub fn all_not_null(mut self, value: bool) -> Self {
        self.all_not_null = value;
        self
    }

    #[must_use]
    pub fn with_ts_type(mut self, ty: ConcreteDataType) -> Self {
        self.ts_type = ty;
        self
    }

    #[must_use]
    pub fn kafka_topic(mut self, topic: Option<String>) -> Self {
        self.kafka_topic = topic;
        self
    }

    #[must_use]
    pub fn partition_expr_json(mut self, partition_expr_json: Option<String>) -> Self {
        self.partition_expr_json = partition_expr_json;
        self
    }

    pub fn build(&self) -> RegionCreateRequest {
        let mut column_id = 0;
        let mut column_metadatas = Vec::with_capacity(self.tag_num + self.field_num + 1);
        let mut primary_key = Vec::with_capacity(self.tag_num);
        let nullable = !self.all_not_null;
        for i in 0..self.tag_num {
            column_metadatas.push(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    format!("tag_{i}"),
                    ConcreteDataType::string_datatype(),
                    nullable,
                ),
                semantic_type: SemanticType::Tag,
                column_id,
            });
            primary_key.push(column_id);
            column_id += 1;
        }
        for i in 0..self.field_num {
            let mut column_schema =
                ColumnSchema::new(format!("field_{i}"), self.field_datatype.clone(), nullable);
            if self.field_datatype.is_json2() {
                column_schema.with_extension_type(&Json2ExtensionType::default());
            } else if self.field_datatype.is_json() {
                column_schema.with_extension_type(&JsonExtensionType);
            }
            column_metadatas.push(ColumnMetadata {
                column_schema,
                semantic_type: SemanticType::Field,
                column_id,
            });
            column_id += 1;
        }
        column_metadatas.push(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                self.ts_type.clone(),
                // Time index is always not null.
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id,
        });
        let mut options = self.options.clone();
        if let Some(topic) = &self.kafka_topic {
            let wal_options = WalOptions::Kafka(KafkaWalOptions::new(topic.clone()));
            options.insert(
                WAL_OPTIONS_KEY.to_string(),
                serde_json::to_string(&wal_options).unwrap(),
            );
        }
        RegionCreateRequest {
            engine: self.engine.clone(),
            column_metadatas,
            primary_key: self.primary_key.clone().unwrap_or(primary_key),
            options,
            table_dir: self.table_dir.clone(),
            path_type: PathType::Bare,
            partition_expr_json: self.partition_expr_json.clone(),
            requirements: Default::default(),
        }
    }

    pub fn build_with_index(&self) -> RegionCreateRequest {
        let mut column_id = 0;
        let mut column_metadatas = Vec::with_capacity(self.tag_num + self.field_num + 1);
        let mut primary_key = Vec::with_capacity(self.tag_num);
        let nullable = !self.all_not_null;
        for i in 0..self.tag_num {
            column_metadatas.push(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    format!("tag_{i}"),
                    ConcreteDataType::string_datatype(),
                    nullable,
                )
                .with_inverted_index(true),
                semantic_type: SemanticType::Tag,
                column_id,
            });
            primary_key.push(column_id);
            column_id += 1;
        }
        for i in 0..self.field_num {
            let mut column_schema =
                ColumnSchema::new(format!("field_{i}"), self.field_datatype.clone(), nullable);
            if self.field_datatype.is_json2() {
                column_schema.with_extension_type(&Json2ExtensionType::default());
            } else if self.field_datatype.is_json() {
                column_schema.with_extension_type(&JsonExtensionType);
            }
            column_metadatas.push(ColumnMetadata {
                column_schema,
                semantic_type: SemanticType::Field,
                column_id,
            });
            column_id += 1;
        }
        column_metadatas.push(ColumnMetadata {
            column_schema: ColumnSchema::new(
                "ts",
                self.ts_type.clone(),
                // Time index is always not null.
                false,
            ),
            semantic_type: SemanticType::Timestamp,
            column_id,
        });
        let mut options = self.options.clone();
        if let Some(topic) = &self.kafka_topic {
            let wal_options = WalOptions::Kafka(KafkaWalOptions::new(topic.clone()));
            options.insert(
                WAL_OPTIONS_KEY.to_string(),
                serde_json::to_string(&wal_options).unwrap(),
            );
        }
        RegionCreateRequest {
            engine: self.engine.clone(),
            column_metadatas,
            primary_key: self.primary_key.clone().unwrap_or(primary_key),
            options,
            table_dir: self.table_dir.clone(),
            path_type: PathType::Bare,
            partition_expr_json: self.partition_expr_json.clone(),
            requirements: Default::default(),
        }
    }
}

/// Creates value for timestamp millis.
pub(crate) fn ts_ms_value(data: i64) -> v1::Value {
    v1::Value {
        value_data: Some(ValueData::TimestampMillisecondValue(data)),
    }
}

pub fn new_batch_builder(
    primary_key: &[u8],
    timestamps: &[i64],
    sequences: &[u64],
    op_types: &[OpType],
    field_column_id: ColumnId,
    field: &[u64],
) -> BatchBuilder {
    let mut builder = BatchBuilder::new(primary_key.to_vec());
    builder
        .timestamps_array(Arc::new(TimestampMillisecondArray::from_iter_values(
            timestamps.iter().copied(),
        )))
        .unwrap()
        .sequences_array(Arc::new(UInt64Array::from_iter_values(
            sequences.iter().copied(),
        )))
        .unwrap()
        .op_types_array(Arc::new(UInt8Array::from_iter_values(
            op_types.iter().map(|v| *v as u8),
        )))
        .unwrap()
        .push_field_array(
            field_column_id,
            Arc::new(UInt64Array::from_iter_values(field.iter().copied())),
        )
        .unwrap();
    builder
}

/// Returns a new [Batch] whose field has column id 1.
pub fn new_batch(
    primary_key: &[u8],
    timestamps: &[i64],
    sequences: &[u64],
    op_types: &[OpType],
    field: &[u64],
) -> Batch {
    new_batch_builder(primary_key, timestamps, sequences, op_types, 1, field)
        .build()
        .unwrap()
}

/// A mock [WriteBufferManager] that supports controlling whether to flush/stall.
#[derive(Debug, Default)]
pub struct MockWriteBufferManager {
    should_flush: AtomicBool,
    should_stall: AtomicBool,
    memory_used: AtomicUsize,
    memory_active: AtomicUsize,
    flush_limit: usize,
}

impl MockWriteBufferManager {
    /// Set flush limit.
    pub fn set_flush_limit(&mut self, flush_limit: usize) {
        self.flush_limit = flush_limit;
    }

    /// Set whether to flush the engine.
    pub fn set_should_flush(&self, value: bool) {
        self.should_flush.store(value, Ordering::Relaxed);
    }

    /// Set whether to stall the engine.
    pub fn set_should_stall(&self, value: bool) {
        self.should_stall.store(value, Ordering::Relaxed);
    }

    /// Returns memory usage of mutable memtables.
    pub fn mutable_usage(&self) -> usize {
        self.memory_active.load(Ordering::Relaxed)
    }
}

impl WriteBufferManager for MockWriteBufferManager {
    fn should_flush_engine(&self) -> bool {
        self.should_flush.load(Ordering::Relaxed)
    }

    fn should_stall(&self) -> bool {
        self.should_stall.load(Ordering::Relaxed)
    }

    fn reserve_mem(&self, mem: usize) {
        self.memory_used.fetch_add(mem, Ordering::Relaxed);
        self.memory_active.fetch_add(mem, Ordering::Relaxed);
    }

    fn schedule_free_mem(&self, mem: usize) {
        self.memory_active.fetch_sub(mem, Ordering::Relaxed);
    }

    fn free_mem(&self, mem: usize) {
        self.memory_used.fetch_sub(mem, Ordering::Relaxed);
    }

    fn memory_usage(&self) -> usize {
        self.memory_used.load(Ordering::Relaxed)
    }

    fn flush_limit(&self) -> usize {
        self.flush_limit
    }
}

pub fn column_metadata_to_column_schema(metadata: &ColumnMetadata) -> api::v1::ColumnSchema {
    let (datatype, datatype_extension) =
        ColumnDataTypeWrapper::try_from(metadata.column_schema.data_type.clone())
            .unwrap()
            .to_parts();
    api::v1::ColumnSchema {
        column_name: metadata.column_schema.name.clone(),
        datatype: datatype as i32,
        semantic_type: metadata.semantic_type as i32,
        datatype_extension,
        options: options_from_column_schema(&metadata.column_schema),
    }
}

/// Build rows with schema (string, f64, ts_millis) in range `[start, end)`.
/// `start`, `end` are in second resolution.
pub fn build_rows(start: usize, end: usize) -> Vec<Row> {
    (start..end)
        .map(|i| {
            row(vec![
                ValueData::StringValue(i.to_string()),
                ValueData::F64Value(i as f64),
                ValueData::TimestampMillisecondValue(i as i64 * 1000),
            ])
        })
        .collect()
}

/// Build rows with schema (string, ts_millis) in range `[start, end)`.
/// `start`, `end` are in second resolution.
pub fn build_delete_rows(start: usize, end: usize) -> Vec<Row> {
    (start..end)
        .map(|i| {
            row(vec![
                ValueData::StringValue(i.to_string()),
                ValueData::TimestampMillisecondValue(i as i64 * 1000),
            ])
        })
        .collect()
}

/// Build rows with schema (string, f64, f64, ts_millis).
/// - `key`: A string key that is common across all rows.
/// - `timestamps`: Array of timestamp values.
/// - `fields`: Array of tuples where each tuple contains two optional i64 values, representing two optional float fields.
///
/// Returns a vector of `Row` each containing the key, two optional float fields, and a timestamp.
pub fn build_rows_with_fields(
    key: &str,
    timestamps: &[i64],
    fields: &[(Option<i64>, Option<i64>)],
) -> Vec<Row> {
    timestamps
        .iter()
        .zip(fields.iter())
        .map(|(ts, (field1, field2))| api::v1::Row {
            values: vec![
                api::v1::Value {
                    value_data: Some(ValueData::StringValue(key.to_string())),
                },
                api::v1::Value {
                    value_data: field1.map(|v| ValueData::F64Value(v as f64)),
                },
                api::v1::Value {
                    value_data: field2.map(|v| ValueData::F64Value(v as f64)),
                },
                api::v1::Value {
                    value_data: Some(ValueData::TimestampMillisecondValue(*ts * 1000)),
                },
            ],
        })
        .collect()
}

/// Get column schemas for rows.
pub fn rows_schema(request: &RegionCreateRequest) -> Vec<api::v1::ColumnSchema> {
    request
        .column_metadatas
        .iter()
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>()
}

/// Get column schemas for delete requests.
pub fn delete_rows_schema(request: &RegionCreateRequest) -> Vec<api::v1::ColumnSchema> {
    request
        .column_metadatas
        .iter()
        .filter(|col| col.semantic_type != SemanticType::Field)
        .map(column_metadata_to_column_schema)
        .collect::<Vec<_>>()
}

/// Creates a sparse metric region matching the rows from [`sparse_metric_put`].
pub fn sparse_metric_create_request(format: &str) -> RegionCreateRequest {
    let mut request = CreateRequestBuilder::new()
        .tag_num(1)
        .field_num(1)
        .insert_option("primary_key_encoding", "sparse")
        .insert_option("sst_format", format)
        .build();
    if format == "narthex" {
        for (key, value) in [
            ("memtable.type", "bulk"),
            ("memtable.bulk.merge_threshold", "2"),
            ("memtable.bulk.encode_row_threshold", "1"),
            ("memtable.bulk.encode_bytes_threshold", "1"),
        ] {
            request.options.insert(key.into(), value.into());
        }
    }
    let reserved =
        sst_util::sst_region_metadata_with_encoding(store_api::codec::PrimaryKeyEncoding::Sparse);
    request
        .column_metadatas
        .extend(reserved.column_metadatas.into_iter().take(2));
    request
        .primary_key
        .splice(0..0, reserved.primary_key.into_iter().take(2));
    request
}

pub(crate) fn build_series_index_request() -> RegionRequest {
    RegionRequest::BuildIndex(store_api::region_request::RegionBuildIndexRequest {
        options: Some(api::v1::region::build_index_request::Options::SeriesIndex(
            Default::default(),
        )),
    })
}

/// Waits for the background series-index maintenance to accept a reconciliation request.
pub(crate) async fn reconcile_series_indexes(engine: &MitoEngine, region_id: RegionId) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match engine
            .handle_request(region_id, build_series_index_request())
            .await
        {
            Ok(_) => return,
            Err(error) => {
                let inner = error.into_inner();
                if matches!(
                    inner.as_any().downcast_ref::<crate::error::Error>(),
                    Some(crate::error::Error::RegionBusy { .. })
                ) {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "series-index maintenance remained busy for region {region_id}"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    continue;
                }
                panic!("series-index reconciliation failed: {inner}");
            }
        }
    }
}

/// Builds an encoded sparse metric put, including an explicitly nullable field.
pub fn sparse_metric_put(key: Vec<u8>, ts: i64, value: Option<f64>) -> RegionRequest {
    use api::v1::ColumnDataType;
    let schema = [
        ("__primary_key", ColumnDataType::Binary, SemanticType::Tag),
        (
            "ts",
            ColumnDataType::TimestampMillisecond,
            SemanticType::Timestamp,
        ),
        ("field_0", ColumnDataType::Float64, SemanticType::Field),
    ]
    .into_iter()
    .map(|(name, datatype, semantic_type)| api::v1::ColumnSchema {
        column_name: name.into(),
        datatype: datatype as i32,
        semantic_type: semantic_type as i32,
        ..Default::default()
    })
    .collect();
    let values = [
        Some(ValueData::BinaryValue(key)),
        Some(ValueData::TimestampMillisecondValue(ts)),
        value.map(ValueData::F64Value),
    ]
    .into_iter()
    .map(|value_data| api::v1::Value { value_data })
    .collect();
    RegionRequest::Put(RegionPutRequest {
        rows: Rows {
            schema,
            rows: vec![Row { values }],
        },
        hint: Some(api::v1::WriteHint {
            primary_key_encoding: api::v1::PrimaryKeyEncoding::Sparse as i32,
        }),
        partition_expr_version: None,
        skip_wal: false,
    })
}

/// Put rows into the engine.
pub async fn put_rows(engine: &MitoEngine, region_id: RegionId, rows: Rows) {
    let num_rows = rows.rows.len();
    let result = engine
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
        .unwrap();
    assert_eq!(num_rows, result.affected_rows);
}

/// Build rows to put for specific `key`.
pub fn build_rows_for_key(key: &str, start: usize, end: usize, value_start: usize) -> Vec<Row> {
    (start..end)
        .enumerate()
        .map(|(idx, ts)| {
            row(vec![
                ValueData::StringValue(key.to_string()),
                ValueData::F64Value((value_start + idx) as f64),
                ValueData::TimestampMillisecondValue(ts as i64 * 1000),
            ])
        })
        .collect()
}

/// Build rows to delete for specific `key`.
pub fn build_delete_rows_for_key(key: &str, start: usize, end: usize) -> Vec<Row> {
    (start..end)
        .map(|ts| {
            row(vec![
                ValueData::StringValue(key.to_string()),
                ValueData::TimestampMillisecondValue(ts as i64 * 1000),
            ])
        })
        .collect()
}

/// Delete rows from the engine.
pub async fn delete_rows(engine: &MitoEngine, region_id: RegionId, rows: Rows) {
    let num_rows = rows.rows.len();
    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Delete(RegionDeleteRequest {
                rows,
                hint: None,
                partition_expr_version: None,
            }),
        )
        .await
        .unwrap();
    assert_eq!(num_rows, result.affected_rows);
}

/// Flush a region manually.
pub async fn flush_region(engine: &MitoEngine, region_id: RegionId, row_group_size: Option<usize>) {
    let result = engine
        .handle_request(
            region_id,
            RegionRequest::Flush(RegionFlushRequest {
                row_group_size,
                reason: None,
            }),
        )
        .await
        .unwrap();
    assert_eq!(0, result.affected_rows);
}

/// Reopen a region.
pub async fn reopen_region(
    engine: &MitoEngine,
    region_id: RegionId,
    table_dir: String,
    writable: bool,
    options: HashMap<String, String>,
) {
    reopen_region_with(
        engine,
        region_id,
        table_dir,
        PathType::Bare,
        writable,
        options,
        false,
    )
    .await;
}

/// Reopens the region as [reopen_region] does, skipping the WAL replay if `skip_wal_replay`.
pub(crate) async fn reopen_region_with(
    engine: &MitoEngine,
    region_id: RegionId,
    table_dir: String,
    path_type: PathType,
    writable: bool,
    options: HashMap<String, String>,
    skip_wal_replay: bool,
) {
    // Close the region.
    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();

    // Open the region again.
    engine
        .handle_request(
            region_id,
            RegionRequest::Open(RegionOpenRequest {
                engine: String::new(),
                table_dir,
                options,
                skip_wal_replay,
                path_type,
                checkpoint: None,
                requirements: Default::default(),
            }),
        )
        .await
        .unwrap();

    if writable {
        engine
            .set_region_role(region_id, RegionRole::Leader)
            .unwrap();
    }
}

/// Restarts `engine` and checks that opening the region fails on a write in its WAL that can't
/// be applied. Then restarts it with `skip_unapplicable_wal_entries`, opens the region as a
/// leader, and returns the engine.
pub(crate) async fn reopen_skipping_unapplicable(
    env: &mut TestEnv,
    engine: MitoEngine,
    region_id: RegionId,
    table_dir: String,
    options: HashMap<String, String>,
) -> MitoEngine {
    let open = || {
        RegionRequest::Open(RegionOpenRequest {
            engine: String::new(),
            table_dir: table_dir.clone(),
            options: options.clone(),
            skip_wal_replay: false,
            path_type: PathType::Bare,
            checkpoint: None,
            requirements: Default::default(),
        })
    };
    let engine = env.reopen_engine(engine, MitoConfig::default()).await;
    let error = engine.handle_request(region_id, open()).await.unwrap_err();
    assert!(
        format!("{error:?}").contains("skip_unapplicable_wal_entries"),
        "{error:?}"
    );

    let engine = env
        .reopen_engine(
            engine,
            MitoConfig {
                skip_unapplicable_wal_entries: true,
                ..Default::default()
            },
        )
        .await;
    engine.handle_request(region_id, open()).await.unwrap();
    engine
        .set_region_role(region_id, RegionRole::Leader)
        .unwrap();
    engine
}

pub(crate) fn set_skip_wal_request(skip_wal: bool) -> RegionRequest {
    RegionRequest::Alter(RegionAlterRequest {
        kind: AlterKind::SetRegionOptions {
            options: vec![SetRegionOption::SkipWal(skip_wal)],
        },
    })
}

pub(crate) fn mock_schema_metadata_manager() -> (Arc<SchemaMetadataManager>, KvBackendRef) {
    let kv_backend = Arc::new(MemoryKvBackend::new());
    let table_schema_cache = Arc::new(new_table_schema_cache(
        "table_schema_name_cache".to_string(),
        CacheBuilder::default().build(),
        kv_backend.clone(),
    ));
    let schema_cache = Arc::new(new_schema_cache(
        "schema_cache".to_string(),
        CacheBuilder::default().build(),
        kv_backend.clone(),
    ));
    (
        Arc::new(SchemaMetadataManager::new(table_schema_cache, schema_cache)),
        kv_backend as KvBackendRef,
    )
}
