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

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::env;
use std::future::Future;
use std::net::TcpListener;
use std::ops::{Deref, DerefMut, RangeInclusive};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use api::v1::health_check_server::HealthCheckServer;
use api::v1::region::region_server::RegionServer;
use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_flight::{FlightData, FlightDescriptor, FlightInfo, PutResult, Ticket};
use async_trait::async_trait;
use cache::{
    build_datanode_layered_cache_registry, build_fundamental_cache_registry,
    with_default_composite_cache_registry,
};
use catalog::information_extension::DistributedInformationExtension;
use catalog::kvbackend::{
    CachedKvBackendBuilder, KvBackendCatalogManagerBuilder, new_read_only_meta_kv_backend,
};
use client::Client;
use client::client_manager::NodeClients;
use cmd::frontend::create_heartbeat_task;
use common_base::Plugins;
use common_datasource::object_store::LocalFileAccess;
use common_event_recorder::EventRecorderOptions;
use common_grpc::channel_manager::{ChannelConfig, ChannelManager};
use common_meta::DatanodeId;
use common_meta::cache::{CacheRegistryBuilder, LayeredCacheRegistryBuilder};
use common_meta::kv_backend::KvBackendRef;
use common_meta::kv_backend::chroot::ChrootKvBackend;
use common_meta::kv_backend::etcd::EtcdStore;
use common_meta::kv_backend::memory::MemoryKvBackend;
use common_meta::peer::Peer;
use common_query::request::BatchScanEstimateWireRequest;
use common_runtime::Builder as RuntimeBuilder;
use common_runtime::runtime::BuilderBuild;
use common_test_util::temp_dir::create_temp_dir;
use common_time::util::DefaultSystemTimer;
use common_wal::config::{DatanodeWalConfig, MetasrvWalConfig};
use datanode::config::DatanodeOptions;
use datanode::datanode::{Datanode, DatanodeBuilder, ProcedureConfig};
use frontend::frontend::{Frontend, FrontendOptions};
use frontend::instance::Instance as FeInstance;
use frontend::instance::builder::FrontendBuilder;
use frontend::server::Services;
use frontend::service_config::BatcherOptions;
use futures::TryStreamExt;
use hyper_util::rt::TokioIo;
use meta_client::client::MetaClientBuilder;
use meta_srv::cluster::MetaPeerClientRef;
use meta_srv::discovery;
use meta_srv::gc::GcSchedulerOptions;
use meta_srv::metasrv::{Metasrv, MetasrvOptions, SelectorRef};
use meta_srv::mocks::MockInfo;
use mito2::gc::GcConfig;
use mito2::region::MitoRegionRef;
use object_store::config::ObjectStoreConfig;
use prost::Message;
use rand::Rng;
use servers::grpc::flight::{FlightCraft, FlightCraftWrapper, TonicStream};
use servers::grpc::region_server::RegionServerRequestHandler;
use servers::grpc::{GrpcOptions, HealthCheckHandler};
use servers::server::ServerHandlers;
use store_api::storage::RegionId;
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncWrite};
use tonic::codec::CompressionEncoding;
use tonic::transport::Server;
use tonic::transport::server::Connected;
use tonic::{Request as TonicRequest, Response as TonicResponse, Status as TonicStatus, Streaming};
use tower::{Layer, Service, service_fn};
use uuid::Uuid;

use crate::test_util::{
    self, FileDirGuard, StorageType, TestGuard, create_datanode_opts,
    create_tmp_dir_and_datanode_opts,
};

/// Recorded Flight `GetFlightInfo` batch scan estimate request on a datanode TCP listener.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedBatchEstimateRpc {
    pub table_id: u32,
    pub region_ids: Vec<RegionId>,
}

/// Optional fault injected on Flight `GetFlightInfo` on a datanode TCP listener.
#[derive(Debug, Clone, Default)]
pub enum GetFlightInfoFault {
    #[default]
    None,
    /// Returns `Status::unimplemented(...)` (simulating an older datanode).
    Unimplemented { table_id_filter: Option<u32> },
    /// Sleeps for `delay` before delegating (simulating a slow/stalled datanode).
    Delay {
        delay: Duration,
        table_id_filter: Option<u32>,
    },
}

/// Flight `DoGet` and `GetFlightInfo` requests sent to a datanode over its network address (see
/// [`GreptimeDbClusterBuilder::with_real_datanode_grpc_addr`]). In-process duplex requests are not
/// counted. Request totals are per datanode; active and peak counts are shared by all datanode
/// listeners in the cluster. By default, the frontend uses duplex, but it can opt into TCP with
/// [`GreptimeDbClusterBuilder::with_frontend_real_datanode_grpc`].
#[derive(Debug, Default)]
pub struct DatanodeRpcStats {
    do_get_requests: AtomicUsize,
    get_flight_info_requests: AtomicUsize,
    estimate_batches: Mutex<Vec<RecordedBatchEstimateRpc>>,
    do_get_query_extensions: Mutex<Vec<BTreeMap<String, String>>>,
    get_flight_info_fault: Mutex<GetFlightInfoFault>,
    active: Arc<Mutex<ActiveDoGet>>,
}

#[derive(Debug, Default)]
struct ActiveDoGet {
    current: usize,
    peak: usize,
}

impl DatanodeRpcStats {
    /// The total number of Flight `DoGet` requests received over TCP.
    pub fn requests(&self) -> usize {
        self.do_get_requests.load(Ordering::Relaxed)
    }

    /// The total number of Flight `GetFlightInfo` requests received over TCP.
    pub fn get_flight_info_requests(&self) -> usize {
        self.get_flight_info_requests.load(Ordering::Relaxed)
    }

    /// Decoded batch scan estimation payloads received over TCP `GetFlightInfo`.
    pub fn estimate_batches(&self) -> Vec<RecordedBatchEstimateRpc> {
        self.estimate_batches.lock().unwrap().clone()
    }

    /// Recorded `QueryContext.extensions` maps received over TCP `DoGet` tickets.
    pub fn do_get_query_extensions(&self) -> Vec<BTreeMap<String, String>> {
        self.do_get_query_extensions.lock().unwrap().clone()
    }

    /// Resets `GetFlightInfo` counters, recorded estimation batches, and recorded `DoGet` extensions.
    pub fn clear_join_estimate_records(&self) {
        self.get_flight_info_requests.store(0, Ordering::Relaxed);
        self.estimate_batches.lock().unwrap().clear();
        self.do_get_query_extensions.lock().unwrap().clear();
    }

    /// Installs or clears an optional fault on TCP `GetFlightInfo`.
    pub fn set_get_flight_info_fault(&self, fault: GetFlightInfoFault) {
        *self.get_flight_info_fault.lock().unwrap() = fault;
    }

    /// The cluster-wide number of TCP `DoGet` calls with a pending response or live response body.
    pub fn active(&self) -> usize {
        self.active.lock().unwrap().current
    }

    /// The cluster-wide peak number of concurrently active TCP `DoGet` calls since the last reset.
    pub fn peak_active(&self) -> usize {
        self.active.lock().unwrap().peak
    }

    /// Reset the peak to the number of currently active calls.
    pub fn reset_peak_active(&self) {
        let mut active = self.active.lock().unwrap();
        active.peak = active.current;
    }

    fn start(self: &Arc<Self>) -> DoGetGuard {
        self.do_get_requests.fetch_add(1, Ordering::Relaxed);
        let mut active = self.active.lock().unwrap();
        active.current += 1;
        active.peak = active.peak.max(active.current);
        DoGetGuard(self.clone())
    }
}

/// Keeps a `DoGet` active until its response body is dropped, including cancellation and errors.
struct DoGetGuard(Arc<DatanodeRpcStats>);

impl Drop for DoGetGuard {
    fn drop(&mut self) {
        self.0.active.lock().unwrap().current -= 1;
    }
}

pub struct GreptimeDbCluster {
    pub guards: Vec<TestGuard>,
    pub datanode_options: Vec<DatanodeOptions>,

    pub datanode_instances: HashMap<DatanodeId, Datanode>,
    /// The stats of the network address of every datanode, empty unless the cluster serves the
    /// datanodes at their own addresses.
    pub datanode_rpc_stats: HashMap<DatanodeId, Arc<DatanodeRpcStats>>,
    network_do_get: Arc<Mutex<ActiveDoGet>>,
    pub kv_backend: KvBackendRef,
    pub metasrv: Arc<Metasrv>,
    pub frontend: Arc<Frontend>,
    metasrv_connection: MockInfo,
    datanode_clients: Arc<NodeClients>,
}

impl GreptimeDbCluster {
    pub fn fe_instance(&self) -> &Arc<FeInstance> {
        &self.frontend.instance
    }

    /// The stats of the network address of the datanode `datanode_id`, if the cluster serves the
    /// datanodes at their own addresses (see
    /// [`GreptimeDbClusterBuilder::with_real_datanode_grpc_addr`]).
    pub fn datanode_rpc_stats(&self, datanode_id: DatanodeId) -> Option<&Arc<DatanodeRpcStats>> {
        self.datanode_rpc_stats.get(&datanode_id)
    }

    /// Number of active TCP `DoGet` calls across all datanodes in this cluster.
    pub fn network_do_get_active(&self) -> usize {
        self.network_do_get.lock().unwrap().current
    }

    /// Peak active TCP `DoGet` calls across all datanodes since the last reset.
    pub fn network_do_get_peak_active(&self) -> usize {
        self.network_do_get.lock().unwrap().peak
    }

    /// Reset the cluster-wide peak to the number of currently active calls.
    pub fn reset_network_do_get_peak(&self) {
        let mut active = self.network_do_get.lock().unwrap();
        active.peak = active.current;
    }

    /// List all SST files from all datanodes.
    pub async fn list_sst_files_from_all_datanodes(&self) -> BTreeSet<String> {
        let mut sst_files = BTreeSet::new();

        for datanode in self.datanode_instances.values() {
            let region_server = datanode.region_server();
            let mito = region_server.mito_engine().unwrap();
            let all_files = mito
                .all_ssts_from_storage()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .into_iter()
                .map(|e| e.file_path)
                .collect::<Vec<_>>();
            sst_files.extend(all_files);
        }

        sst_files
    }

    /// List all SST files from the manifests of all datanodes.
    pub async fn list_sst_files_from_manifests(&self) -> BTreeSet<String> {
        let mut sst_files = BTreeSet::new();

        for datanode in self.datanode_instances.values() {
            let region_server = datanode.region_server();
            let mito = region_server.mito_engine().unwrap();
            let all_files = mito
                .all_ssts_from_manifest()
                .await
                .into_iter()
                .flat_map(|e| {
                    if let Some(index_file_path) = e.index_file_path {
                        vec![e.file_path, index_file_path]
                    } else {
                        vec![e.file_path]
                    }
                })
                .collect::<BTreeSet<_>>();

            sst_files.extend(all_files);
        }

        sst_files
    }

    pub async fn list_all_regions(&self) -> HashMap<RegionId, MitoRegionRef> {
        let mut regions = HashMap::new();

        for datanode in self.datanode_instances.values() {
            let region_server = datanode.region_server();
            let mito = region_server.mito_engine().unwrap();
            for region in mito.regions() {
                regions.insert(region.region_id(), region);
            }
        }

        regions
    }
}

pub struct GreptimeDbClusterBuilder {
    cluster_name: String,
    kv_backend: KvBackendRef,
    store_config: Option<ObjectStoreConfig>,
    store_providers: Option<Vec<StorageType>>,
    datanodes: Option<u32>,
    mito_config: Option<mito2::config::MitoConfig>,
    datanode_wal_config: DatanodeWalConfig,
    metasrv_wal_config: MetasrvWalConfig,
    datanode_gc_config: GcConfig,
    metasrv_gc_config: GcSchedulerOptions,
    frontend_auto_create_table: bool,
    table_batcher: BatcherOptions,
    shared_home_dir: Option<Arc<TempDir>>,
    meta_selector: Option<SelectorRef>,
    plugins: Plugins,
    frontend_plugins: Option<Plugins>,
    datanode_plugins: Arc<dyn Fn(DatanodeId) -> Plugins + Send + Sync>,
    local_file_access: LocalFileAccess,
    event_recorder_options: EventRecorderOptions,
    real_datanode_grpc_addr: bool,
    frontend_real_datanode_grpc: bool,
    query_options: query::options::QueryOptions,
}

impl GreptimeDbClusterBuilder {
    pub async fn new(cluster_name: &str) -> Self {
        let endpoints = env::var("GT_ETCD_ENDPOINTS").unwrap_or_default();

        let kv_backend: KvBackendRef = if endpoints.is_empty() {
            Arc::new(MemoryKvBackend::new())
        } else {
            let endpoints = endpoints
                .split(',')
                .map(|s| s.to_string())
                .collect::<Vec<String>>();
            let backend = EtcdStore::with_endpoints(endpoints, 128)
                .await
                .expect("malformed endpoints");
            // Each retry requires a new isolation namespace.
            let chroot = format!("{}{}", cluster_name, Uuid::new_v4());
            Arc::new(ChrootKvBackend::new(chroot.into(), backend))
        };

        Self {
            cluster_name: cluster_name.to_string(),
            kv_backend,
            store_config: None,
            store_providers: None,
            datanodes: None,
            mito_config: None,
            datanode_wal_config: DatanodeWalConfig::default(),
            metasrv_wal_config: MetasrvWalConfig::default(),
            datanode_gc_config: GcConfig::default(),
            metasrv_gc_config: GcSchedulerOptions::default(),
            frontend_auto_create_table: true,
            table_batcher: BatcherOptions::default(),
            shared_home_dir: None,
            meta_selector: None,
            plugins: Plugins::default(),
            frontend_plugins: None,
            datanode_plugins: Arc::new(|_| Plugins::default()),
            local_file_access: LocalFileAccess::default(),
            event_recorder_options: EventRecorderOptions::default(),
            real_datanode_grpc_addr: false,
            frontend_real_datanode_grpc: false,
            query_options: query::options::QueryOptions::default(),
        }
    }

    #[must_use]
    pub fn with_store_config(mut self, store_config: ObjectStoreConfig) -> Self {
        self.store_config = Some(store_config);
        self
    }

    #[must_use]
    pub fn with_store_providers(mut self, store_providers: Vec<StorageType>) -> Self {
        self.store_providers = Some(store_providers);
        self
    }

    #[must_use]
    pub fn with_datanodes(mut self, datanodes: u32) -> Self {
        self.datanodes = Some(datanodes);
        self
    }

    /// Overrides the Mito config of each datanode in the test cluster.
    pub fn with_mito_config(mut self, config: mito2::config::MitoConfig) -> Self {
        self.mito_config = Some(config);
        self
    }

    #[must_use]
    pub fn with_datanode_wal_config(mut self, datanode_wal_config: DatanodeWalConfig) -> Self {
        self.datanode_wal_config = datanode_wal_config;
        self
    }

    #[must_use]
    pub fn with_metasrv_wal_config(mut self, metasrv_wal_config: MetasrvWalConfig) -> Self {
        self.metasrv_wal_config = metasrv_wal_config;
        self
    }

    #[must_use]
    pub fn with_datanode_gc_config(mut self, datanode_gc_config: GcConfig) -> Self {
        self.datanode_gc_config = datanode_gc_config;
        self
    }

    pub fn with_metasrv_gc_config(mut self, metasrv_gc_config: GcSchedulerOptions) -> Self {
        self.metasrv_gc_config = metasrv_gc_config;
        self
    }

    #[must_use]
    pub fn with_event_recorder_options(
        mut self,
        event_recorder_options: EventRecorderOptions,
    ) -> Self {
        self.event_recorder_options = event_recorder_options;
        self
    }

    /// Sets whether the test frontend automatically creates tables on write.
    #[must_use]
    pub fn with_frontend_auto_create_table(mut self, auto_create_table: bool) -> Self {
        self.frontend_auto_create_table = auto_create_table;
        self
    }

    /// Configures ordinary-table batching for the frontend.
    #[must_use]
    pub fn with_table_batcher(mut self, options: BatcherOptions) -> Self {
        self.table_batcher = options;
        self
    }

    #[must_use]
    pub fn with_shared_home_dir(mut self, shared_home_dir: Arc<TempDir>) -> Self {
        self.shared_home_dir = Some(shared_home_dir);
        self
    }

    #[must_use]
    pub fn with_meta_selector(mut self, selector: SelectorRef) -> Self {
        self.meta_selector = Some(selector);
        self
    }

    /// Sets the [Plugins] used by the metasrv.
    #[must_use]
    pub fn with_plugins(mut self, plugins: Plugins) -> Self {
        self.plugins = plugins;
        self
    }

    /// Plugins installed on the frontend instance only. The frontend builder registers its
    /// own components into this shared map, so a cluster built with it cannot be rebuilt.
    #[must_use]
    pub fn with_frontend_plugins(mut self, plugins: Plugins) -> Self {
        self.frontend_plugins = Some(plugins);
        self
    }

    /// Configure the frontend COPY and datanode external-table sandbox for filesystem
    /// integration tests.
    pub fn with_local_file_access(mut self, access: LocalFileAccess) -> Self {
        self.local_file_access = access;
        self
    }

    /// Serves every datanode on its own real localhost TCP port and registers that
    /// address in metasrv, instead of the default in-process duplex placeholder address
    /// that all datanodes share.
    ///
    /// Datanodes serve the region queries of the plans they execute by querying the
    /// leader of every region of the plan (see `DatanodeRegionQueryHandler`), so a test
    /// that exercises a datanode-to-datanode region query needs each datanode to be
    /// reachable at the address recorded in the table route, i.e. the address the
    /// datanode registers with its heartbeat.
    #[must_use]
    pub fn with_real_datanode_grpc_addr(mut self, real_datanode_grpc_addr: bool) -> Self {
        self.real_datanode_grpc_addr = real_datanode_grpc_addr;
        self
    }

    /// Routes frontend-to-datanode RPCs through real TCP clients instead of duplex clients.
    /// This only has an effect when `with_real_datanode_grpc_addr(true)` is also set.
    #[must_use]
    pub fn with_frontend_real_datanode_grpc(mut self, enabled: bool) -> Self {
        self.frontend_real_datanode_grpc = enabled;
        self
    }

    /// Overrides query options for this test cluster's frontend.
    #[must_use]
    pub fn with_query_options(mut self, options: query::options::QueryOptions) -> Self {
        self.query_options = options;
        self
    }

    pub async fn build_with(
        &self,
        datanode_options: Vec<DatanodeOptions>,
        start_frontend_servers: bool,
        guards: Vec<TestGuard>,
    ) -> GreptimeDbCluster {
        let datanodes = datanode_options.len();

        let channel_config = ChannelConfig::new().timeout(Some(Duration::from_secs(20)));
        let datanode_clients = Arc::new(NodeClients::new(channel_config.clone()));

        let opt = MetasrvOptions {
            procedure: ProcedureConfig {
                // Due to large network delay during cross data-center.
                // We only make max_retry_times and retry_delay large than the default in tests.
                max_retry_times: 5,
                retry_delay: Duration::from_secs(1),
                max_metadata_value_size: None,
                max_running_procedures: 128,
            },
            wal: self.metasrv_wal_config.clone(),
            grpc: GrpcOptions {
                server_addr: "127.0.0.1:3002".to_string(),
                ..Default::default()
            },
            gc: self.metasrv_gc_config.clone(),
            event_recorder: self.event_recorder_options.clone(),
            ..Default::default()
        };

        test_util::prepare_another_catalog_and_schema_with_kv_backend(self.kv_backend.clone())
            .await;

        let metasrv = meta_srv::mocks::mock_with_plugins(
            opt,
            self.kv_backend.clone(),
            self.meta_selector.clone(),
            Some(datanode_clients.clone()),
            None,
            self.plugins.clone(),
        )
        .await;

        let datanode_instances = self
            .build_datanodes_with_options(&metasrv, &datanode_options)
            .await;

        let network_do_get = Arc::new(Mutex::new(ActiveDoGet::default()));
        let datanode_rpc_stats = if self.real_datanode_grpc_addr {
            datanode_options
                .iter()
                .map(|opts| {
                    (
                        opts.node_id.unwrap(),
                        Arc::new(DatanodeRpcStats {
                            active: network_do_get.clone(),
                            ..Default::default()
                        }),
                    )
                })
                .collect::<HashMap<_, _>>()
        } else {
            HashMap::new()
        };

        build_datanode_clients(
            datanode_clients.clone(),
            &datanode_instances,
            &datanode_options,
            &datanode_rpc_stats,
        )
        .await;

        self.wait_datanodes_alive(metasrv.metasrv.meta_peer_client(), datanodes)
            .await;

        // Metasrv keeps its duplex clients; the frontend gets an empty cache so its misses
        // construct TCP clients using the addresses registered by the datanodes.
        let frontend_clients = if self.real_datanode_grpc_addr && self.frontend_real_datanode_grpc {
            Arc::new(NodeClients::new(channel_config))
        } else {
            datanode_clients.clone()
        };
        let mut frontend = self
            .build_frontend(metasrv.clone(), frontend_clients, start_frontend_servers)
            .await;

        frontend.start().await.unwrap();

        GreptimeDbCluster {
            datanode_options,
            guards,
            datanode_instances,
            datanode_rpc_stats,
            network_do_get,
            kv_backend: self.kv_backend.clone(),
            metasrv: metasrv.metasrv.clone(),
            metasrv_connection: metasrv,
            datanode_clients,
            frontend: Arc::new(frontend),
        }
    }

    /// Creates a fresh plugin registry for each datanode start, including restarts.
    /// Datanode construction adds internal plugins, so registries cannot be shared.
    #[must_use]
    pub fn with_datanode_plugins(
        mut self,
        plugins: impl Fn(DatanodeId) -> Plugins + Send + Sync + 'static,
    ) -> Self {
        self.datanode_plugins = Arc::new(plugins);
        self
    }

    /// Restarts one in-process datanode and reconnects the shared client pool.
    /// Real TCP listeners are not restartable by this harness.
    pub async fn restart_datanode(&self, cluster: &mut GreptimeDbCluster, node_id: DatanodeId) {
        assert!(!self.real_datanode_grpc_addr);
        let mut old = cluster.datanode_instances.remove(&node_id).unwrap();
        old.shutdown().await.unwrap();
        drop(old);
        let options = cluster
            .datanode_options
            .iter()
            .find(|options| options.node_id == Some(node_id))
            .unwrap()
            .clone();
        let instance = self
            .create_datanode(options.clone(), cluster.metasrv_connection.clone())
            .await;
        let (addr, client) =
            create_datanode_client(&instance, &options.grpc.server_addr, None).await;
        cluster
            .datanode_clients
            .insert_client(Peer::new(node_id, addr), client)
            .await;
        cluster.datanode_instances.insert(node_id, instance);
    }

    pub async fn build(&self, start_frontend_servers: bool) -> GreptimeDbCluster {
        let datanodes = self.datanodes.unwrap_or(4);
        let (datanode_options, guards) = self.build_datanode_options_and_guards(datanodes).await;
        self.build_with(datanode_options, start_frontend_servers, guards)
            .await
    }

    async fn build_datanode_options_and_guards(
        &self,
        datanodes: u32,
    ) -> (Vec<DatanodeOptions>, Vec<TestGuard>) {
        let mut options = Vec::with_capacity(datanodes as usize);
        let mut guards = Vec::with_capacity(datanodes as usize);

        for i in 0..datanodes {
            let datanode_id = i as u64 + 1;
            let mut opts = if let Some(store_config) = &self.store_config {
                let home_dir = if let Some(home_dir) = &self.shared_home_dir {
                    home_dir.path().to_str().unwrap().to_string()
                } else {
                    let home_tmp_dir = create_temp_dir(&format!("gt_home_{}", self.cluster_name));
                    let home_dir = home_tmp_dir.path().to_str().unwrap().to_string();
                    guards.push(TestGuard {
                        home_guard: FileDirGuard::new(home_tmp_dir),
                        storage_guards: Vec::new(),
                    });

                    home_dir
                };

                create_datanode_opts(
                    store_config.clone(),
                    vec![],
                    home_dir,
                    self.datanode_wal_config.clone(),
                    self.datanode_gc_config.clone(),
                )
            } else {
                let (opts, guard) = create_tmp_dir_and_datanode_opts(
                    StorageType::File,
                    self.store_providers.clone().unwrap_or_default(),
                    &format!("{}-dn-{}", self.cluster_name, datanode_id),
                    self.datanode_wal_config.clone(),
                    self.datanode_gc_config.clone(),
                );
                guards.push(guard);

                opts
            };
            if let Some(config) = &self.mito_config {
                for engine in &mut opts.region_engine {
                    if let datanode::config::RegionEngineConfig::Mito(mito) = engine {
                        *mito = config.clone();
                    }
                }
            }
            // Shared object storage must not make datanodes share a local WAL.
            if self.shared_home_dir.is_some()
                && let DatanodeWalConfig::RaftEngine(config) = &mut opts.wal
                && config.dir.is_none()
            {
                config.dir = Some(
                    std::path::Path::new(&opts.storage.data_home)
                        .join(format!("wal-{datanode_id}"))
                        .to_str()
                        .unwrap()
                        .to_string(),
                );
            }
            opts.node_id = Some(datanode_id);
            if self.real_datanode_grpc_addr {
                // Give every datanode its own address, so that the other datanodes can
                // reach it (see `with_real_datanode_grpc_addr`).
                let addr = self.choose_datanode_grpc_addr();
                opts.grpc.bind_addr = addr.clone();
                opts.grpc.server_addr = addr;
            }
            options.push(opts);
        }
        (options, guards)
    }

    /// Chooses a free localhost port for a datanode.
    ///
    /// Uses a port range disjoint from the one of the frontend servers
    /// (see [`Self::build_frontend_options`]).
    fn choose_datanode_grpc_addr(&self) -> String {
        let localhost = "127.0.0.1";
        let port = self.choose_random_unused_port(24000..=34000, 20, localhost);
        format!("{}:{}", localhost, port)
    }

    async fn build_datanodes_with_options(
        &self,
        metasrv: &MockInfo,
        options: &[DatanodeOptions],
    ) -> HashMap<DatanodeId, Datanode> {
        let mut instances = HashMap::with_capacity(options.len());

        for opts in options {
            let datanode = self.create_datanode(opts.clone(), metasrv.clone()).await;
            let datanode_id = opts.node_id.unwrap();
            instances.insert(datanode_id, datanode);
        }

        instances
    }

    async fn wait_datanodes_alive(
        &self,
        meta_peer_client: &MetaPeerClientRef,
        expected_datanodes: usize,
    ) {
        for _ in 0..100 {
            let alive_datanodes = discovery::utils::alive_datanode_infos(
                &DefaultSystemTimer,
                meta_peer_client.as_ref(),
                Duration::from_secs(u64::MAX),
                None,
            )
            .await
            .unwrap()
            .len();
            if alive_datanodes == expected_datanodes {
                return;
            }
            tokio::time::sleep(Duration::from_micros(100)).await
        }
        panic!("Some Datanodes are not alive in 10 seconds!")
    }

    async fn create_datanode(&self, opts: DatanodeOptions, metasrv: MockInfo) -> Datanode {
        let mut meta_client = MetaClientBuilder::datanode_default_options(opts.node_id.unwrap())
            .channel_manager(metasrv.channel_manager)
            .build();
        meta_client.start(&[&metasrv.server_addr]).await.unwrap();
        let meta_client = Arc::new(meta_client);

        let meta_backend = new_read_only_meta_kv_backend(meta_client.clone());

        let layered_cache_registry =
            Arc::new(build_datanode_layered_cache_registry(meta_backend.clone()));

        let plugins = (self.datanode_plugins)(opts.node_id.unwrap());
        let mut builder = DatanodeBuilder::new(opts.clone(), plugins, meta_backend);
        builder
            .with_cache_registry(layered_cache_registry.clone())
            .with_meta_client(meta_client)
            .with_local_file_access(self.local_file_access.clone());
        let mut datanode = builder.build().await.unwrap();

        datanode.start_heartbeat().await.unwrap();

        datanode
    }

    async fn build_frontend(
        &self,
        metasrv: MockInfo,
        datanode_clients: Arc<NodeClients>,
        start_frontend_servers: bool,
    ) -> Frontend {
        let mut meta_client = MetaClientBuilder::frontend_default_options()
            .channel_manager(metasrv.channel_manager)
            .enable_access_cluster_info()
            .build();
        meta_client.start(&[&metasrv.server_addr]).await.unwrap();
        let meta_client = Arc::new(meta_client);

        let readonly_meta_backend = new_read_only_meta_kv_backend(meta_client.clone());
        let cached_meta_backend =
            Arc::new(CachedKvBackendBuilder::new(readonly_meta_backend.clone()).build());

        let layered_cache_builder = LayeredCacheRegistryBuilder::default().add_cache_registry(
            CacheRegistryBuilder::default()
                .add_cache(cached_meta_backend.clone())
                .build(),
        );
        let fundamental_cache_registry =
            build_fundamental_cache_registry(readonly_meta_backend.clone());
        let cache_registry = Arc::new(
            with_default_composite_cache_registry(
                layered_cache_builder.add_cache_registry(fundamental_cache_registry),
            )
            .unwrap()
            .build(),
        );

        let information_extension = Arc::new(DistributedInformationExtension::new(
            meta_client.clone(),
            datanode_clients.clone(),
        ));
        let catalog_manager = KvBackendCatalogManagerBuilder::new(
            information_extension,
            cached_meta_backend.clone(),
            cache_registry.clone(),
        )
        .build();

        let fe_opts = self.build_frontend_options();

        let mut builder = FrontendBuilder::new(
            fe_opts.clone(),
            cached_meta_backend.clone(),
            cache_registry.clone(),
            catalog_manager,
            datanode_clients,
            meta_client.clone(),
            fe_opts.create_process_manager(None),
        )
        .with_local_file_access(self.local_file_access.clone())
        .with_local_cache_invalidator(cache_registry);
        if let Some(plugins) = &self.frontend_plugins {
            builder = builder.with_plugin(plugins.clone());
        }
        let instance = builder.try_build().await.unwrap();

        let heartbeat_task = create_heartbeat_task(&fe_opts, meta_client, &instance);

        let instance = Arc::new(instance);

        // Build the servers for the frontend.
        let servers = if start_frontend_servers {
            Services::new(fe_opts, instance.clone(), Plugins::default())
                .build()
                .unwrap()
        } else {
            ServerHandlers::default()
        };

        Frontend {
            instance,
            servers,
            heartbeat_task: Some(heartbeat_task),
        }
    }

    fn build_frontend_options(&self) -> FrontendOptions {
        let mut fe_opts = FrontendOptions {
            auto_create_table: self.frontend_auto_create_table,
            event_recorder: self.event_recorder_options.clone(),
            query: self.query_options.clone(),
            ..Default::default()
        };
        fe_opts.pending_rows_batcher.table = self.table_batcher.clone();

        // Choose a random unused port between [14000, 24000] for local test to avoid conflicts.
        let port_range = 14000..=24000;
        let max_attempts = 10;
        let localhost = "127.0.0.1";
        let construct_addr = |port: u16| format!("{}:{}", localhost, port);

        fe_opts.http.addr = construct_addr(self.choose_random_unused_port(
            port_range.clone(),
            max_attempts,
            localhost,
        ));

        let grpc_port = self.choose_random_unused_port(port_range.clone(), max_attempts, localhost);
        fe_opts.grpc.bind_addr = construct_addr(grpc_port);
        fe_opts.grpc.server_addr = construct_addr(grpc_port);

        fe_opts.mysql.addr = construct_addr(self.choose_random_unused_port(
            port_range.clone(),
            max_attempts,
            localhost,
        ));
        fe_opts.postgres.addr =
            construct_addr(self.choose_random_unused_port(port_range, max_attempts, localhost));

        fe_opts
    }

    // Choose a random unused port between [start, end].
    fn choose_random_unused_port(
        &self,
        port_range: RangeInclusive<u16>,
        max_attempts: u16,
        addr: &str,
    ) -> u16 {
        let mut rng = rand::rng();

        let mut attempts = 0;
        while attempts < max_attempts {
            let port = rng.random_range(port_range.clone());
            if TcpListener::bind(format!("{}:{}", addr, port)).is_ok() {
                return port;
            }
            attempts += 1;
        }

        panic!("No unused port found");
    }
}

async fn build_datanode_clients(
    clients: Arc<NodeClients>,
    instances: &HashMap<DatanodeId, Datanode>,
    options: &[DatanodeOptions],
    rpc_stats: &HashMap<DatanodeId, Arc<DatanodeRpcStats>>,
) {
    for opts in options {
        let datanode_id = opts.node_id.unwrap();
        let instance = &instances[&datanode_id];
        let (addr, client) = create_datanode_client(
            instance,
            &opts.grpc.server_addr,
            rpc_stats.get(&datanode_id).cloned(),
        )
        .await;
        clients
            .insert_client(Peer::new(datanode_id, addr), client)
            .await;
    }
}

/// Runs a gRPC server that serves the region server of `datanode` over `incoming` until the
/// cluster is dropped.
fn serve_datanode_region_server<I, IO>(
    datanode: &Datanode,
    incoming: I,
    rpc_stats: Option<Arc<DatanodeRpcStats>>,
) where
    I: futures::Stream<Item = Result<IO, std::io::Error>> + Send + 'static,
    IO: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
{
    let runtime = RuntimeBuilder::default()
        .worker_threads(2)
        .thread_name("grpc-handlers")
        .build()
        .unwrap();

    let flight_handler = FlightCraftWrapper(InstrumentedFlightCraft {
        inner: datanode.region_server(),
        rpc_stats: rpc_stats.clone(),
    });
    let region_server_handler =
        RegionServerRequestHandler::new(Arc::new(datanode.region_server()), runtime);

    tokio::spawn(async move {
        Server::builder()
            .layer(CountRequestsLayer { rpc_stats })
            .add_service(
                FlightServiceServer::new(flight_handler)
                    .accept_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Zstd)
                    .send_compressed(CompressionEncoding::Gzip)
                    .send_compressed(CompressionEncoding::Zstd),
            )
            .add_service(
                RegionServer::new(region_server_handler)
                    .accept_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Zstd)
                    .send_compressed(CompressionEncoding::Gzip)
                    .send_compressed(CompressionEncoding::Zstd),
            )
            .add_service(HealthCheckServer::new(HealthCheckHandler))
            .serve_with_incoming(incoming)
            .await
    });
}

/// Serves the region server of `datanode` and returns the address and the client of the address.
///
/// The returned client is always an in-process duplex client, keeping its traffic out of
/// `rpc_stats`. The frontend can instead use separate TCP clients when opted in.
///
/// [`test_util::PEER_PLACEHOLDER_ADDR`] is not a real address, so it cannot be served over the
/// network at all. Any other address is a real one: the region server is additionally served on
/// its local TCP port, and `rpc_stats` counts requests reaching that port.
async fn create_datanode_client(
    datanode: &Datanode,
    addr: &str,
    rpc_stats: Option<Arc<DatanodeRpcStats>>,
) -> (String, Client) {
    let (client, server) = tokio::io::duplex(1024);
    serve_datanode_region_server(
        datanode,
        futures::stream::iter(vec![Ok::<_, std::io::Error>(server)]),
        None,
    );

    if addr != test_util::PEER_PLACEHOLDER_ADDR {
        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        serve_datanode_region_server(datanode, incoming, rpc_stats);
    }

    let mut client = Some(client);
    let channel_manager = ChannelManager::new();
    channel_manager
        .reset_with_connector(
            addr,
            service_fn(move |_| {
                let client = client.take();

                async move {
                    client
                        .map(TokioIo::new)
                        .ok_or_else(|| std::io::Error::other("Client already taken"))
                }
            }),
        )
        .unwrap();

    (
        addr.to_string(),
        // The mock connector pool lives on this single manager, so both lanes
        // intentionally share it (same semantics as the legacy constructor).
        Client::with_query_and_control_managers(channel_manager.clone(), channel_manager, [addr]),
    )
}

/// Counts Flight `DoGet` requests received by the wrapped server.
#[derive(Clone)]
struct CountRequests<S> {
    inner: S,
    rpc_stats: Option<Arc<DatanodeRpcStats>>,
}

impl<S, ReqBody> Service<http::Request<ReqBody>> for CountRequests<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<tonic::body::Body>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<ReqBody>) -> Self::Future {
        let guard = if request.uri().path() == "/arrow.flight.protocol.FlightService/DoGet" {
            self.rpc_stats.as_ref().map(DatanodeRpcStats::start)
        } else {
            None
        };
        let future = self.inner.call(request);

        Box::pin(async move {
            let response = future.await?;
            Ok(response.map(|body| match guard {
                Some(guard) => {
                    // The pinned body delegates HTTP frames (including gRPC trailers) while the
                    // pointer owns the guard until the body is dropped.
                    tonic::body::Body::new(Pin::new(GuardedBody {
                        body: Box::new(body),
                        _guard: guard,
                    }))
                }
                None => body,
            }))
        })
    }
}

// Dereferencing to the inner body lets tonic wrap it while keeping the guard alive until the
// streaming body is completed and dropped, or the caller cancels the response.
struct GuardedBody {
    body: Box<tonic::body::Body>,
    _guard: DoGetGuard,
}

impl Deref for GuardedBody {
    type Target = tonic::body::Body;

    fn deref(&self) -> &Self::Target {
        &self.body
    }
}

impl DerefMut for GuardedBody {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.body
    }
}

#[derive(Clone)]
struct InstrumentedFlightCraft<T> {
    inner: T,
    rpc_stats: Option<Arc<DatanodeRpcStats>>,
}

type TonicResult<T> = std::result::Result<T, TonicStatus>;

#[async_trait]
impl<T: FlightCraft> FlightCraft for InstrumentedFlightCraft<T> {
    async fn do_get(
        &self,
        request: TonicRequest<Ticket>,
    ) -> TonicResult<TonicResponse<TonicStream<FlightData>>> {
        if let Some(stats) = &self.rpc_stats
            && let Ok(decoded) =
                api::v1::region::QueryRequest::decode(request.get_ref().ticket.as_ref())
        {
            let exts = decoded
                .header
                .and_then(|h| h.query_context)
                .map(|qc| qc.extensions.into_iter().collect::<BTreeMap<_, _>>())
                .unwrap_or_default();
            stats.do_get_query_extensions.lock().unwrap().push(exts);
        }
        self.inner.do_get(request).await
    }

    async fn do_put(
        &self,
        request: TonicRequest<Streaming<FlightData>>,
    ) -> TonicResult<TonicResponse<TonicStream<PutResult>>> {
        self.inner.do_put(request).await
    }

    async fn get_flight_info(
        &self,
        request: TonicRequest<FlightDescriptor>,
    ) -> TonicResult<TonicResponse<FlightInfo>> {
        if let Some(stats) = &self.rpc_stats {
            stats
                .get_flight_info_requests
                .fetch_add(1, Ordering::Relaxed);
            let decoded_table_id = BatchScanEstimateWireRequest::from_slice(&request.get_ref().cmd)
                .ok()
                .map(|wire| {
                    let table_id = wire.table_id;
                    let region_ids = wire
                        .region_ids
                        .into_iter()
                        .map(RegionId::from_u64)
                        .collect();
                    stats
                        .estimate_batches
                        .lock()
                        .unwrap()
                        .push(RecordedBatchEstimateRpc {
                            table_id,
                            region_ids,
                        });
                    table_id
                });

            let fault = stats.get_flight_info_fault.lock().unwrap().clone();
            match fault {
                GetFlightInfoFault::None => {}
                GetFlightInfoFault::Unimplemented { table_id_filter } => {
                    if table_id_filter.is_none_or(|wanted| decoded_table_id == Some(wanted)) {
                        return Err(TonicStatus::unimplemented(
                            "injected unimplemented get_flight_info",
                        ));
                    }
                }
                GetFlightInfoFault::Delay {
                    delay,
                    table_id_filter,
                } => {
                    if table_id_filter.is_none_or(|wanted| decoded_table_id == Some(wanted)) {
                        tokio::time::sleep(delay).await;
                    }
                }
            }
        }
        self.inner.get_flight_info(request).await
    }
}

#[derive(Clone)]
struct CountRequestsLayer {
    rpc_stats: Option<Arc<DatanodeRpcStats>>,
}

impl<S> Layer<S> for CountRequestsLayer {
    type Service = CountRequests<S>;

    fn layer(&self, inner: S) -> Self::Service {
        CountRequests {
            inner,
            rpc_stats: self.rpc_stats.clone(),
        }
    }
}

// Mock connectors are registered on a shared channel manager.
#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use api::v1::flow::FlowRequest;
    use api::v1::region::{
        ListMetadataRequest, RegionRequest, RegionRequestHeader, region_request,
    };
    use catalog::memory::new_memory_catalog_manager;
    use client::Client;
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use common_meta::ddl_manager::{DdlManager, DdlManagerConfigurator, DdlManagerConfiguratorRef};
    use common_meta::key::TableMetadataManager;
    use common_meta::key::flow::FlowMetadataManager;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::node_manager::{DatanodeManager, FlownodeManager};
    use common_meta::peer::Peer;
    use flow::{FlownodeBuilder, FlownodeOptions, FlownodeServiceBuilder, FrontendClient};
    use meta_srv::metasrv::builder::DdlManagerConfigureContext;

    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_recover_procedures_with_missing_checkpoint_segments() {
        use common_meta::ddl::create_database::{
            CreateDatabaseData, CreateDatabaseProcedure, CreateDatabaseState,
        };
        use common_meta::rpc::store::RangeRequest;
        use common_meta::state_store::KvStateStore;
        use common_procedure::store::ProcedureMessage;
        use common_procedure::store::state_store::StateStore;
        use common_procedure::{ProcedureId, SubprocedureRecovery};

        let builder = GreptimeDbClusterBuilder::new("corrupt_checkpoint_recovery")
            .await
            .with_datanodes(1);
        let kv = builder.kv_backend.clone();
        let store = KvStateStore::new(kv.clone()).with_max_value_size(Some(32));
        let replayed_id = ProcedureId::random();
        let lost_id = ProcedureId::random();
        for (schema, id, damage, has_previous) in [
            ("replayed_db", replayed_id, true, true),
            ("healthy_db", ProcedureId::random(), false, false),
            ("lost_db", lost_id, true, false),
        ] {
            let data = CreateDatabaseData {
                state: CreateDatabaseState::Prepare,
                catalog: "greptime".to_string(),
                schema: schema.to_string(),
                create_if_not_exists: false,
                options: Default::default(),
                creator: None,
            };
            let mut message = ProcedureMessage {
                type_name: CreateDatabaseProcedure::TYPE_NAME.into(),
                data: serde_json::to_string(&data).unwrap(),
                parent_id: None,
                subprocedure_recovery: SubprocedureRecovery::Discard,
                step: 7,
                error: None,
                context: Default::default(),
            };
            if has_previous {
                store
                    .put(
                        &format!("procedure/{id}/0000000007.step"),
                        serde_json::to_vec(&message).unwrap(),
                    )
                    .await
                    .unwrap();
            }
            message.step = 8;
            let suffix = if has_previous { "rollback" } else { "step" };
            let key = format!("procedure/{id}/0000000008.{suffix}");
            store
                .put(&key, serde_json::to_vec(&message).unwrap())
                .await
                .unwrap();
            if damage {
                store.delete(&format!("{key}/0000000001")).await.unwrap();
            }
        }

        let lost_keys = RangeRequest::new()
            .with_prefix(format!("/__procedure__/procedure/{lost_id}/").into_bytes());
        let replayed_keys = RangeRequest::new()
            .with_prefix(format!("/__procedure__/procedure/{replayed_id}/").into_bytes());
        let before = kv.range(lost_keys.clone()).await.unwrap().kvs;
        assert!(before.len() > 1);
        let cluster = builder.build(false).await;
        let schemas = cluster.metasrv.table_metadata_manager().schema_manager();
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                use common_meta::key::schema_name::SchemaNameKey;
                if schemas
                    .exists(SchemaNameKey::new("greptime", "replayed_db"))
                    .await
                    .unwrap()
                    && schemas
                        .exists(SchemaNameKey::new("greptime", "healthy_db"))
                        .await
                        .unwrap()
                    && kv
                        .range(replayed_keys.clone())
                        .await
                        .unwrap()
                        .kvs
                        .is_empty()
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        crate::test_util::execute_sql(
            cluster.fe_instance(),
            "CREATE TABLE after_recovery (ts TIMESTAMP TIME INDEX)",
        )
        .await;
        assert_eq!(kv.range(lost_keys).await.unwrap().kvs, before);
    }

    #[tokio::test]
    async fn test_do_get_stats_follow_response_body_lifetime() {
        let stats = Arc::new(DatanodeRpcStats::default());
        let mut service = CountRequests {
            inner: service_fn(|_: http::Request<()>| async {
                let stream = futures::stream::once(async {
                    Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"data"))
                });
                let body = tonic::body::Body::new(axum::body::Body::from_stream(stream));
                Ok::<_, std::convert::Infallible>(http::Response::new(body))
            }),
            rpc_stats: Some(stats.clone()),
        };
        let request = || {
            http::Request::builder()
                .uri("/arrow.flight.protocol.FlightService/DoGet")
                .body(())
                .unwrap()
        };

        let first = service.call(request()).await.unwrap();
        let other_stats = Arc::new(DatanodeRpcStats {
            active: stats.active.clone(),
            ..Default::default()
        });
        service.rpc_stats = Some(other_stats.clone());
        let second = service.call(request()).await.unwrap();
        assert_eq!(
            (
                stats.requests(),
                other_stats.requests(),
                stats.active(),
                stats.peak_active()
            ),
            (1, 1, 2, 2)
        );
        assert_eq!((other_stats.active(), other_stats.peak_active()), (2, 2));
        stats.reset_peak_active();
        assert_eq!(stats.peak_active(), 2);

        // Completing one body and dropping another both release their guards.
        let body = axum::body::Body::new(first.into_body());
        assert_eq!(
            axum::body::to_bytes(body, usize::MAX).await.unwrap(),
            "data"
        );
        assert_eq!(stats.active(), 1);
        stats.reset_peak_active();
        assert_eq!(stats.peak_active(), 1);
        drop(second);
        assert_eq!(stats.active(), 0);
        stats.reset_peak_active();
        assert_eq!(stats.peak_active(), 0);

        let other = http::Request::builder().uri("/other").body(()).unwrap();
        let other = service.call(other).await.unwrap();
        assert_eq!(
            (stats.requests(), other_stats.requests(), stats.active()),
            (1, 1, 0)
        );
        drop(other);
    }

    #[tokio::test]
    async fn test_do_get_stats_release_on_future_cancel_or_error() {
        let stats = Arc::new(DatanodeRpcStats::default());
        let request = || {
            http::Request::builder()
                .uri("/arrow.flight.protocol.FlightService/DoGet")
                .body(())
                .unwrap()
        };
        let mut pending = CountRequests {
            inner: service_fn(|_: http::Request<()>| {
                std::future::pending::<
                    Result<http::Response<tonic::body::Body>, std::convert::Infallible>,
                >()
            }),
            rpc_stats: Some(stats.clone()),
        };
        let future = pending.call(request());
        assert_eq!(stats.active(), 1);
        drop(future);
        assert_eq!(stats.active(), 0);

        let mut failing = CountRequests {
            inner: service_fn(|_: http::Request<()>| async {
                Err::<http::Response<tonic::body::Body>, _>(std::io::Error::other("failed"))
            }),
            rpc_stats: Some(stats.clone()),
        };
        assert!(failing.call(request()).await.is_err());
        assert_eq!(
            (stats.requests(), stats.active(), stats.peak_active()),
            (2, 0, 1)
        );
    }

    #[cfg(feature = "enterprise")]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_object_store_cluster_entry_and_restart() {
        use crate::test_util::{execute_sql, execute_sql_and_expect, get_test_store_config};
        use client::OutputData;
        use common_wal::config::object_store::{
            EnableObjectStoreWal, FIXED_DIRECTORY_GENERATION, ObjectStoreWalConfig,
        };

        let home = Arc::new(create_temp_dir("object-store-cluster-entry"));
        let (storage, _guard) = get_test_store_config(&StorageType::File);
        let config = ObjectStoreWalConfig {
            prefix: "cluster/wal".into(),
            ..Default::default()
        };
        let plugins = Plugins::new();
        plugins.insert(EnableObjectStoreWal);
        let builder = GreptimeDbClusterBuilder::new("object-store-cluster-entry")
            .await
            .with_datanodes(2)
            .with_store_config(storage)
            .with_shared_home_dir(home.clone())
            .with_metasrv_wal_config(MetasrvWalConfig::ObjectStore(config.clone()))
            .with_datanode_wal_config(DatanodeWalConfig::ObjectStore(config.clone()))
            .with_plugins(plugins)
            .with_datanode_plugins(|_| {
                let plugins = Plugins::new();
                plugins.insert(EnableObjectStoreWal);
                plugins
            });
        let mut cluster = builder.build(false).await;
        execute_sql(cluster.fe_instance(), "CREATE TABLE oswal_entry (i INT PRIMARY KEY, ts TIMESTAMP TIME INDEX) PARTITION ON COLUMNS (i) (i < 10, i >= 10)").await;
        assert!(matches!(
            execute_sql(
                cluster.fe_instance(),
                "INSERT INTO oswal_entry VALUES (1, 0), (11, 0)"
            )
            .await
            .data,
            OutputData::AffectedRows(2)
        ));
        let expected = r#"+----+---------------------+
| i  | ts                  |
+----+---------------------+
| 1  | 1970-01-01T00:00:00 |
| 11 | 1970-01-01T00:00:00 |
+----+---------------------+"#;
        execute_sql_and_expect(
            cluster.fe_instance(),
            "SELECT * FROM oswal_entry ORDER BY i",
            expected,
        )
        .await;
        let table = cluster
            .fe_instance()
            .catalog_manager()
            .table("greptime", "public", "oswal_entry", None)
            .await
            .unwrap()
            .unwrap();
        let table_id = table.table_info().table_id();
        let stores =
            DatanodeBuilder::build_object_store_manager(&cluster.datanode_options[0].storage, 1)
                .await
                .unwrap();
        for node_id in [1, 2] {
            let key = common_meta::key::datanode_table::DatanodeTableKey::new(node_id, table_id);
            let metadata = cluster
                .metasrv
                .table_metadata_manager()
                .datanode_table_manager()
                .get(&key)
                .await
                .unwrap()
                .unwrap();
            assert!(!metadata.regions.is_empty());
            assert!(metadata.region_info.region_wal_options.values().all(|options| {
                matches!(options, common_wal::options::WalOptions::ObjectStore(options) if options.prefix == config.prefix)
            }));
            let prefix = format!(
                "{}/objects/",
                config.node_prefix(node_id, FIXED_DIRECTORY_GENERATION)
            );
            assert!(
                !stores
                    .default_object_store()
                    .list(&prefix)
                    .await
                    .unwrap()
                    .is_empty()
            );
            builder.restart_datanode(&mut cluster, node_id).await;
            execute_sql_and_expect(
                cluster.fe_instance(),
                "SELECT * FROM oswal_entry ORDER BY i",
                expected,
            )
            .await;
        }
        assert!(matches!(
            execute_sql(
                cluster.fe_instance(),
                "INSERT INTO oswal_entry VALUES (2, 0), (12, 0)"
            )
            .await
            .data,
            OutputData::AffectedRows(2)
        ));
        execute_sql_and_expect(
            cluster.fe_instance(),
            "SELECT * FROM oswal_entry ORDER BY i",
            r#"+----+---------------------+
| i  | ts                  |
+----+---------------------+
| 1  | 1970-01-01T00:00:00 |
| 2  | 1970-01-01T00:00:00 |
| 11 | 1970-01-01T00:00:00 |
| 12 | 1970-01-01T00:00:00 |
+----+---------------------+"#,
        )
        .await;
        for node in cluster.datanode_instances.values_mut() {
            node.shutdown().await.unwrap();
        }
    }

    const HEALTH_REFRESH_INTERVAL: Duration = Duration::from_millis(10);
    const HEALTH_REFRESH_TIMEOUT: Duration = Duration::from_secs(5);

    async fn wait_for_active_route(client: &Client, active_addr: &str) {
        client.find_channel().unwrap();
        tokio::time::timeout(HEALTH_REFRESH_TIMEOUT, async {
            let mut interval = tokio::time::interval(HEALTH_REFRESH_INTERVAL);
            loop {
                interval.tick().await;
                let (active, inactive) = client.peer_addresses_by_state();
                if active.len() == 1 && active[0] == active_addr && inactive.len() == 1 {
                    return;
                }
            }
        })
        .await
        .expect("background health routing did not select the active peer");
    }

    async fn create_region_requester_health_client(datanode: &Datanode) -> (Peer, Peer, Client) {
        const ACTIVE_ADDR: &str = "127.0.0.1:3001";
        const INACTIVE_ADDR: &str = "127.0.0.1:3002";

        let (active_client, server) = tokio::io::duplex(1024);
        let runtime = RuntimeBuilder::default()
            .worker_threads(2)
            .thread_name("grpc-handlers")
            .build()
            .unwrap();
        let region_server_handler =
            RegionServerRequestHandler::new(Arc::new(datanode.region_server()), runtime);

        tokio::spawn(async move {
            Server::builder()
                .add_service(RegionServer::new(region_server_handler))
                .add_service(HealthCheckServer::new(HealthCheckHandler))
                .serve_with_incoming(futures::stream::iter(vec![Ok::<_, std::io::Error>(server)]))
                .await
        });

        let channel_manager = ChannelManager::new();
        let mut active_client = Some(active_client);
        channel_manager
            .reset_with_connector(
                ACTIVE_ADDR,
                service_fn(move |_| {
                    let client = active_client.take();

                    async move {
                        client
                            .map(TokioIo::new)
                            .ok_or_else(|| std::io::Error::other("Active client already taken"))
                    }
                }),
            )
            .unwrap();
        channel_manager
            .reset_with_connector(
                INACTIVE_ADDR,
                service_fn(|_| async {
                    Err::<TokioIo<tokio::io::DuplexStream>, _>(std::io::Error::other(
                        "Inactive synthetic peer",
                    ))
                }),
            )
            .unwrap();

        let client = Client::with_manager_and_urls_and_options(
            channel_manager,
            [INACTIVE_ADDR, ACTIVE_ADDR],
            client::ClientOptions {
                health_check_interval: HEALTH_REFRESH_INTERVAL,
                ..Default::default()
            },
        );
        (
            Peer::new(1, ACTIVE_ADDR),
            Peer::new(2, INACTIVE_ADDR),
            client,
        )
    }

    async fn create_flow_requester_health_client(
        flownode: &flow::FlownodeInstance,
    ) -> (Peer, Peer, Client) {
        const ACTIVE_ADDR: &str = "127.0.0.1:3003";
        const INACTIVE_ADDR: &str = "127.0.0.1:3004";

        let (active_client, server) = tokio::io::duplex(1024);
        let flow_service = flownode.flownode_server().create_flow_service();

        tokio::spawn(async move {
            Server::builder()
                .add_service(flow_service)
                .add_service(HealthCheckServer::new(HealthCheckHandler))
                .serve_with_incoming(futures::stream::iter(vec![Ok::<_, std::io::Error>(server)]))
                .await
        });

        let channel_manager = ChannelManager::new();
        let mut active_client = Some(active_client);
        channel_manager
            .reset_with_connector(
                ACTIVE_ADDR,
                service_fn(move |_| {
                    let client = active_client.take();

                    async move {
                        client
                            .map(TokioIo::new)
                            .ok_or_else(|| std::io::Error::other("Active client already taken"))
                    }
                }),
            )
            .unwrap();
        channel_manager
            .reset_with_connector(
                INACTIVE_ADDR,
                service_fn(|_| async {
                    Err::<TokioIo<tokio::io::DuplexStream>, _>(std::io::Error::other(
                        "Inactive synthetic peer",
                    ))
                }),
            )
            .unwrap();

        let client = Client::with_manager_and_urls_and_options(
            channel_manager,
            [INACTIVE_ADDR, ACTIVE_ADDR],
            client::ClientOptions {
                health_check_interval: HEALTH_REFRESH_INTERVAL,
                ..Default::default()
            },
        );
        (
            Peer::new(1, ACTIVE_ADDR),
            Peer::new(2, INACTIVE_ADDR),
            client,
        )
    }

    async fn start_flownode(addr: String) -> flow::FlownodeInstance {
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let table_meta = Arc::new(TableMetadataManager::new(kv_backend.clone()));
        table_meta.init().await.unwrap();
        let flow_meta = Arc::new(FlowMetadataManager::new(kv_backend));
        let catalog_manager = new_memory_catalog_manager().unwrap();
        let (frontend_client, _handler) =
            FrontendClient::from_empty_grpc_handler(Default::default());
        let mut opts = FlownodeOptions::default();
        opts.grpc.bind_addr = addr.clone();
        opts.grpc.server_addr = addr;

        let mut flownode = FlownodeBuilder::new(
            opts.clone(),
            Plugins::default(),
            table_meta,
            catalog_manager,
            flow_meta,
            Arc::new(frontend_client),
        )
        .build()
        .await
        .unwrap();
        let services = FlownodeServiceBuilder::new(&opts)
            .with_default_grpc_server(flownode.flownode_server())
            .build()
            .unwrap();
        flownode.setup_services(services);
        flownode.start().await.unwrap();
        flownode
    }

    struct TestDdlManagerConfigurator(Arc<AtomicBool>);

    #[async_trait::async_trait]
    impl DdlManagerConfigurator<DdlManagerConfigureContext> for TestDdlManagerConfigurator {
        async fn configure(
            &self,
            ddl_manager: DdlManager,
            _ctx: DdlManagerConfigureContext,
        ) -> std::result::Result<DdlManager, common_error::ext::BoxedError> {
            self.0.store(true, Ordering::SeqCst);
            Ok(ddl_manager)
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_build_cluster_with_plugins() {
        let configured = Arc::new(AtomicBool::new(false));
        let plugins = Plugins::default();
        plugins.insert::<DdlManagerConfiguratorRef<DdlManagerConfigureContext>>(Arc::new(
            TestDdlManagerConfigurator(configured.clone()),
        ));

        let _cluster = GreptimeDbClusterBuilder::new("test_cluster_with_plugins")
            .await
            .with_datanodes(1)
            .with_plugins(plugins)
            .build(false)
            .await;

        assert!(configured.load(Ordering::SeqCst));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_region_requester_health_check_and_list_metadata() {
        // Arrange: configure active and inactive synthetic peers over the duplex harness.
        let cluster = GreptimeDbClusterBuilder::new("region_requester_health_check")
            .await
            .with_datanodes(1)
            .build(false)
            .await;
        let (active_peer, inactive_peer, client) =
            create_region_requester_health_client(cluster.datanode_instances.get(&1).unwrap())
                .await;
        let clients = NodeClients::default();
        clients
            .insert_client(active_peer.clone(), client.clone())
            .await;
        clients
            .insert_client(inactive_peer.clone(), client.clone())
            .await;

        // Act: wait for background health routing, then send a real Region RPC.
        wait_for_active_route(&client, &active_peer.addr).await;
        let requester = clients.datanode(&active_peer).await;
        let response = requester
            .handle(RegionRequest {
                header: Some(RegionRequestHeader::default()),
                body: Some(region_request::Body::ListMetadata(ListMetadataRequest {
                    region_ids: vec![],
                })),
            })
            .await
            .unwrap();

        // Assert: the inactive peer was rejected and the RegionRequester reached the active service.
        assert_eq!(
            (vec![active_peer.addr], vec![inactive_peer.addr]),
            client.peer_addresses_by_state()
        );
        assert_eq!(b"[]", response.metadata.as_slice());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_flow_requester_health_check_and_handle_request() {
        // Arrange: start a flownode and expose its production flow service through a duplex harness.
        let mut flownode = start_flownode("127.0.0.1:0".to_string()).await;
        let (active_peer, inactive_peer, client) =
            create_flow_requester_health_client(&flownode).await;
        let clients = NodeClients::default();
        clients
            .insert_client(active_peer.clone(), client.clone())
            .await;
        clients
            .insert_client(inactive_peer.clone(), client.clone())
            .await;

        // Act: wait for background health routing, then send a real Flow RPC.
        wait_for_active_route(&client, &active_peer.addr).await;
        let response = clients
            .flownode(&active_peer)
            .await
            .handle(FlowRequest::default())
            .await;

        // Assert: the inactive peer was rejected and the production Flow service handled the RPC.
        assert_eq!(
            (vec![active_peer.addr.clone()], vec![inactive_peer.addr]),
            client.peer_addresses_by_state()
        );
        assert_eq!(
            StatusCode::InvalidArguments,
            response.unwrap_err().status_code()
        );

        for value in ["", "unknown"] {
            let mut query_context =
                api::v1::QueryContext::from(session::context::QueryContext::arc().as_ref());
            query_context.extensions.insert(
                session::hints::READ_PREFERENCE_EXTENSION_KEY.to_string(),
                value.to_string(),
            );
            let error = clients
                .flownode(&active_peer)
                .await
                .handle(FlowRequest {
                    header: Some(api::v1::flow::FlowRequestHeader {
                        tracing_context: Default::default(),
                        query_context: Some(query_context),
                    }),
                    body: None,
                })
                .await
                .unwrap_err();
            assert_eq!(StatusCode::InvalidArguments, error.status_code());
            let message = error.output_msg();
            assert!(message.contains("read_preference"), "{message}");
            if !value.is_empty() {
                assert!(message.contains(value), "{message}");
            }
        }

        flownode.shutdown().await.unwrap();
    }
}
