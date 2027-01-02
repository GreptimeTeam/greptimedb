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
use std::fmt::Display;
use std::fs::OpenOptions;
use std::io;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common_error::ext::ErrorExt;
use sqlness::{Database, EnvController, QueryContext};
use tokio::sync::Mutex as TokioMutex;

use crate::client::MultiProtocolClient;
use crate::cmd::bare::ServerAddr;
use crate::cmd::compat_case::try_infer_version;
use crate::cmd::datanode_overlay::PreparedDatanodeOverlay;
use crate::formatter::{
    ErrorFormatter, MysqlFormatter, OutputFormatter, PostgresExtendedFormatter, PostgresqlFormatter,
};
use crate::protocol_interceptor::{MYSQL, POSTGRES_EXTENDED, PROTOCOL_KEY};
use crate::server_mode::{GrpcArgStyle, ServerMode};
use crate::util;
use crate::util::{PROGRAM, get_workspace_root, maybe_pull_binary};

// standalone mode
const SERVER_MODE_STANDALONE_IDX: usize = 0;
// distributed mode
const SERVER_MODE_METASRV_IDX: usize = 0;
const SERVER_MODE_DATANODE_START_IDX: usize = 1;
const SERVER_MODE_FRONTEND_IDX: usize = 4;
const SERVER_MODE_FLOWNODE_IDX: usize = 5;
// Number of datanodes in distributed mode
const DISTRIBUTED_DATANODE_COUNT: usize = 3;

#[derive(Clone)]
pub enum WalConfig {
    RaftEngine,
    Kafka {
        /// Indicates whether the runner needs to start a kafka cluster
        /// (it might be available in the external system environment).
        needs_kafka_cluster: bool,
        broker_endpoints: Vec<String>,
    },
}

#[derive(Debug, Clone)]
pub(crate) enum ServiceProvider {
    Create,
    External(String),
}

impl From<&str> for ServiceProvider {
    fn from(value: &str) -> Self {
        if value.is_empty() {
            Self::Create
        } else {
            Self::External(value.to_string())
        }
    }
}

#[derive(Clone)]
pub struct StoreConfig {
    pub store_addrs: Vec<String>,
    pub setup_etcd: bool,
    pub(crate) setup_pg: Option<ServiceProvider>,
    pub(crate) setup_mysql: Option<ServiceProvider>,
    pub enable_flat_format: bool,
    pub enable_gc: bool,
    /// Render `[query] experimental_native_promql = true` into the server config.
    pub enable_native_promql: bool,
}

#[derive(Clone)]
pub struct Env {
    sqlness_home: PathBuf,
    server_addrs: ServerAddr,
    wal: WalConfig,

    /// The path to the directory that contains the pre-built GreptimeDB binary.
    /// When running in CI, this is expected to be set.
    /// If not set, this runner will build the GreptimeDB binary itself when needed, and set this field by then.
    bins_dir: Arc<Mutex<Option<PathBuf>>>,
    /// The path to the directory that contains the old pre-built GreptimeDB binaries.
    versioned_bins_dirs: Arc<Mutex<HashMap<String, PathBuf>>>,
    /// Pull different versions of GreptimeDB on need.
    pull_version_on_need: bool,
    /// Store address for metasrv metadata
    store_config: StoreConfig,
    /// Extra command line arguments when starting GreptimeDB binaries.
    extra_args: Vec<String>,
    /// Cache for the inferred gRPC argument style per `bins_dir`.
    grpc_arg_style_cache: Arc<Mutex<HashMap<PathBuf, GrpcArgStyle>>>,
    compat_config_stage: Arc<Mutex<CompatConfigStage>>,
}

/// Kills a process unless ownership has been transferred to [`GreptimeDB`].
struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn into_inner(mut self) -> Child {
        self.0.take().unwrap()
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(child) = self.0.as_mut() {
            Env::stop_server(child);
        }
    }
}

/// Compatibility configuration selected for future server renders.
#[derive(Clone, Debug)]
pub(crate) enum CompatConfigStage {
    /// Ordinary and baseline compatibility renders use the template unchanged.
    Baseline,
    /// Old compatibility renders apply this datanode overlay.
    Old(Arc<PreparedDatanodeOverlay>),
    /// Current compatibility renders use the template unchanged.
    Current,
}

#[async_trait]
impl EnvController for Env {
    type DB = GreptimeDB;

    async fn start(&self, mode: &str, id: usize, _config: Option<&Path>) -> Self::DB {
        if self.server_addrs.server_addr.is_some() && id > 0 {
            panic!("Parallel test mode is not supported when server address is already set.");
        }

        unsafe {
            std::env::set_var(
                "SQLNESS_HOME",
                self.sqlness_home.join("copy").display().to_string(),
            );
        }
        match mode {
            "standalone" => self.start_standalone(id).await,
            "distributed" => self.start_distributed(id).await,
            _ => panic!("Unexpected mode: {mode}"),
        }
    }

    /// Stop one [`Database`].
    async fn stop(&self, _mode: &str, mut database: Self::DB) {
        database.stop();
    }
}

impl Env {
    pub fn new(
        data_home: PathBuf,
        server_addrs: ServerAddr,
        wal: WalConfig,
        pull_version_on_need: bool,
        bins_dir: Option<PathBuf>,
        store_config: StoreConfig,
        extra_args: Vec<String>,
    ) -> Self {
        Self {
            sqlness_home: data_home,
            server_addrs,
            wal,
            pull_version_on_need,
            bins_dir: Arc::new(Mutex::new(bins_dir.clone())),
            versioned_bins_dirs: Arc::new(Mutex::new(HashMap::from_iter([(
                "latest".to_string(),
                bins_dir.clone().unwrap_or(util::get_binary_dir("debug")),
            )]))),
            store_config,
            extra_args,
            grpc_arg_style_cache: Arc::new(Mutex::new(HashMap::new())),
            compat_config_stage: Arc::new(Mutex::new(CompatConfigStage::Baseline)),
        }
    }

    /// Selects the old-stage overlay for subsequent compatibility renders.
    pub(crate) fn activate_compat_old(&self, overlay: Arc<PreparedDatanodeOverlay>) {
        *self.compat_config_stage.lock().unwrap() = CompatConfigStage::Old(overlay);
    }

    /// Selects clean current-stage rendering for subsequent compatibility renders.
    pub(crate) fn activate_compat_current(&self) {
        *self.compat_config_stage.lock().unwrap() = CompatConfigStage::Current;
    }

    /// Takes a cheap compatibility-stage snapshot before rendering or spawning.
    pub(crate) fn compat_config_stage(&self) -> CompatConfigStage {
        self.compat_config_stage.lock().unwrap().clone()
    }

    async fn start_standalone(&self, id: usize) -> GreptimeDB {
        println!("Starting standalone instance id: {id}");

        if self.server_addrs.server_addr.is_some() {
            self.connect_db(&self.server_addrs, id).await
        } else {
            self.build_db();
            self.setup_wal();
            let mut db_ctx = GreptimeDBContext::new(self.wal.clone(), self.store_config.clone());

            let server_mode = ServerMode::random_standalone();
            db_ctx.set_server_mode(server_mode.clone(), SERVER_MODE_STANDALONE_IDX);
            let server_addr = server_mode.server_addr().unwrap();
            let server_process = self.start_server(server_mode, &db_ctx, id, true).await;

            let mut greptimedb = self.connect_db(&server_addr, id).await;
            greptimedb.server_processes =
                Some(Arc::new(Mutex::new(vec![server_process.into_inner()])));
            greptimedb.is_standalone = true;
            greptimedb.ctx = db_ctx;

            greptimedb
        }
    }

    async fn start_distributed(&self, id: usize) -> GreptimeDB {
        self.start_distributed_inner(id).await
    }

    /// Internal: start a distributed cluster with flownode.
    async fn start_distributed_inner(&self, id: usize) -> GreptimeDB {
        if self.server_addrs.server_addr.is_some() {
            self.connect_db(&self.server_addrs, id).await
        } else {
            self.build_db();
            self.setup_wal();
            self.setup_etcd();
            self.setup_pg();
            self.setup_mysql().await;
            let mut db_ctx = GreptimeDBContext::new(self.wal.clone(), self.store_config.clone());

            // start a distributed GreptimeDB
            let meta_server_mode = ServerMode::random_metasrv();
            let metasrv_port = match &meta_server_mode {
                ServerMode::Metasrv {
                    rpc_server_addr, ..
                } => rpc_server_addr
                    .split(':')
                    .nth(1)
                    .unwrap()
                    .parse::<u16>()
                    .unwrap(),
                _ => panic!(
                    "metasrv mode not set, maybe running in remote mode which doesn't support restart?"
                ),
            };
            db_ctx.set_server_mode(meta_server_mode.clone(), SERVER_MODE_METASRV_IDX);
            let meta_server = self.start_server(meta_server_mode, &db_ctx, id, true).await;

            let mut datanodes = Vec::with_capacity(DISTRIBUTED_DATANODE_COUNT);
            for i in 0..DISTRIBUTED_DATANODE_COUNT {
                let datanode_mode = ServerMode::random_datanode(metasrv_port, i as u32);
                db_ctx.set_server_mode(datanode_mode.clone(), SERVER_MODE_DATANODE_START_IDX + i);
                let datanode = self.start_server(datanode_mode, &db_ctx, id, true).await;
                datanodes.push(datanode);
            }

            let frontend_mode = ServerMode::random_frontend(metasrv_port);
            let server_addr = frontend_mode.server_addr().unwrap();
            db_ctx.set_server_mode(frontend_mode.clone(), SERVER_MODE_FRONTEND_IDX);
            let frontend = self.start_server(frontend_mode, &db_ctx, id, true).await;

            let flownode_mode = ServerMode::random_flownode(metasrv_port, 0);
            db_ctx.set_server_mode(flownode_mode.clone(), SERVER_MODE_FLOWNODE_IDX);
            let flownode = self.start_server(flownode_mode, &db_ctx, id, true).await;

            let mut greptimedb = self.connect_db(&server_addr, id).await;

            greptimedb.metasrv_process = Some(meta_server.into_inner()).into();
            greptimedb.server_processes = Some(Arc::new(Mutex::new(
                datanodes.into_iter().map(ChildGuard::into_inner).collect(),
            )));
            greptimedb.frontend_process = Some(frontend.into_inner()).into();
            greptimedb.flownode_process = Some(flownode.into_inner()).into();
            greptimedb.is_standalone = false;
            greptimedb.ctx = db_ctx;

            greptimedb
        }
    }

    async fn connect_db(&self, server_addr: &ServerAddr, id: usize) -> GreptimeDB {
        let grpc_server_addr = server_addr.server_addr.as_ref().unwrap();
        let pg_server_addr = server_addr.pg_server_addr.as_ref().unwrap();
        let mysql_server_addr = server_addr.mysql_server_addr.as_ref().unwrap();

        let client =
            MultiProtocolClient::connect(grpc_server_addr, pg_server_addr, mysql_server_addr).await;
        GreptimeDB {
            client: TokioMutex::new(client),
            client_addrs: server_addr.clone(),
            server_processes: None,
            metasrv_process: None.into(),
            frontend_process: None.into(),
            flownode_process: None.into(),
            active_bins_dir: Mutex::new(self.bins_dir.lock().unwrap().clone()),
            ctx: GreptimeDBContext {
                time: 0,
                datanode_id: Default::default(),
                wal: self.wal.clone(),
                store_config: self.store_config.clone(),
                server_modes: Vec::new(),
            },
            is_standalone: false,
            env: self.clone(),
            id,
        }
    }

    fn stop_server(process: &mut Child) {
        let _ = process.kill();
        let _ = process.wait();
    }

    /// Infers which gRPC argument style to use for the binary at `bins_dir`.
    fn infer_grpc_arg_style(&self, bins_dir: &Path) -> GrpcArgStyle {
        let cache_key = bins_dir.to_path_buf();

        // Fast path: already cached.
        {
            let cache = self.grpc_arg_style_cache.lock().unwrap();
            if let Some(style) = cache.get(&cache_key) {
                return *style;
            }
        }

        let version = try_infer_version(bins_dir);
        let style = GrpcArgStyle::for_version(version.as_ref());

        // Insert into cache (may race with another thread, but both detect
        // the same value, so it's harmless).
        {
            let mut cache = self.grpc_arg_style_cache.lock().unwrap();
            cache.entry(cache_key).or_insert(style);
        }

        style
    }

    async fn start_server(
        &self,
        mode: ServerMode,
        db_ctx: &GreptimeDBContext,
        id: usize,
        truncate_log: bool,
    ) -> ChildGuard {
        let bins_dir = self.bins_dir.lock().unwrap().clone().expect(
            "GreptimeDB binary is not available. Please pass in the path to the directory that contains the pre-built GreptimeDB binary. Or you may call `self.build_db()` beforehand.",
        );

        self.start_server_with_bins_dir(mode, db_ctx, id, truncate_log, bins_dir)
            .await
    }

    async fn start_server_with_bins_dir(
        &self,
        mode: ServerMode,
        db_ctx: &GreptimeDBContext,
        id: usize,
        truncate_log: bool,
        bins_dir: PathBuf,
    ) -> ChildGuard {
        let log_file_name = match mode {
            ServerMode::Datanode { node_id, .. } => {
                db_ctx.incr_datanode_id();
                format!("greptime-{}-sqlness-datanode-{}.log", id, node_id)
            }
            ServerMode::Flownode { .. } => format!("greptime-{}-sqlness-flownode.log", id),
            ServerMode::Frontend { .. } => format!("greptime-{}-sqlness-frontend.log", id),
            ServerMode::Metasrv { .. } => format!("greptime-{}-sqlness-metasrv.log", id),
            ServerMode::Standalone { .. } => format!("greptime-{}-sqlness-standalone.log", id),
        };
        let stdout_file_name = self.sqlness_home.join(log_file_name).display().to_string();

        println!("DB instance {id} log file at {stdout_file_name}");

        let stdout_file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(truncate_log)
            .append(!truncate_log)
            .open(&stdout_file_name)
            .unwrap();

        let arg_style = self.infer_grpc_arg_style(&bins_dir);
        let compat_stage = self.compat_config_stage();
        let args = mode.get_args(
            &self.sqlness_home,
            self,
            db_ctx,
            id,
            arg_style,
            &compat_stage,
        );
        let check_ip_addrs = mode.check_addrs();

        for check_ip_addr in &check_ip_addrs {
            if util::check_port(check_ip_addr.parse().unwrap(), Duration::from_secs(1)).await {
                panic!(
                    "Port {check_ip_addr} is already in use, please check and retry.",
                    check_ip_addr = check_ip_addr
                );
            }
        }

        let program = PROGRAM;

        let abs_bins_dir = bins_dir
            .canonicalize()
            .expect("Failed to canonicalize bins_dir");

        let process = Command::new(abs_bins_dir.join(program))
            .current_dir(bins_dir.clone())
            .env("TZ", "UTC")
            .args(args)
            .stdout(stdout_file)
            .spawn()
            .unwrap_or_else(|error| {
                panic!(
                    "Failed to start the DB with subcommand {}, Error: {error}, path: {:?}",
                    mode.name(),
                    bins_dir.join(program)
                );
            });
        let process = ChildGuard::new(process);

        for check_ip_addr in &check_ip_addrs {
            if !util::check_port(check_ip_addr.parse().unwrap(), Duration::from_secs(30)).await {
                panic!(
                    "{} doesn't up in 30 seconds, check {} for more details.",
                    mode.name(),
                    stdout_file_name
                )
            }
        }

        process
    }

    /// stop and restart the server process
    pub(crate) async fn restart_server(&self, db: &GreptimeDB, is_full_restart: bool) {
        let bins_dir = db.active_bins_dir.lock().unwrap().clone().expect(
            "GreptimeDB binary is not available. Please pass in the path to the directory that contains the pre-built GreptimeDB binary. Or you may call `self.build_db()` beforehand.",
        );

        {
            if let Some(server_process) = db.server_processes.clone() {
                let mut server_processes = server_process.lock().unwrap();
                for server_process in server_processes.iter_mut() {
                    Env::stop_server(server_process);
                }
            }

            if is_full_restart {
                if let Some(mut metasrv_process) =
                    db.metasrv_process.lock().expect("poisoned lock").take()
                {
                    Env::stop_server(&mut metasrv_process);
                }
                if let Some(mut frontend_process) =
                    db.frontend_process.lock().expect("poisoned lock").take()
                {
                    Env::stop_server(&mut frontend_process);
                }
            }

            // Stop flownode if present.
            if let Some(mut flownode_process) =
                db.flownode_process.lock().expect("poisoned lock").take()
            {
                Env::stop_server(&mut flownode_process);
            }
        }

        // check if the server is distributed or standalone
        let new_server_processes = if db.is_standalone {
            let server_mode = db
                .ctx
                .get_server_mode(SERVER_MODE_STANDALONE_IDX)
                .cloned()
                .unwrap();
            let server_addr = server_mode.server_addr().unwrap();
            let new_server_process = self
                .start_server_with_bins_dir(server_mode, &db.ctx, db.id, false, bins_dir.clone())
                .await;

            let mut client = db.client.lock().await;
            client
                .reconnect_mysql_client(&server_addr.mysql_server_addr.unwrap())
                .await;
            client
                .reconnect_pg_client(&server_addr.pg_server_addr.unwrap())
                .await;
            vec![new_server_process]
        } else {
            db.ctx.reset_datanode_id();
            let mut new_metasrv = None;
            if is_full_restart {
                let metasrv_mode = db
                    .ctx
                    .get_server_mode(SERVER_MODE_METASRV_IDX)
                    .cloned()
                    .unwrap();
                let metasrv = self
                    .start_server_with_bins_dir(
                        metasrv_mode,
                        &db.ctx,
                        db.id,
                        false,
                        bins_dir.clone(),
                    )
                    .await;
                new_metasrv = Some(metasrv);

                // wait for metasrv to start
                // since it seems older version of db might take longer to complete election
                tokio::time::sleep(Duration::from_secs(5)).await;
            }

            let mut processes = vec![];
            for i in 0..DISTRIBUTED_DATANODE_COUNT {
                let datanode_mode = db
                    .ctx
                    .get_server_mode(SERVER_MODE_DATANODE_START_IDX + i)
                    .cloned()
                    .unwrap();
                let new_server_process = self
                    .start_server_with_bins_dir(
                        datanode_mode,
                        &db.ctx,
                        db.id,
                        false,
                        bins_dir.clone(),
                    )
                    .await;
                processes.push(new_server_process);
            }

            let mut new_frontend = None;
            if is_full_restart {
                let frontend_mode = db
                    .ctx
                    .get_server_mode(SERVER_MODE_FRONTEND_IDX)
                    .cloned()
                    .unwrap();
                let server_addr = frontend_mode.server_addr().unwrap();
                let frontend = self
                    .start_server_with_bins_dir(
                        frontend_mode,
                        &db.ctx,
                        db.id,
                        false,
                        bins_dir.clone(),
                    )
                    .await;

                // Reconnect protocol clients to the new frontend process
                // so that MySQL/Postgres queries use the restarted frontend,
                // not stale connections to the old (killed) process.
                let mut client = db.client.lock().await;
                client
                    .reconnect_mysql_client(server_addr.mysql_server_addr.as_ref().unwrap())
                    .await;
                client
                    .reconnect_pg_client(server_addr.pg_server_addr.as_ref().unwrap())
                    .await;
                new_frontend = Some(frontend);
            }

            // Restart flownode.
            let mut new_flownode = None;
            if let Some(flownode_mode) = db.ctx.get_server_mode(SERVER_MODE_FLOWNODE_IDX).cloned() {
                let flownode = self
                    .start_server_with_bins_dir(
                        flownode_mode,
                        &db.ctx,
                        db.id,
                        false,
                        bins_dir.clone(),
                    )
                    .await;
                new_flownode = Some(flownode);
            }

            if let Some(metasrv) = new_metasrv {
                let mut metasrv_process = db.metasrv_process.lock().expect("lock poisoned");
                metasrv_process.replace(metasrv.into_inner());
            }
            if let Some(frontend) = new_frontend {
                let mut frontend_process = db.frontend_process.lock().expect("lock poisoned");
                frontend_process.replace(frontend.into_inner());
            }
            if let Some(flownode) = new_flownode {
                let mut flownode_process = db.flownode_process.lock().expect("lock poisoned");
                flownode_process.replace(flownode.into_inner());
            }

            processes
        };

        if let Some(server_processes) = db.server_processes.clone() {
            let mut server_processes = server_processes.lock().unwrap();
            *server_processes = new_server_processes
                .into_iter()
                .map(ChildGuard::into_inner)
                .collect();
        }
    }

    /// Setup kafka wal cluster if needed. The counterpart is in [GreptimeDB::stop].
    fn setup_wal(&self) {
        if matches!(self.wal, WalConfig::Kafka { needs_kafka_cluster, .. } if needs_kafka_cluster) {
            util::setup_wal();
        }
    }

    /// Setup etcd if needed.
    fn setup_etcd(&self) {
        if self.store_config.setup_etcd {
            let client_ports = self
                .store_config
                .store_addrs
                .iter()
                .map(|s| s.split(':').nth(1).unwrap().parse::<u16>().unwrap())
                .collect::<Vec<_>>();
            util::setup_etcd(client_ports, None, None);
        }
    }

    /// Setup PostgreSql if needed.
    fn setup_pg(&self) {
        if matches!(self.store_config.setup_pg, Some(ServiceProvider::Create)) {
            let client_ports = self
                .store_config
                .store_addrs
                .iter()
                .map(|s| s.split(':').nth(1).unwrap().parse::<u16>().unwrap())
                .collect::<Vec<_>>();
            let client_port = client_ports.first().unwrap_or(&5432);
            util::setup_pg(*client_port, None);
        }
    }

    /// Setup MySql if needed.
    async fn setup_mysql(&self) {
        if matches!(self.store_config.setup_mysql, Some(ServiceProvider::Create)) {
            let client_ports = self
                .store_config
                .store_addrs
                .iter()
                .map(|s| s.split(':').nth(1).unwrap().parse::<u16>().unwrap())
                .collect::<Vec<_>>();
            let client_port = client_ports.first().unwrap_or(&3306);
            util::setup_mysql(*client_port, None);

            // Docker of MySQL starts slowly, so we need to wait for a while
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    }

    /// Build the DB with `cargo build --bin greptime`
    fn build_db(&self) {
        let mut bins_dir = self.bins_dir.lock().unwrap();
        if bins_dir.is_some() {
            return;
        }

        println!("Going to build the DB...");
        let output = Command::new("cargo")
            .current_dir(util::get_workspace_root())
            .args([
                "build",
                "--bin",
                "greptime",
                "--features",
                "pg_kvbackend,mysql_kvbackend,ai_functions",
            ])
            .output()
            .expect("Failed to start GreptimeDB");
        if !output.status.success() {
            println!("Failed to build GreptimeDB, {}", output.status);
            println!("Cargo build stdout:");
            io::stdout().write_all(&output.stdout).unwrap();
            println!("Cargo build stderr:");
            io::stderr().write_all(&output.stderr).unwrap();
            panic!();
        }

        bins_dir.replace(util::get_binary_dir("debug"));
    }

    pub(crate) fn extra_args(&self) -> &Vec<String> {
        &self.extra_args
    }

    /// Start a distributed GreptimeDB cluster. Exposed for compat runner.
    pub(crate) async fn compat_start_distributed(&self, id: usize) -> GreptimeDB {
        self.start_distributed(id).await
    }

    /// Start a standalone GreptimeDB instance. Exposed for compat runner.
    pub(crate) async fn compat_start_standalone(&self, id: usize) -> GreptimeDB {
        self.start_standalone(id).await
    }

    /// Restart a compatibility instance with a new binary directory.
    pub(crate) async fn compat_restart(&self, db: &GreptimeDB, bins_dir: PathBuf) {
        *db.active_bins_dir.lock().unwrap() = Some(bins_dir);
        self.restart_server(db, true).await;
        self.wait_query_ready(db).await;
    }

    /// Wait for the query endpoint to become ready after restart.
    async fn wait_query_ready(&self, db: &GreptimeDB) {
        let server_mode_idx = if db.is_standalone {
            SERVER_MODE_STANDALONE_IDX
        } else {
            SERVER_MODE_FRONTEND_IDX
        };
        let server_mode = db.ctx.get_server_mode(server_mode_idx).cloned().unwrap();
        if let Some(addr) = server_mode.check_addrs().first() {
            println!("Waiting for query endpoint readiness at {addr}...");
            crate::util::retry_with_backoff(
                || async {
                    let mut client = db.client.lock().await;
                    match client.grpc_query("SELECT 1").await {
                        Ok(_) => Ok(()),
                        Err(e) => Err(format!("Query endpoint not ready: {e}")),
                    }
                },
                10,
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap_or_else(|e| panic!("Query endpoint failed to become ready: {e}"));
        }
    }
}

pub struct GreptimeDB {
    server_processes: Option<Arc<Mutex<Vec<Child>>>>,
    metasrv_process: Mutex<Option<Child>>,
    frontend_process: Mutex<Option<Child>>,
    flownode_process: Mutex<Option<Child>>,
    client: TokioMutex<MultiProtocolClient>,
    client_addrs: ServerAddr,
    active_bins_dir: Mutex<Option<PathBuf>>,
    ctx: GreptimeDBContext,
    is_standalone: bool,
    env: Env,
    id: usize,
}

impl GreptimeDB {
    async fn postgres_query(&self, _ctx: QueryContext, query: String) -> Box<dyn Display> {
        let mut client = self.client.lock().await;

        match client.postgres_query(&query).await {
            Ok(rows) => Box::new(PostgresqlFormatter::from(rows)),
            Err(e) => Box::new(e),
        }
    }

    async fn postgres_extended_query(&self, _ctx: QueryContext, query: String) -> Box<dyn Display> {
        let mut client = self.client.lock().await;

        match client.postgres_extended_query(&query).await {
            Ok(res) => Box::new(PostgresExtendedFormatter::from(res)),
            Err(e) => Box::new(e),
        }
    }

    async fn mysql_query(&self, _ctx: QueryContext, query: String) -> Box<dyn Display> {
        let mut client = self.client.lock().await;

        match client.mysql_query(&query).await {
            Ok(res) => Box::new(MysqlFormatter::from(res)),
            Err(e) => Box::new(e),
        }
    }

    async fn grpc_query(&self, _ctx: QueryContext, query: String) -> Box<dyn Display> {
        let mut client = self.client.lock().await;

        match client.grpc_query(&query).await {
            Ok(rows) => Box::new(OutputFormatter::from(rows)),
            Err(e) => Box::new(ErrorFormatter::from(e)),
        }
    }

    /// Handle `QueryContext` directives for compat statement execution.
    ///
    /// Inspects `QueryContext` keys set by sqlness interceptors:
    /// - `restart`: restarts the server (datanode-only) if not using external address.
    /// - `version`: switches to the specified binary version and performs a full restart.
    ///
    /// This does **not** execute queries itself; it only prepares the server state.
    /// Used by the compat runner.
    pub(crate) async fn compat_prepare_query_context(&self, ctx: &QueryContext) {
        if ctx.context.contains_key("restart") && self.env.server_addrs.server_addr.is_none() {
            self.env.restart_server(self, false).await;
        } else if let Some(version) = ctx.context.get("version") {
            let version_bin_dir = self
                .env
                .versioned_bins_dirs
                .lock()
                .expect("lock poison")
                .get(version.as_str())
                .cloned();

            match version_bin_dir {
                Some(path) if path.join(PROGRAM).is_file() => {
                    *self.active_bins_dir.lock().unwrap() = Some(path);
                }
                _ => {
                    maybe_pull_binary(version, self.env.pull_version_on_need).await;
                    let root = get_workspace_root();
                    let new_path = PathBuf::from_iter([&root, version]);
                    *self.active_bins_dir.lock().unwrap() = Some(new_path);
                }
            }

            self.env.restart_server(self, true).await;
            // sleep for a while to wait for the server to fully boot up
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    pub(crate) async fn compat_query(
        &self,
        query: &str,
        ctx: &QueryContext,
    ) -> Result<String, String> {
        let mut client = self.client.lock().await;

        // Handle protocol switching
        if let Some(protocol) = ctx.context.get(PROTOCOL_KEY) {
            if protocol == MYSQL {
                return match client.mysql_query(query).await {
                    Ok(res) => Ok(crate::formatter::MysqlFormatter::from(res).to_string()),
                    Err(e) => Err(e),
                };
            } else if protocol == POSTGRES_EXTENDED {
                return match client.postgres_extended_query(query).await {
                    Ok(res) => Ok(PostgresExtendedFormatter::from(res).to_string()),
                    Err(e) => Err(e),
                };
            } else {
                // postgres
                return match client.postgres_query(query).await {
                    Ok(rows) => Ok(crate::formatter::PostgresqlFormatter::from(rows).to_string()),
                    Err(e) => Err(e),
                };
            }
        }

        // Default: gRPC
        match client.grpc_query(query).await {
            Ok(output) => Ok(OutputFormatter::from(output).to_string()),
            Err(e) => {
                let status_code = e.status_code();
                let root_cause = e.output_msg();
                Err(format!(
                    "Error: {}({status_code}), {root_cause}",
                    status_code as u32
                ))
            }
        }
    }
}

#[async_trait]
impl Database for GreptimeDB {
    async fn before_case(&self) {
        let mut client = self.client.lock().await;
        *client = MultiProtocolClient::connect(
            self.client_addrs.server_addr.as_ref().unwrap(),
            self.client_addrs.pg_server_addr.as_ref().unwrap(),
            self.client_addrs.mysql_server_addr.as_ref().unwrap(),
        )
        .await;
    }

    async fn query(&self, ctx: QueryContext, query: String) -> Box<dyn Display> {
        if ctx.context.contains_key("restart") && self.env.server_addrs.server_addr.is_none() {
            self.env.restart_server(self, false).await;
        } else if let Some(version) = ctx.context.get("version") {
            let version_bin_dir = self
                .env
                .versioned_bins_dirs
                .lock()
                .expect("lock poison")
                .get(version.as_str())
                .cloned();

            match version_bin_dir {
                Some(path) if path.join(PROGRAM).is_file() => {
                    // use version in versioned_bins_dirs
                    *self.active_bins_dir.lock().unwrap() = Some(path);
                }
                _ => {
                    // use version in dir files
                    maybe_pull_binary(version, self.env.pull_version_on_need).await;
                    let root = get_workspace_root();
                    let new_path = PathBuf::from_iter([&root, version]);
                    *self.active_bins_dir.lock().unwrap() = Some(new_path);
                }
            }

            self.env.restart_server(self, true).await;
            // sleep for a while to wait for the server to fully boot up
            tokio::time::sleep(Duration::from_secs(5)).await;
        }

        if let Some(protocol) = ctx.context.get(PROTOCOL_KEY) {
            if protocol == MYSQL {
                self.mysql_query(ctx, query).await
            } else if protocol == POSTGRES_EXTENDED {
                self.postgres_extended_query(ctx, query).await
            } else {
                self.postgres_query(ctx, query).await
            }
        } else {
            self.grpc_query(ctx, query).await
        }
    }
}

impl GreptimeDB {
    fn stop(&mut self) {
        if let Some(server_processes) = self.server_processes.clone() {
            let mut server_processes = server_processes.lock().unwrap();
            for mut server_process in server_processes.drain(..) {
                Env::stop_server(&mut server_process);
                println!(
                    "Standalone or Datanode (pid = {}) is stopped",
                    server_process.id()
                );
            }
        }
        if let Some(mut metasrv) = self
            .metasrv_process
            .lock()
            .expect("someone else panic when holding lock")
            .take()
        {
            Env::stop_server(&mut metasrv);
            println!("Metasrv (pid = {}) is stopped", metasrv.id());
        }
        if let Some(mut frontend) = self
            .frontend_process
            .lock()
            .expect("someone else panic when holding lock")
            .take()
        {
            Env::stop_server(&mut frontend);
            println!("Frontend (pid = {}) is stopped", frontend.id());
        }
        if let Some(mut flownode) = self
            .flownode_process
            .lock()
            .expect("someone else panic when holding lock")
            .take()
        {
            Env::stop_server(&mut flownode);
            println!("Flownode (pid = {}) is stopped", flownode.id());
        }
        if matches!(self.ctx.wal, WalConfig::Kafka { needs_kafka_cluster, .. } if needs_kafka_cluster)
        {
            util::teardown_wal();
        }
    }

    /// Stop all processes managed by this GreptimeDB. Exposed for compat runner.
    pub(crate) fn compat_stop(&mut self) {
        self.stop();
    }
}

impl Drop for GreptimeDB {
    fn drop(&mut self) {
        if self.env.server_addrs.server_addr.is_none() {
            self.stop();
        }
    }
}

pub struct GreptimeDBContext {
    /// Start time in millisecond
    time: i64,
    datanode_id: AtomicU32,
    wal: WalConfig,
    store_config: StoreConfig,
    server_modes: Vec<ServerMode>,
}

impl GreptimeDBContext {
    pub fn new(wal: WalConfig, store_config: StoreConfig) -> Self {
        Self {
            time: common_time::util::current_time_millis(),
            datanode_id: AtomicU32::new(0),
            wal,
            store_config,
            server_modes: Vec::new(),
        }
    }

    pub(crate) fn time(&self) -> i64 {
        self.time
    }

    pub fn is_raft_engine(&self) -> bool {
        matches!(self.wal, WalConfig::RaftEngine)
    }

    pub fn kafka_wal_broker_endpoints(&self) -> String {
        match &self.wal {
            WalConfig::RaftEngine => String::new(),
            WalConfig::Kafka {
                broker_endpoints, ..
            } => serde_json::to_string(&broker_endpoints).unwrap(),
        }
    }

    fn incr_datanode_id(&self) {
        let _ = self.datanode_id.fetch_add(1, Ordering::Relaxed);
    }

    fn reset_datanode_id(&self) {
        self.datanode_id.store(0, Ordering::Relaxed);
    }

    pub(crate) fn store_config(&self) -> StoreConfig {
        self.store_config.clone()
    }

    fn set_server_mode(&mut self, mode: ServerMode, idx: usize) {
        if idx >= self.server_modes.len() {
            self.server_modes.resize(idx + 1, mode.clone());
        }
        self.server_modes[idx] = mode;
    }

    fn get_server_mode(&self, idx: usize) -> Option<&ServerMode> {
        self.server_modes.get(idx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cmd::bare::ServerAddr;
    use crate::cmd::datanode_overlay::{DatanodeOverlay, DatanodeProtectionPolicy};

    fn test_env(temp_dir: &Path) -> Env {
        Env::new(
            temp_dir.to_path_buf(),
            ServerAddr::default(),
            WalConfig::RaftEngine,
            false,
            None,
            StoreConfig {
                store_addrs: vec![],
                setup_etcd: false,
                setup_pg: None,
                setup_mysql: None,
                enable_flat_format: false,
                enable_gc: false,
                enable_native_promql: false,
            },
            vec![],
        )
    }

    #[test]
    fn compat_config_stage_is_shared_by_env_clones_and_transitions_cleanly() {
        let temp_dir = tempfile::tempdir().unwrap();
        std::fs::write(temp_dir.path().join("overlay.toml"), "value = 1").unwrap();
        let overlay = DatanodeOverlay::load(temp_dir.path(), Path::new("overlay.toml"))
            .unwrap()
            .prepare(&DatanodeProtectionPolicy::for_wal(&WalConfig::RaftEngine))
            .unwrap();
        let env = test_env(temp_dir.path());
        let clone = env.clone();

        assert!(matches!(
            clone.compat_config_stage(),
            CompatConfigStage::Baseline
        ));
        env.activate_compat_old(Arc::new(overlay));
        assert!(matches!(
            clone.compat_config_stage(),
            CompatConfigStage::Old(_)
        ));
        clone.activate_compat_current();
        assert!(matches!(
            env.compat_config_stage(),
            CompatConfigStage::Current
        ));
    }

    #[cfg(unix)]
    #[test]
    fn child_guard_kills_untransferred_processes() {
        let child = std::process::Command::new("sleep")
            .arg("60")
            .spawn()
            .unwrap();
        let pid = child.id().to_string();

        drop(ChildGuard::new(child));

        assert!(
            !std::process::Command::new("kill")
                .args(["-0", &pid])
                .status()
                .unwrap()
                .success()
        );
    }

    #[cfg(unix)]
    #[test]
    fn child_guard_kills_process_on_forced_unwind() {
        let child = std::process::Command::new("sleep")
            .arg("60")
            .spawn()
            .unwrap();
        let pid = child.id().to_string();

        let unwind = std::panic::catch_unwind(|| {
            let _guard = ChildGuard::new(child);
            panic!("forced startup unwind");
        });

        assert!(unwind.is_err());
        assert!(
            !std::process::Command::new("kill")
                .args(["-0", &pid])
                .status()
                .unwrap()
                .success()
        );
    }
}
