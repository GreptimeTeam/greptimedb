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

pub mod builder;

use std::fmt::{self, Display};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use api::v1::meta::{HeartbeatConfig, Role};
use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder};
use clap::ValueEnum;
use common_base::Plugins;
use common_base::readable_size::ReadableSize;
use common_base::secrets::SecretString;
use common_catalog::consts::{MAX_USER_TABLE_ID, MIN_USER_TABLE_ID};
use common_config::{Configurable, DEFAULT_DATA_HOME};
use common_event_recorder::EventRecorderOptions;
use common_greptimedb_telemetry::GreptimeDBTelemetryTask;
use common_meta::affinity::{AffinityFallback, AffinityRef, AffinityResolverRef};
use common_meta::cache_invalidator::CacheInvalidatorRef;
use common_meta::ddl::allocator::resource_id::ResourceIdAllocatorRef;
use common_meta::ddl_manager::DdlManagerRef;
use common_meta::distributed_time_constants::{
    self, BASE_HEARTBEAT_INTERVAL, default_distributed_time_constants, frontend_heartbeat_interval,
};
use common_meta::dropped_table_gc::DroppedTableGcRef;
use common_meta::election::LeaderChangeMessage;
pub use common_meta::election::{ElectionRef, MetasrvNodeInfo};
use common_meta::key::TableMetadataManagerRef;
use common_meta::key::runtime_switch::RuntimeSwitchManagerRef;
use common_meta::kv_backend::{KvBackendRef, ResettableKvBackend, ResettableKvBackendRef};
use common_meta::leadership_notifier::{
    LeadershipChangeNotifier, LeadershipChangeNotifierCustomizerRef,
};
use common_meta::node_expiry_listener::NodeExpiryListener;
use common_meta::peer::{Peer, PeerDiscoveryRef};
use common_meta::reconciliation::manager::ReconciliationManagerRef;
use common_meta::region_keeper::MemoryRegionKeeperRef;
use common_meta::region_registry::LeaderRegionRegistryRef;
use common_meta::sequence::{Sequence, SequenceBuilder};
use common_meta::stats::topic::TopicStatsRegistryRef;
use common_meta::wal_provider::WalProviderRef;
use common_options::datanode::DatanodeClientOptions;
use common_options::memory::MemoryOptions;
use common_procedure::ProcedureManagerRef;
use common_procedure::options::ProcedureConfig;
use common_stat::ResourceStatRef;
use common_telemetry::logging::{LoggingOptions, TracingOptions};
use common_telemetry::{error, info, warn};
use common_time::util::DefaultSystemTimer;
use common_wal::config::MetasrvWalConfig;
use serde::{Deserialize, Serialize};
use servers::grpc::GrpcOptions;
use servers::http::HttpOptions;
use servers::tls::TlsOption;
#[cfg(any(feature = "mysql_kvbackend", feature = "pg_kvbackend"))]
use snafu::ensure;
use snafu::{OptionExt, ResultExt};
use store_api::storage::RegionId;
use tokio::sync::broadcast::Receiver;
use tokio::sync::broadcast::error::RecvError;

use crate::cluster::MetaPeerClientRef;
use crate::discovery;
use crate::discovery::node_info::NodeInfoAccessor;
#[cfg(any(feature = "mysql_kvbackend", feature = "pg_kvbackend"))]
use crate::error::InvalidArgumentsSnafu;
use crate::error::{
    self, InitMetadataSnafu, KvBackendSnafu, Result, StartProcedureManagerSnafu,
    StartTelemetryTaskSnafu, StopProcedureManagerSnafu,
};
use crate::failure_detector::PhiAccrualFailureDetectorOptions;
use crate::gc::{GcSchedulerOptions, GcTickerRef};
use crate::handler::{HeartbeatHandlerGroupBuilder, HeartbeatHandlerGroupRef};
use crate::node_scheduling::NodeSchedulingManagerRef;
use crate::procedure::ProcedureManagerListenerAdapter;
use crate::procedure::drain_datanode::manager::DrainDatanodeManagerRef;
use crate::procedure::region_migration::manager::RegionMigrationManagerRef;
use crate::procedure::repartition::gc_requirement::RepartitionGcRequirementManagerRef;
use crate::procedure::wal_prune::manager::WalPruneTickerRef;
use crate::pubsub::{PublisherRef, SubscriptionManagerRef};
use crate::region::flush_trigger::RegionFlushTickerRef;
use crate::region::supervisor::RegionSupervisorTickerRef;
use crate::selector::{RegionStatAwareSelector, Selector, SelectorType};
use crate::service::mailbox::MailboxRef;
use crate::service::store::cached_kv::LeaderCachedKvBackend;
use crate::state::{StateRef, become_follower, become_leader};
use crate::utils::database::DatabaseOperatorRef;

pub const TABLE_ID_SEQ: &str = "table_id";
pub const FLOW_ID_SEQ: &str = "flow_id";
pub const METASRV_DATA_DIR: &str = "metasrv";

/// Builds the table ID sequence shared by standalone, metasrv, and the integration harness.
///
/// The sequence allocates IDs in `[MIN_USER_TABLE_ID, MAX_USER_TABLE_ID]`.
pub fn table_id_sequence(kv_backend: KvBackendRef) -> Sequence {
    SequenceBuilder::new(TABLE_ID_SEQ, kv_backend)
        .initial(u64::from(MIN_USER_TABLE_ID))
        .max(u64::from(MAX_USER_TABLE_ID) + 1)
        .step(10)
        .build()
}

// The datastores that implements metadata kvbackend.
#[derive(Clone, Debug, PartialEq, Serialize, Default, Deserialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum BackendImpl {
    // Etcd as metadata storage.
    #[default]
    EtcdStore,
    // In memory metadata storage - mostly used for testing.
    MemoryStore,
    #[cfg(feature = "pg_kvbackend")]
    // Postgres as metadata storage.
    PostgresStore,
    #[cfg(feature = "mysql_kvbackend")]
    // MySql as metadata storage.
    MysqlStore,
}

/// Configuration options for the stats persistence.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StatsPersistenceOptions {
    /// TTL for the stats table that will be used to store the stats.
    #[serde(with = "humantime_serde")]
    pub ttl: Duration,
    /// The interval to persist the stats.
    #[serde(with = "humantime_serde")]
    pub interval: Duration,
}

impl Default for StatsPersistenceOptions {
    fn default() -> Self {
        Self {
            ttl: Duration::ZERO,
            interval: Duration::from_secs(10 * 60),
        }
    }
}

/// Heartbeat configuration for a single node type.
#[derive(Clone, PartialEq, Serialize, Deserialize, Debug)]
#[serde(default)]
pub struct HeartbeatOptions {
    /// Heartbeat interval.
    #[serde(with = "humantime_serde")]
    pub interval: Duration,
    /// Retry interval when heartbeat connection fails.
    #[serde(with = "humantime_serde")]
    pub retry_interval: Duration,
}

impl Default for HeartbeatOptions {
    fn default() -> Self {
        Self {
            interval: BASE_HEARTBEAT_INTERVAL,
            retry_interval: BASE_HEARTBEAT_INTERVAL,
        }
    }
}

impl HeartbeatOptions {
    pub fn datanode_from(base_interval: Duration) -> Self {
        Self {
            interval: base_interval,
            retry_interval: base_interval,
        }
    }

    pub fn frontend_from(base_interval: Duration) -> Self {
        Self {
            interval: frontend_heartbeat_interval(base_interval),
            retry_interval: base_interval,
        }
    }

    pub fn flownode_from(base_interval: Duration) -> Self {
        Self {
            interval: base_interval,
            retry_interval: base_interval,
        }
    }
}

impl From<HeartbeatOptions> for HeartbeatConfig {
    fn from(opts: HeartbeatOptions) -> Self {
        Self {
            heartbeat_interval_ms: opts.interval.as_millis() as u64,
            retry_interval_ms: opts.retry_interval.as_millis() as u64,
            gc_enabled: false,
        }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Debug)]
#[serde(default)]
pub struct BackendClientOptions {
    #[serde(with = "humantime_serde")]
    pub keep_alive_timeout: Duration,
    #[serde(with = "humantime_serde")]
    pub keep_alive_interval: Duration,
    #[serde(with = "humantime_serde")]
    pub connect_timeout: Duration,
}

impl Default for BackendClientOptions {
    fn default() -> Self {
        Self {
            keep_alive_interval: Duration::from_secs(10),
            keep_alive_timeout: Duration::from_secs(3),
            connect_timeout: Duration::from_secs(3),
        }
    }
}

/// Largest accepted value for [`MysqlPoolOptions::max_connections`] and
/// [`PostgresPoolOptions::max_size`].
///
/// sqlx and deadpool allocate the storage for the maximum number of pool slots when the
/// pool is created, so a larger value fails inside the library at startup instead of as a
/// configuration error.
#[cfg(any(feature = "mysql_kvbackend", feature = "pg_kvbackend"))]
pub const MAX_POOL_CONNECTIONS: u32 = 65_535;

/// Connection pool options for the MySQL metadata backend.
///
/// Metasrv opens one pool for metadata and one for leader election, and both
/// apply these options. The defaults are the sqlx pool defaults.
#[cfg(feature = "mysql_kvbackend")]
#[derive(Clone, PartialEq, Serialize, Deserialize, Debug)]
#[serde(default)]
pub struct MysqlPoolOptions {
    /// The maximum number of connections a pool maintains.
    ///
    /// It must not exceed [`MAX_POOL_CONNECTIONS`].
    pub max_connections: u32,
    /// The minimum number of connections a pool keeps open.
    ///
    /// It must not exceed `max_connections`.
    pub min_connections: u32,
    /// The maximum time to wait for a connection from the pool.
    ///
    /// `0s` is rejected: sqlx has no unlimited acquire, and a zero budget fails the first
    /// connection at startup.
    #[serde(with = "humantime_serde")]
    pub acquire_timeout: Duration,
    /// The maximum time an idle connection stays in the pool before it is closed.
    ///
    /// Set to `0s` to keep idle connections until `max_lifetime` retires them.
    #[serde(with = "humantime_serde")]
    pub idle_timeout: Duration,
    /// The maximum lifetime of a connection. An expired connection is closed when
    /// it returns to the pool.
    ///
    /// Set to `0s` to keep connections until `idle_timeout` closes them.
    #[serde(with = "humantime_serde")]
    pub max_lifetime: Duration,
    /// Whether to ping a connection before the pool hands it out.
    pub test_before_acquire: bool,
}

#[cfg(feature = "mysql_kvbackend")]
impl Default for MysqlPoolOptions {
    fn default() -> Self {
        Self {
            max_connections: 10,
            min_connections: 0,
            acquire_timeout: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(10 * 60),
            max_lifetime: Duration::from_secs(30 * 60),
            test_before_acquire: true,
        }
    }
}

/// Connection pool options for the PostgreSQL metadata backend.
///
/// Metasrv opens one pool for metadata and one for leader election, and both
/// apply these options. The defaults are the deadpool-postgres pool defaults.
#[cfg(feature = "pg_kvbackend")]
#[derive(Clone, PartialEq, Serialize, Deserialize, Debug)]
#[serde(default)]
pub struct PostgresPoolOptions {
    /// The maximum number of connections a pool maintains.
    ///
    /// Defaults to the number of physical CPU cores × 4. It must not exceed
    /// [`MAX_POOL_CONNECTIONS`].
    pub max_size: usize,
    /// The maximum time to wait for a free slot in the pool.
    ///
    /// Checking or creating the connection afterwards is bounded by `recycle_timeout` and
    /// `create_timeout`. Set to `0s` for no timeout.
    #[serde(with = "humantime_serde")]
    pub wait_timeout: Duration,
    /// The maximum time to create a new connection.
    ///
    /// Set to `0s` for no timeout.
    #[serde(with = "humantime_serde")]
    pub create_timeout: Duration,
    /// The maximum time to check a connection before the pool hands it out.
    ///
    /// Set to `0s` for no timeout.
    #[serde(with = "humantime_serde")]
    pub recycle_timeout: Duration,
}

#[cfg(feature = "pg_kvbackend")]
impl Default for PostgresPoolOptions {
    fn default() -> Self {
        Self {
            // Follows deadpool's default so that existing deployments keep the same pool size.
            max_size: deadpool_postgres::PoolConfig::default().max_size,
            wait_timeout: Duration::ZERO,
            create_timeout: Duration::ZERO,
            recycle_timeout: Duration::ZERO,
        }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct MetasrvOptions {
    /// The address the server listens on.
    #[deprecated(note = "Use grpc.bind_addr instead")]
    pub bind_addr: String,
    /// The address the server advertises to the clients.
    #[deprecated(note = "Use grpc.server_addr instead")]
    pub server_addr: String,
    /// The address of the store, e.g., etcd.
    #[serde(serialize_with = "serialize_store_addrs")]
    pub store_addrs: Vec<String>,
    /// TLS configuration for kv store backend (PostgreSQL/MySQL)
    /// Only applicable when using PostgreSQL or MySQL as the metadata store
    #[serde(default)]
    pub backend_tls: Option<TlsOption>,
    /// The backend client options.
    /// Currently, only applicable when using etcd as the metadata store.
    #[serde(default)]
    pub backend_client: BackendClientOptions,
    /// The connection pool options for the MySQL metadata backend.
    ///
    /// `None` uses the defaults. Configuring it with another `backend` is
    /// rejected by [`MetasrvOptions::validate`].
    #[cfg(feature = "mysql_kvbackend")]
    pub mysql_pool: Option<MysqlPoolOptions>,
    /// The connection pool options for the PostgreSQL metadata backend.
    ///
    /// `None` uses the defaults. Configuring it with another `backend` is
    /// rejected by [`MetasrvOptions::validate`].
    #[cfg(feature = "pg_kvbackend")]
    pub postgres_pool: Option<PostgresPoolOptions>,
    /// The type of selector.
    pub selector: SelectorType,
    /// Whether to enable region failover.
    pub enable_region_failover: bool,
    /// The base heartbeat interval.
    ///
    /// This value is used to calculate the distributed time constants for components.
    /// e.g., the region lease time is `heartbeat_interval * 3 + Duration::from_secs(1)`.
    #[serde(with = "humantime_serde")]
    pub heartbeat_interval: Duration,
    /// The delay before starting region failure detection.
    /// This delay helps prevent Metasrv from triggering unnecessary region failovers before all Datanodes are fully started.
    /// Especially useful when the cluster is not deployed with GreptimeDB Operator and maintenance mode is not enabled.
    #[serde(with = "humantime_serde")]
    pub region_failure_detector_initialization_delay: Duration,
    /// Whether to allow region failover on local WAL.
    ///
    /// If it's true, the region failover will be allowed even if the local WAL is used.
    /// Note that this option is not recommended to be set to true, because it may lead to data loss during failover.
    pub allow_region_failover_on_local_wal: bool,
    pub grpc: GrpcOptions,
    /// The HTTP server options.
    pub http: HttpOptions,
    /// Provider for admin authentication. Inline credentials are redacted on serialization.
    #[serde(serialize_with = "auth::serialize_user_provider_option")]
    pub user_provider: Option<SecretString>,
    /// The logging options.
    pub logging: LoggingOptions,
    /// The procedure options.
    pub procedure: ProcedureConfig,
    /// The failure detector options.
    pub failure_detector: PhiAccrualFailureDetectorOptions,
    /// The datanode options.
    pub datanode: DatanodeClientOptions,
    /// Whether to enable telemetry.
    pub enable_telemetry: bool,
    /// The data home directory.
    pub data_home: String,
    /// The WAL options.
    pub wal: MetasrvWalConfig,
    /// The store key prefix. If it is not empty, all keys in the store will be prefixed with it.
    /// This is useful when multiple metasrv clusters share the same store.
    pub store_key_prefix: String,
    /// The max operations per txn
    ///
    /// This value is usually limited by which store is used for the `KvBackend`.
    /// For example, if using etcd, this value should ensure that it is less than
    /// or equal to the `--max-txn-ops` option value of etcd.
    ///
    /// TODO(jeremy): Currently, this option only affects the etcd store, but it may
    /// also affect other stores in the future. In other words, each store needs to
    /// limit the number of operations in a txn because an infinitely large txn could
    /// potentially block other operations.
    pub max_txn_ops: usize,
    /// The factor that determines how often statistics should be flushed,
    /// based on the number of received heartbeats. When the number of heartbeats
    /// reaches this factor, a flush operation is triggered.
    pub flush_stats_factor: usize,
    /// The tracing options.
    pub tracing: TracingOptions,
    /// The memory options.
    pub memory: MemoryOptions,
    /// The datastore for kv metadata.
    pub backend: BackendImpl,
    #[cfg(any(feature = "pg_kvbackend", feature = "mysql_kvbackend"))]
    /// Table name of rds kv backend.
    pub meta_table_name: String,
    #[cfg(feature = "pg_kvbackend")]
    /// Lock id for meta kv election. Only effect when using pg_kvbackend.
    pub meta_election_lock_id: u64,
    #[cfg(feature = "pg_kvbackend")]
    /// Optional PostgreSQL schema for metadata table (defaults to current search_path if empty).
    pub meta_schema_name: Option<String>,
    #[cfg(feature = "pg_kvbackend")]
    /// Automatically create PostgreSQL schema if it doesn't exist (default: true).
    pub auto_create_schema: bool,
    #[serde(with = "humantime_serde")]
    pub node_max_idle_time: Duration,
    /// The event recorder options.
    pub event_recorder: EventRecorderOptions,
    /// The stats persistence options.
    pub stats_persistence: StatsPersistenceOptions,
    /// The GC scheduler options.
    pub gc: GcSchedulerOptions,
}

impl fmt::Debug for MetasrvOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug_struct = f.debug_struct("MetasrvOptions");
        debug_struct
            .field("store_addrs", &sanitize_store_addrs(&self.store_addrs))
            .field("backend_tls", &self.backend_tls)
            .field("selector", &self.selector)
            .field("enable_region_failover", &self.enable_region_failover)
            .field(
                "allow_region_failover_on_local_wal",
                &self.allow_region_failover_on_local_wal,
            )
            .field("grpc", &self.grpc)
            .field("http", &self.http)
            .field("user_provider", &self.user_provider)
            .field("logging", &self.logging)
            .field("procedure", &self.procedure)
            .field("failure_detector", &self.failure_detector)
            .field("datanode", &self.datanode)
            .field("enable_telemetry", &self.enable_telemetry)
            .field("data_home", &self.data_home)
            .field("wal", &self.wal)
            .field("store_key_prefix", &self.store_key_prefix)
            .field("max_txn_ops", &self.max_txn_ops)
            .field("flush_stats_factor", &self.flush_stats_factor)
            .field("tracing", &self.tracing)
            .field("backend", &self.backend)
            .field("event_recorder", &self.event_recorder)
            .field("stats_persistence", &self.stats_persistence)
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field("backend_client", &self.backend_client);

        #[cfg(feature = "mysql_kvbackend")]
        debug_struct.field("mysql_pool", &self.mysql_pool);
        #[cfg(feature = "pg_kvbackend")]
        debug_struct.field("postgres_pool", &self.postgres_pool);

        #[cfg(any(feature = "pg_kvbackend", feature = "mysql_kvbackend"))]
        debug_struct.field("meta_table_name", &self.meta_table_name);

        #[cfg(feature = "pg_kvbackend")]
        debug_struct.field("meta_election_lock_id", &self.meta_election_lock_id);
        #[cfg(feature = "pg_kvbackend")]
        debug_struct.field("meta_schema_name", &self.meta_schema_name);

        debug_struct
            .field("node_max_idle_time", &self.node_max_idle_time)
            .finish()
    }
}

const DEFAULT_METASRV_ADDR_PORT: &str = "3002";

/// Retry delay for the background election loops after a failed attempt.
const ELECTION_RETRY_MIN_DELAY: Duration = Duration::from_millis(100);
const ELECTION_RETRY_MAX_DELAY: Duration =
    Duration::from_secs(distributed_time_constants::META_LEASE_SECS);

fn election_retry_backoff() -> ExponentialBuilder {
    ExponentialBuilder::default()
        .with_min_delay(ELECTION_RETRY_MIN_DELAY)
        // backon adds jitter of up to one base delay after applying this cap.
        .with_max_delay(ELECTION_RETRY_MAX_DELAY / 2)
        .with_jitter()
        .without_max_times()
}

/// An attempt lasting at least one lease starts a fresh retry sequence.
fn next_election_retry_delay(
    backoff: &mut ExponentialBackoff,
    attempt_elapsed: Duration,
) -> Duration {
    if attempt_elapsed >= ELECTION_RETRY_MAX_DELAY {
        *backoff = election_retry_backoff().build();
    }
    backoff.next().unwrap_or(ELECTION_RETRY_MAX_DELAY)
}

impl Default for MetasrvOptions {
    fn default() -> Self {
        Self {
            #[allow(deprecated)]
            bind_addr: String::new(),
            #[allow(deprecated)]
            server_addr: String::new(),
            store_addrs: vec!["127.0.0.1:2379".to_string()],
            backend_tls: Some(TlsOption::prefer()),
            selector: SelectorType::default(),
            enable_region_failover: false,
            heartbeat_interval: distributed_time_constants::BASE_HEARTBEAT_INTERVAL,
            region_failure_detector_initialization_delay: Duration::from_secs(10 * 60),
            allow_region_failover_on_local_wal: false,
            grpc: GrpcOptions {
                bind_addr: format!("127.0.0.1:{}", DEFAULT_METASRV_ADDR_PORT),
                ..Default::default()
            },
            http: HttpOptions::default(),
            user_provider: None,
            logging: LoggingOptions::default(),
            procedure: ProcedureConfig {
                max_retry_times: 12,
                retry_delay: Duration::from_millis(500),
                // The etcd the maximum size of any request is 1.5 MiB
                // 1500KiB = 1536KiB (1.5MiB) - 36KiB (reserved size of key)
                max_metadata_value_size: Some(ReadableSize::kb(1500)),
                max_running_procedures: 128,
            },
            failure_detector: PhiAccrualFailureDetectorOptions::default(),
            datanode: DatanodeClientOptions::default(),
            enable_telemetry: true,
            data_home: DEFAULT_DATA_HOME.to_string(),
            wal: MetasrvWalConfig::default(),
            store_key_prefix: String::new(),
            max_txn_ops: 128,
            flush_stats_factor: 3,
            tracing: TracingOptions::default(),
            memory: MemoryOptions::default(),
            backend: BackendImpl::EtcdStore,
            #[cfg(any(feature = "pg_kvbackend", feature = "mysql_kvbackend"))]
            meta_table_name: common_meta::kv_backend::DEFAULT_META_TABLE_NAME.to_string(),
            #[cfg(feature = "pg_kvbackend")]
            meta_election_lock_id: common_meta::kv_backend::DEFAULT_META_ELECTION_LOCK_ID,
            #[cfg(feature = "pg_kvbackend")]
            meta_schema_name: None,
            #[cfg(feature = "pg_kvbackend")]
            auto_create_schema: true,
            node_max_idle_time: Duration::from_secs(24 * 60 * 60),
            event_recorder: EventRecorderOptions::default(),
            stats_persistence: StatsPersistenceOptions::default(),
            gc: GcSchedulerOptions::default(),
            backend_client: BackendClientOptions::default(),
            #[cfg(feature = "mysql_kvbackend")]
            mysql_pool: None,
            #[cfg(feature = "pg_kvbackend")]
            postgres_pool: None,
        }
    }
}

impl MetasrvOptions {
    /// Rejects backend-specific options that do not apply to the selected `backend`,
    /// so a setting the operator expects to take effect is never silently ignored.
    pub fn validate(&self) -> Result<()> {
        #[cfg(feature = "mysql_kvbackend")]
        ensure!(
            self.mysql_pool.is_none() || matches!(self.backend, BackendImpl::MysqlStore),
            InvalidArgumentsSnafu {
                err_msg: "`mysql_pool` is only applicable when `backend` is `mysql_store`",
            }
        );
        #[cfg(feature = "pg_kvbackend")]
        ensure!(
            self.postgres_pool.is_none() || matches!(self.backend, BackendImpl::PostgresStore),
            InvalidArgumentsSnafu {
                err_msg: "`postgres_pool` is only applicable when `backend` is `postgres_store`",
            }
        );

        Ok(())
    }
}

impl Configurable for MetasrvOptions {
    fn env_list_keys() -> Option<&'static [&'static str]> {
        Some(&[
            "wal.broker_endpoints",
            "store_addrs",
            "event_recorder.event_types",
        ])
    }
}

fn sanitize_store_addrs(addrs: &[String]) -> Vec<String> {
    addrs
        .iter()
        .map(|addr| common_meta::kv_backend::util::sanitize_connection_string(addr))
        .collect()
}

fn serialize_store_addrs<S>(addrs: &[String], serializer: S) -> std::result::Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    sanitize_store_addrs(addrs).serialize(serializer)
}

pub struct MetasrvInfo {
    pub server_addr: String,
}
#[derive(Clone)]
pub struct Context {
    pub server_addr: String,
    pub in_memory: ResettableKvBackendRef,
    pub kv_backend: KvBackendRef,
    pub leader_cached_kv_backend: ResettableKvBackendRef,
    pub meta_peer_client: MetaPeerClientRef,
    pub mailbox: MailboxRef,
    pub election: Option<ElectionRef>,
    pub state: StateRef,
    pub is_infancy: bool,
    pub table_metadata_manager: TableMetadataManagerRef,
    pub cache_invalidator: CacheInvalidatorRef,
    pub leader_region_registry: LeaderRegionRegistryRef,
    pub topic_stats_registry: TopicStatsRegistryRef,
    pub heartbeat_interval: Duration,
    pub gc_enabled: bool,
    pub is_handshake: bool,
}

impl Context {
    pub fn with_handshake(mut self, is_handshake: bool) -> Self {
        self.is_handshake = is_handshake;
        self
    }

    pub fn heartbeat_options_for(&self, role: Role) -> HeartbeatOptions {
        match role {
            Role::Datanode => HeartbeatOptions::datanode_from(self.heartbeat_interval),
            Role::Frontend => HeartbeatOptions::frontend_from(self.heartbeat_interval),
            Role::Flownode => HeartbeatOptions::flownode_from(self.heartbeat_interval),
        }
    }
}

#[derive(Clone, Copy)]
pub enum SelectTarget {
    Datanode,
    Flownode,
}

impl Display for SelectTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SelectTarget::Datanode => write!(f, "datanode"),
            SelectTarget::Flownode => write!(f, "flownode"),
        }
    }
}

#[derive(Clone)]
pub struct SelectorContext {
    pub peer_discovery: PeerDiscoveryRef,
    /// Evaluator shared by datanode and flownode selection.
    pub affinity: AffinityRef,
    /// Whether selection may retry without affinity when candidates are insufficient.
    pub affinity_fallback: AffinityFallback,
}

pub type SelectorRef = Arc<dyn Selector<Context = SelectorContext, Output = Vec<Peer>>>;

/// Context passed to a selector factory during metasrv bootstrap.
///
/// The factory runs after bootstrap has constructed the selector configured by
/// [`MetasrvOptions::selector`], so plugins can either decorate `base_selector` or
/// build a completely different selector using bootstrap-only dependencies like
/// [`MetaPeerClientRef`].
pub struct SelectorFactoryContext {
    pub metasrv_options: MetasrvOptions,
    pub meta_peer_client: MetaPeerClientRef,
    pub in_memory: ResettableKvBackendRef,
    pub election: Option<ElectionRef>,
    pub base_selector: SelectorRef,
}

/// Builds the final datanode selector metasrv should use.
pub trait SelectorFactory: Send + Sync {
    fn build(&self, ctx: SelectorFactoryContext) -> SelectorRef;

    /// Builds the optional affinity resolver used by placement flows.
    ///
    /// The accessor includes last-known records of inactive source nodes; discovery
    /// is the shared scheduling-aware view of active nodes.
    fn build_affinity_resolver(
        &self,
        _node_info_accessor: Arc<dyn NodeInfoAccessor>,
        _peer_discovery: PeerDiscoveryRef,
    ) -> Option<AffinityResolverRef> {
        None
    }
}

/// Shared selector factory plugin registered through [`common_base::Plugins`].
pub type SelectorFactoryRef = Arc<dyn SelectorFactory>;
pub type RegionStatAwareSelectorRef =
    Arc<dyn RegionStatAwareSelector<Context = SelectorContext, Output = Vec<(RegionId, Peer)>>>;

pub struct MetaStateHandler {
    subscribe_manager: Option<SubscriptionManagerRef>,
    greptimedb_telemetry_task: Arc<GreptimeDBTelemetryTask>,
    leader_cached_kv_backend: Arc<LeaderCachedKvBackend>,
    leadership_change_notifier: LeadershipChangeNotifier,
    state: StateRef,
}

impl MetaStateHandler {
    async fn run(self, mut rx: Receiver<LeaderChangeMessage>, in_memory: ResettableKvBackendRef) {
        loop {
            match rx.recv().await {
                Ok(msg) => {
                    in_memory.reset();
                    self.leader_cached_kv_backend.reset();
                    info!("Cleared leader state on leader change: {msg}");
                    match msg {
                        LeaderChangeMessage::Elected(_) => {
                            self.on_leader_start(&rx).await;
                        }
                        LeaderChangeMessage::StepDown(leader) => {
                            error!("Leader {leader:?} stepped down");
                            self.on_leader_stop().await;
                        }
                    }
                }
                Err(RecvError::Closed) => {
                    error!("Not expected, is leader election loop still running?");
                    break;
                }
                Err(RecvError::Lagged(skipped)) => {
                    warn!("Missed {skipped} leader changes, resuming from retained events");
                    self.on_leader_stop().await;
                }
            }
        }

        self.on_leader_stop().await;
    }

    async fn on_leader_start(&self, changes: &Receiver<LeaderChangeMessage>) {
        // A separate receiver leaves the next event queued for the election loop.
        let mut next = changes.resubscribe();
        let is_current = || changes.is_empty() && !changes.is_closed();
        if !is_current() {
            return;
        }
        self.state.write().unwrap().start_leader_term(changes);

        let result = tokio::select! {
            biased;
            _ = next.recv() => return,
            result = self.leader_cached_kv_backend.load() => result,
        };
        if !is_current() {
            return;
        }
        if let Err(e) = result {
            error!(e; "Failed to load kv into leader cache kv store");
        } else {
            self.state.write().unwrap().next_state(become_leader(true));
        }

        self.leadership_change_notifier
            .notify_on_leader_start_while(is_current)
            .await;

        if is_current() {
            self.greptimedb_telemetry_task.should_report(true);
        }
    }

    pub async fn on_leader_stop(&self) {
        // Lag recovery and the next retained StepDown can stop the same term.
        {
            let mut state = self.state.write().unwrap();
            if !state.is_leader() {
                return;
            }
            state.next_state(become_follower());
        }

        self.leadership_change_notifier
            .notify_on_leader_stop()
            .await;

        // Suspends reporting.
        self.greptimedb_telemetry_task.should_report(false);

        if let Some(sub_manager) = self.subscribe_manager.clone() {
            info!("Leader changed, un_subscribe all");
            if let Err(e) = sub_manager.unsubscribe_all() {
                error!(e; "Failed to un_subscribe all");
            }
        }
    }
}

pub struct Metasrv {
    node_expiry_listener: Arc<NodeExpiryListener>,
    state: StateRef,
    started: Arc<AtomicBool>,
    start_time_ms: u64,
    options: MetasrvOptions,
    // It is only valid at the leader node and is used to temporarily
    // store some data that will not be persisted.
    in_memory: ResettableKvBackendRef,
    kv_backend: KvBackendRef,
    leader_cached_kv_backend: Arc<LeaderCachedKvBackend>,
    meta_peer_client: MetaPeerClientRef,
    // The selector is used to select a target datanode.
    selector: SelectorRef,
    selector_ctx: SelectorContext,
    // The flow selector is used to select a target flownode.
    flow_selector: SelectorRef,
    handler_group: RwLock<Option<HeartbeatHandlerGroupRef>>,
    handler_group_builder: Mutex<Option<HeartbeatHandlerGroupBuilder>>,
    leadership_change_notifier: Mutex<Option<LeadershipChangeNotifier>>,
    election: Option<ElectionRef>,
    procedure_manager: ProcedureManagerRef,
    mailbox: MailboxRef,
    ddl_manager: DdlManagerRef,
    wal_provider: WalProviderRef,
    table_metadata_manager: TableMetadataManagerRef,
    runtime_switch_manager: RuntimeSwitchManagerRef,
    repartition_gc_requirement_manager: RepartitionGcRequirementManagerRef,
    memory_region_keeper: MemoryRegionKeeperRef,
    greptimedb_telemetry_task: Arc<GreptimeDBTelemetryTask>,
    region_migration_manager: RegionMigrationManagerRef,
    drain_datanode_manager: DrainDatanodeManagerRef,
    region_supervisor_ticker: Option<RegionSupervisorTickerRef>,
    cache_invalidator: CacheInvalidatorRef,
    leader_region_registry: LeaderRegionRegistryRef,
    topic_stats_registry: TopicStatsRegistryRef,
    wal_prune_ticker: Option<WalPruneTickerRef>,
    region_flush_ticker: Option<RegionFlushTickerRef>,
    table_id_allocator: ResourceIdAllocatorRef,
    reconciliation_manager: ReconciliationManagerRef,
    resource_stat: ResourceStatRef,
    gc_ticker: Option<GcTickerRef>,
    dropped_table_gc: DroppedTableGcRef,
    database_operator: DatabaseOperatorRef,
    node_scheduling_manager: NodeSchedulingManagerRef,

    plugins: Plugins,
}

impl Metasrv {
    pub(crate) async fn ensure_repartition_gc_enabled(&self) -> Result<()> {
        self.repartition_gc_requirement_manager
            .ensure_gc_enabled(self.options.gc.enable, &self.procedure_manager)
            .await
    }

    pub async fn try_start(&self) -> Result<()> {
        self.ensure_repartition_gc_enabled().await?;
        self.try_start_after_gc_check().await
    }

    pub(crate) async fn try_start_after_gc_check(&self) -> Result<()> {
        if self
            .started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            warn!("Metasrv already started");
            return Ok(());
        }

        let handler_group_builder =
            self.handler_group_builder
                .lock()
                .unwrap()
                .take()
                .context(error::UnexpectedSnafu {
                    violated: "expected heartbeat handler group builder",
                })?;
        *self.handler_group.write().unwrap() = Some(Arc::new(handler_group_builder.build()?));

        // Creates default schema if not exists
        self.table_metadata_manager
            .init()
            .await
            .context(InitMetadataSnafu)?;

        if let Some(election) = self.election() {
            let procedure_manager = self.procedure_manager.clone();
            let in_memory = self.in_memory.clone();
            let subscribe_manager = self.subscription_manager();
            let rx = election.subscribe_leader_change();
            let greptimedb_telemetry_task = self.greptimedb_telemetry_task.clone();
            greptimedb_telemetry_task
                .start()
                .context(StartTelemetryTaskSnafu)?;

            // Builds leadership change notifier.
            let mut leadership_change_notifier = LeadershipChangeNotifier::default();
            leadership_change_notifier.add_listener(self.wal_provider.clone());
            leadership_change_notifier
                .add_listener(Arc::new(ProcedureManagerListenerAdapter(procedure_manager)));
            leadership_change_notifier.add_listener(self.node_expiry_listener.clone());
            self.add_leader_only_listeners(&mut leadership_change_notifier);

            let state_handler = MetaStateHandler {
                greptimedb_telemetry_task,
                subscribe_manager,
                state: self.state.clone(),
                leader_cached_kv_backend: self.leader_cached_kv_backend.clone(),
                leadership_change_notifier,
            };
            let _handle = common_runtime::spawn_global(state_handler.run(rx, in_memory));

            // Register candidate and keep lease in background.
            {
                let election = election.clone();
                let started = self.started.clone();
                let node_info = self.node_info();
                let _handle = common_runtime::spawn_global(async move {
                    let mut backoff = election_retry_backoff().build();
                    while started.load(Ordering::Acquire) {
                        let attempt_started = Instant::now();
                        if let Err(e) = election.register_candidate(&node_info).await {
                            let delay =
                                next_election_retry_delay(&mut backoff, attempt_started.elapsed());
                            warn!(e; "Metasrv register candidate error");
                            tokio::time::sleep(delay).await;
                        } else {
                            backoff = election_retry_backoff().build();
                        }
                    }
                });
            }

            // Campaign
            {
                let election = election.clone();
                let started = self.started.clone();
                let _handle = common_runtime::spawn_global(async move {
                    let mut backoff = election_retry_backoff().build();
                    while started.load(Ordering::Acquire) {
                        let attempt_started = Instant::now();
                        let result = election.campaign().await;
                        let delay =
                            next_election_retry_delay(&mut backoff, attempt_started.elapsed());
                        if let Err(e) = result {
                            warn!(e; "Metasrv election error");
                        }
                        election.reset_campaign().await;
                        tokio::time::sleep(delay).await;
                        info!("Metasrv re-initiate election");
                    }
                    info!("Metasrv stopped");
                });
            }
        } else {
            warn!(
                "Ensure only one instance of Metasrv is running, as there is no election service."
            );

            if let Err(e) = self.wal_provider.start().await {
                error!(e; "Failed to start wal provider");
            }
            // Always load kv into cached kv store.
            self.leader_cached_kv_backend
                .load()
                .await
                .context(KvBackendSnafu)?;
            self.procedure_manager
                .start()
                .await
                .context(StartProcedureManagerSnafu)?;
            self.node_expiry_listener.start();

            let mut leadership_change_notifier = LeadershipChangeNotifier::default();
            self.add_leader_only_listeners(&mut leadership_change_notifier);
            leadership_change_notifier.notify_on_leader_start().await;
            *self.leadership_change_notifier.lock().unwrap() = Some(leadership_change_notifier);

            // Enable reporting before starting so the first, immediate tick reports.
            self.greptimedb_telemetry_task.should_report(true);
            self.greptimedb_telemetry_task
                .start()
                .context(StartTelemetryTaskSnafu)?;
        }

        info!("Metasrv started");

        Ok(())
    }

    fn add_leader_only_listeners(&self, notifier: &mut LeadershipChangeNotifier) {
        if let Some(region_supervisor_ticker) = &self.region_supervisor_ticker {
            notifier.add_listener(region_supervisor_ticker.clone() as _);
        }
        if let Some(wal_prune_ticker) = &self.wal_prune_ticker {
            notifier.add_listener(wal_prune_ticker.clone() as _);
        }
        if let Some(region_flush_ticker) = &self.region_flush_ticker {
            notifier.add_listener(region_flush_ticker.clone() as _);
        }
        if let Some(gc_ticker) = &self.gc_ticker {
            notifier.add_listener(gc_ticker.clone() as _);
        }
        notifier.add_listener(self.dropped_table_gc.clone() as _);
        if let Some(customizer) = self.plugins.get::<LeadershipChangeNotifierCustomizerRef>() {
            customizer.customize(notifier);
        }
    }

    pub async fn shutdown(&self) -> Result<()> {
        if self
            .started
            .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            warn!("Metasrv already stopped");
            return Ok(());
        }

        let leadership_change_notifier = self.leadership_change_notifier.lock().unwrap().take();
        if let Some(leadership_change_notifier) = leadership_change_notifier {
            leadership_change_notifier.notify_on_leader_stop().await;
        }

        if let Err(e) = self.greptimedb_telemetry_task.stop().await {
            error!(e; "Failed to stop telemetry task");
        }
        self.node_expiry_listener.stop();
        self.procedure_manager
            .stop()
            .await
            .context(StopProcedureManagerSnafu)?;

        info!("Metasrv stopped");

        Ok(())
    }

    pub fn start_time_ms(&self) -> u64 {
        self.start_time_ms
    }

    pub fn resource_stat(&self) -> &ResourceStatRef {
        &self.resource_stat
    }

    pub fn node_info(&self) -> MetasrvNodeInfo {
        let build_info = common_version::build_info();
        MetasrvNodeInfo {
            addr: self.options().grpc.server_addr.clone(),
            version: build_info.version.to_string(),
            git_commit: build_info.commit_short.to_string(),
            start_time_ms: self.start_time_ms(),
            total_cpu_millicores: self.resource_stat.get_total_cpu_millicores(),
            total_memory_bytes: self.resource_stat.get_total_memory_bytes(),
            cpu_usage_millicores: self.resource_stat.get_cpu_usage_millicores(),
            memory_usage_bytes: self.resource_stat.get_memory_usage_bytes(),
            hostname: hostname::get()
                .unwrap_or_default()
                .to_string_lossy()
                .to_string(),
        }
    }

    /// Looks up a datanode peer by peer_id, returning it only when it's alive.
    /// A datanode is considered alive when it's still within the lease period.
    pub(crate) async fn lookup_datanode_peer(&self, peer_id: u64) -> Result<Option<Peer>> {
        discovery::utils::alive_datanode(
            &DefaultSystemTimer,
            self.meta_peer_client.as_ref(),
            peer_id,
            default_distributed_time_constants().node_lease,
        )
        .await
    }

    pub fn options(&self) -> &MetasrvOptions {
        &self.options
    }

    pub fn in_memory(&self) -> &ResettableKvBackendRef {
        &self.in_memory
    }

    pub fn kv_backend(&self) -> &KvBackendRef {
        &self.kv_backend
    }

    /// Returns the shared KV backend that caches metadata while the leader cache is enabled.
    pub fn leader_cached_kv_backend(&self) -> &Arc<LeaderCachedKvBackend> {
        &self.leader_cached_kv_backend
    }

    /// Returns the undecorated peer client.
    ///
    /// Its `active_datanodes` does not know about node scheduling states. Use
    /// [`Metasrv::selector_ctx`] for any consumer that places regions or picks datanodes.
    pub fn meta_peer_client(&self) -> &MetaPeerClientRef {
        &self.meta_peer_client
    }

    pub fn selector(&self) -> &SelectorRef {
        &self.selector
    }

    /// Returns the selector context, whose `peer_discovery` stamps node scheduling states.
    pub fn selector_ctx(&self) -> &SelectorContext {
        &self.selector_ctx
    }

    pub fn flow_selector(&self) -> &SelectorRef {
        &self.flow_selector
    }

    pub fn handler_group(&self) -> Option<HeartbeatHandlerGroupRef> {
        self.handler_group.read().unwrap().clone()
    }

    pub fn election(&self) -> Option<&ElectionRef> {
        self.election.as_ref()
    }

    /// Returns when the elected leader reset its local store and began accepting heartbeats.
    /// Consumers can wait a full lease interval from this point before relying on node reports.
    /// Returns `None` without an election or while no elected term is current.
    pub fn leader_since(&self) -> Option<tokio::time::Instant> {
        crate::state::leader_since(&self.state, self.election()?)
    }

    pub fn mailbox(&self) -> &MailboxRef {
        &self.mailbox
    }

    pub fn ddl_manager(&self) -> &DdlManagerRef {
        &self.ddl_manager
    }

    pub fn procedure_manager(&self) -> &ProcedureManagerRef {
        &self.procedure_manager
    }

    pub fn table_metadata_manager(&self) -> &TableMetadataManagerRef {
        &self.table_metadata_manager
    }

    pub fn runtime_switch_manager(&self) -> &RuntimeSwitchManagerRef {
        &self.runtime_switch_manager
    }

    pub fn memory_region_keeper(&self) -> &MemoryRegionKeeperRef {
        &self.memory_region_keeper
    }

    pub fn region_migration_manager(&self) -> &RegionMigrationManagerRef {
        &self.region_migration_manager
    }

    /// Returns the [`DrainDatanodeManagerRef`].
    pub fn drain_datanode_manager(&self) -> &DrainDatanodeManagerRef {
        &self.drain_datanode_manager
    }

    pub fn publish(&self) -> Option<PublisherRef> {
        self.plugins.get::<PublisherRef>()
    }

    pub fn subscription_manager(&self) -> Option<SubscriptionManagerRef> {
        self.plugins.get::<SubscriptionManagerRef>()
    }

    pub fn table_id_allocator(&self) -> &ResourceIdAllocatorRef {
        &self.table_id_allocator
    }

    pub fn reconciliation_manager(&self) -> &ReconciliationManagerRef {
        &self.reconciliation_manager
    }

    pub fn database_operator(&self) -> &DatabaseOperatorRef {
        &self.database_operator
    }

    pub fn node_scheduling_manager(&self) -> &NodeSchedulingManagerRef {
        &self.node_scheduling_manager
    }

    pub fn plugins(&self) -> &Plugins {
        &self.plugins
    }

    pub fn started(&self) -> Arc<AtomicBool> {
        self.started.clone()
    }

    pub fn gc_ticker(&self) -> Option<GcTickerRef> {
        self.gc_ticker.as_ref().cloned()
    }

    #[inline]
    pub fn new_ctx(&self) -> Context {
        let server_addr = self.options().grpc.server_addr.clone();
        let in_memory = self.in_memory.clone();
        let kv_backend = self.kv_backend.clone();
        let leader_cached_kv_backend = self.leader_cached_kv_backend.clone();
        let meta_peer_client = self.meta_peer_client.clone();
        let mailbox = self.mailbox.clone();
        let election = self.election.clone();
        let table_metadata_manager = self.table_metadata_manager.clone();
        let cache_invalidator = self.cache_invalidator.clone();
        let leader_region_registry = self.leader_region_registry.clone();
        let topic_stats_registry = self.topic_stats_registry.clone();

        Context {
            server_addr,
            in_memory,
            kv_backend,
            leader_cached_kv_backend,
            meta_peer_client,
            mailbox,
            election,
            state: self.state.clone(),
            is_infancy: false,
            table_metadata_manager,
            cache_invalidator,
            leader_region_registry,
            topic_stats_registry,
            heartbeat_interval: self.options().heartbeat_interval,
            gc_enabled: self.options().gc.enable,
            is_handshake: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use common_event_recorder::EventTypeFilter;
    use common_meta::leadership_notifier::LeadershipChangeListener;

    use super::*;
    use crate::metasrv::MetasrvNodeInfo;

    #[tokio::test]
    async fn test_table_id_sequence_bounds() {
        let sequence = table_id_sequence(Arc::new(
            common_meta::kv_backend::memory::MemoryKvBackend::new(),
        ));
        assert_eq!(
            u64::from(MIN_USER_TABLE_ID)..u64::from(MAX_USER_TABLE_ID) + 1,
            sequence.min_max().await
        );
    }

    #[test]
    fn test_election_retry_delay() {
        let mut backoff = election_retry_backoff().with_jitter_seed(42).build();
        let first_retry = ELECTION_RETRY_MIN_DELAY..=ELECTION_RETRY_MIN_DELAY * 2;
        assert!(first_retry.contains(&next_election_retry_delay(&mut backoff, Duration::ZERO)));
        let second = next_election_retry_delay(&mut backoff, Duration::ZERO);
        assert!((ELECTION_RETRY_MIN_DELAY * 2..=ELECTION_RETRY_MIN_DELAY * 4).contains(&second));

        for _ in 0..8 {
            let delay = next_election_retry_delay(&mut backoff, Duration::ZERO);
            assert!(delay <= ELECTION_RETRY_MAX_DELAY);
        }
        let saturated = next_election_retry_delay(&mut backoff, Duration::ZERO);
        assert!(saturated > ELECTION_RETRY_MAX_DELAY / 2 && saturated <= ELECTION_RETRY_MAX_DELAY);
        assert_ne!(
            saturated,
            next_election_retry_delay(&mut backoff, Duration::ZERO)
        );

        let reset = next_election_retry_delay(&mut backoff, ELECTION_RETRY_MAX_DELAY);
        assert!(first_retry.contains(&reset));
    }

    #[test]
    fn test_admin_provider_configuration_redaction() {
        use common_base::secrets::ExposeSecret;
        let opts: super::MetasrvOptions =
            toml::from_str(r#"user_provider = "static_user_provider:cmd:root:rw=admin-secret""#)
                .unwrap();
        assert_eq!(
            opts.user_provider.as_ref().unwrap().expose_secret(),
            "static_user_provider:cmd:root:rw=admin-secret"
        );
        let serialized = toml::to_string(&opts).unwrap();
        assert!(!serialized.contains("admin-secret"));
        assert!(serialized.contains("user_provider = \"[REDACTED]\""));
        assert!(!format!("{opts:?}").contains("admin-secret"));
        assert!(super::MetasrvOptions::default().user_provider.is_none());
    }

    #[test]
    fn test_store_addresses_are_redacted() {
        let address = "mysql://alice:store-secret@localhost/database?password=query-secret";
        let options: MetasrvOptions =
            toml::from_str(&format!("store_addrs = ['{address}']")).unwrap();
        assert_eq!(options.store_addrs, [address]);
        for output in [options.to_toml().unwrap(), format!("{options:#?}")] {
            assert!(!output.contains("store-secret"));
            assert!(!output.contains("query-secret"));
            assert!(output.contains("alice"));
        }
    }

    #[cfg(feature = "mysql_kvbackend")]
    #[test]
    fn test_deserialize_mysql_pool_options() {
        let defaults = MysqlPoolOptions::default();
        let options: MetasrvOptions = toml::from_str(
            r#"
            [mysql_pool]
            max_connections = 32
            min_connections = 4
            acquire_timeout = "5s"
            idle_timeout = "0s"
            max_lifetime = "1h"
            test_before_acquire = false
            "#,
        )
        .unwrap();
        assert_eq!(
            options.mysql_pool,
            Some(MysqlPoolOptions {
                max_connections: 32,
                min_connections: 4,
                acquire_timeout: Duration::from_secs(5),
                idle_timeout: Duration::ZERO,
                max_lifetime: Duration::from_secs(3600),
                test_before_acquire: false,
            })
        );

        // Omitted fields fall back to the defaults.
        let options: MetasrvOptions =
            toml::from_str("[mysql_pool]\nmax_connections = 32\n").unwrap();
        assert_eq!(
            options.mysql_pool,
            Some(MysqlPoolOptions {
                max_connections: 32,
                ..defaults
            })
        );

        // The section is optional.
        let options: MetasrvOptions = toml::from_str("").unwrap();
        assert_eq!(options.mysql_pool, None);
    }

    #[cfg(feature = "pg_kvbackend")]
    #[test]
    fn test_deserialize_postgres_pool_options() {
        let options: MetasrvOptions = toml::from_str(
            r#"
            [postgres_pool]
            max_size = 32
            wait_timeout = "5s"
            create_timeout = "0s"
            recycle_timeout = "1s"
            "#,
        )
        .unwrap();
        assert_eq!(
            options.postgres_pool,
            Some(PostgresPoolOptions {
                max_size: 32,
                wait_timeout: Duration::from_secs(5),
                create_timeout: Duration::ZERO,
                recycle_timeout: Duration::from_secs(1),
            })
        );

        // Omitted fields fall back to the defaults.
        let options: MetasrvOptions = toml::from_str("[postgres_pool]\nmax_size = 32\n").unwrap();
        assert_eq!(
            options.postgres_pool,
            Some(PostgresPoolOptions {
                max_size: 32,
                ..Default::default()
            })
        );

        // The section is optional.
        let options: MetasrvOptions = toml::from_str("").unwrap();
        assert_eq!(options.postgres_pool, None);
    }

    #[cfg(any(feature = "mysql_kvbackend", feature = "pg_kvbackend"))]
    #[test]
    fn test_validate_rejects_pool_options_for_other_backends() {
        let rejects = |opts: &MetasrvOptions| {
            let err = opts.validate().unwrap_err();
            assert!(matches!(err, error::Error::InvalidArguments { .. }));
            err.to_string()
        };

        #[cfg(feature = "mysql_kvbackend")]
        {
            let mut opts = MetasrvOptions {
                backend: BackendImpl::EtcdStore,
                mysql_pool: Some(MysqlPoolOptions::default()),
                ..Default::default()
            };
            assert!(rejects(&opts).contains("mysql_pool"));

            opts.backend = BackendImpl::MysqlStore;
            opts.validate().unwrap();

            opts.backend = BackendImpl::EtcdStore;
            opts.mysql_pool = None;
            opts.validate().unwrap();
        }

        #[cfg(feature = "pg_kvbackend")]
        {
            let mut opts = MetasrvOptions {
                backend: BackendImpl::EtcdStore,
                postgres_pool: Some(PostgresPoolOptions::default()),
                ..Default::default()
            };
            assert!(rejects(&opts).contains("postgres_pool"));

            opts.backend = BackendImpl::PostgresStore;
            opts.validate().unwrap();

            opts.backend = BackendImpl::EtcdStore;
            opts.postgres_pool = None;
            opts.validate().unwrap();
        }
    }

    #[test]
    fn test_deserialize_metasrv_node_info() {
        let str = r#"{"addr":"127.0.0.1:4002","version":"0.1.0","git_commit":"1234567890","start_time_ms":1715145600}"#;
        let node_info: MetasrvNodeInfo = serde_json::from_str(str).unwrap();
        assert_eq!(node_info.addr, "127.0.0.1:4002");
        assert_eq!(node_info.version, "0.1.0");
        assert_eq!(node_info.git_commit, "1234567890");
        assert_eq!(node_info.start_time_ms, 1715145600);
    }

    #[test]
    fn test_metasrv_event_recorder_options_preserve_event_type_filter_semantics() {
        let all = MetasrvOptions::default().event_recorder;
        let none: EventRecorderOptions = toml::from_str("ttl = '90d'\nevent_types = []").unwrap();
        let selected: EventRecorderOptions =
            toml::from_str("ttl = '90d'\nevent_types = ['create_database']").unwrap();

        assert!(all.event_types.allows("future_event"));
        assert_eq!(
            none.event_types.as_ref(),
            &EventTypeFilter::Only(Default::default())
        );
        assert!(selected.event_types.allows("create_database"));
        assert!(!selected.event_types.allows("drop_database"));
    }

    #[derive(Default)]
    struct RecordingListener {
        starts: AtomicUsize,
        stops: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl LeadershipChangeListener for RecordingListener {
        fn name(&self) -> &str {
            "RecordingListener"
        }

        async fn on_leader_start(&self) -> common_meta::error::Result<()> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn on_leader_stop(&self) -> common_meta::error::Result<()> {
            self.stops.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    /// Signals each call made while reporting is enabled, like the real task's gate.
    struct ReportProbe {
        should_report: Arc<AtomicBool>,
        reported: tokio::sync::mpsc::Sender<()>,
    }

    #[async_trait::async_trait]
    impl common_runtime::TaskFunction<common_runtime::error::Error> for ReportProbe {
        fn name(&self) -> &str {
            "ReportProbe"
        }

        async fn call(&mut self) -> common_runtime::error::Result<()> {
            if self.should_report.load(Ordering::SeqCst) {
                let _ = self.reported.try_send(());
            }
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_re_election_interrupts_cache_load() {
        use common_meta::kv_backend::test_util::MockKvBackendBuilder;

        use crate::metasrv::builder::MetasrvBuilder;

        let metasrv = MetasrvBuilder::new().build().await.unwrap();
        // Lag can discard StepDown or retain it after the recovery stop.
        for (capacity, rounds) in [(2, 1), (1, 1), (2, 2)] {
            let (tx, rx) = tokio::sync::broadcast::channel(capacity);
            let loads = Arc::new(AtomicUsize::new(0));
            let backend = MockKvBackendBuilder::default()
                .range_async_fn(Arc::new({
                    let loads = loads.clone();
                    move |_| {
                        loads.fetch_add(1, Ordering::Relaxed);
                        Box::pin(std::future::pending())
                    }
                }))
                .build()
                .unwrap();
            let listener = Arc::new(RecordingListener::default());
            let mut leadership_change_notifier = LeadershipChangeNotifier::default();
            leadership_change_notifier.add_listener(listener.clone());
            let handler = MetaStateHandler {
                subscribe_manager: None,
                greptimedb_telemetry_task: metasrv.greptimedb_telemetry_task.clone(),
                state: metasrv.state.clone(),
                leader_cached_kv_backend: Arc::new(LeaderCachedKvBackend::with_always_leader(
                    Arc::new(backend),
                )),
                leadership_change_notifier,
            };
            let key = Arc::new(etcd_client::LeaderKey::default());
            let mut run = std::pin::pin!(handler.run(rx, metasrv.in_memory.clone()));
            tx.send(LeaderChangeMessage::Elected(key.clone())).unwrap();
            assert!(futures::poll!(&mut run).is_pending());
            assert_eq!(loads.load(Ordering::Relaxed), 1);
            let first = metasrv.state.read().unwrap().leader_since().unwrap();
            tokio::time::advance(Duration::from_secs(1)).await;

            for _ in 0..rounds {
                tx.send(LeaderChangeMessage::StepDown(key.clone())).unwrap();
                tx.send(LeaderChangeMessage::Elected(key.clone())).unwrap();
            }
            assert!(metasrv.state.read().unwrap().leader_since().is_none());
            assert!(futures::poll!(&mut run).is_pending());
            assert_eq!(loads.load(Ordering::Relaxed), 2);
            assert_eq!(listener.stops.load(Ordering::SeqCst), 1);
            let second = metasrv.state.read().unwrap().leader_since().unwrap();
            assert!(second > first);

            drop(tx);
            run.await;
            assert!(!metasrv.state.read().unwrap().is_leader());
        }
    }

    #[tokio::test]
    async fn test_metasrv_starts_and_stops_leadership_listeners_without_election() {
        use common_meta::leadership_notifier::DefaultLeadershipChangeNotifierCustomizer;

        use crate::metasrv::builder::MetasrvBuilder;
        use crate::procedure::wal_prune::manager::WalPruneTicker;
        use crate::region::flush_trigger::RegionFlushTicker;

        let mut options = MetasrvOptions {
            enable_region_failover: true,
            allow_region_failover_on_local_wal: true,
            enable_telemetry: false,
            ..Default::default()
        };
        options.gc.enable = true;

        let mut metasrv = MetasrvBuilder::new()
            .options(options)
            .build()
            .await
            .unwrap();
        assert!(metasrv.election().is_none());

        let (wal_prune_tx, _wal_prune_rx) = tokio::sync::mpsc::channel(8);
        let wal_prune_ticker = Arc::new(WalPruneTicker::new(Duration::from_secs(60), wal_prune_tx));
        metasrv.wal_prune_ticker = Some(wal_prune_ticker.clone());

        let (region_flush_tx, _region_flush_rx) = tokio::sync::mpsc::channel(8);
        let region_flush_ticker = Arc::new(RegionFlushTicker::new(
            Duration::from_secs(60),
            region_flush_tx,
        ));
        metasrv.region_flush_ticker = Some(region_flush_ticker.clone());

        let region_supervisor_ticker = metasrv.region_supervisor_ticker.clone().unwrap();
        let gc_ticker = metasrv.gc_ticker.clone().unwrap();

        let should_report = Arc::new(AtomicBool::new(false));
        let (reported_tx, mut reported_rx) = tokio::sync::mpsc::channel(1);
        let telemetry_task = Arc::new(GreptimeDBTelemetryTask::enable(
            Duration::from_secs(3600),
            Box::new(ReportProbe {
                should_report: should_report.clone(),
                reported: reported_tx,
            }),
            should_report.clone(),
        ));
        metasrv.greptimedb_telemetry_task = telemetry_task.clone();
        let GreptimeDBTelemetryTask::Enable((telemetry_repeated_task, _)) = telemetry_task.as_ref()
        else {
            unreachable!()
        };

        let listener = Arc::new(RecordingListener::default());
        let customizer: LeadershipChangeNotifierCustomizerRef =
            Arc::new(DefaultLeadershipChangeNotifierCustomizer::new());
        customizer.add_listener(listener.clone());
        metasrv.plugins().insert(customizer);

        assert!(!region_supervisor_ticker.has_tick_handle());
        assert!(wal_prune_ticker.tick_handle.lock().unwrap().is_none());
        assert!(region_flush_ticker.tick_handle.lock().unwrap().is_none());
        assert!(gc_ticker.tick_handle.lock().unwrap().is_none());
        assert_eq!(listener.starts.load(Ordering::SeqCst), 0);
        assert_eq!(listener.stops.load(Ordering::SeqCst), 0);
        assert!(!should_report.load(Ordering::SeqCst));

        metasrv.try_start().await.unwrap();

        assert!(region_supervisor_ticker.has_tick_handle());
        assert!(wal_prune_ticker.tick_handle.lock().unwrap().is_some());
        assert!(region_flush_ticker.tick_handle.lock().unwrap().is_some());
        assert!(gc_ticker.tick_handle.lock().unwrap().is_some());
        assert_eq!(listener.starts.load(Ordering::SeqCst), 1);
        assert_eq!(listener.stops.load(Ordering::SeqCst), 0);
        tokio::time::timeout(Duration::from_secs(5), reported_rx.recv())
            .await
            .expect("the first report runs right after start")
            .unwrap();

        metasrv.shutdown().await.unwrap();

        assert!(!region_supervisor_ticker.has_tick_handle());
        assert!(wal_prune_ticker.tick_handle.lock().unwrap().is_none());
        assert!(region_flush_ticker.tick_handle.lock().unwrap().is_none());
        assert!(gc_ticker.tick_handle.lock().unwrap().is_none());
        assert_eq!(listener.starts.load(Ordering::SeqCst), 1);
        assert_eq!(listener.stops.load(Ordering::SeqCst), 1);
        assert!(!telemetry_repeated_task.started());
    }

    #[tokio::test]
    async fn test_dropped_table_gc_runs_without_region_gc() {
        let options = MetasrvOptions {
            enable_telemetry: false,
            ..Default::default()
        };
        assert!(!options.gc.enable);
        let metasrv = crate::metasrv::builder::MetasrvBuilder::new()
            .options(options)
            .build()
            .await
            .unwrap();
        let dropped_table_gc = metasrv.dropped_table_gc.clone();
        assert!(!dropped_table_gc.is_started());

        metasrv.try_start().await.unwrap();
        assert!(dropped_table_gc.is_started());

        metasrv.shutdown().await.unwrap();
        assert!(!dropped_table_gc.is_started());
    }
}
