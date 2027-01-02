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

use std::sync::Arc;

use catalog::process_manager::{ProcessManager, ProcessManagerRef};
use common_base::readable_size::ReadableSize;
use common_base::secrets::SecretString;
use common_config::config::Configurable;
use common_event_recorder::EventRecorderOptions;
use common_memory_manager::OnExhaustedPolicy;
use common_options::datanode::DatanodeClientOptions;
use common_options::memory::MemoryOptions;
use common_options::profiling::ProfilingOptions;
use common_telemetry::logging::{LoggingOptions, SlowQueryOptions, TracingOptions};
use common_time::timestamp::TimeUnit;
use meta_client::{MetaClientOptions, MetaClientRef};
use pipeline::PipelineOptions;
use query::options::QueryOptions;
use serde::{Deserialize, Serialize};
use servers_api::grpc::GrpcOptions;
use servers_api::http::HttpOptions;
use servers_api::server::ServerHandlers;
use snafu::ResultExt;

use crate::error;
use crate::error::Result;
use crate::heartbeat::HeartbeatTask;
use crate::instance::Instance;
use crate::service_config::{
    InfluxdbOptions, JaegerOptions, MysqlOptions, OpentsdbOptions, OtlpOptions,
    PendingRowsBatcherOptions, PostgresOptions, PromStoreOptions, PromqlRollupCacheOptions,
    WriteRetryOptions,
};

/// Configures frontend protocols, query execution, and distributed write retries.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct FrontendOptions {
    pub node_id: Option<String>,
    pub default_timezone: Option<String>,
    pub default_column_prefix: Option<String>,
    /// Server-side global switch for auto table creation on write.
    /// Acts as an upper bound: when `false`, missing tables are never auto-created
    /// even if a request sets the `auto_create_table` hint to `true`. When `true`
    /// (default), the per-request hint still applies. Default: `true`.
    pub auto_create_table: bool,
    /// Time index unit for physical metric tables created by auto table creation
    /// (Prometheus remote write, OTLP metrics, and other metric-engine ingestion).
    /// New logical tables created under such a physical table inherit its unit.
    /// Options: "Second", "Millisecond" (default), "Microsecond", "Nanosecond".
    pub auto_create_physical_table_timestamp_unit: TimeUnit,
    /// Shared quota for write bodies/messages, retained decoder memory, and estimated
    /// ordinary-table batch conversion memory. A batch must fit alongside its request's
    /// existing reservations; only additional memory is acquired.
    /// Set to 0 to disable the limit. Default: "0" (unlimited)
    pub max_in_flight_write_bytes: ReadableSize,
    /// Policy when write bytes quota is exhausted.
    /// Options: "wait" (default, 10s), "wait(<duration>)", "fail"
    /// Table-batch conversion never waits for additional memory. Under a wait policy,
    /// temporary contention returns a retryable error; requests that cannot fit are rejected.
    pub write_bytes_exhausted_policy: OnExhaustedPolicy,
    pub http: HttpOptions,
    pub grpc: GrpcOptions,
    /// The internal gRPC options for the frontend service.
    /// It serves the same services as the public one plus the internal handler.
    /// CORS is always off on it.
    pub internal_grpc: Option<GrpcOptions>,
    pub mysql: MysqlOptions,
    pub postgres: PostgresOptions,
    pub opentsdb: OpentsdbOptions,
    pub influxdb: InfluxdbOptions,
    /// Ordinary-table batching with independent logical-table controls.
    pub pending_rows_batcher: PendingRowsBatcherOptions,
    pub prom_store: PromStoreOptions,
    pub jaeger: JaegerOptions,
    pub otlp: OtlpOptions,
    pub meta_client: Option<MetaClientOptions>,
    pub logging: LoggingOptions,
    pub datanode: DatanodeClientOptions,
    /// Retry policy for retryable distributed write failures.
    pub write_retry: WriteRetryOptions,
    /// The user provider for authentication.
    ///
    /// The inline `static_user_provider:cmd:` form carries plaintext
    /// passwords, so the value is held as a [`SecretString`] and serialized
    /// with those passwords redacted.
    #[serde(serialize_with = "auth::serialize_user_provider_option")]
    pub user_provider: Option<SecretString>,
    pub tracing: TracingOptions,
    pub query: QueryOptions,
    pub slow_query: SlowQueryOptions,
    pub memory: MemoryOptions,
    /// The profiling options.
    pub profiling: ProfilingOptions,
    /// The pipeline options.
    pub pipeline: PipelineOptions,
    /// The event recorder options.
    pub event_recorder: EventRecorderOptions,
    /// The frontend-local cache of PromQL range-query results.
    pub promql_rollup_cache: PromqlRollupCacheOptions,
    /// Environment variable keys to read and report in heartbeat messages.
    pub heartbeat_env_vars: Vec<String>,
}

impl Default for FrontendOptions {
    fn default() -> Self {
        Self {
            node_id: None,
            default_timezone: None,
            default_column_prefix: None,
            auto_create_table: true,
            auto_create_physical_table_timestamp_unit: TimeUnit::Millisecond,
            max_in_flight_write_bytes: ReadableSize(0),
            write_bytes_exhausted_policy: OnExhaustedPolicy::default(),
            http: HttpOptions::default(),
            grpc: GrpcOptions::default(),
            internal_grpc: None,
            mysql: MysqlOptions::default(),
            postgres: PostgresOptions::default(),
            opentsdb: OpentsdbOptions::default(),
            influxdb: InfluxdbOptions::default(),
            pending_rows_batcher: PendingRowsBatcherOptions::default(),
            jaeger: JaegerOptions::default(),
            prom_store: PromStoreOptions::default(),
            otlp: OtlpOptions::default(),
            meta_client: None,
            logging: LoggingOptions::default(),
            datanode: DatanodeClientOptions::default(),
            write_retry: WriteRetryOptions::default(),
            user_provider: None,
            tracing: TracingOptions::default(),
            query: QueryOptions::default(),
            slow_query: SlowQueryOptions::default(),
            memory: MemoryOptions::default(),
            profiling: ProfilingOptions::default(),
            pipeline: PipelineOptions::default(),
            event_recorder: EventRecorderOptions::default(),
            promql_rollup_cache: PromqlRollupCacheOptions::default(),
            heartbeat_env_vars: vec![],
        }
    }
}

impl FrontendOptions {
    /// Returns the address this frontend advertises to the rest of the cluster.
    ///
    /// It is used as the heartbeat peer address and as the identity of the
    /// frontend in the process list. When a dedicated internal gRPC server is
    /// configured, it is that server's address, because the internal server is
    /// the one that serves the frontend management service and peers connect to
    /// it. Otherwise the public gRPC address is used: the peer address only
    /// promises to be reachable by other components.
    pub fn peer_addr(&self) -> String {
        let grpc = self.internal_grpc.as_ref().unwrap_or(&self.grpc);
        servers_api::addrs::resolve_addr(&grpc.bind_addr, Some(&grpc.server_addr))
    }

    /// Creates the process manager that tracks this frontend's running queries.
    ///
    /// The manager identifies this frontend by [`Self::peer_addr`], the same
    /// address other frontends discover from metasrv. It must not use the public
    /// gRPC address: a frontend with a dedicated internal gRPC server would fail
    /// to recognize itself among the discovered peers, list its own queries
    /// twice, and send `KILL` requests to an address that does not serve the
    /// frontend management service.
    pub fn create_process_manager(&self, meta_client: Option<MetaClientRef>) -> ProcessManagerRef {
        Arc::new(ProcessManager::new(self.peer_addr(), meta_client))
    }
}

impl Configurable for FrontendOptions {
    fn env_list_keys() -> Option<&'static [&'static str]> {
        Some(&[
            "heartbeat_env_vars",
            "meta_client.metasrv_addrs",
            "event_recorder.event_types",
            "query.remote_allowed_hosts",
            "pending_rows_batcher.protocols",
            "pending_rows_batcher.logical_table.protocols",
        ])
    }
}

/// The [`Frontend`] struct is the main entry point for the frontend service
/// which contains server handlers, frontend instance and some background tasks.
pub struct Frontend {
    pub instance: Arc<Instance>,
    pub servers: ServerHandlers,
    pub heartbeat_task: Option<HeartbeatTask>,
}

impl Frontend {
    pub async fn start(&mut self) -> Result<()> {
        if let Some(t) = &self.heartbeat_task
            && let Err(error) = t.start().await
        {
            t.shutdown().await;
            return Err(error);
        }

        if let Err(source) = self.servers.start_all().await {
            if let Some(t) = &self.heartbeat_task {
                t.shutdown().await;
            }
            return Err(source).context(error::StartServerSnafu);
        }
        Ok(())
    }

    pub async fn shutdown(&mut self) -> Result<()> {
        if let Some(t) = &self.heartbeat_task {
            t.shutdown().await;
        }
        self.servers
            .shutdown_all()
            .await
            .context(error::ShutdownServerSnafu)
    }

    pub fn server_handlers(&self) -> &ServerHandlers {
        &self.servers
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use common_config::Configurable;
    use servers_api::batcher::BatchingProtocol;

    use super::*;

    #[test]
    fn test_user_provider_redacts_cmd_passwords_in_config() {
        use common_base::secrets::ExposeSecret;

        let options = FrontendOptions {
            user_provider: Some(
                "static_user_provider:cmd:alice=secret,bob=pbkdf2_sha256:4096:aa:bb"
                    .to_string()
                    .into(),
            ),
            ..Default::default()
        };

        let serialized = options.to_toml().unwrap();
        assert!(serialized.contains("user_provider = \"[REDACTED]\""));
        assert!(!serialized.contains("secret"));
        assert!(!serialized.contains("pbkdf2_sha256"));

        assert_eq!(
            options
                .user_provider
                .as_ref()
                .map(|value| value.expose_secret().as_str()),
            Some("static_user_provider:cmd:alice=secret,bob=pbkdf2_sha256:4096:aa:bb")
        );

        let debug = format!("{options:?}");
        assert!(!debug.contains("secret"));
        assert!(!debug.contains("pbkdf2_sha256"));
    }

    #[test]
    fn test_user_provider_file_path_is_not_redacted_in_config() {
        let options = FrontendOptions {
            user_provider: Some(
                "static_user_provider:file:/etc/greptimedb/users"
                    .to_string()
                    .into(),
            ),
            ..Default::default()
        };

        assert!(
            options
                .to_toml()
                .unwrap()
                .contains("static_user_provider:file:/etc/greptimedb/users")
        );
    }

    #[test]
    fn test_peer_addr_prefers_internal_grpc_server() {
        let mut options = FrontendOptions::default();
        options.grpc.bind_addr = "127.0.0.1:4001".to_string();
        options.grpc.server_addr = "10.0.0.1:4001".to_string();

        assert_eq!("10.0.0.1:4001", options.peer_addr());

        options.internal_grpc = Some(GrpcOptions {
            bind_addr: "127.0.0.1:4010".to_string(),
            server_addr: "10.0.0.1".to_string(),
            ..Default::default()
        });

        // The port falls back to the internal bind address when the advertised
        // address does not carry one.
        assert_eq!("10.0.0.1:4010", options.peer_addr());
    }

    #[test]
    fn test_pipeline_config() {
        let defaults: FrontendOptions = toml::from_str("").unwrap();
        assert!(!defaults.pipeline.allow_vrl_host_access);
        assert!(!defaults.pipeline.ignore_errors);
        let options: FrontendOptions =
            toml::from_str("[pipeline]\nallow_vrl_host_access = true\nignore_errors = true")
                .unwrap();
        assert!(options.pipeline.allow_vrl_host_access);
        assert!(options.pipeline.ignore_errors);
        let serialized = toml::to_string(&options).unwrap();
        let restored: FrontendOptions = toml::from_str(&serialized).unwrap();
        assert_eq!(options.pipeline, restored.pipeline);
    }

    #[test]
    fn test_write_retry_config() {
        let defaults: FrontendOptions = toml::from_str("").unwrap();
        assert_eq!(defaults.write_retry, WriteRetryOptions::default());
        let options: FrontendOptions = toml::from_str(
            r#"
[write_retry]
max_retries = 5
initial_backoff = "250ms"
max_backoff = "5s"
backoff_multiplier = 3.0
"#,
        )
        .unwrap();
        assert_eq!(
            options.write_retry,
            WriteRetryOptions {
                max_retries: 5,
                initial_backoff: Duration::from_millis(250),
                max_backoff: Duration::from_secs(5),
                backoff_multiplier: 3.0,
            }
        );
        options.write_retry.validate().unwrap();
        let serialized = toml::to_string(&options).unwrap();
        let parsed: FrontendOptions = toml::from_str(&serialized).unwrap();
        assert_eq!(options.write_retry, parsed.write_retry);
        let disabled: FrontendOptions = toml::from_str("[write_retry]\nmax_retries = 0").unwrap();
        assert_eq!(disabled.write_retry.max_retries, 0);
        assert_eq!(
            disabled.write_retry.initial_backoff,
            defaults.write_retry.initial_backoff
        );
    }

    #[test]
    fn test_write_retry_config_from_env() {
        temp_env::with_vars(
            [
                ("FRONTEND_RETRY_TEST__WRITE_RETRY__MAX_RETRIES", Some("4")),
                (
                    "FRONTEND_RETRY_TEST__WRITE_RETRY__INITIAL_BACKOFF",
                    Some("500ms"),
                ),
                ("FRONTEND_RETRY_TEST__WRITE_RETRY__MAX_BACKOFF", Some("8s")),
                (
                    "FRONTEND_RETRY_TEST__WRITE_RETRY__BACKOFF_MULTIPLIER",
                    Some("1.5"),
                ),
            ],
            || {
                let options =
                    FrontendOptions::load_layered_options(None, "FRONTEND_RETRY_TEST").unwrap();
                assert_eq!(
                    options.write_retry,
                    WriteRetryOptions {
                        max_retries: 4,
                        initial_backoff: Duration::from_millis(500),
                        max_backoff: Duration::from_secs(8),
                        backoff_multiplier: 1.5,
                    }
                );
            },
        );
    }

    #[test]
    fn test_logical_batcher_protocols_from_env() {
        temp_env::with_vars(
            [
                (
                    "FRONTEND_LOGICAL_TEST__PENDING_ROWS_BATCHER__PROTOCOLS",
                    Some("otlp,influxdb"),
                ),
                (
                    "FRONTEND_LOGICAL_TEST__PENDING_ROWS_BATCHER__LOGICAL_TABLE__PROTOCOLS",
                    Some("prom,otlp"),
                ),
            ],
            || {
                let options =
                    FrontendOptions::load_layered_options(None, "FRONTEND_LOGICAL_TEST").unwrap();
                assert_eq!(options.pending_rows_batcher.table.protocols.len(), 2);
                assert_eq!(
                    options
                        .pending_rows_batcher
                        .logical_table
                        .unwrap()
                        .protocols,
                    vec![BatchingProtocol::Prom, BatchingProtocol::Otlp]
                );
            },
        );
    }

    #[test]
    fn test_batcher_protocols_from_env() {
        temp_env::with_vars(
            [(
                "FRONTEND_BATCHER_TEST__PENDING_ROWS_BATCHER__PROTOCOLS",
                Some("influxdb,http_sql"),
            )],
            || {
                let options =
                    FrontendOptions::load_layered_options(None, "FRONTEND_BATCHER_TEST").unwrap();
                assert_eq!(
                    options.pending_rows_batcher.table.protocols,
                    vec![BatchingProtocol::Influxdb, BatchingProtocol::HttpSql]
                );
            },
        );
    }

    #[test]
    fn test_protocol_pending_rows_batcher_config() {
        let defaults: FrontendOptions = toml::from_str("").unwrap();
        assert!(
            !defaults
                .pending_rows_batcher
                .table
                .pending_rows_batching_enabled()
        );
        let options: FrontendOptions = toml::from_str(
            r#"
[pending_rows_batcher]
protocols = ["influxdb", "http_sql"]
pending_rows_flush_interval = "5ms"
max_batch_rows = 25
"#,
        )
        .unwrap();
        assert_eq!(options.pending_rows_batcher.table.max_batch_rows, 25);
        assert_eq!(options.pending_rows_batcher.table.protocols.len(), 2);
        assert!(
            options
                .pending_rows_batcher
                .table
                .pending_rows_batching_enabled()
        );
        let serialized = toml::to_string(&options).unwrap();
        let parsed: FrontendOptions = toml::from_str(&serialized).unwrap();
        assert_eq!(options.influxdb, parsed.influxdb);
        assert_eq!(options.opentsdb, parsed.opentsdb);
        assert_eq!(options.pending_rows_batcher, parsed.pending_rows_batcher);
    }

    #[test]
    fn test_toml() {
        let opts = FrontendOptions::default();
        let toml_string = toml::to_string(&opts).unwrap();
        let parsed: FrontendOptions = toml::from_str(&toml_string).unwrap();
        assert_eq!(parsed.otlp, opts.otlp);
        assert_eq!(parsed.influxdb, opts.influxdb);
        assert_eq!(parsed.opentsdb, opts.opentsdb);
    }

    #[test]
    fn test_http_api_server_defaults_on_when_absent() {
        // When `[http]` is not present in the config, the dedicated API server is
        // disabled by default (its port/host defaults are still 4006 / 127.0.0.1).
        let parsed: FrontendOptions = toml::from_str("").unwrap();
        assert!(!parsed.http.enable_api_server);
        assert_eq!(parsed.http.api_server_addr, "127.0.0.1:4006");
    }
}
