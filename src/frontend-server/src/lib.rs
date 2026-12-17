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

//! Network listener construction for standalone and distributed frontends.

#[cfg(test)]
mod lifecycle_tests;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use auth::UserProviderRef;
use axum::Router;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::IntoResponse;
use axum::routing::post;
use common_base::Plugins;
use common_config::Configurable;
use common_telemetry::{info, warn};
use frontend::error::{self, Result, StartServerSnafu, TomlFormatSnafu};
use frontend::frontend::FrontendOptions;
use frontend::instance::Instance;
use frontend::service_config::PromStoreOptions;
use meta_client::MetaClientOptions;
use servers::batcher::{BatchingProtocol, pending_rows_batch_sync_enabled};
use servers::error::Error as ServerError;
use servers::grpc::builder::GrpcServerBuilder;
use servers::grpc::flight::FlightCraftRef;
use servers::grpc::frontend_grpc_handler::FrontendGrpcHandler;
use servers::grpc::greptime_handler::GreptimeRequestHandler;
use servers::grpc::{GrpcOptions, GrpcServer};
use servers::http::event::LogValidatorRef;
use servers::http::result::error_result::ErrorResponse;
use servers::http::utils::router::RouterConfigurator;
use servers::http::{HttpOptions, HttpServer, HttpServerBuilder};
use servers::interceptor::LogIngestInterceptorRef;
use servers::metrics_handler::MetricsHandler;
use servers::mysql::server::{MysqlServer, MysqlSpawnConfig, MysqlSpawnRef};
use servers::otel_arrow::OtelArrowServiceHandler;
use servers::postgres::PostgresServer;
use servers::request_memory_limiter::ServerMemoryLimiter;
use servers::server::{Server, ServerHandlers};
use servers::tls::{ReloadableTlsServerConfig, maybe_watch_server_tls_config};
use session::context::Channel;
use snafu::ResultExt;
use tonic::Status;

/// Builds the enabled protocol listeners around a shared frontend instance.
pub struct FrontendServerBuilder<T>
where
    T: Into<FrontendOptions> + Configurable + Clone,
{
    opts: T,
    instance: Arc<Instance>,
    grpc_server_builder: Option<GrpcServerBuilder>,
    http_server_builder: Option<HttpServerBuilder>,
    plugins: Plugins,
    flight_handler: Option<FlightCraftRef>,
    internal_flight_handler: Option<FlightCraftRef>,
    pub server_memory_limiter: ServerMemoryLimiter,
}

impl<T> FrontendServerBuilder<T>
where
    T: Into<FrontendOptions> + Configurable + Clone,
{
    pub fn new(opts: T, instance: Arc<Instance>, plugins: Plugins) -> Self {
        let feopts = opts.clone().into();
        instance.init_logical_batcher(&feopts);
        let server_memory_limiter = instance.server_memory_limiter().clone();

        Self {
            opts,
            instance,
            grpc_server_builder: None,
            http_server_builder: None,
            plugins,
            flight_handler: None,
            internal_flight_handler: None,
            server_memory_limiter,
        }
    }

    pub fn grpc_server_builder(
        &self,
        opts: &GrpcOptions,
        request_memory_limiter: ServerMemoryLimiter,
    ) -> Result<GrpcServerBuilder> {
        let builder = GrpcServerBuilder::new(opts.as_config(), common_runtime::global_runtime())
            .with_memory_limiter(request_memory_limiter)
            .with_tls_config(opts.tls.clone())
            .context(error::InvalidTlsConfigSnafu)?;
        Ok(builder)
    }

    pub fn http_server_builder(
        &self,
        opts: &FrontendOptions,
        request_memory_limiter: ServerMemoryLimiter,
    ) -> HttpServerBuilder {
        let mut builder = HttpServerBuilder::new(effective_http_options(opts))
            .with_batching_protocols(opts.table_batcher_options().protocols.clone())
            .with_logical_batching_protocols(opts.logical_batcher_options().protocols)
            .with_memory_limiter(request_memory_limiter)
            .with_sql_handler(self.instance.clone());

        let validator = self.plugins.get::<LogValidatorRef>();
        let ingest_interceptor = self.plugins.get::<LogIngestInterceptorRef<ServerError>>();
        builder =
            builder.with_log_ingest_handler(self.instance.clone(), validator, ingest_interceptor);
        builder = builder.with_logs_handler(self.instance.clone());

        if let Some(user_provider) = self.plugins.get::<UserProviderRef>() {
            builder = builder.with_user_provider(user_provider);
        }

        if opts.opentsdb.enable {
            builder = builder.with_opentsdb_handler(self.instance.clone());
        }

        if opts.influxdb.enable {
            builder = builder.with_influxdb_handler(self.instance.clone());
        }

        let prom_store = effective_prom_store_options(opts);
        if prom_store.enable {
            let pending_rows_batcher = opts
                .logical_batcher_options()
                .protocols
                .contains(&BatchingProtocol::Prom)
                .then(|| self.instance.logical_batcher().cloned())
                .flatten();
            builder = builder
                .with_prom_handler(
                    self.instance.clone(),
                    Some(self.instance.clone()),
                    opts.prom_store.with_metric_engine,
                    opts.prom_store.store_exemplars,
                    opts.prom_store.prom_validation_mode,
                    pending_rows_batcher,
                )
                .with_prometheus_handler(self.instance.clone());
        }

        if opts.otlp.enable {
            builder = builder
                .with_otlp_handler(self.instance.clone(), opts.prom_store.with_metric_engine);
        }

        if opts.jaeger.enable {
            builder = builder.with_jaeger_handler(self.instance.clone());
        }

        builder = builder.with_dashboard_handler(self.instance.clone());

        if self.instance.promql_rollup_cache().is_some() {
            // Registered under `/debug` so the existing `check_http_auth` layer requires
            // the request's credentials exactly as it does for `/debug/log_level`: that
            // layer only demands them for the `/v1` and `/debug` namespaces, so a route
            // anywhere else would be served unauthenticated. It is operational-route auth
            // (any authenticated user, and every caller when no user provider is set), not
            // an admin boundary.
            let instance = self.instance.clone();
            let reset = Router::new().route(
                "/debug/reset_promql_rollup_cache",
                post(move || {
                    let instance = instance.clone();
                    async move {
                        instance.clear_promql_rollup_cache();
                        StatusCode::NO_CONTENT
                    }
                }),
            );
            builder = builder.with_extra_router(reset);
        }

        if let Some(configurator) = self.plugins.get::<RouterConfigurator>() {
            info!("Adding extra router from plugins");
            builder = builder.with_router_configurator(&configurator);
        }

        builder.add_layer(axum::middleware::from_fn_with_state(
            self.instance.clone(),
            async move |State(state): State<Arc<Instance>>, request: Request, next: Next| {
                if state.is_suspended() {
                    return ErrorResponse::from_error(servers::error::SuspendedSnafu.build())
                        .into_response();
                }
                next.run(request).await
            },
        ))
    }

    pub fn with_grpc_server_builder(self, builder: GrpcServerBuilder) -> Self {
        Self {
            grpc_server_builder: Some(builder),
            ..self
        }
    }

    pub fn with_http_server_builder(self, builder: HttpServerBuilder) -> Self {
        Self {
            http_server_builder: Some(builder),
            ..self
        }
    }

    pub fn with_flight_handler(self, flight_handler: FlightCraftRef) -> Self {
        Self {
            flight_handler: Some(flight_handler),
            ..self
        }
    }

    pub fn with_internal_flight_handler(self, flight_handler: FlightCraftRef) -> Self {
        Self {
            internal_flight_handler: Some(flight_handler),
            ..self
        }
    }

    fn build_grpc_server(
        &mut self,
        grpc: &GrpcOptions,
        meta_client: &Option<MetaClientOptions>,
        name: Option<String>,
        external: bool,
        request_memory_limiter: ServerMemoryLimiter,
    ) -> Result<GrpcServer> {
        let mut builder = if let Some(builder) = self.grpc_server_builder.take() {
            builder
        } else {
            self.grpc_server_builder(grpc, request_memory_limiter)?
        };
        // Browsers never talk to the internal server.
        if external && grpc.enable_cors {
            builder = builder.with_cors(grpc.cors_allowed_origins.clone());
        }

        let user_provider = if external {
            self.plugins.get::<UserProviderRef>()
        } else {
            // skip authentication for internal grpc port
            None
        };

        // Determine whether it is Standalone or Distributed mode based on whether the meta client is configured.
        let runtime = if meta_client.is_none() {
            Some(builder.runtime().clone())
        } else {
            None
        };

        let greptime_request_handler = GreptimeRequestHandler::new(
            self.instance.clone(),
            user_provider.clone(),
            runtime,
            grpc.flight_compression,
        );

        let default_flight_handler = Arc::new(greptime_request_handler.clone()) as FlightCraftRef;
        let flight_handler = if external {
            self.flight_handler
                .clone()
                .unwrap_or(default_flight_handler)
        } else {
            self.internal_flight_handler
                .clone()
                .unwrap_or(default_flight_handler)
        };

        let grpc_server = builder
            .name(name)
            .database_handler(greptime_request_handler.clone())
            .prometheus_handler(self.instance.clone(), user_provider.clone())
            .otel_arrow_handler(OtelArrowServiceHandler::new(
                self.instance.clone(),
                user_provider.clone(),
            ))
            .flight_handler(flight_handler)
            .add_layer(axum::middleware::from_fn_with_state(
                self.instance.clone(),
                move |State(state): State<Arc<Instance>>, mut request: Request, next: Next| async move {
                    if state.is_suspended() {
                        let status = Status::from(servers::error::SuspendedSnafu.build());
                        return status.into_http();
                    }
                    // The listener owns this marker; clients cannot set request extensions.
                    if !external {
                        request.extensions_mut().insert(Channel::Internal);
                    }
                    next.run(request).await
                },
            ));

        let grpc_server = if !external {
            let frontend_grpc_handler =
                FrontendGrpcHandler::new(self.instance.process_manager().clone());
            grpc_server.frontend_grpc_handler(frontend_grpc_handler)
        } else {
            grpc_server
        }
        .build();

        Ok(grpc_server)
    }

    fn build_http_server(
        &mut self,
        opts: &FrontendOptions,
        toml: String,
        request_memory_limiter: ServerMemoryLimiter,
    ) -> Result<(HttpServer, Option<HttpServer>)> {
        let builder = if let Some(builder) = self.http_server_builder.take() {
            builder
        } else {
            self.http_server_builder(opts, request_memory_limiter)
        };

        // The API server is configured entirely under `[http]` (`enable_api_server`,
        // `api_server_host`, `api_server_port`) and shares every other `[http]`
        // option with the main server.
        let (internal, api) = builder
            .with_metrics_handler(MetricsHandler)
            .with_greptime_config_options(toml)
            .build_servers();
        Ok((internal, api))
    }

    pub fn build(mut self) -> Result<ServerHandlers> {
        let opts = self.opts.clone();
        let instance = self.instance.clone();

        let toml = opts.to_toml().context(TomlFormatSnafu)?;
        let opts: FrontendOptions = opts.into();

        let handlers = ServerHandlers::default();

        let user_provider = self.plugins.get::<UserProviderRef>();

        {
            // Always init GRPC server
            let grpc_addr = parse_addr(&opts.grpc.bind_addr)?;
            let grpc_server = self.build_grpc_server(
                &opts.grpc,
                &opts.meta_client,
                None,
                true,
                self.server_memory_limiter.clone(),
            )?;
            handlers.insert((Box::new(grpc_server), grpc_addr));
        }

        if let Some(internal_grpc) = &opts.internal_grpc {
            // Always init Internal GRPC server
            let grpc_addr = parse_addr(&internal_grpc.bind_addr)?;
            let grpc_server = self.build_grpc_server(
                internal_grpc,
                &opts.meta_client,
                Some("INTERNAL_GRPC_SERVER".to_string()),
                false,
                self.server_memory_limiter.clone(),
            )?;
            handlers.insert((Box::new(grpc_server), grpc_addr));
        }

        {
            // Always init the internal/full HTTP server (v1 + internal interfaces)
            // and, when enabled, the dedicated HTTP API server (v1 + dashboard only).
            let http_options = &opts.http;
            let http_addr = parse_addr(&http_options.addr)?;
            let (http_server, http_api_server) =
                self.build_http_server(&opts, toml, self.server_memory_limiter.clone())?;
            handlers.insert((Box::new(http_server), http_addr));

            if let Some(http_api_server) = http_api_server {
                let http_api_addr = parse_addr(&http_options.api_server_addr)?;
                info!("HTTP API server is enabled at {}", http_api_addr);
                handlers.insert((Box::new(http_api_server), http_api_addr));
            }
        }

        let table_batcher = opts.table_batcher_options();
        let batching_enabled = table_batcher.pending_rows_batching_enabled();
        let mysql_batching =
            batching_enabled && table_batcher.protocols.contains(&BatchingProtocol::Mysql);
        let postgres_batching = batching_enabled
            && table_batcher
                .protocols
                .contains(&BatchingProtocol::Postgres);

        if opts.mysql.enable {
            // Init MySQL server
            let opts = &opts.mysql;
            let mysql_addr = parse_addr(&opts.addr)?;

            let tls_server_config = Arc::new(
                ReloadableTlsServerConfig::try_new(opts.tls.clone()).context(StartServerSnafu)?,
            );

            // will not watch if watch is disabled in tls option
            maybe_watch_server_tls_config(tls_server_config.clone()).context(StartServerSnafu)?;

            let mysql_server = MysqlServer::create_server(
                common_runtime::global_runtime(),
                Arc::new(MysqlSpawnRef::new(instance.clone(), user_provider.clone())),
                Arc::new(
                    MysqlSpawnConfig::new(
                        opts.tls.should_force_tls(),
                        tls_server_config,
                        opts.keep_alive.as_secs(),
                        opts.reject_no_database.unwrap_or(false),
                        opts.prepared_stmt_cache_size,
                    )
                    .with_batching_enabled(mysql_batching),
                ),
                Some(instance.process_manager().clone()),
            );
            handlers.insert((mysql_server, mysql_addr));
        }

        if opts.postgres.enable {
            // Init PosgresSQL Server
            let prom_store = effective_prom_store_options(&opts);
            let pending_rows_batcher = opts
                .logical_batcher_options()
                .protocols
                .contains(&BatchingProtocol::Prom)
                .then(|| instance.logical_batcher().cloned())
                .flatten();
            let opts = &opts.postgres;
            let pg_addr = parse_addr(&opts.addr)?;

            let tls_server_config = Arc::new(
                ReloadableTlsServerConfig::try_new(opts.tls.clone()).context(StartServerSnafu)?,
            );

            maybe_watch_server_tls_config(tls_server_config.clone()).context(StartServerSnafu)?;

            let pg_server = Box::new(
                PostgresServer::new(
                    instance.clone(),
                    instance.clone(),
                    opts.tls.should_force_tls(),
                    tls_server_config,
                    opts.keep_alive.as_secs(),
                    common_runtime::global_runtime(),
                    user_provider.clone(),
                    Some(self.instance.process_manager().clone()),
                )
                .with_influxdb_handler(instance.clone())
                .with_otlp_handler(instance.clone(), prom_store.with_metric_engine)
                .with_memory_limiter(self.server_memory_limiter.clone())
                .with_max_copy_in_payload(opts.max_copy_in_payload)
                .with_prom_remote_write(
                    instance.clone(),
                    Some(instance.clone()),
                    prom_store.with_metric_engine,
                    prom_store.store_exemplars,
                    prom_store.prom_validation_mode,
                    pending_rows_batcher,
                )
                .with_batching_enabled(postgres_batching),
            ) as Box<dyn Server>;

            handlers.insert((pg_server, pg_addr));
        }

        Ok(handlers)
    }
}

/// Selected shared controls override legacy Prom batching knobs, not protocol behavior.
fn effective_prom_store_options(opts: &FrontendOptions) -> PromStoreOptions {
    let mut prom_store = opts.prom_store.clone();
    let shared = opts.logical_batcher_options();
    if shared.protocols.contains(&BatchingProtocol::Prom) {
        prom_store.pending_rows_flush_interval = shared.pending_rows_flush_interval;
        prom_store.max_batch_rows = shared.max_batch_rows;
        prom_store.max_concurrent_flushes = shared.max_concurrent_flushes;
        prom_store.worker_channel_capacity = shared.worker_channel_capacity;
        prom_store.max_inflight_requests = shared.max_inflight_requests;
        prom_store.flow_notification_queue_capacity = shared.flow_notification_queue_capacity;
    } else {
        prom_store.pending_rows_flush_interval = Duration::ZERO;
    }
    prom_store
}

/// Resolves HTTP options, allowing synchronous batches enough time to flush.
pub fn effective_http_options(opts: &FrontendOptions) -> HttpOptions {
    effective_http_options_with_sync(opts, pending_rows_batch_sync_enabled())
}

fn effective_http_options_with_sync(opts: &FrontendOptions, batch_sync: bool) -> HttpOptions {
    let mut http = opts.http.clone();
    let prom_store = effective_prom_store_options(opts);
    let shared = opts.table_batcher_options();
    let common_enabled = batch_sync
        && shared.pending_rows_batching_enabled()
        && shared.protocols.iter().any(|protocol| {
            !matches!(
                protocol,
                BatchingProtocol::Mysql | BatchingProtocol::Postgres
            ) && (*protocol != BatchingProtocol::Prom
                || (prom_store.enable && !prom_store.with_metric_engine))
        });
    let common_interval = common_enabled.then_some(shared.pending_rows_flush_interval);
    let prom_interval = (prom_store.pending_rows_batching_enabled() && batch_sync)
        .then_some(prom_store.pending_rows_flush_interval);
    let logical = opts.logical_batcher_options();
    let otlp_interval = (batch_sync
        && opts.otlp.enable
        && opts.prom_store.with_metric_engine
        && logical.protocols.contains(&BatchingProtocol::Otlp)
        && logical.pending_rows_batching_enabled())
    .then_some(logical.pending_rows_flush_interval);
    let Some(flush_interval) = common_interval
        .into_iter()
        .chain(prom_interval)
        .chain(otlp_interval)
        .max()
    else {
        return http;
    };
    let fallback_timeout = flush_interval.saturating_add(Duration::from_secs(1));
    if http.timeout.is_zero() || http.timeout > fallback_timeout {
        return http;
    }

    let configured_timeout = http.timeout;
    http.timeout = fallback_timeout;
    warn!(
        ?configured_timeout,
        ?flush_interval,
        ?fallback_timeout,
        "HTTP request timeout is not longer than the pending-row timeout fallback; using the fallback"
    );
    http
}

fn parse_addr(addr: &str) -> Result<SocketAddr> {
    addr.parse().context(error::ParseAddrSnafu { addr })
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use api::v1::HealthCheckRequest;
    use api::v1::health_check_client::HealthCheckClient;
    use api::v1::meta::Role;
    use arrow_flight::{FlightData, PutResult, Ticket};
    use async_trait::async_trait;
    use auth::{UserProviderRef, static_user_provider_from_option};
    use client::{Client, Database};
    use common_grpc::channel_manager::ChannelManager;
    use frontend::instance::builder::FrontendBuilder;
    use meta_client::client::MetaClientBuilder;
    use reqwest::header::{ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_REQUEST_METHOD, ORIGIN};
    use servers::grpc::GRPC_SERVER;
    use servers::grpc::flight::{FlightCraft, FlightCraftRef, TonicStream};
    use tonic::{Code, Request, Response, Status, Streaming};

    use super::*;

    #[tokio::test]
    async fn test_logical_batcher_shared_without_prom_endpoint() {
        use frontend::service_config::BatcherOptions;
        let mut options = FrontendOptions::default();
        options.prom_store.enable = false;
        options.pending_rows_batcher.logical_table = Some(BatcherOptions {
            protocols: vec![BatchingProtocol::Otlp],
            pending_rows_flush_interval: Duration::from_millis(5),
            ..Default::default()
        });
        let meta_client = Arc::new(
            MetaClientBuilder::new(0, Role::Frontend)
                .enable_procedure()
                .build(),
        );
        let instance = Arc::new(
            FrontendBuilder::new_test(&options, meta_client)
                .try_build()
                .await
                .unwrap(),
        );
        let mut disabled_options = options.clone();
        disabled_options.otlp.enable = false;
        instance.init_logical_batcher(&disabled_options);
        assert!(instance.logical_batcher().is_none());

        let services =
            FrontendServerBuilder::new(options.clone(), instance.clone(), Plugins::default());
        let batcher = instance.logical_batcher().unwrap().clone();
        instance.init_logical_batcher(&options);
        assert!(Arc::ptr_eq(&batcher, instance.logical_batcher().unwrap()));
        let weak = Arc::downgrade(&instance);
        drop(services);
        drop(instance);
        assert!(
            weak.upgrade().is_none(),
            "batcher must not retain its schema owner"
        );
    }

    #[tokio::test]
    async fn test_prom_logical_batcher_endpoint_selection() {
        use frontend::service_config::BatcherOptions;

        for (http_prom, postgres, metric_engine, expected) in [
            (false, false, true, false),
            (true, false, true, true),
            (false, true, true, true),
            (true, true, true, true),
            (false, true, false, false),
        ] {
            let mut options = FrontendOptions::default();
            options.prom_store.enable = http_prom;
            options.postgres.enable = postgres;
            options.prom_store.with_metric_engine = metric_engine;
            options.pending_rows_batcher.logical_table = Some(BatcherOptions {
                protocols: vec![BatchingProtocol::Prom],
                pending_rows_flush_interval: Duration::from_millis(10),
                ..Default::default()
            });
            let meta_client = Arc::new(
                MetaClientBuilder::new(0, Role::Frontend)
                    .enable_procedure()
                    .build(),
            );
            let instance = Arc::new(
                FrontendBuilder::new_test(&options, meta_client)
                    .try_build()
                    .await
                    .unwrap(),
            );
            instance.init_logical_batcher(&options);
            assert_eq!(
                instance.logical_batcher().is_some(),
                expected,
                "http_prom={http_prom}, postgres={postgres}, metric_engine={metric_engine}"
            );
        }
    }

    #[test]
    fn test_logical_batcher_http_timeout_and_prom_disable() {
        use frontend::service_config::pending_rows_batcher::BatcherOptions;
        let mut opts = FrontendOptions::default();
        opts.http.timeout = Duration::from_secs(1);
        opts.prom_store.pending_rows_flush_interval = Duration::from_secs(2);
        opts.pending_rows_batcher.logical_table = Some(BatcherOptions {
            protocols: vec![BatchingProtocol::Otlp],
            pending_rows_flush_interval: Duration::from_secs(5),
            ..Default::default()
        });
        assert!(!effective_prom_store_options(&opts).pending_rows_batching_enabled());
        // Both logical protocols follow the global acknowledgement policy,
        // independently of enabling the Prom HTTP endpoint.
        opts.prom_store.enable = false;
        assert_eq!(
            effective_http_options_with_sync(&opts, true).timeout,
            Duration::from_secs(6)
        );
        assert_eq!(
            effective_http_options_with_sync(&opts, false).timeout,
            opts.http.timeout
        );
        opts.prom_store.with_metric_engine = false;
        assert_eq!(
            effective_http_options_with_sync(&opts, false).timeout,
            opts.http.timeout
        );
        opts.prom_store.with_metric_engine = true;
        opts.pending_rows_batcher
            .logical_table
            .as_mut()
            .unwrap()
            .protocols
            .clear();
        assert_eq!(
            effective_http_options_with_sync(&opts, true).timeout,
            opts.http.timeout
        );
    }

    #[test]
    fn test_effective_prom_batching_controls() {
        // Only an enabled shared Prom selection replaces the legacy controls.
        for (selected, shared_enabled, metric_engine, prom_enabled) in [
            (true, true, true, true),
            (false, true, true, true),
            (true, false, true, true),
            (true, true, false, true),
            (true, true, true, false),
        ] {
            let mut opts = FrontendOptions::default();
            opts.http.timeout = Duration::from_millis(1);
            opts.prom_store.pending_rows_flush_interval = Duration::from_secs(2);
            opts.prom_store.with_metric_engine = metric_engine;
            opts.prom_store.enable = prom_enabled;
            let shared = &mut opts.pending_rows_batcher.table;
            shared.protocols = vec![if selected {
                BatchingProtocol::Prom
            } else {
                BatchingProtocol::Influxdb
            }];
            shared.pending_rows_flush_interval = if shared_enabled {
                Duration::from_secs(5)
            } else {
                Duration::ZERO
            };
            shared.max_batch_rows = 7;
            shared.max_concurrent_flushes = 3;
            shared.worker_channel_capacity = 11;
            shared.max_inflight_requests = 13;
            shared.flow_notification_queue_capacity = NonZeroUsize::new(17).unwrap();

            let mut expected = opts.prom_store.clone();
            if selected && shared_enabled {
                expected.pending_rows_flush_interval = shared.pending_rows_flush_interval;
                expected.max_batch_rows = shared.max_batch_rows;
                expected.max_concurrent_flushes = shared.max_concurrent_flushes;
                expected.worker_channel_capacity = shared.worker_channel_capacity;
                expected.max_inflight_requests = shared.max_inflight_requests;
                expected.flow_notification_queue_capacity = shared.flow_notification_queue_capacity;
            }
            let actual = effective_prom_store_options(&opts);
            assert_eq!(actual, expected);
            assert_eq!(
                actual.pending_rows_batching_enabled(),
                metric_engine && prom_enabled
            );
        }
    }

    #[test]
    fn test_http_timeout_covers_synchronous_batchers() {
        // Only synchronous batchers extend the HTTP timeout.
        for (
            protocols,
            metric_engine,
            batch_sync,
            shared_secs,
            legacy_secs,
            timeout_secs,
            expected_secs,
        ) in [
            (vec![BatchingProtocol::Prom], false, false, 5, 2, 1, 1),
            (vec![BatchingProtocol::Mysql], false, false, 5, 0, 1, 1),
            (vec![BatchingProtocol::Postgres], false, false, 5, 0, 1, 1),
            (vec![BatchingProtocol::Mysql], false, true, 5, 0, 1, 1),
            (vec![BatchingProtocol::Postgres], false, true, 5, 0, 1, 1),
            (vec![BatchingProtocol::Prom], true, false, 5, 2, 1, 1),
            (vec![BatchingProtocol::Prom], true, true, 5, 2, 1, 6),
            (vec![BatchingProtocol::Influxdb], true, false, 5, 2, 1, 1),
            (vec![BatchingProtocol::Influxdb], true, true, 5, 8, 1, 9),
            (vec![BatchingProtocol::Influxdb], true, true, 8, 5, 1, 9),
            (vec![BatchingProtocol::Influxdb], true, false, 5, 2, 0, 0),
            (vec![BatchingProtocol::Influxdb], true, false, 5, 2, 10, 10),
            (vec![BatchingProtocol::Prom], false, false, 0, 2, 1, 1),
            (vec![], true, false, 5, 2, 1, 1),
            (vec![], true, true, 5, 2, 1, 3),
        ] {
            let mut opts = FrontendOptions::default();
            opts.http.timeout = Duration::from_secs(timeout_secs);
            opts.prom_store.with_metric_engine = metric_engine;
            opts.prom_store.pending_rows_flush_interval = Duration::from_secs(legacy_secs);
            opts.pending_rows_batcher.table.protocols = protocols;
            opts.pending_rows_batcher.table.pending_rows_flush_interval =
                Duration::from_secs(shared_secs);
            assert_eq!(
                effective_http_options_with_sync(&opts, batch_sync).timeout,
                Duration::from_secs(expected_secs)
            );
        }
    }

    struct CountingFlightCraft {
        inner: FlightCraftRef,
        do_get_calls: AtomicUsize,
        do_put_calls: AtomicUsize,
    }

    #[async_trait]
    impl FlightCraft for CountingFlightCraft {
        async fn do_get(
            &self,
            request: Request<Ticket>,
        ) -> std::result::Result<Response<TonicStream<FlightData>>, Status> {
            assert_eq!(
                request.extensions().get::<Channel>(),
                Some(&Channel::Internal)
            );
            self.do_get_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.do_get(request).await
        }

        async fn do_put(
            &self,
            request: Request<Streaming<FlightData>>,
        ) -> std::result::Result<Response<TonicStream<PutResult>>, Status> {
            assert_eq!(
                request.extensions().get::<Channel>(),
                Some(&Channel::Internal)
            );
            self.do_put_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.do_put(request).await
        }
    }

    #[test]
    fn test_effective_http_timeout_for_pending_rows() {
        let cases = [
            ("disabled timeout", 0, 5000, true, true, 0),
            ("disabled prom store", 1000, 5000, false, true, 1000),
            ("disabled metric engine", 1000, 5000, true, false, 1000),
            ("disabled batching", 1000, 0, true, true, 1000),
            ("timeout below flush interval", 4000, 5000, true, true, 6000),
            (
                "timeout equals flush interval",
                5000,
                5000,
                true,
                true,
                6000,
            ),
            ("timeout below fallback", 5500, 5000, true, true, 6000),
            ("timeout equals fallback", 6000, 5000, true, true, 6000),
            ("timeout above fallback", 7000, 5000, true, true, 7000),
        ];

        for (name, timeout, flush_interval, enable, with_metric_engine, expected) in cases {
            let mut opts = FrontendOptions::default();
            opts.http.timeout = Duration::from_millis(timeout);
            opts.prom_store.pending_rows_flush_interval = Duration::from_millis(flush_interval);
            opts.prom_store.enable = enable;
            opts.prom_store.with_metric_engine = with_metric_engine;

            assert_eq!(
                Duration::from_millis(expected),
                effective_http_options_with_sync(&opts, true).timeout,
                "{name}"
            );
        }
    }

    #[test]
    fn test_effective_http_timeout_skips_fallback_in_async_batch_mode() {
        // With `PENDING_ROWS_BATCH_SYNC=false`, submissions return right after
        // enqueue and no request waits for a pending-row flush, so the
        // timeout must not be raised.
        let mut opts = FrontendOptions::default();
        opts.http.timeout = Duration::from_millis(1000);
        opts.prom_store.pending_rows_flush_interval = Duration::from_millis(5000);

        assert_eq!(
            Duration::from_millis(1000),
            effective_http_options_with_sync(&opts, false).timeout,
        );
        assert_eq!(
            Duration::from_millis(6000),
            effective_http_options_with_sync(&opts, true).timeout,
        );
    }

    #[test]
    fn test_invalid_shared_batching_preserves_prom_store_options() {
        type KnobMutator = fn(&mut FrontendOptions);
        let cases: [KnobMutator; 5] = [
            |opts| opts.pending_rows_batcher.table.max_concurrent_flushes = usize::MAX,
            |opts| opts.pending_rows_batcher.table.worker_channel_capacity = usize::MAX,
            |opts| opts.pending_rows_batcher.table.max_inflight_requests = usize::MAX,
            |opts| {
                opts.pending_rows_batcher
                    .table
                    .flow_notification_queue_capacity = NonZeroUsize::new(usize::MAX).unwrap()
            },
            |opts| opts.pending_rows_batcher.table.pending_rows_flush_interval = Duration::MAX,
        ];
        for invalidate in cases {
            let mut opts = FrontendOptions::default();
            opts.http.timeout = Duration::from_secs(1);
            opts.prom_store.pending_rows_flush_interval = Duration::from_secs(5);
            opts.pending_rows_batcher.table.protocols =
                vec![BatchingProtocol::Prom, BatchingProtocol::Influxdb];
            opts.pending_rows_batcher.table.pending_rows_flush_interval = Duration::from_secs(10);
            invalidate(&mut opts);
            assert!(
                !opts
                    .pending_rows_batcher
                    .table
                    .pending_rows_batching_enabled()
            );
            assert_eq!(opts.prom_store, effective_prom_store_options(&opts));
            assert_eq!(
                Duration::from_secs(6),
                effective_http_options_with_sync(&opts, true).timeout
            );
            opts.prom_store.pending_rows_flush_interval = Duration::ZERO;
            assert_eq!(
                Duration::from_secs(1),
                effective_http_options_with_sync(&opts, true).timeout
            );
        }
    }

    #[test]
    fn test_effective_http_timeout_skips_fallback_when_batcher_disabled() {
        // Mirrors the conditions under which `LogicalTablePendingRowsBatcher::try_new`
        // returns `None`; in these cases no request can wait for a pending-row
        // flush, so the timeout must not be raised.
        type KnobMutator = fn(&mut FrontendOptions);
        let cases: [(&str, KnobMutator); 9] = [
            ("oversized flush concurrency", |opts| {
                opts.prom_store.max_concurrent_flushes = usize::MAX
            }),
            ("oversized worker channel", |opts| {
                opts.prom_store.worker_channel_capacity = usize::MAX
            }),
            ("oversized inflight limit", |opts| {
                opts.prom_store.max_inflight_requests = usize::MAX
            }),
            ("oversized flow queue", |opts| {
                opts.prom_store.flow_notification_queue_capacity =
                    std::num::NonZeroUsize::new(usize::MAX).unwrap()
            }),
            ("unrepresentable deadline", |opts| {
                opts.prom_store.pending_rows_flush_interval = Duration::MAX
            }),
            ("zero max_batch_rows", |opts| {
                opts.prom_store.max_batch_rows = 0
            }),
            ("zero max_concurrent_flushes", |opts| {
                opts.prom_store.max_concurrent_flushes = 0
            }),
            ("zero worker_channel_capacity", |opts| {
                opts.prom_store.worker_channel_capacity = 0
            }),
            ("zero max_inflight_requests", |opts| {
                opts.prom_store.max_inflight_requests = 0
            }),
        ];

        for (name, disable_batcher) in cases {
            let mut opts = FrontendOptions::default();
            opts.http.timeout = Duration::from_millis(1000);
            opts.prom_store.pending_rows_flush_interval = Duration::from_millis(5000);
            disable_batcher(&mut opts);

            assert_eq!(
                Duration::from_millis(1000),
                effective_http_options_with_sync(&opts, true).timeout,
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn test_database_sql_authentication_differs_between_public_and_internal_grpc() {
        let options = FrontendOptions {
            http: HttpOptions {
                addr: "127.0.0.1:0".to_string(),
                ..Default::default()
            },
            grpc: GrpcOptions::default().with_bind_addr("127.0.0.1:0"),
            internal_grpc: Some(GrpcOptions::default().with_bind_addr("127.0.0.1:0")),
            mysql: frontend::service_config::MysqlOptions {
                enable: false,
                ..Default::default()
            },
            postgres: frontend::service_config::PostgresOptions {
                enable: false,
                ..Default::default()
            },
            ..Default::default()
        };
        let meta_client = Arc::new(
            MetaClientBuilder::new(0, Role::Frontend)
                .enable_procedure()
                .build(),
        );
        let instance = Arc::new(
            FrontendBuilder::new_test(&options, meta_client)
                .try_build()
                .await
                .unwrap(),
        );
        let plugins = Plugins::new();
        let provider =
            static_user_provider_from_option("static_user_provider:cmd:greptime=greptime").unwrap();
        plugins.insert::<UserProviderRef>(Arc::new(provider));
        let public_flight_handler = Arc::new(GreptimeRequestHandler::new(
            instance.clone(),
            plugins.get::<UserProviderRef>(),
            None,
            options.grpc.flight_compression,
        )) as FlightCraftRef;
        let internal_flight_handler = Arc::new(CountingFlightCraft {
            inner: Arc::new(GreptimeRequestHandler::new(
                instance.clone(),
                None,
                None,
                options.grpc.flight_compression,
            )),
            do_get_calls: AtomicUsize::new(0),
            do_put_calls: AtomicUsize::new(0),
        });
        let internal_flight_handler_ref = internal_flight_handler.clone() as FlightCraftRef;
        let mut services = FrontendServerBuilder::new(options, instance, plugins)
            .with_flight_handler(public_flight_handler)
            .with_internal_flight_handler(internal_flight_handler_ref)
            .build()
            .unwrap();

        services.start_all().await.unwrap();
        let public_addr = services.addr(GRPC_SERVER).unwrap();
        let internal_addr = services.addr("INTERNAL_GRPC_SERVER").unwrap();
        let public_database = Database::new(
            "greptime",
            "public",
            Client::with_query_and_control_managers(
                ChannelManager::new(),
                ChannelManager::new(),
                [public_addr.to_string()],
            ),
        );
        let internal_database = Database::new(
            "greptime",
            "public",
            Client::with_query_and_control_managers(
                ChannelManager::new(),
                ChannelManager::new(),
                [internal_addr.to_string()],
            ),
        );

        let internal_result = internal_database.sql("SELECT 1").await;
        let put_result = internal_database
            .do_put(Box::pin(futures::stream::empty()))
            .await;
        let public_result = public_database.sql("SELECT 1").await;

        services.shutdown_all().await.unwrap();

        assert!(internal_result.is_ok());
        assert!(put_result.is_ok());
        assert_eq!(
            1,
            internal_flight_handler.do_get_calls.load(Ordering::SeqCst)
        );
        assert_eq!(
            1,
            internal_flight_handler.do_put_calls.load(Ordering::SeqCst)
        );
        assert_eq!(
            Some(Code::Unauthenticated),
            public_result
                .as_ref()
                .err()
                .and_then(|err| err.tonic_code())
        );
    }

    /// One frontend whose rollup cache holds exactly one span, with an HTTP listener
    /// that authenticates `greptime:greptime` when `secured` is set.
    async fn reset_endpoint_services(secured: bool) -> (ServerHandlers, SocketAddr, Arc<Instance>) {
        let options = FrontendOptions {
            http: HttpOptions {
                addr: "127.0.0.1:0".to_string(),
                ..Default::default()
            },
            grpc: GrpcOptions::default().with_bind_addr("127.0.0.1:0"),
            mysql: frontend::service_config::MysqlOptions {
                enable: false,
                ..Default::default()
            },
            postgres: frontend::service_config::PostgresOptions {
                enable: false,
                ..Default::default()
            },
            promql_rollup_cache: frontend::service_config::PromqlRollupCacheOptions {
                enable: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let meta_client = Arc::new(
            MetaClientBuilder::new(0, Role::Frontend)
                .enable_procedure()
                .build(),
        );
        let instance = Arc::new(
            FrontendBuilder::new_test(&options, meta_client)
                .try_build()
                .await
                .unwrap(),
        );
        instance.seed_promql_rollup_cache();
        assert_eq!(1, instance.promql_rollup_cache().unwrap().entry_count());

        let plugins = Plugins::default();
        if secured {
            let provider =
                static_user_provider_from_option("static_user_provider:cmd:greptime=greptime")
                    .unwrap();
            plugins.insert::<UserProviderRef>(Arc::new(provider));
        }
        let mut services = FrontendServerBuilder::new(options, instance.clone(), plugins)
            .build()
            .unwrap();
        services.start_all().await.unwrap();
        let addr = services.addr(servers::http::HTTP_SERVER).unwrap();
        (services, addr, instance)
    }

    #[tokio::test]
    async fn test_promql_rollup_cache_reset_endpoint_is_authenticated_like_the_debug_routes() {
        // With a user provider configured, the reset is behind the same `check_http_auth`
        // layer as `/debug/log_level`: an unauthenticated request is rejected and its
        // credentials are what the layer checks.
        let (mut services, addr, instance) = reset_endpoint_services(true).await;
        let cache = instance.promql_rollup_cache().unwrap();
        let client = reqwest::Client::new();
        let url = format!("http://{addr}/debug/reset_promql_rollup_cache");
        let rejected = client.post(&url).send().await.unwrap();
        assert_eq!(reqwest::StatusCode::UNAUTHORIZED, rejected.status());
        assert_eq!(1, cache.entry_count(), "a rejected request resets nothing");
        let accepted = client
            .post(&url)
            .basic_auth("greptime", Some("greptime"))
            .send()
            .await
            .unwrap();
        assert_eq!(reqwest::StatusCode::NO_CONTENT, accepted.status());
        assert_eq!(0, cache.entry_count(), "the endpoint emptied the cache");
        services.shutdown_all().await.unwrap();

        // Without one, the layer is the pass-through every `/debug` route has: the reset
        // is operational-route auth, not an admin boundary.
        let (mut services, addr, instance) = reset_endpoint_services(false).await;
        let cache = instance.promql_rollup_cache().unwrap();
        let response = client
            .post(format!("http://{addr}/debug/reset_promql_rollup_cache"))
            .send()
            .await
            .unwrap();
        services.shutdown_all().await.unwrap();
        assert_eq!(reqwest::StatusCode::NO_CONTENT, response.status());
        assert_eq!(0, cache.entry_count());
    }

    #[tokio::test]
    async fn test_frontend_server_builder_health_check_is_reachable() {
        // Arrange
        let options = FrontendOptions {
            http: HttpOptions {
                addr: "127.0.0.1:0".to_string(),
                ..Default::default()
            },
            grpc: GrpcOptions::default().with_bind_addr("127.0.0.1:0"),
            mysql: frontend::service_config::MysqlOptions {
                enable: false,
                ..Default::default()
            },
            postgres: frontend::service_config::PostgresOptions {
                enable: false,
                ..Default::default()
            },
            ..Default::default()
        };
        let meta_client = Arc::new(
            MetaClientBuilder::new(0, Role::Frontend)
                .enable_procedure()
                .build(),
        );
        let instance = Arc::new(
            FrontendBuilder::new_test(&options, meta_client)
                .try_build()
                .await
                .unwrap(),
        );
        let mut services = FrontendServerBuilder::new(options, instance, Default::default())
            .build()
            .unwrap();

        // Act
        services.start_all().await.unwrap();
        let addr = services.addr(GRPC_SERVER).unwrap();
        let health_check = HealthCheckClient::connect(format!("http://{addr}"))
            .await
            .unwrap()
            .health_check(HealthCheckRequest {})
            .await;
        services.shutdown_all().await.unwrap();

        // Assert
        assert!(health_check.is_ok());
    }

    #[tokio::test]
    async fn test_internal_grpc_server_never_serves_cors() {
        let options = FrontendOptions {
            http: HttpOptions {
                addr: "127.0.0.1:0".to_string(),
                ..Default::default()
            },
            grpc: GrpcOptions {
                enable_cors: true,
                ..GrpcOptions::default().with_bind_addr("127.0.0.1:0")
            },
            internal_grpc: Some(GrpcOptions {
                enable_cors: true,
                ..GrpcOptions::default().with_bind_addr("127.0.0.1:0")
            }),
            mysql: frontend::service_config::MysqlOptions {
                enable: false,
                ..Default::default()
            },
            postgres: frontend::service_config::PostgresOptions {
                enable: false,
                ..Default::default()
            },
            ..Default::default()
        };
        let meta_client = Arc::new(
            MetaClientBuilder::new(0, Role::Frontend)
                .enable_procedure()
                .build(),
        );
        let instance = Arc::new(
            FrontendBuilder::new_test(&options, meta_client)
                .try_build()
                .await
                .unwrap(),
        );
        let mut services = FrontendServerBuilder::new(options, instance, Default::default())
            .build()
            .unwrap();

        services.start_all().await.unwrap();
        let public_addr = services.addr(GRPC_SERVER).unwrap();
        let internal_addr = services.addr("INTERNAL_GRPC_SERVER").unwrap();
        let public = send_cors_preflight(public_addr).await;
        let internal = send_cors_preflight(internal_addr).await;
        services.shutdown_all().await.unwrap();

        assert!(public.headers().contains_key(ACCESS_CONTROL_ALLOW_ORIGIN));
        assert!(!internal.headers().contains_key(ACCESS_CONTROL_ALLOW_ORIGIN));
    }

    async fn send_cors_preflight(addr: std::net::SocketAddr) -> reqwest::Response {
        reqwest::Client::new()
            .request(
                reqwest::Method::OPTIONS,
                format!("http://{addr}/greptime.v1.HealthCheck/Check"),
            )
            .header(ORIGIN, "https://example.com")
            .header(ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .send()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_http_server_builder_wires_catalog_scoped_and_debug_routes() {
        use axum::body::Body;
        use axum::http::{Request as HttpRequest, StatusCode as HttpStatusCode};
        use axum::routing::get;
        use tower::ServiceExt;

        struct AnalyticsOnlyProvider;

        #[async_trait::async_trait]
        impl auth::UserProvider for AnalyticsOnlyProvider {
            fn name(&self) -> &str {
                "analytics-only"
            }

            async fn authenticate(
                &self,
                _: auth::Identity<'_>,
                _: auth::Password<'_>,
            ) -> auth::error::Result<auth::UserInfoRef> {
                Ok(auth::userinfo_by_name(Some("analyst".to_string())))
            }

            async fn authorize(
                &self,
                catalog: &str,
                schema: &str,
                user: &auth::UserInfoRef,
            ) -> auth::error::Result<()> {
                if catalog == "greptime" && schema == "analytics" {
                    Ok(())
                } else {
                    auth::error::AccessDeniedSnafu {
                        catalog: catalog.to_string(),
                        schema: schema.to_string(),
                        username: user.username().to_string(),
                    }
                    .fail()
                }
            }
        }

        let options = FrontendOptions::default();
        let meta_client = Arc::new(
            MetaClientBuilder::new(0, Role::Frontend)
                .enable_procedure()
                .build(),
        );
        let instance = Arc::new(
            FrontendBuilder::new_test(&options, meta_client)
                .try_build()
                .await
                .unwrap(),
        );
        let plugins = Plugins::new();
        plugins.insert::<UserProviderRef>(Arc::new(AnalyticsOnlyProvider));
        let configurator = plugins.get_or_insert(RouterConfigurator::default);
        configurator.configure_catalog_scoped(|router| {
            router.route("/v1/test/catalog-scoped", get(|| async { "ok" }))
        });
        configurator.configure(|router| {
            router
                .route("/v1/test/schema-scoped", get(|| async { "ok" }))
                .route("/status/test/extra", get(|| async { "ok" }))
        });

        let services = FrontendServerBuilder::new(options.clone(), instance, plugins);
        let server = services
            .http_server_builder(&options, services.server_memory_limiter.clone())
            .build();
        let app = server.build(server.make_app()).unwrap();

        let resp = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/status/test/extra")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), HttpStatusCode::OK);

        // Catalog-scoped route: 401 without auth, 200 for analytics-only user without db.
        let resp = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/v1/test/catalog-scoped")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), HttpStatusCode::UNAUTHORIZED);

        let resp = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/v1/test/catalog-scoped")
                    .header("authorization", "Basic YW5hbHlzdDpwd2Q=")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), HttpStatusCode::OK);

        // Schema-scoped extra route: 403 for analytics-only user without db, 200 with db=analytics.
        let resp = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/v1/test/schema-scoped")
                    .header("authorization", "Basic YW5hbHlzdDpwd2Q=")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), HttpStatusCode::FORBIDDEN);

        let resp = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/v1/test/schema-scoped?db=analytics")
                    .header("authorization", "Basic YW5hbHlzdDpwd2Q=")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), HttpStatusCode::OK);

        // /debug/* stays authenticated (401 without auth, 200 for analytics-only user without db).
        let resp = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .uri("/debug/workload_scheduler")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), HttpStatusCode::UNAUTHORIZED);

        let resp = app
            .oneshot(
                HttpRequest::builder()
                    .uri("/debug/workload_scheduler")
                    .header("authorization", "Basic YW5hbHlzdDpwd2Q=")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), HttpStatusCode::OK);
    }
}
