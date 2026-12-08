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

use std::net::SocketAddr;
use std::sync::Arc;

use api::v1::meta::cluster_server::ClusterServer;
use api::v1::meta::config_server::ConfigServer;
use api::v1::meta::heartbeat_server::HeartbeatServer;
use api::v1::meta::procedure_service_server::ProcedureServiceServer;
use api::v1::meta::store_server::StoreServer;
use common_base::Plugins;
use common_config::Configurable;
#[cfg(any(feature = "pg_kvbackend", feature = "mysql_kvbackend"))]
use common_meta::distributed_time_constants::META_LEASE_SECS;
use common_meta::election::etcd::EtcdElection;
use common_meta::kv_backend::chroot::ChrootKvBackend;
use common_meta::kv_backend::etcd::EtcdStore;
use common_meta::kv_backend::memory::MemoryKvBackend;
use common_meta::kv_backend::{KvBackendRef, ResettableKvBackendRef};
use common_telemetry::info;
use either::Either;
use servers::configurator::GrpcRouterConfiguratorRef;
use servers::http::{ExtraHttpRouterProviders, HttpServer, HttpServerBuilder};
use servers::metrics_handler::MetricsHandler;
use servers::server::Server;
use snafu::ResultExt;
use tokio::net::TcpListener;
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::{Mutex, oneshot};
use tonic::codec::CompressionEncoding;
use tonic::transport::server::{Router, TcpIncoming};

use crate::cluster::{MetaPeerClientBuilder, MetaPeerClientRef};
use crate::error::OtherSnafu;
use crate::metasrv::builder::MetasrvBuilder;
use crate::metasrv::{
    BackendImpl, ElectionRef, Metasrv, MetasrvOptions, SelectTarget, SelectorFactoryContext,
    SelectorFactoryRef, SelectorRef,
};
use crate::selector::lease_based::LeaseBasedSelector;
use crate::selector::load_based::LoadBasedSelector;
use crate::selector::round_robin::RoundRobinSelector;
use crate::selector::weight_compute::RegionNumsBasedWeightCompute;
use crate::selector::{Selector, SelectorType};
use crate::service::admin;
use crate::service::admin::builtin_admin_router;
use crate::utils::etcd::create_etcd_client_with_tls;
use crate::{Result, error};

pub struct MetasrvInstance {
    metasrv: Arc<Metasrv>,

    http_server: Either<Option<HttpServerBuilder>, HttpServer>,

    opts: MetasrvOptions,

    signal_sender: Option<Sender<()>>,

    plugins: Plugins,

    /// gRPC serving state receiver. Only present if the gRPC server is started.
    serve_state: Arc<Mutex<Option<oneshot::Receiver<Result<()>>>>>,

    /// gRPC bind addr
    bind_addr: Option<SocketAddr>,
}

impl MetasrvInstance {
    pub async fn new(metasrv: Metasrv) -> Result<MetasrvInstance> {
        let opts = metasrv.options().clone();
        let plugins = metasrv.plugins().clone();
        let metasrv = Arc::new(metasrv);

        let extra_routers = builtin_admin_router(metasrv.clone());

        let mut builder = HttpServerBuilder::new(opts.http.clone())
            .with_metrics_handler(MetricsHandler)
            .with_greptime_config_options(opts.to_toml().context(error::TomlFormatSnafu)?);
        builder = builder.with_extra_router(extra_routers);
        if let Some(provider) = plugins.get::<auth::UserProviderRef>() {
            let checker = plugins
                .get::<auth::PermissionCheckerRef>()
                .unwrap_or_else(auth::DefaultPermissionChecker::arc);
            builder = builder
                .with_user_provider(provider)
                .with_admin_checker(checker);
        }

        // put metasrv into plugins for later use
        plugins.insert::<Arc<Metasrv>>(metasrv.clone());
        Ok(MetasrvInstance {
            metasrv,
            http_server: Either::Left(Some(builder)),
            opts,
            signal_sender: None,
            plugins,
            serve_state: Default::default(),
            bind_addr: None,
        })
    }

    pub async fn start(&mut self) -> Result<()> {
        self.metasrv.ensure_repartition_gc_enabled().await?;

        if let Some(builder) = self.http_server.as_mut().left()
            && let Some(mut builder) = builder.take()
        {
            if let Some(providers) = self.plugins.get::<ExtraHttpRouterProviders>() {
                for provider in providers.iter() {
                    builder = builder.with_extra_router(provider.router());
                }
            }
            let mut server = builder.build();

            let addr = self.opts.http.addr.parse().context(error::ParseAddrSnafu {
                addr: &self.opts.http.addr,
            })?;
            info!("starting http server at {}", addr);
            server.start(addr).await.context(error::StartHttpSnafu)?;

            self.http_server = Either::Right(server);
        } else {
            // If the http server builder is not present, the Metasrv has to be called "start"
            // already, regardless of the startup was successful or not. Return an `Ok` here for
            // simplicity.
            return Ok(());
        };

        self.metasrv.try_start_after_gc_check().await?;

        let (tx, rx) = mpsc::channel::<()>(1);

        self.signal_sender = Some(tx);

        // Start gRPC server with admin services for backward compatibility
        let grpc_start = async {
            let mut router = router(self.metasrv.clone());
            if let Some(configurator) = self
                .metasrv
                .plugins()
                .get::<GrpcRouterConfiguratorRef<()>>()
            {
                router = configurator
                    .configure_grpc_router(router, ())
                    .await
                    .context(OtherSnafu)?;
            }

            let (serve_state_tx, serve_state_rx) = oneshot::channel();

            let socket_addr = bootstrap_metasrv_with_router(
                &self.opts.grpc.bind_addr,
                router,
                serve_state_tx,
                rx,
            )
            .await?;

            Ok((socket_addr, serve_state_rx))
        }
        .await;

        let (socket_addr, serve_state_rx) = match grpc_start {
            Ok(started) => started,
            Err(err) => {
                self.metasrv.stop_leadership_change_notifier().await;
                return Err(err);
            }
        };

        self.bind_addr = Some(socket_addr);

        *self.serve_state.lock().await = Some(serve_state_rx);
        Ok(())
    }

    pub async fn shutdown(&self) -> Result<()> {
        if let Some(mut rx) = self.serve_state.lock().await.take()
            && let Ok(Err(err)) = rx.try_recv()
        {
            common_telemetry::error!(err; "Metasrv start failed")
        }
        if let Some(signal) = &self.signal_sender
            && let Err(err) = signal
                .send(())
                .await
                .context(error::SendShutdownSignalSnafu)
        {
            self.metasrv.stop_leadership_change_notifier().await;
            return Err(err);
        }
        self.metasrv.shutdown().await?;

        if let Some(http_server) = self.http_server.as_ref().right() {
            http_server
                .shutdown()
                .await
                .context(error::ShutdownServerSnafu {
                    server: http_server.name(),
                })?;
        }
        Ok(())
    }

    pub fn plugins(&self) -> Plugins {
        self.plugins.clone()
    }

    pub fn get_inner(&self) -> &Metasrv {
        &self.metasrv
    }
    pub fn bind_addr(&self) -> &Option<SocketAddr> {
        &self.bind_addr
    }

    pub fn mut_http_server(&mut self) -> &mut Either<Option<HttpServerBuilder>, HttpServer> {
        &mut self.http_server
    }

    pub fn http_server(&self) -> Option<&HttpServer> {
        self.http_server.as_ref().right()
    }
}

pub async fn bootstrap_metasrv_with_router(
    bind_addr: &str,
    router: Router,
    serve_state_tx: oneshot::Sender<Result<()>>,
    mut shutdown_rx: Receiver<()>,
) -> Result<SocketAddr> {
    let listener = TcpListener::bind(bind_addr)
        .await
        .context(error::TcpBindSnafu { addr: bind_addr })?;

    let real_bind_addr = listener
        .local_addr()
        .context(error::TcpBindSnafu { addr: bind_addr })?;

    info!("gRPC server is bound to: {}", real_bind_addr);

    let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));

    let _handle = common_runtime::spawn_global(async move {
        let result = router
            .serve_with_incoming_shutdown(incoming, async {
                let _ = shutdown_rx.recv().await;
            })
            .await
            .inspect_err(|err| common_telemetry::error!(err;"Failed to start metasrv"))
            .context(error::StartGrpcSnafu);
        let _ = serve_state_tx.send(result);
    });

    Ok(real_bind_addr)
}

#[macro_export]
macro_rules! add_compressed_service {
    ($builder:expr, $server:expr, $grpc_config:expr) => {
        $builder.add_service(
            $server
                .accept_compressed(CompressionEncoding::Gzip)
                .accept_compressed(CompressionEncoding::Zstd)
                .send_compressed(CompressionEncoding::Gzip)
                .send_compressed(CompressionEncoding::Zstd)
                .max_decoding_message_size($grpc_config.max_recv_message_size)
                .max_encoding_message_size($grpc_config.max_send_message_size),
        )
    };
}

pub fn router(metasrv: Arc<Metasrv>) -> Router {
    let mut router = tonic::transport::Server::builder()
        // for admin services
        .accept_http1(true)
        // For quick network failures detection.
        .http2_keepalive_interval(Some(metasrv.options().grpc.http2_keep_alive_interval))
        .http2_keepalive_timeout(Some(metasrv.options().grpc.http2_keep_alive_timeout));
    let grpc_config = metasrv.options().grpc.as_config();
    let router = add_compressed_service!(
        router,
        HeartbeatServer::from_arc(metasrv.clone()),
        grpc_config
    );
    let router =
        add_compressed_service!(router, StoreServer::from_arc(metasrv.clone()), grpc_config);
    let router = add_compressed_service!(
        router,
        ClusterServer::from_arc(metasrv.clone()),
        grpc_config
    );
    let router = add_compressed_service!(
        router,
        ProcedureServiceServer::from_arc(metasrv.clone()),
        grpc_config
    );
    let router =
        add_compressed_service!(router, ConfigServer::from_arc(metasrv.clone()), grpc_config);
    router.add_service(admin::make_admin_service(metasrv))
}

pub async fn metasrv_builder(
    opts: &MetasrvOptions,
    plugins: &Plugins,
    kv_backend: Option<KvBackendRef>,
) -> Result<MetasrvBuilder> {
    let (mut kv_backend, election) = match (kv_backend, &opts.backend) {
        (Some(kv_backend), _) => (kv_backend, None),
        (None, BackendImpl::MemoryStore) => (Arc::new(MemoryKvBackend::new()) as _, None),
        (None, BackendImpl::EtcdStore) => {
            let etcd_client = create_etcd_client_with_tls(
                &opts.store_addrs,
                &opts.backend_client,
                opts.backend_tls.as_ref(),
            )
            .await?;
            let kv_backend = EtcdStore::with_etcd_client(etcd_client.clone(), opts.max_txn_ops);
            let election = EtcdElection::with_etcd_client(
                &opts.grpc.server_addr,
                etcd_client,
                opts.store_key_prefix.clone(),
            )
            .await
            .context(error::KvBackendSnafu)?;

            (kv_backend, Some(election))
        }
        #[cfg(feature = "pg_kvbackend")]
        (None, BackendImpl::PostgresStore) => {
            use std::time::Duration;

            use common_meta::distributed_time_constants::POSTGRES_KEEP_ALIVE_SECS;
            use common_meta::election::CANDIDATE_LEASE_SECS;
            use deadpool_postgres::{Config, ManagerConfig, RecyclingMethod};

            use crate::utils::postgres::{build_postgres_election, build_postgres_kv_backend};

            let candidate_lease_ttl = Duration::from_secs(CANDIDATE_LEASE_SECS);
            let meta_lease_ttl = Duration::from_secs(META_LEASE_SECS);

            let mut cfg = Config::new();
            cfg.keepalives = Some(true);
            cfg.keepalives_idle = Some(Duration::from_secs(POSTGRES_KEEP_ALIVE_SECS));
            cfg.manager = Some(ManagerConfig {
                recycling_method: RecyclingMethod::Verified,
            });

            let election = build_postgres_election(
                &opts.store_addrs,
                Some(cfg.clone()),
                opts.backend_tls.clone(),
                opts.grpc.server_addr.clone(),
                opts.store_key_prefix.clone(),
                candidate_lease_ttl,
                meta_lease_ttl,
                opts.meta_schema_name.as_deref(),
                &opts.meta_table_name,
                opts.meta_election_lock_id,
            )
            .await?;

            let kv_backend: KvBackendRef = build_postgres_kv_backend(
                &opts.store_addrs,
                Some(cfg),
                opts.backend_tls.clone(),
                opts.meta_schema_name.as_deref(),
                &opts.meta_table_name,
                opts.max_txn_ops,
                opts.auto_create_schema,
            )
            .await?;

            (kv_backend, Some(election))
        }
        #[cfg(feature = "mysql_kvbackend")]
        (None, BackendImpl::MysqlStore) => {
            use std::time::Duration;

            use common_meta::election::CANDIDATE_LEASE_SECS;

            use crate::utils::mysql::{build_mysql_election, build_mysql_kv_backend};

            let kv_backend: KvBackendRef = build_mysql_kv_backend(
                &opts.store_addrs,
                opts.backend_tls.as_ref(),
                &opts.meta_table_name,
                opts.max_txn_ops,
            )
            .await?;
            // Since election will acquire a lock of the table, we need a separate table for election.
            let election_table_name = opts.meta_table_name.clone() + "_election";
            let innode_lock_wait_timeout = Duration::from_secs(META_LEASE_SECS / 2);
            let meta_lease_ttl = Duration::from_secs(META_LEASE_SECS);
            let candidate_lease_ttl = Duration::from_secs(CANDIDATE_LEASE_SECS);

            let election = build_mysql_election(
                &opts.store_addrs,
                opts.backend_tls.as_ref(),
                opts.grpc.server_addr.clone(),
                opts.store_key_prefix.clone(),
                candidate_lease_ttl,
                meta_lease_ttl,
                &election_table_name,
                innode_lock_wait_timeout,
            )
            .await?;
            (kv_backend, Some(election))
        }
    };

    if !opts.store_key_prefix.is_empty() {
        info!(
            "using chroot kv backend with prefix: {prefix}",
            prefix = opts.store_key_prefix
        );
        kv_backend = Arc::new(ChrootKvBackend::new(
            opts.store_key_prefix.clone().into_bytes(),
            kv_backend,
        ))
    }

    let in_memory = Arc::new(MemoryKvBackend::new()) as ResettableKvBackendRef;
    let meta_peer_client = build_default_meta_peer_client(&election, &in_memory);

    let base_selector: Arc<
        dyn Selector<
                Context = crate::metasrv::SelectorContext,
                Output = Vec<common_meta::peer::Peer>,
            >,
    > = match opts.selector {
        SelectorType::LoadBased => Arc::new(LoadBasedSelector::new(
            RegionNumsBasedWeightCompute,
            meta_peer_client.clone(),
        )) as SelectorRef,
        SelectorType::LeaseBased => Arc::new(LeaseBasedSelector) as SelectorRef,
        SelectorType::RoundRobin => {
            Arc::new(RoundRobinSelector::new(SelectTarget::Datanode)) as SelectorRef
        }
    };
    info!(
        "Using selector from options, selector type: {}",
        opts.selector.as_ref()
    );

    let selector = if let Some(factory) = plugins.get::<SelectorFactoryRef>() {
        info!("Building selector from plugin factory");
        factory.build(SelectorFactoryContext {
            metasrv_options: opts.clone(),
            meta_peer_client: meta_peer_client.clone(),
            in_memory: in_memory.clone(),
            election: election.clone(),
            base_selector,
        })
    } else {
        base_selector
    };

    Ok(MetasrvBuilder::new()
        .options(opts.clone())
        .kv_backend(kv_backend)
        .in_memory(in_memory)
        .selector(selector)
        .election(election)
        .meta_peer_client(meta_peer_client))
}

pub(crate) fn build_default_meta_peer_client(
    election: &Option<ElectionRef>,
    in_memory: &ResettableKvBackendRef,
) -> MetaPeerClientRef {
    MetaPeerClientBuilder::default()
        .election(election.clone())
        .in_memory(in_memory.clone())
        .build()
        .map(Arc::new)
        // Safety: all required fields set at initialization
        .unwrap()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::routing::get;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use servers::http::{ExtraHttpRouterProvider, ExtraHttpRouterProviderRef};
    use tower::ServiceExt;

    use super::*;
    use crate::metasrv::{SelectorFactory, SelectorFactoryContext};
    use crate::procedure::repartition::gc_requirement::RepartitionGcRequirementManager;

    struct RecordingSelectorFactory {
        called: Arc<AtomicBool>,
    }

    impl SelectorFactory for RecordingSelectorFactory {
        fn build(&self, ctx: SelectorFactoryContext) -> SelectorRef {
            self.called.store(true, Ordering::Relaxed);
            ctx.base_selector
        }
    }

    #[tokio::test]
    async fn metasrv_builder_builds_load_based_selector_from_plugin_factory() {
        let called = Arc::new(AtomicBool::new(false));
        let plugins = Plugins::new();
        plugins.insert(Arc::new(RecordingSelectorFactory {
            called: called.clone(),
        }) as SelectorFactoryRef);
        let opts = MetasrvOptions {
            selector: SelectorType::LoadBased,
            ..Default::default()
        };

        metasrv_builder(
            &opts,
            &plugins,
            Some(Arc::new(MemoryKvBackend::new()) as KvBackendRef),
        )
        .await
        .unwrap();

        assert!(called.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn gc_requirement_is_checked_before_http_server_start() {
        let kv_backend: KvBackendRef = Arc::new(MemoryKvBackend::new());
        RepartitionGcRequirementManager::new(kv_backend.clone())
            .require_gc()
            .await
            .unwrap();

        let opts = MetasrvOptions {
            enable_telemetry: false,
            ..Default::default()
        };
        let metasrv = MetasrvBuilder::new()
            .options(opts)
            .kv_backend(kv_backend)
            .build()
            .await
            .unwrap();
        let mut instance = MetasrvInstance::new(metasrv).await.unwrap();

        let err = instance.start().await.unwrap_err();
        assert!(matches!(err, error::Error::RepartitionGcRequired { .. }));
        assert!(instance.http_server().is_none());
        assert!(matches!(instance.mut_http_server(), Either::Left(Some(_))));
    }

    struct TestExtraHttpRouterProvider;

    impl ExtraHttpRouterProvider for TestExtraHttpRouterProvider {
        fn router(&self) -> axum::Router {
            axum::Router::new().route(
                "/test-extra-http-router",
                get(|| async { StatusCode::NO_CONTENT }),
            )
        }
    }

    #[tokio::test]
    async fn test_metasrv_add_extra_http_router() -> Result<()> {
        let mut opts = MetasrvOptions::default();
        opts.grpc.bind_addr = "127.0.0.1:0".to_string();
        opts.http.addr = "127.0.0.1:0".to_string();
        opts.enable_telemetry = false;

        let plugins = Plugins::new();
        let mut providers = ExtraHttpRouterProviders::new();
        providers.add(Arc::new(TestExtraHttpRouterProvider) as ExtraHttpRouterProviderRef);
        plugins.insert(providers);

        let metasrv = MetasrvBuilder::new()
            .options(opts)
            .plugins(plugins)
            .build()
            .await?;
        let mut instance = MetasrvInstance::new(metasrv).await?;
        instance.start().await?;

        let response = instance
            .http_server()
            .unwrap()
            .make_app()
            .oneshot(
                Request::get("/test-extra-http-router")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(StatusCode::NO_CONTENT, response.status());
        instance.shutdown().await?;
        Ok(())
    }

    async fn build_no_election_instance_with_listener(
        grpc_bind_addr: String,
    ) -> (
        MetasrvInstance,
        Arc<crate::test_util::RecordingLeadershipListener>,
        crate::gc::GcTickerRef,
    ) {
        use common_meta::leadership_notifier::{
            DefaultLeadershipChangeNotifierCustomizer, LeadershipChangeNotifierCustomizerRef,
        };

        let mut opts = MetasrvOptions {
            enable_telemetry: false,
            ..Default::default()
        };
        opts.grpc.bind_addr = grpc_bind_addr;
        opts.http.addr = "127.0.0.1:0".to_string();
        opts.gc.enable = true;

        let listener = Arc::new(crate::test_util::RecordingLeadershipListener::default());
        let customizer: LeadershipChangeNotifierCustomizerRef =
            Arc::new(DefaultLeadershipChangeNotifierCustomizer::new());
        customizer.add_listener(listener.clone());
        let plugins = Plugins::new();
        plugins.insert(customizer);

        let metasrv = MetasrvBuilder::new()
            .options(opts)
            .plugins(plugins)
            .build()
            .await
            .unwrap();
        let gc_ticker = metasrv.gc_ticker().unwrap();
        let instance = MetasrvInstance::new(metasrv).await.unwrap();
        (instance, listener, gc_ticker)
    }

    #[tokio::test]
    async fn test_metasrv_instance_stops_listeners_when_grpc_bind_fails() {
        let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let occupied_addr = occupied.local_addr().unwrap();

        let (mut instance, listener, gc_ticker) =
            build_no_election_instance_with_listener(occupied_addr.to_string()).await;

        let err = instance.start().await.unwrap_err();
        assert!(matches!(err, error::Error::TcpBind { .. }));
        assert!(instance.get_inner().started().load(Ordering::Acquire));
        assert_eq!(listener.starts(), 1);
        assert_eq!(listener.stops(), 1);
        assert!(gc_ticker.tick_handle.lock().unwrap().is_none());

        let shutdown_err = instance.shutdown().await.unwrap_err();
        assert!(matches!(
            shutdown_err,
            error::Error::SendShutdownSignal { .. }
        ));
        assert!(instance.get_inner().started().load(Ordering::Acquire));
        assert_eq!(listener.stops(), 1);

        instance.get_inner().shutdown().await.unwrap();
        instance.http_server().unwrap().shutdown().await.unwrap();
        assert!(!instance.get_inner().started().load(Ordering::Acquire));
        assert_eq!(listener.stops(), 1);
        drop(occupied);
    }

    #[tokio::test]
    async fn test_metasrv_instance_stops_listeners_when_grpc_configurator_fails() {
        struct FailingGrpcRouterConfigurator;

        #[async_trait::async_trait]
        impl servers::configurator::GrpcRouterConfigurator<()> for FailingGrpcRouterConfigurator {
            async fn configure_grpc_router(
                &self,
                _route: Router,
                _ctx: (),
            ) -> std::result::Result<Router, common_error::ext::BoxedError> {
                Err(common_error::ext::BoxedError::new(
                    error::UnexpectedSnafu {
                        violated: "injected grpc router configurator failure",
                    }
                    .build(),
                ))
            }
        }

        let (mut instance, listener, gc_ticker) =
            build_no_election_instance_with_listener("127.0.0.1:0".to_string()).await;
        instance
            .plugins()
            .insert::<GrpcRouterConfiguratorRef<()>>(Arc::new(FailingGrpcRouterConfigurator));

        let err = instance.start().await.unwrap_err();
        assert!(
            matches!(
                err,
                error::Error::Other { ref source, .. }
                    if source
                        .to_string()
                        .contains("injected grpc router configurator failure")
            ),
            "unexpected error: {err:?}"
        );
        assert!(instance.get_inner().started().load(Ordering::Acquire));
        assert_eq!(listener.starts(), 1);
        assert_eq!(listener.stops(), 1);
        assert!(gc_ticker.tick_handle.lock().unwrap().is_none());

        instance.get_inner().shutdown().await.unwrap();
        instance.http_server().unwrap().shutdown().await.unwrap();
        assert_eq!(listener.stops(), 1);
    }

    #[tokio::test]
    async fn test_metasrv_instance_shutdown_stops_listeners_when_grpc_signal_channel_closed() {
        let (mut instance, listener, gc_ticker) =
            build_no_election_instance_with_listener("127.0.0.1:0".to_string()).await;

        instance.start().await.unwrap();
        assert_eq!(listener.starts(), 1);
        assert_eq!(listener.stops(), 0);
        assert!(gc_ticker.tick_handle.lock().unwrap().is_some());

        let signal_sender = instance
            .signal_sender
            .as_ref()
            .expect("start should install gRPC shutdown signal sender");
        signal_sender.send(()).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), signal_sender.closed())
            .await
            .expect("gRPC shutdown receiver should close after receiving signal");

        let err = instance.shutdown().await.unwrap_err();
        assert!(matches!(err, error::Error::SendShutdownSignal { .. }));
        assert!(instance.get_inner().started().load(Ordering::Acquire));
        assert_eq!(listener.starts(), 1);
        assert_eq!(listener.stops(), 1);
        assert!(gc_ticker.tick_handle.lock().unwrap().is_none());

        instance.get_inner().shutdown().await.unwrap();
        instance.http_server().unwrap().shutdown().await.unwrap();
        assert_eq!(listener.stops(), 1);
    }
}
