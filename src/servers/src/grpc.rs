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
pub mod prom_query_gateway;

pub use servers_api::grpc::{
    FlightCompression, GrpcOptions, GrpcServerConfig, context_auth, flight, frontend_grpc_handler,
    greptime_handler, memory_limit, region_server,
};
use servers_api::grpc::{TonicResult, database};

use std::any::Any;
use std::net::SocketAddr;

use api::v1::health_check_server::{HealthCheck, HealthCheckServer};
use api::v1::{HealthCheckRequest, HealthCheckResponse};
use async_trait::async_trait;
use common_telemetry::{error, info, warn};
use futures::StreamExt;
use http::{HeaderName, Method};
use otel_arrow_rust::proto::opentelemetry::arrow::v1::arrow_metrics_service_server::ArrowMetricsServiceServer;
use servers_api::error::{AlreadyStartedSnafu, Result, StartGrpcSnafu, TcpBindSnafu};
use snafu::ResultExt;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::sync::oneshot::{self, Sender};
use tokio::task::JoinHandle;
use tonic::service::Routes;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::ServerTlsConfig;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response};
use tonic_reflection::server::v1::{ServerReflection, ServerReflectionServer};
use tower_http::cors::{AllowHeaders, CorsLayer};

use crate::grpc::memory_limit::MemoryLimiterExtensionService;
use crate::http::cors_allow_origin;
use crate::install_default_crypto_provider;
use crate::metrics::MetricsMiddlewareLayer;
use crate::otel_arrow::{HeaderInterceptor, OtelArrowServiceHandler};

/// Matches hyper's default limit (RUSTSEC-2024-0003). tonic 0.14.3+ passes its own
/// default of `None` to hyper, which removes the limit unless it is set explicitly.
pub const HTTP2_MAX_LOCAL_ERROR_RESET_STREAMS: usize = 1024;
use crate::query_handler::OpenTelemetryProtocolHandlerRef;
use crate::server::{Server, drain_serve_task};

/// The wrapped OTLP Arrow service type used by [`GrpcServer`].
type OtelArrowService = MemoryLimiterExtensionService<
    InterceptedService<
        ArrowMetricsServiceServer<OtelArrowServiceHandler<OpenTelemetryProtocolHandlerRef>>,
        HeaderInterceptor,
    >,
>;

pub struct GrpcServer {
    // states
    shutdown_tx: Mutex<Option<Sender<()>>>,
    /// The task serving connections; [Server::shutdown] waits for it to drain.
    serve_task: Mutex<Option<JoinHandle<()>>>,
    // handlers
    routes: Mutex<Option<Routes>>,
    // tls config
    tls_config: Option<ServerTlsConfig>,
    // Otel arrow service
    otel_arrow_service: Mutex<Option<OtelArrowService>>,
    bind_addr: Option<SocketAddr>,
    name: Option<String>,
    config: GrpcServerConfig,
    /// `None` disables CORS.
    cors_allowed_origins: Option<Vec<String>>,
}

impl GrpcServer {
    fn cors_layer(&self) -> Result<Option<CorsLayer>> {
        let Some(allowed_origins) = &self.cors_allowed_origins else {
            return Ok(None);
        };
        let layer = CorsLayer::new()
            .allow_methods([Method::POST])
            .allow_origin(cors_allow_origin(allowed_origins)?)
            .allow_headers(AllowHeaders::any())
            // Trailers-only responses (most errors) carry `grpc-status` in HTTP
            // headers, which browsers hide unless exposed.
            .expose_headers([
                HeaderName::from_static("grpc-status"),
                HeaderName::from_static("grpc-message"),
                HeaderName::from_static("grpc-status-details-bin"),
            ]);
        Ok(Some(layer))
    }

    pub fn create_healthcheck_service(&self) -> HealthCheckServer<impl HealthCheck> {
        HealthCheckServer::new(HealthCheckHandler)
    }

    pub fn create_reflection_service(&self) -> ServerReflectionServer<impl ServerReflection> {
        tonic_reflection::server::Builder::configure()
            .register_encoded_file_descriptor_set(api::v1::GREPTIME_GRPC_DESC)
            .with_service_name("greptime.v1.GreptimeDatabase")
            .with_service_name("greptime.v1.HealthCheck")
            .with_service_name("greptime.v1.RegionServer")
            .build_v1()
            .inspect_err(|e| {
                common_telemetry::error!(e; "Failed to build gRPC reflection server");
            })
            .unwrap()
    }
}

pub struct HealthCheckHandler;

#[async_trait]
impl HealthCheck for HealthCheckHandler {
    async fn health_check(
        &self,
        _req: Request<HealthCheckRequest>,
    ) -> TonicResult<Response<HealthCheckResponse>> {
        Ok(Response::new(HealthCheckResponse {}))
    }
}

pub const GRPC_SERVER: &str = "GRPC_SERVER";

#[async_trait]
impl Server for GrpcServer {
    async fn shutdown(&self) -> Result<()> {
        if let Some(tx) = self.shutdown_tx.lock().await.take()
            && tx.send(()).is_err()
        {
            info!("Receiver dropped, the grpc server has already exited");
        }
        let serve_task = self.serve_task.lock().await.take();
        if let Some(serve_task) = serve_task {
            drain_serve_task(self.name(), serve_task).await;
        }
        info!("Shutdown grpc server");

        Ok(())
    }

    async fn start(&mut self, addr: SocketAddr) -> Result<()> {
        let routes = {
            let mut routes = self.routes.lock().await;
            let Some(routes) = routes.take() else {
                return AlreadyStartedSnafu {
                    server: self.name(),
                }
                .fail();
            };
            routes
        };

        let (tx, rx) = oneshot::channel();
        let (incoming, addr) = {
            let mut shutdown_tx = self.shutdown_tx.lock().await;
            let listener = TcpListener::bind(addr)
                .await
                .context(TcpBindSnafu { addr })?;
            let addr = listener.local_addr().context(TcpBindSnafu { addr })?;
            let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
            info!("gRPC server(name={}) is bound to {}", self.name(), addr);

            *shutdown_tx = Some(tx);

            (incoming, addr)
        };

        let cors_layer = self.cors_layer()?;

        // `Server::layer` prepends, so the first layer added is outermost. CORS must
        // sit outside `GrpcWebLayer`, which rejects the `OPTIONS` preflight with a 400.
        let middleware_layer = tower::ServiceBuilder::new()
            .layer(MetricsMiddlewareLayer)
            .option_layer(cors_layer)
            .into_inner();

        let mut builder = tonic::transport::Server::builder()
            .accept_http1(true)
            .http2_max_local_error_reset_streams(Some(HTTP2_MAX_LOCAL_ERROR_RESET_STREAMS))
            .layer(middleware_layer)
            .layer(tonic_web::GrpcWebLayer::new());

        if let Some(tls_config) = self.tls_config.clone() {
            // tonic builds the underlying rustls server config here, which requires a
            // process-level crypto provider to be installed first.
            if let Err(err) = install_default_crypto_provider() {
                warn!("Failed to install default rustls crypto provider: {err}");
            }
            builder = builder.tls_config(tls_config).context(StartGrpcSnafu)?;
        }

        if let Some(max_connection_age) = self.config.max_connection_age {
            builder = builder.max_connection_age(max_connection_age);
        }

        let mut builder = builder
            .add_routes(routes)
            .add_service(self.create_healthcheck_service())
            .add_service(self.create_reflection_service());

        if let Some(otel_arrow_service) = self.otel_arrow_service.lock().await.take() {
            builder = builder.add_service(otel_arrow_service);
        }

        // tonic keeps `incoming` until every connection has closed, so a shutdown signal
        // alone leaves the listener open: new connections queue in the kernel unserved
        // and are reset when it finally drops. Ending the stream drops the listener at
        // once, so new connections are refused while in-flight requests drain.
        let incoming = futures::stream::unfold(
            (Box::pin(incoming), rx),
            |(mut incoming, mut rx)| async move {
                tokio::select! {
                    _ = &mut rx => None,
                    conn = incoming.next() => conn.map(|conn| (conn, (incoming, rx))),
                }
            },
        );
        let serve_task = common_runtime::spawn_global(async move {
            if let Err(e) = builder
                .serve_with_incoming_shutdown(incoming, std::future::pending::<()>())
                .await
                .context(StartGrpcSnafu)
            {
                error!(e; "GRPC serve error");
            }
        });
        *self.serve_task.lock().await = Some(serve_task);

        self.bind_addr = Some(addr);
        Ok(())
    }

    fn name(&self) -> &str {
        if let Some(name) = &self.name {
            name
        } else {
            GRPC_SERVER
        }
    }

    fn bind_addr(&self) -> Option<SocketAddr> {
        self.bind_addr
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};

    use common_runtime::Runtime;
    use common_runtime::runtime::{BuilderBuild, RuntimeTrait};
    use http::header::{
        ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
        ACCESS_CONTROL_EXPOSE_HEADERS, ACCESS_CONTROL_REQUEST_HEADERS,
        ACCESS_CONTROL_REQUEST_METHOD, CONTENT_TYPE, ORIGIN,
    };
    use http::{HeaderName, Method, StatusCode};

    use super::{GrpcServer, GrpcServerConfig};
    use crate::grpc::builder::GrpcServerBuilder;
    use crate::server::Server;

    /// The returned server owns the shutdown sender and must outlive the requests.
    async fn start_test_grpc_server(
        cors_allowed_origins: Option<Vec<String>>,
    ) -> (GrpcServer, SocketAddr) {
        let runtime = Runtime::builder().build().unwrap();
        let mut builder = GrpcServerBuilder::new(GrpcServerConfig::default(), runtime);
        if let Some(origins) = cors_allowed_origins {
            builder = builder.with_cors(origins);
        }
        let mut server = builder.build();
        server
            .start(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .unwrap();
        let addr = server.bind_addr().unwrap();
        (server, addr)
    }

    const TEST_PATH: &str = "greptime.v1.HealthCheck/Check";

    async fn send_preflight(addr: SocketAddr, origin: &str) -> reqwest::Response {
        reqwest::Client::new()
            .request(Method::OPTIONS, format!("http://{addr}/{TEST_PATH}"))
            .header(ORIGIN, origin)
            .header(ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .header(ACCESS_CONTROL_REQUEST_HEADERS, "content-type,x-grpc-web")
            .send()
            .await
            .unwrap()
    }

    /// The path is not served, so the response is a trailers-only `Unimplemented`.
    async fn send_grpc_web_call(addr: SocketAddr, origin: &str) -> reqwest::Response {
        reqwest::Client::new()
            .post(format!("http://{addr}/{TEST_PATH}"))
            .header(ORIGIN, origin)
            .header(CONTENT_TYPE, "application/grpc-web+proto")
            .header("x-grpc-web", "1")
            // Empty gRPC-Web frame: 1-byte compression flag + 4-byte length.
            .body(vec![0u8; 5])
            .send()
            .await
            .unwrap()
    }

    fn header(response: &reqwest::Response, name: HeaderName) -> Option<&str> {
        response.headers().get(name).map(|v| v.to_str().unwrap())
    }

    #[tokio::test]
    async fn test_grpc_web_cors_preflight() {
        let (_server, addr) = start_test_grpc_server(Some(Vec::new())).await;

        let response = send_preflight(addr, "https://example.com").await;

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(header(&response, ACCESS_CONTROL_ALLOW_ORIGIN), Some("*"));
        assert_eq!(header(&response, ACCESS_CONTROL_ALLOW_HEADERS), Some("*"));
        // Lists the method of the actual call, not `OPTIONS`.
        assert_eq!(
            header(&response, ACCESS_CONTROL_ALLOW_METHODS),
            Some("POST")
        );
    }

    #[tokio::test]
    async fn test_grpc_web_cors_expose_headers() {
        let (_server, addr) = start_test_grpc_server(Some(Vec::new())).await;

        let response = send_grpc_web_call(addr, "https://example.com").await;

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(header(&response, ACCESS_CONTROL_ALLOW_ORIGIN), Some("*"));
        // Premise: the response is trailers-only.
        assert_eq!(
            header(&response, HeaderName::from_static("grpc-status")),
            Some("12")
        );
        let expose_headers = header(&response, ACCESS_CONTROL_EXPOSE_HEADERS).unwrap();
        for name in ["grpc-status", "grpc-message", "grpc-status-details-bin"] {
            assert!(expose_headers.contains(name), "{expose_headers}");
        }
    }

    #[tokio::test]
    async fn test_grpc_web_cors_custom_origins() {
        let (_server, addr) =
            start_test_grpc_server(Some(vec!["https://example.com".to_string()])).await;

        let response = send_preflight(addr, "https://example.com").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            header(&response, ACCESS_CONTROL_ALLOW_ORIGIN),
            Some("https://example.com")
        );

        // A disallowed origin still gets a 200, just without allow-origin; the
        // browser does the blocking.
        let response = send_preflight(addr, "https://notallowed.com").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(header(&response, ACCESS_CONTROL_ALLOW_ORIGIN), None);
    }

    #[tokio::test]
    async fn test_grpc_web_cors_disabled() {
        let (_server, addr) = start_test_grpc_server(None).await;

        let response = send_preflight(addr, "https://example.com").await;

        // Without CORS, `GrpcWebLayer` rejects the preflight.
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(header(&response, ACCESS_CONTROL_ALLOW_ORIGIN), None);
    }
}

#[cfg(test)]
mod flight_tests {
    use super::builder::GrpcServerBuilder;
    use super::flight::PutRecordBatchRequestStream;
    use super::greptime_handler::GreptimeRequestHandler;
    use super::{FlightCompression, GrpcServerConfig};
    use crate::error::Result;
    use crate::query_handler::grpc::GrpcQueryHandler;
    use crate::server::Server;
    use api::v1::greptime_request::Request as QueryRequest;
    use async_trait::async_trait;
    use client::{Client, Database, OutputData};
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use common_grpc::flight::do_put::DoPutResponse;
    use common_query::Output;
    use common_recordbatch::{RecordBatch, RecordBatchStreamWrapper};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::vectors::{Int32Vector, StringVector, VectorRef};
    use futures::stream::{self, BoxStream, StreamExt};
    use session::context::QueryContextRef;
    use std::net::{Ipv4Addr, SocketAddr};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Notify;
    struct MismatchedBatchQueryHandler;

    #[async_trait]
    impl GrpcQueryHandler for MismatchedBatchQueryHandler {
        async fn do_query(&self, _: QueryRequest, _: QueryContextRef) -> Result<Output> {
            let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
                "value",
                ConcreteDataType::int32_datatype(),
                false,
            )]));
            let column: VectorRef = Arc::new(Int32Vector::from_slice([1]));
            let first_batch = RecordBatch::new(schema.clone(), [column]);
            let batch_schema = schema.clone();
            let mismatched_batch = stream::once(async move {
                let column: VectorRef = Arc::new(StringVector::from_slice(&["wrong type"]));
                RecordBatch::new(batch_schema, [column])
            });
            let batches = Box::pin(stream::iter([first_batch]).chain(mismatched_batch));
            let batches = RecordBatchStreamWrapper::new(schema, batches);
            Ok(Output::new_with_stream(Box::pin(batches)))
        }

        fn handle_put_record_batch_stream(
            &self,
            _: PutRecordBatchRequestStream,
            _: QueryContextRef,
        ) -> BoxStream<'static, Result<DoPutResponse>> {
            Box::pin(stream::empty())
        }
    }

    #[tokio::test]
    async fn test_flight_schema_type_mismatch_after_batch() {
        let handler = GreptimeRequestHandler::new(
            Arc::new(MismatchedBatchQueryHandler),
            None,
            None,
            FlightCompression::default(),
        );
        let mut server =
            GrpcServerBuilder::new(GrpcServerConfig::default(), common_runtime::query_runtime())
                .flight_handler(Arc::new(handler))
                .build();
        server
            .start(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .unwrap();

        let client = Client::with_query_and_control_managers(
            Default::default(),
            Default::default(),
            vec![server.bind_addr().unwrap().to_string()],
        );
        let database = Database::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, client);
        let output = database.sql("SELECT 1").await.unwrap();
        let OutputData::Stream(mut batches) = output.data else {
            panic!("expected a Flight result stream");
        };
        assert_eq!(batches.next().await.unwrap().unwrap().num_rows(), 1);

        let error = batches.next().await.unwrap().unwrap_err();
        assert_eq!(error.status_code(), StatusCode::SchemaTypeMismatch);
        let message = error.output_msg();
        assert!(
            message.contains("Column 'value' type mismatch: expected Int32, got Utf8"),
            "{message}"
        );
        assert!(batches.next().await.is_none());
        server.shutdown().await.unwrap();
    }

    struct HoldingQueryHandler {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait]
    impl GrpcQueryHandler for HoldingQueryHandler {
        async fn do_query(&self, _: QueryRequest, _: QueryContextRef) -> Result<Output> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(Output::new_with_affected_rows(1))
        }

        fn handle_put_record_batch_stream(
            &self,
            _: PutRecordBatchRequestStream,
            _: QueryContextRef,
        ) -> BoxStream<'static, Result<DoPutResponse>> {
            Box::pin(stream::empty())
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_shutdown_waits_for_in_flight_requests() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let handler = GreptimeRequestHandler::new(
            Arc::new(HoldingQueryHandler {
                entered: entered.clone(),
                release: release.clone(),
            }),
            None,
            None,
            FlightCompression::default(),
        );
        let mut server =
            GrpcServerBuilder::new(GrpcServerConfig::default(), common_runtime::query_runtime())
                .flight_handler(Arc::new(handler))
                .build();
        server
            .start(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .unwrap();
        let addr = server.bind_addr().unwrap();
        let client = Client::with_query_and_control_managers(
            Default::default(),
            Default::default(),
            vec![addr.to_string()],
        );
        let server = Arc::new(server);

        let request = tokio::spawn(async move {
            let database = Database::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, client);
            database.sql("INSERT INTO t VALUES (1)").await
        });
        entered.notified().await;

        let shutdown = tokio::spawn({
            let server = server.clone();
            async move { server.shutdown().await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !shutdown.is_finished(),
            "shutdown returned while a request was in flight"
        );
        assert!(
            tokio::net::TcpStream::connect(addr).await.is_err(),
            "the listener accepts connections during the drain"
        );

        release.notify_one();
        shutdown.await.unwrap().unwrap();
        let output = request.await.unwrap().unwrap();
        assert!(matches!(output.data, OutputData::AffectedRows(1)));
    }
}
