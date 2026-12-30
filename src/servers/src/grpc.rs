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
use common_base::readable_size::ReadableSize;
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
use crate::query_handler::OpenTelemetryProtocolHandlerRef;
use crate::server::{Server, drain_serve_task};

/// Matches hyper's default limit (RUSTSEC-2024-0003). tonic 0.14.3+ passes its own
/// default of `None` to hyper, which removes the limit unless it is set explicitly.
pub const HTTP2_MAX_LOCAL_ERROR_RESET_STREAMS: usize = 1024;

const HTTP2_STREAM_WINDOW_ENV: &str = "GREPTIME_GRPC_INITIAL_STREAM_WINDOW_SIZE";
const HTTP2_CONNECTION_WINDOW_ENV: &str = "GREPTIME_GRPC_INITIAL_CONNECTION_WINDOW_SIZE";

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

impl GrpcServer {
    async fn start_with_http2_env(
        &mut self,
        addr: SocketAddr,
        get_env: impl Fn(&str) -> Option<String>,
    ) -> Result<()> {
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

        // Adaptive flow control would reset both values to 65,535. The connection
        // target controls WINDOW_UPDATE; it cannot revoke the initial 65,535 bytes.
        let stream_window =
            http2_window_size_from_env(&get_env, HTTP2_STREAM_WINDOW_ENV, 8 * 1024 * 1024);
        let connection_window =
            http2_window_size_from_env(&get_env, HTTP2_CONNECTION_WINDOW_ENV, 32 * 1024 * 1024);
        let mut builder = tonic::transport::Server::builder()
            .accept_http1(true)
            .initial_stream_window_size(stream_window)
            .initial_connection_window_size(connection_window)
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
        self.start_with_http2_env(addr, |name| std::env::var(name).ok())
            .await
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

fn http2_window_size_from_env(
    get_env: &impl Fn(&str) -> Option<String>,
    name: &str,
    default: u32,
) -> u32 {
    let Some(value) = get_env(name) else {
        return default;
    };
    parse_http2_window_size(&value).unwrap_or_else(|| {
        warn!("Invalid {name}={value:?}; using {default} bytes");
        default
    })
}

fn parse_http2_window_size(value: &str) -> Option<u32> {
    // HTTP/2 windows are 31-bit, and a zero window would stall incoming data.
    let bytes = value.parse::<ReadableSize>().ok()?.as_bytes();
    (1..=i32::MAX as u64)
        .contains(&bytes)
        .then_some(bytes as u32)
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};
    use std::time::Duration;

    use common_runtime::Runtime;
    use common_runtime::runtime::{BuilderBuild, RuntimeTrait};
    use http::header::{
        ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
        ACCESS_CONTROL_EXPOSE_HEADERS, ACCESS_CONTROL_REQUEST_HEADERS,
        ACCESS_CONTROL_REQUEST_METHOD, CONTENT_TYPE, ORIGIN,
    };
    use http::{HeaderName, Method, StatusCode};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::{
        GrpcServer, GrpcServerConfig, HTTP2_CONNECTION_WINDOW_ENV, HTTP2_STREAM_WINDOW_ENV,
        parse_http2_window_size,
    };
    use crate::grpc::builder::GrpcServerBuilder;
    use crate::server::Server;

    #[test]
    fn test_http2_window_size_units_and_limits() {
        for (value, expected) in [
            ("1", Some(1)),
            ("4M", Some(4 * 1024 * 1024)),
            ("16MiB", Some(16 * 1024 * 1024)),
            ("2147483647", Some(i32::MAX as u32)),
            ("2GiB", None),
            ("0", None),
            ("-1", None),
            ("invalid", None),
        ] {
            assert_eq!(parse_http2_window_size(value), expected, "{value}");
        }
    }

    /// Reads the server's advertised windows from the HTTP/2 handshake.
    async fn probe_http2_windows(addr: SocketAddr) -> (u32, u32) {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        // Client preface and an empty SETTINGS frame (RFC 9113 §3.4).
        stream
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00")
            .await
            .unwrap();
        let mut stream_window = None;
        let mut connection_window = None;
        loop {
            let mut header = [0; 9];
            stream.read_exact(&mut header).await.unwrap();
            let len = u32::from_be_bytes([0, header[0], header[1], header[2]]);
            let mut payload = vec![0; len as usize];
            stream.read_exact(&mut payload).await.unwrap();
            assert_eq!(&header[5..], &[0; 4]);
            match header[3] {
                0x04 => {
                    let (settings, remainder) = payload.as_chunks::<6>();
                    assert!(remainder.is_empty(), "truncated HTTP/2 setting");
                    for setting in settings {
                        // SETTINGS_INITIAL_WINDOW_SIZE (RFC 9113 §6.5.2).
                        if setting[..2] == [0, 4] {
                            stream_window =
                                Some(u32::from_be_bytes(setting[2..].try_into().unwrap()));
                        }
                    }
                }
                // All cases request a target large enough for an initial WINDOW_UPDATE.
                0x08 => {
                    connection_window =
                        Some(65_535 + u32::from_be_bytes(payload.try_into().unwrap()))
                }
                _ => {}
            }
            if let (Some(stream), Some(connection)) = (stream_window, connection_window) {
                return (stream, connection);
            }
        }
    }

    #[tokio::test]
    async fn test_http2_receive_windows_on_the_wire() {
        const MIB: u32 = 1024 * 1024;
        for (stream, connection, expected) in [
            (None, None, (8 * MIB, 32 * MIB)),
            (Some("4M"), None, (4 * MIB, 32 * MIB)),
            (None, Some("16777216"), (8 * MIB, 16 * MIB)),
            (Some("16MiB"), Some("64MB"), (16 * MIB, 64 * MIB)),
            (Some("0"), Some("16M"), (8 * MIB, 16 * MIB)),
            (Some("4M"), Some("2GiB"), (4 * MIB, 32 * MIB)),
        ] {
            let mut server = GrpcServerBuilder::new(
                GrpcServerConfig::default(),
                common_runtime::global_runtime(),
            )
            .build();
            let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
            server
                .start_with_http2_env(addr, |name| match name {
                    HTTP2_STREAM_WINDOW_ENV => stream.map(str::to_owned),
                    HTTP2_CONNECTION_WINDOW_ENV => connection.map(str::to_owned),
                    _ => panic!("unexpected environment variable {name}"),
                })
                .await
                .unwrap();
            let observed = tokio::time::timeout(
                Duration::from_secs(5),
                probe_http2_windows(server.bind_addr().unwrap()),
            )
            .await;
            server.shutdown().await.unwrap();
            assert_eq!(
                observed.expect("HTTP/2 handshake timed out"),
                expected,
                "stream={stream:?}, connection={connection:?}"
            );
        }
    }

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

    #[tokio::test]
    async fn test_flight_explain_analyze_limit_stops_after_first_batch_preserves_stage1_estimates()
    {
        use std::fmt;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        use arrow_flight::{FlightData, Ticket};
        use client::region::RegionRequester;
        use common_meta::node_manager::Datanode;
        use common_meta::peer::Peer;
        use common_recordbatch::adapter::EstimatedRows;
        use common_recordbatch::{DfRecordBatch, DfSendableRecordBatchStream};
        use common_telemetry::tracing_context::TracingContext;
        use datafusion::execution::TaskContext;
        use datafusion::physical_expr::EquivalenceProperties;
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
        use datafusion::physical_plan::limit::GlobalLimitExec;
        use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter as DfStreamAdapter;
        use datafusion::physical_plan::{
            DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        };
        use datafusion::prelude::SessionContext;
        use datafusion_common::Statistics;
        use datafusion_common::tree_node::TreeNodeRecursion;
        use prost::Message;
        use query::datafusion::DatafusionQueryEngine;
        use query::dist_plan::MergeScanExec;
        use query::executor::QueryExecutor;
        use query::options::QueryOptions;
        use query::query_engine::{QueryEngine, QueryEngineFactory};
        use query::region_query::{RegionQueryHandler, RegionQueryTarget};
        use servers_api::grpc::TonicResult;
        use servers_api::grpc::flight::{
            FlightCraft, FlightRecordBatchSource, FlightRecordBatchStream,
            FlightRecordBatchStreamInput, TonicStream,
        };
        use session::ReadPreference;
        use session::context::QueryContext;
        use store_api::storage::RegionId;
        use table::table_name::TableName;
        use tonic::{Request, Response};

        /// Multi-batch Stage 1 source that yields one 5-row batch immediately and then stays
        /// pending forever on its second batch so EOF is guaranteed never to be reached.
        #[derive(Debug)]
        struct OneBatchThenPendingExec {
            schema: datatypes::arrow::datatypes::SchemaRef,
            first_batch: DfRecordBatch,
            properties: Arc<PlanProperties>,
            metrics: ExecutionPlanMetricsSet,
        }

        impl OneBatchThenPendingExec {
            fn new(first_batch: DfRecordBatch) -> Self {
                let schema = first_batch.schema();
                let properties = Arc::new(PlanProperties::new(
                    EquivalenceProperties::new(schema.clone()),
                    Partitioning::UnknownPartitioning(1),
                    EmissionType::Incremental,
                    Boundedness::Bounded,
                ));
                Self {
                    schema,
                    first_batch,
                    properties,
                    metrics: ExecutionPlanMetricsSet::new(),
                }
            }
        }

        impl DisplayAs for OneBatchThenPendingExec {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, "OneBatchThenPendingExec")
            }
        }

        impl ExecutionPlan for OneBatchThenPendingExec {
            fn name(&self) -> &str {
                "OneBatchThenPendingExec"
            }

            fn properties(&self) -> &Arc<PlanProperties> {
                &self.properties
            }

            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![]
            }

            fn apply_expressions(
                &self,
                _f: &mut dyn FnMut(
                    &Arc<dyn datafusion::physical_plan::PhysicalExpr>,
                ) -> datafusion_common::Result<TreeNodeRecursion>,
            ) -> datafusion_common::Result<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }

            fn with_new_children(
                self: Arc<Self>,
                _children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
                Ok(self)
            }

            fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
                Some(self.metrics.clone_inner())
            }

            fn partition_statistics(
                &self,
                _partition: Option<usize>,
            ) -> datafusion_common::Result<Arc<Statistics>> {
                Ok(Arc::new(Statistics::new_unknown(&self.schema)))
            }

            fn execute(
                &self,
                partition: usize,
                _context: Arc<TaskContext>,
            ) -> datafusion_common::Result<DfSendableRecordBatchStream> {
                struct OneThenPendingStream {
                    first: Option<DfRecordBatch>,
                    metrics: BaselineMetrics,
                }
                impl futures::Stream for OneThenPendingStream {
                    type Item = datafusion_common::Result<DfRecordBatch>;

                    fn poll_next(
                        mut self: Pin<&mut Self>,
                        _cx: &mut Context<'_>,
                    ) -> Poll<Option<Self::Item>> {
                        if let Some(batch) = self.first.take() {
                            self.metrics.record_output(batch.num_rows());
                            Poll::Ready(Some(Ok(batch)))
                        } else {
                            Poll::Pending
                        }
                    }
                }

                let stream = OneThenPendingStream {
                    first: Some(self.first_batch.clone()),
                    metrics: BaselineMetrics::new(&self.metrics, partition),
                };
                Ok(Box::pin(DfStreamAdapter::new(self.schema.clone(), stream)))
            }
        }

        struct RemoteRegionFlightHandler {
            df_engine: Arc<DatafusionQueryEngine>,
            first_batch: DfRecordBatch,
        }

        #[async_trait]
        impl FlightCraft for RemoteRegionFlightHandler {
            async fn do_get(
                &self,
                request: Request<Ticket>,
            ) -> TonicResult<Response<TonicStream<FlightData>>> {
                let ticket = request.into_inner().ticket;
                let region_req = api::v1::region::QueryRequest::decode(ticket.as_ref()).unwrap();
                let query_ctx =
                    Arc::new(QueryContext::try_from(region_req.header.as_ref().unwrap()).unwrap());
                let engine_ctx = self.df_engine.engine_context(query_ctx.clone()).unwrap();
                let stage1_plan: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(
                    Arc::new(OneBatchThenPendingExec::new(self.first_batch.clone())),
                    0,
                    Some(20),
                ));
                let recordbatches = self
                    .df_engine
                    .execute_stream(&engine_ctx, &stage1_plan)
                    .unwrap();
                let stream = Box::pin(FlightRecordBatchStream::new(
                    FlightRecordBatchStreamInput::ready(FlightRecordBatchSource::RecordBatches(
                        recordbatches,
                    )),
                    TracingContext::default(),
                    FlightCompression::default(),
                    query_ctx,
                ));
                Ok(Response::new(stream))
            }
        }

        struct FlightRegionQueryHandler {
            requester: RegionRequester,
            peer: Peer,
        }

        #[async_trait]
        impl RegionQueryHandler for FlightRegionQueryHandler {
            async fn select_target(
                &self,
                _read_preference: ReadPreference,
                _region_id: RegionId,
            ) -> query::error::Result<RegionQueryTarget> {
                Ok(RegionQueryTarget::new(self.peer.clone()))
            }

            async fn do_get(
                &self,
                _target: &RegionQueryTarget,
                request: common_query::request::QueryRequest,
            ) -> query::error::Result<common_recordbatch::SendableRecordBatchStream> {
                self.requester.handle_query(request).await.map_err(|e| {
                    query::error::Error::RegionQuery {
                        source: common_error::ext::BoxedError::new(e),
                        location: snafu::location!(),
                    }
                })
            }

            async fn handle_remote_dyn_filter_update(
                &self,
                _target: &RegionQueryTarget,
                _query_id: String,
                _update: api::v1::region::RemoteDynFilterUpdate,
            ) -> query::error::Result<()> {
                Ok(())
            }

            async fn handle_remote_dyn_filter_unregister(
                &self,
                _target: &RegionQueryTarget,
                _query_id: String,
                _unregister: api::v1::region::RemoteDynFilterUnregister,
            ) -> query::error::Result<()> {
                Ok(())
            }
        }

        let schema = Arc::new(Schema::new(vec![ColumnSchema::new(
            "value",
            ConcreteDataType::int32_datatype(),
            false,
        )]));
        let arrow_schema = schema.arrow_schema().clone();
        let first_batch = DfRecordBatch::try_new(
            arrow_schema.clone(),
            vec![Arc::new(datatypes::arrow::array::Int32Array::from(vec![
                1, 2, 3, 4, 5,
            ]))],
        )
        .unwrap();

        let catalog_list = catalog::memory::MemoryCatalogManager::with_default_setup();
        let engine = QueryEngineFactory::new(
            catalog_list,
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine();
        let df_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let df_engine = Arc::new(df_engine.clone());

        let flight_handler = Arc::new(RemoteRegionFlightHandler {
            df_engine,
            first_batch,
        });
        let mut server =
            GrpcServerBuilder::new(GrpcServerConfig::default(), common_runtime::query_runtime())
                .flight_handler(flight_handler)
                .build();
        server
            .start(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .unwrap();
        let addr = server.bind_addr().unwrap().to_string();

        let client = Client::with_query_and_control_managers(
            Default::default(),
            Default::default(),
            vec![addr.clone()],
        );
        let region_handler = Arc::new(FlightRegionQueryHandler {
            requester: RegionRequester::new(client, false, false),
            peer: Peer::new(1, addr),
        });

        let session_state = SessionContext::new().state();
        let remote_logical_plan = datafusion::logical_expr::LogicalPlan::EmptyRelation(
            datafusion::logical_expr::EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(
                    datafusion_common::DFSchema::try_from(arrow_schema.clone()).unwrap(),
                ),
            },
        );

        for verbose in [false, true] {
            let query_ctx = QueryContext::arc();
            query_ctx.set_explain_verbose(verbose);
            assert!(query_ctx.is_explain_analyze());

            let merge_scan = Arc::new(
                MergeScanExec::new(
                    &session_state,
                    TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "t"),
                    vec![RegionId::new(1024, 0)],
                    remote_logical_plan.clone(),
                    arrow_schema.as_ref(),
                    region_handler.clone(),
                    query_ctx,
                    1,
                    None,
                    false,
                )
                .unwrap(),
            );
            // Frontend LIMIT 5 stops polling MergeScan immediately after batch 1 (5 rows),
            // never waiting for the pending second batch or EOF.
            let limited_plan: Arc<dyn ExecutionPlan> =
                Arc::new(GlobalLimitExec::new(merge_scan.clone(), 0, Some(5)));

            let mut stream = limited_plan
                .execute(0, Arc::new(TaskContext::default()))
                .unwrap();
            let mut rows = 0usize;
            while let Some(batch) = tokio::time::timeout(Duration::from_secs(5), stream.next())
                .await
                .expect("parent LIMIT must stop after first batch without waiting for EOF")
            {
                rows += batch.unwrap().num_rows();
            }
            assert_eq!(rows, 5);

            // Stage 1 metrics and pre-captured estimates must survive across Flight even though
            // the stream never reached EOF.
            let sub_stage = merge_scan.sub_stage_metrics();
            assert_eq!(
                sub_stage.len(),
                1,
                "verbose={verbose}: MergeScan must receive Stage 1 metrics before EOF"
            );
            assert_eq!(
                sub_stage[0].plan_metrics[0].estimated_rows,
                Some(EstimatedRows::Inexact(20)),
                "verbose={verbose}: Stage 1 GlobalLimitExec(20) estimate must cross Flight: {:?}",
                sub_stage[0]
            );
            assert!(
                sub_stage[0].plan_metrics.iter().any(|pm| pm
                    .metrics
                    .iter()
                    .any(|(k, v)| k == "output_rows" && *v == 5)),
                "verbose={verbose}: Stage 1 runtime output_rows must cross Flight: {:?}",
                sub_stage[0]
            );

            // Verify periodic vs terminal HTTP JSON snapshots on the exact Flight-delivered Stage 1.
            let periodic = query::analyze_plan_metrics_to_json_value(&limited_plan, false).unwrap();
            assert!(
                periodic[1]["plan"].get("estimated_rows").is_none(),
                "verbose={verbose}: periodic snapshot must omit Stage 1 estimated_rows: {periodic}"
            );
            let terminal = query::analyze_plan_metrics_to_json_value(&limited_plan, true).unwrap();
            assert_eq!(
                terminal[1]["plan"]["estimated_rows"],
                serde_json::json!({"rows": 20, "precision": "inexact"}),
                "verbose={verbose}: terminal snapshot must preserve Flight Stage 1 estimated_rows: {terminal}"
            );
        }

        server.shutdown().await.unwrap();
    }
}
