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

pub(crate) mod datanode;
pub(crate) mod health;
pub(crate) mod heartbeat;
pub(crate) mod leader;
pub(crate) mod maintenance;
pub(crate) mod node_lease;
pub(crate) mod procedure;
pub(crate) mod recovery;
pub(crate) mod sequencer;
mod util;

use std::convert::Infallible;
use std::sync::Arc;
use std::task::{Context, Poll};

use auth::{DefaultPermissionChecker, PermissionCheckerRef, UserProviderRef};
use axum::http::{StatusCode, header};
use axum::{Router as AxumRouter, middleware, routing};
use servers::http::authorize::{AuthState, check_admin_auth, inner_admin_auth};
use tonic::body::Body;
use tonic::codegen::{BoxFuture, Service, http};
use tonic::server::NamedService;

use crate::metasrv::Metasrv;
use crate::service::admin::heartbeat::HeartBeatHandler;
use crate::service::admin::leader::LeaderHandler;
use crate::service::admin::maintenance::MaintenanceHandler;
use crate::service::admin::node_lease::NodeLeaseHandler;
use crate::service::admin::procedure::ProcedureManagerHandler;
use crate::service::admin::recovery::RecoveryHandler;
use crate::service::admin::sequencer::TableIdAllocatorHandler;
use crate::service::admin::util::{invalid_request_response, render_admin_reply};

/// Legacy maintenance API for Operators using the metasrv RPC port.
pub(crate) fn make_admin_service(metasrv: Arc<Metasrv>) -> Admin {
    Admin {
        user_provider: metasrv.plugins().get::<UserProviderRef>(),
        permission_checker: metasrv
            .plugins()
            .get::<PermissionCheckerRef>()
            .unwrap_or_else(DefaultPermissionChecker::arc),
        handler: MaintenanceHandler { metasrv },
    }
}

#[derive(Clone)]
pub(crate) struct Admin {
    handler: MaintenanceHandler,
    user_provider: Option<UserProviderRef>,
    permission_checker: PermissionCheckerRef,
}

impl NamedService for Admin {
    const NAME: &'static str = "admin";
}

impl Service<http::Request<Body>> for Admin {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let handler = self.handler.clone();
        let user_provider = self.user_provider.clone();
        let permission_checker = self.permission_checker.clone();
        Box::pin(async move {
            if !matches!(
                req.uri().path(),
                "/admin/maintenance"
                    | "/admin/maintenance/status"
                    | "/admin/maintenance/enable"
                    | "/admin/maintenance/disable"
            ) {
                let mut response = http::Response::new(Body::empty());
                *response.status_mut() = http::StatusCode::NOT_FOUND;
                return Ok(response);
            }
            let req = match inner_admin_auth(user_provider, permission_checker, req).await {
                Ok(req) => req,
                Err(resp) => return Ok(resp.map(Body::new)),
            };
            let query_params = req
                .uri()
                .query()
                .map(|q| {
                    url::form_urlencoded::parse(q.as_bytes())
                        .into_owned()
                        .collect()
                })
                .unwrap_or_default();
            let response = match handler
                .handle(req.uri().path(), req.method().clone(), &query_params)
                .await
            {
                Ok(response) => response.map(Body::new),
                Err(e) => {
                    let mut response = http::Response::new(Body::new(e.to_string()));
                    *response.status_mut() = http::StatusCode::INTERNAL_SERVER_ERROR;
                    response
                }
            };
            Ok(response)
        })
    }
}

/// Expose admin HTTP endpoints as an Axum router for the main HTTP server.
pub fn admin_axum_router(metasrv: Arc<Metasrv>) -> AxumRouter {
    let auth_state = AuthState::new(metasrv.plugins().get::<UserProviderRef>())
        .with_permission_checker(metasrv.plugins().get::<PermissionCheckerRef>());
    builtin_admin_router(metasrv)
        .route_layer(middleware::from_fn_with_state(auth_state, check_admin_auth))
}

pub(crate) fn builtin_admin_router(metasrv: Arc<Metasrv>) -> AxumRouter {
    let node_lease_handler = NodeLeaseHandler {
        meta_peer_client: metasrv.meta_peer_client().clone(),
    };
    let heartbeat_handler = HeartBeatHandler {
        meta_peer_client: metasrv.meta_peer_client().clone(),
    };
    let leader_handler = LeaderHandler {
        election: metasrv.election().cloned(),
    };
    let maintenance_handler = MaintenanceHandler {
        metasrv: metasrv.clone(),
    };
    let procedure_handler = ProcedureManagerHandler {
        metasrv: metasrv.clone(),
    };
    let recovery_handler = RecoveryHandler {
        metasrv: metasrv.clone(),
    };
    let table_id_allocator_handler = TableIdAllocatorHandler {
        metasrv: metasrv.clone(),
    };

    let admin_router = AxumRouter::new()
        .nest(
            "/datanode",
            AxumRouter::new()
                .route("/drain", routing::post(datanode::drain))
                .route(
                    "/mark-schedulable",
                    routing::post(datanode::mark_schedulable),
                )
                .route(
                    "/scheduling/status",
                    routing::get(datanode::scheduling_status),
                )
                .with_state(metasrv.clone()),
        )
        .route("/health", routing::get(health::health))
        .route(
            "/node-lease",
            routing::get(node_lease::get).with_state(node_lease_handler),
        )
        .route(
            "/leader",
            routing::get(leader::get).with_state(leader_handler),
        )
        .nest(
            "/heartbeat",
            AxumRouter::new()
                .route("/", routing::get(heartbeat::get))
                .route("/help", routing::get(heartbeat::help))
                .with_state(heartbeat_handler),
        )
        .nest(
            "/maintenance",
            AxumRouter::new()
                .route("/", routing::get(maintenance::status))
                .route("/status", routing::get(maintenance::status))
                .route("/enable", routing::post(maintenance::set))
                .route("/disable", routing::post(maintenance::unset))
                .with_state(maintenance_handler),
        )
        .nest(
            "/procedure-manager",
            AxumRouter::new()
                .route("/status", routing::get(procedure::status))
                .route("/pause", routing::post(procedure::pause))
                .route("/resume", routing::post(procedure::resume))
                .with_state(procedure_handler),
        )
        .nest(
            "/recovery",
            AxumRouter::new()
                .route("/status", routing::get(recovery::status))
                .route("/enable", routing::post(recovery::set))
                .route("/disable", routing::post(recovery::unset))
                .with_state(recovery_handler),
        )
        .nest(
            "/sequence",
            AxumRouter::new().nest(
                "/table",
                AxumRouter::new()
                    .route("/next-id", routing::get(sequencer::get_next_table_id))
                    .route("/set-next-id", routing::post(sequencer::set_next_table_id))
                    .with_state(table_id_allocator_handler.clone()),
            ),
        )
        .fallback(|format| async move {
            invalid_request_response(
                StatusCode::NOT_FOUND,
                "Admin endpoint not found".to_string(),
                format,
            )
        })
        // Axum layers only routes already registered; unrendered admin replies return 500.
        .layer(middleware::map_response(render_admin_reply))
        .route(
            "/procedure/status",
            routing::get(procedure::procedure_status)
                .with_state(metasrv)
                .route_layer(middleware::map_response(async |format, response| {
                    let rendered = render_admin_reply(format, response).await;
                    ([(header::CACHE_CONTROL, "no-store")], rendered)
                })),
        )
        .method_not_allowed_fallback(|format| async move {
            invalid_request_response(
                StatusCode::METHOD_NOT_ALLOWED,
                "Method not allowed".to_string(),
                format,
            )
        });

    AxumRouter::new().nest("/admin", admin_router)
}

#[cfg(test)]
mod axum_admin_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use axum::body::{Body, to_bytes};
    use axum::http::{Method, Request, StatusCode, header};
    use common_meta::election::{Election, LeaderChangeMessage, LeaderValue, MetasrvNodeInfo};
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use tower::ServiceExt; // for `oneshot`

    use super::*;
    use crate::metasrv::MetasrvOptions;
    use crate::metasrv::builder::MetasrvBuilder;
    use crate::service::admin::sequencer::NextTableIdResponse;
    use auth::DefaultPermissionChecker;

    pub(crate) struct TestElection(pub(crate) AtomicBool);

    #[async_trait::async_trait]
    impl Election for TestElection {
        type Leader = LeaderValue;
        fn is_leader(&self) -> bool {
            self.0.load(Ordering::Relaxed)
        }
        fn in_leader_infancy(&self) -> bool {
            false
        }
        async fn register_candidate(&self, _: &MetasrvNodeInfo) -> common_meta::error::Result<()> {
            Ok(())
        }
        async fn all_candidates(&self) -> common_meta::error::Result<Vec<MetasrvNodeInfo>> {
            Ok(vec![])
        }
        async fn campaign(&self) -> common_meta::error::Result<()> {
            Ok(())
        }
        async fn leader(&self) -> common_meta::error::Result<LeaderValue> {
            Ok(LeaderValue("leader:3002".into()))
        }
        async fn resign(&self) -> common_meta::error::Result<()> {
            Ok(())
        }
        fn subscribe_leader_change(&self) -> tokio::sync::broadcast::Receiver<LeaderChangeMessage> {
            tokio::sync::broadcast::channel(1).1
        }
    }

    struct RejectAdminChecker {
        error: Option<StatusCode>,
    }

    impl auth::PermissionChecker for RejectAdminChecker {
        fn check_permission(
            &self,
            _: auth::UserInfoRef,
            req: auth::PermissionReq,
        ) -> auth::error::Result<auth::PermissionResp> {
            assert!(matches!(
                req,
                auth::PermissionReq::Action(auth::METASRV_ADMIN)
            ));
            match self.error {
                None => Ok(auth::PermissionResp::Reject),
                Some(StatusCode::FORBIDDEN) => auth::error::PermissionDeniedSnafu.fail(),
                Some(StatusCode::INTERNAL_SERVER_ERROR) => auth::error::InternalStateSnafu {
                    msg: "checker unavailable",
                }
                .fail(),
                Some(other) => panic!("unexpected test status {other}"),
            }
        }

        fn check_permission_with_table_targets(
            &self,
            _: auth::UserInfoRef,
            _: auth::PermissionReq,
            _: auth::PermissionTableTargets,
            _: Option<&str>,
        ) -> auth::error::Result<auth::PermissionResp> {
            panic!("Cluster administration has no table targets")
        }
    }

    #[tokio::test]
    async fn test_admin_auth_on_both_listeners() {
        for configured in [false, true] {
            for (legacy, checker_mode) in [
                (false, 0),
                (true, 0),
                (false, 1),
                (true, 1),
                (false, 2),
                (true, 2),
                (false, 3),
                (true, 3),
            ] {
                let plugins = common_base::Plugins::new();
                if configured {
                    plugins.insert::<UserProviderRef>(auth::user_provider_from_option(
                        "static_user_provider:cmd:root=secret,reader:ro=secret,writer:rw=secret,ingest:wo=secret",
                    ).unwrap());
                }
                if checker_mode != 0 {
                    plugins.insert::<PermissionCheckerRef>(Arc::new(RejectAdminChecker {
                        error: match checker_mode {
                            2 => Some(StatusCode::FORBIDDEN),
                            3 => Some(StatusCode::INTERNAL_SERVER_ERROR),
                            _ => None,
                        },
                    }));
                } else if configured {
                    plugins.insert::<PermissionCheckerRef>(DefaultPermissionChecker::arc());
                }
                let metasrv = Arc::new(
                    MetasrvBuilder::new()
                        .options(MetasrvOptions::default())
                        .kv_backend(Arc::new(MemoryKvBackend::new()))
                        .plugins(plugins)
                        .build()
                        .await
                        .unwrap(),
                );
                let expected_status = |status| match (configured, checker_mode, status) {
                    (false, _, _) => StatusCode::OK,
                    (_, _, StatusCode::UNAUTHORIZED) => StatusCode::UNAUTHORIZED,
                    (_, 0, _) => status,
                    (_, 3, _) => StatusCode::INTERNAL_SERVER_ERROR,
                    _ => StatusCode::FORBIDDEN,
                };
                for (header, authenticated_status) in [
                    (None, StatusCode::UNAUTHORIZED),
                    (Some("Basic cm9vdDpiYWQ="), StatusCode::UNAUTHORIZED),
                    (Some("Basic cmVhZGVyOnNlY3JldA=="), StatusCode::FORBIDDEN),
                    (Some("Basic d3JpdGVyOnNlY3JldA=="), StatusCode::OK),
                    (Some("Basic aW5nZXN0OnNlY3JldA=="), StatusCode::OK),
                    (Some("Basic cm9vdDpzZWNyZXQ="), StatusCode::OK),
                ] {
                    metasrv
                        .runtime_switch_manager()
                        .unset_maintenance_mode()
                        .await
                        .unwrap();
                    let mut request = Request::builder()
                        .method(Method::POST)
                        .uri("/admin/maintenance/enable");
                    if let Some(header) = header {
                        request = request.header("Authorization", header);
                    }
                    let status = if legacy {
                        make_admin_service(metasrv.clone())
                            .oneshot(request.body(tonic::body::Body::empty()).unwrap())
                            .await
                            .unwrap()
                            .status()
                    } else {
                        admin_axum_router(metasrv.clone())
                            .oneshot(request.body(Body::empty()).unwrap())
                            .await
                            .unwrap()
                            .status()
                    };
                    let expected = expected_status(authenticated_status);
                    assert_eq!(status, expected, "configured={configured}, legacy={legacy}");
                    assert_eq!(
                        metasrv
                            .runtime_switch_manager()
                            .maintenance_mode()
                            .await
                            .unwrap(),
                        expected == StatusCode::OK,
                    );
                }
                let unknown = Request::builder().uri("/admin/unknown");
                let status = if legacy {
                    make_admin_service(metasrv.clone())
                        .oneshot(unknown.body(tonic::body::Body::empty()).unwrap())
                        .await
                        .unwrap()
                        .status()
                } else {
                    admin_axum_router(metasrv.clone())
                        .oneshot(unknown.body(Body::empty()).unwrap())
                        .await
                        .unwrap()
                        .status()
                };
                assert_eq!(status, StatusCode::NOT_FOUND);
                if configured && !legacy {
                    // Health is not an implicit exception to the admin policy.
                    for (header, expected) in [
                        (None, StatusCode::UNAUTHORIZED),
                        (Some("Basic cmVhZGVyOnNlY3JldA=="), StatusCode::FORBIDDEN),
                        (Some("Basic d3JpdGVyOnNlY3JldA=="), StatusCode::OK),
                    ] {
                        let mut request = Request::builder().uri("/admin/health");
                        if let Some(header) = header {
                            request = request.header("Authorization", header);
                        }
                        let status = admin_axum_router(metasrv.clone())
                            .oneshot(request.body(Body::empty()).unwrap())
                            .await
                            .unwrap()
                            .status();
                        assert_eq!(status, expected_status(expected));
                    }
                }
            }
        }
    }

    async fn setup_axum_app() -> AxumRouter {
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let metasrv = MetasrvBuilder::new()
            .options(MetasrvOptions::default())
            .kv_backend(kv_backend)
            .build()
            .await
            .unwrap();
        let metasrv = Arc::new(metasrv);
        admin_axum_router(metasrv)
    }

    async fn get_body_string(resp: axum::response::Response) -> String {
        let body_bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        String::from_utf8_lossy(&body_bytes).to_string()
    }

    async fn into_bytes(resp: axum::response::Response) -> Vec<u8> {
        let body_bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        body_bytes.to_vec()
    }

    async fn assert_admin_formats(
        app: &AxumRouter,
        uri: &str,
        json: serde_json::Value,
        text: &[u8],
    ) {
        for accept in [None, Some("text/plain")] {
            let mut request = Request::builder().uri(uri);
            if let Some(accept) = accept {
                request = request.header(header::ACCEPT, accept);
            }
            let response = app
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let content_type = &response.headers()[header::CONTENT_TYPE];
            if accept.is_some() {
                assert!(content_type.to_str().unwrap().starts_with("text/plain"));
                assert_eq!(into_bytes(response).await, text);
            } else {
                assert_eq!(content_type, "application/json");
                let body = serde_json::from_slice::<serde_json::Value>(&into_bytes(response).await)
                    .unwrap();
                assert_eq!(body, json);
            }
        }
    }

    #[tokio::test]
    async fn test_admin_health() {
        assert_admin_formats(
            &setup_axum_app().await,
            "/admin/health",
            serde_json::json!({"status": "OK"}),
            b"OK\n",
        )
        .await;
    }

    #[tokio::test]
    async fn test_admin_node_lease() {
        let app = setup_axum_app().await;
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/admin/node-lease")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_admin_heartbeat() {
        let app = setup_axum_app().await;
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/admin/heartbeat")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_admin_heartbeat_help() {
        let app = setup_axum_app().await;
        let examples = [
            "GET /admin/heartbeat",
            "GET /admin/heartbeat?addr=127.0.0.1:3001",
        ];
        assert_admin_formats(
            &app,
            "/admin/heartbeat/help",
            serde_json::json!({"examples": examples}),
            b"\n    - GET /heartbeat\n    - GET /heartbeat?addr=127.0.0.1:3001\n    ",
        )
        .await;
        for example in examples {
            let (method, uri) = example.split_once(' ').unwrap();
            let request = Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(StatusCode::OK, response.status(), "{example}");
        }
    }

    #[tokio::test]
    async fn test_admin_leader() {
        assert_admin_formats(
            &setup_axum_app().await,
            "/admin/leader",
            serde_json::json!({"leader": null}),
            b"election info is None",
        )
        .await;
        let metasrv = MetasrvBuilder::new()
            .kv_backend(Arc::new(MemoryKvBackend::new()))
            .election(Some(Arc::new(TestElection(AtomicBool::new(true)))))
            .build()
            .await
            .unwrap();
        assert_admin_formats(
            &admin_axum_router(Arc::new(metasrv)),
            "/admin/leader",
            serde_json::json!({"leader": "leader:3002"}),
            b"leader:3002",
        )
        .await;
    }

    #[tokio::test]
    async fn test_operator_maintenance_on_rpc_port() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};
        use tokio_stream::wrappers::TcpListenerStream;

        use crate::bootstrap::LEGACY_MAINTENANCE_ENV;

        // Exercise the startup environment without changing it for other tests.
        const CHILD: &str = "GREPTIME_TEST_LEGACY_RPC_MAINTENANCE";
        let Some(expected) = std::env::var_os(CHILD) else {
            for value in [None, Some("false"), Some("invalid"), Some("true")] {
                let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
                cmd.args([
                    "--exact",
                    "service::admin::axum_admin_tests::test_operator_maintenance_on_rpc_port",
                ])
                .env(CHILD, if value == Some("true") { "on" } else { "off" })
                .env_remove(LEGACY_MAINTENANCE_ENV);
                if let Some(value) = value {
                    cmd.env(LEGACY_MAINTENANCE_ENV, value);
                }
                assert!(cmd.status().unwrap().success(), "env={value:?}");
            }
            return;
        };
        let metasrv = Arc::new(
            MetasrvBuilder::new()
                .kv_backend(Arc::new(MemoryKvBackend::new()))
                .build()
                .await
                .unwrap(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(
            crate::bootstrap::router(metasrv.clone())
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );

        for (method, path, status, enabled) in [
            ("GET", "/admin/maintenance?enable=true", 200, true),
            ("GET", "/admin/maintenance", 200, true),
            ("GET", "/admin/maintenance/status", 200, true),
            ("PUT", "/admin/maintenance?enable=false", 200, false),
            ("POST", "/admin/maintenance?enable=true", 200, true),
            ("POST", "/admin/maintenance/disable", 200, false),
            ("POST", "/admin/maintenance/enable", 200, true),
            ("GET", "/admin/maintenance/disable", 404, true),
            ("GET", "/admin/maintenance?enable=bad", 500, true),
            ("GET", "/admin/health", 404, true),
        ] {
            let mut client = TcpStream::connect(addr).await.unwrap();
            let request =
                format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
            client.write_all(request.as_bytes()).await.unwrap();
            if expected == "off" {
                let mut bytes = Vec::new();
                if let Err(err) = client.read_to_end(&mut bytes).await {
                    assert_eq!(err.kind(), std::io::ErrorKind::ConnectionReset);
                }
                assert!(!bytes.starts_with(b"HTTP/1.1 200"));

                // HTTP/2 reaches tonic's router even when HTTP/1.1 is disabled.
                let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
                    .unwrap()
                    .connect()
                    .await
                    .unwrap();
                let request = Request::builder()
                    .method(method)
                    .uri(path)
                    .body(tonic::body::Body::empty())
                    .unwrap();
                let response = channel.oneshot(request).await.unwrap();
                assert_eq!(StatusCode::OK, response.status());
                assert_eq!(response.headers()["grpc-status"], "12");
                assert!(
                    !metasrv
                        .runtime_switch_manager()
                        .maintenance_mode()
                        .await
                        .unwrap()
                );
                break;
            }
            let mut response = String::new();
            client.read_to_string(&mut response).await.unwrap();
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status} ")),
                "{response}"
            );
            if status == 200 {
                assert!(
                    response.ends_with(&format!(r#"{{"enabled":{enabled}}}"#)),
                    "{response}"
                );
            }
            assert_eq!(
                metasrv
                    .runtime_switch_manager()
                    .maintenance_mode()
                    .await
                    .unwrap(),
                enabled
            );
        }
        server.abort();
    }

    #[tokio::test]
    async fn test_admin_maintenance() {
        let app = setup_axum_app().await;
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/admin/maintenance")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = get_body_string(response).await;
        assert!(body.contains("enabled"));
    }

    #[tokio::test]
    async fn test_admin_maintenance_status() {
        let app = setup_axum_app().await;
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/admin/maintenance/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = get_body_string(response).await;
        assert!(body.contains("enabled"));
    }

    #[tokio::test]
    async fn test_admin_maintenance_enable_disable() {
        // Enable maintenance
        let response = setup_axum_app()
            .await
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/maintenance/enable")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = get_body_string(response).await;
        assert!(body.contains("enabled"));
        // Disable maintenance
        let response = setup_axum_app()
            .await
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/maintenance/disable")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = get_body_string(response).await;
        assert!(body.contains("enabled"));
    }

    #[tokio::test]
    async fn test_admin_procedure_manager_status() {
        let app = setup_axum_app().await;
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/admin/procedure-manager/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(!response.headers().contains_key(header::CACHE_CONTROL));
        let body = get_body_string(response).await;
        assert!(body.contains("status"));
    }

    #[tokio::test]
    async fn test_admin_procedure_manager_pause_resume() {
        // Pause
        let response = setup_axum_app()
            .await
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/procedure-manager/pause")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = get_body_string(response).await;
        assert!(body.contains("paused"));
        // Resume
        let response = setup_axum_app()
            .await
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/admin/procedure-manager/resume")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = get_body_string(response).await;
        assert!(body.contains("running"));
    }

    #[tokio::test]
    async fn test_admin_recovery() {
        let app = setup_axum_app().await;
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/recovery/status")
                    .method(Method::GET)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = get_body_string(response).await;
        assert!(body.contains("false"));

        // Enable recovery
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/recovery/enable")
                    .method(Method::POST)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let body: serde_json::Value = serde_json::from_slice(&into_bytes(response).await).unwrap();
        assert_eq!(body, serde_json::json!({"enabled": true}));

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/recovery/status")
                    .method(Method::GET)
                    .header(header::ACCEPT, "text/plain")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_text_response(&response);
        let body = get_body_string(response).await;
        assert!(body.contains("enabled") && body.contains("true"), "{body}");
        assert!(
            serde_json::from_str::<serde_json::Value>(&body).is_err(),
            "{body}"
        );

        // Disable recovery
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/recovery/disable")
                    .method(Method::POST)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = get_body_string(response).await;
        assert!(body.contains("false"));

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin/recovery/status")
                    .method(Method::GET)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = get_body_string(response).await;
        assert!(body.contains("false"));
    }

    #[tokio::test]
    async fn test_admin_sequence_table_id() {
        common_telemetry::init_default_ut_logging();
        let kv_backend = Arc::new(MemoryKvBackend::new());
        let metasrv = MetasrvBuilder::new()
            .options(MetasrvOptions::default())
            .kv_backend(kv_backend)
            .build()
            .await
            .unwrap();
        let metasrv = Arc::new(metasrv);
        let runtime_switch_manager = metasrv.runtime_switch_manager().clone();
        let app = admin_axum_router(metasrv);
        // Set recovery mode to true
        runtime_switch_manager.set_recovery_mode().await.unwrap();
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/admin/sequence/table/next-id")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = into_bytes(response).await;
        let resp: NextTableIdResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(resp.next_table_id, 1024);

        // Bad request
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::ACCEPT, "text/plain")
                    .uri("/admin/sequence/table/set-next-id")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_text_response(&response);
        assert!(get_body_string(response).await.contains("JSON"));

        // Bad next id
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .header(header::CONTENT_TYPE, "application/json")
                    .uri("/admin/sequence/table/set-next-id")
                    .body(Body::from(r#"{"next_table_id": 0}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = get_body_string(response).await;
        assert!(body.contains("is not greater than the current next value"));

        // Set next id
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .header(header::CONTENT_TYPE, "application/json")
                    .uri("/admin/sequence/table/set-next-id")
                    .body(Body::from(r#"{"next_table_id": 2048}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        // Set next id
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/admin/sequence/table/next-id")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = into_bytes(response).await;
        let resp: NextTableIdResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(resp.next_table_id, 2048);

        // Set recovery mode to false
        runtime_switch_manager.unset_recovery_mode().await.unwrap();
        // Set next id with recovery mode disabled
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .header(header::CONTENT_TYPE, "application/json")
                    .uri("/admin/sequence/table/set-next-id")
                    .body(Body::from(r#"{"next_table_id": 2049}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = get_body_string(response).await;
        assert!(body.contains("Setting next table id is only allowed in recovery mode"));
    }

    #[tokio::test]
    async fn test_admin_errors_are_json_by_default() {
        let app = setup_axum_app().await;
        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/admin/procedure/status?procedure_id=bad")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );
        let body = get_body_string(response).await;
        let body: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["code"], 1004);
        let error = body["error"].as_str().unwrap();
        assert!(
            error.contains("invalid procedure id"),
            "unexpected error message: {error}"
        );
    }

    #[tokio::test]
    async fn test_admin_error_accept_text_plain_preserves_status() {
        let app = setup_axum_app().await;
        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/admin/procedure/status?procedure_id=bad")
                    .header(header::ACCEPT, "text/plain")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_text_response(&response);
        let body = get_body_string(response).await;
        assert!(
            body.contains("invalid procedure id"),
            "unexpected error body: {body}"
        );
    }

    fn assert_text_response(response: &axum::response::Response) {
        let content_type = response.headers()[header::CONTENT_TYPE].to_str().unwrap();
        assert!(content_type.starts_with("text/plain"), "{content_type}");
    }

    #[tokio::test]
    async fn test_admin_routing_errors() {
        let app = setup_axum_app().await;
        for (path, status) in [
            ("/admin/unknown", StatusCode::NOT_FOUND),
            ("/admin/recovery/enable", StatusCode::METHOD_NOT_ALLOWED),
        ] {
            for accept in [None, Some("text/plain")] {
                let mut request = Request::builder().uri(path);
                if let Some(accept) = accept {
                    request = request.header(header::ACCEPT, accept);
                }
                let response = app
                    .clone()
                    .oneshot(request.body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_eq!(status, response.status());
                if status == StatusCode::METHOD_NOT_ALLOWED {
                    assert_eq!("POST", response.headers()[header::ALLOW]);
                }
                if accept.is_some() {
                    assert_text_response(&response);
                    assert_eq!(
                        get_body_string(response).await,
                        if status == StatusCode::NOT_FOUND {
                            "Admin endpoint not found"
                        } else {
                            "Method not allowed"
                        }
                    );
                } else {
                    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
                    let body: serde_json::Value =
                        serde_json::from_slice(&into_bytes(response).await).unwrap();
                    assert_eq!(body["code"], 1004);
                    assert!(body["error"].is_string());
                }
            }
        }
    }

    #[tokio::test]
    async fn test_admin_query_rejection_returns_json_error() {
        let app = setup_axum_app().await;
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/admin/datanode/scheduling/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(StatusCode::BAD_REQUEST, response.status());
        let body = get_body_string(response).await;
        let body: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert!(body["error"].is_string(), "{body}");
    }
}
