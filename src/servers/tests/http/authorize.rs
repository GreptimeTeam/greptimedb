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

use auth::UserProvider;
use auth::tests::MockUserProvider;
use axum::http;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use hyper::{Request, StatusCode};
use servers::http::AUTHORIZATION_HEADER;
use servers::http::authorize::inner_auth;
use session::context::QueryContext;

async fn check_http_auth(header_key: &str) {
    let req =
        mock_http_request(header_key, Some(&basic_auth("username", "password")), None).unwrap();
    let req = inner_auth(None, req).await.unwrap();
    let ctx: &QueryContext = req.extensions().get().unwrap();
    let user_info = ctx.current_user();
    let default = auth::userinfo_by_name(None);
    assert_eq!(default.username(), user_info.username());

    // In mock user provider, right username:password == "greptime:greptime"
    let mock_user_provider = Some(Arc::new(MockUserProvider::default()) as Arc<dyn UserProvider>);

    let req =
        mock_http_request(header_key, Some(&basic_auth("greptime", "greptime")), None).unwrap();
    let req = inner_auth(mock_user_provider.clone(), req).await.unwrap();
    let ctx: &QueryContext = req.extensions().get().unwrap();
    let user_info = ctx.current_user();
    let default = auth::userinfo_by_name(None);
    assert_eq!(default.username(), user_info.username());

    let req = mock_http_request(header_key, None, None).unwrap();
    let auth_res = inner_auth(mock_user_provider.clone(), req).await;
    assert!(auth_res.is_err());
    let resp = auth_res.unwrap_err();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        b"{\"code\":7003,\"error\":\"Not found http or grpc authorization header\",\"execution_time_ms\":0}",
        axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap().as_ref()
    );

    let wrong_req =
        mock_http_request(header_key, Some(&basic_auth("username", "password")), None).unwrap();
    let auth_res = inner_auth(mock_user_provider, wrong_req).await;
    assert!(auth_res.is_err());
    let resp = auth_res.unwrap_err();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        b"{\"code\":7000,\"error\":\"User not found, username: username\",\"execution_time_ms\":0}",
        axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap()
            .as_ref()
    );
}

#[tokio::test]
async fn test_http_auth() {
    check_http_auth(http::header::AUTHORIZATION.as_str()).await;
    check_http_auth(AUTHORIZATION_HEADER).await;
}

async fn check_schema_validating(header: &str) {
    // In mock user provider, right username:password == "greptime:greptime"
    let mock_user_provider = Some(Arc::new(MockUserProvider::default()) as Arc<dyn UserProvider>);

    // http://localhost/{http_api_version}/sql?db=greptime
    let version = servers::http::HTTP_API_VERSION;
    let req = mock_http_request(
        header,
        Some(&basic_auth("greptime", "greptime")),
        Some(format!("http://localhost/{version}/sql?db=public").as_str()),
    )
    .unwrap();
    let req = inner_auth(mock_user_provider.clone(), req).await.unwrap();
    let ctx: &QueryContext = req.extensions().get().unwrap();
    let user_info = ctx.current_user();
    let default = auth::userinfo_by_name(None);
    assert_eq!(default.username(), user_info.username());

    // Stage 1 (`inner_auth`) verifies credentials only and records the requested schema
    // without checking schema authorization yet.
    let req = mock_http_request(
        header,
        Some(&basic_auth("greptime", "greptime")),
        Some(format!("http://localhost/{version}/sql?db=wrong").as_str()),
    )
    .unwrap();
    let req = inner_auth(mock_user_provider.clone(), req).await.unwrap();
    let ctx: &QueryContext = req.extensions().get().unwrap();
    assert_eq!("wrong", ctx.current_schema());

    // Stage 2 (`bind_schema_scope`) enforces schema authorization and returns 403 Forbidden.
    let app = axum::Router::new()
        .route(
            &format!("/{version}/metrics"),
            axum::routing::get(|| async { StatusCode::OK }),
        )
        .route_layer(axum::middleware::from_fn(
            servers::http::authorize::bind_schema_scope,
        ))
        .layer(axum::middleware::from_fn_with_state(
            servers::http::authorize::AuthState::new(mock_user_provider),
            servers::http::authorize::check_http_auth,
        ));

    use tower::ServiceExt;
    let ok_resp = app
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri(format!("/{version}/metrics?db=public"))
                .header(header, basic_auth("greptime", "greptime"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);

    let denied_resp = app
        .oneshot(
            axum::http::Request::builder()
                .uri(format!("/{version}/metrics?db=wrong"))
                .header(header, basic_auth("greptime", "greptime"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied_resp.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        b"{\"code\":7005,\"error\":\"Access denied for user 'greptime' to database 'greptime-wrong'\",\"execution_time_ms\":0}",
        axum::body::to_bytes(denied_resp.into_body(), usize::MAX)
            .await
            .unwrap()
            .as_ref()
    );
}

#[tokio::test]
async fn test_schema_validating() {
    check_schema_validating(http::header::AUTHORIZATION.as_str()).await;
    check_schema_validating(AUTHORIZATION_HEADER).await;
}

async fn check_auth_header(header_key: &str) {
    // In mock user provider, right username:password == "greptime:greptime"
    let mock_user_provider = Some(Arc::new(MockUserProvider::default()) as Arc<dyn UserProvider>);

    // try auth path first
    let req = mock_http_request(header_key, None, None).unwrap();
    let auth_res = inner_auth(mock_user_provider.clone(), req).await;
    assert!(auth_res.is_err());
    let resp = auth_res.unwrap_err();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        b"{\"code\":7003,\"error\":\"Not found http or grpc authorization header\",\"execution_time_ms\":0}",
        axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap().as_ref()
    );

    // try whitelist path
    let req = mock_http_request(header_key, None, Some("http://localhost/health")).unwrap();
    let req = inner_auth(mock_user_provider, req).await;
    assert!(req.is_ok());
}

#[tokio::test]
async fn test_whitelist_no_auth() {
    check_auth_header(http::header::AUTHORIZATION.as_str()).await;
    check_auth_header(AUTHORIZATION_HEADER).await;
}

fn basic_auth(username: &str, password: &str) -> String {
    format!(
        "Basic {}",
        BASE64_STANDARD.encode(format!("{username}:{password}"))
    )
}

// copy from http::authorize
fn mock_http_request(
    auth_header_key: &str,
    auth_header: Option<&str>,
    uri: Option<&str>,
) -> servers::error::Result<Request<()>> {
    let http_api_version = servers::http::HTTP_API_VERSION;
    let mut req = Request::builder()
        .uri(uri.unwrap_or(format!("http://localhost/{http_api_version}/sql?db=public").as_str()));
    if let Some(auth_header) = auth_header {
        req = req.header(auth_header_key, auth_header);
    }
    Ok(req.body(()).unwrap())
}
