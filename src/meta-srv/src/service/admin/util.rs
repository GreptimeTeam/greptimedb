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

use std::fmt::Debug;
use std::sync::Arc;

use axum::extract::{FromRequest, FromRequestParts, Query, Request};
use axum::http::StatusCode as HttpStatusCode;
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json, RequestExt};
use common_error::GREPTIME_DB_HEADER_ERROR_MSG;
use common_error::ext::ErrorExt;
use common_error::status_code::StatusCode;
use serde::Serialize;
use serde::de::DeserializeOwned;
use servers::http::result::admin_response::AdminResponseFormat;
use servers::http::result::error_result::ErrorResponse;
use snafu::{ResultExt, ensure};
use tonic::codegen::http;

use crate::error::{self, Result};
use crate::metasrv::Metasrv;

/// Returns a 200 response with a JSON body.
pub(crate) fn to_json_response<T>(response: T) -> Result<http::Response<String>>
where
    T: Serialize + Debug,
{
    let response =
        serde_json::to_string(&response).with_context(|_| error::SerializeToJsonSnafu {
            input: format!("{response:?}"),
        })?;
    http::Response::builder()
        .header("Content-Type", "application/json")
        .status(http::StatusCode::OK)
        .body(response)
        .context(error::InvalidHttpBodySnafu)
}

/// Returns a 404 response with an empty body.
pub(crate) fn to_not_found_response() -> Result<http::Response<String>> {
    http::Response::builder()
        .status(http::StatusCode::NOT_FOUND)
        .body(String::new())
        .context(error::InvalidHttpBodySnafu)
}

/// A successful result rendered only after the admin route selects its representation.
#[derive(Clone)]
pub(crate) struct AdminReply(Arc<dyn Fn(AdminResponseFormat) -> Response + Send + Sync>);

impl AdminReply {
    pub(crate) fn new(value: impl Serialize + Send + Sync + 'static) -> Self {
        Self(Arc::new(move |format| format.success(&value)))
    }

    /// Uses an endpoint's original plain-text body instead of formatting its JSON fields.
    pub(crate) fn with_text<T: Serialize + Send + Sync + 'static>(
        value: T,
        text: fn(&T) -> std::borrow::Cow<'_, str>,
    ) -> Self {
        Self(Arc::new(move |format| match format {
            AdminResponseFormat::Json => format.success(&value),
            AdminResponseFormat::Text => format.success(text(&value)),
        }))
    }
}

impl IntoResponse for AdminReply {
    fn into_response(self) -> Response {
        (HttpStatusCode::INTERNAL_SERVER_ERROR, Extension(self)).into_response()
    }
}

#[derive(Clone)]
pub(crate) struct AdminError(ErrorResponse);

impl<E: ErrorExt> From<E> for AdminError {
    fn from(error: E) -> Self {
        Self(ErrorResponse::from_error(error))
    }
}

impl IntoResponse for AdminError {
    fn into_response(self) -> Response {
        (HttpStatusCode::INTERNAL_SERVER_ERROR, Extension(self)).into_response()
    }
}

pub(crate) type AdminResult = std::result::Result<AdminReply, AdminError>;

/// Leaves extractor rejections and routing responses, including `Allow`, intact.
pub(crate) async fn render_admin_reply(
    format: AdminResponseFormat,
    mut response: Response,
) -> Response {
    if let Some(reply) = response.extensions_mut().remove::<AdminReply>() {
        (reply.0)(format)
    } else if let Some(error) = response.extensions_mut().remove::<AdminError>() {
        format.error(error.0)
    } else {
        response
    }
}

/// A [`Json`] extractor that renders malformed request bodies with the admin
/// error contract instead of axum's plain-text rejection.
pub(crate) struct AdminJson<T>(pub(crate) T);

impl<T, S> FromRequest<S> for AdminJson<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(
        mut req: Request,
        state: &S,
    ) -> std::result::Result<Self, Self::Rejection> {
        let Ok(format) = req.extract_parts::<AdminResponseFormat>().await;
        match Json::<T>::from_request(req, state).await {
            Ok(Json(value)) => Ok(Self(value)),
            Err(rejection) => Err(invalid_request_response(
                rejection.status(),
                rejection.body_text(),
                format,
            )),
        }
    }
}

/// A [`Query`] extractor that renders rejected query strings with the admin
/// error contract instead of axum's plain-text rejection.
pub(crate) struct AdminQuery<T>(pub(crate) T);

impl<T, S> FromRequestParts<S> for AdminQuery<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &S,
    ) -> std::result::Result<Self, Self::Rejection> {
        let Ok(format) = AdminResponseFormat::from_request_parts(parts, state).await;
        match Query::<T>::from_request_parts(parts, state).await {
            Ok(Query(value)) => Ok(Self(value)),
            Err(rejection) => Err(invalid_request_response(
                rejection.status(),
                rejection.body_text(),
                format,
            )),
        }
    }
}

/// Renders an invalid request without losing the HTTP status assigned by axum.
pub(crate) fn invalid_request_response(
    status: HttpStatusCode,
    message: String,
    format: AdminResponseFormat,
) -> Response {
    let mut response = format.error(ErrorResponse::from_error_message(
        StatusCode::InvalidArguments,
        message,
    ));
    // Extractor messages can echo request data. Keep the full diagnostic
    // in the body without sending an oversized response header.
    if response
        .headers()
        .get(GREPTIME_DB_HEADER_ERROR_MSG)
        .is_some_and(|value| value.len() > 512)
    {
        response.headers_mut().remove(GREPTIME_DB_HEADER_ERROR_MSG);
    }
    // Axum distinguishes, for example, an unsupported content type from malformed JSON.
    *response.status_mut() = status;
    response
}

/// Uses the same leadership predicate as the metasrv gRPC procedure service.
pub(crate) fn ensure_leader(metasrv: &Metasrv) -> Result<()> {
    ensure!(
        metasrv.is_leader(),
        error::IsNotLeaderSnafu {
            node_addr: metasrv.options().grpc.server_addr.clone(),
        }
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_admin_routes_without_renderer_return_500() {
        use axum::Router;
        use axum::body::Body;
        use axum::routing::get;
        use tower::ServiceExt;

        let app = Router::new()
            .route("/ok", get(|| async { AdminReply::new("OK") }))
            .route(
                "/err",
                get(|| async {
                    AdminError::from(
                        error::IsNotLeaderSnafu {
                            node_addr: "follower",
                        }
                        .build(),
                    )
                }),
            );
        for uri in ["/ok", "/err"] {
            let request = Request::builder().uri(uri).body(Body::empty()).unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(
                response.status(),
                HttpStatusCode::INTERNAL_SERVER_ERROR,
                "{uri}"
            );
        }
    }

    #[tokio::test]
    async fn test_long_rejection_omits_only_diagnostic_header() {
        let message = "错".repeat(256);
        let response = invalid_request_response(
            HttpStatusCode::UNPROCESSABLE_ENTITY,
            message.clone(),
            AdminResponseFormat::Json,
        );
        assert_eq!(HttpStatusCode::UNPROCESSABLE_ENTITY, response.status());
        assert!(
            !response
                .headers()
                .contains_key(GREPTIME_DB_HEADER_ERROR_MSG)
        );
        assert_eq!(
            response.headers()[common_error::GREPTIME_DB_HEADER_ERROR_CODE],
            "1004"
        );
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"], message);
        assert_eq!(body["code"], StatusCode::InvalidArguments as u32);
    }

    #[tokio::test]
    async fn test_invalid_request_response_keeps_status() {
        let response = invalid_request_response(
            HttpStatusCode::UNPROCESSABLE_ENTITY,
            "bad body".to_string(),
            AdminResponseFormat::Text,
        );
        assert_eq!(HttpStatusCode::UNPROCESSABLE_ENTITY, response.status());
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&bytes[..], b"bad body");
    }
}
