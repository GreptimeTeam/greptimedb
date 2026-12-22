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

use std::convert::Infallible;
use std::fmt::Write;

use axum::Json;
use axum::extract::FromRequestParts;
use axum::http::header::{ACCEPT, VARY};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue};
use axum::response::{IntoResponse, Response};
use common_error::GREPTIME_DB_HEADER_ERROR_CODE;
use common_error::GREPTIME_DB_HEADER_ERROR_RETRY_HINT;
use common_error::status_code::StatusCode;
use serde::Serialize;

use crate::error::status_code_to_http_status;
use crate::http::result::error_result::ErrorResponse;

/// Representation of a metasrv admin response, including authentication failures.
/// Admin authentication and extractors share the selection in the request extensions
/// so that the first one to negotiate `Accept` also determines the handler's format.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AdminResponseFormat {
    #[default]
    Json,
    Text,
}

impl AdminResponseFormat {
    /// Selects text when explicitly accepted without an explicit JSON range.
    pub(crate) fn from_headers(headers: &HeaderMap) -> Self {
        let mut text = false;
        for header in headers.get_all(ACCEPT) {
            let Ok(value) = header.to_str() else { continue };
            for range in split_unquoted(value, ',') {
                let mut params = split_unquoted(range, ';');
                let media = params.next().unwrap_or_default().trim();
                if params
                    .filter_map(|p| p.split_once('='))
                    .any(|(name, value)| {
                        name.trim().eq_ignore_ascii_case("q")
                            && value.trim().parse::<f32>() == Ok(0.0)
                    })
                {
                    continue;
                }
                if media.eq_ignore_ascii_case("application/json") {
                    return Self::Json;
                }
                text |= media.eq_ignore_ascii_case("text/plain");
            }
        }
        if text { Self::Text } else { Self::Json }
    }

    /// Renders successful data as JSON or readable text.
    pub fn success(self, value: impl Serialize) -> Response {
        let response = match self {
            Self::Json => Json(value).into_response(),
            Self::Text => match serde_json::to_value(value) {
                Ok(value) => text_value(value).into_response(),
                Err(_) => {
                    return self.error(ErrorResponse::from_error_message(
                        StatusCode::Internal,
                        "Failed to serialize admin response".to_string(),
                    ));
                }
            },
        };
        vary_accept(response)
    }

    /// Preserves the error status, diagnostic masking and numeric error code.
    pub fn error(self, error: ErrorResponse) -> Response {
        let response = match self {
            Self::Json => error.into_response(),
            Self::Text => {
                let code = error.code();
                let retry_hint = error.retry_hint();
                let status = StatusCode::from_u32(code).unwrap_or(StatusCode::Unknown);
                let mut response =
                    (status_code_to_http_status(&status), error.into_message()).into_response();
                response
                    .headers_mut()
                    .insert(GREPTIME_DB_HEADER_ERROR_CODE, code.into());
                response.headers_mut().insert(
                    GREPTIME_DB_HEADER_ERROR_RETRY_HINT,
                    HeaderValue::from_static(retry_hint.as_str()),
                );
                response
            }
        };
        vary_accept(response)
    }
}

impl<S: Send + Sync> FromRequestParts<S> for AdminResponseFormat {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Self::Rejection> {
        Ok(*parts
            .extensions
            .get_or_insert_with(|| Self::from_headers(&parts.headers)))
    }
}

fn vary_accept(mut response: Response) -> Response {
    response
        .headers_mut()
        .append(VARY, HeaderValue::from_static("Accept"));
    response
}

fn split_unquoted(value: &str, delimiter: char) -> impl Iterator<Item = &str> {
    let mut quoted = false;
    let mut escaped = false;
    value.split(move |c| {
        if escaped {
            escaped = false;
        } else if quoted && c == '\\' {
            escaped = true;
        } else if c == '"' {
            quoted = !quoted;
        } else if !quoted && c == delimiter {
            return true;
        }
        false
    })
}

fn text_value(value: serde_json::Value) -> String {
    use serde_json::Value;
    match value {
        Value::String(s) => s,
        Value::Object(fields) => {
            let mut output = String::new();
            for (key, value) in fields {
                if !output.is_empty() {
                    output.push('\n');
                }
                output.push_str(&key);
                output.push('=');
                match value {
                    Value::String(s) => output.push_str(&s),
                    other => {
                        let _ = write!(output, "{other}");
                    }
                }
            }
            output
        }
        Value::Array(items) => items
            .into_iter()
            .map(text_value)
            .collect::<Vec<_>>()
            .join("\n"),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;
    use axum::http::StatusCode as HttpStatusCode;
    use axum::http::header::CONTENT_TYPE;
    use common_error::ext::{ErrorExt, RetryHint};
    use common_error::mock::MockError;

    use super::*;
    use crate::error;

    fn format(accept: &[&str]) -> AdminResponseFormat {
        let mut headers = HeaderMap::new();
        for value in accept {
            headers.append(ACCEPT, HeaderValue::from_str(value).unwrap());
        }
        AdminResponseFormat::from_headers(&headers)
    }

    #[test]
    fn test_response_format_defaults_to_json() {
        assert_eq!(AdminResponseFormat::Json, format(&[]));
        assert_eq!(AdminResponseFormat::Json, format(&["*/*"]));
        assert_eq!(AdminResponseFormat::Json, format(&["application/json"]));
        assert_eq!(
            AdminResponseFormat::Json,
            format(&["text/html,application/xhtml+xml,*/*;q=0.8"])
        );
    }

    #[test]
    fn test_response_format_ignores_quoted_delimiters() {
        assert_eq!(
            AdminResponseFormat::Json,
            format(&[r#"text/html;note="a,text/plain,b", */*"#])
        );
        assert_eq!(
            AdminResponseFormat::Text,
            format(&[r#"text/plain;note="a\";q=0;b""#])
        );
    }

    #[test]
    fn test_response_format_negotiates_text() {
        assert_eq!(AdminResponseFormat::Text, format(&["text/plain"]));
        assert_eq!(AdminResponseFormat::Text, format(&["text/plain, */*"]));
        // Explicitly accepting JSON keeps the JSON envelope.
        assert_eq!(
            AdminResponseFormat::Json,
            format(&["text/plain, application/json"])
        );
        assert_eq!(
            AdminResponseFormat::Json,
            format(&["text/plain", "application/json"])
        );
        // A zero-quality range does not count as accepted.
        assert_eq!(AdminResponseFormat::Json, format(&["text/plain;q=0"]));
        assert_eq!(AdminResponseFormat::Json, format(&["text/plain;Q=0"]));
        assert_eq!(
            AdminResponseFormat::Text,
            format(&["text/plain, application/json;q=0"])
        );
        assert_eq!(
            AdminResponseFormat::Text,
            format(&["text/plain, application/json;Q=0"])
        );
    }

    #[tokio::test]
    async fn test_admin_success_formats() {
        let value = serde_json::json!({"enabled": true});
        for (format, content_type, body) in [
            (
                AdminResponseFormat::Json,
                "application/json",
                r#"{"enabled":true}"#,
            ),
            (
                AdminResponseFormat::Text,
                "text/plain; charset=utf-8",
                "enabled=true",
            ),
        ] {
            let response = format.success(&value);
            assert_eq!(HttpStatusCode::OK, response.status());
            assert_eq!(response.headers()[CONTENT_TYPE], content_type);
            assert_eq!(response.headers()[VARY], "Accept");
            let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            assert_eq!(&bytes[..], body.as_bytes());
        }
    }

    fn invalid_argument() -> error::Error {
        error::InvalidParameterSnafu {
            reason: "bad argument",
        }
        .build()
    }

    #[tokio::test]
    async fn test_admin_error_renders_json_envelope() {
        let response =
            AdminResponseFormat::Json.error(ErrorResponse::from_error(invalid_argument()));
        assert_eq!(HttpStatusCode::BAD_REQUEST, response.status());
        assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
        assert_eq!(response.headers()[VARY], "Accept");
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["code"], StatusCode::InvalidArguments as u32);
        assert!(
            body["error"].as_str().unwrap().contains("bad argument"),
            "unexpected error: {body}"
        );
    }

    #[tokio::test]
    async fn test_admin_error_renders_text() {
        let error = invalid_argument();
        let message = error.output_msg();
        let response = AdminResponseFormat::Text.error(ErrorResponse::from_error(error));
        assert_eq!(HttpStatusCode::BAD_REQUEST, response.status());
        assert_eq!(
            response.headers()[CONTENT_TYPE],
            "text/plain; charset=utf-8"
        );
        assert_eq!(response.headers()[GREPTIME_DB_HEADER_ERROR_CODE], "1004");
        assert_eq!(response.headers()[VARY], "Accept");
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&bytes[..], message.as_bytes());
    }

    #[tokio::test]
    async fn test_admin_error_text_preserves_retry_hint() {
        let error =
            MockError::new(StatusCode::Internal).with_retry_hint(RetryHint::RetryAfterRouteRefresh);
        let response = AdminResponseFormat::Text.error(ErrorResponse::from_error(error));
        assert_eq!(
            response.headers()[GREPTIME_DB_HEADER_ERROR_RETRY_HINT],
            "retry_after_route_refresh"
        );
    }

    #[tokio::test]
    async fn test_admin_error_text_masks_internal_details() {
        let error = error::Error::Internal {
            err_msg: "private detail".to_string(),
        };
        let response = AdminResponseFormat::Text.error(ErrorResponse::from_error(error));
        assert_eq!(HttpStatusCode::INTERNAL_SERVER_ERROR, response.status());
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body = std::str::from_utf8(&bytes).unwrap();
        assert!(!body.contains("private detail"), "leaked details: {body}");
        assert!(body.contains("Internal error"), "unexpected body: {body}");
    }
}
