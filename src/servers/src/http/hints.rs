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

use axum::body::Body;
use axum::http::Request;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use common_telemetry::debug;
use session::context::QueryContext;
use session::hints::is_reserved_extension_key;

use crate::error::{InvalidParameterSnafu, Result};
use crate::hint_headers;

pub async fn extract_hints(mut request: Request<Body>, next: Next) -> Response {
    let hints = hint_headers::extract_hints(request.headers());
    let dedicated_read_preference = request
        .headers()
        .contains_key(&crate::http::header::GREPTIME_DB_HEADER_READ_PREFERENCE);
    let hints = match hint_headers::validate_public_hints(hints) {
        Ok(hints) => hints,
        Err(error) => return error.into_response(),
    };
    if let Some(query_ctx) = request.extensions_mut().get_mut::<QueryContext>()
        && let Err(error) = apply_hints(query_ctx, hints, dedicated_read_preference)
    {
        return error.into_response();
    }
    next.run(request).await
}

fn apply_hints(
    query_ctx: &mut QueryContext,
    hints: Vec<(String, String)>,
    dedicated_read_preference: bool,
) -> Result<()> {
    for (key, value) in hints {
        if is_reserved_extension_key(&key) {
            debug!(
                key = key.as_str(),
                "Ignoring reserved external query context extension key"
            );
            continue;
        }
        if key.eq_ignore_ascii_case(session::hints::READ_PREFERENCE_HINT) {
            if !dedicated_read_preference {
                let preference = value.parse::<session::ReadPreference>().map_err(|_| {
                    InvalidParameterSnafu {
                        reason: format!("Invalid read_preference hint: {value}"),
                    }
                    .build()
                })?;
                query_ctx.set_read_preference(preference);
            }
        } else {
            query_ctx.set_extension(key, value);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::routing::get;
    use common_query::request::INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY as COMMON_INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY;
    use query::options::FLOW_SCHEDULED_TIME_MILLIS;
    use session::context::{QueryContextBuilder, generate_remote_query_id};
    use session::hints::{
        INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY, READ_PREFERENCE_EXTENSION_KEY,
        REMOTE_QUERY_ID_EXTENSION_KEY, SCAN_READ_POLICY_EXTENSION_KEY,
    };
    use tower::ServiceExt;

    use super::{apply_hints, extract_hints};

    #[tokio::test]
    async fn test_http_read_preference_hint_validation() {
        async fn handler(called: axum::extract::State<Arc<AtomicBool>>) -> StatusCode {
            called.store(true, Ordering::SeqCst);
            StatusCode::OK
        }

        for (value, dedicated, status, called) in [
            ("bad", None, StatusCode::BAD_REQUEST, false),
            ("follower", None, StatusCode::BAD_REQUEST, false),
            ("leader", None, StatusCode::OK, true),
            ("LEADER", None, StatusCode::OK, true),
            ("bad", Some("leader"), StatusCode::OK, true),
        ] {
            let called_flag = Arc::new(AtomicBool::new(false));
            let mut request = Request::builder()
                .uri("/")
                .header("x-greptime-hints", format!("read_preference={value}"));
            if let Some(preference) = dedicated {
                request = request.header("x-greptime-read-preference", preference);
            }
            let response = Router::new()
                .route("/", get(handler))
                .with_state(called_flag.clone())
                .layer(axum::middleware::from_fn(
                    crate::http::read_preference::extract_read_preference,
                ))
                .layer(axum::middleware::from_fn(extract_hints))
                .layer(axum::Extension(QueryContextBuilder::default().build()))
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), status, "read_preference={value}");
            assert_eq!(called_flag.load(Ordering::SeqCst), called, "{value}");
        }
    }

    #[test]
    fn test_apply_hints_ignores_reserved_extension_keys_only() {
        let original_query_id = generate_remote_query_id();
        let mut query_ctx = QueryContextBuilder::default()
            .set_extension(
                REMOTE_QUERY_ID_EXTENSION_KEY.to_string(),
                original_query_id.clone(),
            )
            .build();

        apply_hints(
            &mut query_ctx,
            vec![
                (
                    REMOTE_QUERY_ID_EXTENSION_KEY.to_string(),
                    "spoofed".to_string(),
                ),
                (
                    INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY.to_string(),
                    "spoofed-regs".to_string(),
                ),
                (
                    READ_PREFERENCE_EXTENSION_KEY.to_string(),
                    "follower".to_string(),
                ),
                (
                    SCAN_READ_POLICY_EXTENSION_KEY.to_string(),
                    "bulk_once".to_string(),
                ),
                (
                    FLOW_SCHEDULED_TIME_MILLIS.to_string(),
                    "1700000000000".to_string(),
                ),
                ("ttl".to_string(), "7d".to_string()),
            ],
            false,
        )
        .unwrap();

        assert_eq!(
            query_ctx.remote_query_id(),
            Some(original_query_id.as_str())
        );
        assert!(
            query_ctx
                .extension(INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY)
                .is_none()
        );
        assert_eq!(query_ctx.read_preference(), session::ReadPreference::Leader);
        assert!(query_ctx.extension(READ_PREFERENCE_EXTENSION_KEY).is_none());
        assert!(
            query_ctx
                .extension(SCAN_READ_POLICY_EXTENSION_KEY)
                .is_none()
        );
        assert_eq!(
            query_ctx.extension(FLOW_SCHEDULED_TIME_MILLIS),
            Some("1700000000000")
        );
        assert_eq!(query_ctx.extension("ttl"), Some("7d"));
    }

    #[test]
    fn test_initial_dyn_filter_registration_key_matches_common_query_constant() {
        assert_eq!(
            INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY,
            COMMON_INITIAL_REMOTE_DYN_FILTER_REGISTRATIONS_EXTENSION_KEY
        );
    }
}
