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

use std::borrow::Cow;

use ::auth::{
    AuthMethod, DefaultPermissionChecker, METASRV_ADMIN, PermissionCheckerRef, PermissionReq,
    PermissionResp, UserProviderRef,
};
use axum::Json;
use axum::extract::{Request, State};
use axum::http::{self, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
#[cfg(test)]
use base64::Engine;
#[cfg(test)]
use base64::prelude::BASE64_STANDARD;
use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
use common_catalog::{build_db_string, parse_catalog_and_schema_from_db_string};
use common_error::ext::ErrorExt;
use common_telemetry::warn;
use headers::Header;
use serde::Serialize;
pub use servers_api::http::authorize::AuthScheme;
use servers_api::http::authorize::{Password, Username, decode_basic};
use session::context::{QueryContext, QueryContextBuilder};
use snafu::{OptionExt, ResultExt, ensure};

use crate::http::header::{GreptimeDbName, timezone_from_headers};
use crate::http::result::admin_response::AdminResponseFormat;
use crate::http::result::error_result::ErrorResponse;
use crate::http::splunk::is_splunk_request;
use crate::http::{
    AUTHORIZATION_HEADER, HTTP_API_PREFIX_WITHOUT_TRAILING_SLASH, PUBLIC_API_PREFIX, is_namespace,
};
use crate::influxdb::{is_influxdb_request, is_influxdb_v2_request};
use servers_api::error::{
    self, AuthSnafu, InvalidAuthHeaderInvisibleASCIISnafu, InvalidAuthHeaderSnafu,
    InvalidParameterSnafu, NotFoundAuthHeaderSnafu, NotFoundInfluxAuthSnafu, Result,
    UnsupportedAuthSchemeSnafu, UrlDecodeSnafu,
};

/// AuthState is a holder state for [`UserProviderRef`]
/// during [`check_http_auth`] function in axum's middleware
#[derive(Clone)]
pub struct AuthState {
    user_provider: Option<UserProviderRef>,
    permission_checker: PermissionCheckerRef,
}

impl AuthState {
    pub fn new(user_provider: Option<UserProviderRef>) -> Self {
        Self {
            user_provider,
            permission_checker: DefaultPermissionChecker::arc(),
        }
    }

    /// Uses the registered checker for administration requests.
    pub fn with_permission_checker(mut self, checker: Option<PermissionCheckerRef>) -> Self {
        if let Some(checker) = checker {
            self.permission_checker = checker;
        }
        self
    }
}

/// Public authentication configuration used by browser clients.
#[derive(Debug, Serialize)]
pub(crate) struct AuthConfig {
    auth_required: bool,
    methods: Vec<AuthMethod>,
}

/// Returns the configured login methods without requiring authentication.
pub(crate) async fn auth_config(State(auth_state): State<AuthState>) -> Json<AuthConfig> {
    let (auth_required, methods) = match auth_state.user_provider {
        Some(user_provider) => (true, user_provider.auth_methods()),
        None => (false, Vec::new()),
    };

    Json(AuthConfig {
        auth_required,
        methods,
    })
}

pub async fn inner_auth<B>(
    user_provider: Option<UserProviderRef>,
    mut req: Request<B>,
) -> std::result::Result<Request<B>, Response> {
    // 1. prepare
    let (catalog, schema) = match parse_request_catalog_and_schema(&req) {
        Ok(scope) => scope,
        Err(e) => {
            warn!(e; "extract catalog and schema failed");
            return Err(ErrorResponse::from_error(e).into_response());
        }
    };
    let timezone = match timezone_from_headers(req.headers()) {
        Ok(timezone) => timezone,
        Err(e) => return Err(ErrorResponse::from_error(e).into_response()),
    };
    let query_ctx_builder = QueryContextBuilder::default()
        .current_catalog(catalog.clone())
        .current_schema(schema.unwrap_or_default())
        .timezone(timezone);

    let query_ctx = query_ctx_builder.build();
    let need_auth = need_auth(&req);

    // 2. check if auth is needed
    let user_provider = if let Some(user_provider) = user_provider.filter(|_| need_auth) {
        user_provider
    } else {
        query_ctx.set_current_user(auth::userinfo_by_name(None));
        let _ = req.extensions_mut().insert(query_ctx);
        return Ok(req);
    };

    // 3. authenticate credentials only; schema admission happens in Stage 2.
    //    A Bearer header selects token authentication via
    //    [`UserProvider::authenticate_bearer_token`], with no password fallback.
    let profiling = is_namespace(req.uri().path(), "/debug/prof");
    let (authenticated, failure_message) = if let Some(token) = extract_bearer_token(&req) {
        // A process-wide profile has no database target. A request selector
        // must not choose the catalog used to authenticate an administrator.
        let auth_catalog = if profiling {
            DEFAULT_CATALOG_NAME
        } else {
            &catalog
        };
        (
            user_provider
                .authenticate_bearer_token(token, auth_catalog)
                .await,
            "bearer token authentication failed",
        )
    } else {
        let (username, password) = match extract_username_and_password(&req) {
            Ok(credentials) => credentials,
            Err(e) => {
                warn!(e; "extract username and password failed");
                crate::metrics::METRIC_AUTH_FAILURE
                    .with_label_values(&[e.status_code().as_ref()])
                    .inc();
                if is_splunk_request(&req) {
                    // HEC: missing header -> 2 ("token is required"), else 4 ("invalid token").
                    let (status, code) = match &e {
                        error::Error::NotFoundAuthHeader { .. } => (StatusCode::UNAUTHORIZED, 2),
                        _ => (StatusCode::FORBIDDEN, 4),
                    };
                    return Err(splunk_hec_err(status, code));
                }
                return Err(err_response(e));
            }
        };
        (
            user_provider
                .authenticate(
                    auth::Identity::UserId(&username, None),
                    auth::Password::PlainText(password),
                )
                .await,
            "authenticate failed",
        )
    };
    match authenticated {
        Ok(userinfo) => {
            if profiling && !userinfo.is_admin() {
                return Err(ErrorResponse::from_error_message(
                    common_error::status_code::StatusCode::PermissionDenied,
                    "Process profiling requires administrator privileges".to_string(),
                )
                .into_response());
            }
            query_ctx.set_current_user(userinfo);
            req.extensions_mut().insert(user_provider);
            let _ = req.extensions_mut().insert(query_ctx);
            Ok(req)
        }
        Err(e) => {
            warn!(e; "{failure_message}");
            crate::metrics::METRIC_AUTH_FAILURE
                .with_label_values(&[e.status_code().as_ref()])
                .inc();
            // HEC: bad credentials -> 4 ("invalid token", 403).
            if is_splunk_request(&req) {
                return Err(splunk_hec_err(StatusCode::FORBIDDEN, 4));
            }
            Err(err_response(e))
        }
    }
}

/// Bind authenticated /v1 routes while preserving public and operational routes.
pub(crate) async fn bind_v1_schema_scope(req: Request, next: Next) -> Response {
    let path = req
        .extensions()
        .get::<axum::extract::OriginalUri>()
        .map_or_else(|| req.uri().path(), |uri| uri.path());
    if is_authenticated_v1_path(path) {
        bind_schema_scope(req, next).await
    } else {
        next.run(req).await
    }
}

/// Stage 2a middleware for non-form single-schema HTTP routes.
///
/// Defaults an omitted schema (`""`) to [`DEFAULT_SCHEMA_NAME`] and authorizes
/// the resolved `(catalog, schema)` scope when the request was authenticated
/// in Stage 1 (`UserProviderRef` present in request extensions).
pub async fn bind_schema_scope(mut req: Request, next: Next) -> Response {
    let user_provider = req.extensions().get::<UserProviderRef>().cloned();
    let scope = req.extensions_mut().get_mut::<QueryContext>().map(|ctx| {
        if ctx.current_schema().is_empty() {
            ctx.set_current_schema(DEFAULT_SCHEMA_NAME);
        }
        (
            ctx.current_catalog().to_string(),
            ctx.current_schema(),
            ctx.current_user(),
        )
    });
    if let (Some(provider), Some((catalog, schema, user))) = (user_provider, scope.as_ref())
        && let Err(error) = provider.authorize(catalog, schema, user).await
    {
        warn!(error; "schema authorization failed");
        crate::metrics::METRIC_AUTH_FAILURE
            .with_label_values(&[error.status_code().as_ref()])
            .inc();
        if is_splunk_request(&req)
            && matches!(
                error.status_code(),
                common_error::status_code::StatusCode::AccessDenied
                    | common_error::status_code::StatusCode::PermissionDenied
            )
        {
            return splunk_hec_err(StatusCode::FORBIDDEN, 4);
        }
        return ErrorResponse::from_error(error).into_response();
    }
    if let (Some(ctx), Some((catalog, schema, _))) = (req.extensions().get::<QueryContext>(), scope)
    {
        ctx.set_metrics_db(build_db_string(&catalog, &schema));
    }
    next.run(req).await
}

/// Resolves and authorizes the effective database for single-schema form-capable handlers.
///
/// Precedence: non-empty `db` parameter -> non-empty `query_ctx.current_schema()` ->
/// [`DEFAULT_SCHEMA_NAME`]. Authorizes the resolved target before mutating `query_ctx`.
pub(crate) async fn select_database(
    query_ctx: &mut QueryContext,
    db: Option<&str>,
    user_provider: Option<&UserProviderRef>,
) -> Result<()> {
    let (catalog, schema) = if let Some((catalog, schema)) = parse_db_selector(db)? {
        (catalog, schema)
    } else if !query_ctx.current_schema().is_empty() {
        (
            query_ctx.current_catalog().to_string(),
            query_ctx.current_schema(),
        )
    } else {
        (
            query_ctx.current_catalog().to_string(),
            DEFAULT_SCHEMA_NAME.to_string(),
        )
    };
    if let Some(provider) = user_provider
        && let Err(error) = provider
            .authorize(&catalog, &schema, &query_ctx.current_user())
            .await
    {
        crate::metrics::METRIC_AUTH_FAILURE
            .with_label_values(&[error.status_code().as_ref()])
            .inc();
        return Err(error).context(AuthSnafu);
    }
    query_ctx.set_current_catalog(&catalog);
    query_ctx.set_current_schema(&schema);
    query_ctx.set_metrics_db(build_db_string(&catalog, &schema));
    Ok(())
}

/// Returns the first non-empty string among `primary` and `fallback`.
pub(crate) fn first_non_empty<'a>(
    primary: Option<&'a str>,
    fallback: Option<&'a str>,
) -> Option<&'a str> {
    primary
        .filter(|s| !s.is_empty())
        .or_else(|| fallback.filter(|s| !s.is_empty()))
}

/// Parses an optional `[<catalog>-]<schema>` selector.
///
/// Bare empty inputs (`None` or `Some("")`) return `Ok(None)`. Non-empty inputs
/// whose parsed catalog or schema is empty (e.g. `"greptime-"`) are rejected as
/// `InvalidParameter`.
pub(crate) fn parse_db_selector(db: Option<&str>) -> Result<Option<(String, String)>> {
    let Some(db) = db.filter(|db| !db.is_empty()) else {
        return Ok(None);
    };
    let (catalog, schema) = parse_catalog_and_schema_from_db_string(db);
    ensure!(
        !catalog.is_empty() && !schema.is_empty(),
        InvalidParameterSnafu {
            reason: format!("Invalid database name: {db}"),
        }
    );
    Ok(Some((catalog, schema)))
}

pub async fn check_http_auth(
    State(auth_state): State<AuthState>,
    req: Request,
    next: Next,
) -> Response {
    match inner_auth(auth_state.user_provider, req).await {
        Ok(req) => next.run(req).await,
        Err(resp) => resp,
    }
}

/// Authenticates a cluster administration request independently of database access.
/// No provider preserves the unauthenticated deployment mode.
pub async fn inner_admin_auth<B>(
    user_provider: Option<UserProviderRef>,
    permission_checker: PermissionCheckerRef,
    mut req: Request<B>,
) -> std::result::Result<Request<B>, Response> {
    let Some(provider) = user_provider else {
        return Ok(req);
    };
    let format = AdminResponseFormat::from_headers(req.headers());
    req.extensions_mut().insert(format);
    let user = if let Some(token) = extract_bearer_token(&req) {
        // Admin operations have no database target. Never let a caller-selected
        // catalog change the identity used for cluster administration.
        provider
            .authenticate_bearer_token(token, common_catalog::consts::DEFAULT_CATALOG_NAME)
            .await
    } else {
        let (username, password) = match auth_header(&req) {
            Ok(AuthScheme::Basic(username, password)) => (username, password),
            Err(err) => return Err(admin_auth_failure(err, format)),
        };
        provider
            .authenticate(
                auth::Identity::UserId(&username, None),
                auth::Password::PlainText(password),
            )
            .await
    }
    .map_err(|err| admin_auth_failure(err, format))?;

    if matches!(
        permission_checker
            .check_permission(user.clone(), PermissionReq::Action(METASRV_ADMIN))
            .map_err(|err| format.error(ErrorResponse::from_error(err)))?,
        PermissionResp::Reject
    ) {
        return Err(format.error(ErrorResponse::from_error_message(
            common_error::status_code::StatusCode::PermissionDenied,
            "Permission denied for metasrv administration".to_string(),
        )));
    }
    let query_ctx = req
        .extensions()
        .get::<QueryContext>()
        .cloned()
        .unwrap_or_else(|| QueryContextBuilder::default().build());
    query_ctx.set_current_user(user);
    req.extensions_mut().insert(query_ctx);
    Ok(req)
}

fn admin_auth_failure(err: impl ErrorExt, format: AdminResponseFormat) -> Response {
    let status = err.status_code();
    warn!("Admin authentication failed: {}", status.as_ref());
    crate::metrics::METRIC_AUTH_FAILURE
        .with_label_values(&[status.as_ref()])
        .inc();
    format.error(ErrorResponse::from_error(err))
}

/// Applies the metasrv policy to matched admin routes, including plugin routes.
pub async fn check_admin_auth(
    State(auth_state): State<AuthState>,
    req: Request,
    next: Next,
) -> Response {
    let path = req
        .extensions()
        .get::<axum::extract::OriginalUri>()
        .map_or_else(|| req.uri().path(), |uri| uri.path());
    if !is_namespace(path, "/admin") {
        return next.run(req).await;
    }
    match inner_admin_auth(auth_state.user_provider, auth_state.permission_checker, req).await {
        Ok(req) => next.run(req).await,
        Err(resp) => resp,
    }
}

/// HEC-shaped auth error (`{"text","code"}`) so Splunk clients can branch on `code`.
fn splunk_hec_err(status: StatusCode, code: u32) -> Response {
    let text = match code {
        2 => "Token is required",
        4 => "Invalid token",
        _ => "Unauthorized",
    };
    (
        status,
        axum::Json(serde_json::json!({ "text": text, "code": code })),
    )
        .into_response()
}

fn err_response(err: impl ErrorExt) -> Response {
    (StatusCode::UNAUTHORIZED, ErrorResponse::from_error(err)).into_response()
}

/// Extracts `(catalog, Option<schema>)` from HTTP header or query selectors.
///
/// Bare empty selectors (`x-greptime-db-name: ""`, `?db=`, `?bucket=`) are treated
/// as omitted (`None`), while non-empty malformed selectors (e.g. `"greptime-"`)
/// are rejected immediately with `InvalidParameter`.
pub(crate) fn parse_request_catalog_and_schema<B>(
    request: &Request<B>,
) -> Result<(String, Option<String>)> {
    if let Some(header_db) = request
        .headers()
        .get(GreptimeDbName::name())
        // A value that is not visible ASCII is ignored, as if the header were absent.
        .and_then(|header| header.to_str().ok())
        .filter(|db| !db.is_empty())
    {
        return match parse_db_selector(Some(header_db))? {
            Some((catalog, schema)) => Ok((catalog, Some(schema))),
            None => Ok((DEFAULT_CATALOG_NAME.to_string(), None)),
        };
    }

    let query = request.uri().query().unwrap_or_default();
    let raw_query_db = if is_influxdb_v2_request(request) {
        extract_db_from_query(query).or_else(|| extract_bucket_from_query(query))
    } else {
        extract_db_from_query(query)
    };
    let Some(raw_query_db) = raw_query_db else {
        return Ok((DEFAULT_CATALOG_NAME.to_string(), None));
    };
    let decoded = urlencoding::decode(raw_query_db).context(UrlDecodeSnafu)?;
    match parse_db_selector(Some(decoded.as_ref()))? {
        Some((catalog, schema)) => Ok((catalog, Some(schema))),
        None => Ok((DEFAULT_CATALOG_NAME.to_string(), None)),
    }
}

pub fn extract_catalog_and_schema<B>(request: &Request<B>) -> (String, String) {
    // parse database from header
    let dbname = request
        .headers()
        .get(GreptimeDbName::name())
        // A value that is not visible ASCII is ignored, as if the header were absent.
        .and_then(|header| header.to_str().ok())
        .filter(|db| !db.is_empty())
        .or_else(|| {
            let query = request.uri().query().unwrap_or_default();
            if is_influxdb_v2_request(request) {
                extract_db_from_query(query).or_else(|| extract_bucket_from_query(query))
            } else {
                extract_db_from_query(query)
            }
        })
        .unwrap_or(DEFAULT_SCHEMA_NAME);

    parse_catalog_and_schema_from_db_string(dbname)
}

fn get_influxdb_credentials<B>(request: &Request<B>) -> Result<Option<(Username, Password)>> {
    // compat with influxdb v2 and v1
    if let Some(header) = request.headers().get(http::header::AUTHORIZATION) {
        // try header
        let (auth_scheme, credential) = header
            .to_str()
            .context(InvalidAuthHeaderInvisibleASCIISnafu)?
            .split_once(' ')
            .context(InvalidAuthHeaderSnafu)?;

        let (username, password) = match auth_scheme.to_lowercase().as_str() {
            "token" => {
                let (u, p) = credential.split_once(':').context(InvalidAuthHeaderSnafu)?;
                (u.to_string(), p.to_string().into())
            }
            "basic" => decode_basic(credential)?,
            _ => UnsupportedAuthSchemeSnafu { name: auth_scheme }.fail()?,
        };

        Ok(Some((username, password)))
    } else {
        // try u and p in query
        let Some(query_str) = request.uri().query() else {
            return Ok(None);
        };

        match extract_influxdb_user_from_query(query_str) {
            (None, None) => Ok(None),
            (Some(username), Some(password)) => Ok(Some((username, password.into()))),
            _ => InvalidParameterSnafu {
                reason: "influxdb auth: username and password must be provided together"
                    .to_string(),
            }
            .fail(),
        }
    }
}

fn get_splunk_credentials<B>(request: &Request<B>) -> Result<Option<(Username, Password)>> {
    let Some(header) = request.headers().get(http::header::AUTHORIZATION) else {
        return Ok(None);
    };
    let (auth_scheme, credential) = header
        .to_str()
        .context(InvalidAuthHeaderInvisibleASCIISnafu)?
        .split_once(' ')
        .context(InvalidAuthHeaderSnafu)?;

    let (username, password) = match auth_scheme.to_lowercase().as_str() {
        "splunk" => {
            let (u, p) = credential.split_once(':').context(InvalidAuthHeaderSnafu)?;
            (u.to_string(), p.to_string().into())
        }
        "basic" => decode_basic(credential)?,
        _ => UnsupportedAuthSchemeSnafu { name: auth_scheme }.fail()?,
    };
    Ok(Some((username, password)))
}

pub fn extract_username_and_password<B>(request: &Request<B>) -> Result<(Username, Password)> {
    Ok(if is_influxdb_request(request) {
        // compatible with influxdb auth
        get_influxdb_credentials(request)?.context(NotFoundInfluxAuthSnafu)?
    } else if is_splunk_request(request) {
        get_splunk_credentials(request)?.context(NotFoundAuthHeaderSnafu)?
    } else {
        // normal http auth
        let scheme = auth_header(request)?;
        match scheme {
            AuthScheme::Basic(username, password) => (username, password),
        }
    })
}

/// Extracts an opaque bearer token from an `Authorization: Bearer <token>`
/// header (the standard or `x-greptime-auth` header).
///
/// Returns `None` for any other scheme (`Basic`, influxdb `Token`, splunk
/// `Splunk`, …) so the caller can fall through to the username/password path.
fn extract_bearer_token<B>(req: &Request<B>) -> Option<&str> {
    let header = req
        .headers()
        .get(AUTHORIZATION_HEADER)
        .or_else(|| req.headers().get(http::header::AUTHORIZATION))?;
    let value = header.to_str().ok()?;
    // HTTP authentication schemes are case-insensitive (RFC 9110 §11.1), so
    // match the scheme with `eq_ignore_ascii_case` — but never lowercase the
    // *token* itself, which is opaque and case-sensitive. Returns a borrow
    // into the request's headers, so there is no allocation.
    let (scheme, token) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim_start();
    (!token.is_empty()).then_some(token)
}

fn auth_header<B>(req: &Request<B>) -> Result<AuthScheme> {
    let auth_header = req
        .headers()
        .get(AUTHORIZATION_HEADER)
        .or_else(|| req.headers().get(http::header::AUTHORIZATION))
        .context(error::NotFoundAuthHeaderSnafu)?
        .to_str()
        .context(InvalidAuthHeaderInvisibleASCIISnafu)?;

    auth_header.try_into()
}

fn is_authenticated_v1_path(path: &str) -> bool {
    is_namespace(path, HTTP_API_PREFIX_WITHOUT_TRAILING_SLASH)
        && !PUBLIC_API_PREFIX.iter().any(|api| is_namespace(path, api))
}

fn need_auth<B>(req: &Request<B>) -> bool {
    let path = req.uri().path();
    is_authenticated_v1_path(path) || is_namespace(path, "/debug")
}

fn extract_param_from_query<'a>(query: &'a str, param: &'a str) -> Option<&'a str> {
    let prefix = format!("{}=", param);
    for pair in query.split('&') {
        if let Some(param) = pair.strip_prefix(&prefix) {
            return if param.is_empty() { None } else { Some(param) };
        }
    }
    None
}

fn extract_db_from_query(query: &str) -> Option<&str> {
    extract_param_from_query(query, "db")
}

/// InfluxDB v2 uses "bucket" instead of "db"
/// https://docs.influxdata.com/influxdb/v1/tools/api/#apiv2write-http-endpoint
fn extract_bucket_from_query(query: &str) -> Option<&str> {
    extract_param_from_query(query, "bucket")
}

/// Decodes like InfluxDB's Go `url.ParseQuery`, where `+` is a space, allocating
/// only when the input is escaped. Returns `None` if it does not decode to UTF-8.
fn decode_query_component(s: &str) -> Option<Cow<'_, str>> {
    if !s.contains('+') {
        return urlencoding::decode(s).ok();
    }
    let spaced = s.replace('+', " ");
    match urlencoding::decode(&spaced).ok()? {
        Cow::Borrowed(_) => Some(Cow::Owned(spaced)),
        Cow::Owned(decoded) => Some(Cow::Owned(decoded)),
    }
}

/// A pair that does not decode to UTF-8 is skipped rather than lossily replaced.
fn extract_influxdb_user_from_query(query: &str) -> (Option<String>, Option<String>) {
    let mut username = None;
    let mut password = None;

    for pair in query.split('&') {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        let Some(name) = decode_query_component(name) else {
            continue;
        };
        let slot = match name.as_ref() {
            "u" => &mut username,
            "p" => &mut password,
            _ => continue,
        };
        if let Some(value) = decode_query_component(value)
            && !value.is_empty()
        {
            *slot = Some(value.into_owned());
        }
    }
    (username, password)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::assert_matches;

    use common_base::secrets::ExposeSecret;

    use super::*;

    pub(crate) struct ScopedUserProvider;

    /// A provider that admits users to a catalog but to no schema, as a user
    /// holding only catalog-scoped grants would be.
    struct CatalogOnlyUserProvider;

    #[async_trait::async_trait]
    impl auth::UserProvider for CatalogOnlyUserProvider {
        fn name(&self) -> &str {
            "catalog-only-test"
        }

        async fn authenticate(
            &self,
            _: auth::Identity<'_>,
            _: auth::Password<'_>,
        ) -> auth::error::Result<auth::UserInfoRef> {
            Ok(auth::userinfo_by_name(Some("reader".to_string())))
        }

        async fn authorize(
            &self,
            _: &str,
            _: &str,
            _: &auth::UserInfoRef,
        ) -> auth::error::Result<()> {
            auth::error::PermissionDeniedSnafu.fail()
        }

        async fn authorize_catalog(
            &self,
            catalog: &str,
            _: &auth::UserInfoRef,
        ) -> auth::error::Result<()> {
            if catalog == "greptime" {
                Ok(())
            } else {
                auth::error::AccessDeniedSnafu {
                    catalog,
                    schema: "*",
                    username: "reader".to_string(),
                }
                .fail()
            }
        }

        async fn authenticate_bearer_token(
            &self,
            token: &str,
            _: &str,
        ) -> auth::error::Result<auth::UserInfoRef> {
            if token == "valid" {
                Ok(auth::userinfo_by_name(Some("reader".to_string())))
            } else {
                auth::error::UserPasswordMismatchSnafu { username: "reader" }.fail()
            }
        }
    }

    #[tokio::test]
    async fn test_catalog_scoped_routes_skip_schema_authorization() {
        use axum::body::Body;
        use axum::http::Method;
        use axum::{Extension, Router, routing};
        use tower::ServiceExt;

        use crate::http::{HttpOptions, HttpServerBuilder};

        async fn authenticated(Extension(ctx): Extension<QueryContext>) -> StatusCode {
            assert_eq!(ctx.current_user().username(), "reader");
            assert_eq!(ctx.current_schema(), "");
            StatusCode::OK
        }

        // Supply catalog-scoped routes even when the dashboard feature is off.
        let catalog_routes = Router::new()
            .nest(
                "/v1/dashboards",
                Router::new().route("/", routing::get(authenticated)).route(
                    "/{dashboard_name}",
                    routing::post(authenticated).delete(authenticated),
                ),
            )
            .route("/v1/users/current", routing::get(authenticated));
        let schema_routes = Router::new().nest(
            "/v1",
            Router::new().route(
                "/schema-scoped",
                routing::get(authenticated).post(authenticated),
            ),
        );
        let server = HttpServerBuilder::new(HttpOptions::default())
            .with_user_provider(std::sync::Arc::new(CatalogOnlyUserProvider))
            .with_catalog_scoped_router(catalog_routes)
            .with_extra_router(schema_routes)
            .build();
        let app = server.build(server.make_app()).unwrap();

        for (method, path, status) in [
            (Method::GET, "/v1/dashboards", StatusCode::OK),
            (Method::HEAD, "/v1/dashboards", StatusCode::OK),
            (Method::POST, "/v1/dashboards/d1", StatusCode::OK),
            (Method::DELETE, "/v1/dashboards/d1", StatusCode::OK),
            (Method::GET, "/v1/users/current", StatusCode::OK),
            (Method::HEAD, "/v1/users/current", StatusCode::OK),
            (Method::GET, "/v1/schema-scoped", StatusCode::FORBIDDEN),
            (Method::POST, "/v1/schema-scoped", StatusCode::FORBIDDEN),
        ] {
            for (header, value) in [
                (http::header::AUTHORIZATION.as_str(), "Basic cmVhZGVyOng="),
                (AUTHORIZATION_HEADER, "Bearer valid"),
            ] {
                let req = Request::builder()
                    .method(&method)
                    .uri(path)
                    .header(header, value)
                    .body(Body::empty())
                    .unwrap();
                let response = app.clone().oneshot(req).await.unwrap();
                assert_eq!(response.status(), status, "{method} {path} via {header}");
            }
        }

        // Invalid credentials still fail at Stage 1 with 401 on both route tiers.
        for path in ["/v1/dashboards", "/v1/schema-scoped"] {
            let req = Request::builder()
                .method(Method::GET)
                .uri(path)
                .header(AUTHORIZATION_HEADER, "Bearer invalid")
                .body(Body::empty())
                .unwrap();
            let response = app.clone().oneshot(req).await.unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "GET {path}");
        }
    }

    #[tokio::test]
    async fn test_catalog_auth_requires_provider_opt_in() {
        use auth::UserProvider;

        let id = auth::Identity::UserId("reader", None);
        let password = || auth::Password::PlainText("x".to_string().into());
        let provider = ScopedUserProvider;
        provider
            .auth(id.clone(), password(), "greptime", "public")
            .await
            .unwrap();
        provider
            .auth_bearer_token("valid", "greptime", "public")
            .await
            .unwrap();
        assert_matches!(
            provider
                .auth_catalog(id.clone(), password(), "greptime")
                .await,
            Err(auth::error::Error::PermissionDenied { .. })
        );
        assert_matches!(
            provider
                .auth_bearer_token_catalog("valid", "greptime")
                .await,
            Err(auth::error::Error::PermissionDenied { .. })
        );

        let opt_in = CatalogOnlyUserProvider;
        opt_in
            .auth_catalog(id.clone(), password(), "greptime")
            .await
            .unwrap();
        opt_in
            .auth_bearer_token_catalog("valid", "greptime")
            .await
            .unwrap();
        assert_matches!(
            opt_in.auth_catalog(id, password(), "other").await,
            Err(auth::error::Error::AccessDenied { .. })
        );
        assert_matches!(
            opt_in.auth_bearer_token_catalog("valid", "other").await,
            Err(auth::error::Error::AccessDenied { .. })
        );
    }

    #[async_trait::async_trait]
    impl auth::UserProvider for ScopedUserProvider {
        fn name(&self) -> &str {
            "scoped-test"
        }

        async fn authenticate(
            &self,
            _: auth::Identity<'_>,
            _: auth::Password<'_>,
        ) -> auth::error::Result<auth::UserInfoRef> {
            Ok(auth::userinfo_by_name(Some("reader".to_string())))
        }

        async fn authorize(
            &self,
            catalog: &str,
            schema: &str,
            _: &auth::UserInfoRef,
        ) -> auth::error::Result<()> {
            if catalog == "greptime" && matches!(schema, "public" | "%64enied") {
                Ok(())
            } else {
                auth::error::PermissionDeniedSnafu.fail()
            }
        }

        async fn authenticate_bearer_token(
            &self,
            _: &str,
            _: &str,
        ) -> auth::error::Result<auth::UserInfoRef> {
            Ok(auth::userinfo_by_name(Some("reader".to_string())))
        }
    }

    struct AdminTokenProvider {
        user: auth::UserInfoRef,
    }

    #[async_trait::async_trait]
    impl auth::UserProvider for AdminTokenProvider {
        fn name(&self) -> &str {
            "admin-token-test"
        }

        async fn authenticate(
            &self,
            _: auth::Identity<'_>,
            _: auth::Password<'_>,
        ) -> auth::error::Result<auth::UserInfoRef> {
            unreachable!("Bearer requests must not use password authentication")
        }

        async fn authorize(
            &self,
            _: &str,
            _: &str,
            _: &auth::UserInfoRef,
        ) -> auth::error::Result<()> {
            unreachable!("Cluster administration must not use database authorization")
        }

        async fn authenticate_bearer_token(
            &self,
            token: &str,
            catalog: &str,
        ) -> auth::error::Result<auth::UserInfoRef> {
            assert_eq!(catalog, common_catalog::consts::DEFAULT_CATALOG_NAME);
            if token == "valid" {
                Ok(self.user.clone())
            } else if token == "backend-error" {
                auth::error::InternalStateSnafu {
                    msg: "provider unavailable",
                }
                .fail()
            } else {
                auth::error::UnsupportedAuthMethodSnafu {
                    method: "invalid test token",
                }
                .fail()
            }
        }
    }

    #[tokio::test]
    async fn process_profiling_requires_admin_when_authenticated() {
        use std::sync::Arc;

        use crate::http::test_helpers::TestClient;
        use crate::http::{HttpOptions, HttpServerBuilder};

        #[derive(Debug)]
        struct Admin;
        impl auth::UserInfo for Admin {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn username(&self) -> &str {
                "operator"
            }
            fn is_admin(&self) -> bool {
                true
            }
        }

        let provider =
            auth::static_user_provider_from_option("static_user_provider:cmd:user:rw=password")
                .unwrap();
        let server = HttpServerBuilder::new(HttpOptions::default())
            .with_user_provider(Arc::new(provider))
            .build();
        let client = TestClient::new(server.build(server.make_app()).unwrap()).await;
        let cpu = "/debug/prof/cpu?seconds=invalid&db=other-schema";
        assert_eq!(
            client.post(cpu).send().await.status(),
            StatusCode::UNAUTHORIZED
        );
        for request in [
            client.post(cpu),
            client.get("/debug/prof/mem/status"),
            client.post("/debug/prof/mem/activate"),
        ] {
            let response = request
                .header("Authorization", "Basic dXNlcjpwYXNzd29yZA==")
                .send()
                .await;
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }

        // An authorized request reaches parameter validation, without starting SIGPROF.
        for authenticated in [true, false] {
            let mut builder = HttpServerBuilder::new(HttpOptions::default());
            if authenticated {
                builder = builder.with_user_provider(Arc::new(AdminTokenProvider {
                    user: Arc::new(Admin),
                }));
            }
            let server = builder.build();
            let client = TestClient::new(server.build(server.make_app()).unwrap()).await;
            if !authenticated {
                let invalid = client
                    .get("/debug/prof/mem/status?db=greptime-")
                    .send()
                    .await;
                assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
            }
            let mut request = client.post(cpu);
            if authenticated {
                request = request.header("Authorization", "Bearer valid");
            }
            let response = request.send().await;
            let expected = if cfg!(feature = "pprof") {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::NOT_IMPLEMENTED
            };
            assert_eq!(response.status(), expected);
        }
    }

    #[tokio::test]
    async fn test_admin_bearer_identity_and_privileges() {
        for writable in [false, true] {
            let option = if writable {
                "static_user_provider:cmd:user:rw=secret"
            } else {
                "static_user_provider:cmd:user:ro=secret"
            };
            let user = auth::user_provider_from_option(option)
                .unwrap()
                .authenticate(
                    auth::Identity::UserId("user", None),
                    auth::Password::PlainText("secret".to_string().into()),
                )
                .await
                .unwrap();
            for header in [http::header::AUTHORIZATION.as_str(), AUTHORIZATION_HEADER] {
                for token in ["valid", "invalid", "backend-error"] {
                    let req = Request::builder()
                        .uri("/admin/maintenance/enable?db=untrusted")
                        .header(header, format!("Bearer {token}"))
                        .header(GreptimeDbName::name(), "untrusted")
                        .body(())
                        .unwrap();
                    let provider: UserProviderRef =
                        std::sync::Arc::new(AdminTokenProvider { user: user.clone() });
                    let result =
                        inner_admin_auth(Some(provider), DefaultPermissionChecker::arc(), req)
                            .await;
                    if token == "backend-error" {
                        assert_eq!(
                            result.unwrap_err().status(),
                            StatusCode::INTERNAL_SERVER_ERROR
                        );
                    } else if token != "valid" {
                        assert_eq!(result.unwrap_err().status(), StatusCode::UNAUTHORIZED);
                    } else if !writable {
                        assert_eq!(result.unwrap_err().status(), StatusCode::FORBIDDEN);
                    } else {
                        let req = result.unwrap();
                        assert_eq!(
                            req.extensions()
                                .get::<QueryContext>()
                                .unwrap()
                                .current_user()
                                .username(),
                            "user"
                        );
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn test_admin_auth_failure_metrics() {
        use common_error::status_code::StatusCode as ErrorCode;

        let provider =
            auth::user_provider_from_option("static_user_provider:cmd:user=secret").unwrap();
        for (header, code) in [
            ("Basic dXNlcjpiYWQ=", ErrorCode::UserPasswordMismatch),
            ("Basic YWJj", ErrorCode::InvalidAuthHeader),
            ("Bearer invalid", ErrorCode::UserPasswordMismatch),
        ] {
            let counter = crate::metrics::METRIC_AUTH_FAILURE.with_label_values(&[code.as_ref()]);
            let before = counter.get();
            let request = Request::builder()
                .header(http::header::AUTHORIZATION, header)
                .header(http::header::ACCEPT, "text/plain")
                .body(())
                .unwrap();
            let response = inner_admin_auth(
                Some(provider.clone()),
                DefaultPermissionChecker::arc(),
                request,
            )
            .await
            .unwrap_err();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            assert_eq!(
                response.headers()[http::header::CONTENT_TYPE],
                "text/plain; charset=utf-8"
            );
            assert!(counter.get() > before, "missing auth failure for {code:?}");
        }
    }

    #[test]
    fn test_need_auth() {
        for (path, expected) in [
            ("/v1", true),
            ("/v1/health", false),
            ("/v1/health/extra", false),
            ("/v1/health-data", true),
            ("/v10/foo", false),
        ] {
            let req = Request::builder().uri(path).body(()).unwrap();
            assert_eq!(need_auth(&req), expected, "{path}");
        }

        let req = Request::builder()
            .uri("http://127.0.0.1/v1/influxdb/ping")
            .body(())
            .unwrap();

        assert!(!need_auth(&req));

        let req = Request::builder()
            .uri("http://127.0.0.1/v1/influxdb/health")
            .body(())
            .unwrap();

        assert!(!need_auth(&req));

        let req = Request::builder()
            .uri("http://127.0.0.1/v1/influxdb/write")
            .body(())
            .unwrap();

        assert!(need_auth(&req));
    }

    #[test]
    fn test_splunk_auth() {
        let splunk_uri = "http://127.0.0.1/v1/splunk/services/collector/event";
        let splunk_req = |auth: Option<&str>| {
            let mut req = Request::builder().uri(splunk_uri);
            if let Some(auth) = auth {
                req = req.header(http::header::AUTHORIZATION, auth);
            }
            req.body(()).unwrap()
        };

        // is_splunk_request matches our mount, not other endpoints.
        assert!(is_splunk_request(&splunk_req(None)));
        assert!(!is_splunk_request(
            &Request::builder()
                .uri("http://127.0.0.1/v1/influxdb/write")
                .body(())
                .unwrap()
        ));
        assert!(!is_splunk_request(
            &Request::builder()
                .uri("http://127.0.0.1/v1/sql")
                .body(())
                .unwrap()
        ));

        // `Splunk <user:pass>` -> (user, pass).
        let (username, password) =
            get_splunk_credentials(&splunk_req(Some("Splunk teamA:secretA")))
                .unwrap()
                .unwrap();
        assert_eq!(username, "teamA");
        assert_eq!(password.expose_secret(), "secretA");

        // standard Basic is also accepted (parity with influxdb).
        let basic = basic_auth("u", "p");
        let (username, password) = get_splunk_credentials(&splunk_req(Some(&basic)))
            .unwrap()
            .unwrap();
        assert_eq!(username, "u");
        assert_eq!(password.expose_secret(), "p");

        // missing header -> None; token without ':' -> error.
        assert!(get_splunk_credentials(&splunk_req(None)).unwrap().is_none());
        assert!(get_splunk_credentials(&splunk_req(Some("Splunk no_colon_token"))).is_err());

        // full dispatch routes a splunk request through the splunk scheme.
        let (username, password) =
            extract_username_and_password(&splunk_req(Some("Splunk teamA:secretA"))).unwrap();
        assert_eq!(username, "teamA");
        assert_eq!(password.expose_secret(), "secretA");
    }

    #[test]
    fn test_decode_basic() {
        let credential = basic_auth_credentials("username", "password");
        let (username, pwd) = decode_basic(&credential).unwrap();
        assert_eq!("username", username);
        assert_eq!("password", pwd.expose_secret());

        let wrong_credential = credential.replacen('c', "c ", 1);
        let result = decode_basic(&wrong_credential);
        assert_matches!(result.err(), Some(error::Error::InvalidBase64Value { .. }));
    }

    #[test]
    fn test_try_into_auth_scheme() {
        let auth_scheme_str = "basic";
        let re: Result<AuthScheme> = auth_scheme_str.try_into();
        assert!(re.is_err());

        let auth_scheme_str = basic_auth("test", "test");
        let scheme: AuthScheme = auth_scheme_str.as_str().try_into().unwrap();
        assert_matches!(scheme, AuthScheme::Basic(username, pwd) if username == "test" && pwd.expose_secret() == "test");

        let unsupported = "digest";
        let auth_scheme: Result<AuthScheme> = unsupported.try_into();
        assert!(auth_scheme.is_err());
    }

    #[test]
    fn test_inner_auth_assigns_remote_query_id() {
        let req =
            mock_http_request(None, Some("http://127.0.0.1/v1/sql?db=greptime-public")).unwrap();
        let req = futures::executor::block_on(inner_auth::<()>(None, req)).unwrap();
        let query_ctx = req
            .extensions()
            .get::<session::context::QueryContext>()
            .unwrap();

        assert!(query_ctx.remote_query_id().is_some());
    }

    #[test]
    fn test_auth_header() {
        let header_value = basic_auth("username", "password");
        let req = mock_http_request(Some(&header_value), None).unwrap();

        let auth_scheme = auth_header(&req).unwrap();
        assert_matches!(auth_scheme, AuthScheme::Basic(username, pwd) if username == "username" && pwd.expose_secret() == "password");

        let wrong_auth_header = header_value.replacen('c', "c ", 1);
        let wrong_req = mock_http_request(Some(&wrong_auth_header), None).unwrap();
        let res = auth_header(&wrong_req);
        assert_matches!(res.err(), Some(error::Error::InvalidAuthHeader { .. }));

        let wrong_req = mock_http_request(
            Some(&format!(
                "Digest {}",
                basic_auth_credentials("username", "password")
            )),
            None,
        )
        .unwrap();
        let res = auth_header(&wrong_req);
        assert_matches!(res.err(), Some(error::Error::UnsupportedAuthScheme { .. }));
    }

    fn basic_auth(username: &str, password: &str) -> String {
        format!("Basic {}", basic_auth_credentials(username, password))
    }

    fn basic_auth_credentials(username: &str, password: &str) -> String {
        BASE64_STANDARD.encode(format!("{username}:{password}"))
    }

    fn mock_http_request(auth_header: Option<&str>, uri: Option<&str>) -> Result<Request<()>> {
        let http_api_version = crate::http::HTTP_API_VERSION;
        let mut req = Request::builder()
            .uri(uri.unwrap_or(format!("http://localhost/{http_api_version}/sql").as_str()));
        if let Some(auth_header) = auth_header {
            req = req.header(http::header::AUTHORIZATION, auth_header);
        }

        Ok(req.body(()).unwrap())
    }

    #[test]
    fn test_db_name_header() {
        let http_api_version = crate::http::HTTP_API_VERSION;
        let req = Request::builder()
            .uri(format!("http://localhost/{http_api_version}/sql").as_str())
            .header(GreptimeDbName::name(), "greptime-tomcat")
            .body(())
            .unwrap();

        let db = extract_catalog_and_schema(&req);
        assert_eq!(db, ("greptime".to_string(), "tomcat".to_string()));
    }

    #[test]
    fn test_extract_db() {
        assert_matches!(extract_db_from_query(""), None);
        assert_matches!(extract_db_from_query("&"), None);
        assert_matches!(extract_db_from_query("db="), None);
        assert_matches!(extract_bucket_from_query("bucket="), None);
        assert_matches!(extract_bucket_from_query("db=foo"), None);
        assert_matches!(extract_db_from_query("db=foo"), Some("foo"));
        assert_matches!(extract_bucket_from_query("bucket=foo"), Some("foo"));
        assert_matches!(extract_db_from_query("name=bar"), None);
        assert_matches!(extract_db_from_query("db=&name=bar"), None);
        assert_matches!(extract_db_from_query("db=foo&name=bar"), Some("foo"));
        assert_matches!(extract_bucket_from_query("db=foo&bucket=bar"), Some("bar"));
        assert_matches!(extract_db_from_query("name=bar&db="), None);
        assert_matches!(extract_db_from_query("name=bar&db=foo"), Some("foo"));
        assert_matches!(extract_db_from_query("name=bar&db=&name=bar"), None);
        assert_matches!(
            extract_db_from_query("name=bar&db=foo&name=bar"),
            Some("foo")
        );
    }

    #[test]
    fn test_extract_user() {
        let user = extract_influxdb_user_from_query;
        let some = |s: &str| Some(s.to_string());
        assert_eq!(user(""), (None, None));
        assert_eq!(user("u="), (None, None));
        assert_eq!(user("u=123"), (some("123"), None));
        assert_eq!(user("u=123&p="), (some("123"), None));
        assert_eq!(user("u=123&p=4"), (some("123"), some("4")));
        assert_eq!(user("p="), (None, None));
        assert_eq!(user("p=4"), (None, some("4")));
        assert_eq!(user("p=4&u="), (None, some("4")));
        assert_eq!(user("p=4&u=123"), (some("123"), some("4")));
    }

    #[test]
    fn test_influxdb_query_credentials_decoded_per_param() {
        for (query, expected_username, expected_password) in [
            (
                "db=public&u=gr%26eptime&p=pa%26ss%3D1",
                "gr&eptime",
                "pa&ss=1",
            ),
            // Parameter names are decoded too, as InfluxDB does.
            ("%75=greptime&%70=secret", "greptime", "secret"),
            // `+` is a space in a query string; a literal plus must be sent as `%2B`.
            ("u=grep+time&p=se%2Bcret", "grep time", "se+cret"),
            ("u=alice&p=%EF%BF%BD", "alice", "\u{FFFD}"),
        ] {
            let req = Request::builder()
                .uri(format!("http://127.0.0.1/v1/influxdb/write?{query}"))
                .body(())
                .unwrap();
            let (username, password) = get_influxdb_credentials(&req).unwrap().unwrap();
            assert_eq!(username, expected_username, "{query}");
            assert_eq!(password.expose_secret(), expected_password, "{query}");
        }

        // Invalid UTF-8 is not a credential, not a replacement character.
        for query in ["u=alice&p=%FF", "u=%FF&p=secret"] {
            let req = Request::builder()
                .uri(format!("http://127.0.0.1/v1/influxdb/write?{query}"))
                .body(())
                .unwrap();
            assert_matches!(
                get_influxdb_credentials(&req),
                Err(error::Error::InvalidParameter { .. }),
                "{query}"
            );
        }
    }

    #[test]
    fn test_extract_bearer_token() {
        let bearer = |scheme: &str, val: &str| {
            mock_http_request(Some(&format!("{scheme} {val}")), None).unwrap()
        };

        // Standard bearer scheme, on either header.
        assert_eq!(
            extract_bearer_token(&bearer("Bearer", "abc.def.ghi")),
            Some("abc.def.ghi")
        );
        assert_eq!(extract_bearer_token(&bearer("bearer", "tok")), Some("tok"));
        // HTTP schemes are case-insensitive (RFC 9110 §11.1); the token
        // itself is opaque and must NOT be lowercased.
        assert_eq!(
            extract_bearer_token(&bearer("BEARER", "ABC.DEF.GHI")),
            Some("ABC.DEF.GHI")
        );
        assert_eq!(extract_bearer_token(&bearer("BeArEr", "tok")), Some("tok"));
        let mut req = mock_http_request(Some("Bearer xyz"), None).unwrap();
        req.headers_mut().insert(
            AUTHORIZATION_HEADER,
            "Bearer from-x-greptime".parse().unwrap(),
        );
        assert_eq!(extract_bearer_token(&req), Some("from-x-greptime"));

        // Non-bearer schemes are ignored so the caller falls through to Basic.
        assert_eq!(extract_bearer_token(&bearer("Basic", "dXNlcjpwYXNz")), None);
        assert_eq!(extract_bearer_token(&bearer("Token", "u:p")), None);
        assert_eq!(extract_bearer_token(&bearer("Splunk", "u:p")), None);

        // No header, empty token.
        assert_eq!(
            extract_bearer_token(&mock_http_request(None, None).unwrap()),
            None
        );
        assert_eq!(extract_bearer_token(&bearer("Bearer", "")), None);
    }

    /// A `UserProvider` that resolves exactly one bearer token to a known user
    /// and rejects everything else (including password auth).
    struct TokenUserProvider {
        token: String,
        user: auth::UserInfoRef,
    }

    #[async_trait::async_trait]
    impl auth::UserProvider for TokenUserProvider {
        fn name(&self) -> &str {
            "token-test"
        }

        async fn authenticate(
            &self,
            _: auth::Identity<'_>,
            _: auth::Password<'_>,
        ) -> auth::error::Result<auth::UserInfoRef> {
            unreachable!("password auth should not be reached for a bearer request")
        }

        async fn authorize(
            &self,
            _: &str,
            _: &str,
            _: &auth::UserInfoRef,
        ) -> auth::error::Result<()> {
            Ok(())
        }

        async fn authenticate_bearer_token(
            &self,
            token: &str,
            _: &str,
        ) -> auth::error::Result<auth::UserInfoRef> {
            if token == self.token {
                Ok(self.user.clone())
            } else {
                auth::error::UnsupportedAuthMethodSnafu {
                    method: "bearer token",
                }
                .fail()
            }
        }
    }

    #[tokio::test]
    async fn test_bearer_token_dispatches_to_auth_bearer_token() {
        let provider = TokenUserProvider {
            token: "good-token".to_string(),
            user: auth::userinfo_by_name(Some("alice".into())),
        };
        let req = mock_http_request(Some("Bearer good-token"), None).unwrap();

        let req = inner_auth::<()>(
            Some(std::sync::Arc::new(provider) as auth::UserProviderRef),
            req,
        )
        .await
        .expect("valid bearer token authenticates");

        let user = req
            .extensions()
            .get::<session::context::QueryContext>()
            .expect("query context is populated")
            .current_user();
        assert_eq!(user.username(), "alice");
    }

    #[tokio::test]
    async fn test_default_provider_rejects_bearer() {
        // A password-only provider uses the default `auth_bearer_token`, which rejects.
        let provider =
            auth::user_provider_from_option("static_user_provider:cmd:alice=s3cret").unwrap();
        let req = mock_http_request(Some("Bearer some-jwt"), None).unwrap();
        let resp = inner_auth::<()>(Some(provider), req)
            .await
            .expect_err("password-only providers reject bearer tokens");
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    /// A bearer-token failure on a Splunk HEC request must keep the HEC
    /// contract — `{"text":"Invalid token","code":4}` with FORBIDDEN —
    /// instead of falling through to the generic 401 `ErrorResponse`.
    /// Regression for the bearer/splunk routing gap.
    #[tokio::test]
    async fn test_bearer_failure_on_splunk_keeps_hec_contract() {
        let provider = TokenUserProvider {
            token: "good-token".to_string(),
            user: auth::userinfo_by_name(Some("alice".into())),
        };
        let req = mock_http_request(
            Some("Bearer bad-token"),
            Some("http://127.0.0.1/v1/splunk/services/collector/event"),
        )
        .unwrap();

        let resp = inner_auth::<()>(
            Some(std::sync::Arc::new(provider) as auth::UserProviderRef),
            req,
        )
        .await
        .expect_err("an invalid bearer token is rejected");

        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(payload["code"], 4);
        assert_eq!(payload["text"], "Invalid token");
    }

    #[tokio::test]
    async fn test_selector_parsing_bare_empty_vs_malformed_dash() {
        // Bare empty header falls through to query parameter.
        let req = Request::builder()
            .uri("http://localhost/v1/sql?db=analytics")
            .header(GreptimeDbName::name(), "")
            .body(())
            .unwrap();
        assert_eq!(
            parse_request_catalog_and_schema(&req).unwrap(),
            ("greptime".to_string(), Some("analytics".to_string()))
        );

        // Bare empty header + bare empty query => omitted (None).
        let req = Request::builder()
            .uri("http://localhost/v1/sql?db=")
            .header(GreptimeDbName::name(), "")
            .body(())
            .unwrap();
        assert_eq!(
            parse_request_catalog_and_schema(&req).unwrap(),
            ("greptime".to_string(), None)
        );

        // InfluxDB v2 bare empty db= falls through to bucket=.
        let req = Request::builder()
            .uri("http://localhost/v1/influxdb/api/v2/write?db=&bucket=metrics")
            .body(())
            .unwrap();
        assert_eq!(
            parse_request_catalog_and_schema(&req).unwrap(),
            ("greptime".to_string(), Some("metrics".to_string()))
        );

        // Non-empty trailing-dash or leading-dash selectors fail immediately with 400.
        for bad_uri in [
            "http://localhost/v1/sql?db=greptime-",
            "http://localhost/v1/sql?db=greptime%2D",
            "http://localhost/v1/sql?db=-public",
        ] {
            let req = Request::builder().uri(bad_uri).body(()).unwrap();
            let err = parse_request_catalog_and_schema(&req).unwrap_err();
            assert_eq!(
                err.status_code(),
                common_error::status_code::StatusCode::InvalidArguments,
                "{bad_uri}"
            );
            let resp = inner_auth::<()>(None, req).await.unwrap_err();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{bad_uri}");
        }

        let bad_header_req = Request::builder()
            .uri("http://localhost/v1/sql?db=analytics")
            .header(GreptimeDbName::name(), "greptime-")
            .body(())
            .unwrap();
        let resp = inner_auth::<()>(None, bad_header_req).await.unwrap_err();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_inner_auth_decouples_authentication_from_schema_authorization() {
        // ScopedUserProvider denies "analytics", yet Stage 1 authentication succeeds
        // without running schema authorization and leaves omitted schema as "".
        let provider: UserProviderRef = std::sync::Arc::new(ScopedUserProvider);
        let req = mock_http_request(
            Some(&basic_auth("reader", "pwd")),
            Some("http://localhost/v1/users/current"),
        )
        .unwrap();
        let authed = inner_auth(Some(provider.clone()), req)
            .await
            .expect("Stage 1 must not enforce public schema admission");
        let ctx = authed
            .extensions()
            .get::<session::context::QueryContext>()
            .unwrap();
        assert_eq!(ctx.current_schema(), "");
        assert!(authed.extensions().get::<UserProviderRef>().is_some());

        let denied_req = mock_http_request(
            Some(&basic_auth("reader", "pwd")),
            Some("http://localhost/v1/sql?db=denied"),
        )
        .unwrap();
        let authed = inner_auth(Some(provider), denied_req)
            .await
            .expect("Stage 1 copies requested schema without authorizing it");
        let ctx = authed
            .extensions()
            .get::<session::context::QueryContext>()
            .unwrap();
        assert_eq!(ctx.current_schema(), "denied");
    }

    #[tokio::test]
    async fn test_inner_auth_rejects_invalid_timezone_header() {
        use crate::http::header::GREPTIME_TIMEZONE_HEADER_NAME;

        let request = |timezone: http::HeaderValue| {
            Request::builder()
                .uri("http://localhost/v1/sql")
                .header(&GREPTIME_TIMEZONE_HEADER_NAME, timezone)
                .body(())
                .unwrap()
        };

        let authed = inner_auth::<()>(None, request(http::HeaderValue::from_static("+08:00")))
            .await
            .unwrap();
        let ctx = authed.extensions().get::<QueryContext>().unwrap();
        assert_eq!(ctx.timezone().to_string(), "+08:00");

        for invalid in [
            http::HeaderValue::from_static("Mars/Olympus_Mons"),
            http::HeaderValue::from_bytes(b"Asia/\xe4\xb8\x8a\xe6\xb5\xb7").unwrap(),
        ] {
            let resp = inner_auth::<()>(None, request(invalid.clone()))
                .await
                .unwrap_err();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{invalid:?}");
        }
    }
}
