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

use api::v1::auth_header::AuthScheme;
use api::v1::{AuthHeader, RequestHeader};
use auth::{Identity, Password, UserInfoRef, UserProviderRef};
use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
use common_catalog::parse_catalog_and_schema_from_db_string;
use common_error::ext::{ErrorExt, RetryHint};
use common_error::status_code::{StatusCode, with_error_metadata};
use session::context::{Channel, QueryContextBuilder, QueryContextRef};
use session::hints::INSERT_SKIP_WAL_HINT;
use snafu::{OptionExt, ResultExt, ensure};
use tonic::Status;
use tonic::metadata::MetadataMap;

use crate::error::Error::UnsupportedAuthScheme;
use crate::error::{AuthSnafu, InvalidParameterSnafu, NotFoundAuthHeaderSnafu, Result};
use crate::grpc::TonicResult;
use crate::hint_headers;
use crate::http::AUTHORIZATION_HEADER;
use crate::http::header::constants::GREPTIME_DB_HEADER_NAME;
use crate::metrics::METRIC_AUTH_FAILURE;

/// Parses a gRPC `dbname` / `x-greptime-db-name` selector into `(catalog, schema)`.
///
/// Bare empty input (`""`) is treated as omitted (`Ok(None)`), while non-empty
/// malformed selectors whose catalog or schema is empty (e.g. `"greptime-"`)
/// are rejected immediately with `InvalidParameter`.
pub(crate) fn parse_grpc_db_string(db: &str) -> Result<Option<(String, String)>> {
    if db.is_empty() {
        return Ok(None);
    }
    let (catalog, schema) = parse_catalog_and_schema_from_db_string(db);
    ensure!(
        !catalog.is_empty() && !schema.is_empty(),
        InvalidParameterSnafu {
            reason: format!("Invalid database name: {db}"),
        }
    );
    Ok(Some((catalog, schema)))
}

/// Create a query context from gRPC metadata and server-owned request extensions.
pub fn create_query_context_from_grpc_metadata(
    headers: &MetadataMap,
    extensions: &http::Extensions,
) -> TonicResult<QueryContextRef> {
    let (catalog, schema) = if let Some(db) = extract_header(headers, &[GREPTIME_DB_HEADER_NAME])?
        && let Some(scope) = parse_grpc_db_string(db)?
    {
        scope
    } else {
        (DEFAULT_CATALOG_NAME.to_string(), String::new())
    };

    let ctx = QueryContextBuilder::default()
        .current_catalog(catalog)
        .current_schema(schema)
        .channel(
            extensions
                .get::<Channel>()
                .copied()
                .unwrap_or(Channel::Grpc),
        )
        .build();
    // OTEL Arrow uses ordinary inserts. Accept only its request-level WAL hint,
    // leaving unrelated hints and reserved internal extensions unchanged.
    if let Some((key, value)) = hint_headers::extract_hints(headers)
        .into_iter()
        .find(|(key, _)| key == INSERT_SKIP_WAL_HINT)
    {
        let skip_wal = value.parse::<bool>().map_err(|_| {
            InvalidParameterSnafu {
                reason: format!("Invalid {key} hint: expected true or false, got {value:?}"),
            }
            .build()
        })?;
        ctx.set_skip_wal(skip_wal);
    }
    Ok(Arc::new(ctx))
}

/// Helper function to extract a header from the metadata map.
/// Can be multiple keys, and the first one found will be returned.
pub fn extract_header<'a>(headers: &'a MetadataMap, keys: &[&str]) -> TonicResult<Option<&'a str>> {
    let mut value = None;
    for key in keys {
        if let Some(v) = headers.get(*key) {
            value = Some(v);
            break;
        }
    }

    let Some(v) = value else {
        return Ok(None);
    };
    let Ok(v) = std::str::from_utf8(v.as_bytes()) else {
        return Err(InvalidParameterSnafu {
            reason: "expect valid UTF-8 value",
        }
        .build()
        .into());
    };
    Ok(Some(v))
}

/// Helper function to extract the header from the metadata and authenticate the user.
pub async fn check_auth(
    user_provider: Option<UserProviderRef>,
    headers: &MetadataMap,
    query_ctx: QueryContextRef,
) -> TonicResult<bool> {
    if query_ctx.current_schema().is_empty() {
        query_ctx.set_current_schema(DEFAULT_SCHEMA_NAME);
    }

    if user_provider.is_none() {
        return Ok(true);
    }

    let auth_schema = extract_header(
        headers,
        &[AUTHORIZATION_HEADER, http::header::AUTHORIZATION.as_str()],
    )?
    .map(|x| {
        if x.len() > 5 && x.as_bytes()[..5].eq_ignore_ascii_case(b"Basic") {
            x.try_into()
        } else {
            // compatible with old version
            format!("Basic {}", x).as_str().try_into()
        }
    })
    .transpose()?
    .map(|x: crate::http::authorize::AuthScheme| x.into());

    let auth_schema = auth_schema.context(NotFoundAuthHeaderSnafu)?;
    let header = RequestHeader {
        authorization: Some(AuthHeader {
            auth_scheme: Some(auth_schema),
        }),
        catalog: query_ctx.current_catalog().to_string(),
        schema: query_ctx.current_schema(),
        ..Default::default()
    };

    let user_info = match authenticate(user_provider.clone(), Some(&header)).await {
        Ok(user_info) => user_info,
        Err(error) => {
            // Do not reveal whether an account exists or return provider details.
            let code = match error.status_code() {
                StatusCode::UserNotFound | StatusCode::UserPasswordMismatch => {
                    StatusCode::UserPasswordMismatch
                }
                StatusCode::InvalidArguments
                    if matches!(
                        error,
                        crate::error::Error::Auth {
                            source: auth::error::Error::IllegalParam { .. },
                            ..
                        }
                    ) =>
                {
                    StatusCode::UserPasswordMismatch
                }
                _ => StatusCode::Internal,
            };
            return Err(with_error_metadata(
                Status::unauthenticated("auth failed"),
                code,
                RetryHint::NonRetryable,
            ));
        }
    };
    authorize_schema(
        user_provider.as_ref(),
        query_ctx.current_catalog(),
        &query_ctx.current_schema(),
        &user_info,
    )
    .await
    .map_err(Status::from)?;
    query_ctx.set_current_user(user_info);
    Ok(true)
}

/// Verifies gRPC credentials without checking schema admission.
pub async fn authenticate(
    user_provider: Option<UserProviderRef>,
    header: Option<&RequestHeader>,
) -> Result<UserInfoRef> {
    let Some(user_provider) = user_provider else {
        return Ok(auth::userinfo_by_name(None));
    };

    let auth_scheme = header
        .and_then(|header| {
            header
                .authorization
                .as_ref()
                .and_then(|x| x.auth_scheme.clone())
        })
        .context(NotFoundAuthHeaderSnafu)?;

    match auth_scheme {
        AuthScheme::Basic(api::v1::Basic { username, password }) => user_provider
            .authenticate(
                Identity::UserId(&username, None),
                Password::PlainText(password.into()),
            )
            .await
            .context(AuthSnafu),
        AuthScheme::Token(_) => Err(UnsupportedAuthScheme {
            name: "Token AuthScheme".to_string(),
        }),
    }
    .inspect_err(|e| {
        METRIC_AUTH_FAILURE
            .with_label_values(&[e.status_code().as_ref()])
            .inc();
    })
}

/// Authorizes an authenticated user against `(catalog, schema)`.
pub async fn authorize_schema(
    user_provider: Option<&UserProviderRef>,
    catalog: &str,
    schema: &str,
    user_info: &UserInfoRef,
) -> Result<()> {
    let Some(user_provider) = user_provider else {
        return Ok(());
    };

    user_provider
        .authorize(catalog, schema, user_info)
        .await
        .context(AuthSnafu)
        .inspect_err(|e| {
            METRIC_AUTH_FAILURE
                .with_label_values(&[e.status_code().as_ref()])
                .inc();
        })
}

/// Authenticates the user and authorizes the single-schema gRPC request scope.
pub async fn auth(
    user_provider: Option<UserProviderRef>,
    header: Option<&RequestHeader>,
    query_ctx: &QueryContextRef,
) -> Result<UserInfoRef> {
    if query_ctx.current_schema().is_empty() {
        query_ctx.set_current_schema(DEFAULT_SCHEMA_NAME);
    }
    let user_info = authenticate(user_provider.clone(), header).await?;
    authorize_schema(
        user_provider.as_ref(),
        query_ctx.current_catalog(),
        &query_ctx.current_schema(),
        &user_info,
    )
    .await?;
    Ok(user_info)
}

#[cfg(test)]
mod tests {
    use session::hints::{HINTS_KEY, REMOTE_QUERY_ID_EXTENSION_KEY, RESERVED_EXTENSION_KEYS};

    use super::*;

    #[test]
    fn test_channel_comes_from_server_extensions() {
        let mut headers = MetadataMap::new();
        headers.insert(
            "x-greptime-flow-extensions",
            r#"[["flow.return_region_seq","true"]]"#.parse().unwrap(),
        );
        headers.insert(HINTS_KEY, "channel=internal".parse().unwrap());
        let mut extensions = http::Extensions::new();
        let ctx = create_query_context_from_grpc_metadata(&headers, &extensions).unwrap();
        assert_eq!(ctx.channel(), Channel::Grpc);

        extensions.insert(Channel::Internal);
        let ctx = create_query_context_from_grpc_metadata(&headers, &extensions).unwrap();
        assert_eq!(ctx.channel(), Channel::Internal);
    }

    #[test]
    fn test_arrow_insert_hint_does_not_accept_reserved_extensions() {
        let mut headers = MetadataMap::new();
        assert_eq!(
            create_query_context_from_grpc_metadata(&headers, &Default::default())
                .unwrap()
                .extension(INSERT_SKIP_WAL_HINT),
            None
        );
        for (value, expected) in [("true", true), ("false", false)] {
            let mut hints = format!("insert_skip_wal={value},ttl=7d");
            for key in RESERVED_EXTENSION_KEYS {
                hints.push_str(&format!(",{key}=external"));
            }
            headers.insert(HINTS_KEY, hints.parse().unwrap());
            let ctx =
                create_query_context_from_grpc_metadata(&headers, &Default::default()).unwrap();
            assert_eq!(ctx.skip_wal(), expected);
            assert_eq!(ctx.extension(INSERT_SKIP_WAL_HINT), None);
            assert_eq!(ctx.extension("ttl"), None);
            for key in RESERVED_EXTENSION_KEYS {
                if key == REMOTE_QUERY_ID_EXTENSION_KEY {
                    // The builder generates this ID; external hints must not replace it.
                    assert!(ctx.remote_query_id().is_some());
                    assert_ne!(ctx.extension(key), Some("external"));
                } else {
                    assert_eq!(ctx.extension(key), None);
                }
            }
        }
        // Only the first matching hint is parsed and applied.
        for (hints, expected) in [
            ("insert_skip_wal=true,insert_skip_wal=false", true),
            ("insert_skip_wal=false,insert_skip_wal=true", false),
            ("insert_skip_wal=true,insert_skip_wal=invalid", true),
        ] {
            headers.insert(HINTS_KEY, hints.parse().unwrap());
            let ctx =
                create_query_context_from_grpc_metadata(&headers, &Default::default()).unwrap();
            assert_eq!(ctx.skip_wal(), expected);
        }
        for value in ["", "TRUE", "1", "invalid"] {
            headers.insert(
                HINTS_KEY,
                format!("insert_skip_wal={value}").parse().unwrap(),
            );
            assert!(
                create_query_context_from_grpc_metadata(&headers, &Default::default()).is_err()
            );
        }
    }

    #[tokio::test]
    async fn test_grpc_metadata_db_selector_and_check_auth_status_codes() {
        struct AnalyticsOnlyProvider;

        #[async_trait::async_trait]
        impl auth::UserProvider for AnalyticsOnlyProvider {
            fn name(&self) -> &str {
                "analytics-only"
            }

            async fn authenticate(
                &self,
                id: Identity<'_>,
                password: Password<'_>,
            ) -> auth::error::Result<UserInfoRef> {
                let Identity::UserId(username, _) = id;
                let Password::PlainText(pwd) = password else {
                    unreachable!()
                };
                if username == "config" {
                    return auth::error::InvalidConfigSnafu {
                        value: "private",
                        msg: "invalid config",
                    }
                    .fail();
                }
                if username == "backend" {
                    return auth::error::InternalStateSnafu {
                        msg: "private provider details",
                    }
                    .fail();
                }
                if username != "analyst" {
                    return auth::error::UserNotFoundSnafu { username }.fail();
                }
                let password = common_base::secrets::ExposeSecret::expose_secret(&pwd);
                if password.is_empty() {
                    return auth::error::IllegalParamSnafu {
                        msg: "blank password",
                    }
                    .fail();
                }
                if password == "pwd" {
                    Ok(auth::userinfo_by_name(Some(username.to_string())))
                } else {
                    auth::error::UserPasswordMismatchSnafu {
                        username: username.to_string(),
                    }
                    .fail()
                }
            }

            async fn authorize(
                &self,
                catalog: &str,
                schema: &str,
                user: &UserInfoRef,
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

        // Malformed trailing-dash header fails immediately with InvalidArgument.
        let mut bad_headers = MetadataMap::new();
        bad_headers.insert(GREPTIME_DB_HEADER_NAME, "greptime-".parse().unwrap());
        let err =
            create_query_context_from_grpc_metadata(&bad_headers, &Default::default()).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        // Bare empty header leaves schema unselected until check_auth defaults it to "public".
        let mut empty_db = MetadataMap::new();
        empty_db.insert(GREPTIME_DB_HEADER_NAME, "".parse().unwrap());
        let ctx = create_query_context_from_grpc_metadata(&empty_db, &Default::default()).unwrap();
        assert_eq!(ctx.current_schema(), "");
        check_auth(None, &empty_db, ctx.clone()).await.unwrap();
        assert_eq!(ctx.current_schema(), DEFAULT_SCHEMA_NAME);

        let provider: UserProviderRef = Arc::new(AnalyticsOnlyProvider);

        // Unknown user and wrong password must be indistinguishable.
        for (credentials, code) in [
            ("Basic YW5hbHlzdDp3cm9uZw==", "7002"),
            ("Basic YW5hbHlzdDo=", "7002"),
            ("Basic dW5rbm93bjo=", "7002"),
            ("Basic dW5rbm93bjp3cm9uZw==", "7002"),
            ("Basic YmFja2VuZDpwd2Q=", "1003"),
            ("Basic Y29uZmlnOnB3ZA==", "1003"),
        ] {
            let mut headers = MetadataMap::new();
            headers.insert(
                http::header::AUTHORIZATION.as_str(),
                credentials.parse().unwrap(),
            );
            let ctx =
                create_query_context_from_grpc_metadata(&headers, &Default::default()).unwrap();
            let err = check_auth(Some(provider.clone()), &headers, ctx)
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::Unauthenticated);
            assert_eq!(err.message(), "auth failed");
            assert_eq!(
                err.metadata()
                    .get(common_error::GREPTIME_DB_HEADER_ERROR_RETRY_HINT)
                    .unwrap(),
                RetryHint::NonRetryable.as_str()
            );
            assert_eq!(
                err.metadata()
                    .get(common_error::GREPTIME_DB_HEADER_ERROR_CODE)
                    .unwrap(),
                code
            );
            assert!(
                err.metadata()
                    .get(common_error::GREPTIME_DB_HEADER_ERROR_MSG)
                    .is_none()
            );
        }

        // Valid credentials with omitted db (defaults to public) -> PermissionDenied.
        let mut omitted_db_auth = MetadataMap::new();
        omitted_db_auth.insert(
            http::header::AUTHORIZATION.as_str(),
            "Basic YW5hbHlzdDpwd2Q=".parse().unwrap(),
        );
        let ctx =
            create_query_context_from_grpc_metadata(&omitted_db_auth, &Default::default()).unwrap();
        let err = check_auth(Some(provider.clone()), &omitted_db_auth, ctx)
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        // Valid credentials with allowed db -> Ok.
        omitted_db_auth.insert(GREPTIME_DB_HEADER_NAME, "analytics".parse().unwrap());
        let ctx =
            create_query_context_from_grpc_metadata(&omitted_db_auth, &Default::default()).unwrap();
        assert!(
            check_auth(Some(provider), &omitted_db_auth, ctx.clone())
                .await
                .unwrap()
        );
        assert_eq!(ctx.current_schema(), "analytics");
    }

    #[tokio::test]
    async fn test_check_auth_rejects_multibyte_scheme_prefix() {
        let provider: UserProviderRef = Arc::new(
            auth::static_user_provider_from_option("static_user_provider:cmd:greptime=greptime")
                .unwrap(),
        );
        let mut headers = MetadataMap::new();
        // Byte 5 falls inside `é`.
        headers.insert(
            http::header::AUTHORIZATION.as_str(),
            "abcdéZ3JlcHRpbWU6Z3JlcHRpbWU="
                .as_bytes()
                .try_into()
                .unwrap(),
        );
        let ctx = create_query_context_from_grpc_metadata(&headers, &Default::default()).unwrap();
        let err = check_auth(Some(provider), &headers, ctx).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }
}
