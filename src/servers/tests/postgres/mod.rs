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

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use auth::tests::{DatabaseAuthInfo, MockUserProvider};
use auth::{
    BEARER_TOKEN_USER, Identity, Password, PgAuthInfo, PgScramSha256Verifier, UserInfoRef,
    UserProvider, UserProviderRef, format_pg_scram_sha256_password_verifier,
    user_provider_from_option,
};
use common_base::readable_size::ReadableSize;
use common_base::secrets::ExposeSecret;
use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
use common_memory_manager::OnExhaustedPolicy;
use common_runtime::Builder as RuntimeBuilder;
use common_runtime::runtime::BuilderBuild;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::logs::v1::ResourceLogs;
use pgwire::api::Type;
use postgres_types::FromSql;
use prost::Message;
use rand::Rng;
use rustls::client::danger::{ServerCertVerified, ServerCertVerifier};
use rustls::{Error, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName};
use servers::error::Result;
use servers::install_default_crypto_provider;
use servers::postgres::COPY_IN_MAX_PAYLOAD_BYTES;
use servers::postgres::PostgresServer;
use servers::query_handler::OpenTelemetryProtocolHandlerRef;
use servers::request_memory_limiter::ServerMemoryLimiter;
use servers::server::Server;
use servers::tls::{ReloadableTlsServerConfig, TlsOption};
use table::TableRef;
use table::test_util::MemTable;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Error as PgError, NoTls, SimpleQueryMessage};

use crate::create_testing_instance;

#[derive(Default)]
struct BearerProvider {
    authentications: AtomicUsize,
    authorizations: AtomicUsize,
}

#[async_trait]
impl UserProvider for BearerProvider {
    fn name(&self) -> &str {
        "bearer-test"
    }

    async fn authenticate(
        &self,
        _: Identity<'_>,
        _: Password<'_>,
    ) -> auth::error::Result<UserInfoRef> {
        unreachable!("the bearer sentinel must not use password authentication")
    }

    async fn authenticate_bearer_token(
        &self,
        token: &str,
        catalog: &str,
    ) -> auth::error::Result<UserInfoRef> {
        assert_eq!("signed-token", token);
        assert_eq!(DEFAULT_CATALOG_NAME, catalog);
        self.authentications.fetch_add(1, Ordering::Relaxed);
        Ok(auth::userinfo_by_name(Some("alice".to_string())))
    }

    async fn authorize(
        &self,
        catalog: &str,
        schema: &str,
        user_info: &UserInfoRef,
    ) -> auth::error::Result<()> {
        assert_eq!(DEFAULT_CATALOG_NAME, catalog);
        assert_eq!(DEFAULT_SCHEMA_NAME, schema);
        assert_eq!("alice", user_info.username());
        self.authorizations.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

const MIXED_AUTH_SCRAM_USER: &str = "scram_user";
const MIXED_AUTH_SCRAM_PASSWORD: &[u8] = b"scram-password";
const MIXED_AUTH_CLEARTEXT_USER: &str = "clear_user";
const MIXED_AUTH_CLEARTEXT_PASSWORD: &str = "clear-password";
const MIXED_AUTH_DENIED_USER: &str = "denied_user";

/// Selects SCRAM-SHA-256 for [`MIXED_AUTH_SCRAM_USER`] and
/// [`MIXED_AUTH_DENIED_USER`] (whose authorization is denied) and cleartext
/// for everyone else, so one endpoint serves both mechanisms.
struct MixedAuthProvider {
    scram_verifier: PgScramSha256Verifier,
    selections: Mutex<HashMap<String, &'static str>>,
    authorize_calls: Mutex<HashMap<String, usize>>,
}

#[async_trait]
impl UserProvider for MixedAuthProvider {
    fn name(&self) -> &str {
        "mixed-auth-test"
    }

    async fn authenticate(
        &self,
        id: Identity<'_>,
        password: Password<'_>,
    ) -> auth::error::Result<UserInfoRef> {
        let Identity::UserId(username, _) = id;
        let Password::PlainText(password) = password else {
            return auth::error::UnsupportedPasswordTypeSnafu {
                password_type: "plain_text",
            }
            .fail();
        };

        let verified = if username == MIXED_AUTH_SCRAM_USER || username == MIXED_AUTH_DENIED_USER {
            self.scram_verifier
                .verify_plain_password(password.expose_secret().as_bytes())?
        } else if username == MIXED_AUTH_CLEARTEXT_USER {
            password.expose_secret() == MIXED_AUTH_CLEARTEXT_PASSWORD
        } else {
            return auth::error::UserNotFoundSnafu {
                username: username.to_string(),
            }
            .fail();
        };

        if verified {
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
        user_info: &UserInfoRef,
    ) -> auth::error::Result<()> {
        *self
            .authorize_calls
            .lock()
            .unwrap()
            .entry(user_info.username().to_string())
            .or_insert(0) += 1;

        if user_info.username() == MIXED_AUTH_DENIED_USER {
            return auth::error::AccessDeniedSnafu {
                catalog: catalog.to_string(),
                schema: schema.to_string(),
                username: user_info.username().to_string(),
            }
            .fail();
        }
        Ok(())
    }

    async fn postgres_auth_info(
        &self,
        id: Identity<'_>,
        _catalog: &str,
    ) -> auth::error::Result<PgAuthInfo> {
        let Identity::UserId(username, _) = id;
        let auth_info = if username == MIXED_AUTH_SCRAM_USER || username == MIXED_AUTH_DENIED_USER {
            PgAuthInfo::ScramSha256 {
                verifier: self.scram_verifier.clone(),
                user_info: Some(auth::userinfo_by_name(Some(username.to_string()))),
            }
        } else {
            PgAuthInfo::Cleartext
        };

        // Record the mechanism from the returned variant, so the map can
        // never claim a mechanism the provider did not hand out.
        let method = match &auth_info {
            PgAuthInfo::ScramSha256 { .. } => "scram",
            PgAuthInfo::Cleartext => "cleartext",
        };
        self.selections
            .lock()
            .unwrap()
            .insert(username.to_string(), method);

        Ok(auth_info)
    }
}

fn create_postgres_server(
    table: TableRef,
    check_pwd: bool,
    tls: TlsOption,
    auth_info: Option<DatabaseAuthInfo>,
) -> Result<Box<dyn Server>> {
    let user_provider: Option<UserProviderRef> = if check_pwd {
        let mut provider = MockUserProvider::default();
        if let Some(info) = auth_info {
            provider.set_authorization_info(info);
        }
        Some(Arc::new(provider))
    } else {
        None
    };
    create_postgres_server_with_user_provider(table, tls, user_provider)
}

fn create_postgres_server_with_user_provider(
    table: TableRef,
    tls: TlsOption,
    user_provider: Option<UserProviderRef>,
) -> Result<Box<dyn Server>> {
    create_postgres_server_inner(table, tls, user_provider, None).map(|(server, _)| server)
}

fn create_postgres_server_inner(
    table: TableRef,
    tls: TlsOption,
    user_provider: Option<UserProviderRef>,
    otlp_handler: Option<OpenTelemetryProtocolHandlerRef>,
) -> Result<(Box<dyn Server>, Arc<crate::RecordingCopyInHandler>)> {
    let instance = Arc::new(create_testing_instance(table));
    let copy_in_handler = Arc::new(crate::RecordingCopyInHandler::new(
        instance.catalog_manager(),
    ));
    let io_runtime = RuntimeBuilder::default()
        .worker_threads(4)
        .thread_name("postgres-io-handlers")
        .build()
        .unwrap();

    let tls_server_config = Arc::new(
        ReloadableTlsServerConfig::try_new(tls.clone())
            .expect("Failed to load certificates and keys"),
    );

    let mut server = PostgresServer::new(
        instance,
        copy_in_handler.clone(),
        tls.should_force_tls(),
        tls_server_config,
        0,
        io_runtime,
        user_provider,
        None,
    );
    if let Some(otlp_handler) = otlp_handler {
        server = server.with_otlp_handler(otlp_handler, false);
    }

    Ok((Box::new(server), copy_in_handler))
}

async fn start_test_server_with_user_provider(
    user_provider: UserProviderRef,
    tls: TlsOption,
) -> Result<(Box<dyn Server>, u16)> {
    common_telemetry::init_default_ut_logging();
    let _ = install_default_crypto_provider();

    let table = MemTable::default_numbers_table();
    let mut postgres_server =
        create_postgres_server_with_user_provider(table, tls, Some(user_provider))?;
    let listening = "127.0.0.1:0".parse::<SocketAddr>().unwrap();
    postgres_server.start(listening).await.unwrap();
    let server_addr = postgres_server.bind_addr().unwrap();
    Ok((postgres_server, server_addr.port()))
}

#[tokio::test]
pub async fn test_start_postgres_server() -> Result<()> {
    let table = MemTable::default_numbers_table();

    let mut pg_server = create_postgres_server(table, false, Default::default(), None)?;
    let listening = "127.0.0.1:0".parse::<SocketAddr>().unwrap();
    pg_server.start(listening).await.unwrap();

    let result = pg_server.start(listening).await;
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("Postgres server has been started.")
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_shutdown_pg_server_range() -> Result<()> {
    test_shutdown_pg_server(false).await.unwrap();
    test_shutdown_pg_server(true).await.unwrap();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_schema_validating() -> Result<()> {
    async fn generate_server(auth_info: DatabaseAuthInfo<'_>) -> Result<(Box<dyn Server>, u16)> {
        let table = MemTable::default_numbers_table();
        let mut postgres_server =
            create_postgres_server(table, true, Default::default(), Some(auth_info))?;
        let listening = "127.0.0.1:0".parse::<SocketAddr>().unwrap();
        postgres_server.start(listening).await.unwrap();
        let server_addr = postgres_server.bind_addr().unwrap();
        let server_port = server_addr.port();
        Ok((postgres_server, server_port))
    }

    common_telemetry::init_default_ut_logging();
    let (pg_server, server_port) = generate_server(DatabaseAuthInfo {
        catalog: DEFAULT_CATALOG_NAME,
        schema: DEFAULT_SCHEMA_NAME,
        username: "greptime",
    })
    .await?;

    let _ = create_plain_connection(server_port, true).await.unwrap();
    pg_server.shutdown().await.unwrap();

    let (pg_server, server_port) = generate_server(DatabaseAuthInfo {
        catalog: DEFAULT_CATALOG_NAME,
        schema: DEFAULT_SCHEMA_NAME,
        username: "no_right_user",
    })
    .await?;

    let fail = create_plain_connection(server_port, true).await;
    assert!(fail.is_err());
    pg_server.shutdown().await.unwrap();

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_database_existence_is_checked_after_authentication_and_authorization() -> Result<()> {
    let provider = Arc::new(MixedAuthProvider {
        scram_verifier: PgScramSha256Verifier::from_password(
            MIXED_AUTH_SCRAM_PASSWORD,
            b"database-auth-salt",
            4096,
        )
        .unwrap(),
        selections: Mutex::new(HashMap::new()),
        authorize_calls: Mutex::new(HashMap::new()),
    });
    let (server, port) = start_test_server_with_user_provider(provider, Default::default()).await?;
    for database in [DEFAULT_SCHEMA_NAME, "missing", "missing_catalog-public"] {
        for (user, password, authenticated) in [
            (MIXED_AUTH_CLEARTEXT_USER, "wrong", false),
            (MIXED_AUTH_SCRAM_USER, "wrong", false),
            ("unknown", "wrong", false),
            (MIXED_AUTH_DENIED_USER, "scram-password", false),
            (
                MIXED_AUTH_CLEARTEXT_USER,
                MIXED_AUTH_CLEARTEXT_PASSWORD,
                true,
            ),
            (MIXED_AUTH_SCRAM_USER, "scram-password", true),
        ] {
            let result = tokio_postgres::Config::new()
                .host("127.0.0.1")
                .port(port)
                .user(user)
                .password(password)
                .dbname(database)
                .connect_timeout(Duration::from_secs(2))
                .connect(NoTls)
                .await;
            if authenticated && database == DEFAULT_SCHEMA_NAME {
                let (client, connection) = result.unwrap();
                let task = tokio::spawn(connection);
                client.simple_query("SELECT 1").await.unwrap();
                drop(client);
                task.await.unwrap().unwrap();
            } else {
                let error = match result {
                    Err(error) => error,
                    Ok(_) => panic!("unexpected successful login for {user} in {database}"),
                };
                assert_eq!(
                    Some(if !authenticated {
                        &SqlState::INVALID_PASSWORD
                    } else if database == "missing_catalog-public" {
                        &SqlState::INTERNAL_ERROR
                    } else {
                        &SqlState::INVALID_CATALOG_NAME
                    }),
                    error.code(),
                    "{user} in {database}: {error}"
                );
            }
        }
    }
    server.shutdown().await.unwrap();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_startup_database_backend_error_closes_connection() -> Result<()> {
    let provider = Arc::new(MixedAuthProvider {
        scram_verifier: PgScramSha256Verifier::from_password(
            MIXED_AUTH_SCRAM_PASSWORD,
            b"database-auth-salt",
            4096,
        )
        .unwrap(),
        selections: Mutex::new(HashMap::new()),
        authorize_calls: Mutex::new(HashMap::new()),
    });
    let (server, port) = start_test_server_with_user_provider(provider, Default::default()).await?;
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    // The in-memory catalog reports an error for an unknown catalog, exercising
    // the backend-error path after successful authentication and authorization.
    let mut startup = 196608i32.to_be_bytes().to_vec();
    startup.extend_from_slice(
        format!("user\0{MIXED_AUTH_CLEARTEXT_USER}\0database\0missing_catalog-public\0\0")
            .as_bytes(),
    );
    stream
        .write_all(&((startup.len() + 4) as i32).to_be_bytes())
        .await
        .unwrap();
    stream.write_all(&startup).await.unwrap();
    let mut header = [0; 5];
    stream.read_exact(&mut header).await.unwrap();
    assert_eq!(b'R', header[0]);
    let mut body = vec![0; i32::from_be_bytes(header[1..].try_into().unwrap()) as usize - 4];
    stream.read_exact(&mut body).await.unwrap();
    assert_eq!(3i32.to_be_bytes(), body.as_slice());
    let password = format!("{MIXED_AUTH_CLEARTEXT_PASSWORD}\0");
    let mut message = vec![b'p'];
    message.extend_from_slice(&((password.len() + 4) as i32).to_be_bytes());
    message.extend_from_slice(password.as_bytes());
    stream.write_all(&message).await.unwrap();
    stream.read_exact(&mut header).await.unwrap();
    assert_eq!(b'E', header[0]);
    let mut body = vec![0; i32::from_be_bytes(header[1..].try_into().unwrap()) as usize - 4];
    stream.read_exact(&mut body).await.unwrap();
    assert!(body.windows(7).any(|part| part == b"SFATAL\0"));
    assert!(body.windows(7).any(|part| part == b"CXX000\0"));
    // A client that ignores the startup error must not enter the query loop.
    let query = b"SELECT 1\0";
    let mut message = vec![b'Q'];
    message.extend_from_slice(&((query.len() + 4) as i32).to_be_bytes());
    message.extend_from_slice(query);
    let _ = stream.write_all(&message).await;
    let mut response = [0];
    let read = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut response))
        .await
        .unwrap();
    assert!(
        matches!(read, Ok(0))
            || matches!(read, Err(ref error) if error.kind() == std::io::ErrorKind::ConnectionReset),
        "{read:?}"
    );
    server.shutdown().await.unwrap();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_pg_scram_sha256_auth() -> Result<()> {
    let verifier =
        format_pg_scram_sha256_password_verifier(b"greptime", b"pg-scram-salt", 4096).unwrap();
    let user_provider =
        user_provider_from_option(&format!("static_user_provider:cmd:greptime={verifier}"))
            .unwrap();
    let (postgres_server, server_port) =
        start_test_server_with_user_provider(user_provider, Default::default()).await?;

    let client = create_plain_connection_with_credentials(server_port, "greptime", "greptime")
        .await
        .unwrap();
    let rows = client
        .simple_query("SELECT uint32s FROM numbers LIMIT 1")
        .await;
    assert_eq!(unwrap_results(rows.unwrap().as_ref())[0], "0");

    let wrong_password =
        create_plain_connection_with_credentials(server_port, "greptime", "wrong").await;
    assert!(wrong_password.is_err());

    let unknown_user =
        create_plain_connection_with_credentials(server_port, "not_found", "greptime").await;
    assert!(unknown_user.is_err());

    postgres_server.shutdown().await.unwrap();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_pg_scram_rejects_channel_binding_request() -> Result<()> {
    // The server supports no channel binding (no certificate configured),
    // so RFC 5802 §6 requires rejecting a client-first with a "p" flag.
    let verifier =
        format_pg_scram_sha256_password_verifier(b"greptime", b"pg-scram-salt", 4096).unwrap();
    let user_provider =
        user_provider_from_option(&format!("static_user_provider:cmd:greptime={verifier}"))
            .unwrap();
    let (postgres_server, server_port) =
        start_test_server_with_user_provider(user_provider, Default::default()).await?;

    // "p" flag: rejected with an error
    let response = raw_scram_client_first(
        server_port,
        b"p=tls-server-end-point,,n=greptime,r=clientnonce",
    )
    .await?;
    assert_eq!(
        b'E', response,
        "expected an ErrorResponse for a p-flag client-first"
    );

    // "n" flag (tokio_postgres sends this): handshake continues normally
    let response = raw_scram_client_first(server_port, b"n,,n=greptime,r=clientnonce").await?;
    assert_eq!(
        b'R', response,
        "expected a SASLContinue for an n-flag client-first"
    );

    postgres_server.shutdown().await.unwrap();
    Ok(())
}

/// A minimal raw SCRAM client: sends the startup message and a
/// SASLInitialResponse carrying `client_first`, returns the message type
/// byte of the server's answer ('R' for Authentication::SASL*, 'E' for
/// ErrorResponse).
async fn raw_scram_client_first(port: u16, client_first: &[u8]) -> Result<u8> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();

    fn put_i32(buf: &mut Vec<u8>, v: i32) {
        buf.extend_from_slice(&v.to_be_bytes());
    }

    async fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut header = [0u8; 5];
        stream.read_exact(&mut header).await.unwrap();
        let len = i32::from_be_bytes(header[1..].try_into().unwrap()) as usize - 4;
        let mut body = vec![0u8; len];
        stream.read_exact(&mut body).await.unwrap();
        (header[0], body)
    }

    // startup message: i32 len | i32 196608 | user/database params
    let mut body = Vec::new();
    put_i32(&mut body, 196608);
    body.extend_from_slice(b"user\0greptime\0database\0public\0\0");
    let mut message = Vec::new();
    put_i32(&mut message, (body.len() + 4) as i32);
    message.extend_from_slice(&body);
    stream.write_all(&message).await.unwrap();

    // Authentication::SASL advertisement: 'R' | len | i32 10 | mechanism cstrings
    let (typ, body) = read_message(&mut stream).await;
    assert_eq!(b'R', typ, "expected the SASL mechanism advertisement");
    assert_eq!(10, i32::from_be_bytes(body[..4].try_into().unwrap()));
    assert!(
        body.windows(b"SCRAM-SHA-256".len())
            .any(|w| w == b"SCRAM-SHA-256")
    );

    // SASLInitialResponse: 'p' | len | "SCRAM-SHA-256"\0 | i32 len | client-first
    let mut body = Vec::new();
    body.extend_from_slice(b"SCRAM-SHA-256\0");
    put_i32(&mut body, client_first.len() as i32);
    body.extend_from_slice(client_first);
    let mut message = Vec::new();
    message.push(b'p');
    put_i32(&mut message, (body.len() + 4) as i32);
    message.extend_from_slice(&body);
    stream.write_all(&message).await.unwrap();

    Ok(read_message(&mut stream).await.0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_pg_cleartext_auth_fallback() -> Result<()> {
    common_telemetry::init_default_ut_logging();
    let table = MemTable::default_numbers_table();
    let mut postgres_server = create_postgres_server(table, true, Default::default(), None)?;
    let listening = "127.0.0.1:0".parse::<SocketAddr>().unwrap();
    postgres_server.start(listening).await.unwrap();
    let server_port = postgres_server.bind_addr().unwrap().port();

    let client = create_plain_connection_with_credentials(server_port, "greptime", "greptime")
        .await
        .unwrap();
    let rows = client
        .simple_query("SELECT uint32s FROM numbers LIMIT 1")
        .await;
    assert_eq!(unwrap_results(rows.unwrap().as_ref())[0], "0");

    let wrong_password =
        create_plain_connection_with_credentials(server_port, "greptime", "wrong").await;
    assert!(wrong_password.is_err());

    postgres_server.shutdown().await.unwrap();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_pg_mixed_auth_scram_and_cleartext() -> Result<()> {
    let provider = Arc::new(MixedAuthProvider {
        scram_verifier: PgScramSha256Verifier::from_password(
            MIXED_AUTH_SCRAM_PASSWORD,
            b"mixed-auth-salt",
            4096,
        )
        .unwrap(),
        selections: Mutex::new(HashMap::new()),
        authorize_calls: Mutex::new(HashMap::new()),
    });
    let (postgres_server, server_port) =
        start_test_server_with_user_provider(provider.clone(), Default::default()).await?;

    // SCRAM-selected user
    let client = create_plain_connection_with_credentials(
        server_port,
        MIXED_AUTH_SCRAM_USER,
        "scram-password",
    )
    .await
    .unwrap();
    let rows = client
        .simple_query("SELECT uint32s FROM numbers LIMIT 1")
        .await
        .unwrap();
    assert_eq!("0", unwrap_results(&rows)[0]);

    assert!(
        create_plain_connection_with_credentials(server_port, MIXED_AUTH_SCRAM_USER, "wrong")
            .await
            .is_err()
    );

    // cleartext-selected user
    let client = create_plain_connection_with_credentials(
        server_port,
        MIXED_AUTH_CLEARTEXT_USER,
        MIXED_AUTH_CLEARTEXT_PASSWORD,
    )
    .await
    .unwrap();
    let rows = client
        .simple_query("SELECT uint32s FROM numbers LIMIT 1")
        .await
        .unwrap();
    assert_eq!("0", unwrap_results(&rows)[0]);

    assert!(
        create_plain_connection_with_credentials(server_port, MIXED_AUTH_CLEARTEXT_USER, "wrong",)
            .await
            .is_err()
    );

    // unknown user falls back to cleartext and fails authentication
    assert!(
        create_plain_connection_with_credentials(server_port, "nobody", "whatever")
            .await
            .is_err()
    );

    // SCRAM-selected user denied by authorization: the client proof
    // verifies, authorize rejects, and the failure reaches the client as
    // 28P01 before SASLFinal/AuthenticationOk/ReadyForQuery were sent —
    // had the completion fired first, this connection would succeed.
    let denied = create_plain_connection_with_credentials(
        server_port,
        MIXED_AUTH_DENIED_USER,
        "scram-password",
    )
    .await
    .unwrap_err();
    assert_eq!(Some(&SqlState::INVALID_PASSWORD), denied.code());

    // both mechanisms were served by the same endpoint
    let selections = provider.selections.lock().unwrap().clone();
    assert_eq!(Some(&"scram"), selections.get(MIXED_AUTH_SCRAM_USER));
    assert_eq!(Some(&"scram"), selections.get(MIXED_AUTH_DENIED_USER));
    assert_eq!(
        Some(&"cleartext"),
        selections.get(MIXED_AUTH_CLEARTEXT_USER)
    );

    // authorize ran exactly once for every password-verified user —
    // including the denied one, proving it was rejected by authorization
    // after successful SCRAM verification, not by authentication
    let authorize_calls = provider.authorize_calls.lock().unwrap().clone();
    assert_eq!(Some(&1), authorize_calls.get(MIXED_AUTH_SCRAM_USER));
    assert_eq!(Some(&1), authorize_calls.get(MIXED_AUTH_DENIED_USER));
    assert_eq!(Some(&1), authorize_calls.get(MIXED_AUTH_CLEARTEXT_USER));
    assert!(!authorize_calls.contains_key("nobody"));

    postgres_server.shutdown().await.unwrap();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_bearer_token_auth_over_cleartext() -> Result<()> {
    let provider = Arc::new(BearerProvider::default());
    let (server, port) =
        start_test_server_with_user_provider(provider.clone(), TlsOption::default()).await?;

    let client = create_plain_connection_with_credentials(port, BEARER_TOKEN_USER, "signed-token")
        .await
        .unwrap();
    let rows = client
        .simple_query("SELECT uint32s FROM numbers LIMIT 1")
        .await
        .unwrap();
    assert_eq!("0", unwrap_results(&rows)[0]);
    assert_eq!(1, provider.authentications.load(Ordering::Relaxed));
    assert_eq!(1, provider.authorizations.load(Ordering::Relaxed));

    server.shutdown().await?;
    Ok(())
}

// #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_shutdown_pg_server(with_pwd: bool) -> Result<()> {
    common_telemetry::init_default_ut_logging();

    let table = MemTable::default_numbers_table();
    let mut postgres_server = create_postgres_server(table, with_pwd, Default::default(), None)?;
    let result = postgres_server.shutdown().await;
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("Postgres server is not started.")
    );

    let listening = "127.0.0.1:0".parse::<SocketAddr>().unwrap();
    postgres_server.start(listening).await.unwrap();
    let server_addr = postgres_server.bind_addr().unwrap();
    let server_port = server_addr.port();

    let mut join_handles = vec![];
    for _ in 0..2 {
        join_handles.push(tokio::spawn(async move {
            for _ in 0..1000 {
                match create_plain_connection(server_port, with_pwd).await {
                    Ok(connection) => {
                        match connection
                            .simple_query("SELECT uint32s FROM numbers LIMIT 1")
                            .await
                        {
                            Ok(rows) => {
                                let result_text = unwrap_results(&rows)[0];
                                let result: i32 = result_text.parse().unwrap();
                                assert_eq!(result, 0);
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                            Err(e) => {
                                return Err(e);
                            }
                        }
                    }
                    Err(e) => {
                        return Err(e);
                    }
                }
            }
            Ok(())
        }))
    }

    tokio::time::sleep(Duration::from_millis(100)).await;
    postgres_server.shutdown().await.unwrap();

    for handle in join_handles.iter_mut() {
        let result = handle.await.unwrap();
        assert!(result.is_err());
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_query_pg_concurrently() -> Result<()> {
    let server_port = start_test_server(Default::default()).await?;

    let threads = 4;
    let expect_executed_queries_per_worker = 300;
    let mut join_handles = vec![];
    for _i in 0..threads {
        join_handles.push(tokio::spawn(async move {
            let mut client = create_plain_connection(server_port, false).await.unwrap();

            for _k in 0..expect_executed_queries_per_worker {
                let expected: u32 = rand::rng().random_range(0..100);
                let result: u32 = unwrap_results(
                    client
                        .simple_query(&format!(
                            "SELECT uint32s FROM numbers WHERE uint32s = {expected}"
                        ))
                        .await
                        .unwrap()
                        .as_ref(),
                )[0]
                .parse()
                .unwrap();
                assert_eq!(result, expected);

                // 1/100 chance to reconnect
                let should_recreate_conn = expected == 1;
                if should_recreate_conn {
                    client = create_plain_connection(server_port, false).await.unwrap();
                }
            }
            expect_executed_queries_per_worker
        }))
    }
    let mut total_pending_queries = threads * expect_executed_queries_per_worker;
    for handle in join_handles.iter_mut() {
        total_pending_queries -= handle.await.unwrap();
    }
    assert_eq!(0, total_pending_queries);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_server_secure_prefer_client_plain() -> Result<()> {
    common_telemetry::init_default_ut_logging();
    do_simple_query_with_secure_server(servers::tls::TlsMode::Prefer, false, false).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_server_secure_prefer_client_plain_with_pkcs8_priv_key() -> Result<()> {
    common_telemetry::init_default_ut_logging();
    do_simple_query_with_secure_server(servers::tls::TlsMode::Prefer, false, true).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_server_secure_require_client_secure() -> Result<()> {
    common_telemetry::init_default_ut_logging();
    do_simple_query_with_secure_server(servers::tls::TlsMode::Require, true, false).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_server_secure_require_client_secure_with_pkcs8_priv_key() -> Result<()> {
    common_telemetry::init_default_ut_logging();
    do_simple_query_with_secure_server(servers::tls::TlsMode::Require, true, true).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_server_secure_require_client_plain() -> Result<()> {
    common_telemetry::init_default_ut_logging();

    let server_tls = TlsOption {
        mode: servers::tls::TlsMode::Require,
        cert_path: "tests/ssl/server.crt".to_owned(),
        key_path: "tests/ssl/server-rsa.key".to_owned(),
        ca_cert_path: String::new(),
        watch: false,
    };
    let server_port = start_test_server(server_tls).await?;
    let r = create_plain_connection(server_port, false).await;
    assert!(r.is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_server_secure_require_client_plain_with_pkcs8_priv_key() -> Result<()> {
    common_telemetry::init_default_ut_logging();

    let server_tls = TlsOption {
        mode: servers::tls::TlsMode::Require,
        cert_path: "tests/ssl/server.crt".to_owned(),
        key_path: "tests/ssl/server-pkcs8.key".to_owned(),
        ca_cert_path: String::new(),
        watch: false,
    };
    let server_port = start_test_server(server_tls).await?;
    let r = create_plain_connection(server_port, false).await;
    assert!(r.is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_using_db() -> Result<()> {
    let server_port = start_test_server(TlsOption::default()).await?;

    let client = create_connection_with_given_db(server_port, "testdb").await;
    assert!(client.is_err());

    let client = create_connection_without_db(server_port).await;
    assert!(client.is_err());

    let client = create_connection_with_given_db(server_port, DEFAULT_SCHEMA_NAME)
        .await
        .unwrap();
    let result = client.simple_query("SELECT uint32s FROM numbers").await;
    let _ = result.unwrap();

    let client = create_connection_with_given_catalog_schema(
        server_port,
        DEFAULT_CATALOG_NAME,
        DEFAULT_SCHEMA_NAME,
    )
    .await;
    let _ = client.unwrap();

    let client =
        create_connection_with_given_catalog_schema(server_port, "notfound", DEFAULT_SCHEMA_NAME)
            .await;
    assert!(client.is_err());

    let client =
        create_connection_with_given_catalog_schema(server_port, DEFAULT_CATALOG_NAME, "notfound")
            .await;
    assert!(client.is_err());
    Ok(())
}

struct RegprocOid(u32);

impl<'a> FromSql<'a> for RegprocOid {
    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        if ty != &Type::REGPROC {
            return Err(Box::new(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("expected REGPROC, got {ty}"),
            )));
        }

        let oid = raw.try_into().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("expected a four-byte OID, got {} bytes", raw.len()),
            )
        })?;
        Ok(Self(u32::from_be_bytes(oid)))
    }

    fn accepts(ty: &Type) -> bool {
        ty == &Type::REGPROC
    }
}

#[tokio::test]
async fn test_extended_query_rejects_multiple_statements() -> Result<()> {
    let server_port = start_test_server(TlsOption::default()).await?;
    let client = create_connection_with_given_db(server_port, DEFAULT_SCHEMA_NAME)
        .await
        .unwrap();
    for sql in ["SELECT 1; SELECT 2", "BEGIN; SELECT 1", "COMMIT; SELECT 1"] {
        let error = client.prepare(sql).await.unwrap_err();
        assert_eq!(error.code().map(|code| code.code()), Some("42601"), "{sql}");
    }

    Ok(())
}

#[tokio::test]
async fn test_extended_query_show_variables_dotted_options() -> Result<()> {
    let server_port = start_test_server(TlsOption::default()).await?;
    let client = create_connection_with_given_db(server_port, DEFAULT_SCHEMA_NAME)
        .await
        .unwrap();

    for (sql, expected_col) in [
        ("SHOW VARIABLES query.parallelism", "query.parallelism"),
        ("SHOW query.parallelism", "query.parallelism"),
        (
            "SHOW GLOBAL VARIABLES query.parallelism",
            "query.parallelism",
        ),
        (
            "SHOW SESSION VARIABLES query.parallelism",
            "query.parallelism",
        ),
        (
            "SHOW VARIABLES query.enable_remote_dynamic_filter_pushdown",
            "query.enable_remote_dynamic_filter_pushdown",
        ),
        (
            "SHOW VARIABLES datafusion.optimizer.enable_dynamic_filter_pushdown",
            "datafusion.optimizer.enable_dynamic_filter_pushdown",
        ),
        (
            "SHOW VARIABLES \"query\".\"parallelism\"",
            "query.parallelism",
        ),
        ("SHOW VARIABLES \"query.parallelism\"", "query.parallelism"),
        ("SHOW VARIABLES query_parallelism", "query_parallelism"),
    ] {
        let stmt = client
            .prepare(sql)
            .await
            .unwrap_or_else(|err| panic!("failed to prepare `{sql}`: {err}"));
        assert_eq!(stmt.columns().len(), 1, "{sql}");
        assert_eq!(stmt.columns()[0].name(), expected_col, "{sql}");
        assert_eq!(stmt.columns()[0].type_(), &Type::TEXT, "{sql}");
    }

    Ok(())
}

#[tokio::test]
async fn test_extended_query_regproc_response() -> Result<()> {
    let server_port = start_test_server(TlsOption::default()).await?;
    let client = create_connection_with_given_db(server_port, DEFAULT_SCHEMA_NAME)
        .await
        .unwrap();
    let stmt = client
        .prepare("SELECT typreceive FROM pg_catalog.pg_type WHERE oid = 16")
        .await
        .unwrap();
    assert_eq!(stmt.columns()[0].type_(), &Type::REGPROC);

    let rows = client.query(&stmt, &[]).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<usize, RegprocOid>(0).0, 2436);

    let result = client
        .simple_query("SELECT typreceive FROM pg_catalog.pg_type WHERE oid = 16")
        .await
        .unwrap();
    let row = result
        .iter()
        .find_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(row),
            _ => None,
        })
        .unwrap();
    assert_eq!(row.get(0), Some("boolrecv"));

    Ok(())
}

#[tokio::test]
async fn test_extended_query() -> Result<()> {
    let server_port = start_test_server(TlsOption::default()).await?;
    let client = create_connection_with_given_db(server_port, DEFAULT_SCHEMA_NAME)
        .await
        .unwrap();
    let stmt = client
        .prepare_typed(
            "SELECT uint32s, uint32s+1 FROM numbers WHERE uint32s = $1",
            &[Type::INT4],
        )
        .await
        .unwrap();
    let rows = client.query(&stmt, &[&1i32]).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), 2);
    assert_eq!(rows[0].get::<usize, i64>(0usize), 1);
    assert_eq!(rows[0].get::<&str, i64>("uint32s"), 1);
    assert_eq!(rows[0].get::<usize, i64>(1usize), 2);
    assert_eq!(rows[0].get::<&str, i64>("numbers.uint32s + Int64(1)"), 2);

    Ok(())
}

async fn start_test_server(server_tls: TlsOption) -> Result<u16> {
    common_telemetry::init_default_ut_logging();
    let _ = install_default_crypto_provider();

    let table = MemTable::default_numbers_table();
    let mut pg_server = create_postgres_server(table, false, server_tls, None)?;
    let listening = "127.0.0.1:0".parse::<SocketAddr>().unwrap();
    pg_server.start(listening).await.unwrap();
    let server_addr = pg_server.bind_addr().unwrap();
    Ok(server_addr.port())
}

const EMPTY_QUERIES: &[&str] = &[
    "",
    " \t\r\n",
    ";",
    ";;;",
    "-- ping",
    "-- ping\n",
    "/* ping */",
    "/* outer /* inner */ comment */",
    "; -- ping\r\n /* comment */ ;",
];

#[tokio::test]
async fn test_simple_query_empty_statements() -> Result<()> {
    let server_port = start_test_server(Default::default()).await?;
    let client = create_plain_connection(server_port, false).await.unwrap();

    for query in EMPTY_QUERIES {
        let messages = client
            .simple_query(query)
            .await
            .unwrap_or_else(|err| panic!("query {query:?} failed: {err}"));
        // tokio-postgres exposes EmptyQueryResponse as CommandComplete(0).
        assert!(
            matches!(
                messages.as_slice(),
                [SimpleQueryMessage::CommandComplete(0)]
            ),
            "expected an empty query response for {query:?}, got {messages:?}"
        );
    }

    let messages = client.simple_query("SELECT 1").await.unwrap();
    assert_eq!(unwrap_results(&messages), vec!["1"]);
    Ok(())
}

#[tokio::test]
async fn test_simple_query_runs_statements_around_transaction_fixtures() -> Result<()> {
    let server_port = start_test_server(Default::default()).await?;
    let client = create_plain_connection(server_port, false).await.unwrap();

    for (query, expected) in [
        ("BEGIN; SELECT 1; COMMIT", vec!["1"]),
        ("SELECT 1; BEGIN; SELECT 2; ROLLBACK", vec!["1", "2"]),
    ] {
        let messages = client.simple_query(query).await.unwrap();
        assert_eq!(unwrap_results(&messages), expected, "{query}");
    }

    // adbc-driver-postgresql 1.10 commits and rolls back with these.
    for (query, completions) in [("COMMIT; BEGIN TRANSACTION", 2), ("ROLLBACK AND CHAIN", 1)] {
        let messages = client.simple_query(query).await.unwrap();
        let count = messages
            .iter()
            .filter(|message| matches!(message, SimpleQueryMessage::CommandComplete(_)))
            .count();
        assert_eq!(count, completions, "{query}");
    }
    Ok(())
}

#[tokio::test]
async fn test_extended_query_empty_statements() -> Result<()> {
    let server_port = start_test_server(Default::default()).await?;
    let client = create_plain_connection(server_port, false).await.unwrap();

    for query in EMPTY_QUERIES {
        let statement = client
            .prepare(query)
            .await
            .unwrap_or_else(|err| panic!("prepare {query:?} failed: {err}"));
        assert_eq!(client.execute(&statement, &[]).await.unwrap(), 0);
        assert!(client.query(&statement, &[]).await.unwrap().is_empty());
    }

    let row = client
        .query_one("SELECT $1::BIGINT", &[&42i64])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 42);
    Ok(())
}

#[tokio::test]
async fn test_simple_query_with_comments() -> Result<()> {
    let server_port = start_test_server(Default::default()).await?;
    let client = create_plain_connection(server_port, false).await.unwrap();

    for (query, expected) in [
        ("-- ping\nSELECT 1", vec!["1"]),
        ("/* comment */ SELECT 1; -- trailing", vec!["1"]),
        ("SELECT '-- ping'", vec!["-- ping"]),
        ("SELECT '/* comment */'", vec!["/* comment */"]),
        ("SELECT 1; /* between */ SELECT 2;", vec!["1", "2"]),
    ] {
        let messages = client.simple_query(query).await.unwrap();
        assert_eq!(unwrap_results(&messages), expected, "query: {query}");
    }

    assert!(
        client
            .simple_query("/* comment */ SELECT missing_column FROM numbers")
            .await
            .is_err()
    );
    let messages = client.simple_query("SELECT 1").await.unwrap();
    assert_eq!(unwrap_results(&messages), vec!["1"]);
    Ok(())
}

async fn do_simple_query(server_tls: TlsOption, client_tls: bool) -> Result<()> {
    let server_port = start_test_server(server_tls).await?;

    if !client_tls {
        let client = create_plain_connection(server_port, false).await.unwrap();
        let result = client.simple_query("SELECT uint32s FROM numbers").await;
        let _ = result.unwrap();
    } else {
        let client = create_secure_connection(server_port, None).await.unwrap();
        let result = client.simple_query("SELECT uint32s FROM numbers").await;
        let _ = result.unwrap();
    }

    Ok(())
}

async fn create_secure_connection(
    port: u16,
    credentials: Option<(&str, &str)>,
) -> std::result::Result<Client, PgError> {
    let url = match credentials {
        Some((user, password)) => format!(
            "sslmode=require host=127.0.0.1 port={port} user={user} password={password} connect_timeout=2 dbname={DEFAULT_SCHEMA_NAME}",
        ),
        None => {
            format!("host=127.0.0.1 port={port} connect_timeout=2 dbname={DEFAULT_SCHEMA_NAME}")
        }
    };

    let mut config = rustls::ClientConfig::builder()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth();
    config
        .dangerous()
        .set_certificate_verifier(Arc::new(AcceptAllVerifier {}));

    let tls = tokio_postgres_rustls::MakeRustlsConnect::new(config);
    let (client, conn) = tokio_postgres::connect(&url, tls).await.expect("connect");

    let _handle = tokio::spawn(conn);
    Ok(client)
}

async fn create_plain_connection(
    port: u16,
    with_pwd: bool,
) -> std::result::Result<Client, PgError> {
    let url = if with_pwd {
        format!(
            "host=127.0.0.1 port={port} user=greptime password=greptime connect_timeout=2 dbname={DEFAULT_SCHEMA_NAME}",
        )
    } else {
        format!("host=127.0.0.1 port={port} connect_timeout=2 dbname={DEFAULT_SCHEMA_NAME}")
    };
    let (client, conn) = tokio_postgres::connect(&url, NoTls).await?;
    let _handle = tokio::spawn(conn);
    Ok(client)
}

async fn create_plain_connection_with_credentials(
    port: u16,
    username: &str,
    password: &str,
) -> std::result::Result<Client, PgError> {
    let url = format!(
        "host=127.0.0.1 port={port} user={username} password={password} connect_timeout=2 dbname={DEFAULT_SCHEMA_NAME}",
    );
    let (client, conn) = tokio_postgres::connect(&url, NoTls).await?;
    let _handle = tokio::spawn(conn);
    Ok(client)
}

async fn create_connection_with_given_db(
    port: u16,
    db: &str,
) -> std::result::Result<Client, PgError> {
    let url = format!("host=127.0.0.1 port={port} connect_timeout=2 dbname={db}");
    let (client, conn) = tokio_postgres::connect(&url, NoTls).await?;
    let _handle = tokio::spawn(conn);
    Ok(client)
}

async fn create_connection_with_given_catalog_schema(
    port: u16,
    catalog: &str,
    schema: &str,
) -> std::result::Result<Client, PgError> {
    let url = format!("host=127.0.0.1 port={port} connect_timeout=2 dbname={catalog}-{schema}");
    let (client, conn) = tokio_postgres::connect(&url, NoTls).await?;
    let _handle = tokio::spawn(conn);
    Ok(client)
}

async fn create_connection_without_db(port: u16) -> std::result::Result<Client, PgError> {
    let url = format!("host=127.0.0.1 port={port} connect_timeout=2");
    let (client, conn) = tokio_postgres::connect(&url, NoTls).await?;
    let _handle = tokio::spawn(conn);
    Ok(client)
}

fn resolve_result(resp: &SimpleQueryMessage, col_index: usize) -> Option<&str> {
    match resp {
        SimpleQueryMessage::Row(r) => r.get(col_index),
        _ => None,
    }
}

fn unwrap_results(resp: &[SimpleQueryMessage]) -> Vec<&str> {
    resp.iter().filter_map(|m| resolve_result(m, 0)).collect()
}

#[derive(Debug)]
struct AcceptAllVerifier {}
impl ServerCertVerifier for AcceptAllVerifier {
    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::RSA_PSS_SHA512,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::ED25519,
        ]
    }

    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls_pki_types::UnixTime,
    ) -> std::result::Result<ServerCertVerified, Error> {
        Ok(ServerCertVerified::assertion())
    }
}

async fn do_simple_query_with_secure_server(
    server_tls_mode: servers::tls::TlsMode,
    client_tls: bool,
    is_pkcs8_priv_key: bool,
) -> Result<()> {
    let server_tls = TlsOption {
        mode: server_tls_mode,
        cert_path: "tests/ssl/server.crt".to_owned(),
        key_path: {
            if is_pkcs8_priv_key {
                "tests/ssl/server-pkcs8.key".to_owned()
            } else {
                "tests/ssl/server-rsa.key".to_owned()
            }
        },
        ca_cert_path: String::new(),
        watch: false,
    };

    do_simple_query(server_tls, client_tls).await
}

// ---------------------------------------------------------------------------
// COPY FROM STDIN tests
// ---------------------------------------------------------------------------

use futures::SinkExt;

fn copy_in_test_table() -> TableRef {
    use common_recordbatch::RecordBatch;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::ColumnSchema;
    use datatypes::types::TimestampType;
    use datatypes::vectors::{Float64Vector, StringVector, TimestampMillisecondVector, VectorRef};

    let column_schemas = vec![
        ColumnSchema::new(
            "ts",
            ConcreteDataType::Timestamp(TimestampType::Millisecond(Default::default())),
            false,
        )
        .with_time_index(true),
        ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
        ColumnSchema::new("val", ConcreteDataType::float64_datatype(), true),
        ColumnSchema::new("note", ConcreteDataType::string_datatype(), true),
    ];
    let schema = Arc::new(datatypes::schema::Schema::new(column_schemas));
    let columns: Vec<VectorRef> = vec![
        Arc::new(TimestampMillisecondVector::from_slice([0i64])),
        Arc::new(StringVector::from_slice(&["localhost"])),
        Arc::new(Float64Vector::from_slice([1.0f64])),
        Arc::new(StringVector::from_slice(&["seed"])),
    ];
    let recordbatch = RecordBatch::new(schema, columns).unwrap();
    MemTable::table("metrics", recordbatch)
}

async fn start_copy_in_test_server(
    table: TableRef,
) -> Result<(Box<dyn Server>, u16, Arc<crate::RecordingCopyInHandler>)> {
    common_telemetry::init_default_ut_logging();
    let _ = install_default_crypto_provider();
    let (mut server, handler) =
        create_postgres_server_inner(table, Default::default(), None, None)?;
    let listening = "127.0.0.1:0".parse::<SocketAddr>().unwrap();
    server.start(listening).await.unwrap();
    let port = server.bind_addr().unwrap().port();
    Ok((server, port, handler))
}

fn recorded_rows(handler: &crate::RecordingCopyInHandler) -> Vec<api::v1::Row> {
    handler
        .requests
        .lock()
        .unwrap()
        .iter()
        .flat_map(|request| {
            request.inserts.iter().flat_map(|insert| {
                insert
                    .rows
                    .clone()
                    .map(|rows| rows.rows)
                    .unwrap_or_default()
            })
        })
        .collect()
}

async fn feed_copy_in(
    client: &Client,
    sql: &str,
    chunks: Vec<bytes::Bytes>,
) -> std::result::Result<u64, PgError> {
    let mut sink = Box::pin(client.copy_in(sql).await?);
    for chunk in chunks {
        sink.as_mut().send(chunk).await?;
    }
    sink.as_mut().finish().await
}

/// A scoped provider denies every COPY target outside `greptime.public`:
/// qualified OTLP targets must be rejected before any data transfers,
/// without reaching the OTLP handler and without disturbing the
/// session's scope.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_copy_in_otlp_target_authorization() -> Result<()> {
    common_telemetry::init_default_ut_logging();
    let _ = install_default_crypto_provider();

    let otlp_handler = Arc::new(crate::CountingOtlpHandler::new());
    let table = MemTable::default_numbers_table();
    let (server, server_port) = {
        let mut postgres_server = create_postgres_server_inner(
            table,
            Default::default(),
            // The mock provider authorizes only greptime.public for
            // user greptime, exactly like a scoped login database.
            Some(Arc::new(MockUserProvider::default())),
            Some(otlp_handler.clone()),
        )?
        .0;
        let listening = "127.0.0.1:0".parse::<SocketAddr>().unwrap();
        postgres_server.start(listening).await.unwrap();
        let port = postgres_server.bind_addr().unwrap().port();
        (postgres_server, port)
    };

    let client = create_plain_connection_with_credentials(server_port, "greptime", "greptime")
        .await
        .unwrap();

    // Both cross-schema and cross-catalog targets are denied — the
    // table_name override keeps the target's scope, so it is denied too.
    for sql in [
        "COPY denied_schema.dest FROM STDIN WITH (FORMAT otlp, signal 'logs')",
        "COPY other_catalog.public.dest FROM STDIN WITH (FORMAT otlp, signal 'traces')",
        "COPY denied_schema.ignored FROM STDIN WITH (FORMAT otlp, signal 'logs', table_name 'override')",
    ] {
        let error = client.simple_query(sql).await.unwrap_err();
        let db_error = error
            .as_db_error()
            .unwrap_or_else(|| panic!("{sql}: {error}"));
        // The authorization failure surfaces as insufficient privilege
        // (SQLSTATE 42501), not an internal error.
        assert_eq!(
            db_error.code(),
            &SqlState::INSUFFICIENT_PRIVILEGE,
            "{sql}: {}",
            db_error.message()
        );
    }
    // Denied before ingestion: the handler was never reached.
    assert_eq!(otlp_handler.calls(), 0);

    // The session scope is untouched: a table-less copy in the session's
    // own scope still ingests afterwards.
    let payload = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs::default()],
    }
    .encode_to_vec();
    let rows = feed_copy_in(
        &client,
        "COPY FROM STDIN WITH (FORMAT otlp, signal 'logs')",
        vec![bytes::Bytes::from(payload)],
    )
    .await
    .unwrap();
    assert_eq!(rows, 0);
    assert_eq!(otlp_handler.calls(), 1);

    server.shutdown().await.unwrap();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_copy_in_csv() -> Result<()> {
    let (server, port, handler) = start_copy_in_test_server(copy_in_test_table()).await?;
    let client = create_plain_connection(port, false).await.unwrap();

    let rows = feed_copy_in(
        &client,
        "COPY metrics FROM STDIN WITH (FORMAT csv)",
        vec![bytes::Bytes::from_static(
            b"2023-11-14 22:13:20,host1,1.5,hello\n2023-11-14 22:13:21,host2,,\"quoted, comma\"\n",
        )],
    )
    .await
    .unwrap();
    assert_eq!(rows, 2);

    let rows = recorded_rows(&handler);
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0].values[1].value_data,
        Some(api::v1::value::ValueData::StringValue("host1".to_string()))
    );
    assert_eq!(
        rows[0].values[2].value_data,
        Some(api::v1::value::ValueData::F64Value(1.5))
    );
    // Unquoted empty field is NULL, quoted field keeps its content.
    assert_eq!(rows[1].values[2].value_data, None);
    assert_eq!(
        rows[1].values[3].value_data,
        Some(api::v1::value::ValueData::StringValue(
            "quoted, comma".to_string()
        ))
    );

    server.shutdown().await.unwrap();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_copy_in_column_list_and_batches() -> Result<()> {
    let (server, port, handler) = start_copy_in_test_server(copy_in_test_table()).await?;
    let client = create_plain_connection(port, false).await.unwrap();

    let mut chunks = Vec::new();
    let mut payload = String::new();
    for i in 0..70000u64 {
        payload.push_str(&format!("{i},2023-11-14 22:13:20,host{i},0.5\n"));
        if (i + 1) % 100 == 0 {
            chunks.push(bytes::Bytes::from(std::mem::take(&mut payload)));
        }
    }
    let rows = feed_copy_in(
        &client,
        "COPY metrics (note, ts, host, val) FROM STDIN (FORMAT csv)",
        chunks,
    )
    .await
    .unwrap();
    assert_eq!(rows, 70000);

    let recorded = handler.requests.lock().unwrap().clone();
    // The 70000 rows must have been flushed in multiple batches of at
    // most COPY_IN_FLUSH_ROWS.
    assert!(recorded.len() > 1);
    let total: usize = recorded
        .iter()
        .map(|request| {
            request.inserts[0]
                .rows
                .as_ref()
                .map(|rows| rows.rows.len())
                .unwrap_or(0)
        })
        .sum();
    assert_eq!(total, 70000);

    let rows = recorded_rows(&handler);
    // The column list reorders the fields: first field lands in `note`.
    assert_eq!(
        rows[0].values[0].value_data,
        Some(api::v1::value::ValueData::StringValue("0".to_string()))
    );

    server.shutdown().await.unwrap();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_copy_in_unknown_table() -> Result<()> {
    let (server, port, _handler) = start_copy_in_test_server(copy_in_test_table()).await?;
    let client = create_plain_connection(port, false).await.unwrap();

    let err = match client
        .copy_in::<_, bytes::Bytes>("COPY not_exist FROM STDIN WITH (FORMAT csv)")
        .await
    {
        Ok(_) => panic!("expected COPY to unknown table to fail"),
        Err(e) => e,
    };
    let message = err.as_db_error().expect("expected db error").message();
    assert!(message.contains("does not exist"), "{message}");

    server.shutdown().await.unwrap();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_copy_in_bad_value() -> Result<()> {
    let (server, port, handler) = start_copy_in_test_server(copy_in_test_table()).await?;
    let client = create_plain_connection(port, false).await.unwrap();

    let err = match feed_copy_in(
        &client,
        "COPY metrics FROM STDIN WITH (FORMAT csv)",
        vec![bytes::Bytes::from_static(b"not_a_timestamp,host1,1.5,x\n")],
    )
    .await
    {
        Ok(_) => panic!("expected COPY to fail"),
        Err(e) => e,
    };
    let message = err.as_db_error().expect("expected db error").message();
    assert!(message.contains("failed to parse"), "{message}");
    // The failed batch must not be written.
    assert!(handler.requests.lock().unwrap().is_empty());

    server.shutdown().await.unwrap();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_copy_in_multi_statement_rejected() -> Result<()> {
    let (server, port, _handler) = start_copy_in_test_server(copy_in_test_table()).await?;
    let client = create_plain_connection(port, false).await.unwrap();

    let err = match feed_copy_in(
        &client,
        "COPY metrics FROM STDIN WITH (FORMAT csv); SELECT 1",
        vec![bytes::Bytes::from_static(b"1,2,3,4\n")],
    )
    .await
    {
        Ok(_) => panic!("expected multi-statement COPY to fail"),
        Err(e) => e,
    };
    let message = err
        .as_db_error()
        .expect("expected db error")
        .message()
        .to_string();
    assert!(message.contains("alone"), "{message}");

    server.shutdown().await.unwrap();
    Ok(())
}

const MIB: usize = 1024 * 1024;
const OTLP_LOGS_COPY: &str = "COPY FROM STDIN WITH (FORMAT otlp, signal 'logs')";

/// A server wired with the OTLP double, a memory limiter and a table-less
/// COPY payload bound, so table-less copies can be driven end to end and
/// checked for whether ingestion was reached.
async fn start_table_less_copy_server(
    limiter: ServerMemoryLimiter,
    max_copy_in_payload: ReadableSize,
) -> Result<(Box<dyn Server>, u16, Arc<crate::CountingOtlpHandler>)> {
    common_telemetry::init_default_ut_logging();
    let _ = install_default_crypto_provider();
    let otlp_handler = Arc::new(crate::CountingOtlpHandler::new());
    let instance = Arc::new(create_testing_instance(MemTable::default_numbers_table()));
    let copy_in_handler = Arc::new(crate::RecordingCopyInHandler::new(
        instance.catalog_manager(),
    ));
    let io_runtime = RuntimeBuilder::default()
        .worker_threads(2)
        .thread_name("postgres-io-handlers")
        .build()
        .unwrap();
    let mut server = PostgresServer::new(
        instance,
        copy_in_handler,
        false,
        Arc::new(ReloadableTlsServerConfig::try_new(Default::default()).unwrap()),
        0,
        io_runtime,
        None,
        None,
    )
    .with_otlp_handler(otlp_handler.clone(), false)
    .with_memory_limiter(limiter)
    .with_max_copy_in_payload(max_copy_in_payload);
    let listening = "127.0.0.1:0".parse::<SocketAddr>().unwrap();
    server.start(listening).await.unwrap();
    let port = server.bind_addr().unwrap().port();
    Ok((Box::new(server), port, otlp_handler))
}

/// A valid OTLP logs payload of exactly `bytes` bytes: one log record
/// whose string body is padded to size, so a payload that passes the bound
/// decodes instead of failing for another reason.
fn otlp_logs_payload_of_size(bytes: usize) -> bytes::Bytes {
    use opentelemetry_proto::tonic::common::v1::AnyValue;
    use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueValue;
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ScopeLogs};
    use std::cmp::Ordering;

    let build = |body_len: usize| ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord {
                    body: Some(AnyValue {
                        value: Some(AnyValueValue::StringValue("x".repeat(body_len))),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let overhead = build(0).encode_to_vec().len();
    let mut body_len = bytes - overhead;
    loop {
        let encoded = build(body_len).encode_to_vec();
        match encoded.len().cmp(&bytes) {
            Ordering::Equal => return bytes::Bytes::from(encoded),
            // The body's varint length prefix grows with the body.
            Ordering::Greater => body_len -= encoded.len() - bytes,
            Ordering::Less => body_len += bytes - encoded.len(),
        }
    }
}

/// Splits `payload` into `chunk`-sized CopyData messages.
fn chunks_of(payload: bytes::Bytes, chunk: usize) -> Vec<bytes::Bytes> {
    (0..payload.len())
        .step_by(chunk)
        .map(|start| payload.slice(start..(start + chunk).min(payload.len())))
        .collect()
}

/// Asserts the error is the payload bound's (22P04) and returns its message.
fn copy_in_bound_message(error: PgError) -> String {
    let message = error
        .as_db_error()
        .filter(|db_error| *db_error.code() == SqlState::BAD_COPY_FILE_FORMAT)
        .map(|db_error| db_error.message().to_string())
        .unwrap_or_else(|| panic!("expected the payload bound's 22P04 error, got {error}"));
    assert!(message.contains("exceeds the"), "{message}");
    message
}

/// The default bound accepts a payload of exactly 64 MiB and rejects one
/// byte more — as bad copy data naming a human-readable size — whether the
/// excess arrives as many chunks or as one message; nothing is flushed and
/// the connection stays usable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_copy_in_payload_bound_default() -> Result<()> {
    let (server, port, otlp_handler) = start_table_less_copy_server(
        ServerMemoryLimiter::default(),
        ReadableSize(COPY_IN_MAX_PAYLOAD_BYTES),
    )
    .await?;
    let client = create_plain_connection(port, false).await.unwrap();

    feed_copy_in(
        &client,
        OTLP_LOGS_COPY,
        chunks_of(otlp_logs_payload_of_size(64 * MIB), MIB),
    )
    .await
    .unwrap();
    assert_eq!(otlp_handler.calls(), 1);

    for chunks in [
        chunks_of(otlp_logs_payload_of_size(64 * MIB + 1), MIB),
        vec![otlp_logs_payload_of_size(64 * MIB + 1)],
    ] {
        let message = copy_in_bound_message(
            feed_copy_in(&client, OTLP_LOGS_COPY, chunks)
                .await
                .expect_err("one byte over the bound must fail"),
        );
        assert!(
            message.contains(
                "exceeds the 64.0MiB limit; split the import into multiple COPY statements"
            ),
            "{message}"
        );
        // Rejected before ingestion.
        assert_eq!(otlp_handler.calls(), 1);
        // The connection stays usable.
        client.simple_query("SELECT 1").await.unwrap();
    }

    server.shutdown().await.unwrap();
    Ok(())
}

/// `postgres.max_copy_in_payload` is honored, and 0 leaves the payload
/// unbounded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_copy_in_payload_bound_configurable() -> Result<()> {
    let (server, port, otlp_handler) =
        start_table_less_copy_server(ServerMemoryLimiter::default(), ReadableSize::mb(8)).await?;
    let client = create_plain_connection(port, false).await.unwrap();

    feed_copy_in(
        &client,
        OTLP_LOGS_COPY,
        chunks_of(otlp_logs_payload_of_size(8 * MIB), MIB),
    )
    .await
    .unwrap();
    let message = copy_in_bound_message(
        feed_copy_in(
            &client,
            OTLP_LOGS_COPY,
            vec![otlp_logs_payload_of_size(8 * MIB + 1)],
        )
        .await
        .expect_err("the configured bound must apply"),
    );
    assert!(message.contains("exceeds the 8.0MiB limit"), "{message}");
    assert_eq!(otlp_handler.calls(), 1);
    server.shutdown().await.unwrap();

    let (server, port, otlp_handler) =
        start_table_less_copy_server(ServerMemoryLimiter::default(), ReadableSize(0)).await?;
    let client = create_plain_connection(port, false).await.unwrap();
    feed_copy_in(
        &client,
        OTLP_LOGS_COPY,
        chunks_of(otlp_logs_payload_of_size(64 * MIB + 1), MIB),
    )
    .await
    .unwrap();
    assert_eq!(otlp_handler.calls(), 1);
    server.shutdown().await.unwrap();
    Ok(())
}

/// The bound is checked before a chunk is charged against the memory
/// limiter: a chunk it rejects fails at once with the bound's error even
/// when the limiter's Wait policy would otherwise stall it, and the permits
/// held so far are released.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_copy_in_payload_bound_precedes_memory_quota() -> Result<()> {
    // The test holds 15 MiB of the 80 MiB budget, so a copy that already
    // buffers 60 MiB cannot get the next 10 MiB chunk from the limiter
    // without waiting. That chunk also pushes the payload over the default
    // bound.
    let limiter = ServerMemoryLimiter::new(
        80 * MIB as u64,
        OnExhaustedPolicy::Wait {
            timeout: Duration::from_secs(60),
        },
    );
    let held = limiter.acquire(15 * MIB as u64).await.unwrap();
    let (server, port, otlp_handler) =
        start_table_less_copy_server(limiter.clone(), ReadableSize(COPY_IN_MAX_PAYLOAD_BYTES))
            .await?;
    let client = create_plain_connection(port, false).await.unwrap();

    let payload = otlp_logs_payload_of_size(70 * MIB);
    let mut chunks = chunks_of(payload.slice(..60 * MIB), MIB);
    chunks.push(payload.slice(60 * MIB..));
    // Under the old ordering the chunk would wait out the policy's timeout.
    let error = tokio::time::timeout(
        Duration::from_secs(20),
        feed_copy_in(&client, OTLP_LOGS_COPY, chunks),
    )
    .await
    .expect("the bound must reject the chunk without waiting on the limiter")
    .expect_err("the chunk exceeds the bound");
    copy_in_bound_message(error);
    assert_eq!(otlp_handler.calls(), 0);
    // Only the test's own reservation is left held.
    assert_eq!(limiter.used_bytes(), 15 * MIB as u64);
    client.simple_query("SELECT 1").await.unwrap();

    drop(held);
    assert_eq!(limiter.used_bytes(), 0);
    server.shutdown().await.unwrap();
    Ok(())
}

#[tokio::test]
async fn test_extended_query_explain_analyze_verbose_format_json() -> Result<()> {
    let server_port = start_test_server(TlsOption::default()).await?;
    let client = create_connection_with_given_db(server_port, DEFAULT_SCHEMA_NAME)
        .await
        .unwrap();

    let stmt = client
        .prepare("EXPLAIN ANALYZE VERBOSE FORMAT JSON SELECT uint32s FROM numbers LIMIT 5")
        .await
        .unwrap();
    assert_eq!(stmt.columns().len(), 3);
    assert_eq!(stmt.columns()[0].name(), "stage");
    assert_eq!(stmt.columns()[1].name(), "node");
    assert_eq!(stmt.columns()[2].name(), "plan");

    let rows = client.query(&stmt, &[]).await.unwrap();
    assert!(rows.len() >= 2);
    assert_eq!(rows[0].get::<usize, Option<i64>>(0), Some(0));
    assert_eq!(rows[0].get::<usize, Option<i64>>(1), Some(0));
    let stage_0_plan: String = rows[0].get(2);
    let parsed: serde_json::Value = serde_json::from_str(&stage_0_plan).unwrap_or_else(|e| {
        panic!("expected JSON output from extended protocol, got {stage_0_plan:?}: {e}")
    });
    assert!(
        parsed.get("estimated_rows").is_some(),
        "expected estimated_rows in extended-protocol VERBOSE JSON: {parsed}"
    );
    let est = &parsed["estimated_rows"];
    assert_eq!(est["rows"], serde_json::json!(5));
    assert!(
        est["precision"] == "exact" || est["precision"] == "inexact",
        "unexpected precision: {est}"
    );

    Ok(())
}
