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

use std::time::Duration;

#[cfg(unix)]
use std::str::FromStr;

use common_error::ext::BoxedError;
use common_meta::election::ElectionRef;
use common_meta::election::rds::postgres::{ElectionPgClient, PgElection};
use common_meta::kv_backend::ClosableKvBackendRef;
use common_meta::kv_backend::rds::PgStore;
use common_meta::kv_backend::rds::postgres::{
    TlsMode as PgTlsMode, TlsOption as PgTlsOption, create_postgres_tls_connector,
};
use common_telemetry::warn;
use deadpool_postgres::{Config, Runtime};
use servers::tls::TlsOption;
use snafu::{OptionExt, ResultExt, ensure};
use tokio_postgres::NoTls;
#[cfg(unix)]
use tokio_postgres::config::Host;

use crate::error::{self, Result};
use crate::metasrv::{MAX_POOL_CONNECTIONS, PostgresPoolOptions};

/// Converts [`TlsOption`] to [`PgTlsOption`] to avoid circular dependencies
fn convert_tls_option(tls_option: &TlsOption) -> PgTlsOption {
    let mode = match tls_option.mode {
        servers::tls::TlsMode::Disable => PgTlsMode::Disable,
        servers::tls::TlsMode::Prefer => PgTlsMode::Prefer,
        servers::tls::TlsMode::Require => PgTlsMode::Require,
        servers::tls::TlsMode::VerifyCa => PgTlsMode::VerifyCa,
        servers::tls::TlsMode::VerifyFull => PgTlsMode::VerifyFull,
    };

    PgTlsOption {
        mode,
        cert_path: tls_option.cert_path.clone(),
        key_path: tls_option.key_path.clone(),
        ca_cert_path: tls_option.ca_cert_path.clone(),
        watch: tls_option.watch,
    }
}

impl From<&PostgresPoolOptions> for deadpool_postgres::PoolConfig {
    fn from(opts: &PostgresPoolOptions) -> Self {
        // deadpool treats `None` as no timeout, which is how a zero duration is configured.
        let no_timeout = |duration: Duration| (duration != Duration::ZERO).then_some(duration);
        deadpool_postgres::PoolConfig {
            max_size: opts.max_size,
            timeouts: deadpool_postgres::Timeouts {
                wait: no_timeout(opts.wait_timeout),
                create: no_timeout(opts.create_timeout),
                recycle: no_timeout(opts.recycle_timeout),
            },
            ..Default::default()
        }
    }
}

/// Creates a pool for the Postgres backend with config and optional TLS.
///
/// * `store_addrs` - Postgres connection URLs; only the first address is used.
/// * `cfg` - optional deadpool config for the session and manager. Its pool settings
///   are replaced by `pool_options`.
/// * `pool_options` - connection pool settings.
/// * `tls_config` - optional TLS settings for the Postgres connection.
pub async fn create_postgres_pool(
    store_addrs: &[String],
    cfg: Option<Config>,
    pool_options: &PostgresPoolOptions,
    tls_config: Option<TlsOption>,
) -> Result<deadpool_postgres::Pool> {
    let mut cfg = cfg.unwrap_or_default();
    let postgres_url = store_addrs.first().context(error::InvalidArgumentsSnafu {
        err_msg: "empty store addrs",
    })?;
    cfg.url = Some(postgres_url.clone());
    ensure!(
        pool_options.max_size > 0,
        error::InvalidArgumentsSnafu {
            err_msg: "postgres_pool.max_size must be greater than 0",
        }
    );
    ensure!(
        pool_options.max_size <= MAX_POOL_CONNECTIONS as usize,
        error::InvalidArgumentsSnafu {
            err_msg: format!("postgres_pool.max_size must not exceed {MAX_POOL_CONNECTIONS}"),
        }
    );
    cfg.pool = Some(pool_options.into());

    let is_unix_socket = is_unix_socket_url(postgres_url);
    if is_unix_socket
        && matches!(tls_config.as_ref(), Some(t) if t.mode != servers::tls::TlsMode::Disable)
    {
        warn!(
            "TLS is not supported for Unix domain socket PostgreSQL connections, falling back to NoTls"
        );
    }

    let pool = match tls_config {
        Some(tls_config)
            if tls_config.mode != servers::tls::TlsMode::Disable && !is_unix_socket =>
        {
            let pg_tls_config = convert_tls_option(&tls_config);
            let tls_connector =
                create_postgres_tls_connector(&pg_tls_config).map_err(|e| error::Error::Other {
                    source: BoxedError::new(e),
                    location: snafu::Location::new(file!(), line!(), 0),
                })?;
            cfg.create_pool(Some(Runtime::Tokio1), tls_connector)
                .context(error::CreatePostgresPoolSnafu)?
        }
        _ => cfg
            .create_pool(Some(Runtime::Tokio1), NoTls)
            .context(error::CreatePostgresPoolSnafu)?,
    };

    Ok(pool)
}

#[cfg(unix)]
fn is_unix_socket_url(url: &str) -> bool {
    let Ok(cfg) = tokio_postgres::Config::from_str(url) else {
        return false;
    };
    // tokio-postgres dials `hostaddr` over TCP even when `host` is a socket path,
    // so treat the config as a socket only when every host is a Unix socket and
    // no `hostaddr` is set.
    cfg.get_hostaddrs().is_empty()
        && !cfg.get_hosts().is_empty()
        && cfg
            .get_hosts()
            .iter()
            .all(|host| matches!(host, Host::Unix(_)))
}

#[cfg(not(unix))]
fn is_unix_socket_url(_: &str) -> bool {
    false
}

/// Builds a Postgres-backed metadata [`ClosableKvBackendRef`].
///
/// * `store_addrs` - Postgres connection URLs; only the first address is used.
/// * `cfg` - optional deadpool config for the session and manager. Its pool settings
///   are replaced by `pool_options`.
/// * `pool_options` - connection pool settings.
/// * `tls_config` - optional TLS settings for the Postgres connection.
/// * `schema_name` - optional schema containing the metadata table.
/// * `table_name` - metadata KV table name.
/// * `max_txn_ops` - maximum operations allowed in one metadata transaction.
/// * `auto_create_schema` - whether to create `schema_name` when it is missing.
#[allow(clippy::too_many_arguments)]
pub async fn build_postgres_kv_backend(
    store_addrs: &[String],
    cfg: Option<Config>,
    pool_options: &PostgresPoolOptions,
    tls_config: Option<TlsOption>,
    schema_name: Option<&str>,
    table_name: &str,
    max_txn_ops: usize,
    auto_create_schema: bool,
) -> Result<ClosableKvBackendRef> {
    let pool = create_postgres_pool(store_addrs, cfg, pool_options, tls_config).await?;
    PgStore::with_pg_pool(
        pool,
        schema_name,
        table_name,
        max_txn_ops,
        auto_create_schema,
    )
    .await
    .context(error::KvBackendSnafu)
}

/// Builds a Postgres-backed election implementation.
///
/// * `store_addrs` - Postgres connection URLs; only the first address is used.
/// * `cfg` - optional deadpool config for the session and manager. Its pool settings
///   are replaced by `pool_options`.
/// * `pool_options` - connection pool settings.
/// * `tls_config` - optional TLS settings for the Postgres connection.
/// * `leader_value` - advertised address of this election candidate.
/// * `store_key_prefix` - prefix for election and candidate keys.
/// * `candidate_lease_ttl` - TTL for registered candidate metadata.
/// * `meta_lease_ttl` - TTL for the elected leader metadata.
/// * `schema_name` - optional schema containing the metadata table.
/// * `table_name` - metadata KV table name used for election records.
/// * `lock_id` - Postgres advisory lock id used by the election.
#[allow(clippy::too_many_arguments)]
pub async fn build_postgres_election(
    store_addrs: &[String],
    cfg: Option<Config>,
    pool_options: &PostgresPoolOptions,
    tls_config: Option<TlsOption>,
    leader_value: String,
    store_key_prefix: String,
    candidate_lease_ttl: std::time::Duration,
    meta_lease_ttl: std::time::Duration,
    schema_name: Option<&str>,
    table_name: &str,
    lock_id: u64,
) -> Result<ElectionRef> {
    let pool = create_postgres_pool(store_addrs, cfg, pool_options, tls_config).await?;
    let election_client =
        ElectionPgClient::new(pool, meta_lease_ttl, meta_lease_ttl, meta_lease_ttl)
            .context(error::KvBackendSnafu)?;
    PgElection::with_pg_client(
        leader_value,
        election_client,
        store_key_prefix,
        candidate_lease_ttl,
        meta_lease_ttl,
        schema_name,
        table_name,
        lock_id,
    )
    .await
    .context(error::KvBackendSnafu)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pool_options_are_applied_to_deadpool() {
        let opts = deadpool_postgres::PoolConfig::from(&PostgresPoolOptions {
            max_size: 20,
            wait_timeout: Duration::from_secs(5),
            create_timeout: Duration::from_secs(3),
            recycle_timeout: Duration::from_secs(1),
        });
        assert_eq!(opts.max_size, 20);
        assert_eq!(opts.timeouts.wait, Some(Duration::from_secs(5)));
        assert_eq!(opts.timeouts.create, Some(Duration::from_secs(3)));
        assert_eq!(opts.timeouts.recycle, Some(Duration::from_secs(1)));
    }

    #[test]
    fn test_zero_timeouts_are_unlimited() {
        let opts = deadpool_postgres::PoolConfig::from(&PostgresPoolOptions {
            max_size: 20,
            ..Default::default()
        });
        assert_eq!(opts.timeouts.wait, None);
        assert_eq!(opts.timeouts.create, None);
        assert_eq!(opts.timeouts.recycle, None);
    }

    #[test]
    fn test_default_pool_options_follow_deadpool_defaults() {
        let opts = deadpool_postgres::PoolConfig::from(&PostgresPoolOptions::default());
        let defaults = deadpool_postgres::PoolConfig::default();
        assert_eq!(opts.max_size, defaults.max_size);
        assert_eq!(opts.timeouts.wait, defaults.timeouts.wait);
        assert_eq!(opts.timeouts.create, defaults.timeouts.create);
        assert_eq!(opts.timeouts.recycle, defaults.timeouts.recycle);
    }

    /// Builds the pool from invalid options and returns the error message.
    async fn rejection_message(cfg: &PostgresPoolOptions) -> String {
        let addrs = ["host=127.0.0.1 port=1 dbname=unused".to_string()];
        let err = create_postgres_pool(&addrs, None, cfg, None)
            .await
            .expect_err("invalid pool options must be rejected");
        assert!(matches!(err, error::Error::InvalidArguments { .. }));
        err.to_string()
    }

    #[tokio::test]
    async fn test_invalid_pool_options_are_rejected_before_creating_pool() {
        let cfg = PostgresPoolOptions {
            max_size: 0,
            ..Default::default()
        };
        assert!(rejection_message(&cfg).await.contains("greater than 0"));

        // deadpool allocates the slot storage for `max_size` when the pool is created.
        let cfg = PostgresPoolOptions {
            max_size: MAX_POOL_CONNECTIONS as usize + 1,
            ..Default::default()
        };
        assert!(rejection_message(&cfg).await.contains("must not exceed"));
    }

    #[tokio::test]
    async fn test_pool_options_apply_to_a_live_pool() {
        common_meta::maybe_skip_postgres_integration_test!();
        let addrs = [std::env::var("GT_POSTGRES_ENDPOINTS").unwrap()];
        // Holding the only connection makes the next get wait for `wait_timeout`.
        let cfg = PostgresPoolOptions {
            max_size: 1,
            wait_timeout: Duration::from_millis(200),
            ..Default::default()
        };
        let pool = create_postgres_pool(&addrs, None, &cfg, None)
            .await
            .unwrap();
        let held = pool.get().await.unwrap();
        assert!(matches!(
            pool.get().await,
            Err(deadpool_postgres::PoolError::Timeout(_))
        ));
        drop(held);
        pool.close();
    }

    #[test]
    fn detects_postgres_unix_socket_url() {
        #[cfg(unix)]
        {
            // libpq keyword-value form (issue #7734)
            assert!(is_unix_socket_url(
                "host=/var/run/postgresql dbname=greptime user=greptime password=secret"
            ));
            // standard postgres URL with percent-encoded unix socket directory
            assert!(is_unix_socket_url(
                "postgresql://user:pw@%2Fvar%2Frun%2Fpostgresql/mydb"
            ));
            assert!(is_unix_socket_url(
                "postgresql://user@%2Fvar%2Frun%2Fpostgresql/db"
            ));
            // postgres URL with socket dir in query param
            assert!(is_unix_socket_url(
                "postgresql:///mydb?host=%2Fvar%2Frun%2Fpostgresql"
            ));
            assert!(is_unix_socket_url(
                "postgresql://user:secret@/mydb?host=%2Fvar%2Frun%2Fpostgresql"
            ));

            // TCP URLs should not be classified as unix socket
            assert!(!is_unix_socket_url(
                "postgresql://user:pw@localhost:5432/mydb"
            ));
            assert!(!is_unix_socket_url("postgresql://user@localhost/db"));
            assert!(!is_unix_socket_url(
                "host=127.0.0.1 port=5432 dbname=greptime user=greptime password=secret"
            ));
            // mixed socket and TCP hosts must not be treated as a socket-only config:
            // a Require/VerifyFull TLS config would otherwise end up in plaintext over TCP
            assert!(!is_unix_socket_url(
                "host=/var/run/postgresql,db.example.com"
            ));
            // tokio-postgres dials `hostaddr` over TCP even when `host` is a socket path
            assert!(!is_unix_socket_url("host=/tmp hostaddr=10.0.0.5"));
        }

        #[cfg(not(unix))]
        {
            assert!(!is_unix_socket_url(
                "host=/var/run/postgresql dbname=greptime user=greptime password=secret"
            ));
            assert!(!is_unix_socket_url(
                "postgresql://user:pw@localhost:5432/mydb"
            ));
        }
    }
}
