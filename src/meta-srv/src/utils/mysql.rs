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

use std::time::{Duration, Instant};

use common_meta::election::ElectionRef;
use common_meta::election::rds::mysql::{ElectionMysqlClient, MySqlElection};
use common_meta::kv_backend::ClosableKvBackendRef;
use common_meta::kv_backend::rds::MySqlStore;
use common_telemetry::info;
use servers::tls::{TlsMode, TlsOption};
use snafu::{OptionExt, ResultExt, ensure};
use sqlx::mysql::{MySqlConnectOptions, MySqlPool, MySqlSslMode};

use crate::error::{self, Result};
use crate::metasrv::{MAX_POOL_CONNECTIONS, MysqlPoolOptions};

async fn setup_mysql_options(
    store_addrs: &[String],
    tls_config: Option<&TlsOption>,
) -> Result<MySqlConnectOptions> {
    let mysql_url = store_addrs.first().context(error::InvalidArgumentsSnafu {
        err_msg: "empty store addrs",
    })?;
    // Avoid `SET` commands in sqlx
    let opts: MySqlConnectOptions = mysql_url
        .parse()
        .context(error::ParseMySqlUrlSnafu { mysql_url })?;
    let mut opts = opts
        .no_engine_substitution(false)
        .pipes_as_concat(false)
        .timezone(None)
        .set_names(false);

    let Some(tls_config) = tls_config else {
        return Ok(opts);
    };

    match tls_config.mode {
        TlsMode::Disable => return Ok(opts),
        TlsMode::Prefer => {
            opts = opts.ssl_mode(MySqlSslMode::Preferred);
        }
        TlsMode::Require => {
            opts = opts.ssl_mode(MySqlSslMode::Required);
        }
        TlsMode::VerifyCa => {
            opts = opts.ssl_mode(MySqlSslMode::VerifyCa);
            opts = opts.ssl_ca(&tls_config.ca_cert_path);
        }
        TlsMode::VerifyFull => {
            opts = opts.ssl_mode(MySqlSslMode::VerifyIdentity);
            opts = opts.ssl_ca(&tls_config.ca_cert_path);
        }
    }
    info!(
        "Setting up MySQL options with TLS mode: {:?}",
        tls_config.mode
    );

    if !tls_config.cert_path.is_empty() && !tls_config.key_path.is_empty() {
        info!("Loading client certificate for mutual TLS");
        opts = opts.ssl_client_cert(&tls_config.cert_path);
        opts = opts.ssl_client_key(&tls_config.key_path);
    }

    Ok(opts)
}

impl From<&MysqlPoolOptions> for sqlx::mysql::MySqlPoolOptions {
    fn from(opts: &MysqlPoolOptions) -> Self {
        // sqlx treats `None` as no limit, which is how a zero duration is configured.
        let no_limit = |duration: Duration| (duration != Duration::ZERO).then_some(duration);
        sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(opts.max_connections)
            .min_connections(opts.min_connections)
            .acquire_timeout(opts.acquire_timeout)
            .idle_timeout(no_limit(opts.idle_timeout))
            .max_lifetime(no_limit(opts.max_lifetime))
            .test_before_acquire(opts.test_before_acquire)
    }
}

/// Creates a MySQL pool.
///
/// * `store_addrs` - MySQL connection URLs; only the first address is used.
/// * `tls_config` - optional TLS settings for the MySQL connection.
/// * `pool_options` - connection pool settings.
pub async fn create_mysql_pool(
    store_addrs: &[String],
    tls_config: Option<&TlsOption>,
    pool_options: &MysqlPoolOptions,
) -> Result<MySqlPool> {
    let opts = setup_mysql_options(store_addrs, tls_config).await?;
    ensure!(
        pool_options.max_connections > 0,
        error::InvalidArgumentsSnafu {
            err_msg: "mysql_pool.max_connections must be greater than 0",
        }
    );
    ensure!(
        pool_options.max_connections <= MAX_POOL_CONNECTIONS,
        error::InvalidArgumentsSnafu {
            err_msg: format!("mysql_pool.max_connections must not exceed {MAX_POOL_CONNECTIONS}"),
        }
    );
    ensure!(
        pool_options.min_connections <= pool_options.max_connections,
        error::InvalidArgumentsSnafu {
            err_msg: "mysql_pool.min_connections must not exceed mysql_pool.max_connections",
        }
    );
    ensure!(
        !pool_options.acquire_timeout.is_zero(),
        error::InvalidArgumentsSnafu {
            err_msg: "mysql_pool.acquire_timeout must be greater than 0",
        }
    );
    // sqlx adds the timeout to `Instant::now()` and panics when the result is not representable.
    ensure!(
        Instant::now()
            .checked_add(pool_options.acquire_timeout)
            .is_some(),
        error::InvalidArgumentsSnafu {
            err_msg: "mysql_pool.acquire_timeout is too large for the clock",
        }
    );
    let pool = sqlx::mysql::MySqlPoolOptions::from(pool_options)
        .connect_with(opts)
        .await
        .context(error::CreateMySqlPoolSnafu)?;

    Ok(pool)
}

/// Builds a MySQL-backed metadata [`ClosableKvBackendRef`].
///
/// * `store_addrs` - MySQL connection URLs; only the first address is used.
/// * `tls_config` - optional TLS settings for the MySQL connection.
/// * `pool_options` - connection pool settings.
/// * `table_name` - metadata KV table name.
/// * `max_txn_ops` - maximum operations allowed in one metadata transaction.
pub async fn build_mysql_kv_backend(
    store_addrs: &[String],
    tls_config: Option<&TlsOption>,
    pool_options: &MysqlPoolOptions,
    table_name: &str,
    max_txn_ops: usize,
) -> Result<ClosableKvBackendRef> {
    let pool = create_mysql_pool(store_addrs, tls_config, pool_options).await?;
    MySqlStore::with_mysql_pool(pool, table_name, max_txn_ops)
        .await
        .context(error::KvBackendSnafu)
}

/// Builds a MySQL-backed election implementation.
///
/// * `store_addrs` - MySQL connection URLs; only the first address is used.
/// * `tls_config` - optional TLS settings for the MySQL connection.
/// * `pool_options` - connection pool settings.
/// * `leader_value` - advertised address of this election candidate.
/// * `store_key_prefix` - prefix for election and candidate keys.
/// * `candidate_lease_ttl` - TTL for registered candidate metadata.
/// * `meta_lease_ttl` - TTL for the elected leader metadata.
/// * `election_table_name` - dedicated table used for election locking and records.
/// * `innodb_lock_wait_timeout` - session lock wait timeout for election transactions.
#[allow(clippy::too_many_arguments)]
pub async fn build_mysql_election(
    store_addrs: &[String],
    tls_config: Option<&TlsOption>,
    pool_options: &MysqlPoolOptions,
    leader_value: String,
    store_key_prefix: String,
    candidate_lease_ttl: Duration,
    meta_lease_ttl: Duration,
    election_table_name: &str,
    innodb_lock_wait_timeout: Duration,
) -> Result<ElectionRef> {
    let pool = create_mysql_pool(store_addrs, tls_config, pool_options).await?;
    let election_client = ElectionMysqlClient::new(
        pool,
        meta_lease_ttl,
        meta_lease_ttl,
        innodb_lock_wait_timeout,
        meta_lease_ttl,
        election_table_name,
    );
    MySqlElection::with_mysql_client(
        leader_value,
        election_client,
        store_key_prefix,
        candidate_lease_ttl,
        meta_lease_ttl,
        election_table_name,
    )
    .await
    .context(error::KvBackendSnafu)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool_options() -> MysqlPoolOptions {
        MysqlPoolOptions {
            max_connections: 20,
            min_connections: 2,
            acquire_timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(60),
            max_lifetime: Duration::from_secs(120),
            test_before_acquire: false,
        }
    }

    #[test]
    fn test_pool_options_are_applied_to_sqlx() {
        let opts = sqlx::mysql::MySqlPoolOptions::from(&pool_options());
        assert_eq!(opts.get_max_connections(), 20);
        assert_eq!(opts.get_min_connections(), 2);
        assert_eq!(opts.get_acquire_timeout(), Duration::from_secs(5));
        assert_eq!(opts.get_idle_timeout(), Some(Duration::from_secs(60)));
        assert_eq!(opts.get_max_lifetime(), Some(Duration::from_secs(120)));
        assert!(!opts.get_test_before_acquire());
    }

    #[test]
    fn test_zero_durations_remove_limits() {
        let cfg = MysqlPoolOptions {
            idle_timeout: Duration::ZERO,
            max_lifetime: Duration::ZERO,
            ..pool_options()
        };
        let opts = sqlx::mysql::MySqlPoolOptions::from(&cfg);
        assert_eq!(opts.get_idle_timeout(), None);
        assert_eq!(opts.get_max_lifetime(), None);
    }

    #[test]
    fn test_default_pool_options_follow_sqlx_defaults() {
        let opts = sqlx::mysql::MySqlPoolOptions::from(&MysqlPoolOptions::default());
        let defaults = sqlx::mysql::MySqlPoolOptions::new();
        assert_eq!(opts.get_max_connections(), defaults.get_max_connections());
        assert_eq!(opts.get_min_connections(), defaults.get_min_connections());
        assert_eq!(opts.get_acquire_timeout(), defaults.get_acquire_timeout());
        assert_eq!(opts.get_idle_timeout(), defaults.get_idle_timeout());
        assert_eq!(opts.get_max_lifetime(), defaults.get_max_lifetime());
        assert_eq!(
            opts.get_test_before_acquire(),
            defaults.get_test_before_acquire()
        );
    }

    /// Builds the pool from invalid options and returns the error message.
    async fn rejection_message(cfg: &MysqlPoolOptions) -> String {
        let addrs = ["mysql://127.0.0.1:1/unused".to_string()];
        let err = create_mysql_pool(&addrs, None, cfg)
            .await
            .expect_err("invalid pool options must be rejected");
        assert!(matches!(err, error::Error::InvalidArguments { .. }));
        err.to_string()
    }

    #[tokio::test]
    async fn test_invalid_pool_options_are_rejected_before_connecting() {
        let cfg = MysqlPoolOptions {
            max_connections: 0,
            ..Default::default()
        };
        assert!(rejection_message(&cfg).await.contains("greater than 0"));

        // sqlx allocates the idle queue for `max_connections` when the pool is created.
        let cfg = MysqlPoolOptions {
            max_connections: MAX_POOL_CONNECTIONS + 1,
            ..Default::default()
        };
        assert!(rejection_message(&cfg).await.contains("must not exceed"));

        let cfg = MysqlPoolOptions {
            max_connections: 20,
            min_connections: 21,
            ..pool_options()
        };
        assert!(rejection_message(&cfg).await.contains("min_connections"));

        // sqlx has no unlimited acquire: a zero budget fails the first connection.
        let cfg = MysqlPoolOptions {
            acquire_timeout: Duration::ZERO,
            ..Default::default()
        };
        assert!(
            rejection_message(&cfg)
                .await
                .contains("acquire_timeout must be greater")
        );

        // sqlx adds the timeout to `Instant::now()` without checking for overflow.
        let cfg = MysqlPoolOptions {
            acquire_timeout: Duration::from_secs(u64::MAX),
            ..Default::default()
        };
        assert!(rejection_message(&cfg).await.contains("too large"));
    }

    #[tokio::test]
    async fn test_pool_options_apply_to_a_live_pool() {
        common_meta::maybe_skip_mysql_integration_test!();
        let addrs = [std::env::var("GT_MYSQL_ENDPOINTS").unwrap()];
        // Holding the only connection makes the next acquire wait for `acquire_timeout`.
        let cfg = MysqlPoolOptions {
            max_connections: 1,
            acquire_timeout: Duration::from_millis(200),
            ..Default::default()
        };
        let pool = create_mysql_pool(&addrs, None, &cfg).await.unwrap();
        let held = pool.acquire().await.unwrap();
        assert!(matches!(
            pool.acquire().await,
            Err(sqlx::Error::PoolTimedOut)
        ));
        drop(held);
        pool.close().await;
    }
}
