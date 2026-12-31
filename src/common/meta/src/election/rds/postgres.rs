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
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common_telemetry::{error, info, warn};
use common_time::Timestamp;
use deadpool_postgres::{Manager, Pool};
use snafu::{OptionExt, ResultExt, ensure};
use tokio::sync::{RwLock, broadcast};
use tokio::time::{Instant, MissedTickBehavior};
use tokio_postgres::Row;
use tokio_postgres::types::ToSql;

use crate::election::rds::{
    LEASE_SEP, LeaderDeadline, Lease, RdsLeaderKey, late_lease_write_backoff,
    parse_value_and_expire_time, watch_leader_deadline,
};
use crate::election::{
    Election, ElectionRef, LeaderChangeMessage, LeaderValue, MetasrvNodeInfo, listen_leader_change,
    send_leader_change_and_set_flags,
};
use crate::error::{
    DeserializeFromJsonSnafu, ElectionNoLeaderSnafu, GetPostgresClientSnafu,
    PostgresExecutionSnafu, Result, SerializeToJsonSnafu, SqlExecutionTimeoutSnafu,
    UnexpectedSnafu,
};
use crate::key::{CANDIDATES_ROOT, ELECTION_KEY};
use crate::util;

struct ElectionSqlFactory<'a> {
    lock_id: u64,
    schema_name: Option<&'a str>,
    table_name: &'a str,
}

struct ElectionSqlSet {
    campaign: String,
    step_down: String,
    // SQL to put a value with expire time.
    //
    // Parameters for the query:
    // `$1`: key,
    // `$2`: value,
    // `$3`: lease time in seconds
    //
    // Returns:
    // If the key already exists, return the previous value.
    put_value_with_lease: String,
    // SQL to update a value with expire time.
    //
    // Parameters for the query:
    // `$1`: key,
    // `$2`: previous value,
    // `$3`: updated value,
    // `$4`: lease time in seconds
    update_value_with_lease: String,
    // SQL to get a value with expire time.
    //
    // Parameters:
    // `$1`: key
    get_value_with_lease: String,
    // SQL to get all values with expire time with the given key prefix.
    //
    // Parameters:
    // `$1`: key prefix (inclusive)
    // `$2`: prefix end key (exclusive)
    //
    // Returns:
    // column 0: value,
    // column 1: current timestamp
    get_value_with_lease_by_prefix: String,
    // SQL to delete a value.
    //
    // Parameters:
    // `$1`: key
    //
    // Returns:
    // column 0: key deleted,
    // column 1: value deleted
    delete_value: String,
}

impl<'a> ElectionSqlFactory<'a> {
    fn new(lock_id: u64, schema_name: Option<&'a str>, table_name: &'a str) -> Self {
        Self {
            lock_id,
            schema_name,
            table_name,
        }
    }

    fn table_ident(&self) -> String {
        match self.schema_name {
            Some(s) if !s.is_empty() => format!("\"{}\".\"{}\"", s, self.table_name),
            _ => format!("\"{}\"", self.table_name),
        }
    }

    fn build(self) -> ElectionSqlSet {
        ElectionSqlSet {
            campaign: self.campaign_sql(),
            step_down: self.step_down_sql(),
            put_value_with_lease: self.put_value_with_lease_sql(),
            update_value_with_lease: self.update_value_with_lease_sql(),
            get_value_with_lease: self.get_value_with_lease_sql(),
            get_value_with_lease_by_prefix: self.get_value_with_lease_by_prefix_sql(),
            delete_value: self.delete_value_sql(),
        }
    }

    fn campaign_sql(&self) -> String {
        format!("SELECT pg_try_advisory_lock({})", self.lock_id)
    }

    fn step_down_sql(&self) -> String {
        // Campaigning repeatedly acquires the same session-level lock. Release
        // every acquisition when stepping down, not just the most recent one.
        "SELECT pg_advisory_unlock_all()".to_string()
    }

    fn put_value_with_lease_sql(&self) -> String {
        let table = self.table_ident();
        format!(
            r#"WITH prev AS (
                SELECT k, v FROM {table} WHERE k = $1
            ), insert AS (
                INSERT INTO {table}
                VALUES($1, convert_to($2 || '{lease_sep}' || TO_CHAR(CURRENT_TIMESTAMP + INTERVAL '1 second' * $3, 'YYYY-MM-DD HH24:MI:SS.MS'), 'UTF8'))
                ON CONFLICT (k) DO NOTHING
            )
            SELECT k, v FROM prev;
            "#,
            table = table,
            lease_sep = LEASE_SEP
        )
    }

    fn update_value_with_lease_sql(&self) -> String {
        let table = self.table_ident();
        format!(
            r#"UPDATE {table}
               SET v = convert_to($3 || '{lease_sep}' || TO_CHAR(CURRENT_TIMESTAMP + INTERVAL '1 second' * $4, 'YYYY-MM-DD HH24:MI:SS.MS'), 'UTF8')
               WHERE k = $1 AND v = $2"#,
            table = table,
            lease_sep = LEASE_SEP
        )
    }

    fn get_value_with_lease_sql(&self) -> String {
        let table = self.table_ident();
        format!(
            r#"SELECT v, TO_CHAR(CURRENT_TIMESTAMP, 'YYYY-MM-DD HH24:MI:SS.MS') FROM {table} WHERE k = $1"#,
            table = table
        )
    }

    fn get_value_with_lease_by_prefix_sql(&self) -> String {
        let table = self.table_ident();
        format!(
            r#"SELECT v, TO_CHAR(CURRENT_TIMESTAMP, 'YYYY-MM-DD HH24:MI:SS.MS') FROM {table} WHERE k >= $1 AND k < $2"#,
            table = table
        )
    }

    fn delete_value_sql(&self) -> String {
        let table = self.table_ident();
        format!(
            "DELETE FROM {table} WHERE k = $1 RETURNING k,v;",
            table = table
        )
    }
}

/// PgClient for election.
///
/// The session is dedicated to election and candidate registration. It must not
/// hold unrelated advisory locks, as stepping down releases all session locks.
pub struct ElectionPgClient {
    current: Option<deadpool::managed::Object<Manager>>,
    pool: Pool,
    /// The client-side timeout for statement execution.
    ///
    /// This timeout is enforced by the client application and is independent of any server-side timeouts.
    /// If a statement takes longer than this duration to execute, the client will abort the operation.
    execution_timeout: Duration,

    /// The idle session timeout.
    ///
    /// This timeout is configured per client session and is enforced by the PostgreSQL server.
    /// If a session remains idle for longer than this duration, the server will terminate it.
    idle_session_timeout: Duration,

    /// The statement timeout.
    ///
    /// This timeout is configured per client session and is enforced by the PostgreSQL server.
    /// If a statement takes longer than this duration to execute, the server will abort it.
    statement_timeout: Duration,
}

impl ElectionPgClient {
    pub fn new(
        pool: Pool,
        execution_timeout: Duration,
        idle_session_timeout: Duration,
        statement_timeout: Duration,
    ) -> Result<ElectionPgClient> {
        Ok(ElectionPgClient {
            current: None,
            pool,
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        })
    }

    fn set_idle_session_timeout_sql(&self) -> String {
        format!(
            "SET idle_session_timeout = '{}s';",
            self.idle_session_timeout.as_secs()
        )
    }

    fn set_statement_timeout_sql(&self) -> String {
        format!(
            "SET statement_timeout = '{}s';",
            self.statement_timeout.as_secs()
        )
    }

    async fn reset_client(&mut self) -> Result<()> {
        self.close_session();
        self.maybe_init_client().await
    }

    fn session(&self) -> Result<&deadpool::managed::Object<Manager>> {
        self.current.as_ref().context(UnexpectedSnafu {
            err_msg: "The PostgreSQL election session is closed",
        })
    }

    /// Ends the session, which releases its advisory locks.
    fn close_session(&mut self) {
        if let Some(client) = self.current.take() {
            // Remove the connection from deadpool and drop it,
            // forcing TCP close and backend termination.
            let inner = deadpool::managed::Object::<deadpool_postgres::Manager>::take(client);
            drop(inner);
        }
    }

    async fn maybe_init_client(&mut self) -> Result<()> {
        if self.current.is_none() {
            let client = self.pool.get().await.context(GetPostgresClientSnafu)?;

            self.current = Some(client);
            // Set idle session timeout and statement timeout.
            let idle_session_timeout_sql = self.set_idle_session_timeout_sql();
            self.execute(&idle_session_timeout_sql, &[]).await?;
            let statement_timeout_sql = self.set_statement_timeout_sql();
            self.execute(&statement_timeout_sql, &[]).await?;
        }

        Ok(())
    }

    /// Fails if no session is open: another task may close it between its own
    /// `maybe_init_client` and this call.
    async fn execute(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64> {
        let result =
            tokio::time::timeout(self.execution_timeout, self.session()?.execute(sql, params))
                .await
                .map_err(|_| {
                    SqlExecutionTimeoutSnafu {
                        sql: sql.to_string(),
                        duration: self.execution_timeout,
                    }
                    .build()
                })?;

        result.context(PostgresExecutionSnafu { sql })
    }

    /// Fails if no session is open, see [Self::execute].
    async fn query(&self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>> {
        let result =
            tokio::time::timeout(self.execution_timeout, self.session()?.query(sql, params))
                .await
                .map_err(|_| {
                    SqlExecutionTimeoutSnafu {
                        sql: sql.to_string(),
                        duration: self.execution_timeout,
                    }
                    .build()
                })?;

        result.context(PostgresExecutionSnafu { sql })
    }
}

/// PostgreSql implementation of Election.
pub struct PgElection {
    leader_value: String,
    pg_client: RwLock<ElectionPgClient>,
    is_leader: AtomicBool,
    leader_deadline: LeaderDeadline,
    leader_infancy: AtomicBool,
    leader_watcher: broadcast::Sender<LeaderChangeMessage>,
    store_key_prefix: String,
    candidate_lease_ttl: Duration,
    meta_lease_ttl: Duration,
    sql_set: ElectionSqlSet,
}

impl PgElection {
    async fn maybe_init_client(&self) -> Result<()> {
        if self.pg_client.read().await.current.is_none() {
            self.pg_client.write().await.maybe_init_client().await?;
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn with_pg_client(
        leader_value: String,
        pg_client: ElectionPgClient,
        store_key_prefix: String,
        candidate_lease_ttl: Duration,
        meta_lease_ttl: Duration,
        schema_name: Option<&str>,
        table_name: &str,
        lock_id: u64,
    ) -> Result<ElectionRef> {
        if let Some(s) = schema_name {
            common_telemetry::info!("PgElection uses schema: {}", s);
        } else {
            common_telemetry::info!("PgElection uses default search_path (no schema provided)");
        }
        let sql_factory = ElectionSqlFactory::new(lock_id, schema_name, table_name);

        let tx = listen_leader_change(leader_value.clone());
        Ok(Arc::new(Self {
            leader_value,
            pg_client: RwLock::new(pg_client),
            is_leader: AtomicBool::new(false),
            leader_deadline: LeaderDeadline::new(),
            leader_infancy: AtomicBool::new(false),
            leader_watcher: tx,
            store_key_prefix,
            candidate_lease_ttl,
            meta_lease_ttl,
            sql_set: sql_factory.build(),
        }))
    }

    fn election_key(&self) -> String {
        format!("{}{}", self.store_key_prefix, ELECTION_KEY)
    }

    fn candidate_root(&self) -> String {
        format!("{}{}", self.store_key_prefix, CANDIDATES_ROOT)
    }

    fn candidate_key(&self) -> String {
        format!("{}{}", self.candidate_root(), self.leader_value)
    }
}

#[async_trait::async_trait]
impl Election for PgElection {
    type Leader = LeaderValue;

    fn is_leader(&self) -> bool {
        self.leader_deadline.holds(&self.is_leader)
    }

    fn in_leader_infancy(&self) -> bool {
        self.leader_infancy
            .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    async fn register_candidate(&self, node_info: &MetasrvNodeInfo) -> Result<()> {
        let key = self.candidate_key();
        let node_info =
            serde_json::to_string(node_info).with_context(|_| SerializeToJsonSnafu {
                input: format!("{node_info:?}"),
            })?;
        let res = self
            .put_value_with_lease(&key, &node_info, self.candidate_lease_ttl)
            .await?;
        // May registered before, just update the lease.
        if !res {
            self.delete_value(&key).await?;
            self.put_value_with_lease(&key, &node_info, self.candidate_lease_ttl)
                .await?;
        }

        // Check if the current lease has expired and renew the lease.
        let mut keep_alive_interval = tokio::time::interval(self.candidate_lease_ttl / 2);
        loop {
            let _ = keep_alive_interval.tick().await;

            let lease = self
                .get_value_with_lease(&key)
                .await?
                .context(UnexpectedSnafu {
                    err_msg: format!("Failed to get lease for key: {:?}", key),
                })?;

            ensure!(
                lease.expire_time > lease.current,
                UnexpectedSnafu {
                    err_msg: format!(
                        "Candidate lease expired at {:?} (current time {:?}), key: {:?}",
                        lease.expire_time, lease.current, key
                    ),
                }
            );

            self.update_value_with_lease(&key, &lease.origin, &node_info, self.candidate_lease_ttl)
                .await?;
        }
    }

    async fn all_candidates(&self) -> Result<Vec<MetasrvNodeInfo>> {
        let key_prefix = self.candidate_root();
        let (mut candidates, current) = self.get_value_with_lease_by_prefix(&key_prefix).await?;
        // Remove expired candidates
        candidates.retain(|c| c.1 > current);
        let mut valid_candidates = Vec::with_capacity(candidates.len());
        for (c, _) in candidates {
            let node_info: MetasrvNodeInfo =
                serde_json::from_str(&c).with_context(|_| DeserializeFromJsonSnafu {
                    input: format!("{:?}", c),
                })?;
            valid_candidates.push(node_info);
        }
        Ok(valid_candidates)
    }

    async fn campaign(&self) -> Result<()> {
        tokio::select! {
            result = self.campaign_rounds() => result,
            never = watch_leader_deadline(
                &self.leader_deadline,
                &self.is_leader,
                || self.notify_step_down(),
            ) => match never {},
        }
    }

    async fn reset_campaign(&self) {
        info!("Resetting campaign");
        if self.is_leader.load(Ordering::Relaxed) {
            self.notify_step_down();
            info!("Step down without lock successfully, due to reset campaign");
        }
        if let Err(err) = self.pg_client.write().await.reset_client().await {
            error!(err; "Failed to reset client");
        }
    }

    async fn leader(&self) -> Result<Self::Leader> {
        if self.is_leader() {
            Ok(self.leader_value.as_bytes().into())
        } else {
            let key = self.election_key();
            if let Some(lease) = self.get_value_with_lease(&key).await? {
                ensure!(lease.expire_time > lease.current, ElectionNoLeaderSnafu);
                // Our own lease outlives our local deadline; we cannot serve as the leader
                // unless we were elected while reading it.
                ensure!(
                    lease.leader_value != self.leader_value || self.is_leader(),
                    ElectionNoLeaderSnafu
                );
                Ok(lease.leader_value.as_bytes().into())
            } else {
                ElectionNoLeaderSnafu.fail()
            }
        }
    }

    async fn resign(&self) -> Result<()> {
        todo!()
    }

    fn subscribe_leader_change(&self) -> broadcast::Receiver<LeaderChangeMessage> {
        self.leader_watcher.subscribe()
    }
}

impl PgElection {
    /// Attempts to acquire leadership by executing a campaign. This function continuously checks
    /// if the current instance can become the leader by acquiring an advisory lock in the PostgreSQL database.
    ///
    /// The function operates in a loop, where it:
    ///
    /// 1. Waits for a predefined interval before attempting to acquire the lock again.
    /// 2. Executes the `CAMPAIGN` SQL query to try to acquire the advisory lock.
    /// 3. Checks the result of the query:
    ///    - If the lock is successfully acquired (result is true), it calls the `leader_action` method
    ///      to perform actions as the leader.
    ///    - If the lock is not acquired (result is false), it calls the `follower_action` method
    ///      to perform actions as a follower.
    async fn campaign_rounds(&self) -> Result<()> {
        let mut keep_alive_interval = tokio::time::interval(self.meta_lease_ttl / 2);
        keep_alive_interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

        self.maybe_init_client().await?;
        loop {
            let res = self
                .pg_client
                .read()
                .await
                .query(&self.sql_set.campaign, &[])
                .await?;
            let row = res.first().context(UnexpectedSnafu {
                err_msg: "Failed to get the result of acquiring advisory lock".to_string(),
            })?;
            let is_leader = row.try_get(0).map_err(|_| {
                UnexpectedSnafu {
                    err_msg: "Failed to get the result of get lock".to_string(),
                }
                .build()
            })?;
            if is_leader {
                self.leader_action().await?;
            } else {
                self.follower_action().await?;
            }
            let _ = keep_alive_interval.tick().await;
        }
    }

    /// Returns the lease of `key`, or `None` if the key does not exist.
    async fn get_value_with_lease(&self, key: &str) -> Result<Option<Lease>> {
        let key = key.as_bytes();
        self.maybe_init_client().await?;
        let res = self
            .pg_client
            .read()
            .await
            .query(&self.sql_set.get_value_with_lease, &[&key])
            .await?;

        if res.is_empty() {
            Ok(None)
        } else {
            // Safety: Checked if res is empty above.
            let current_time_str = res[0].try_get(1).unwrap_or_default();
            let current_time = match Timestamp::from_str(current_time_str, None) {
                Ok(ts) => ts,
                Err(_) => UnexpectedSnafu {
                    err_msg: format!("Invalid timestamp: {}", current_time_str),
                }
                .fail()?,
            };
            // Safety: Checked if res is empty above.
            let value_and_expire_time =
                String::from_utf8_lossy(res[0].try_get(0).unwrap_or_default());
            let (value, expire_time) = parse_value_and_expire_time(&value_and_expire_time)?;

            Ok(Some(Lease {
                leader_value: value,
                expire_time,
                current: current_time,
                origin: value_and_expire_time.to_string(),
            }))
        }
    }

    /// Returns all values and expire time with the given key prefix. Also returns the current time.
    ///
    /// The prefix must be non-empty. Since UTF-8 contains no `0xff` bytes,
    /// the end key is finite. Candidate roots include the `/`-terminated
    /// [`CANDIDATES_ROOT`].
    async fn get_value_with_lease_by_prefix(
        &self,
        key_prefix: &str,
    ) -> Result<(Vec<(String, Timestamp)>, Timestamp)> {
        let key_prefix = key_prefix.as_bytes();
        let range_end = util::get_prefix_end_key(key_prefix);
        self.maybe_init_client().await?;
        let res = self
            .pg_client
            .read()
            .await
            .query(
                &self.sql_set.get_value_with_lease_by_prefix,
                &[&key_prefix, &range_end],
            )
            .await?;

        let mut values_with_leases = vec![];
        let mut current = Timestamp::default();
        for row in res {
            let current_time_str = row.try_get(1).unwrap_or_default();
            current = match Timestamp::from_str(current_time_str, None) {
                Ok(ts) => ts,
                Err(_) => UnexpectedSnafu {
                    err_msg: format!("Invalid timestamp: {}", current_time_str),
                }
                .fail()?,
            };

            let value_and_expire_time = String::from_utf8_lossy(row.try_get(0).unwrap_or_default());
            let (value, expire_time) = parse_value_and_expire_time(&value_and_expire_time)?;

            values_with_leases.push((value, expire_time));
        }
        Ok((values_with_leases, current))
    }

    async fn update_value_with_lease(
        &self,
        key: &str,
        prev: &str,
        updated: &str,
        lease_ttl: Duration,
    ) -> Result<()> {
        let key = key.as_bytes();
        let prev = prev.as_bytes();
        self.maybe_init_client().await?;
        let lease_ttl_secs = lease_ttl.as_secs() as f64;
        let res = self
            .pg_client
            .read()
            .await
            .execute(
                &self.sql_set.update_value_with_lease,
                &[&key, &prev, &updated, &lease_ttl_secs],
            )
            .await?;

        ensure!(
            res == 1,
            UnexpectedSnafu {
                err_msg: format!("Failed to update key: {}", String::from_utf8_lossy(key)),
            }
        );

        Ok(())
    }

    /// Returns `true` if the insertion is successful
    async fn put_value_with_lease(
        &self,
        key: &str,
        value: &str,
        lease_ttl: Duration,
    ) -> Result<bool> {
        let key = key.as_bytes();
        let lease_ttl_secs = lease_ttl.as_secs() as f64;
        let params: Vec<&(dyn ToSql + Sync)> = vec![&key, &value, &lease_ttl_secs];
        self.maybe_init_client().await?;
        let res = self
            .pg_client
            .read()
            .await
            .query(&self.sql_set.put_value_with_lease, &params)
            .await?;
        Ok(res.is_empty())
    }

    /// Returns `true` if the deletion is successful.
    /// Caution: Should only delete the key if the lease is expired.
    async fn delete_value(&self, key: &str) -> Result<bool> {
        let key = key.as_bytes();
        self.maybe_init_client().await?;
        let res = self
            .pg_client
            .read()
            .await
            .query(&self.sql_set.delete_value, &[&key])
            .await?;

        Ok(res.len() == 1)
    }

    /// Handles the actions of a leader in the election process.
    ///
    /// This function performs the following checks and actions:
    ///
    /// - **Case 1**: If the current instance believes it is the leader from the previous term,
    ///   it attempts to renew the lease. It checks if the lease is still valid and either renews it
    ///   or steps down if it has expired.
    ///
    ///   - **Case 1.1**: If the instance is still the leader and the lease is valid, it renews the lease
    ///     by updating the value associated with the election key.
    ///   - **Case 1.2**: If the instance is still the leader but the lease has expired, it logs a warning
    ///     and steps down, initiating a new campaign for leadership.
    ///   - **Case 1.3**: If the instance is not the leader (which is a rare scenario), it logs a warning
    ///     indicating that it still holds the lock and steps down to re-initiate the campaign. This may
    ///     happen if the leader has failed to renew the lease and the session has expired, and recovery
    ///     after a period of time during which other leaders have been elected and stepped down.
    ///   - **Case 1.4**: If no lease information is found, it also steps down and re-initiates the campaign.
    ///
    /// - **Case 2**: If the current instance is not leader previously, it calls the `elected` method
    ///   as a newly elected leader.
    async fn leader_action(&self) -> Result<()> {
        let key = self.election_key();
        // Case 1. Reads the flag, not `is_leader()`: a leader past its local deadline still
        // holds the lock and renews or steps down by the lease below.
        if self.is_leader.load(Ordering::Acquire) {
            match self.get_value_with_lease(&key).await? {
                Some(lease) => {
                    match (
                        lease.leader_value == self.leader_value,
                        lease.expire_time > lease.current,
                    ) {
                        // Case 1.1
                        (true, true) => {
                            let sent_at = Instant::now();
                            self.update_value_with_lease(
                                &key,
                                &lease.origin,
                                &self.leader_value,
                                self.meta_lease_ttl,
                            )
                            .await?;
                            if !self.leader_deadline.record_lease_write(
                                sent_at,
                                self.meta_lease_ttl.as_secs(),
                                &self.is_leader,
                                || self.notify_elected(),
                            ) {
                                self.yield_after_late_lease_write().await?;
                            }
                        }
                        // Case 1.2
                        (true, false) => {
                            warn!("Leader lease expired, now stepping down.");
                            self.step_down().await?;
                        }
                        // Case 1.3
                        (false, _) => {
                            warn!(
                                "Leader lease not found, but still hold the lock. Now stepping down."
                            );
                            self.step_down().await?;
                        }
                    }
                }
                // Case 1.4
                None => {
                    warn!("Leader lease not found, but still hold the lock. Now stepping down.");
                    self.step_down().await?;
                }
            }
        // Case 2
        } else {
            self.elected().await?;
        }
        Ok(())
    }

    /// Handles the actions of a follower in the election process.
    ///
    /// This function performs the following checks and actions:
    ///
    /// - **Case 1**: If the current instance believes it is the leader from the previous term,
    ///   it steps down without deleting the key.
    /// - **Case 2**: If the current instance is not the leader but the lease has expired, it raises an error
    ///   to re-initiate the campaign. If the leader failed to renew the lease, its session will expire and the lock
    ///   will be released.
    /// - **Case 3**: If all checks pass, the function returns without performing any actions.
    async fn follower_action(&self) -> Result<()> {
        let key = self.election_key();
        // Case 1
        if self.is_leader.load(Ordering::Acquire) {
            self.notify_step_down();
        }
        let lease = self
            .get_value_with_lease(&key)
            .await?
            .context(ElectionNoLeaderSnafu)?;
        // Case 2
        ensure!(lease.expire_time > lease.current, ElectionNoLeaderSnafu);
        // Case 3
        Ok(())
    }

    /// Step down the leader. The leader should delete the key and notify the leader watcher.
    ///
    /// __DO NOT__ check if the deletion is successful, since the key may be deleted by others elected.
    ///
    /// ## Caution:
    /// Should only step down while holding the advisory lock.
    async fn step_down(&self) -> Result<()> {
        // Stop acting as the leader before another node can take over.
        self.notify_step_down();
        self.delete_value(&self.election_key()).await?;
        self.maybe_init_client().await?;
        self.pg_client
            .read()
            .await
            .query(&self.sql_set.step_down, &[])
            .await?;
        Ok(())
    }

    /// Steps down without deleting the key, for a node that still considers itself the
    /// leader but does not hold the lock or let its lease pass the local deadline.
    fn notify_step_down(&self) {
        let key = self.election_key().into_bytes();
        let leader_key = RdsLeaderKey {
            name: self.leader_value.clone().into_bytes(),
            key: key.clone(),
            ..Default::default()
        };
        send_leader_change_and_set_flags(
            &self.is_leader,
            &self.leader_infancy,
            &self.leader_watcher,
            LeaderChangeMessage::StepDown(Arc::new(leader_key)),
        );
    }

    /// Elected as leader. The leader should put the key and notify the leader watcher.
    /// Caution: Should only elected while holding the advisory lock.
    async fn elected(&self) -> Result<()> {
        let key = self.election_key();
        // The lock is released as soon as the previous leader's session ends, which can be
        // before its lease expires and while it still acts as the leader.
        if let Some(lease) = self.get_value_with_lease(&key).await?
            && lease.leader_value != self.leader_value
            && lease.expire_time > lease.current
        {
            info!(
                "Acquired the election lock, waiting for the lease of {} to expire at {:?}",
                lease.leader_value, lease.expire_time
            );
            return Ok(());
        }
        self.delete_value(&key).await?;
        let sent_at = Instant::now();
        self.put_value_with_lease(&key, &self.leader_value, self.meta_lease_ttl)
            .await?;
        if !self.leader_deadline.record_lease_write(
            sent_at,
            self.meta_lease_ttl.as_secs(),
            &self.is_leader,
            || self.notify_elected(),
        ) {
            self.yield_after_late_lease_write().await?;
        }
        Ok(())
    }

    /// Gives up the lock after a lease write finished past its deadline, so another
    /// candidate can take over, and stays out of the campaign meanwhile.
    ///
    /// Deleting the key is safe: holding the lock, the lease is our own, and its deadline
    /// has passed, so we do not act on it. Closing the session releases the lock even if
    /// the step-down failed, and keeps the server from ending an idle session during the
    /// back-off.
    async fn yield_after_late_lease_write(&self) -> Result<()> {
        let stepped_down = self.step_down().await;
        self.pg_client.write().await.close_session();
        tokio::time::sleep(late_lease_write_backoff(self.meta_lease_ttl)).await;
        self.maybe_init_client().await?;
        stepped_down
    }

    fn notify_elected(&self) {
        let leader_key = RdsLeaderKey {
            name: self.leader_value.clone().into_bytes(),
            key: self.election_key().into_bytes(),
            ..Default::default()
        };
        send_leader_change_and_set_flags(
            &self.is_leader,
            &self.leader_infancy,
            &self.leader_watcher,
            LeaderChangeMessage::Elected(Arc::new(leader_key)),
        );
    }
}

#[cfg(test)]
mod tests {
    use std::{assert_matches, env};

    use deadpool_postgres::{Config, Runtime};
    use tokio_postgres::NoTls;

    use super::*;
    use crate::{error, maybe_skip_postgres_integration_test};

    async fn create_postgres_client(
        table_name: Option<&str>,
        execution_timeout: Duration,
        idle_session_timeout: Duration,
        statement_timeout: Duration,
    ) -> Result<ElectionPgClient> {
        let endpoint = env::var("GT_POSTGRES_ENDPOINTS").unwrap_or_default();
        if endpoint.is_empty() {
            return UnexpectedSnafu {
                err_msg: "Postgres endpoint is empty".to_string(),
            }
            .fail();
        }
        let mut cfg = Config::new();
        cfg.url = Some(endpoint);
        let pool = cfg.create_pool(Some(Runtime::Tokio1), NoTls).unwrap();
        let mut pg_client = ElectionPgClient::new(
            pool,
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .unwrap();
        pg_client.maybe_init_client().await?;
        if let Some(table_name) = table_name {
            let create_table_sql = format!(
                "CREATE TABLE IF NOT EXISTS \"{}\"(k bytea PRIMARY KEY, v bytea);",
                table_name
            );
            pg_client.execute(&create_table_sql, &[]).await?;
        }
        Ok(pg_client)
    }

    async fn drop_table(pg_election: &PgElection, table_name: &str) {
        let sql = format!("DROP TABLE IF EXISTS \"{}\";", table_name);
        pg_election
            .pg_client
            .read()
            .await
            .execute(&sql, &[])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_postgres_crud() {
        maybe_skip_postgres_integration_test!();
        let key = "test_key".to_string();
        let value = "test_value".to_string();

        let uuid = uuid::Uuid::new_v4().to_string();
        let table_name = "test_postgres_crud_greptime_metakv";
        let candidate_lease_ttl = Duration::from_secs(10);
        let execution_timeout = Duration::from_secs(10);
        let statement_timeout = Duration::from_secs(10);
        let meta_lease_ttl = Duration::from_secs(2);
        let idle_session_timeout = Duration::from_secs(0);
        let client = create_postgres_client(
            Some(table_name),
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .await
        .unwrap();

        let (tx, _) = broadcast::channel(100);
        let pg_election = PgElection {
            leader_value: "test_leader".to_string(),
            pg_client: RwLock::new(client),
            is_leader: AtomicBool::new(false),
            leader_deadline: LeaderDeadline::new(),
            leader_infancy: AtomicBool::new(true),
            leader_watcher: tx,
            store_key_prefix: uuid,
            candidate_lease_ttl,
            meta_lease_ttl,
            sql_set: ElectionSqlFactory::new(28319, None, table_name).build(),
        };

        let res = pg_election
            .put_value_with_lease(&key, &value, candidate_lease_ttl)
            .await
            .unwrap();
        assert!(res);

        let lease = pg_election
            .get_value_with_lease(&key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lease.leader_value, value);

        pg_election
            .update_value_with_lease(&key, &lease.origin, &value, pg_election.meta_lease_ttl)
            .await
            .unwrap();

        let res = pg_election.delete_value(&key).await.unwrap();
        assert!(res);

        let res = pg_election.get_value_with_lease(&key).await.unwrap();
        assert!(res.is_none());

        for i in 0..10 {
            let key = format!("test_key_{}", i);
            let value = format!("test_value_{}", i);
            pg_election
                .put_value_with_lease(&key, &value, candidate_lease_ttl)
                .await
                .unwrap();
        }

        // The old `LIKE 'test_key%'` predicate also matched this key.
        let res = pg_election
            .put_value_with_lease("test-key_0", &value, candidate_lease_ttl)
            .await
            .unwrap();
        assert!(res);

        let key_prefix = "test_key".to_string();
        let (res, _) = pg_election
            .get_value_with_lease_by_prefix(&key_prefix)
            .await
            .unwrap();
        assert_eq!(res.len(), 10);

        for i in 0..10 {
            let key = format!("test_key_{}", i);
            let res = pg_election.delete_value(&key).await.unwrap();
            assert!(res);
        }

        let (res, current) = pg_election
            .get_value_with_lease_by_prefix(&key_prefix)
            .await
            .unwrap();
        assert!(res.is_empty());
        assert!(current == Timestamp::default());

        drop_table(&pg_election, table_name).await;
    }

    async fn candidate(
        leader_value: String,
        candidate_lease_ttl: Duration,
        store_key_prefix: String,
        table_name: String,
    ) {
        let execution_timeout = Duration::from_secs(10);
        let statement_timeout = Duration::from_secs(10);
        let meta_lease_ttl = Duration::from_secs(2);
        let idle_session_timeout = Duration::from_secs(0);
        let client = create_postgres_client(
            None,
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .await
        .unwrap();

        let (tx, _) = broadcast::channel(100);
        let pg_election = PgElection {
            leader_value,
            pg_client: RwLock::new(client),
            is_leader: AtomicBool::new(false),
            leader_deadline: LeaderDeadline::new(),
            leader_infancy: AtomicBool::new(true),
            leader_watcher: tx,
            store_key_prefix,
            candidate_lease_ttl,
            meta_lease_ttl,
            sql_set: ElectionSqlFactory::new(28319, None, &table_name).build(),
        };

        let node_info = MetasrvNodeInfo {
            addr: "test_addr".to_string(),
            version: "test_version".to_string(),
            git_commit: "test_git_commit".to_string(),
            start_time_ms: 0,
            total_cpu_millicores: 0,
            total_memory_bytes: 0,
            cpu_usage_millicores: 0,
            memory_usage_bytes: 0,
            hostname: "test_hostname".to_string(),
        };
        pg_election.register_candidate(&node_info).await.unwrap();
    }

    #[tokio::test]
    async fn test_candidate_registration() {
        maybe_skip_postgres_integration_test!();
        let leader_value_prefix = "test_leader".to_string();
        let uuid = uuid::Uuid::new_v4().to_string();
        let table_name = "test_candidate_registration_greptime_metakv";
        let mut handles = vec![];
        let candidate_lease_ttl = Duration::from_secs(5);
        let execution_timeout = Duration::from_secs(10);
        let statement_timeout = Duration::from_secs(10);
        let meta_lease_ttl = Duration::from_secs(2);
        let idle_session_timeout = Duration::from_secs(0);
        let client = create_postgres_client(
            Some(table_name),
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .await
        .unwrap();

        for i in 0..10 {
            let leader_value = format!("{}{}", leader_value_prefix, i);
            let handle = tokio::spawn(candidate(
                leader_value,
                candidate_lease_ttl,
                uuid.clone(),
                table_name.to_string(),
            ));
            handles.push(handle);
        }
        // Wait for candidates to register themselves and renew their leases at least once.
        tokio::time::sleep(Duration::from_secs(3)).await;

        let (tx, _) = broadcast::channel(100);
        let leader_value = "test_leader".to_string();
        let pg_election = PgElection {
            leader_value,
            pg_client: RwLock::new(client),
            is_leader: AtomicBool::new(false),
            leader_deadline: LeaderDeadline::new(),
            leader_infancy: AtomicBool::new(true),
            leader_watcher: tx,
            store_key_prefix: uuid.clone(),
            candidate_lease_ttl,
            meta_lease_ttl,
            sql_set: ElectionSqlFactory::new(28319, None, table_name).build(),
        };

        let candidates = pg_election.all_candidates().await.unwrap();
        assert_eq!(candidates.len(), 10);

        for handle in handles {
            handle.abort();
        }

        // Wait for the candidate leases to expire.
        tokio::time::sleep(Duration::from_secs(5)).await;
        let candidates = pg_election.all_candidates().await.unwrap();
        assert!(candidates.is_empty());

        // Garbage collection
        for i in 0..10 {
            let key = format!("{}{}{}{}", uuid, CANDIDATES_ROOT, leader_value_prefix, i);
            let res = pg_election.delete_value(&key).await.unwrap();
            assert!(res);
        }

        drop_table(&pg_election, table_name).await;
    }

    #[tokio::test]
    async fn test_elected_and_step_down() {
        maybe_skip_postgres_integration_test!();
        let leader_value = "test_leader".to_string();
        let uuid = uuid::Uuid::new_v4().to_string();
        let table_name = "test_elected_and_step_down_greptime_metakv";
        let candidate_lease_ttl = Duration::from_secs(5);
        let execution_timeout = Duration::from_secs(10);
        let statement_timeout = Duration::from_secs(10);
        let meta_lease_ttl = Duration::from_secs(2);
        let idle_session_timeout = Duration::from_secs(0);
        let client = create_postgres_client(
            Some(table_name),
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .await
        .unwrap();

        let (tx, mut rx) = broadcast::channel(100);
        let leader_pg_election = PgElection {
            leader_value: leader_value.clone(),
            pg_client: RwLock::new(client),
            is_leader: AtomicBool::new(false),
            leader_deadline: LeaderDeadline::new(),
            leader_infancy: AtomicBool::new(true),
            leader_watcher: tx,
            store_key_prefix: uuid,
            candidate_lease_ttl,
            meta_lease_ttl,
            sql_set: ElectionSqlFactory::new(28320, None, table_name).build(),
        };

        leader_pg_election.elected().await.unwrap();
        let lease = leader_pg_election
            .get_value_with_lease(&leader_pg_election.election_key())
            .await
            .unwrap()
            .unwrap();
        assert!(lease.leader_value == leader_value);
        assert!(lease.expire_time > lease.current);
        assert!(leader_pg_election.is_leader());

        match rx.recv().await {
            Ok(LeaderChangeMessage::Elected(key)) => {
                assert_eq!(String::from_utf8_lossy(key.name()), leader_value);
                assert_eq!(
                    String::from_utf8_lossy(key.key()),
                    leader_pg_election.election_key()
                );
                assert_eq!(key.lease_id(), i64::default());
                assert_eq!(key.revision(), i64::default());
            }
            _ => panic!("Expected LeaderChangeMessage::Elected"),
        }

        leader_pg_election.notify_step_down();
        let lease = leader_pg_election
            .get_value_with_lease(&leader_pg_election.election_key())
            .await
            .unwrap()
            .unwrap();
        assert!(lease.leader_value == leader_value);
        assert!(!leader_pg_election.is_leader());

        match rx.recv().await {
            Ok(LeaderChangeMessage::StepDown(key)) => {
                assert_eq!(String::from_utf8_lossy(key.name()), leader_value);
                assert_eq!(
                    String::from_utf8_lossy(key.key()),
                    leader_pg_election.election_key()
                );
                assert_eq!(key.lease_id(), i64::default());
                assert_eq!(key.revision(), i64::default());
            }
            _ => panic!("Expected LeaderChangeMessage::StepDown"),
        }

        leader_pg_election.elected().await.unwrap();
        let lease = leader_pg_election
            .get_value_with_lease(&leader_pg_election.election_key())
            .await
            .unwrap()
            .unwrap();
        assert!(lease.leader_value == leader_value);
        assert!(lease.expire_time > lease.current);
        assert!(leader_pg_election.is_leader());

        match rx.recv().await {
            Ok(LeaderChangeMessage::Elected(key)) => {
                assert_eq!(String::from_utf8_lossy(key.name()), leader_value);
                assert_eq!(
                    String::from_utf8_lossy(key.key()),
                    leader_pg_election.election_key()
                );
                assert_eq!(key.lease_id(), i64::default());
                assert_eq!(key.revision(), i64::default());
            }
            _ => panic!("Expected LeaderChangeMessage::Elected"),
        }

        leader_pg_election.step_down().await.unwrap();
        let res = leader_pg_election
            .get_value_with_lease(&leader_pg_election.election_key())
            .await
            .unwrap();
        assert!(res.is_none());
        assert!(!leader_pg_election.is_leader());

        match rx.recv().await {
            Ok(LeaderChangeMessage::StepDown(key)) => {
                assert_eq!(String::from_utf8_lossy(key.name()), leader_value);
                assert_eq!(
                    String::from_utf8_lossy(key.key()),
                    leader_pg_election.election_key()
                );
                assert_eq!(key.lease_id(), i64::default());
                assert_eq!(key.revision(), i64::default());
            }
            _ => panic!("Expected LeaderChangeMessage::StepDown"),
        }

        drop_table(&leader_pg_election, table_name).await;
    }

    #[tokio::test]
    async fn test_leader_action() {
        maybe_skip_postgres_integration_test!();
        let leader_value = "test_leader".to_string();
        let uuid = uuid::Uuid::new_v4().to_string();
        let table_name = "test_leader_action_greptime_metakv";
        let candidate_lease_ttl = Duration::from_secs(5);
        let execution_timeout = Duration::from_secs(10);
        let statement_timeout = Duration::from_secs(10);
        let meta_lease_ttl = Duration::from_secs(2);
        let idle_session_timeout = Duration::from_secs(0);
        let client = create_postgres_client(
            Some(table_name),
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .await
        .unwrap();

        let (tx, mut rx) = broadcast::channel(100);
        let leader_pg_election = PgElection {
            leader_value: leader_value.clone(),
            pg_client: RwLock::new(client),
            is_leader: AtomicBool::new(false),
            leader_deadline: LeaderDeadline::new(),
            leader_infancy: AtomicBool::new(true),
            leader_watcher: tx,
            store_key_prefix: uuid,
            candidate_lease_ttl,
            meta_lease_ttl,
            sql_set: ElectionSqlFactory::new(28321, None, table_name).build(),
        };

        // Step 1: No leader exists, campaign and elected.
        let res = leader_pg_election
            .pg_client
            .read()
            .await
            .query(&leader_pg_election.sql_set.campaign, &[])
            .await
            .unwrap();
        let res: bool = res[0].get(0);
        assert!(res);
        leader_pg_election.leader_action().await.unwrap();
        let lease = leader_pg_election
            .get_value_with_lease(&leader_pg_election.election_key())
            .await
            .unwrap()
            .unwrap();
        assert!(lease.leader_value == leader_value);
        assert!(lease.expire_time > lease.current);
        assert!(leader_pg_election.is_leader());

        match rx.recv().await {
            Ok(LeaderChangeMessage::Elected(key)) => {
                assert_eq!(String::from_utf8_lossy(key.name()), leader_value);
                assert_eq!(
                    String::from_utf8_lossy(key.key()),
                    leader_pg_election.election_key()
                );
                assert_eq!(key.lease_id(), i64::default());
                assert_eq!(key.revision(), i64::default());
            }
            _ => panic!("Expected LeaderChangeMessage::Elected"),
        }

        // Lease timestamps have millisecond precision. Wait for the database
        // clock to advance before checking that renewal extends the lease.
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let current = leader_pg_election
                    .get_value_with_lease(&leader_pg_election.election_key())
                    .await
                    .unwrap()
                    .unwrap();
                if current.current > lease.current {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();

        // Step 2: As a leader, renew the lease.
        let res = leader_pg_election
            .pg_client
            .read()
            .await
            .query(&leader_pg_election.sql_set.campaign, &[])
            .await
            .unwrap();
        let res: bool = res[0].get(0);
        assert!(res);
        leader_pg_election.leader_action().await.unwrap();
        let new_lease = leader_pg_election
            .get_value_with_lease(&leader_pg_election.election_key())
            .await
            .unwrap()
            .unwrap();
        assert!(new_lease.leader_value == leader_value);
        assert!(
            new_lease.expire_time > new_lease.current && new_lease.expire_time > lease.expire_time
        );
        assert!(leader_pg_election.is_leader());

        // Step 3: Something wrong, the leader lease expired.
        tokio::time::sleep(Duration::from_secs(2)).await;

        let res = leader_pg_election
            .pg_client
            .read()
            .await
            .query(&leader_pg_election.sql_set.campaign, &[])
            .await
            .unwrap();
        let res: bool = res[0].get(0);
        assert!(res);
        leader_pg_election.leader_action().await.unwrap();
        let res = leader_pg_election
            .get_value_with_lease(&leader_pg_election.election_key())
            .await
            .unwrap();
        assert!(res.is_none());

        match rx.recv().await {
            Ok(LeaderChangeMessage::StepDown(key)) => {
                assert_eq!(String::from_utf8_lossy(key.name()), leader_value);
                assert_eq!(
                    String::from_utf8_lossy(key.key()),
                    leader_pg_election.election_key()
                );
                assert_eq!(key.lease_id(), i64::default());
                assert_eq!(key.revision(), i64::default());
            }
            _ => panic!("Expected LeaderChangeMessage::StepDown"),
        }

        // Step 4: Re-campaign and elected.
        let res = leader_pg_election
            .pg_client
            .read()
            .await
            .query(&leader_pg_election.sql_set.campaign, &[])
            .await
            .unwrap();
        let res: bool = res[0].get(0);
        assert!(res);
        leader_pg_election.leader_action().await.unwrap();
        let lease = leader_pg_election
            .get_value_with_lease(&leader_pg_election.election_key())
            .await
            .unwrap()
            .unwrap();
        assert!(lease.leader_value == leader_value);
        assert!(lease.expire_time > lease.current);
        assert!(leader_pg_election.is_leader());

        match rx.recv().await {
            Ok(LeaderChangeMessage::Elected(key)) => {
                assert_eq!(String::from_utf8_lossy(key.name()), leader_value);
                assert_eq!(
                    String::from_utf8_lossy(key.key()),
                    leader_pg_election.election_key()
                );
                assert_eq!(key.lease_id(), i64::default());
                assert_eq!(key.revision(), i64::default());
            }
            _ => panic!("Expected LeaderChangeMessage::Elected"),
        }

        // Step 5: Something wrong, the leader key is deleted by other followers.
        leader_pg_election
            .delete_value(&leader_pg_election.election_key())
            .await
            .unwrap();
        leader_pg_election.leader_action().await.unwrap();
        let res = leader_pg_election
            .get_value_with_lease(&leader_pg_election.election_key())
            .await
            .unwrap();
        assert!(res.is_none());
        assert!(!leader_pg_election.is_leader());

        match rx.recv().await {
            Ok(LeaderChangeMessage::StepDown(key)) => {
                assert_eq!(String::from_utf8_lossy(key.name()), leader_value);
                assert_eq!(
                    String::from_utf8_lossy(key.key()),
                    leader_pg_election.election_key()
                );
                assert_eq!(key.lease_id(), i64::default());
                assert_eq!(key.revision(), i64::default());
            }
            _ => panic!("Expected LeaderChangeMessage::StepDown"),
        }

        // Step 6: Re-campaign and elected.
        let res = leader_pg_election
            .pg_client
            .read()
            .await
            .query(&leader_pg_election.sql_set.campaign, &[])
            .await
            .unwrap();
        let res: bool = res[0].get(0);
        assert!(res);
        leader_pg_election.leader_action().await.unwrap();
        let lease = leader_pg_election
            .get_value_with_lease(&leader_pg_election.election_key())
            .await
            .unwrap()
            .unwrap();
        assert!(lease.leader_value == leader_value);
        assert!(lease.expire_time > lease.current);
        assert!(leader_pg_election.is_leader());

        match rx.recv().await {
            Ok(LeaderChangeMessage::Elected(key)) => {
                assert_eq!(String::from_utf8_lossy(key.name()), leader_value);
                assert_eq!(
                    String::from_utf8_lossy(key.key()),
                    leader_pg_election.election_key()
                );
                assert_eq!(key.lease_id(), i64::default());
                assert_eq!(key.revision(), i64::default());
            }
            _ => panic!("Expected LeaderChangeMessage::Elected"),
        }

        // Step 7: Something wrong, the leader key changed by others.
        let res = leader_pg_election
            .pg_client
            .read()
            .await
            .query(&leader_pg_election.sql_set.campaign, &[])
            .await
            .unwrap();
        let res: bool = res[0].get(0);
        assert!(res);
        leader_pg_election
            .delete_value(&leader_pg_election.election_key())
            .await
            .unwrap();
        leader_pg_election
            .put_value_with_lease(
                &leader_pg_election.election_key(),
                "test",
                Duration::from_secs(10),
            )
            .await
            .unwrap();
        leader_pg_election.leader_action().await.unwrap();
        let res = leader_pg_election
            .get_value_with_lease(&leader_pg_election.election_key())
            .await
            .unwrap();
        assert!(res.is_none());
        assert!(!leader_pg_election.is_leader());

        match rx.recv().await {
            Ok(LeaderChangeMessage::StepDown(key)) => {
                assert_eq!(String::from_utf8_lossy(key.name()), leader_value);
                assert_eq!(
                    String::from_utf8_lossy(key.key()),
                    leader_pg_election.election_key()
                );
                assert_eq!(key.lease_id(), i64::default());
                assert_eq!(key.revision(), i64::default());
            }
            _ => panic!("Expected LeaderChangeMessage::StepDown"),
        }

        // Clean up
        leader_pg_election
            .pg_client
            .read()
            .await
            .query(&leader_pg_election.sql_set.step_down, &[])
            .await
            .unwrap();

        drop_table(&leader_pg_election, table_name).await;
    }

    #[tokio::test]
    async fn test_step_down_releases_reentrant_lock() {
        maybe_skip_postgres_integration_test!();
        let table_name = "test_step_down_reentrant_lock_greptime_metakv";
        let store_key_prefix = uuid::Uuid::new_v4().to_string();
        let lock_id = 28323;
        let other_lock_id = 28324;
        let candidate_lease_ttl = Duration::from_secs(10);
        let meta_lease_ttl = Duration::from_secs(10);
        let execution_timeout = Duration::from_secs(10);
        // Keep both sessions alive so idle timeout cannot hide a leaked lock.
        let idle_session_timeout = Duration::ZERO;
        let statement_timeout = Duration::from_secs(10);
        let mut elections = Vec::new();
        for leader_value in ["leader", "follower"] {
            let client = create_postgres_client(
                Some(table_name),
                execution_timeout,
                idle_session_timeout,
                statement_timeout,
            )
            .await
            .unwrap();
            let (tx, _) = broadcast::channel(100);
            elections.push(PgElection {
                leader_value: leader_value.to_string(),
                pg_client: RwLock::new(client),
                is_leader: AtomicBool::new(false),
                leader_deadline: LeaderDeadline::new(),
                leader_infancy: AtomicBool::new(false),
                leader_watcher: tx,
                store_key_prefix: store_key_prefix.clone(),
                candidate_lease_ttl,
                meta_lease_ttl,
                sql_set: ElectionSqlFactory::new(lock_id, None, table_name).build(),
            });
        }
        let leader = &elections[0];
        let follower = &elections[1];
        let mut leader_changes = leader.subscribe_leader_change();
        let other_lock_sql = format!("SELECT pg_try_advisory_lock({other_lock_id})");
        let other_unlock_sql = format!("SELECT pg_advisory_unlock({other_lock_id})");
        let leader_pid: i32 = leader
            .pg_client
            .read()
            .await
            .query("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()[0]
            .get(0);

        for acquisitions in [1, 3, 1000] {
            // Repeat the same acquisition performed on every campaign iteration.
            for _ in 0..acquisitions {
                let rows = leader
                    .pg_client
                    .read()
                    .await
                    .query(&leader.sql_set.campaign, &[])
                    .await
                    .unwrap();
                assert!(rows[0].get::<_, bool>(0));
            }
            leader.leader_action().await.unwrap();
            assert_matches!(
                leader_changes.try_recv().unwrap(),
                LeaderChangeMessage::Elected(_)
            );
            let rows = follower
                .pg_client
                .read()
                .await
                .query(&follower.sql_set.campaign, &[])
                .await
                .unwrap();
            assert!(!rows[0].get::<_, bool>(0));
            follower.follower_action().await.unwrap();

            // An unrelated lock in another session must survive the demotion.
            let rows = follower
                .pg_client
                .read()
                .await
                .query(&other_lock_sql, &[])
                .await
                .unwrap();
            assert!(rows[0].get::<_, bool>(0));

            // Expire the lease explicitly instead of relying on scheduling delays.
            let key = leader.election_key();
            let lease = leader.get_value_with_lease(&key).await.unwrap().unwrap();
            leader
                .update_value_with_lease(&key, &lease.origin, &leader.leader_value, Duration::ZERO)
                .await
                .unwrap();
            leader.leader_action().await.unwrap();
            assert!(!leader.is_leader());
            assert!(leader.get_value_with_lease(&key).await.unwrap().is_none());
            assert_matches!(
                leader_changes.try_recv().unwrap(),
                LeaderChangeMessage::StepDown(_)
            );
            assert!(leader_changes.try_recv().is_err());
            let current_pid: i32 = leader
                .pg_client
                .read()
                .await
                .query("SELECT pg_backend_pid()", &[])
                .await
                .unwrap()[0]
                .get(0);
            assert_eq!(leader_pid, current_pid);

            let rows = leader
                .pg_client
                .read()
                .await
                .query(&other_lock_sql, &[])
                .await
                .unwrap();
            assert!(!rows[0].get::<_, bool>(0));
            let rows = follower
                .pg_client
                .read()
                .await
                .query(&follower.sql_set.campaign, &[])
                .await
                .unwrap();
            assert!(
                rows[0].get::<_, bool>(0),
                "lock still held after {acquisitions} acquisitions"
            );
            let rows = follower
                .pg_client
                .read()
                .await
                .query(&other_unlock_sql, &[])
                .await
                .unwrap();
            assert!(rows[0].get::<_, bool>(0));
            follower.leader_action().await.unwrap();
            assert!(follower.is_leader());
            let lease = follower.get_value_with_lease(&key).await.unwrap().unwrap();
            assert_eq!(follower.leader_value, lease.leader_value);
            follower.step_down().await.unwrap();
        }
        drop_table(leader, table_name).await;
    }

    #[tokio::test]
    async fn test_follower_action() {
        maybe_skip_postgres_integration_test!();
        common_telemetry::init_default_ut_logging();
        let uuid = uuid::Uuid::new_v4().to_string();
        let table_name = "test_follower_action_greptime_metakv";

        let candidate_lease_ttl = Duration::from_secs(5);
        let execution_timeout = Duration::from_secs(10);
        let statement_timeout = Duration::from_secs(10);
        let meta_lease_ttl = Duration::from_secs(2);
        let idle_session_timeout = Duration::from_secs(0);
        let follower_client = create_postgres_client(
            Some(table_name),
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .await
        .unwrap();
        let (tx, mut rx) = broadcast::channel(100);
        let follower_pg_election = PgElection {
            leader_value: "test_follower".to_string(),
            pg_client: RwLock::new(follower_client),
            is_leader: AtomicBool::new(false),
            leader_deadline: LeaderDeadline::new(),
            leader_infancy: AtomicBool::new(true),
            leader_watcher: tx,
            store_key_prefix: uuid.clone(),
            candidate_lease_ttl,
            meta_lease_ttl,
            sql_set: ElectionSqlFactory::new(28322, None, table_name).build(),
        };

        let leader_client = create_postgres_client(
            Some(table_name),
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .await
        .unwrap();
        let (tx, _) = broadcast::channel(100);
        let leader_pg_election = PgElection {
            leader_value: "test_leader".to_string(),
            pg_client: RwLock::new(leader_client),
            is_leader: AtomicBool::new(false),
            leader_deadline: LeaderDeadline::new(),
            leader_infancy: AtomicBool::new(true),
            leader_watcher: tx,
            store_key_prefix: uuid,
            candidate_lease_ttl,
            meta_lease_ttl,
            sql_set: ElectionSqlFactory::new(28322, None, table_name).build(),
        };

        leader_pg_election
            .pg_client
            .read()
            .await
            .query(&leader_pg_election.sql_set.campaign, &[])
            .await
            .unwrap();
        leader_pg_election.elected().await.unwrap();

        // Step 1: As a follower, the leader exists and the lease is not expired.
        follower_pg_election.follower_action().await.unwrap();

        // Step 2: As a follower, the leader exists but the lease expired.
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(follower_pg_election.follower_action().await.is_err());

        // Step 3: As a follower, the leader does not exist.
        leader_pg_election
            .delete_value(&leader_pg_election.election_key())
            .await
            .unwrap();
        assert!(follower_pg_election.follower_action().await.is_err());

        // Step 4: Follower thinks it's the leader but failed to acquire the lock.
        follower_pg_election
            .is_leader
            .store(true, Ordering::Relaxed);
        assert!(follower_pg_election.follower_action().await.is_err());

        match rx.recv().await {
            Ok(LeaderChangeMessage::StepDown(key)) => {
                assert_eq!(String::from_utf8_lossy(key.name()), "test_follower");
                assert_eq!(
                    String::from_utf8_lossy(key.key()),
                    follower_pg_election.election_key()
                );
                assert_eq!(key.lease_id(), i64::default());
                assert_eq!(key.revision(), i64::default());
            }
            _ => panic!("Expected LeaderChangeMessage::StepDown"),
        }

        // Clean up
        leader_pg_election
            .pg_client
            .read()
            .await
            .query(&leader_pg_election.sql_set.step_down, &[])
            .await
            .unwrap();

        drop_table(&follower_pg_election, table_name).await;
    }

    #[tokio::test]
    async fn test_reset_campaign() {
        maybe_skip_postgres_integration_test!();
        let leader_value = "test_leader".to_string();
        let uuid = uuid::Uuid::new_v4().to_string();
        let table_name = "test_reset_campaign_greptime_metakv";
        let candidate_lease_ttl = Duration::from_secs(5);
        let execution_timeout = Duration::from_secs(10);
        let statement_timeout = Duration::from_secs(10);
        let meta_lease_ttl = Duration::from_secs(2);
        let idle_session_timeout = Duration::from_secs(0);
        let client = create_postgres_client(
            Some(table_name),
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .await
        .unwrap();

        let (tx, _) = broadcast::channel(100);
        let leader_pg_election = PgElection {
            leader_value,
            pg_client: RwLock::new(client),
            is_leader: AtomicBool::new(false),
            leader_deadline: LeaderDeadline::new(),
            leader_infancy: AtomicBool::new(true),
            leader_watcher: tx,
            store_key_prefix: uuid,
            candidate_lease_ttl,
            meta_lease_ttl,
            sql_set: ElectionSqlFactory::new(28325, None, table_name).build(),
        };
        let follower_client = create_postgres_client(
            None,
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .await
        .unwrap();
        for _ in 0..3 {
            let rows = leader_pg_election
                .pg_client
                .read()
                .await
                .query(&leader_pg_election.sql_set.campaign, &[])
                .await
                .unwrap();
            assert!(rows[0].get::<_, bool>(0));
        }
        leader_pg_election.is_leader.store(true, Ordering::Relaxed);
        leader_pg_election.reset_campaign().await;
        assert!(!leader_pg_election.is_leader());
        // Closing the old session is asynchronous. Wait until its locks are released.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let rows = follower_client
                    .query(&leader_pg_election.sql_set.campaign, &[])
                    .await
                    .unwrap();
                if rows[0].get::<_, bool>(0) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        follower_client
            .query(&leader_pg_election.sql_set.step_down, &[])
            .await
            .unwrap();
        drop_table(&leader_pg_election, table_name).await;
    }

    #[tokio::test]
    async fn test_idle_session_timeout() {
        maybe_skip_postgres_integration_test!();
        common_telemetry::init_default_ut_logging();
        let execution_timeout = Duration::from_secs(10);
        let statement_timeout = Duration::from_secs(10);
        let idle_session_timeout = Duration::from_secs(1);
        let mut client = create_postgres_client(
            None,
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(1100)).await;
        // Wait for the idle session timeout.
        let err = client.query("SELECT 1", &[]).await.unwrap_err();
        assert_matches!(err, error::Error::PostgresExecution { .. });
        let error::Error::PostgresExecution { error, .. } = err else {
            panic!("Expected PostgresExecution error");
        };
        assert!(error.is_closed());
        // Reset the client and try again.
        client.reset_client().await.unwrap();
        let _ = client.query("SELECT 1", &[]).await.unwrap();
    }

    #[test]
    fn test_election_sql_with_schema() {
        let f = ElectionSqlFactory::new(42, Some("test_schema"), "greptime_metakv");
        let s = f.build();
        assert!(s.campaign.contains("pg_try_advisory_lock"));
        assert!(
            s.put_value_with_lease
                .contains("\"test_schema\".\"greptime_metakv\"")
        );
        assert!(
            s.update_value_with_lease
                .contains("\"test_schema\".\"greptime_metakv\"")
        );
        assert!(
            s.get_value_with_lease
                .contains("\"test_schema\".\"greptime_metakv\"")
        );
        assert!(
            s.get_value_with_lease_by_prefix
                .contains("\"test_schema\".\"greptime_metakv\"")
        );
        assert!(
            s.delete_value
                .contains("\"test_schema\".\"greptime_metakv\"")
        );
    }

    #[tokio::test]
    async fn test_leader_steps_down_at_local_deadline() {
        maybe_skip_postgres_integration_test!();
        let leader_value = "test_leader".to_string();
        let table_name = "test_leader_local_deadline_greptime_metakv";
        let meta_lease_ttl = Duration::from_secs(2);
        let candidate_lease_ttl = Duration::from_secs(10);
        let execution_timeout = Duration::from_secs(10);
        let idle_session_timeout = Duration::ZERO;
        let statement_timeout = Duration::from_secs(10);
        let client = create_postgres_client(
            Some(table_name),
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .await
        .unwrap();
        let (tx, mut rx) = broadcast::channel(100);
        let election = PgElection {
            leader_value: leader_value.clone(),
            pg_client: RwLock::new(client),
            is_leader: AtomicBool::new(false),
            leader_deadline: LeaderDeadline::new(),
            leader_infancy: AtomicBool::new(true),
            leader_watcher: tx,
            store_key_prefix: uuid::Uuid::new_v4().to_string(),
            candidate_lease_ttl,
            meta_lease_ttl,
            sql_set: ElectionSqlFactory::new(28326, None, table_name).build(),
        };

        let res = election
            .pg_client
            .read()
            .await
            .query(&election.sql_set.campaign, &[])
            .await
            .unwrap();
        assert!(res[0].get::<_, bool>(0));
        election.leader_action().await.unwrap();
        assert!(election.is_leader());
        assert_matches!(rx.recv().await, Ok(LeaderChangeMessage::Elected(_)));

        // A renewal moves the deadline past the one set at election.
        tokio::time::sleep(Duration::from_secs(1)).await;
        election.leader_action().await.unwrap();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert!(election.is_leader());
        assert_matches!(rx.try_recv(), Err(broadcast::error::TryRecvError::Empty));

        // No renewal: the node still holds the lock, but stops acting as the leader. Readers
        // neither change the flag nor announce the step-down.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!election.is_leader());
        assert!(election.is_leader.load(Ordering::Acquire));
        assert_matches!(rx.try_recv(), Err(broadcast::error::TryRecvError::Empty));

        // The next round finds the lease expired and steps down.
        election.leader_action().await.unwrap();
        assert_matches!(rx.recv().await, Ok(LeaderChangeMessage::StepDown(_)));
        assert!(!election.is_leader.load(Ordering::Acquire));

        drop_table(&election, table_name).await;
    }

    #[tokio::test]
    async fn test_elected_waits_for_previous_lease() {
        maybe_skip_postgres_integration_test!();
        let leader_value = "test_leader".to_string();
        let table_name = "test_elected_waits_greptime_metakv";
        let meta_lease_ttl = Duration::from_secs(2);
        let candidate_lease_ttl = Duration::from_secs(10);
        let execution_timeout = Duration::from_secs(10);
        let idle_session_timeout = Duration::ZERO;
        let statement_timeout = Duration::from_secs(10);
        let client = create_postgres_client(
            Some(table_name),
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .await
        .unwrap();
        let (tx, _rx) = broadcast::channel(100);
        let election = PgElection {
            leader_value: leader_value.clone(),
            pg_client: RwLock::new(client),
            is_leader: AtomicBool::new(false),
            leader_deadline: LeaderDeadline::new(),
            leader_infancy: AtomicBool::new(true),
            leader_watcher: tx,
            store_key_prefix: uuid::Uuid::new_v4().to_string(),
            candidate_lease_ttl,
            meta_lease_ttl,
            sql_set: ElectionSqlFactory::new(28327, None, table_name).build(),
        };
        // The previous leader's session ended before its lease expired.
        election
            .put_value_with_lease(&election.election_key(), "previous_leader", meta_lease_ttl)
            .await
            .unwrap();
        let res = election
            .pg_client
            .read()
            .await
            .query(&election.sql_set.campaign, &[])
            .await
            .unwrap();
        assert!(res[0].get::<_, bool>(0));

        election.leader_action().await.unwrap();
        assert!(!election.is_leader());
        let lease = election
            .get_value_with_lease(&election.election_key())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lease.leader_value, "previous_leader");

        tokio::time::sleep(meta_lease_ttl).await;
        election.leader_action().await.unwrap();
        assert!(election.is_leader());
        let lease = election
            .get_value_with_lease(&election.election_key())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lease.leader_value, leader_value);

        drop_table(&election, table_name).await;
    }

    async fn election_for_test(
        table_name: &str,
        lock_id: u64,
        leader_value: &str,
        store_key_prefix: &str,
        meta_lease_ttl: Duration,
    ) -> PgElection {
        let candidate_lease_ttl = Duration::from_secs(10);
        let execution_timeout = Duration::from_secs(10);
        let idle_session_timeout = Duration::ZERO;
        let statement_timeout = Duration::from_secs(10);
        let client = create_postgres_client(
            Some(table_name),
            execution_timeout,
            idle_session_timeout,
            statement_timeout,
        )
        .await
        .unwrap();
        let (tx, _) = broadcast::channel(100);
        PgElection {
            leader_value: leader_value.to_string(),
            pg_client: RwLock::new(client),
            is_leader: AtomicBool::new(false),
            leader_deadline: LeaderDeadline::new(),
            leader_infancy: AtomicBool::new(true),
            leader_watcher: tx,
            store_key_prefix: store_key_prefix.to_string(),
            candidate_lease_ttl,
            meta_lease_ttl,
            sql_set: ElectionSqlFactory::new(lock_id, None, table_name).build(),
        }
    }

    async fn try_lock(election: &PgElection) -> bool {
        let rows = election
            .pg_client
            .read()
            .await
            .query(&election.sql_set.campaign, &[])
            .await
            .unwrap();
        rows[0].get(0)
    }

    #[tokio::test]
    async fn test_late_lease_write_hands_over_to_another_candidate() {
        maybe_skip_postgres_integration_test!();
        let table_name = "test_late_lease_write_greptime_metakv";
        let prefix = uuid::Uuid::new_v4().to_string();
        let meta_lease_ttl = Duration::from_secs(2);
        let a = election_for_test(table_name, 28328, "a", &prefix, meta_lease_ttl).await;
        let b = election_for_test(table_name, 28328, "b", &prefix, meta_lease_ttl).await;
        let mut a_changes = a.subscribe_leader_change();
        let mut b_changes = b.subscribe_leader_change();
        assert!(try_lock(&a).await);
        a.leader_action().await.unwrap();
        assert_matches!(a_changes.recv().await, Ok(LeaderChangeMessage::Elected(_)));
        assert!(!try_lock(&b).await);

        // A row lock held by another session holds A's renewal past its 1.9s deadline.
        // B must take over while A backs off for 4s.
        let mut cfg = Config::new();
        cfg.url = Some(env::var("GT_POSTGRES_ENDPOINTS").unwrap());
        let blocker = cfg
            .create_pool(Some(Runtime::Tokio1), NoTls)
            .unwrap()
            .get()
            .await
            .unwrap();
        blocker.batch_execute("BEGIN").await.unwrap();
        blocker
            .query(
                &format!("SELECT 1 FROM \"{table_name}\" WHERE k = $1 FOR UPDATE"),
                &[&a.election_key().as_bytes()],
            )
            .await
            .unwrap();
        let release = async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            blocker.batch_execute("COMMIT").await.unwrap();
        };
        let take_over = async {
            tokio::time::timeout(Duration::from_secs(6), async {
                while !try_lock(&b).await {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .expect("B acquires the lock A gave up");
            b.leader_action().await.unwrap();
        };
        let (renewal, (), ()) = tokio::join!(a.leader_action(), release, take_over);
        renewal.unwrap();

        assert_matches!(a_changes.try_recv(), Ok(LeaderChangeMessage::StepDown(_)));
        assert!(!a.is_leader.load(Ordering::Acquire));
        // B's own 2s term has passed by the time A wakes, so check the election itself.
        assert_matches!(b_changes.try_recv(), Ok(LeaderChangeMessage::Elected(_)));
        assert!(b.is_leader.load(Ordering::Acquire));
        assert!(!try_lock(&a).await);

        drop_table(&a, table_name).await;
    }

    #[tokio::test]
    async fn test_leader_skips_own_lease_after_stepping_down() {
        maybe_skip_postgres_integration_test!();
        let table_name = "test_leader_own_lease_greptime_metakv";
        let prefix = uuid::Uuid::new_v4().to_string();
        let election =
            election_for_test(table_name, 28329, "a", &prefix, Duration::from_secs(10)).await;
        assert!(try_lock(&election).await);
        election.leader_action().await.unwrap();
        assert!(election.is_leader());

        // The lease stays valid in the database after the local step-down.
        election.notify_step_down();
        assert!(matches!(
            election.leader().await,
            Err(error::Error::ElectionNoLeader { .. })
        ));

        drop_table(&election, table_name).await;
    }

    #[tokio::test]
    async fn test_campaign_steps_down_while_a_round_is_blocked() {
        maybe_skip_postgres_integration_test!();
        let table_name = "test_blocked_round_greptime_metakv";
        let prefix = uuid::Uuid::new_v4().to_string();
        let meta_lease_ttl = Duration::from_secs(2);
        let election = election_for_test(table_name, 28330, "a", &prefix, meta_lease_ttl).await;
        let mut changes = election.subscribe_leader_change();
        let mut cfg = Config::new();
        cfg.url = Some(env::var("GT_POSTGRES_ENDPOINTS").unwrap());
        let blocker = cfg
            .create_pool(Some(Runtime::Tokio1), NoTls)
            .unwrap()
            .get()
            .await
            .unwrap();
        {
            let campaign = election.campaign();
            tokio::pin!(campaign);
            tokio::select! {
                result = &mut campaign => panic!("campaign ended: {result:?}"),
                change = changes.recv() => {
                    assert_matches!(change, Ok(LeaderChangeMessage::Elected(_)));
                }
            }
            let elected_at = Instant::now();
            // The campaign is not polled until the lock is held, so it blocks the next round.
            blocker
                .batch_execute(&format!(
                    "BEGIN; LOCK TABLE \"{table_name}\" IN ACCESS EXCLUSIVE MODE"
                ))
                .await
                .unwrap();
            tokio::select! {
                result = &mut campaign => panic!("campaign ended: {result:?}"),
                change = changes.recv() => {
                    assert_matches!(change, Ok(LeaderChangeMessage::StepDown(_)));
                }
            }
            assert!(elected_at.elapsed() < meta_lease_ttl);
        }
        blocker.batch_execute("COMMIT").await.unwrap();
        blocker
            .batch_execute(&format!("DROP TABLE IF EXISTS \"{table_name}\""))
            .await
            .unwrap();
    }
}
