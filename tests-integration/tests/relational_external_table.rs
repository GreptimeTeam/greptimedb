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

//! End-to-end regression for the relational (MySQL) external-table engine
//! (#9767): a real MySQL table holding a `_bin` text column and a `VARBINARY`
//! column must survive `CREATE EXTERNAL TABLE ... ENGINE=relational` (inferred
//! form) and a projection `SELECT`.
//!
//! This exercises the wire text/binary mapping on the scan side
//! (`relational_engine::mysql::convert::from_column`). The scan side used to key
//! off `BINARY_FLAG`, which is also set for text columns with a binary
//! collation (`VARCHAR ... COLLATE utf8mb4_bin`). Such a column was frozen as
//! `String` at create time but mapped to `Binary` at scan time, so every scan
//! failed validation. The fix keys on the wire charset id (63 = binary) instead,
//! so `_bin` text stays `Text` and only `VARBINARY`/`BINARY` map to `Binary`.

use std::sync::{Arc, Mutex};

use mysql_async::prelude::Queryable;
use sqlx::{AssertSqlSafe, Connection, MySqlConnection, Row};
use tests_integration::test_util::{StorageType, setup_mysql_server};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

/// A minimal, transparent TCP proxy between GreptimeDB and the source MySQL that
/// records the SQL text of every statement the client sends, so a test can prove
/// a pushable filter actually reached the wire as a `WHERE` clause rather than
/// only asserting the final rows.
///
/// MySQL client packets are framed as `<3-byte LE length><1-byte seq id><payload>`.
/// The first payload byte is the command; for `COM_QUERY` (0x03) and
/// `COM_STMT_PREPARE` (0x16) the remainder of the payload is the SQL text.
struct RecordingProxy {
    addr: std::net::SocketAddr,
    statements: Arc<Mutex<Vec<String>>>,
    handle: tokio::task::JoinHandle<()>,
}

impl RecordingProxy {
    /// Binds an ephemeral local port and starts forwarding connections to
    /// `upstream`, recording the SQL of every client statement.
    async fn start(upstream: (String, u16)) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let statements = Arc::new(Mutex::new(Vec::new()));

        let captured = statements.clone();
        let handle = tokio::spawn(async move {
            loop {
                let (client, _) = match listener.accept().await {
                    Ok(ok) => ok,
                    Err(_) => break,
                };
                let captured = captured.clone();
                let upstream = upstream.clone();
                tokio::spawn(async move {
                    let _ = forward_and_record(client, upstream, &captured).await;
                });
            }
        });

        Self {
            addr,
            statements,
            handle,
        }
    }

    fn sql_statements(&self) -> Vec<String> {
        self.statements.lock().unwrap().clone()
    }
}

impl Drop for RecordingProxy {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn forward_and_record(
    client: TcpStream,
    upstream: (String, u16),
    statements: &Arc<Mutex<Vec<String>>>,
) -> std::io::Result<()> {
    let server = TcpStream::connect(upstream).await?;
    let (mut client_read, mut client_write) = client.into_split();
    let (mut server_read, mut server_write) = server.into_split();

    // server -> client: plain forward.
    let to_client = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut server_read, &mut client_write).await;
    });

    // client -> server: sniff and forward.
    let mut parser = PacketParser::default();
    let mut buf = vec![0u8; 8192];
    loop {
        let n = match client_read.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        let mut found = Vec::new();
        parser.feed(&buf[..n], &mut found);
        for sql in found {
            statements.lock().unwrap().push(sql);
        }
        if server_write.write_all(&buf[..n]).await.is_err() {
            break;
        }
        if server_write.flush().await.is_err() {
            break;
        }
    }
    let _ = server_write.shutdown().await;

    let _ = to_client.await;
    Ok(())
}

/// Incrementally reassembles MySQL client packets from a byte stream and
/// extracts the SQL text of `COM_QUERY` / `COM_STMT_PREPARE` commands.
#[derive(Default)]
struct PacketParser {
    buf: Vec<u8>,
}

impl PacketParser {
    fn feed(&mut self, chunk: &[u8], out: &mut Vec<String>) {
        self.buf.extend_from_slice(chunk);
        loop {
            if self.buf.len() < 4 {
                break;
            }
            let len = u32::from_le_bytes([self.buf[0], self.buf[1], self.buf[2], 0]) as usize;
            let total = 4 + len;
            if self.buf.len() < total {
                break;
            }
            if let Some(sql) = extract_sql(&self.buf[4..total]) {
                out.push(sql);
            }
            self.buf.drain(..total);
        }
    }
}

fn extract_sql(payload: &[u8]) -> Option<String> {
    match payload.first() {
        Some(0x03) | Some(0x16) => String::from_utf8(payload[1..].to_vec()).ok(),
        _ => None,
    }
}

/// Rewrites `source_dsn` to point at `127.0.0.1:<proxy_port>` so GreptimeDB's
/// connection passes through the recording proxy.
fn proxied_dsn(source_dsn: &str, proxy_port: u16) -> String {
    let mut url = url::Url::parse(source_dsn).unwrap();
    url.set_host(Some("127.0.0.1")).unwrap();
    url.set_port(Some(proxy_port)).unwrap();
    url.to_string()
}

/// The real source MySQL's `(host, port)`, which the proxy forwards to.
fn upstream_addr(source_dsn: &str) -> (String, u16) {
    let url = url::Url::parse(source_dsn).unwrap();
    let host = url.host_str().unwrap().to_string();
    let port = url.port().unwrap_or(3306);
    (host, port)
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::print_stderr)]
async fn test_relational_external_table_bin_collation() {
    let source_dsn = match std::env::var("GT_MYSQL_ENDPOINTS") {
        Ok(dsn) if !dsn.is_empty() => dsn,
        _ => {
            eprintln!(
                "skip test_relational_external_table_bin_collation: \
                 GT_MYSQL_ENDPOINTS is not set"
            );
            return;
        }
    };

    let remote_table = format!("bin_collation_{}", Uuid::new_v4().simple());

    let opts = mysql_async::Opts::from_url(&source_dsn).unwrap();
    let mut source = mysql_async::Conn::new(opts).await.unwrap();
    source
        .query_drop(format!(
            "CREATE TABLE `{remote_table}` (\
                id INT NOT NULL, \
                name_bin VARCHAR(100) COLLATE utf8mb4_bin, \
                raw VARBINARY(100))"
        ))
        .await
        .unwrap();
    source
        .query_drop(format!(
            "INSERT INTO `{remote_table}` VALUES \
                (1, 'alice', X'DEADBEEF'), \
                (2, 'bob', X'00FF')"
        ))
        .await
        .unwrap();

    // --- 2. Start GreptimeDB and create the external table (inferred form). ---
    let (mut guard, server) = setup_mysql_server(
        StorageType::File,
        "test_relational_external_table_bin_collation",
    )
    .await;
    let addr = server.bind_addr().unwrap();
    let mut conn = MySqlConnection::connect(&format!("mysql://{addr}/public"))
        .await
        .unwrap();

    // Inferred form (no column list) adds a synthetic `greptime_timestamp`
    // time-index column on top of the two remote columns.
    let ddl = format!(
        "CREATE EXTERNAL TABLE ext_bin_collation ENGINE=relational \
         WITH (connection='{}', remote_table='{}')",
        source_dsn, remote_table
    );
    sqlx::raw_sql(AssertSqlSafe(ddl))
        .execute(&mut conn)
        .await
        .unwrap();

    // --- 3. Projection SELECT (not `SELECT *`) hits scan-side validation. ---
    // Before the fix, `name_bin` was misread as Binary and this SELECT failed.
    let rows = sqlx::query("SELECT id, name_bin, raw FROM ext_bin_collation ORDER BY id")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2, "both source rows must scan back");

    let id: i32 = rows[0].get(0);
    let name_bin: String = rows[0].get(1);
    let raw: Vec<u8> = rows[0].get(2);
    assert_eq!(id, 1);
    assert_eq!(name_bin, "alice");
    assert_eq!(raw, vec![0xDE, 0xAD, 0xBE, 0xEF]);

    let id: i32 = rows[1].get(0);
    let name_bin: String = rows[1].get(1);
    let raw: Vec<u8> = rows[1].get(2);
    assert_eq!(id, 2);
    assert_eq!(name_bin, "bob");
    assert_eq!(raw, vec![0x00, 0xFF]);

    // --- 4. The synthetic timestamp is selectable in a projection. ---
    let ts_rows =
        sqlx::query("SELECT greptime_timestamp, name_bin FROM ext_bin_collation ORDER BY id")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(ts_rows.len(), 2);
    let name_bin: String = ts_rows[0].get(1);
    assert_eq!(name_bin, "alice");

    let _ = server.shutdown().await;
    guard.remove_all().await;

    source
        .query_drop(format!("DROP TABLE `{remote_table}`"))
        .await
        .unwrap();
}

/// End-to-end filter pushdown: pushable filters are translated into a remote
/// `WHERE`, non-pushable ones fall back to the local filter, and the local
/// filter always re-applies — so every query below must return the exact rows
/// regardless of whether the filter was pushed down (the superset invariant).
#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::print_stderr)]
async fn test_relational_external_table_filter_pushdown() {
    let source_dsn = match std::env::var("GT_MYSQL_ENDPOINTS") {
        Ok(dsn) if !dsn.is_empty() => dsn,
        _ => {
            eprintln!(
                "skip test_relational_external_table_filter_pushdown: \
                 GT_MYSQL_ENDPOINTS is not set"
            );
            return;
        }
    };

    let remote_table = format!("pushdown_{}", Uuid::new_v4().simple());

    let opts = mysql_async::Opts::from_url(&source_dsn).unwrap();
    let mut source = mysql_async::Conn::new(opts).await.unwrap();
    source
        .query_drop(format!(
            "CREATE TABLE `{remote_table}` (\
                id INT NOT NULL, \
                name VARCHAR(50) COLLATE utf8mb4_general_ci, \
                val INT, \
                s VARCHAR(20) CHARACTER SET latin1, \
                raw VARBINARY(100), \
                d DECIMAL(38,0), \
                f DOUBLE)"
        ))
        .await
        .unwrap();
    source
        .query_drop(format!(
            "INSERT INTO `{remote_table}` VALUES \
                (1, 'alice', 10, 'abc', X'00FF', 100000000000000000001, 1.5), \
                (2, 'bob', 20, 'abc', X'DEADBEEF', 100000000000000000002, 0.0), \
                (3, 'carol', 30, 'xyz', X'0000', 100000000000000000003, -1.5), \
                (4, 'Bob', 40, 'xyz', X'FF', 100000000000000000004, 2.5)"
        ))
        .await
        .unwrap();

    let (mut guard, server) = setup_mysql_server(
        StorageType::File,
        "test_relational_external_table_filter_pushdown",
    )
    .await;
    let addr = server.bind_addr().unwrap();
    let mut conn = MySqlConnection::connect(&format!("mysql://{addr}/public"))
        .await
        .unwrap();

    // Route the external table's connection through a recording proxy so the
    // test can assert pushdown actually reached the wire (below), instead of
    // only asserting the final rows.
    let proxy = RecordingProxy::start(upstream_addr(&source_dsn)).await;
    let proxy_dsn = proxied_dsn(&source_dsn, proxy.addr.port());

    let ddl = format!(
        "CREATE EXTERNAL TABLE ext_pushdown ENGINE=relational \
         WITH (connection='{}', remote_table='{}')",
        proxy_dsn, remote_table
    );
    sqlx::raw_sql(AssertSqlSafe(ddl))
        .execute(&mut conn)
        .await
        .unwrap();

    async fn ids(conn: &mut MySqlConnection, sql: &'static str) -> Vec<i32> {
        sqlx::query(sql)
            .fetch_all(conn)
            .await
            .unwrap()
            .iter()
            .map(|row| {
                let id: i32 = row.get(0);
                id
            })
            .collect()
    }

    // Pushable: `id = 2`, `id >= 2`, and `id IN (1, 3)` become a remote WHERE
    // and must still return exact rows.
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE id = 2 ORDER BY id"
        )
        .await,
        vec![2]
    );
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE id >= 2 ORDER BY id"
        )
        .await,
        vec![2, 3, 4]
    );
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE id IN (1, 3) ORDER BY id"
        )
        .await,
        vec![1, 3]
    );

    // Non-pushable (string comparisons — including `=` — are rejected for
    // string columns, `= NULL` for three-valued logic): they stay local and
    // must still be exact. The `name` column is case-insensitive and holds
    // both 'bob' and 'Bob', so the local filter makes `name = 'bob'` return
    // only `bob` while `name <> 'bob'` also matches 'Bob'.
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE name = 'bob' ORDER BY id"
        )
        .await,
        vec![2]
    );
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE name <> 'bob' ORDER BY id"
        )
        .await,
        vec![1, 3, 4]
    );
    assert!(
        ids(&mut conn, "SELECT id FROM ext_pushdown WHERE id = NULL")
            .await
            .is_empty()
    );

    // Mixed: `id >= 2` is pushed, `name <> 'carol'` stays local.
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE id >= 2 AND name <> 'carol' ORDER BY id"
        )
        .await,
        vec![2, 4]
    );

    // String literals must not be pushed down at all: the frozen schema does
    // not retain the source charset/collation, so a bound literal cannot be
    // guaranteed representable and MySQL would abort the statement with error
    // 3988 (a non-ASCII literal on a latin1 column, or even an ASCII literal
    // on a 7-bit national charset). Skipping pushdown lets the local filter
    // return the correct (empty / partial) rows.
    assert!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE s = '😀' ORDER BY id"
        )
        .await
        .is_empty()
    );
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE s IN ('abc', '😀') ORDER BY id"
        )
        .await,
        vec![1, 2]
    );

    // Pushable VARBINARY / DECIMAL / DOUBLE columns still push after string
    // pushdown is deferred, exercising the same `scalar_to_param` path that
    // broke strings: a VARBINARY value with a non-UTF-8 byte (`0xFF`) and a
    // wide-precision DECIMAL must round-trip exactly through the bound
    // parameters. The DECIMAL literals use an explicit `CAST(... AS DECIMAL(38,0))`
    // because a bare 21-digit integer literal is parsed as Float64 and loses
    // the low-order digits.
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE raw = X'00FF' ORDER BY id"
        )
        .await,
        vec![1]
    );
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE raw IN (X'DEADBEEF', X'FF') ORDER BY id"
        )
        .await,
        vec![2, 4]
    );
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE d = CAST('100000000000000000002' AS DECIMAL(38,0)) ORDER BY id"
        )
        .await,
        vec![2]
    );
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE d IN (CAST('100000000000000000001' AS DECIMAL(38,0)), CAST('100000000000000000003' AS DECIMAL(38,0))) ORDER BY id"
        )
        .await,
        vec![1, 3]
    );
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE f = 2.5 ORDER BY id"
        )
        .await,
        vec![4]
    );
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE f IN (1.5, 2.5) ORDER BY id"
        )
        .await,
        vec![1, 4]
    );

    // At least one pushable query must have actually sent a `WHERE` clause to
    // the source MySQL. `WHERE \`` (backtick) is specific to the scan SQL:
    // the create-time `information_schema` fetch also has a `WHERE`, but its
    // columns (`TABLE_SCHEMA`/`TABLE_NAME`) are unquoted.
    let statements = proxy.sql_statements();
    assert!(
        statements.iter().any(|sql| sql.contains("WHERE `")),
        "expected a pushed-down WHERE clause on the wire, recorded: {statements:?}"
    );

    let _ = server.shutdown().await;
    guard.remove_all().await;

    source
        .query_drop(format!("DROP TABLE `{remote_table}`"))
        .await
        .unwrap();
}
