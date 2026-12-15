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

use mysql_async::prelude::Queryable;
use sqlx::{AssertSqlSafe, Connection, MySqlConnection, Row};
use tests_integration::test_util::{StorageType, setup_mysql_server};
use uuid::Uuid;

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
            "CREATE TABLE `{remote_table}` (id INT NOT NULL, name VARCHAR(50) COLLATE utf8mb4_general_ci, val INT)"
        ))
        .await
        .unwrap();
    source
        .query_drop(format!(
            "INSERT INTO `{remote_table}` VALUES \
                (1, 'alice', 10), \
                (2, 'bob', 20), \
                (3, 'carol', 30), \
                (4, 'Bob', 40)"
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

    let ddl = format!(
        "CREATE EXTERNAL TABLE ext_pushdown ENGINE=relational \
         WITH (connection='{}', remote_table='{}')",
        source_dsn, remote_table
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

    // Pushable: `id = 2`, `id >= 2`, `id IN (1, 3)`, and `name = 'bob'` all
    // become a remote WHERE and must still return exact rows. The `name`
    // column is case-insensitive and holds both 'bob' and 'Bob', so
    // `name = 'bob'` returning only `bob` proves the local (case-sensitive)
    // filter still re-applies on top of the pushed remote filter.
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
    assert_eq!(
        ids(
            &mut conn,
            "SELECT id FROM ext_pushdown WHERE name = 'bob' ORDER BY id"
        )
        .await,
        vec![2]
    );

    // Non-pushable (`name <> ...` is rejected for string columns, `= NULL` for
    // three-valued logic): they stay local and must still be exact.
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

    let _ = server.shutdown().await;
    guard.remove_all().await;

    source
        .query_drop(format!("DROP TABLE `{remote_table}`"))
        .await
        .unwrap();
}
