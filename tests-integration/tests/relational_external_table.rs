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

/// External MySQL source the relational engine connects to. This is the
/// `mysql` service from `tests-integration/fixtures/docker-compose.yml`.
const MYSQL_HOST: &str = "127.0.0.1";
const MYSQL_PORT: u16 = 3306;
const MYSQL_USER: &str = "greptimedb";
const MYSQL_PASSWORD: &str = "admin";
const MYSQL_DB: &str = "greptime_test";

fn source_dsn() -> String {
    format!("mysql://{MYSQL_USER}:{MYSQL_PASSWORD}@{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}")
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::print_stderr)]
async fn test_relational_external_table_bin_collation() {
    // --- 1. Seed the external MySQL source table. ---
    let opts = mysql_async::Opts::from_url(&source_dsn()).unwrap();
    let mut source = match mysql_async::Conn::new(opts).await {
        Ok(conn) => conn,
        Err(err) => {
            // The external MySQL is an optional service; skip rather than fail
            // when it is not running (e.g. local runs without docker-compose).
            eprintln!(
                "skip test_relational_external_table_bin_collation: \
                 external MySQL at {MYSQL_HOST}:{MYSQL_PORT} unavailable: {err}"
            );
            return;
        }
    };
    source
        .query_drop("DROP TABLE IF EXISTS bin_collation")
        .await
        .unwrap();
    source
        .query_drop(
            "CREATE TABLE bin_collation (\
                id INT NOT NULL, \
                name_bin VARCHAR(100) COLLATE utf8mb4_bin, \
                raw VARBINARY(100))",
        )
        .await
        .unwrap();
    source
        .query_drop(
            "INSERT INTO bin_collation VALUES \
                (1, 'alice', X'DEADBEEF'), \
                (2, 'bob', X'00FF')",
        )
        .await
        .unwrap();
    drop(source);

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
         WITH (connection='{}', remote_table='bin_collation')",
        source_dsn()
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
}
