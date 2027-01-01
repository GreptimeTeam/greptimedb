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

//! Relational DDL through GreptimeDB's MySQL frontend, backed by real PostgreSQL.
//! See tests-integration/README.md for the disposable database and reader setup.

use std::panic::AssertUnwindSafe;
use std::time::Duration;

use futures::FutureExt;
use sqlx::{AssertSqlSafe, Connection, MySqlConnection, Row};
use tests_integration::test_util::{StorageType, setup_mysql_server};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls};
use uuid::Uuid;

fn ddl(uri: &str, schema: &str, table: &str, columns: &str) -> String {
    let uri = uri.replace('\'', "''");
    format!(
        "CREATE EXTERNAL TABLE pg_ext {columns} ENGINE=relational WITH (connection='{uri}', remote_table='{schema}.{table}')"
    )
}

async fn execute(db: &mut MySqlConnection, sql: String) -> Result<(), sqlx::Error> {
    sqlx::raw_sql(AssertSqlSafe(sql))
        .execute(db)
        .await
        .map(|_| ())
}

async fn rejected(db: &mut MySqlConnection, statement: String, expected: &[&str]) {
    let message = execute(db, statement)
        .await
        .unwrap_err()
        .to_string()
        .to_ascii_lowercase();
    for part in expected {
        assert!(
            message.contains(part),
            "missing expected diagnostic fragment {part}"
        );
    }
    let rows=sqlx::query("SELECT table_name FROM information_schema.tables WHERE table_schema='public' AND table_name='pg_ext'")
        .fetch_all(db).await.unwrap();
    assert!(rows.is_empty(), "failed CREATE left a catalog entry");
}

async fn describe(db: &mut MySqlConnection, expected: &[(&str, &str)]) {
    let rows = sqlx::query("DESC TABLE pg_ext")
        .fetch_all(db)
        .await
        .unwrap();
    assert_eq!(rows.len(), expected.len() + 1);
    for (row, (name, ty)) in rows.iter().zip(expected) {
        assert_eq!(row.get::<String, _>(0), *name);
        assert_eq!(row.get::<String, _>(1), *ty);
        assert_eq!(row.get::<String, _>(3), "YES");
        assert_eq!(row.get::<String, _>(5), "FIELD");
    }
    let ts = rows.last().unwrap();
    assert_eq!(ts.get::<String, _>(0), "greptime_timestamp");
    assert_eq!(ts.get::<String, _>(5), "TIMESTAMP");
}

async fn drop_local(db: &mut MySqlConnection) {
    sqlx::query("DROP TABLE pg_ext").execute(db).await.unwrap();
}

async fn catalog_cases(source: &Client, uri: &str, schema: &str, db: &mut MySqlConnection) {
    source
        .batch_execute(&format!(
            r#"
        CREATE TABLE {schema}.orders (
            id bigint NOT NULL, obsolete numeric, active boolean, small_value smallint,
            quantity integer, ratio real, score double precision, title text, label varchar(12)
        );
        ALTER TABLE {schema}.orders DROP COLUMN obsolete;
        INSERT INTO {schema}.orders(id) VALUES (42);
        CREATE TABLE {schema}.parts (id bigint, title text) PARTITION BY RANGE(id);
        CREATE VIEW {schema}.order_view AS SELECT id FROM {schema}.orders;
        CREATE MATERIALIZED VIEW {schema}.order_mv AS SELECT id FROM {schema}.orders;
        CREATE TABLE {schema}.empty_columns ();
        CREATE TABLE {schema}.reserved (id bigint, greptime_timestamp integer);
        CREATE DOMAIN {schema}.custom_int AS integer;
        CREATE TYPE {schema}.mood AS ENUM ('happy','sad');
        CREATE TABLE {schema}.mixed (
            id bigint, "Title" text, tags text[], amount numeric(10,2), d date, t time,
            ts timestamp, tz timestamptz, custom {schema}.custom_int, state {schema}.mood,
            greptime_timestamp integer
        );
    "#
        ))
        .await
        .unwrap();

    let statement = ddl(uri, &schema.to_ascii_uppercase(), "ORDERS", "");
    execute(db, statement.clone()).await.unwrap();
    let expected = [
        ("id", "Int64"),
        ("active", "Boolean"),
        ("small_value", "Int16"),
        ("quantity", "Int32"),
        ("ratio", "Float32"),
        ("score", "Float64"),
        ("title", "String"),
        ("label", "String"),
    ];
    describe(db, &expected).await;
    assert!(execute(db, statement).await.is_err());
    let other = ddl(uri, schema, "parts", "(`id` BIGINT)").replacen(
        "TABLE pg_ext",
        "TABLE IF NOT EXISTS pg_ext",
        1,
    );
    execute(db, other).await.unwrap();
    describe(db, &expected).await;
    drop_local(db).await;
    let id: i64 = source
        .query_one(&format!("SELECT id FROM {schema}.orders"), &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(id, 42);

    for table in ["order_view", "order_mv"] {
        execute(db, ddl(uri, schema, table, "")).await.unwrap();
        describe(db, &[("id", "Int64")]).await;
        drop_local(db).await;
    }
    for table in ["absent", "empty_columns"] {
        rejected(db, ddl(uri, schema, table, ""), &["not found"]).await;
    }
    rejected(
        db,
        ddl(uri, schema, "reserved", ""),
        &["greptime_timestamp", "reserved"],
    )
    .await;
    execute(db, ddl(uri, schema, "reserved", "(`id` BIGINT)"))
        .await
        .unwrap();
    describe(db, &[("id", "Int64")]).await;
    drop_local(db).await;
    execute(db, ddl(uri, schema, "parts", "")).await.unwrap();
    describe(db, &[("id", "Int64"), ("title", "String")]).await;
    drop_local(db).await;
    rejected(db, ddl(uri, schema, "mixed", ""), &["tags", "text[]"]).await;
    for name in ["tags", "amount", "d", "t", "ts", "tz", "custom", "state"] {
        for fallback in ["STRING", "BINARY"] {
            rejected(
                db,
                ddl(uri, schema, "mixed", &format!("({name} {fallback})")),
                &["postgresql column", name],
            )
            .await;
        }
    }
    for (declared, reason) in [
        ("(title STRING)", "not found"),
        ("(`id` INT)", "exact type match"),
        ("(`id` BIGINT, `id` BIGINT)", "duplicate"),
        ("(greptime_timestamp INT)", "greptime_timestamp"),
        ("(ts TIMESTAMP, TIME INDEX(ts))", "time index"),
    ] {
        rejected(db, ddl(uri, schema, "mixed", declared), &[reason]).await;
    }
    rejected(
        db,
        ddl(uri, schema, "orders", "(quantity BIGINT)"),
        &["exact type match"],
    )
    .await;
    execute(
        db,
        ddl(uri, schema, "mixed", "(`Title` STRING, `id` BIGINT)"),
    )
    .await
    .unwrap();
    describe(db, &[("Title", "String"), ("id", "Int64")]).await;
    drop_local(db).await;
    offline_case(db, uri, schema).await;
}

// Forward only the CREATE session. Keeping the listener bound lets us distinguish
// "no connection attempted" from a failed connection to a closed port.
async fn offline_case(db: &mut MySqlConnection, uri: &str, schema: &str) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut url = url::Url::parse(uri).unwrap();
    let host = url.host_str().unwrap().trim_matches(['[', ']']).to_owned();
    let port = url.port().unwrap_or(5432);
    url.set_host(Some("127.0.0.1")).unwrap();
    url.set_port(Some(listener.local_addr().unwrap().port()))
        .unwrap();
    let forward = async {
        let (mut downstream, _) = listener.accept().await.unwrap();
        let mut upstream = TcpStream::connect((host.as_str(), port)).await.unwrap();
        let _ = tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await;
    };
    let create = execute(db, ddl(url.as_str(), schema, "orders", "(`id` BIGINT)"));
    timeout(Duration::from_secs(25), async {
        tokio::join!(forward, async { create.await.unwrap() });
    })
    .await
    .expect("CREATE failed to release its PostgreSQL connection");

    let local = async {
        describe(db, &[("id", "Int64")]).await;
        let show = sqlx::query("SHOW CREATE TABLE pg_ext")
            .fetch_one(&mut *db)
            .await
            .unwrap();
        let definition: String = show.get(1);
        assert!(definition.contains("greptime_timestamp"));
        if let Some(password) = url.password().filter(|p| !p.is_empty()) {
            assert!(!definition.contains(url.as_str()));
            assert!(!definition.contains(&format!(":{password}@")));
            let decoded = urlencoding::decode(password).unwrap();
            assert!(!definition.contains(&format!(":{decoded}@")));
        }
        let err = sqlx::query("SELECT `id` FROM pg_ext")
            .fetch_all(&mut *db)
            .await
            .map(|_| ())
            .expect_err("scan must fail");
        assert!(err.to_string().contains("PostgreSQL external table scans"));
        drop_local(db).await;
    };
    tokio::select! {
        biased;
        _=listener.accept()=>panic!("local operations attempted to reconnect to PostgreSQL"),
        _=local=>{}
    }
}

async fn permission_cases(source: &Client, uri: &str, schema: &str, db: &mut MySqlConnection) {
    let reader = uri.parse::<tokio_postgres::Config>().unwrap();
    let role = reader.get_user().expect("specify a reader username");
    let role = role.replace('"', "\"\"");
    source
        .batch_execute(&format!(
            r#"
        CREATE TABLE {schema}.restricted (id bigint, secret numeric);
        GRANT SELECT (id) ON {schema}.restricted TO "{role}";
    "#
        ))
        .await
        .unwrap();
    let selected = ddl(uri, schema, "restricted", "(`id` BIGINT)");
    rejected(db, selected.clone(), &["schema usage"]).await;
    source
        .batch_execute(&format!("GRANT USAGE ON SCHEMA {schema} TO \"{role}\""))
        .await
        .unwrap();
    for columns in ["", "(`secret` STRING)"] {
        let statement = ddl(uri, schema, "restricted", columns);
        let message = execute(db, statement).await.unwrap_err().to_string();
        assert!(message.contains("SELECT"));
        assert!(!message.to_lowercase().contains("numeric"));
    }
    execute(db, selected).await.unwrap();
    describe(db, &[("id", "Int64")]).await;
    drop_local(db).await;
}

#[allow(clippy::print_stderr)]
async fn run_fixture(permissions: bool) {
    let Ok(mut uri) = std::env::var("GT_POSTGRES_ENDPOINTS") else {
        eprintln!("skipping PostgreSQL external DDL: GT_POSTGRES_ENDPOINTS is unset");
        return;
    };
    // The shared endpoint is also used by tests that require TLS.
    if !uri.contains('?') {
        uri.push_str("?sslmode=disable");
    }
    let reader = if permissions {
        let Ok(reader) = std::env::var("GT_POSTGRES_READER_URI") else {
            assert!(
                std::env::var_os("CI").is_none(),
                "missing GT_POSTGRES_READER_URI"
            );
            eprintln!("skipping column privileges: GT_POSTGRES_READER_URI is unset");
            return;
        };
        Some(reader)
    } else {
        None
    };
    let (source, driver) = tokio_postgres::connect(&uri, NoTls).await.unwrap();
    let driver = tokio::spawn(driver);
    let name = if permissions {
        "pg_ext_privileges"
    } else {
        "pg_ext_catalog"
    };
    let (mut guard, server) = setup_mysql_server(StorageType::File, name).await;
    let addr = server.bind_addr().unwrap();
    let mut db = MySqlConnection::connect(&format!("mysql://{addr}/public"))
        .await
        .unwrap();
    let schema = format!("gt_ext_{}", Uuid::new_v4().simple());
    source
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .await
        .unwrap();
    let outcome = AssertUnwindSafe(async {
        if let Some(reader) = reader {
            permission_cases(&source, &reader, &schema, &mut db).await;
        } else {
            catalog_cases(&source, &uri, &schema, &mut db).await;
        }
    })
    .catch_unwind()
    .await;
    let cleanup = source
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await;
    drop(source);
    driver.abort();
    drop(db);
    let _ = server.shutdown().await;
    guard.remove_all().await;
    cleanup.unwrap();
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_postgres_external_table_catalog_and_lifecycle() {
    run_fixture(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_postgres_external_table_column_privileges() {
    run_fixture(true).await;
}

/// Exercise the frontend failure path even in CI jobs without a source database.
#[tokio::test(flavor = "multi_thread")]
async fn test_postgres_external_table_failed_handshake() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (mut guard, server) = setup_mysql_server(StorageType::File, "pg_ext_handshake").await;
    let addr = server.bind_addr().unwrap();
    let mut db = MySqlConnection::connect(&format!("mysql://{addr}/public"))
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!(
        "postgres://reader:probe%40secret@{}/db?sslmode=disable",
        listener.local_addr().unwrap()
    );
    let statement = ddl(&uri, "sales", "orders", "(`id` BIGINT)");
    let peer = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let size = socket.read_u32().await.unwrap();
        assert!((8..=10000).contains(&size));
        let mut startup = vec![0; size as usize - 4];
        socket.read_exact(&mut startup).await.unwrap();
        // Deliberately include a sensitive message in the PostgreSQL ErrorResponse.
        let fields = b"SFATAL\0C28P01\0Mprobe@secret\0\0";
        socket.write_u8(b'E').await.unwrap();
        socket.write_u32((fields.len() + 4) as u32).await.unwrap();
        socket.write_all(fields).await.unwrap();
    };
    let failure = async {
        let err = execute(&mut db, statement).await.unwrap_err();
        let detail = format!("{err:?}");
        assert!(detail.contains("SQLSTATE 28P01"));
        assert!(
            !detail.contains("probe@secret")
                && !detail.contains("probe%40secret")
                && !detail.contains("postgres://")
        );
    };
    timeout(Duration::from_secs(15), async {
        tokio::join!(peer, failure);
    })
    .await
    .unwrap();
    rejected(
        &mut db,
        ddl(&uri, "sales", "orders", "(greptime_timestamp INT)"),
        &["greptime_timestamp"],
    )
    .await;
    drop(db);
    let _ = server.shutdown().await;
    guard.remove_all().await;
}
