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
use std::error::Error;
use std::str::FromStr;
use std::time::Duration;

use auth::user_provider_from_option;
use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, Utc};
use common_catalog::consts::{DEFAULT_PRIVATE_SCHEMA_NAME, DEFAULT_SCHEMA_NAME};
use common_frontend::slow_query_event::{
    SLOW_QUERY_TABLE_COST_COLUMN_NAME, SLOW_QUERY_TABLE_IS_PROMQL_COLUMN_NAME,
    SLOW_QUERY_TABLE_NAME, SLOW_QUERY_TABLE_QUERY_COLUMN_NAME,
    SLOW_QUERY_TABLE_SCHEMA_NAME_COLUMN_NAME, SLOW_QUERY_TABLE_THRESHOLD_COLUMN_NAME,
};
use serde_json::{Value as JsonValue, json};
use sqlx::mysql::{MySqlConnection, MySqlDatabaseError, MySqlPoolOptions};
use sqlx::postgres::{PgConnection, PgDatabaseError, PgPoolOptions};
use sqlx::types::Decimal;
use sqlx::{AssertSqlSafe, Connection, Executor, Row};
use tests_integration::test_util::{
    StorageType, setup_mysql_server, setup_mysql_server_with_slow_query_threshold,
    setup_mysql_server_with_user_provider, setup_pg_server,
    setup_pg_server_with_prom_native_histogram, setup_pg_server_with_slow_query_threshold,
    setup_pg_server_with_user_provider,
};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

use crate::event_recorder_test_util::assert_procedure_actor_by_table;

#[macro_export]
macro_rules! sql_test {
    ($service:ident, $($(#[$meta:meta])* $test:ident),*,) => {
        paste::item! {
            mod [<integration_sql_ $service:lower _test>] {
                $(
                    #[tokio::test(flavor = "multi_thread")]
                    $(
                        #[$meta]
                    )*
                    async fn [< $test >]() {
                        common_telemetry::init_default_ut_logging();

                        let store_type = tests_integration::test_util::StorageType::$service;
                        if store_type.test_on() {
                            common_telemetry::info!("test {} starts, store_type: {:?}", stringify!($test), store_type);

                            let _ = $crate::sql::$test(store_type).await;
                        }

                    }
                )*
            }
        }
    };
}

#[macro_export]
macro_rules! sql_tests {
    ($($service:ident),*) => {
        $(
            sql_test!(
                $service,

                test_mysql_auth,
                test_mysql_stmts,
                test_mysql_crud,
                test_mysql_timezone,
                test_mysql_async_timestamp,
                test_mysql_slow_query,
                test_postgres_auth,
                test_postgres_crud,
                test_postgres_timezone,
                test_postgres_bytea,
                test_postgres_slow_query,
                test_postgres_datestyle,
                test_postgres_intervalstyle,
                test_postgres_parameter_inference,
                test_postgres_prepare_stmt_insert_literal,
                test_postgres_expression_depth,
                test_postgres_regclass_bind_parameter,
                test_postgres_uint64_parameter,
                test_postgres_explain_bind_parameter,
                test_postgres_array_types,
                test_mysql_prepare_stmt_insert_timestamp,
                test_mysql_prepare_stmt_insert_literal,
                test_mysql_prepare_stmt_timezone,
                test_mysql_federated_prepare_stmt,
                test_mysql_prepare_tql_and_show,
                test_postgres_extended_query_row_returning_statements,
                test_postgres_native_histogram,
                test_postgres_struct_types,
                test_declare_fetch_close_cursor,
                test_alter_update_on,
            );
        )*
    };
}

pub async fn test_mysql_auth(store_type: StorageType) {
    let user_provider = user_provider_from_option(
        "static_user_provider:cmd:greptime_user=greptime_pwd,readonly_user:ro=readonly_pwd,writeonly_user:wo=writeonly_pwd",
    )
    .unwrap();

    let (mut guard, fe_mysql_server) =
        setup_mysql_server_with_user_provider(store_type, "sql_crud", Some(user_provider)).await;
    let addr = fe_mysql_server.bind_addr().unwrap().to_string();

    // 1. no auth
    let conn_re = MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&format!("mysql://{addr}/public"))
        .await;

    assert!(conn_re.is_err());
    assert_eq!(
        conn_re
            .err()
            .unwrap()
            .into_database_error()
            .unwrap()
            .downcast::<MySqlDatabaseError>()
            .code(),
        Some("28000")
    );

    // 2. wrong pwd
    let conn_re = MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&format!("mysql://greptime_user:wrong_pwd@{addr}/public"))
        .await;

    assert!(conn_re.is_err());
    assert_eq!(
        conn_re
            .err()
            .unwrap()
            .into_database_error()
            .unwrap()
            .downcast::<MySqlDatabaseError>()
            .code(),
        Some("28000")
    );

    // 3. right pwd
    let conn_re = MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&format!("mysql://greptime_user:greptime_pwd@{addr}/public"))
        .await;

    assert!(conn_re.is_ok());
    let read_pool = conn_re.unwrap();

    // 4. readonly user
    let conn_re = MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&format!("mysql://readonly_user:readonly_pwd@{addr}/public"))
        .await;
    assert!(conn_re.is_ok());
    let pool = conn_re.unwrap();
    let _ = pool.execute("SELECT 1").await.unwrap();
    let err = pool
        .execute("CREATE TABLE test (ts timestamp time index)")
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("(PermissionDenied): User is not authorized to perform this action"),
        "{}",
        err.to_string()
    );

    // 5. writeonly user
    let conn_re = MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&format!(
            "mysql://writeonly_user:writeonly_pwd@{addr}/public"
        ))
        .await;
    assert!(conn_re.is_ok());
    let pool = conn_re.unwrap();
    let _ = pool
        .execute("CREATE TABLE test (ts timestamp time index)")
        .await
        .unwrap();
    let actor_query_pool = &read_pool;
    assert_procedure_actor_by_table(
        "create_table",
        "test",
        "writeonly_user",
        |query| async move {
            // Safety: the SQL is built from test-local identifiers only.
            sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(query.as_str()))
                .fetch_one(actor_query_pool)
                .await
                .unwrap_or(false)
        },
    )
    .await;
    let err = pool.execute("SHOW TABLES").await.unwrap_err();
    assert!(
        err.to_string()
            .contains("(PermissionDenied): User is not authorized to perform this action"),
        "{}",
        err.to_string()
    );

    let _ = fe_mysql_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_mysql_stmts(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();

    let (mut guard, fe_mysql_server) = setup_mysql_server(store_type, "test_mysql_stmts").await;
    let addr = fe_mysql_server.bind_addr().unwrap().to_string();

    let mut conn = MySqlConnection::connect(&format!("mysql://{addr}/public"))
        .await
        .unwrap();

    conn.execute("SET SESSION TRANSACTION READ ONLY")
        .await
        .unwrap();

    conn.execute("SET TRANSACTION READ ONLY").await.unwrap();

    // empty statements
    // Only when "--" is followed by a whitespace is it considered a valid comment in MySQL,
    // see https://dev.mysql.com/doc/refman/8.4/en/ansi-diff-comments.html
    let err = conn.execute("      -- -----  ;").await.unwrap_err();
    assert!(err.to_string().contains("empty statements"));
    let err = conn.execute("-- --------\n;").await.unwrap_err();
    assert!(err.to_string().contains("empty statements"));
    let err = conn.execute("        ;").await.unwrap_err();
    assert!(err.to_string().contains("empty statements"));
    let err = conn.execute("    \n    ;").await.unwrap_err();
    assert!(err.to_string().contains("empty statements"));

    let _ = fe_mysql_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_mysql_crud(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();

    let (mut guard, fe_mysql_server) = setup_mysql_server(store_type, "test_mysql_crud").await;
    let addr = fe_mysql_server.bind_addr().unwrap().to_string();

    let pool = MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&format!("mysql://{addr}/public"))
        .await
        .unwrap();

    sqlx::query(
        "create table demo(i bigint, ts timestamp time index default current_timestamp, d date default null, dt timestamp(3) default null, b blob default null, j json, v vector(3) default null)",
    )
    .execute(&pool)
    .await
    .unwrap();
    for i in 0..10 {
        let dt: DateTime<Utc> = DateTime::from_naive_utc_and_offset(
            chrono::DateTime::from_timestamp(60, i).unwrap().naive_utc(),
            Utc,
        );
        let d = NaiveDate::from_yo_opt(2015, 100).unwrap();
        let hello = format!("hello{i}");
        let bytes = hello.as_bytes();
        let json = serde_json::json!({
            "code": i,
            "success": true,
            "payload": {
                "features": [
                    "serde",
                    "json"
                ],
                "homepage": null
            }
        });
        let vector = "[1,2,3]";
        sqlx::query("insert into demo values(?, ?, ?, ?, ?, ?, ?)")
            .bind(i)
            .bind(i)
            .bind(d)
            .bind(dt)
            .bind(bytes)
            .bind(json)
            .bind(vector)
            .execute(&pool)
            .await
            .unwrap();
    }

    let rows = sqlx::query("select i, d, dt, b, j, v from demo")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows.len(), 10);

    for (i, row) in rows.iter().enumerate() {
        let ret: i64 = row.get("i");
        let d: NaiveDate = row.get("d");
        let dt: DateTime<Utc> = row.get("dt");
        let bytes: Vec<u8> = row.get("b");
        let json: serde_json::Value = row.get("j");
        let vector: Vec<u8> = row.get("v");
        assert_eq!(ret, i as i64);
        let expected_d = NaiveDate::from_yo_opt(2015, 100).unwrap();
        assert_eq!(expected_d, d);
        let expected_dt: DateTime<Utc> = DateTime::from_naive_utc_and_offset(
            chrono::DateTime::from_timestamp(60, i as u32)
                .unwrap()
                .naive_utc(),
            Utc,
        );
        assert_eq!(
            format!("{}", expected_dt.format("%Y-%m-%d %H:%M:%S")),
            format!("{}", dt.format("%Y-%m-%d %H:%M:%S"))
        );
        assert_eq!(format!("hello{i}"), String::from_utf8_lossy(&bytes));
        let expected_j = serde_json::json!({
            "code": i,
            "success": true,
            "payload": {
                "features": [
                    "serde",
                    "json"
                ],
                "homepage": null
            }
        });
        assert_eq!(json, expected_j);
        assert_eq!(vector, "[1,2,3]".as_bytes());
    }

    let rows = sqlx::query("select i from demo where i=?")
        .bind(6)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);

    for row in rows {
        let ret: i64 = row.get("i");
        assert_eq!(ret, 6);
    }

    // parameter type mismatch
    let query_re = sqlx::query("select i from demo where i = ?")
        .bind("test")
        .fetch_all(&pool)
        .await;
    assert!(query_re.is_err());
    let err = query_re.unwrap_err();
    common_telemetry::info!("Error is {}", err);
    assert_eq!(
        err.into_database_error()
            .unwrap()
            .downcast::<MySqlDatabaseError>()
            .number(),
        1210,
    );

    let _ = sqlx::query("delete from demo")
        .execute(&pool)
        .await
        .unwrap();
    let rows = sqlx::query("select i from demo")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows.len(), 0);

    // test prepare with default columns
    sqlx::query("insert into demo(i) values(?)")
        .bind(99)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("insert into demo(i) values(?)")
        .bind(-99)
        .execute(&pool)
        .await
        .unwrap();
    let rows = sqlx::query("select * from demo")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);

    for row in rows {
        let i: i64 = row.get("i");
        let ts: DateTime<Utc> = row.get("ts");
        let now = common_time::util::current_time_millis();
        assert!(now - ts.timestamp_millis() < 1000);
        assert_eq!(i.abs(), 99);
    }

    let _ = fe_mysql_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_mysql_timezone(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();

    let (mut guard, fe_mysql_server) = setup_mysql_server(store_type, "test_mysql_timezone").await;
    let addr = fe_mysql_server.bind_addr().unwrap().to_string();

    let mut conn = MySqlConnection::connect(&format!("mysql://{addr}/public"))
        .await
        .unwrap();

    let _ = conn
        .execute("SET time_zone = 'Asia/Shanghai'")
        .await
        .unwrap();

    let timezone = conn.fetch_all("SELECT @@time_zone").await.unwrap();
    assert_eq!(timezone[0].get::<String, usize>(0), "Asia/Shanghai");
    let timezone = conn.fetch_all("SELECT @@session.time_zone").await.unwrap();
    assert_eq!(timezone[0].get::<String, usize>(0), "Asia/Shanghai");
    let timezone = conn.fetch_all("SELECT @@system_time_zone").await.unwrap();
    assert_eq!(timezone[0].get::<String, usize>(0), "UTC");
    let _ = conn.execute("SET time_zone = 'UTC'").await.unwrap();
    let timezone = conn.fetch_all("SELECT @@time_zone").await.unwrap();
    assert_eq!(timezone[0].get::<String, usize>(0), "UTC");
    let timezone = conn.fetch_all("SELECT @@system_time_zone").await.unwrap();
    assert_eq!(timezone[0].get::<String, usize>(0), "UTC");

    // test data
    let _ = conn
        .execute("create table demo(i bigint, ts timestamp time index)")
        .await
        .unwrap();
    let _ = conn
        .execute("insert into demo values(1, 1667446797450)")
        .await
        .unwrap();
    let rows = conn.fetch_all("select ts from demo").await.unwrap();
    assert_eq!(
        rows[0]
            .get::<chrono::DateTime<Utc>, usize>(0)
            .to_rfc3339_opts(SecondsFormat::Millis, true),
        "2022-11-03T03:39:57.450Z"
    );

    let _ = conn.execute("SET time_zone = '+08:00'").await.unwrap();
    let timezone = conn.fetch_all("SELECT @@time_zone").await.unwrap();
    assert_eq!(timezone[0].get::<String, usize>(0), "+08:00");
    let timezone = conn.fetch_all("SELECT @@session.time_zone").await.unwrap();
    assert_eq!(timezone[0].get::<String, usize>(0), "+08:00");

    let rows2 = conn.fetch_all("select ts from demo").await.unwrap();
    // we use Utc here for format only
    assert_eq!(
        rows2[0]
            .get::<chrono::DateTime<Utc>, usize>(0)
            .to_rfc3339_opts(SecondsFormat::Millis, true),
        "2022-11-03T11:39:57.450Z"
    );

    let _ = conn
        .execute("SET @@SESSION.TIME_ZONE = '-7:00'")
        .await
        .unwrap();
    let rows2 = conn.fetch_all("select ts from demo").await.unwrap();
    // we use Utc here for format only
    assert_eq!(
        rows2[0]
            .get::<chrono::DateTime<Utc>, usize>(0)
            .to_rfc3339_opts(SecondsFormat::Millis, true),
        "2022-11-02T20:39:57.450Z"
    );
    let timezone = conn.fetch_all("SELECT @@time_zone").await.unwrap();
    assert_eq!(timezone[0].get::<String, usize>(0), "-07:00");
    let timezone = conn.fetch_all("SELECT @@session.time_zone").await.unwrap();
    assert_eq!(timezone[0].get::<String, usize>(0), "-07:00");

    let _ = fe_mysql_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_postgres_auth(store_type: StorageType) {
    let user_provider = user_provider_from_option(
        "static_user_provider:cmd:greptime_user=greptime_pwd,writeonly_user:wo=writeonly_pwd",
    )
    .unwrap();

    let (mut guard, fe_pg_server) =
        setup_pg_server_with_user_provider(store_type, "sql_crud", Some(user_provider)).await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    // 1. no auth
    let conn_re = PgPoolOptions::new()
        .max_connections(2)
        .connect(&format!("postgres://{addr}/public"))
        .await;

    assert!(conn_re.is_err());
    assert_eq!(
        conn_re
            .err()
            .unwrap()
            .into_database_error()
            .unwrap()
            .downcast::<PgDatabaseError>()
            .code(),
        "28P01"
    );

    // 2. wrong pwd
    let conn_re = PgPoolOptions::new()
        .max_connections(2)
        .connect(&format!("postgres://greptime_user:wrong_pwd@{addr}/public"))
        .await;

    assert!(conn_re.is_err());
    assert_eq!(
        conn_re
            .err()
            .unwrap()
            .into_database_error()
            .unwrap()
            .downcast::<PgDatabaseError>()
            .code(),
        "28P01"
    );

    // 2. right pwd
    let conn_re = PgPoolOptions::new()
        .max_connections(2)
        .connect(&format!(
            "postgres://greptime_user:greptime_pwd@{addr}/public"
        ))
        .await;

    assert!(conn_re.is_ok());
    let read_pool = conn_re.unwrap();

    let write_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&format!(
            "postgres://writeonly_user:writeonly_pwd@{addr}/public"
        ))
        .await
        .unwrap();
    write_pool
        .execute("CREATE TABLE postgres_auth_actor (ts timestamp time index)")
        .await
        .unwrap();
    let actor_query_pool = &read_pool;
    assert_procedure_actor_by_table(
        "create_table",
        "postgres_auth_actor",
        "writeonly_user",
        |query| async move {
            // Safety: the SQL is built from test-local identifiers only.
            sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(query.as_str()))
                .fetch_one(actor_query_pool)
                .await
                .unwrap_or(false)
        },
    )
    .await;

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_alter_update_on(store_type: StorageType) {
    let (mut guard, fe_pg_server) = setup_pg_server(store_type, "test_postgres_crud").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&format!("postgres://{addr}/public"))
        .await
        .unwrap();

    sqlx::query(
        "create table demo(i bigint, ts timestamp time index, d date, dt datetime, b blob)",
    )
    .execute(&pool)
    .await
    .unwrap();

    let row_before_alter = sqlx::query(
        "SELECT *
         FROM information_schema.tables WHERE table_name = $1;",
    )
    .bind("demo")
    .fetch_all(&pool)
    .await
    .unwrap();

    assert_eq!(row_before_alter.len(), 1);
    let before_row = &row_before_alter[0];

    let created_on: NaiveDateTime = before_row.get("create_time");
    let updated_on_before: NaiveDateTime = before_row.get("update_time");
    assert_eq!(created_on, updated_on_before);

    std::thread::sleep(std::time::Duration::from_millis(1100));

    sqlx::query("alter table demo add column j json;")
        .execute(&pool)
        .await
        .unwrap();

    let row_after_alter = sqlx::query(
        "SELECT *
         FROM information_schema.tables WHERE table_name = $1;",
    )
    .bind("demo")
    .fetch_all(&pool)
    .await
    .unwrap();

    assert_eq!(row_after_alter.len(), 1);
    let after_row = &row_after_alter[0];

    let updated_on_after: NaiveDateTime = after_row.get("update_time");
    assert_ne!(updated_on_before, updated_on_after);

    let _ = sqlx::query("delete from demo")
        .execute(&pool)
        .await
        .unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_postgres_crud(store_type: StorageType) {
    let (mut guard, fe_pg_server) = setup_pg_server(store_type, "test_postgres_crud").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&format!("postgres://{addr}/public"))
        .await
        .unwrap();

    sqlx::query(
        "create table demo(i bigint, ts timestamp time index, d date, dt datetime, b blob, j json)",
    )
    .execute(&pool)
    .await
    .unwrap();

    for i in 0..10 {
        let d = NaiveDate::from_yo_opt(2015, 100).unwrap();
        let dt = d.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_micros();
        let bytes = "hello".as_bytes();
        let json = serde_json::json!({
            "code": i,
            "success": true,
            "payload": {
                "features": [
                    "serde",
                    "json"
                ],
                "homepage": null
            }
        });

        sqlx::query("insert into demo values($1, $2, $3, $4, $5, $6)")
            .bind(i)
            .bind(i)
            .bind(d)
            .bind(dt)
            .bind(bytes)
            .bind(json)
            .execute(&pool)
            .await
            .unwrap();
    }

    let rows = sqlx::query("select i,d,dt,b,j from demo")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows.len(), 10);

    for (i, row) in rows.iter().enumerate() {
        let ret: i64 = row.get("i");
        let d: NaiveDate = row.get("d");
        let dt: NaiveDateTime = row.get("dt");
        let bytes: Vec<u8> = row.get("b");
        let json: serde_json::Value = row.get("j");

        assert_eq!(ret, i as i64);

        let expected_d = NaiveDate::from_yo_opt(2015, 100).unwrap();
        assert_eq!(expected_d, d);

        let expected_dt = NaiveDate::from_yo_opt(2015, 100)
            .and_then(|d| d.and_hms_opt(0, 0, 0))
            .unwrap();
        assert_eq!(expected_dt, dt);
        assert_eq!("hello".as_bytes(), bytes);

        let expected_j = serde_json::json!({
            "code": i,
            "payload": {
                "features": [
                    "serde",
                    "json"
                ],
                "homepage": null
            },
            "success": true
        });
        assert_eq!(json, expected_j);
    }

    let rows = sqlx::query("select i from demo where i=$1")
        .bind(6)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);

    for row in rows {
        let ret: i64 = row.get("i");
        assert_eq!(ret, 6);
    }

    let _ = sqlx::query("delete from demo")
        .execute(&pool)
        .await
        .unwrap();
    let rows = sqlx::query("select i from demo")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows.len(), 0);

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_mysql_slow_query(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();

    let (mut guard, fe_mysql_server) = setup_mysql_server_with_slow_query_threshold(
        store_type,
        "test_mysql_slow_query",
        Duration::from_millis(100),
    )
    .await;
    let addr = fe_mysql_server.bind_addr().unwrap().to_string();

    let pool = MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&format!("mysql://{addr}/public"))
        .await
        .unwrap();

    // The slow query should run longer than the configured threshold.
    let slow_query = "SELECT count(*) FROM generate_series(1, 50000000)";

    // Simulate a slow query.
    sqlx::query(slow_query).fetch_all(&pool).await.unwrap();

    let table = format!("{}.{}", DEFAULT_PRIVATE_SCHEMA_NAME, SLOW_QUERY_TABLE_NAME);
    let query = format!(
        "SELECT {}, {}, {}, {}, {} FROM {table} WHERE {} = ?",
        SLOW_QUERY_TABLE_COST_COLUMN_NAME,
        SLOW_QUERY_TABLE_THRESHOLD_COLUMN_NAME,
        SLOW_QUERY_TABLE_QUERY_COLUMN_NAME,
        SLOW_QUERY_TABLE_SCHEMA_NAME_COLUMN_NAME,
        SLOW_QUERY_TABLE_IS_PROMQL_COLUMN_NAME,
        SLOW_QUERY_TABLE_QUERY_COLUMN_NAME,
    );

    let row = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            // Safety: the SQL is built from test-local identifiers only.
            if let Ok(Some(row)) = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
                .bind(slow_query)
                .fetch_optional(&pool)
                .await
            {
                break row;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();

    // Check the results.
    let cost: u64 = row.get(0);
    let threshold: u64 = row.get(1);
    let query: String = row.get(2);
    let schema_name: String = row.get(3);
    let is_promql: bool = row.get(4);

    assert!(cost > 0 && threshold > 0 && cost > threshold);
    assert_eq!(query, slow_query);
    assert_eq!(schema_name, DEFAULT_SCHEMA_NAME);
    assert!(!is_promql);

    let _ = fe_mysql_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_postgres_bytea(store_type: StorageType) {
    let (mut guard, fe_pg_server) = setup_pg_server(store_type, "test_postgres_bytea").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });
    let _ = client
        .simple_query("CREATE TABLE test(b BLOB, ts TIMESTAMP TIME INDEX)")
        .await
        .unwrap();
    let _ = client
        .simple_query("INSERT INTO test VALUES(X'6162636b6c6d2aa954', 0)")
        .await
        .unwrap();
    let get_row = |mess: Vec<SimpleQueryMessage>| -> String {
        match &mess[1] {
            SimpleQueryMessage::Row(row) => row.get(0).unwrap().to_string(),
            _ => unreachable!(),
        }
    };

    let r = client.simple_query("SELECT b FROM test").await.unwrap();
    let b = get_row(r);
    assert_eq!(b, "\\x6162636b6c6d2aa954");

    let _ = client.simple_query("SET bytea_output='hex'").await.unwrap();
    let r = client.simple_query("SELECT b FROM test").await.unwrap();
    let b = get_row(r);
    assert_eq!(b, "\\x6162636b6c6d2aa954");

    let _ = client
        .simple_query("SET bytea_output='escape'")
        .await
        .unwrap();
    let r = client.simple_query("SELECT b FROM test").await.unwrap();
    let b = get_row(r);
    assert_eq!(b, "abcklm*\\251T");

    let _e = client
        .simple_query("SET bytea_output='invalid'")
        .await
        .unwrap_err();

    // binary format shall not be affected by bytea_output
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&format!("postgres://{addr}/public"))
        .await
        .unwrap();

    let row = sqlx::query("select b from test")
        .fetch_one(&pool)
        .await
        .unwrap();
    let val: Vec<u8> = row.get("b");
    assert_eq!(val, [97, 98, 99, 107, 108, 109, 42, 169, 84]);

    drop(client);
    rx.await.unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_postgres_native_histogram(store_type: StorageType) {
    use api::greptime_proto::io::prometheus::write::v2::histogram::{Count, ZeroCount};
    use api::greptime_proto::io::prometheus::write::v2::{BucketSpan, Histogram};
    use axum::http::StatusCode;
    use prost::Message;
    use servers::http::test_helpers::TestClient;
    use servers::prom_remote_write::v2::test_util as remote_write_v2;
    use servers::prom_store;

    let (mut guard, app, fe_pg_server) =
        setup_pg_server_with_prom_native_histogram(store_type, "test_postgres_native_histogram")
            .await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();
    let http_client = TestClient::new(app).await;

    // Ingest one integer-count and one float-count native histogram via
    // prometheus remote-write v2.
    let write_request = remote_write_v2::request_with_labels_and_histograms(
        vec![
            (prom_store::METRIC_NAME_LABEL, "pg_native_histogram_seconds"),
            ("job", "api"),
            ("instance", "localhost:9090"),
        ],
        vec![
            Histogram {
                count: Some(Count::CountInt(8)),
                sum: 10.0,
                schema: 1,
                zero_threshold: 0.001,
                zero_count: Some(ZeroCount::ZeroCountInt(1)),
                negative_spans: vec![BucketSpan {
                    offset: -2,
                    length: 1,
                }],
                negative_deltas: vec![1],
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 3,
                }],
                positive_deltas: vec![1, 2, -1],
                reset_hint: 2,
                timestamp: 3000,
                start_timestamp: 1500,
                ..Default::default()
            },
            Histogram {
                count: Some(Count::CountFloat(6.0)),
                sum: 20.0,
                schema: 2,
                zero_threshold: 0.002,
                zero_count: Some(ZeroCount::ZeroCountFloat(0.5)),
                positive_spans: vec![BucketSpan {
                    offset: 3,
                    length: 2,
                }],
                positive_counts: vec![2.0, 3.5],
                reset_hint: 3,
                timestamp: 4000,
                start_timestamp: 2500,
                ..Default::default()
            },
        ],
    );
    let compressed = prom_store::snappy_compress(&write_request.encode_to_vec()).unwrap();
    let res = http_client
        .post("/v1/prometheus/write")
        .header("Content-Encoding", "snappy")
        .header(
            "Content-Type",
            "application/x-protobuf;proto=io.prometheus.write.v2.Request",
        )
        .body(compressed)
        .send()
        .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });

    let rows = client
        .simple_query(
            "select greptime_native_histogram from pg_native_histogram_seconds order by greptime_timestamp",
        )
        .await
        .unwrap();
    let jsons: Vec<&str> = rows
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => row.get(0),
            _ => None,
        })
        .collect();
    assert_eq!(jsons.len(), 2);

    // The struct column is encoded as a JSON object, matching the HTTP query
    // output for the same histograms. Before the fix every row was encoded as
    // an empty struct (`{}`).
    let histogram: serde_json::Value = serde_json::from_str(jsons[0]).unwrap();
    assert_eq!(
        histogram,
        serde_json::json!({
            "count_f64": null,
            "count_i64": 8,
            "custom_values": [],
            "negative_buckets_f64": [],
            "negative_buckets_i64": [1],
            "negative_span_lengths": [1],
            "negative_span_offsets": [-2],
            "positive_buckets_f64": [],
            "positive_buckets_i64": [1, 3, 2],
            "positive_span_lengths": [3],
            "positive_span_offsets": [0],
            "reset_hint": 2,
            "schema": 1,
            "start_timestamp": 1500,
            "sum": 10.0,
            "zero_count_f64": null,
            "zero_count_i64": 1,
            "zero_threshold": 0.001
        })
    );

    let histogram: serde_json::Value = serde_json::from_str(jsons[1]).unwrap();
    assert_eq!(
        histogram,
        serde_json::json!({
            "count_f64": 6.0,
            "count_i64": null,
            "custom_values": [],
            "negative_buckets_f64": [],
            "negative_buckets_i64": [],
            "negative_span_lengths": [],
            "negative_span_offsets": [],
            "positive_buckets_f64": [2.0, 3.5],
            "positive_buckets_i64": [],
            "positive_span_lengths": [2],
            "positive_span_offsets": [3],
            "reset_hint": 3,
            "schema": 2,
            "start_timestamp": 2500,
            "sum": 20.0,
            "zero_count_f64": 0.5,
            "zero_count_i64": null,
            "zero_threshold": 0.002
        })
    );

    drop(client);
    rx.await.unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_postgres_json2_escaped_keys() -> Result<(), Box<dyn Error>> {
    let (mut guard, server) =
        setup_pg_server(StorageType::File, "test_postgres_json2_escaped_keys").await;
    let addr = server.bind_addr().ok_or("missing PostgreSQL address")?;
    let mut conn = PgConnection::connect(&format!("postgres://{addr}/public")).await?;

    let expected = json!({
        "q\"uote": "value",
        "a\\b": {"line\nbreak": [{"tab\tkey": "a\"b\\c", "ctrl\u{1}": true}]},
        "\\u0061": 42,
    });
    conn.execute(
        "CREATE TABLE t (ts TIMESTAMP TIME INDEX, attrs JSON2) WITH ('append_mode'='true')",
    )
    .await?;
    let insert = format!("INSERT INTO t VALUES (1, '{expected}')");
    conn.execute(AssertSqlSafe(insert)).await?;

    // Select the whole column so the PostgreSQL encoder must escape the keys (#10110).
    let select = "SELECT attrs FROM t";
    for flushed in [false, true] {
        if flushed {
            conn.execute("ADMIN FLUSH_TABLE('t')").await?;
        }

        // SQLx sends raw SQL via Simple Query and prepared queries via Extended Query.
        let text: JsonValue = conn
            .fetch_one(select)
            .await
            .and_then(|row| row.try_get(0))
            .map_err(|err| format!("simple query, flushed={flushed}: {err}"))?;
        assert_eq!(text, expected, "simple query, flushed={flushed}");

        let binary: JsonValue = sqlx::query_scalar(select)
            .fetch_one(&mut conn)
            .await
            .map_err(|err| format!("extended query, flushed={flushed}: {err}"))?;
        assert_eq!(binary, expected, "extended query, flushed={flushed}");
    }

    conn.close().await?;
    server.shutdown().await?;
    guard.remove_all().await;
    Ok(())
}

pub async fn test_postgres_struct_types(store_type: StorageType) {
    let (mut guard, fe_pg_server) = setup_pg_server(store_type, "test_postgres_struct_types").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });

    async fn query_one(client: &Client, sql: &str) -> String {
        let messages = client.simple_query(sql).await.unwrap();
        messages
            .iter()
            .filter_map(|message| match message {
                SimpleQueryMessage::Row(row) => row.get(0).map(|v| v.to_string()),
                _ => None,
            })
            .next()
            .unwrap()
    }

    // Struct and list-of-struct columns are serialized as JSON. View-typed
    // struct fields must not fail row extraction, and a null struct inside a
    // list stays null instead of becoming a struct of null fields.
    let row = query_one(&client, "SELECT struct(arrow_cast('abc', 'Utf8View'))").await;
    assert_eq!(row, "{\"c0\":\"abc\"}");

    // '0102' casts to its UTF-8 bytes when interpreted as BinaryView.
    let row = query_one(&client, "SELECT struct(arrow_cast('0102', 'BinaryView'))").await;
    assert_eq!(row, "{\"c0\":[48,49,48,50]}");

    let row = query_one(&client, "SELECT struct([struct(1), NULL])").await;
    assert_eq!(row, "{\"c0\":[{\"c0\":1},null]}");

    // Top-level control: the same null element in a bare list stays null too.
    let row = query_one(&client, "SELECT [struct(1), NULL]").await;
    assert_eq!(row, "[{\"c0\":1},null]");

    // Unsupported arrow field types surface as query errors instead of
    // dropping the connection.
    let error = client
        .simple_query("SELECT struct(arrow_cast('1', 'Decimal256(38, 10)'))")
        .await
        .unwrap_err();
    let message = match error.as_db_error() {
        Some(db_error) => db_error.message().to_string(),
        None => error.to_string(),
    };
    assert!(
        message.contains("Unsupported arrow data type"),
        "unexpected error message: {message}"
    );

    // The connection stays usable after the error.
    let row = query_one(&client, "SELECT struct(arrow_cast('abc', 'Utf8View'))").await;
    assert_eq!(row, "{\"c0\":\"abc\"}");

    drop(client);
    rx.await.unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_postgres_slow_query(store_type: StorageType) {
    let (mut guard, fe_pg_server) = setup_pg_server_with_slow_query_threshold(
        store_type,
        "test_postgres_slow_query",
        Duration::from_millis(100),
    )
    .await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&format!("postgres://{addr}/public"))
        .await
        .unwrap();

    let slow_query = "SELECT count(*) FROM generate_series(1, 50000000)";
    let _ = sqlx::query(slow_query).fetch_all(&pool).await.unwrap();

    let table = format!("{}.{}", DEFAULT_PRIVATE_SCHEMA_NAME, SLOW_QUERY_TABLE_NAME);
    let query = format!(
        "SELECT {}, {}, {}, {}, {} FROM {table} WHERE {} = $1",
        SLOW_QUERY_TABLE_COST_COLUMN_NAME,
        SLOW_QUERY_TABLE_THRESHOLD_COLUMN_NAME,
        SLOW_QUERY_TABLE_QUERY_COLUMN_NAME,
        SLOW_QUERY_TABLE_SCHEMA_NAME_COLUMN_NAME,
        SLOW_QUERY_TABLE_IS_PROMQL_COLUMN_NAME,
        SLOW_QUERY_TABLE_QUERY_COLUMN_NAME,
    );

    let row = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            // Safety: the SQL is built from test-local identifiers only.
            if let Ok(Some(row)) = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
                .bind(slow_query)
                .fetch_optional(&pool)
                .await
            {
                break row;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();

    let cost: Decimal = row.get(0);
    let threshold: Decimal = row.get(1);
    let query: String = row.get(2);
    let schema_name: String = row.get(3);
    let is_promql: bool = row.get(4);

    assert!(cost > 0.into() && threshold > 0.into() && cost > threshold);
    assert_eq!(query, slow_query);
    assert_eq!(schema_name, DEFAULT_SCHEMA_NAME);
    assert!(!is_promql);

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_postgres_datestyle(store_type: StorageType) {
    let (mut guard, fe_pg_server) = setup_pg_server(store_type, "test_postgres_datestyle").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();

    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });

    let validate_datestyle = |client: Client, datestyle: &str, is_valid: bool| {
        let datestyle = datestyle.to_string();
        async move {
            assert_eq!(
                client
                    .simple_query(format!("SET DATESTYLE={}", datestyle).as_str())
                    .await
                    .is_ok(),
                is_valid
            );
            client
        }
    };

    // style followed by order is valid
    let client = validate_datestyle(client, "'ISO,MDY'", true).await;

    // Mix of string and ident is valid
    let client = validate_datestyle(client, "'ISO',MDY", true).await;

    // list of string that didn't corrupt is valid
    let client = validate_datestyle(client, "'ISO,MDY','ISO,MDY'", true).await;

    // corrupted style
    let client = validate_datestyle(client, "'ISO,German'", false).await;

    // corrupted order
    let client = validate_datestyle(client, "'ISO,DMY','ISO,MDY'", false).await;

    // as long as the value is not corrupted, it's valid
    let client = validate_datestyle(client, "ISO,ISO,ISO,ISO,ISO,MDY,MDY,MDY,MDY", true).await;

    let _ = client
        .simple_query("CREATE TABLE ts_test(ts TIMESTAMP TIME INDEX)")
        .await
        .expect("CREATE TABLE ts_test ERROR");
    let _ = client
        .simple_query("CREATE TABLE date_test(d date, ts TIMESTAMP TIME INDEX)")
        .await
        .expect("CREATE TABLE date_test ERROR");

    let _ = client
        .simple_query("CREATE TABLE dt_test(dt datetime, ts TIMESTAMP TIME INDEX)")
        .await
        .expect("CREATE TABLE dt_test ERROR");

    let _ = client
        .simple_query("INSERT INTO ts_test VALUES('1997-12-17 07:37:16.123')")
        .await
        .expect("INSERT INTO ts_test ERROR");

    let _ = client
        .simple_query("INSERT INTO date_test VALUES('1997-12-17', '1997-12-17 07:37:16.123')")
        .await
        .expect("INSERT INTO date_test ERROR");

    let _ = client
        .simple_query(
            "INSERT INTO dt_test VALUES('1997-12-17 07:37:16.123', '1997-12-17 07:37:16.123')",
        )
        .await
        .expect("INSERT INTO dt_test ERROR");

    let get_row = |mess: Vec<SimpleQueryMessage>| -> String {
        match &mess[1] {
            SimpleQueryMessage::Row(row) => row.get(0).unwrap().to_string(),
            _ => unreachable!("Unexpected messages: {:?}", mess),
        }
    };

    let date = "DATE";
    let datetime = "TIMESTAMP";
    let timestamp = "TIMESTAMP";

    let iso = "ISO";
    let sql = "SQL";
    let postgres = "Postgres";
    let german = "German";

    let expected_set: HashMap<&str, HashMap<&str, HashMap<&str, &str>>> = HashMap::from([
        (
            date,
            HashMap::from([
                (
                    iso,
                    HashMap::from([
                        ("MDY", "1997-12-17"),
                        ("DMY", "1997-12-17"),
                        ("YMD", "1997-12-17"),
                    ]),
                ),
                (
                    sql,
                    HashMap::from([
                        ("MDY", "12/17/1997"),
                        ("DMY", "17/12/1997"),
                        ("YMD", "12/17/1997"),
                    ]),
                ),
                (
                    postgres,
                    HashMap::from([
                        ("MDY", "12-17-1997"),
                        ("DMY", "17-12-1997"),
                        ("YMD", "12-17-1997"),
                    ]),
                ),
                (
                    german,
                    HashMap::from([
                        ("MDY", "17.12.1997"),
                        ("DMY", "17.12.1997"),
                        ("YMD", "17.12.1997"),
                    ]),
                ),
            ]),
        ),
        (
            timestamp,
            HashMap::from([
                (
                    iso,
                    HashMap::from([
                        ("MDY", "1997-12-17 07:37:16.123000"),
                        ("DMY", "1997-12-17 07:37:16.123000"),
                        ("YMD", "1997-12-17 07:37:16.123000"),
                    ]),
                ),
                (
                    sql,
                    HashMap::from([
                        ("MDY", "12/17/1997 07:37:16.123000"),
                        ("DMY", "17/12/1997 07:37:16.123000"),
                        ("YMD", "12/17/1997 07:37:16.123000"),
                    ]),
                ),
                (
                    postgres,
                    HashMap::from([
                        ("MDY", "Wed Dec 17 07:37:16.123000 1997"),
                        ("DMY", "Wed 17 Dec 07:37:16.123000 1997"),
                        ("YMD", "Wed Dec 17 07:37:16.123000 1997"),
                    ]),
                ),
                (
                    german,
                    HashMap::from([
                        ("MDY", "17.12.1997 07:37:16.123000"),
                        ("DMY", "17.12.1997 07:37:16.123000"),
                        ("YMD", "17.12.1997 07:37:16.123000"),
                    ]),
                ),
            ]),
        ),
    ]);

    let get_expected = |ty: &str, style: &str, order: &str| {
        expected_set
            .get(ty)
            .and_then(|m| m.get(style))
            .and_then(|m2| m2.get(order))
            .unwrap()
            .to_string()
    };

    for style in ["ISO", "SQL", "Postgres", "German"] {
        for order in ["MDY", "DMY", "YMD"] {
            let _ = client
                .simple_query(&format!("SET DATESTYLE='{}', '{}'", style, order))
                .await
                .expect("SET DATESTYLE ERROR");

            let r = client.simple_query("SELECT ts FROM ts_test").await.unwrap();
            let ts = get_row(r);
            assert_eq!(
                ts,
                get_expected(timestamp, style, order),
                "style: {}, order: {}",
                style,
                order
            );

            let r = client
                .simple_query("SELECT d FROM date_test")
                .await
                .unwrap();
            let d = get_row(r);
            assert_eq!(
                d,
                get_expected(date, style, order),
                "style: {}, order: {}",
                style,
                order
            );

            let r = client.simple_query("SELECT dt FROM dt_test").await.unwrap();
            let dt = get_row(r);
            assert_eq!(
                dt,
                get_expected(datetime, style, order),
                "style: {}, order: {}",
                style,
                order
            );
        }
    }

    drop(client);
    rx.await.unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_postgres_intervalstyle(store_type: StorageType) {
    let (mut guard, fe_pg_server) =
        setup_pg_server(store_type, "test_postgres_intervalstyle").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();

    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });

    let validate_intervalstyle = |client: Client, intervalstyle: &str, is_valid: bool| {
        let intervalstyle = intervalstyle.to_string();
        async move {
            assert_eq!(
                client
                    .simple_query(format!("SET INTERVALSTYLE='{}'", intervalstyle).as_str())
                    .await
                    .is_ok(),
                is_valid,
                "testing intervalstyle {intervalstyle}"
            );
            client
        }
    };

    let get_row = |mess: Vec<SimpleQueryMessage>| -> String {
        match &mess[1] {
            SimpleQueryMessage::Row(row) => row.get(0).unwrap().to_string(),
            _ => unreachable!(),
        }
    };

    let client = validate_intervalstyle(client, "iso_8601", true).await;
    let client = validate_intervalstyle(client, "sql_standard", true).await;
    let client = validate_intervalstyle(client, "postgres", true).await;
    let client = validate_intervalstyle(client, "postgres_verbose", true).await;
    let client = validate_intervalstyle(client, "invalid_style", false).await;
    assert!(
        client
            .simple_query("SET INTERVALSTYLE = postgres")
            .await
            .is_ok()
    );
    let result = get_row(
        client
            .simple_query("SELECT INTERVAL '1 day 2 hours 3 minutes'")
            .await
            .unwrap(),
    );
    assert_eq!(result, "1 day 02:03:00");

    let expected_formats: HashMap<&str, &str> = HashMap::from([
        ("iso_8601", "P1DT2H3M"),
        ("sql_standard", "1 2:03:00"),
        ("postgres", "1 day 02:03:00"),
        ("postgres_verbose", "@ 1 day 2 hours 3 mins"),
    ]);

    for (style, expected_format) in expected_formats {
        let _ = client
            .simple_query(&format!("SET INTERVALSTYLE='{}'", style))
            .await
            .expect("SET INTERVALSTYLE ERROR");

        let interval = get_row(
            client
                .simple_query("SHOW VARIABLES intervalstyle")
                .await
                .unwrap(),
        );
        assert_eq!(interval, style);

        let result = get_row(
            client
                .simple_query("SELECT INTERVAL '1 day 2 hours 3 minutes'")
                .await
                .unwrap(),
        );
        assert_eq!(
            result, expected_format,
            "intervalstyle {}: expected '{}', got '{}'",
            style, expected_format, result
        );
    }

    drop(client);
    rx.await.unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_postgres_timezone(store_type: StorageType) {
    let (mut guard, fe_pg_server) = setup_pg_server(store_type, "test_postgres_timezone").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();

    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });

    let get_row = |mess: Vec<SimpleQueryMessage>| -> String {
        match &mess[1] {
            SimpleQueryMessage::Row(row) => row.get(0).unwrap().to_string(),
            _ => unreachable!(),
        }
    };

    let _ = client.simple_query("SET time_zone = 'UTC'").await.unwrap();
    let timezone = get_row(
        client
            .simple_query("SHOW VARIABLES time_zone")
            .await
            .unwrap(),
    );
    assert_eq!(timezone, "UTC");
    let timezone = get_row(
        client
            .simple_query("SHOW VARIABLES system_time_zone")
            .await
            .unwrap(),
    );
    assert_eq!(timezone, "UTC");
    let _ = client
        .simple_query("SET time_zone = 'Asia/Shanghai'")
        .await
        .unwrap();
    let timezone = get_row(
        client
            .simple_query("SHOW VARIABLES time_zone")
            .await
            .unwrap(),
    );
    assert_eq!(timezone, "Asia/Shanghai");
    let timezone = get_row(
        client
            .simple_query("SHOW VARIABLES system_time_zone")
            .await
            .unwrap(),
    );
    assert_eq!(timezone, "UTC");

    drop(client);
    rx.await.unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

/// Epoch millis a direct insert stores for the #3500 literal
/// `'-202168-11-16 18:40:39.918853+0000'`.
const PREPARED_INSERT_TS_MILLIS: i64 = -6441945398360082;
// Cannot round-trip through Float64, which would change the stored key.
const PREPARED_INSERT_LARGE_INT: i64 = (1 << 53) + 1;

pub async fn test_postgres_prepare_stmt_insert_literal(store_type: StorageType) {
    let (mut guard, fe_pg_server) =
        setup_pg_server(store_type, "test_postgres_prepare_stmt_insert_literal").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });

    let _ = client
        .simple_query("create table demo(i bigint primary key, ts timestamp time index)")
        .await
        .unwrap();

    // Prepared inserts must parse literals the same way a direct insert does,
    // with or without bind parameters next to them.
    let _ = client
        .simple_query("insert into demo values(0, '-202168-11-16 18:40:39.918853+0000')")
        .await
        .unwrap();
    let literal_only = client
        .prepare("insert into demo values(1, '-202168-11-16 18:40:39.918853+0000')")
        .await
        .unwrap();
    assert_eq!(client.execute(&literal_only, &[]).await.unwrap(), 1);
    let mixed = client
        .prepare("insert into demo values($1, '-202168-11-16 18:40:39.918853+0000')")
        .await
        .unwrap();
    assert_eq!(client.execute(&mixed, &[&2i64]).await.unwrap(), 1);
    let expression = client
        .prepare_typed(
            "insert into demo values(abs($1), '-202168-11-16 18:40:39.918853+0000')",
            &[tokio_postgres::types::Type::INT8],
        )
        .await
        .unwrap();
    assert_eq!(
        client
            .execute(&expression, &[&PREPARED_INSERT_LARGE_INT])
            .await
            .unwrap(),
        1
    );

    let rows = client
        .query("select i, cast(ts as bigint) from demo order by i", &[])
        .await
        .unwrap();
    let stored = rows
        .iter()
        .map(|row| (row.get::<_, i64>(0), row.get::<_, i64>(1)))
        .collect::<Vec<_>>();
    assert_eq!(
        stored,
        vec![
            (0, PREPARED_INSERT_TS_MILLIS),
            (1, PREPARED_INSERT_TS_MILLIS),
            (2, PREPARED_INSERT_TS_MILLIS),
            (PREPARED_INSERT_LARGE_INT, PREPARED_INSERT_TS_MILLIS),
        ]
    );

    drop(client);
    rx.await.unwrap();
    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_postgres_parameter_inference(store_type: StorageType) {
    let (mut guard, fe_pg_server) =
        setup_pg_server(store_type, "test_postgres_parameter_inference").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();

    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });

    // Create demo table
    let _ = client
        .simple_query("create table demo(i bigint, ts timestamp time index, d date, dt datetime)")
        .await
        .unwrap();

    let d = NaiveDate::from_yo_opt(2015, 100).unwrap();
    let dt = d.and_hms_opt(0, 0, 0).unwrap();
    let _ = client
        .execute(
            "INSERT INTO demo VALUES($1, $2, $3, $4)",
            &[&0i64, &dt, &d, &dt],
        )
        .await
        .unwrap();

    let rows = client
        .query("SELECT * FROM demo WHERE i = $1", &[&0i64])
        .await
        .unwrap();

    assert_eq!(1, rows.len());

    // Shutdown the client.
    drop(client);
    rx.await.unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

// Regression for #9553: reject the predicate before DataFusion's simplifier
// overflows the worker stack, and keep the extended-query connection usable.
pub async fn test_postgres_expression_depth(store_type: StorageType) {
    let (mut guard, server) = setup_pg_server(store_type, "test_postgres_expression_depth").await;
    let addr = server.bind_addr().unwrap();
    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();
    let connection = tokio::spawn(connection);
    client
        .simple_query(
            "CREATE TABLE depth_guard (ts TIMESTAMP TIME INDEX, v INT); \
             INSERT INTO depth_guard VALUES (0, 42)",
        )
        .await
        .unwrap();

    let query = |terms: usize| {
        let predicate = std::iter::once("CAST(v AS BIGINT) = $1".to_string())
            .chain((1..terms).map(|i| format!("CAST(v AS BIGINT) = {i}")))
            .collect::<Vec<_>>()
            .join(" OR ");
        format!("SELECT count(*) FROM depth_guard WHERE {predicate}")
    };
    let row = client.query_one(&query(64), &[&42_i64]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 1);

    for prefix in ["", "EXPLAIN ", "EXPLAIN ANALYZE "] {
        let error = client
            .query(&format!("{prefix}{}", query(512)), &[&42_i64])
            .await
            .unwrap_err();
        assert!(
            error
                .as_db_error()
                .unwrap()
                .message()
                .contains("Expression depth exceeds the maximum supported depth of 128"),
            "{error}"
        );
        let row = client.query_one("SELECT 42::BIGINT", &[]).await.unwrap();
        assert_eq!(row.get::<_, i64>(0), 42);
    }

    drop(client);
    connection.await.unwrap().unwrap();
    server.shutdown().await.unwrap();
    guard.remove_all().await;
}

pub async fn test_postgres_regclass_bind_parameter(store_type: StorageType) {
    let (mut guard, fe_pg_server) =
        setup_pg_server(store_type, "test_postgres_regclass_bind_parameter").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();

    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });

    client
        .simple_query(
            "CREATE TABLE test_adbc_app_logs (\"service\" STRING, \"message\" STRING, ts TIMESTAMP TIME INDEX)",
        )
        .await
        .unwrap();

    let pgadbc_query = "SELECT attr.attname FROM pg_catalog.pg_class AS cls \
        INNER JOIN pg_catalog.pg_attribute AS attr ON cls.oid = attr.attrelid \
        INNER JOIN pg_catalog.pg_type AS typ ON attr.atttypid = typ.oid \
        WHERE attr.attnum >= 0 AND cls.oid = $1::regclass::oid ORDER BY attr.attnum";
    let pgadbc_statement = client.prepare(pgadbc_query).await.unwrap();

    for table_name in [
        "test_adbc_app_logs",
        "\"test_adbc_app_logs\"",
        "public.test_adbc_app_logs",
        "\"public\".\"test_adbc_app_logs\"",
    ] {
        let rows = client
            .query(&pgadbc_statement, &[&table_name])
            .await
            .unwrap();
        assert!(!rows.is_empty(), "{table_name} should resolve to a table");
        assert_eq!(
            rows.iter()
                .map(|row| row.get::<_, String>(0))
                .collect::<Vec<_>>(),
            ["service", "message", "ts"]
        );
    }

    let relname_statement = client
        .prepare("SELECT cls.oid FROM pg_catalog.pg_class AS cls WHERE cls.relname = $1")
        .await
        .unwrap();
    let rows = client
        .query(&relname_statement, &[&"\"test_adbc_app_logs\""])
        .await
        .unwrap();
    assert!(rows.is_empty(), "quoted text is not a relation name");

    client
        .simple_query("CREATE DATABASE adbc_override")
        .await
        .unwrap();
    client
        .simple_query(
            "CREATE TABLE adbc_override.test_adbc_app_logs (override_column STRING, ts TIMESTAMP TIME INDEX)",
        )
        .await
        .unwrap();
    client
        .simple_query("SET search_path TO adbc_override, public")
        .await
        .unwrap();

    let rows = client
        .query(&pgadbc_statement, &[&"test_adbc_app_logs"])
        .await
        .unwrap();
    assert_eq!(rows[0].get::<_, String>(0), "override_column");

    let rows = client
        .query(&pgadbc_statement, &[&"public.test_adbc_app_logs"])
        .await
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.get::<_, String>(0))
            .collect::<Vec<_>>(),
        ["service", "message", "ts"]
    );

    client
        .simple_query("SET search_path TO public")
        .await
        .unwrap();
    client
        .simple_query("DROP TABLE adbc_override.test_adbc_app_logs")
        .await
        .unwrap();
    client
        .simple_query("DROP DATABASE adbc_override")
        .await
        .unwrap();

    drop(client);
    rx.await.unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_postgres_uint64_parameter(store_type: StorageType) {
    let (mut guard, fe_pg_server) =
        setup_pg_server(store_type, "test_postgres_uint64_parameter").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();

    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });

    let _ = client
        .simple_query("create table demo_u64(v bigint unsigned, ts timestamp time index)")
        .await
        .unwrap();

    let dt = NaiveDate::from_yo_opt(2015, 100)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap();
    let _ = client
        .execute(
            "INSERT INTO demo_u64 VALUES($1, $2)",
            &[&Decimal::from(123456u64), &dt],
        )
        .await
        .unwrap();

    let rows = client
        .query(
            "SELECT count(*) FROM demo_u64 WHERE v = $1",
            &[&Decimal::from(123456u64)],
        )
        .await
        .unwrap();

    assert_eq!(1, rows.len());
    let count: i64 = rows[0].get(0);
    assert_eq!(count, 1);

    let scalar_statement = client
        .prepare("SELECT arrow_cast($1, 'UInt64')")
        .await
        .unwrap();
    let scalar_null_statement = client
        .prepare("SELECT arrow_cast($1, 'UInt64') IS NULL")
        .await
        .unwrap();
    let array_statement = client
        .prepare("SELECT arrow_cast($1, 'List(UInt64)')")
        .await
        .unwrap();
    let array_null_statement = client
        .prepare("SELECT arrow_cast($1, 'List(UInt64)') IS NULL")
        .await
        .unwrap();

    let ordinary = Decimal::from(42);
    let max = Decimal::from_str("18446744073709551615").unwrap();
    for value in [&ordinary, &max] {
        let row = client.query_one(&scalar_statement, &[value]).await.unwrap();
        assert_eq!(*value, row.get::<_, Decimal>(0));
    }

    let scalar_null: Option<Decimal> = None;
    let row = client
        .query_one(&scalar_null_statement, &[&scalar_null])
        .await
        .unwrap();
    assert!(row.get::<_, bool>(0));

    let array_values = vec![Some(ordinary), None, Some(max)];
    let row = client
        .query_one(&array_statement, &[&array_values])
        .await
        .unwrap();
    assert_eq!(array_values, row.get::<_, Vec<Option<Decimal>>>(0));

    let array_null: Option<Vec<Option<Decimal>>> = None;
    let row = client
        .query_one(&array_null_statement, &[&array_null])
        .await
        .unwrap();
    assert!(row.get::<_, bool>(0));

    for value in [
        Decimal::from(-1),
        Decimal::from_str("18446744073709551616").unwrap(),
    ] {
        let error = client
            .query(&scalar_statement, &[&value])
            .await
            .unwrap_err();
        assert_pg_numeric_range_error(error);

        let error = client
            .query(&array_statement, &[&vec![Some(value)]])
            .await
            .unwrap_err();
        assert_pg_numeric_range_error(error);
    }

    drop(client);
    rx.await.unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

fn assert_pg_numeric_range_error(error: tokio_postgres::Error) {
    let error = error.as_db_error().expect("expected PostgreSQL user error");
    assert_eq!("22023", error.code().code());
    assert_eq!("numeric_value_out_of_range", error.message());
}

pub async fn test_postgres_extended_query_row_returning_statements(store_type: StorageType) {
    // Regression test for the tokio-postgres >= 0.7.14 DataRow/RowDescription
    // mismatch: statements answered with NoData at Describe but emitting
    // DataRows at Execute must describe their real output schema.
    let (mut guard, fe_pg_server) = setup_pg_server(store_type, "test_pg_extended_row_stmts").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();

    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });

    client
        .execute(
            "CREATE TABLE demo_metrics (ts timestamp time index, val double, host string primary key skipping index)",
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            "INSERT INTO demo_metrics (ts, host, val) VALUES (1000, 'host-a', 1.0), (2000, 'host-b', 2.0)",
            &[],
        )
        .await
        .unwrap();

    // ---- SHOW DATABASES: single `Database` column ----
    let rows = client.query("SHOW DATABASES", &[]).await.unwrap();
    assert!(!rows.is_empty());
    assert_eq!(1, rows[0].columns().len());
    assert_eq!("Database", rows[0].columns()[0].name());
    assert!(rows.iter().any(|r| r.get::<_, String>(0) == "public"));

    // ---- SHOW FULL DATABASES: `Database` + `Options` columns ----
    let rows = client.query("SHOW FULL DATABASES", &[]).await.unwrap();
    assert!(!rows.is_empty());
    assert_eq!(2, rows[0].columns().len());
    assert_eq!("Database", rows[0].columns()[0].name());
    assert_eq!("Options", rows[0].columns()[1].name());
    assert!(rows.iter().any(|r| r.get::<_, String>(0) == "public"));

    // ---- SHOW TABLES: single `Tables_in_<schema>` column ----
    let rows = client.query("SHOW TABLES", &[]).await.unwrap();
    assert!(!rows.is_empty());
    assert_eq!(1, rows[0].columns().len());
    assert_eq!("Tables_in_public", rows[0].columns()[0].name());
    assert!(rows.iter().any(|r| r.get::<_, String>(0) == "demo_metrics"));

    // ---- SHOW FULL TABLES: `Tables_in_<schema>` + `Table_type` columns ----
    let rows = client.query("SHOW FULL TABLES", &[]).await.unwrap();
    assert!(!rows.is_empty());
    assert_eq!(2, rows[0].columns().len());
    assert_eq!("Tables_in_public", rows[0].columns()[0].name());
    assert_eq!("Table_type", rows[0].columns()[1].name());

    // ---- SHOW VIEWS / SHOW FLOWS: empty results, still described with one column ----
    let rows = client.query("SHOW VIEWS", &[]).await.unwrap();
    assert!(rows.is_empty());
    let stmt = client.prepare("SHOW VIEWS").await.unwrap();
    assert_eq!(1, stmt.columns().len());
    assert_eq!("Views", stmt.columns()[0].name());
    let rows = client.query("SHOW FLOWS", &[]).await.unwrap();
    assert!(rows.is_empty());
    let stmt = client.prepare("SHOW FLOWS").await.unwrap();
    assert_eq!(1, stmt.columns().len());
    assert_eq!("Flows", stmt.columns()[0].name());

    // ---- SHOW TABLE STATUS: fixed eighteen-column schema ----
    let rows = client.query("SHOW TABLE STATUS", &[]).await.unwrap();
    assert!(!rows.is_empty());
    let names: Vec<&str> = rows[0].columns().iter().map(|c| c.name()).collect();
    assert_eq!(
        vec![
            "Name",
            "Engine",
            "Version",
            "Row_format",
            "Rows",
            "Avg_row_length",
            "Data_length",
            "Max_data_length",
            "Index_length",
            "Data_free",
            "Auto_increment",
            "Create_time",
            "Update_time",
            "Check_time",
            "Collation",
            "Checksum",
            "Create_options",
            "Comment",
        ],
        names
    );

    // ---- SHOW COLUMNS / SHOW FULL COLUMNS ----
    let rows = client
        .query("SHOW COLUMNS FROM demo_metrics", &[])
        .await
        .unwrap();
    assert_eq!(3, rows.len());
    let names: Vec<&str> = rows[0].columns().iter().map(|c| c.name()).collect();
    assert_eq!(
        vec![
            "Field",
            "Type",
            "Null",
            "Key",
            "Default",
            "Extra",
            "Greptime_type"
        ],
        names
    );
    let rows = client
        .query("SHOW FULL COLUMNS FROM demo_metrics", &[])
        .await
        .unwrap();
    assert_eq!(10, rows[0].columns().len());

    // ---- SHOW CHARSET / SHOW COLLATION ----
    let rows = client.query("SHOW CHARSET", &[]).await.unwrap();
    assert!(!rows.is_empty());
    assert_eq!(4, rows[0].columns().len());
    let rows = client.query("SHOW COLLATION", &[]).await.unwrap();
    assert!(!rows.is_empty());
    assert_eq!(6, rows[0].columns().len());

    // ---- SHOW INDEX: fixed fifteen-column schema ----
    let rows = client
        .query("SHOW INDEX IN demo_metrics", &[])
        .await
        .unwrap();
    assert!(!rows.is_empty());
    let names: Vec<&str> = rows[0].columns().iter().map(|c| c.name()).collect();
    assert_eq!(
        vec![
            "Table",
            "Non_unique",
            "Key_name",
            "Seq_in_index",
            "Column_name",
            "Collation",
            "Cardinality",
            "Sub_part",
            "Packed",
            "Null",
            "Index_type",
            "Comment",
            "Index_comment",
            "Visible",
            "Expression",
        ],
        names
    );

    // ---- SHOW REGION ----
    let rows = client
        .query("SHOW REGION IN demo_metrics", &[])
        .await
        .unwrap();
    assert!(!rows.is_empty());
    assert_eq!(4, rows[0].columns().len());

    // ---- SHOW SEARCH_PATH: single string column ----
    let rows = client.query("SHOW SEARCH_PATH", &[]).await.unwrap();
    assert_eq!(1, rows.len());
    assert_eq!(1, rows[0].columns().len());
    assert_eq!("search_path", rows[0].columns()[0].name());
    assert_eq!("public", rows[0].get::<_, String>(0));

    // ---- SHOW VARIABLES: single column named after the variable ----
    let rows = client.query("SHOW VARIABLES timezone", &[]).await.unwrap();
    assert_eq!(1, rows.len());
    assert_eq!(1, rows[0].columns().len());
    assert_eq!("TIMEZONE", rows[0].columns()[0].name());
    let _ = rows[0].get::<_, String>(0);
    let rows = client
        .query("SHOW VARIABLES \"query.parallelism\"", &[])
        .await
        .unwrap();
    assert_eq!("query.parallelism", rows[0].columns()[0].name());

    // ---- SHOW CREATE TABLE: `Table` + `Create Table` columns ----
    let rows = client
        .query("SHOW CREATE TABLE demo_metrics", &[])
        .await
        .unwrap();
    let names: Vec<&str> = rows[0].columns().iter().map(|c| c.name()).collect();
    assert_eq!(vec!["Table", "Create Table"], names);

    // ---- DESCRIBE TABLE: fixed six-column string schema ----
    let rows = client
        .query("DESCRIBE TABLE demo_metrics", &[])
        .await
        .unwrap();
    assert_eq!(3, rows.len());
    let names: Vec<&str> = rows[0].columns().iter().map(|c| c.name()).collect();
    assert_eq!(
        vec!["Column", "Type", "Key", "Null", "Default", "Semantic Type"],
        names
    );
    // first column of each row is the column name; ensure values decode as TEXT
    let columns: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    assert!(columns.contains(&"ts".to_string()));
    assert!(columns.contains(&"val".to_string()));
    assert!(columns.contains(&"host".to_string()));

    // ---- ADMIN function: single column named after the statement ----
    let rows = client
        .query("ADMIN flush_table('demo_metrics')", &[])
        .await
        .unwrap();
    assert_eq!(1, rows.len());
    assert_eq!(1, rows[0].columns().len());
    assert!(rows[0].columns()[0].name().contains("flush_table"));

    // ---- TQL EVAL / EXPLAIN / ANALYZE: described from the planned query ----
    let rows = client
        .query("TQL EVAL (0, 3000, '1s') demo_metrics", &[])
        .await
        .unwrap();
    assert!(!rows.is_empty());
    let names: Vec<&str> = rows[0].columns().iter().map(|c| c.name()).collect();
    assert_eq!(vec!["ts", "val", "host"], names);

    let rows = client
        .query("TQL EXPLAIN (0, 3000, '1s') demo_metrics", &[])
        .await
        .unwrap();
    assert!(!rows.is_empty());
    assert_eq!(2, rows[0].columns().len());

    let rows = client
        .query("TQL ANALYZE (0, 3000, '1s') demo_metrics", &[])
        .await
        .unwrap();
    assert!(!rows.is_empty());
    assert_eq!(3, rows[0].columns().len());

    // FORMAT JSON variants keep working through the plan-based execution path
    let rows = client
        .query("TQL EXPLAIN FORMAT JSON (0, 3000, '1s') demo_metrics", &[])
        .await
        .unwrap();
    assert!(!rows.is_empty());
    let rows = client
        .query("TQL ANALYZE FORMAT JSON (0, 3000, '1s') demo_metrics", &[])
        .await
        .unwrap();
    assert!(!rows.is_empty());

    // ---- TRUNCATE: no rows when it waits, the procedure ID when it doesn't ----
    client
        .execute(
            "CREATE TABLE truncate_demo (ts timestamp time index, val double)",
            &[],
        )
        .await
        .unwrap();
    client
        .execute("INSERT INTO truncate_demo VALUES (1000, 1.0)", &[])
        .await
        .unwrap();
    let rows = client
        .query("TRUNCATE TABLE truncate_demo", &[])
        .await
        .unwrap();
    assert!(rows.is_empty());
    client
        .execute("INSERT INTO truncate_demo VALUES (2000, 2.0)", &[])
        .await
        .unwrap();
    let rows = client
        .query("TRUNCATE TABLE truncate_demo WITH (wait = false)", &[])
        .await
        .unwrap();
    assert_eq!(1, rows.len());
    let names: Vec<&str> = rows[0].columns().iter().map(|c| c.name()).collect();
    assert_eq!(vec!["Procedure ID"], names);
    assert!(!rows[0].get::<_, String>(0).is_empty());
    // The submitted procedure still truncates the table.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let row = client
                .query_one("SELECT count(*) FROM truncate_demo", &[])
                .await
                .unwrap();
            if row.get::<_, i64>(0) == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();

    // ---- the same statements also work over the simple query protocol ----
    for sql in [
        "SHOW DATABASES",
        "SHOW FULL TABLES",
        "SHOW TABLE STATUS",
        "SHOW COLUMNS FROM demo_metrics",
        "SHOW CHARSET",
        "SHOW COLLATION",
        "SHOW INDEX IN demo_metrics",
        "SHOW REGION IN demo_metrics",
        "SHOW SEARCH_PATH",
        "DESCRIBE TABLE demo_metrics",
        "ADMIN flush_table('demo_metrics')",
        "TQL EVAL (0, 3000, '1s') demo_metrics",
    ] {
        let msgs = client.simple_query(sql).await.unwrap();
        assert!(
            msgs.iter().any(|m| matches!(m, SimpleQueryMessage::Row(_))),
            "simple query {sql} should return rows"
        );
    }

    drop(client);
    rx.await.unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_postgres_explain_bind_parameter(store_type: StorageType) {
    // Regression test for #8029: EXPLAIN / EXPLAIN ANALYZE must accept bind
    // parameters over the Postgres extended query protocol.
    let (mut guard, fe_pg_server) =
        setup_pg_server(store_type, "test_postgres_explain_bind_parameter").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();

    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });

    let _ = client
        .simple_query(
            "create table t (k varchar(36) not null, ts timestamp(3) not null, time index(ts))",
        )
        .await
        .unwrap();
    let _ = client
        .simple_query("insert into t (k, ts) values ('a', 1), ('b', 2), ('c', 3)")
        .await
        .unwrap();

    // Sanity check: the underlying SELECT with a bind parameter works.
    let rows = client
        .query("SELECT k FROM t WHERE k = $1", &[&"a"])
        .await
        .unwrap();
    assert_eq!(1, rows.len());

    // EXPLAIN with a bind parameter must succeed.
    let rows = client
        .query("EXPLAIN SELECT k FROM t WHERE k = $1", &[&"a"])
        .await
        .unwrap();
    assert!(!rows.is_empty(), "EXPLAIN should produce at least one row");

    // EXPLAIN ANALYZE with a bind parameter must also succeed.
    let rows = client
        .query("EXPLAIN ANALYZE SELECT k FROM t WHERE k = $1", &[&"a"])
        .await
        .unwrap();
    assert!(
        !rows.is_empty(),
        "EXPLAIN ANALYZE should produce at least one row"
    );

    drop(client);
    rx.await.unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_mysql_async_timestamp(store_type: StorageType) {
    use mysql_async::prelude::*;
    use time::PrimitiveDateTime;

    #[derive(Debug)]
    struct CpuMetric {
        hostname: String,
        environment: String,
        usage_user: f64,
        usage_system: f64,
        usage_idle: f64,
        ts: i64,
    }

    impl CpuMetric {
        fn new(
            hostname: String,
            environment: String,
            usage_user: f64,
            usage_system: f64,
            usage_idle: f64,
            ts: i64,
        ) -> Self {
            Self {
                hostname,
                environment,
                usage_user,
                usage_system,
                usage_idle,
                ts,
            }
        }
    }
    common_telemetry::init_default_ut_logging();

    let (mut guard, fe_mysql_server) =
        setup_mysql_server(store_type, "test_mysql_async_timestamp").await;
    let addr = fe_mysql_server.bind_addr().unwrap().to_string();

    let url = format!("mysql://{addr}/public");
    let opts = mysql_async::Opts::from_url(&url).unwrap();
    let mut conn = mysql_async::Conn::new(opts)
        .await
        .expect("create connection failure");

    r"CREATE TABLE IF NOT EXISTS cpu_metrics (
    hostname STRING,
    environment STRING,
    usage_user DOUBLE,
    usage_system DOUBLE,
    usage_idle DOUBLE,
    ts TIMESTAMP,
    TIME INDEX(ts),
    PRIMARY KEY(hostname, environment)
);"
    .ignore(&mut conn)
    .await
    .expect("create table failure");

    let metrics = [
        CpuMetric::new(
            "host0".into(),
            "test".into(),
            32f64,
            3f64,
            4f64,
            1680307200050,
        ),
        CpuMetric::new(
            "host1".into(),
            "test".into(),
            29f64,
            32f64,
            50f64,
            1680307200050,
        ),
        CpuMetric::new(
            "host0".into(),
            "test".into(),
            32f64,
            3f64,
            4f64,
            1680307260050,
        ),
        CpuMetric::new(
            "host1".into(),
            "test".into(),
            29f64,
            32f64,
            50f64,
            1680307260050,
        ),
        CpuMetric::new(
            "host0".into(),
            "test".into(),
            32f64,
            3f64,
            4f64,
            1680307320050,
        ),
        CpuMetric::new(
            "host1".into(),
            "test".into(),
            29f64,
            32f64,
            50f64,
            1680307320050,
        ),
    ];

    r"INSERT INTO cpu_metrics (hostname, environment, usage_user, usage_system, usage_idle, ts)
      VALUES (:hostname, :environment, :usage_user, :usage_system, :usage_idle, :ts)"
        .with(metrics.iter().map(|metric| {
            params! {
                "hostname" => &metric.hostname,
                "environment" => &metric.environment,
                "usage_user" => metric.usage_user,
                "usage_system" => metric.usage_system,
                "usage_idle" => metric.usage_idle,
                "ts" => metric.ts,
            }
        }))
        .batch(&mut conn)
        .await
        .expect("insert data failure");

    // query data
    let loaded_metrics = "SELECT * FROM cpu_metrics"
        .with(())
        .map(
            &mut conn,
            |(hostname, environment, usage_user, usage_system, usage_idle, raw_ts): (
                String,
                String,
                f64,
                f64,
                f64,
                PrimitiveDateTime,
            )| {
                let ts = raw_ts.assume_utc().unix_timestamp() * 1000;
                CpuMetric::new(
                    hostname,
                    environment,
                    usage_user,
                    usage_system,
                    usage_idle,
                    ts,
                )
            },
        )
        .await
        .expect("query data failure");
    assert_eq!(loaded_metrics.len(), 6);

    let _ = fe_mysql_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_mysql_prepare_stmt_insert_timestamp(store_type: StorageType) {
    let (mut guard, server) =
        setup_mysql_server(store_type, "test_mysql_prepare_stmt_insert_timestamp").await;
    let addr = server.bind_addr().unwrap().to_string();

    let pool = MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&format!("mysql://{addr}/public"))
        .await
        .unwrap();

    sqlx::query("create table demo(i bigint, ts timestamp time index)")
        .execute(&pool)
        .await
        .unwrap();

    // Valid timestamp binary encoding: https://mariadb.com/kb/en/resultset-row/#timestamp-binary-encoding

    // Timestamp data length = 4, year-month-day(ymd) only:
    sqlx::query("insert into demo values(?, ?)")
        .bind(0)
        .bind(
            NaiveDate::from_ymd_opt(2023, 12, 19)
                // Though hour, minute and second are provided, `sqlx` will not encode them if they are all zeroes,
                // which is just what we desire here.
                // See https://github.com/launchbadge/sqlx/blob/bb064e3789d68ad4e9affe7cba34944abb000f72/sqlx-core/src/mysql/types/chrono.rs#L186C22-L186C22
                .and_then(|x| x.and_hms_opt(0, 0, 0))
                .unwrap(),
        )
        .execute(&pool)
        .await
        .unwrap();

    // Timestamp data length = 7, ymd and hour-minute-second(hms):
    sqlx::query("insert into demo values(?, ?)")
        .bind(1)
        .bind(
            NaiveDate::from_ymd_opt(2023, 12, 19)
                .and_then(|x| x.and_hms_opt(13, 19, 1))
                .unwrap(),
        )
        .execute(&pool)
        .await
        .unwrap();

    // Timestamp data length = 11, ymd, hms and microseconds:
    sqlx::query("insert into demo values(?, ?)")
        .bind(2)
        .bind(
            NaiveDate::from_ymd_opt(2023, 12, 19)
                .and_then(|x| x.and_hms_micro_opt(13, 20, 1, 123456))
                .unwrap(),
        )
        .execute(&pool)
        .await
        .unwrap();

    let rows = sqlx::query("select i, ts from demo order by i")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows.len(), 3);

    let x: DateTime<Utc> = rows[0].get("ts");
    assert_eq!(x.to_string(), "2023-12-19 00:00:00 UTC");

    let x: DateTime<Utc> = rows[1].get("ts");
    assert_eq!(x.to_string(), "2023-12-19 13:19:01 UTC");

    let x: DateTime<Utc> = rows[2].get("ts");
    assert_eq!(x.to_string(), "2023-12-19 13:20:01.123 UTC");

    // Microsecond columns keep the sub-millisecond part.
    sqlx::query("create table demo_us(i bigint, ts timestamp(6) time index)")
        .execute(&pool)
        .await
        .unwrap();
    for (i, micros) in [(0, 123100), (1, 123200)] {
        sqlx::query("insert into demo_us values(?, ?)")
            .bind(i)
            .bind(
                NaiveDate::from_ymd_opt(2023, 12, 19)
                    .and_then(|x| x.and_hms_micro_opt(13, 20, 1, micros))
                    .unwrap(),
            )
            .execute(&pool)
            .await
            .unwrap();
    }
    let rows = sqlx::query("select i, ts from demo_us order by i")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    let x: DateTime<Utc> = rows[0].get("ts");
    assert_eq!(x.to_string(), "2023-12-19 13:20:01.123100 UTC");
    let x: DateTime<Utc> = rows[1].get("ts");
    assert_eq!(x.to_string(), "2023-12-19 13:20:01.123200 UTC");

    let _ = server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_mysql_prepare_stmt_insert_literal(store_type: StorageType) {
    let (mut guard, server) =
        setup_mysql_server(store_type, "test_mysql_prepare_stmt_insert_literal").await;
    let addr = server.bind_addr().unwrap().to_string();

    let pool = MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&format!("mysql://{addr}/public"))
        .await
        .unwrap();

    sqlx::query("create table demo(i bigint primary key, ts timestamp time index)")
        .execute(&pool)
        .await
        .unwrap();

    // Prepared inserts must parse literals the same way a direct insert does,
    // with or without bind parameters next to them. `sqlx::query` prepares.
    let unprepared = pool
        .execute("insert into demo values(0, '-202168-11-16 18:40:39.918853+0000')")
        .await
        .unwrap();
    assert_eq!(unprepared.rows_affected(), 1);
    let literal_only =
        sqlx::query("insert into demo values(1, '-202168-11-16 18:40:39.918853+0000')")
            .execute(&pool)
            .await
            .unwrap();
    assert_eq!(literal_only.rows_affected(), 1);
    let mixed = sqlx::query("insert into demo values(?, '-202168-11-16 18:40:39.918853+0000')")
        .bind(2i64)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(mixed.rows_affected(), 1);
    let expression =
        sqlx::query("insert into demo values(abs(?), '-202168-11-16 18:40:39.918853+0000')")
            .bind(PREPARED_INSERT_LARGE_INT)
            .execute(&pool)
            .await
            .unwrap();
    assert_eq!(expression.rows_affected(), 1);

    // Year -202168 cannot be encoded as a MySQL DATETIME, so read epoch millis.
    let rows = sqlx::query("select i, cast(ts as bigint) as ts_millis from demo order by i")
        .fetch_all(&pool)
        .await
        .unwrap();
    let stored = rows
        .iter()
        .map(|row| (row.get::<i64, _>("i"), row.get::<i64, _>("ts_millis")))
        .collect::<Vec<_>>();
    assert_eq!(
        stored,
        vec![
            (0, PREPARED_INSERT_TS_MILLIS),
            (1, PREPARED_INSERT_TS_MILLIS),
            (2, PREPARED_INSERT_TS_MILLIS),
            (PREPARED_INSERT_LARGE_INT, PREPARED_INSERT_TS_MILLIS),
        ]
    );

    let _ = server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_mysql_prepare_stmt_timezone(store_type: StorageType) {
    let (mut guard, server) =
        setup_mysql_server(store_type, "test_mysql_prepare_stmt_timezone").await;
    let addr = server.bind_addr().unwrap().to_string();

    let mut conn = MySqlConnection::connect(&format!("mysql://{addr}/public"))
        .await
        .unwrap();

    conn.execute("create table demo(i bigint, ts timestamp time index)")
        .await
        .unwrap();
    conn.execute("SET time_zone = 'Asia/Shanghai'")
        .await
        .unwrap();

    // Server-side prepared statement: the binary DATETIME parameter must be
    // interpreted in the session timezone.
    sqlx::query("insert into demo values(?, ?)")
        .bind(1)
        .bind(
            NaiveDate::from_ymd_opt(2026, 8, 13)
                .and_then(|x| x.and_hms_opt(8, 0, 0))
                .unwrap(),
        )
        .execute(&mut conn)
        .await
        .unwrap();

    // Text protocol with an equivalent timezone-less literal one hour later.
    sqlx::query("insert into demo values(2, '2026-08-13 09:00:00')")
        .execute(&mut conn)
        .await
        .unwrap();

    // Timestamps are read back in the session timezone, and sqlx parses the
    // timezone-less wire representation as UTC.
    let rows = sqlx::query("select i, ts from demo order by i")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    let ts: DateTime<Utc> = rows[0].get("ts");
    assert_eq!(ts.to_string(), "2026-08-13 08:00:00 UTC");
    let ts: DateTime<Utc> = rows[1].get("ts");
    assert_eq!(ts.to_string(), "2026-08-13 09:00:00 UTC");

    // The prepared predicate compares the same instant as the text literal.
    let rows = sqlx::query("select i from demo where ts = ? order by i")
        .bind(
            NaiveDate::from_ymd_opt(2026, 8, 13)
                .and_then(|x| x.and_hms_opt(8, 0, 0))
                .unwrap(),
        )
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<i64, _>("i"), 1);

    let rows = sqlx::query("select i from demo where ts = '2026-08-13 08:00:00'")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<i64, _>("i"), 1);

    let _ = server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_mysql_federated_prepare_stmt(store_type: StorageType) {
    common_telemetry::init_default_ut_logging();

    let (mut guard, fe_mysql_server) =
        setup_mysql_server(store_type, "test_mysql_federated_prepare_stmt").await;
    let addr = fe_mysql_server.bind_addr().unwrap().to_string();

    let pool = MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&format!("mysql://{addr}/public"))
        .await
        .unwrap();

    // sqlx::query uses binary prepared statement protocol (COM_STMT_PREPARE + COM_STMT_EXECUTE)
    // "SELECT @@version_comment" is a federated query matched by federated::check
    let rows = sqlx::query("SELECT @@version_comment")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    let val: String = rows[0].get(0);
    assert!(val.contains("GreptimeDB"));

    // "SET NAMES utf8" is another federated pattern
    sqlx::query("SET NAMES utf8").execute(&pool).await.unwrap();

    // "SELECT @@tx_isolation" is a federated variable query
    let rows = sqlx::query("SELECT @@tx_isolation")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    let val: String = rows[0].get(0);
    assert_eq!(val, "REPEATABLE-READ");

    let _ = fe_mysql_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_mysql_prepare_tql_and_show(store_type: StorageType) {
    // `do_describe` now plans TQL and information-schema-backed SHOW
    // statements, so MySQL prepared statements derive their column metadata
    // from the planned query and execute the plan directly. This exercises
    // that path end-to-end.
    common_telemetry::init_default_ut_logging();

    let (mut guard, fe_mysql_server) =
        setup_mysql_server(store_type, "test_mysql_prepare_tql_and_show").await;
    let addr = fe_mysql_server.bind_addr().unwrap().to_string();

    let pool = MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&format!("mysql://{addr}/public"))
        .await
        .unwrap();

    sqlx::query(
        "CREATE TABLE demo_metrics (ts timestamp time index, val double, host string primary key)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO demo_metrics (ts, host, val) VALUES (1000, 'host-a', 1.0), (2000, 'host-b', 2.0)")
        .execute(&pool)
        .await
        .unwrap();

    // sqlx::query uses the binary prepared statement protocol
    // (COM_STMT_PREPARE + COM_STMT_EXECUTE).
    let rows = sqlx::query("TQL EVAL (0, 3000, '1s') demo_metrics")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(!rows.is_empty());
    assert_eq!(3, rows[0].columns().len());

    let rows = sqlx::query("TQL ANALYZE (0, 3000, '1s') demo_metrics")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(!rows.is_empty());

    // SHOW statements share the same describe path; prepared SHOW FULL
    // TABLES must report both columns.
    let rows = sqlx::query("SHOW TABLES").fetch_all(&pool).await.unwrap();
    assert!(!rows.is_empty());
    assert_eq!(1, rows[0].columns().len());

    let rows = sqlx::query("SHOW FULL TABLES")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(!rows.is_empty());
    assert_eq!(2, rows[0].columns().len());

    let rows = sqlx::query("SHOW DATABASES")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(!rows.is_empty());
    assert_eq!(1, rows[0].columns().len());

    let _ = fe_mysql_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_postgres_array_types(store_type: StorageType) {
    let (mut guard, fe_pg_server) = setup_pg_server(store_type, "test_postgres_array_types").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();

    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });

    let rows = client
        .query(
            "SELECT arrow_cast(1, 'List(Int8)'), arrow_cast('tom', 'List(Utf8)'), arrow_cast(3.14, 'List(Float32)'), arrow_cast('2023-01-02T12:53:02', 'List(Timestamp(Millisecond, None))')",
            &[],
        )
        .await
        .unwrap();

    assert_eq!(1, rows.len());

    // Shutdown the client.
    drop(client);
    rx.await.unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

pub async fn test_declare_fetch_close_cursor(store_type: StorageType) {
    let (mut guard, fe_pg_server) =
        setup_pg_server(store_type, "test_declare_fetch_close_cursor").await;
    let addr = fe_pg_server.bind_addr().unwrap().to_string();

    let (client, connection) = tokio_postgres::connect(&format!("postgres://{addr}/public"), NoTls)
        .await
        .unwrap();

    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        connection.await.unwrap();
        tx.send(()).unwrap();
    });

    client
        .execute(
            "DECLARE c1 CURSOR FOR SELECT * FROM numbers WHERE number > 2 LIMIT 50::bigint",
            &[],
        )
        .await
        .expect("declare cursor");

    // duplicated cursor
    assert!(
        client
            .execute("DECLARE c1 CURSOR FOR SELECT 1", &[],)
            .await
            .is_err()
    );

    let rows = client.query("FETCH 5 FROM c1", &[]).await.unwrap();
    assert_eq!(5, rows.len());

    let rows = client.query("FETCH 100 FROM c1", &[]).await.unwrap();
    assert_eq!(45, rows.len());

    let rows = client.query("FETCH 100 FROM c1", &[]).await.unwrap();
    assert_eq!(0, rows.len());

    client.execute("CLOSE c1", &[]).await.expect("close cursor");

    // cursor not found
    let result = client.query("FETCH 100 FROM c1", &[]).await;
    assert!(result.is_err());

    client
        .execute(
            "DECLARE c2 CURSOR FOR SELECT * FROM numbers WHERE number < 0",
            &[],
        )
        .await
        .expect("declare cursor");

    let rows = client.query("FETCH 5 FROM c2", &[]).await.unwrap();
    assert_eq!(0, rows.len());

    client.execute("CLOSE c2", &[]).await.expect("close cursor");

    // Shutdown the client.
    drop(client);
    rx.await.unwrap();

    let _ = fe_pg_server.shutdown().await;
    guard.remove_all().await;
}

/// Keeps SQL and input rows fixed while changing only the selected batching protocols.
#[tokio::test(flavor = "multi_thread")]
async fn test_sql_batcher_alignment() {
    use common_telemetry::{dump_metrics, info, init_default_ut_logging};
    use frontend::service_config::BatcherOptions;
    use frontend_server::FrontendServerBuilder;
    use servers::batcher::BatchingProtocol;
    use servers::mysql::server::MYSQL_SERVER;
    use tests_integration::standalone::GreptimeDbStandaloneBuilder;

    fn flushes() -> u64 {
        dump_metrics()
            .unwrap()
            .lines()
            .find_map(|line| {
                line.strip_prefix("greptime_table_batcher_flush_total ")
                    .map(|value| value.parse().unwrap())
            })
            .unwrap_or(0)
    }

    init_default_ut_logging();
    for protocols in [
        vec![],
        vec![BatchingProtocol::Mysql],
        vec![BatchingProtocol::Postgres],
        vec![BatchingProtocol::Mysql, BatchingProtocol::Postgres],
    ] {
        let mysql_enabled = protocols.contains(&BatchingProtocol::Mysql);
        let pg_enabled = protocols.contains(&BatchingProtocol::Postgres);
        let mut instance = GreptimeDbStandaloneBuilder::new("sql_batcher_alignment")
            .with_table_batcher(BatcherOptions {
                protocols,
                pending_rows_flush_interval: Duration::from_millis(10),
                ..Default::default()
            })
            .build()
            .await;
        let mut opts = instance.opts.clone();
        opts.http.addr = "127.0.0.1:0".into();
        opts.grpc.bind_addr = "127.0.0.1:0".into();
        opts.mysql.addr = "127.0.0.1:0".into();
        opts.postgres.addr = "127.0.0.1:0".into();
        let mut servers =
            FrontendServerBuilder::new(opts, instance.fe_instance().clone(), Default::default())
                .build()
                .unwrap();
        servers.start_all().await.unwrap();
        let mysql_url = format!("mysql://{}/public", servers.addr(MYSQL_SERVER).unwrap());
        let mut mysql = MySqlConnection::connect(&mysql_url).await.unwrap();
        let (pg, connection) = tokio_postgres::connect(
            &format!(
                "postgres://{}/public",
                servers.addr("POSTGRES_SERVER").unwrap()
            ),
            NoTls,
        )
        .await
        .unwrap();
        let pg_task = tokio::spawn(async move { connection.await.unwrap() });

        for round in 0..2 {
            mysql.execute("CREATE TABLE batch_sql (ts TIMESTAMP TIME INDEX, host STRING PRIMARY KEY, val INT DEFAULT 7)").await.unwrap();
            let started = std::time::Instant::now();
            let before = flushes();
            // COM_QUERY and COM_STMT_EXECUTE must both opt in.
            assert_eq!(
                mysql
                    .execute("INSERT INTO batch_sql (ts, host) VALUES (0, 'a')")
                    .await
                    .unwrap()
                    .rows_affected(),
                1
            );
            assert_eq!(
                sqlx::query("INSERT INTO batch_sql VALUES (0, ?, ?)")
                    .persistent(false)
                    .bind("b")
                    .bind(8_i32)
                    .execute(&mut mysql)
                    .await
                    .unwrap()
                    .rows_affected(),
                1
            );
            assert_eq!(flushes() - before, if mysql_enabled { 2 } else { 0 });

            let before = flushes();
            let result = pg
                .simple_query("INSERT INTO batch_sql (ts, host) VALUES (0, 'c')")
                .await
                .unwrap();
            assert!(matches!(
                result.as_slice(),
                [SimpleQueryMessage::CommandComplete(1)]
            ));
            let statement = pg
                .prepare("INSERT INTO batch_sql VALUES (0, $1, $2)")
                .await
                .unwrap();
            assert_eq!(pg.execute(&statement, &[&"d", &9_i32]).await.unwrap(), 1);
            assert_eq!(flushes() - before, if pg_enabled { 2 } else { 0 });

            // Independent connections can submit to the same worker concurrently.
            let (mysql_result, pg_result) = tokio::join!(
                mysql.execute("INSERT INTO batch_sql VALUES (0, 'e', 10)"),
                pg.simple_query("INSERT INTO batch_sql VALUES (0, 'f', 11)")
            );
            assert_eq!(mysql_result.unwrap().rows_affected(), 1);
            assert!(matches!(
                pg_result.unwrap().as_slice(),
                [SimpleQueryMessage::CommandComplete(1)]
            ));

            // Errors must reach the client without affecting later requests.
            assert!(
                mysql
                    .execute("INSERT INTO batch_sql (missing) VALUES (1)")
                    .await
                    .is_err()
            );
            assert!(
                pg.simple_query("INSERT INTO batch_sql (missing) VALUES (1)")
                    .await
                    .is_err()
            );
            let expected = vec![
                ("a".to_string(), 7_i32),
                ("b".to_string(), 8),
                ("c".to_string(), 7),
                ("d".to_string(), 9),
                ("e".to_string(), 10),
                ("f".to_string(), 11),
            ];
            // No polling: successful protocol responses guarantee visibility.
            let rows: Vec<(String, i32)> =
                sqlx::query_as("SELECT host, val FROM batch_sql ORDER BY host")
                    .persistent(false)
                    .fetch_all(&mut mysql)
                    .await
                    .unwrap();
            assert_eq!(rows, expected);
            let rows: Vec<(String, i32)> = pg
                .query("SELECT host, val FROM batch_sql ORDER BY host", &[])
                .await
                .unwrap()
                .iter()
                .map(|row| (row.get(0), row.get(1)))
                .collect();
            assert_eq!(rows, expected);

            mysql.execute("CREATE TABLE batch_copy (ts TIMESTAMP TIME INDEX, host STRING PRIMARY KEY, val INT)").await.unwrap();
            assert_eq!(
                mysql
                    .execute("INSERT INTO batch_copy SELECT * FROM batch_sql")
                    .await
                    .unwrap()
                    .rows_affected(),
                6
            );
            let rows: Vec<(String, i32)> =
                sqlx::query_as("SELECT host, val FROM batch_copy ORDER BY host")
                    .persistent(false)
                    .fetch_all(&mut mysql)
                    .await
                    .unwrap();
            assert_eq!(rows, expected);
            info!(
                "sql_batcher_alignment mysql={mysql_enabled} postgres={pg_enabled} round={round} elapsed={:?}",
                started.elapsed()
            );
            mysql.execute("DROP TABLE batch_sql").await.unwrap();
            mysql.execute("DROP TABLE batch_copy").await.unwrap();
        }
        mysql.close().await.unwrap();
        drop(pg);
        pg_task.await.unwrap();
        servers.shutdown_all().await.unwrap();
        instance.guard.remove_all().await;
    }
}

/// COPY FROM STDIN must route through the pending-rows batcher (with
/// synchronous acknowledgement) when PostgreSQL batching is enabled, and
/// keep direct writes when it is not.
#[tokio::test(flavor = "multi_thread")]
async fn test_postgres_copy_in_with_batching() {
    use bytes::Bytes;
    use common_telemetry::{dump_metrics, init_default_ut_logging};
    use frontend::service_config::BatcherOptions;
    use frontend_server::FrontendServerBuilder;
    use futures::SinkExt;
    use servers::batcher::BatchingProtocol;
    use tests_integration::standalone::GreptimeDbStandaloneBuilder;

    fn flushes() -> u64 {
        dump_metrics()
            .unwrap()
            .lines()
            .find_map(|line| {
                line.strip_prefix("greptime_table_batcher_flush_total ")
                    .map(|value| value.parse().unwrap())
            })
            .unwrap_or(0)
    }

    async fn feed_copy_in(
        client: &Client,
        sql: &str,
        chunks: Vec<Bytes>,
    ) -> std::result::Result<u64, tokio_postgres::Error> {
        let mut sink = Box::pin(client.copy_in(sql).await?);
        for chunk in chunks {
            sink.as_mut().send(chunk).await?;
        }
        sink.as_mut().finish().await
    }

    init_default_ut_logging();
    for pg_enabled in [false, true] {
        let protocols = if pg_enabled {
            vec![BatchingProtocol::Postgres]
        } else {
            vec![]
        };
        let mut instance = GreptimeDbStandaloneBuilder::new("pg_copy_in_batching")
            .with_table_batcher(BatcherOptions {
                protocols,
                pending_rows_flush_interval: Duration::from_millis(10),
                ..Default::default()
            })
            .build()
            .await;
        let mut opts = instance.opts.clone();
        opts.http.addr = "127.0.0.1:0".into();
        opts.grpc.bind_addr = "127.0.0.1:0".into();
        opts.postgres.addr = "127.0.0.1:0".into();
        let mut servers =
            FrontendServerBuilder::new(opts, instance.fe_instance().clone(), Default::default())
                .build()
                .unwrap();
        servers.start_all().await.unwrap();
        let (pg, connection) = tokio_postgres::connect(
            &format!(
                "postgres://{}/public",
                servers.addr("POSTGRES_SERVER").unwrap()
            ),
            NoTls,
        )
        .await
        .unwrap();
        let pg_task = tokio::spawn(async move { connection.await.unwrap() });

        pg.simple_query(
            "CREATE TABLE batch_copy_in (ts TIMESTAMP TIME INDEX, host STRING, val INT)",
        )
        .await
        .unwrap();

        let before = flushes();
        let rows = feed_copy_in(
            &pg,
            "COPY batch_copy_in FROM STDIN WITH (FORMAT csv)",
            vec![Bytes::from_static(
                b"2023-11-14 22:13:20,host1,1\n2023-11-14 22:13:21,host2,2\n",
            )],
        )
        .await
        .unwrap();
        // Synchronous acknowledgement: the reported count is exact whether
        // or not the batcher is active.
        assert_eq!(rows, 2);
        // The batch must have been flushed through the pending-rows batcher.
        assert_eq!(flushes() - before, if pg_enabled { 1 } else { 0 });

        // The flushed rows are visible immediately after the copy.
        let rows: Vec<String> = pg
            .query("SELECT host FROM batch_copy_in ORDER BY host", &[])
            .await
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(rows, vec!["host1", "host2"]);

        drop(pg);
        pg_task.await.unwrap();
        servers.shutdown_all().await.unwrap();
        instance.guard.remove_all().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_create_partitioned_on_value_column_rejected() {
    use common_telemetry::init_default_ut_logging;
    use frontend_server::FrontendServerBuilder;
    use tests_integration::standalone::GreptimeDbStandaloneBuilder;

    init_default_ut_logging();
    let mut instance = GreptimeDbStandaloneBuilder::new("create_value_partition_rejected")
        .build()
        .await;
    let mut opts = instance.opts.clone();
    opts.http.addr = "127.0.0.1:0".into();
    opts.grpc.bind_addr = "127.0.0.1:0".into();
    opts.mysql.addr = "127.0.0.1:0".into();
    opts.postgres.addr = "127.0.0.1:0".into();
    let mut servers =
        FrontendServerBuilder::new(opts, instance.fe_instance().clone(), Default::default())
            .build()
            .unwrap();
    servers.start_all().await.unwrap();
    let (pg, connection) = tokio_postgres::connect(
        &format!(
            "postgres://{}/public",
            servers.addr("POSTGRES_SERVER").unwrap()
        ),
        NoTls,
    )
    .await
    .unwrap();
    let pg_task = tokio::spawn(async move { connection.await.unwrap() });

    // A deduplicating table keys a row by its primary keys plus its time index, so a
    // partition rule that reads a value column could send two writes of the same key to
    // different regions, where both survive. Creating such a table is rejected, for both
    // the mito engine and the metric engine's physical tables. This replaces the DELETE
    // routing regression from #10705, whose configuration can no longer be created.
    for (name, engine) in [
        ("mito_val_part", "ENGINE=mito"),
        ("phy", "ENGINE=metric WITH ('physical_metric_table'='true')"),
    ] {
        let ddl = format!(
            "CREATE TABLE {name} (
                job STRING, ts TIMESTAMP TIME INDEX, val DOUBLE, PRIMARY KEY (job)
            ) PARTITION ON COLUMNS (val) (val < 0, val >= 0)
            {engine}"
        );
        let err = pg.batch_execute(&ddl).await.unwrap_err();
        let message = err
            .as_db_error()
            .map(|db_err| db_err.message().to_string())
            .unwrap_or_else(|| format!("{err:?}"));
        assert!(
            message.contains(&format!("Invalid partition columns for table '{name}'")),
            "unexpected error creating {name} partitioned on a value column: {message}"
        );
    }

    drop(pg);
    pg_task.await.unwrap();
    servers.shutdown_all().await.unwrap();
    instance.guard.remove_all().await;
}
