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

//! Read-only target checks for import dry runs.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use common_telemetry::warn;
use humantime::format_duration;
use sql::ast::ObjectName;

use crate::data::import_v2::executor::{DdlStatement, parse_ddl};
use crate::data::schema_diff::TableDefinition;
use crate::data::schema_export::{MAX_STATEMENTS, append_schema_ddl};
use crate::data::sql::escape_sql_literal;
use crate::database::DatabaseClient;
use crate::error::{InvalidArgumentsSnafu, Result, UnexpectedSnafu};

/// Reports differences only for existing tables. New tables use the snapshot DDL.
pub(crate) async fn check_target_schemas(
    client: &DatabaseClient,
    statements: &[DdlStatement],
    print_line: &mut impl FnMut(&str),
) {
    // Snapshot statements are read one schema file at a time.
    for group in statements.chunk_by(|a, b| a.execution_schema == b.execution_schema) {
        let Some(schema) = group[0].execution_schema.as_deref() else {
            continue;
        };
        let existing = match with_timeout(client.timeout(), list_tables(client, schema)).await {
            Ok(existing) => existing,
            Err(error) => {
                print_line(&format!(
                    "-- Target schema checks skipped: could not list tables in {schema:?}: {error}"
                ));
                return;
            }
        };
        if existing.is_empty() {
            continue;
        }
        // Bound the number of parsed definitions held at once for large Metric schemas.
        for batch in group.chunks(MAX_STATEMENTS) {
            let check = check_batch(client, schema, batch, &existing, print_line);
            if let Err(error) = with_timeout(client.timeout(), check).await {
                // SHOW CREATE errors can include the entire SQL batch.
                warn!(error; "Failed to compare target table definitions in {schema:?}");
                print_line(&format!(
                    "-- Remaining target schema checks skipped: could not compare table definitions in {schema:?}."
                ));
                return;
            }
        }
    }
}

async fn with_timeout<T>(timeout: Duration, check: impl Future<Output = Result<T>>) -> Result<T> {
    match tokio::time::timeout(timeout, check).await {
        Ok(result) => result,
        Err(_) => UnexpectedSnafu {
            msg: format!("timed out after {}", format_duration(timeout)),
        }
        .fail(),
    }
}

async fn list_tables(client: &DatabaseClient, schema: &str) -> Result<HashSet<String>> {
    let sql = format!(
        "SELECT table_name FROM information_schema.tables \
         WHERE table_catalog = '{}' AND table_schema = '{}' AND table_type = 'BASE TABLE'",
        escape_sql_literal(client.catalog()),
        escape_sql_literal(schema),
    );
    let Some(rows) = client.sql_in_public(&sql).await? else {
        return UnexpectedSnafu {
            msg: "expected target table names",
        }
        .fail();
    };
    rows.into_iter()
        .map(|row| {
            let [serde_json::Value::String(name)] = row.as_slice() else {
                return UnexpectedSnafu {
                    msg: "invalid target table name",
                }
                .fail();
            };
            Ok(name.clone())
        })
        .collect()
}

async fn check_batch(
    client: &DatabaseClient,
    schema: &str,
    batch: &[DdlStatement],
    existing: &HashSet<String>,
    print_line: &mut impl FnMut(&str),
) -> Result<()> {
    let mut snapshot = BTreeMap::new();
    for stmt in batch {
        for table in parse_ddl(&stmt.sql)?
            .into_iter()
            .filter_map(TableDefinition::from_statement)
        {
            let name = table_name(table.name(), client.catalog(), schema)?;
            if let Some(name) = existing.get(name) {
                snapshot.insert(name.as_str(), table);
            }
        }
    }
    if snapshot.is_empty() {
        return Ok(());
    }
    let mut ddl = String::new();
    append_schema_ddl(
        client,
        client.catalog(),
        schema,
        snapshot.keys().map(|&name| ("TABLE", Some(name))),
        &mut ddl,
    )
    .await?;
    for target in parse_ddl(&ddl)?
        .into_iter()
        .filter_map(TableDefinition::from_statement)
    {
        let name = table_name(target.name(), client.catalog(), schema)?;
        if let Some(source) = snapshot.remove(name) {
            for diff in source.compare(&target) {
                print_line(&format!(
                    "-- Target schema mismatch for {schema:?}.{name:?}: {diff}"
                ));
            }
        }
    }
    if !snapshot.is_empty() {
        return UnexpectedSnafu {
            msg: "missing target table definition",
        }
        .fail();
    }
    Ok(())
}

/// Returns the table name of an object in the given catalog and schema.
pub(crate) fn table_name<'a>(name: &'a ObjectName, catalog: &str, schema: &str) -> Result<&'a str> {
    let parts: Vec<_> = name
        .0
        .iter()
        .map(|part| part.as_ident().map(|ident| ident.value.as_str()))
        .collect();
    match parts.as_slice() {
        [Some(name)] => Ok(name),
        [Some(s), Some(name)] if *s == schema => Ok(name),
        [Some(c), Some(s), Some(name)] if *c == catalog && *s == schema => Ok(name),
        _ => InvalidArgumentsSnafu {
            msg: "table outside the selected catalog or schema",
        }
        .fail(),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use common_telemetry::tracing::instrument::WithSubscriber;
    use serde_json::{Value, json};

    use super::*;
    use crate::data::schema_export::tests::{records, start_mock_sql_server};

    fn ddl(sql: impl Into<String>) -> DdlStatement {
        DdlStatement::with_execution_schema(sql.into(), "public".into())
    }

    fn response(output: Vec<Value>) -> (u16, String) {
        (
            200,
            json!({"output": output, "execution_time_ms": 0}).to_string(),
        )
    }

    fn tables(names: &[&str]) -> (u16, String) {
        response(vec![json!({"records": {
            "schema": {"column_schemas": [{"name": "table_name", "data_type": "String"}]},
            "rows": names.iter().map(|name| [name]).collect::<Vec<_>>(),
            "total_rows": names.len()
        }})])
    }

    async fn preflight(
        statements: &[DdlStatement],
        responses: Vec<(u16, String)>,
    ) -> (Vec<String>, Vec<String>) {
        let (client, server) = start_mock_sql_server(responses).await;
        let mut lines = Vec::new();
        check_target_schemas(&client, statements, &mut |line| lines.push(line.to_owned())).await;
        drop(client);
        (lines, server.await.unwrap())
    }

    #[tokio::test]
    async fn reports_mismatch_in_second_preflight_batch() {
        let statements: Vec<_> = (0..=MAX_STATEMENTS)
            .map(|i| {
                ddl(format!(
                    "CREATE TABLE table_{i:03} (ts TIMESTAMP TIME INDEX, cpu DOUBLE)"
                ))
            })
            .collect();
        let last = format!("table_{MAX_STATEMENTS:03}");
        let (lines, queries) = preflight(
            &statements,
            vec![
                tables(&["table_000", &last]),
                response(vec![records("table_000", &statements[0].sql)]),
                response(vec![records(
                    &last,
                    &format!("CREATE TABLE {last} (ts TIMESTAMP TIME INDEX)"),
                )]),
            ],
        )
        .await;

        assert_eq!(queries.len(), 3);
        assert!(queries[0].contains("information_schema.tables"));
        let show = |name: &str| format!("SHOW CREATE TABLE \"catalog\".\"public\".\"{name}\";\n");
        assert_eq!(queries[1], show("table_000"));
        assert_eq!(queries[2], show(&last));
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].starts_with(&format!(
            r#"-- Target schema mismatch for "public"."{last}": column "cpu" is missing on the target"#
        )));
    }

    #[tokio::test]
    async fn external_engine_mismatches_do_not_skip_later_schemas() {
        let statements = [
            ddl("CREATE EXTERNAL TABLE a ENGINE=file"),
            ddl("CREATE TABLE b (ts TIMESTAMP TIME INDEX)"),
            ddl("CREATE EXTERNAL TABLE c ENGINE=file"),
            DdlStatement::with_execution_schema(
                "CREATE TABLE d (ts TIMESTAMP TIME INDEX, cpu DOUBLE)".into(),
                "next_schema".into(),
            ),
        ];
        let (lines, queries) = preflight(
            &statements,
            vec![
                tables(&["a", "b", "c"]),
                response(vec![
                    records("a", "CREATE TABLE a (ts TIMESTAMP TIME INDEX)"),
                    records("b", "CREATE EXTERNAL TABLE public.b ENGINE=file"),
                    records("c", "CREATE EXTERNAL TABLE c ENGINE=file"),
                ]),
                tables(&["d"]),
                response(vec![records(
                    "d",
                    "CREATE TABLE d (ts TIMESTAMP TIME INDEX)",
                )]),
            ],
        )
        .await;

        assert_eq!(queries.len(), 4);
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert!(lines[0].contains(r#""public"."a": engine: file -> mito"#));
        assert!(lines[1].contains(r#""public"."b": engine: mito -> file"#));
        assert!(lines[2].contains(r#""next_schema"."d": column "cpu" is missing"#));
    }

    #[tokio::test]
    async fn table_list_failures_report_http_status() {
        for status in [401, 500] {
            let (lines, queries) = preflight(
                &[ddl("CREATE TABLE t (ts TIMESTAMP TIME INDEX)")],
                vec![(status, r#"{"error":"private server detail"}"#.into())],
            )
            .await;
            assert_eq!(queries.len(), 1);
            assert_eq!(lines.len(), 1);
            assert!(lines[0].contains("could not list tables"));
            assert!(lines[0].contains(&status.to_string()), "{lines:?}");
            assert!(!lines[0].contains("private server detail"));
        }
    }

    #[tokio::test]
    async fn table_list_timeout_reports_the_deadline() {
        // Keep the socket open without responding.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = DatabaseClient::new(
            listener.local_addr().unwrap().to_string(),
            "catalog".into(),
            None,
            Duration::from_millis(50),
            None,
            true,
        );
        let mut lines = Vec::new();
        let statements = [ddl("CREATE TABLE t (ts TIMESTAMP TIME INDEX)")];
        check_target_schemas(&client, &statements, &mut |line| {
            lines.push(line.to_owned())
        })
        .await;
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("timed out after 50ms"), "{lines:?}");
    }

    #[tokio::test]
    async fn batch_failure_logs_the_cause_without_printing_the_sql() {
        let logs = tempfile::NamedTempFile::new().unwrap();
        let writer = logs.reopen().unwrap();
        let subscriber = common_telemetry::tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.try_clone().unwrap())
            .finish();
        let (lines, queries) = preflight(
            &[ddl("CREATE TABLE t (ts TIMESTAMP TIME INDEX)")],
            vec![
                tables(&["t"]),
                (500, r#"{"error":"private server detail"}"#.into()),
            ],
        )
        .with_subscriber(subscriber)
        .await;

        assert_eq!(queries.len(), 2);
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("Remaining target schema checks skipped"));
        assert!(!lines[0].contains("SHOW CREATE"));
        let log = std::fs::read_to_string(logs.path()).unwrap();
        assert!(log.contains("WARN") && log.contains("500"), "{log}");
        assert!(!log.contains("private server detail"));
    }
}
