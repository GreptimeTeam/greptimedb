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

use common_telemetry::warn;
use sql::ast::ObjectName;
use sql::statements::create::{CreateExternalTable, CreateTable};
use sql::statements::statement::Statement;

use crate::data::import_v2::executor::{DdlStatement, parse_ddl};
use crate::data::schema_diff;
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
        let existing = match tokio::time::timeout(client.timeout(), list_tables(client, schema)).await
        {
            Ok(Ok(existing)) => existing,
            Ok(Err(error)) => {
                print_line(&format!(
                    "-- Target schema checks skipped: could not list tables in {schema:?}: {error}."
                ));
                return;
            }
            Err(error) => {
                print_line(&format!(
                    "-- Target schema checks skipped: could not list tables in {schema:?}: {error}."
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
            match tokio::time::timeout(client.timeout(), check).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    warn!(error; "Failed to compare target table definitions in {schema:?}");
                    print_line(&format!(
                        "-- Remaining target schema checks skipped: could not compare table definitions in {schema:?}."
                    ));
                    return;
                }
                Err(error) => {
                    warn!(error; "Timed out comparing target table definitions in {schema:?}");
                    print_line(&format!(
                        "-- Remaining target schema checks skipped: could not compare table definitions in {schema:?}."
                    ));
                    return;
                }
            }
        }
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
        for parsed in parse_ddl(&stmt.sql)? {
            let Some(table) = ParsedTable::from_statement(parsed) else {
                continue;
            };
            let name = table_name(table.name(), client.catalog(), schema)?;
            if existing.contains(name) {
                snapshot.insert(name.to_string(), table);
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
        snapshot.keys().map(|name| ("TABLE", Some(name.as_str()))),
        &mut ddl,
    )
    .await?;
    for parsed in parse_ddl(&ddl)? {
        let Some(target) = ParsedTable::from_statement(parsed) else {
            continue;
        };
        let name = table_name(target.name(), client.catalog(), schema)?;
        if let Some(source) = snapshot.remove(name) {
            for diff in schema_diff::compare_definitions(
                source.as_schema_diff(),
                target.as_schema_diff(),
            ) {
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

fn table_name<'a>(name: &'a ObjectName, catalog: &str, schema: &str) -> Result<&'a str> {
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

enum ParsedTable {
    Table(CreateTable),
    External(CreateExternalTable),
}

impl ParsedTable {
    fn from_statement(statement: Statement) -> Option<Self> {
        match statement {
            Statement::CreateTable(table) => Some(Self::Table(table)),
            Statement::CreateExternalTable(table) => Some(Self::External(table)),
            _ => None,
        }
    }

    fn name(&self) -> &ObjectName {
        match self {
            Self::Table(table) => &table.name,
            Self::External(table) => &table.name,
        }
    }

    fn as_schema_diff(&self) -> schema_diff::TableDefinition<'_> {
        match self {
            Self::Table(table) => schema_diff::TableDefinition::Table(table),
            Self::External(table) => schema_diff::TableDefinition::External(table),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::data::import_v2::executor::DdlStatement;
    use crate::data::schema_export::tests::{records, start_mock_sql_server};

    fn table_list(names: &[&str]) -> String {
        let rows: Vec<_> = names.iter().map(|name| json!([name])).collect();
        json!({
            "output": [{
                "records": {
                    "schema": {"column_schemas": [{"name": "table_name", "data_type": "String"}]},
                    "rows": rows,
                    "total_rows": names.len()
                }
            }],
            "execution_time_ms": 0
        })
        .to_string()
    }

    #[tokio::test]
    async fn compares_snapshot_tables_across_preflight_batches() {
        let statements: Vec<_> = (0..=128)
            .map(|index| {
                let columns = if index == 128 {
                    "ts TIMESTAMP TIME INDEX, cpu DOUBLE"
                } else {
                    "ts TIMESTAMP TIME INDEX"
                };
                DdlStatement::with_execution_schema(
                    format!("CREATE TABLE t{index:03} ({columns})"),
                    "public".into(),
                )
            })
            .collect();
        let bodies = vec![
            (200, table_list(&["t000", "t128"])),
            (
                200,
                json!({
                    "output": [records("t000", "CREATE TABLE t000 (ts TIMESTAMP TIME INDEX)")],
                    "execution_time_ms": 0
                }).to_string(),
            ),
            (
                200,
                json!({
                    "output": [records("t128", "CREATE TABLE t128 (ts TIMESTAMP TIME INDEX)")],
                    "execution_time_ms": 0
                }).to_string(),
            ),
        ];
        let (client, server) = start_mock_sql_server(bodies).await;
        let mut output = Vec::new();

        check_target_schemas(&client, &statements, &mut |line| output.push(line.to_owned())).await;

        assert!(
            output.iter().any(|line| {
                line.contains("Target schema mismatch")
                    && line.contains("t128")
                    && line.contains("column \"cpu\" is missing on the target")
            }),
            "{output:?}"
        );
        let queries = server.await.unwrap();
        assert_eq!(queries.len(), 3);
        assert!(queries[1].contains("SHOW CREATE TABLE \"catalog\".\"public\".\"t000\""));
        assert!(queries[2].contains("SHOW CREATE TABLE \"catalog\".\"public\".\"t128\""));
    }

    #[tokio::test]
    async fn reports_both_external_table_mismatches_and_continues() {
        let statements = [
            DdlStatement::with_execution_schema(
                "CREATE EXTERNAL TABLE external_snapshot (ts TIMESTAMP TIME INDEX) ENGINE=file"
                    .into(),
                "public".into(),
            ),
            DdlStatement::with_execution_schema(
                "CREATE TABLE internal_snapshot (ts TIMESTAMP TIME INDEX) ENGINE=mito".into(),
                "public".into(),
            ),
            DdlStatement::with_execution_schema(
                "CREATE TABLE later_in_schema (ts TIMESTAMP TIME INDEX, cpu DOUBLE)".into(),
                "public".into(),
            ),
            DdlStatement::with_execution_schema(
                "CREATE TABLE later_schema (ts TIMESTAMP TIME INDEX, cpu DOUBLE)".into(),
                "other".into(),
            ),
        ];
        let targets = [
            records(
                "external_snapshot",
                "CREATE TABLE external_snapshot (ts TIMESTAMP TIME INDEX) ENGINE=mito",
            ),
            records(
                "internal_snapshot",
                "CREATE EXTERNAL TABLE internal_snapshot (ts TIMESTAMP TIME INDEX) ENGINE=file",
            ),
            records(
                "later_in_schema",
                "CREATE TABLE later_in_schema (ts TIMESTAMP TIME INDEX)",
            ),
        ];
        let bodies = vec![
            (200, table_list(&["external_snapshot", "internal_snapshot", "later_in_schema"])),
            (
                200,
                json!({"output": targets, "execution_time_ms": 0}).to_string(),
            ),
            (200, table_list(&["later_schema"])),
            (
                200,
                json!({
                    "output": [records("later_schema", "CREATE TABLE later_schema (ts TIMESTAMP TIME INDEX)")],
                    "execution_time_ms": 0
                }).to_string(),
            ),
        ];
        let (client, server) = start_mock_sql_server(bodies).await;
        let mut output = Vec::new();

        check_target_schemas(&client, &statements, &mut |line| output.push(line.to_owned())).await;

        assert!(
            output.iter().any(|line| line.contains("external_snapshot") && line.contains("engine:")),
            "{output:?}"
        );
        assert!(
            output.iter().any(|line| line.contains("internal_snapshot") && line.contains("engine:")),
            "{output:?}"
        );
        assert!(
            output.iter().any(|line| {
                line.contains("later_in_schema") && line.contains("column \"cpu\"")
            }),
            "{output:?}"
        );
        assert!(
            output.iter().any(|line| {
                line.contains("other") && line.contains("later_schema") && line.contains("column \"cpu\"")
            }),
            "{output:?}"
        );
        let queries = server.await.unwrap();
        assert_eq!(queries.len(), 4);
    }

    #[tokio::test]
    async fn reports_target_listing_http_error_cause() {
        let (client, server) = start_mock_sql_server(vec![(
            500,
            json!({"code": 1003, "error": "database unavailable"}).to_string(),
        )])
        .await;
        let statements = [DdlStatement::with_execution_schema(
            "CREATE TABLE t (ts TIMESTAMP TIME INDEX)".into(),
            "public".into(),
        )];
        let mut output = Vec::new();

        check_target_schemas(&client, &statements, &mut |line| output.push(line.to_owned())).await;

        assert_eq!(output.len(), 1);
        assert!(output[0].contains("Target schema checks skipped"));
        assert!(output[0].contains("500"), "{output:?}");
        let queries = server.await.unwrap();
        assert_eq!(queries.len(), 1);
    }

    #[tokio::test]
    async fn logs_target_definition_query_error_and_skips_remaining_checks() {
        let (client, server) = start_mock_sql_server(vec![
            (200, table_list(&["t"])),
            (
                500,
                json!({"code": 1003, "error": "definition query failed"}).to_string(),
            ),
        ])
        .await;
        let statements = [DdlStatement::with_execution_schema(
            "CREATE TABLE t (ts TIMESTAMP TIME INDEX)".into(),
            "public".into(),
        )];
        let mut output = Vec::new();

        check_target_schemas(&client, &statements, &mut |line| output.push(line.to_owned())).await;

        assert!(output.iter().any(|line| line.contains("Remaining target schema checks skipped")));
        let queries = server.await.unwrap();
        assert_eq!(queries.len(), 2);
    }

    #[tokio::test]
    async fn reports_target_listing_timeout_cause() {
        use std::time::Duration;
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let client = DatabaseClient::new(
            address,
            "catalog".into(),
            None,
            Duration::from_millis(100),
            None,
            true,
        );
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let _ = socket.read(&mut request).await.unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
        });
        let statements = [DdlStatement::with_execution_schema(
            "CREATE TABLE t (ts TIMESTAMP TIME INDEX)".into(),
            "public".into(),
        )];
        let mut output = Vec::new();

        check_target_schemas(&client, &statements, &mut |line| output.push(line.to_owned())).await;

        assert_eq!(output.len(), 1);
        assert!(output[0].contains("Target schema checks skipped"));
        assert!(
            output[0].contains("deadline has elapsed")
                || output[0].contains("timed out")
                || output[0].contains("timeout"),
            "{output:?}"
        );
        server.await.unwrap();
    }
}
