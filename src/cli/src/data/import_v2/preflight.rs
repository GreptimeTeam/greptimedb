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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::Duration;

use common_telemetry::warn;
use futures::{StreamExt, stream};
use humantime::format_duration;
use sql::ast::ObjectName;
use store_api::metric_engine_consts::{
    FILE_ENGINE_NAME, LOGICAL_TABLE_METADATA_KEY, METRIC_ENGINE_NAME,
};
use store_api::mito_engine_options::APPEND_MODE_KEY;

use crate::data::import_v2::executor::{DdlStatement, parse_ddl};
use crate::data::schema_diff::TableDefinition;
use crate::data::schema_export::{MAX_STATEMENTS, append_schema_ddl};
use crate::data::sql::{escape_sql_identifier, escape_sql_literal};
use crate::database::DatabaseClient;
use crate::error::{InvalidArgumentsSnafu, Result, UnexpectedSnafu};

const MAX_DATA_QUERIES: usize = 8;

/// Shares each schema's target listing between the two advisory checks.
pub(crate) async fn check_target(
    client: &DatabaseClient,
    statements: &[DdlStatement],
    data_schemas: &HashSet<&str>,
    print_line: &mut impl FnMut(&str),
) {
    let mut compare_schemas = true;
    // Snapshot statements are read one schema file at a time.
    for group in statements.chunk_by(|a, b| a.execution_schema == b.execution_schema) {
        let Some(schema) = group[0].execution_schema.as_deref() else {
            continue;
        };
        let check_data = data_schemas.contains(schema);
        if !compare_schemas && !check_data {
            continue;
        }
        let mut existing = match with_timeout(
            client.timeout(),
            list_tables(client, schema, check_data),
        )
        .await
        {
            Ok(existing) => existing,
            Err(error) => {
                let checks = if data_schemas.is_empty() {
                    "schema"
                } else {
                    "schema and data"
                };
                print_line(&format!(
                    "-- Target {checks} checks skipped: could not list tables in {schema:?}: {error}"
                ));
                return;
            }
        };
        if existing.is_empty() {
            continue;
        }

        let mut candidates = BTreeSet::new();
        // Bound the number of parsed definitions held at once for large Metric schemas.
        for batch in group.chunks(MAX_STATEMENTS) {
            let snapshot = snapshot_tables(batch, client.catalog(), schema, &existing, print_line);
            if snapshot.is_empty() {
                continue;
            }
            if check_data {
                for (name, table) in &snapshot {
                    if TableData::from_definition(table).accepts_rows() {
                        candidates.insert(name.clone());
                    }
                }
            }
            if compare_schemas {
                let check = compare_batch(client, schema, snapshot, &mut existing, print_line);
                if let Err(error) = with_timeout(client.timeout(), check).await {
                    // SHOW CREATE errors can include the entire SQL batch.
                    warn!(error; "Failed to compare target table definitions in {schema:?}");
                    print_line(&format!(
                        "-- Remaining target schema checks skipped: could not compare table definitions in {schema:?}."
                    ));
                    compare_schemas = false;
                }
            }
        }
        let queries = candidates.into_iter().filter_map(|name| {
            let target = existing.get(&name)?;
            if !target.accepts_rows() {
                return None;
            }
            let append = target.append_mode(&existing);
            Some(async move {
                let rows = has_rows(client, schema, &name).await;
                (name, append, rows)
            })
        });
        if let Err(error) = check_rows(schema, queries, print_line).await {
            print_line(&format!(
                "-- Remaining target data checks skipped: could not check rows in {schema:?}: {error}"
            ));
            return;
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

/// The target can use a different physical table or append mode than the snapshot.
enum TableData {
    External,
    Physical(bool),
    Logical(String),
    Ordinary(bool),
}

impl TableData {
    fn from_definition(definition: &TableDefinition) -> Self {
        let TableDefinition::Table(table) = definition else {
            return Self::External;
        };
        Self::from_options(&table.engine, |key| table.options.get(key))
    }

    fn from_options<'a>(engine: &str, option: impl Fn(&str) -> Option<&'a str>) -> Self {
        if engine.eq_ignore_ascii_case(FILE_ENGINE_NAME) {
            return Self::External;
        }
        let append = option(APPEND_MODE_KEY) == Some("true");
        if engine.eq_ignore_ascii_case(METRIC_ENGINE_NAME) {
            return match option(LOGICAL_TABLE_METADATA_KEY) {
                Some(physical) => Self::Logical(physical.to_owned()),
                None => Self::Physical(append),
            };
        }
        Self::Ordinary(append)
    }

    fn accepts_rows(&self) -> bool {
        matches!(self, Self::Ordinary(_) | Self::Logical(_))
    }

    fn append_mode(&self, tables: &HashMap<String, Self>) -> Option<bool> {
        match self {
            Self::Ordinary(append) => Some(*append),
            Self::Logical(name) => match tables.get(name) {
                Some(Self::Physical(append)) => Some(*append),
                _ => None,
            },
            _ => None,
        }
    }
}

/// The listing renders options as space-separated key=value pairs. A space
/// inside a physical table name doesn't start another option.
fn listed_option<'a>(options: &'a str, key: &str) -> Option<&'a str> {
    let mut start = None;
    let mut offset = 0;
    for word in options.split(' ') {
        if let Some((name, _)) = word.split_once('=') {
            if let Some(start) = start {
                return Some(&options[start..offset - 1]);
            }
            if name == key {
                start = Some(offset + name.len() + 1);
            }
        }
        offset += word.len() + 1;
    }
    start.map(|start| &options[start..])
}

async fn list_tables(
    client: &DatabaseClient,
    schema: &str,
    check_data: bool,
) -> Result<HashMap<String, TableData>> {
    // Keep the fallback independent of SHOW CREATE, including for physical
    // tables that exist only on the target. Never use table_rows for logical tables.
    let columns = if check_data {
        "table_name, engine, create_options"
    } else {
        "table_name"
    };
    let sql = format!(
        "SELECT {columns} FROM information_schema.tables \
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
            use serde_json::Value::String;
            match row.as_slice() {
                [String(name)] if !check_data => Ok((name.clone(), TableData::Ordinary(false))),
                [String(name), String(engine), String(options)] if check_data => {
                    let data = TableData::from_options(engine, |key| listed_option(options, key));
                    Ok((name.clone(), data))
                }
                _ => UnexpectedSnafu {
                    msg: "invalid target table metadata",
                }
                .fail(),
            }
        })
        .collect()
}

fn snapshot_tables(
    batch: &[DdlStatement],
    catalog: &str,
    schema: &str,
    existing: &HashMap<String, TableData>,
    print_line: &mut impl FnMut(&str),
) -> BTreeMap<String, TableDefinition> {
    let mut snapshot = BTreeMap::new();
    let mut collect = |stmt: &DdlStatement| -> Result<()> {
        for table in parse_ddl(&stmt.sql)?
            .into_iter()
            .filter_map(TableDefinition::from_statement)
        {
            let name = table_name(table.name(), catalog, schema)?;
            if existing.contains_key(name) {
                snapshot.insert(name.to_owned(), table);
            }
        }
        Ok(())
    };
    for stmt in batch {
        if let Err(error) = collect(stmt) {
            warn!(error; "Failed to read snapshot DDL in {schema:?}");
            print_line(&format!(
                "-- Target checks skipped for one statement in {schema:?}: could not read the snapshot definition."
            ));
        }
    }
    snapshot
}

async fn compare_batch(
    client: &DatabaseClient,
    schema: &str,
    mut snapshot: BTreeMap<String, TableDefinition>,
    existing: &mut HashMap<String, TableData>,
    print_line: &mut impl FnMut(&str),
) -> Result<()> {
    let mut ddl = String::new();
    append_schema_ddl(
        client,
        client.catalog(),
        schema,
        snapshot.keys().map(|name| ("TABLE", Some(name.as_str()))),
        &mut ddl,
    )
    .await?;
    for target in parse_ddl(&ddl)?
        .into_iter()
        .filter_map(TableDefinition::from_statement)
    {
        let name = table_name(target.name(), client.catalog(), schema)?;
        if let Some(source) = snapshot.remove(name) {
            // Parsed DDL preserves quoted physical names, including whitespace.
            existing.insert(name.to_owned(), TableData::from_definition(&target));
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

async fn has_rows(client: &DatabaseClient, schema: &str, name: &str) -> Result<bool> {
    let sql = format!(
        "SELECT 1 FROM \"{}\".\"{}\".\"{}\" LIMIT 1",
        escape_sql_identifier(client.catalog()),
        escape_sql_identifier(schema),
        escape_sql_identifier(name),
    );
    let rows = with_timeout(client.timeout(), client.sql_in_public(&sql)).await?;
    match rows.as_deref() {
        Some([]) => Ok(false),
        Some([row]) if row.len() == 1 && row[0] == 1 => Ok(true),
        _ => UnexpectedSnafu {
            msg: "invalid target row check response",
        }
        .fail(),
    }
}

async fn check_rows<F>(
    schema: &str,
    queries: impl Iterator<Item = F>,
    print_line: &mut impl FnMut(&str),
) -> Result<()>
where
    F: Future<Output = (String, Option<bool>, Result<bool>)>,
{
    let mut checks = stream::iter(queries).buffer_unordered(MAX_DATA_QUERIES);
    let mut count = 0usize;
    let mut warnings = BTreeMap::new();
    let mut result = Ok(());
    while let Some((name, append, rows)) = checks.next().await {
        match rows {
            Ok(false) => {}
            Ok(true) if append == Some(false) => count += 1,
            Ok(true) => {
                warnings.insert(name, append);
            }
            Err(error) => {
                result = Err(error);
                break;
            }
        }
    }
    // Keep completed findings even when a later query fails.
    for (name, append) in warnings {
        let warning = if append == Some(true) {
            "append mode is enabled. Re-importing the same rows duplicates them."
        } else {
            "could not determine append mode from the target physical table."
        };
        print_line(&format!(
            "-- Target table {schema:?}.{name:?} already contains data: {warning}"
        ));
    }
    if count > 0 {
        let noun = if count == 1 { "table" } else { "tables" };
        print_line(&format!(
            "-- Existing data in {schema:?}: {count} non-append {noun}."
        ));
    }
    result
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
        data_schemas: &[&str],
        responses: Vec<(u16, String)>,
    ) -> (Vec<String>, Vec<String>) {
        let (client, server) = start_mock_sql_server(responses).await;
        let mut lines = Vec::new();
        let data_schemas = data_schemas.iter().copied().collect();
        check_target(&client, statements, &data_schemas, &mut |line| {
            lines.push(line.to_owned())
        })
        .await;
        drop(client);
        (lines, server.await.unwrap())
    }

    fn target_tables(rows: &[(&str, &str, &str)]) -> (u16, String) {
        response(vec![json!({"records": {
            "schema": {"column_schemas": [
                {"name": "table_name", "data_type": "String"},
                {"name": "engine", "data_type": "String"},
                {"name": "create_options", "data_type": "String"}
            ]},
            "rows": rows, "total_rows": rows.len()
        }})])
    }

    fn row_result(rows: &[i64]) -> (u16, String) {
        response(vec![json!({"records": {
            "schema": {"column_schemas": [{"name": "1", "data_type": "Int64"}]},
            "rows": rows.iter().map(|n| [n]).collect::<Vec<_>>(),
            "total_rows": rows.len()
        }})])
    }

    #[tokio::test]
    async fn probes_only_existing_writable_tables_and_uses_target_physical_mode() {
        let statements = [
            ddl(
                "CREATE TABLE p (ts TIMESTAMP TIME INDEX) ENGINE=metric WITH(physical_metric_table='')",
            ),
            ddl(
                r#"CREATE TABLE "m.""x" (ts TIMESTAMP TIME INDEX) ENGINE=metric WITH(on_physical_table='p')"#,
            ),
            ddl("CREATE TABLE missing (ts TIMESTAMP TIME INDEX)"),
            ddl("CREATE EXTERNAL TABLE ext ENGINE=file"),
            ddl("CREATE TABLE now_ext (ts TIMESTAMP TIME INDEX)"),
            ddl("CREATE VIEW v AS SELECT 1"),
        ];
        let (lines, queries) = preflight(
            &statements,
            &["public"],
            vec![
                target_tables(&[
                    ("p", "metric", "physical_metric_table="),
                    ("shared metrics", "metric", "append_mode=true physical_metric_table="),
                    ("m.\"x", "metric", "on_physical_table=shared metrics"),
                    ("ext", "mito", ""),
                    ("now_ext", "file", ""),
                    ("unrelated", "mito", "append_mode=true"),
                ]),
                response(vec![
                    records("ext", "CREATE TABLE ext (ts TIMESTAMP TIME INDEX)"),
                    records("m.\"x", r#"CREATE TABLE "m.""x" (ts TIMESTAMP TIME INDEX) ENGINE=metric WITH(on_physical_table='shared metrics')"#),
                    records("now_ext", "CREATE EXTERNAL TABLE now_ext ENGINE=file"),
                    records("p", &statements[0].sql),
                ]),
                row_result(&[1]),
            ],
        ).await;
        assert_eq!(queries.len(), 3, "{queries:?}");
        assert!(queries[0].contains("information_schema.tables"));
        assert!(!queries[0].contains("table_rows"));
        assert_eq!(
            queries[2],
            r#"SELECT 1 FROM "catalog"."public"."m.""x" LIMIT 1"#
        );
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert!(lines[0].contains("file -> mito"));
        assert!(lines[1].contains("mito -> file"));
        assert!(lines[2].contains(r#""public"."m.\"x" already contains data"#));
        assert!(lines[2].contains("duplicates"));
    }

    #[tokio::test]
    async fn schema_failure_still_checks_data_in_this_and_later_schemas() {
        let statements = [
            ddl("CREATE TABLE t (ts TIMESTAMP TIME INDEX) WITH(append_mode='true')"),
            DdlStatement::with_execution_schema(
                "CREATE TABLE t (ts TIMESTAMP TIME INDEX)".into(),
                "next".into(),
            ),
        ];
        let (lines, queries) = preflight(
            &statements,
            &["public", "next"],
            vec![
                target_tables(&[("t", "mito", "append_mode=false")]),
                (500, r#"{"error":"private server detail"}"#.into()),
                row_result(&[1]),
                target_tables(&[
                    (
                        "t",
                        "metric",
                        "ttl=instant on_physical_table=shared metrics",
                    ),
                    ("shared", "metric", "physical_metric_table="),
                    (
                        "shared metrics",
                        "metric",
                        "append_mode=true physical_metric_table=",
                    ),
                ]),
                row_result(&[1]),
            ],
        )
        .await;
        assert_eq!(queries.len(), 5);
        assert!(queries[2].contains(r#""public"."t" LIMIT 1"#));
        assert!(queries[4].contains(r#""next"."t" LIMIT 1"#));
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert!(lines[0].contains("Remaining target schema checks skipped"));
        assert!(lines[1].contains(r#"Existing data in "public": 1"#));
        assert!(lines[2].contains(r#""next"."t" already contains data: append mode"#));
    }

    #[tokio::test]
    async fn one_unreadable_statement_does_not_hide_a_logical_table_with_an_unknown_mode() {
        let statements = [
            ddl("CREATE TABLE other_schema.unrelated (ts TIMESTAMP TIME INDEX)"),
            ddl(
                "CREATE TABLE t (ts TIMESTAMP TIME INDEX) ENGINE=metric WITH(on_physical_table='p')",
            ),
        ];
        let (lines, queries) = preflight(
            &statements,
            &["public"],
            vec![
                target_tables(&[("t", "metric", "on_physical_table=p")]),
                response(vec![records("t", &statements[1].sql)]),
                row_result(&[1]),
            ],
        )
        .await;
        assert_eq!(queries.len(), 3);
        assert!(queries.iter().all(|sql| !sql.contains("unrelated")));
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(lines[0].contains("skipped for one statement"));
        assert!(lines[1].contains("could not determine append mode"));
    }

    #[tokio::test]
    async fn empty_tables_stay_silent_and_failed_probes_stop_later_checks() {
        let statements = [
            ddl("CREATE TABLE t (ts TIMESTAMP TIME INDEX)"),
            DdlStatement::with_execution_schema(
                "CREATE TABLE t (ts TIMESTAMP TIME INDEX)".into(),
                "later".into(),
            ),
        ];
        for (last, empty) in [
            (row_result(&[]), true),
            (row_result(&[0]), false),
            ((500, r#"{"error":"private server detail"}"#.into()), false),
        ] {
            let (lines, queries) = preflight(
                &statements,
                &["public", "later"],
                vec![
                    target_tables(&[("t", "mito", "")]),
                    response(vec![records("t", &statements[0].sql)]),
                    last,
                    target_tables(&[]),
                ],
            )
            .await;
            if empty {
                assert_eq!(queries.len(), 4);
                assert!(lines.is_empty(), "{lines:?}");
            } else {
                assert_eq!(queries.len(), 3);
                assert_eq!(lines.len(), 1, "{lines:?}");
                assert!(lines[0].contains("Remaining target data checks skipped"));
                assert!(!lines[0].contains("private server detail"));
            }
        }
    }

    #[tokio::test]
    async fn bounds_concurrency_and_reports_one_count_in_stable_order() {
        use std::cell::Cell;

        let running = Cell::new(0);
        let peak = Cell::new(0);
        let mut lines = Vec::new();
        let queries = (0..=MAX_STATEMENTS).rev().map(|i| {
            let running = &running;
            let peak = &peak;
            async move {
                running.set(running.get() + 1);
                peak.set(peak.get().max(running.get()));
                tokio::task::yield_now().await;
                running.set(running.get() - 1);
                (format!("t{i:03}"), Some(i == 2 || i == 4), Ok(true))
            }
        });
        check_rows("public", queries, &mut |line| lines.push(line.to_owned()))
            .await
            .unwrap();
        assert_eq!(peak.get(), MAX_DATA_QUERIES);
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert!(lines[0].contains("t002"));
        assert!(lines[1].contains("t004"));
        assert!(lines[2].contains(&format!("{} non-append", MAX_STATEMENTS - 1)));
    }

    #[tokio::test]
    async fn timed_out_probe_keeps_completed_warnings_and_drops_pending_queries() {
        let mut lines = Vec::new();
        let tables = [
            ("done", Some(true)),
            ("stalled", Some(false)),
            ("pending", Some(false)),
        ];
        let queries = tables.into_iter().map(|(name, append)| async move {
            let rows = match name {
                "done" => Ok(true),
                "stalled" => with_timeout(Duration::from_millis(10), std::future::pending()).await,
                _ => std::future::pending().await,
            };
            (name.to_owned(), append, rows)
        });
        let error = check_rows("public", queries, &mut |line| lines.push(line.to_owned()))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("timed out after 10ms"));
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("done"));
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
            &[],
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
            &[],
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
                &[],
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
        check_target(&client, &statements, &HashSet::new(), &mut |line| {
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
            &[],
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
