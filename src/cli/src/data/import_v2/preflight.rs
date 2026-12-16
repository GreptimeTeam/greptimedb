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

use sql::statements::create::CreateTable;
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
        let Ok(Ok(existing)) =
            tokio::time::timeout(client.timeout(), list_tables(client, schema)).await
        else {
            print_line(&format!(
                "-- Target schema checks skipped: could not list tables in {schema:?}."
            ));
            return;
        };
        if existing.is_empty() {
            continue;
        }
        // Bound the number of parsed definitions held at once for large Metric schemas.
        for batch in group.chunks(MAX_STATEMENTS) {
            let check = check_batch(client, schema, batch, &existing, print_line);
            if !matches!(
                tokio::time::timeout(client.timeout(), check).await,
                Ok(Ok(()))
            ) {
                print_line(&format!(
                    "-- Remaining target schema checks skipped: could not compare table definitions in {schema:?}."
                ));
                return;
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
            if let Statement::CreateTable(table) = parsed {
                let name = table_name(&table, client.catalog(), schema)?;
                if let Some(name) = existing.get(name) {
                    snapshot.insert(name.as_str(), table);
                }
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
    for parsed in parse_ddl(&ddl)? {
        if let Statement::CreateTable(target) = parsed {
            let name = table_name(&target, client.catalog(), schema)?;
            if let Some(source) = snapshot.remove(name) {
                for diff in schema_diff::compare(&source, &target) {
                    print_line(&format!(
                        "-- Target schema mismatch for {schema:?}.{name:?}: {diff}"
                    ));
                }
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

fn table_name<'a>(table: &'a CreateTable, catalog: &str, schema: &str) -> Result<&'a str> {
    let parts: Vec<_> = table
        .name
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
