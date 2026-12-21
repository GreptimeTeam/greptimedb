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

use snafu::ensure;
use sql::ast::{ObjectName, ObjectNamePartExt};
use sql::error::{InvalidSqlSnafu, PermissionDeniedSnafu, Result};
use sql::parser::ParserContext;

use crate::QueryContextRef;

/// Parse table name into `(catalog, schema, table)` with query context and validates
/// if catalog matches current catalog in query context.
pub fn table_name_to_full_name(
    name: &str,
    query_ctx: &QueryContextRef,
) -> Result<(String, String, String)> {
    let obj_name = ParserContext::parse_table_name(name, query_ctx.sql_dialect())?;

    let (catalog, schema, table) = table_idents_to_full_name(&obj_name, query_ctx)?;
    // todo(hl): also check if schema matches when rbac is ready. https://github.com/GreptimeTeam/greptimedb/pull/3988/files#r1608687652
    ensure!(
        catalog == query_ctx.current_catalog(),
        PermissionDeniedSnafu {
            target: catalog,
            current: query_ctx.current_catalog(),
        }
    );
    Ok((catalog, schema, table))
}

/// Converts maybe fully-qualified table name (`<catalog>.<schema>.<table>`) to tuple.
pub fn table_idents_to_full_name(
    obj_name: &ObjectName,
    query_ctx: &QueryContextRef,
) -> Result<(String, String, String)> {
    match &obj_name.0[..] {
        [table] => Ok((
            query_ctx.current_catalog().to_string(),
            query_ctx.current_schema().clone(),
            table.to_string_normalized(),
        )),
        [schema, table] => Ok((
            query_ctx.current_catalog().to_string(),
            schema.to_string_normalized(),
            table.to_string_normalized(),
        )),
        [catalog, schema, table] => Ok((
            catalog.to_string_normalized(),
            schema.to_string_normalized(),
            table.to_string_normalized(),
        )),
        _ => InvalidSqlSnafu {
            msg: format!(
                "expect table name to be <catalog>.<schema>.<table>, <schema>.<table> or <table>, actual: {obj_name}",
            ),
        }.fail(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use sql::dialect::GreptimeDbDialect;
    use sql::parser::{ParseOptions, ParserContext};
    use sql::statements::statement::Statement;
    use sql::util::extract_tables_from_statement_checked;

    use super::*;
    use crate::context::QueryContext;

    #[test]
    fn test_table_idents_to_full_name_quote_aware_normalization() {
        let query_ctx = Arc::new(QueryContext::with("greptime", "public"));

        let extract_single = |sql: &str| -> ObjectName {
            let stmt = ParserContext::create_with_dialect(
                sql,
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap()
            .remove(0);
            let mut tables = extract_tables_from_statement_checked(&stmt).unwrap();
            let table = tables.next().unwrap();
            assert!(tables.next().is_none());
            table
        };

        assert_eq!(
            (
                "greptime".to_string(),
                "public".to_string(),
                "readings".to_string()
            ),
            table_idents_to_full_name(&extract_single("SELECT * FROM Readings"), &query_ctx)
                .unwrap()
        );
        assert_eq!(
            (
                "greptime".to_string(),
                "public".to_string(),
                "readings".to_string()
            ),
            table_idents_to_full_name(&extract_single("SELECT * FROM Public.Readings"), &query_ctx)
                .unwrap()
        );
        assert_eq!(
            (
                "greptime".to_string(),
                "public".to_string(),
                "readings".to_string()
            ),
            table_idents_to_full_name(
                &extract_single("SELECT * FROM Greptime.Public.Readings"),
                &query_ctx
            )
            .unwrap()
        );
        assert_eq!(
            (
                "greptime".to_string(),
                "public".to_string(),
                "Readings".to_string()
            ),
            table_idents_to_full_name(&extract_single(r#"SELECT * FROM "Readings""#), &query_ctx)
                .unwrap()
        );
        assert_eq!(
            (
                "greptime".to_string(),
                "Public".to_string(),
                "Readings".to_string()
            ),
            table_idents_to_full_name(
                &extract_single(r#"SELECT * FROM "Public"."Readings""#),
                &query_ctx
            )
            .unwrap()
        );
        assert_eq!(
            (
                "greptime".to_string(),
                "public".to_string(),
                "Readings".to_string()
            ),
            table_idents_to_full_name(&extract_single("SELECT * FROM `Readings`"), &query_ctx)
                .unwrap()
        );
        assert_eq!(
            (
                "greptime".to_string(),
                "public".to_string(),
                "\u{212A}pi".to_string()
            ),
            table_idents_to_full_name(&extract_single("SELECT * FROM \u{212A}PI"), &query_ctx)
                .unwrap()
        );
        assert_eq!(
            (
                "greptime".to_string(),
                "public".to_string(),
                "\u{212A}PI".to_string()
            ),
            table_idents_to_full_name(&extract_single("SELECT * FROM \"\u{212A}PI\""), &query_ctx)
                .unwrap()
        );

        let stmt = ParserContext::create_with_dialect(
            "TQL EVAL (0, 10, '5s') Readings",
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap()
        .remove(0);
        assert!(matches!(stmt, Statement::Tql(_)));
        let tql_table = extract_tables_from_statement_checked(&stmt)
            .unwrap()
            .next()
            .unwrap();
        assert_eq!(
            (
                "greptime".to_string(),
                "public".to_string(),
                "Readings".to_string()
            ),
            table_idents_to_full_name(&tql_table, &query_ctx).unwrap()
        );
    }

    /// Ingestion stores the names it receives verbatim, so a lookup must not fold
    /// non-ASCII characters: `Датчик` only resolves to a table named `Датчик`.
    #[test]
    fn test_table_idents_to_full_name_keeps_non_ascii_names() {
        let query_ctx = Arc::new(QueryContext::with("greptime", "public"));

        let extract_single = |sql: &str| -> ObjectName {
            let stmt = ParserContext::create_with_dialect(
                sql,
                &GreptimeDbDialect {},
                ParseOptions::default(),
            )
            .unwrap()
            .remove(0);
            let mut tables = extract_tables_from_statement_checked(&stmt).unwrap();
            let table = tables.next().unwrap();
            assert!(tables.next().is_none());
            table
        };

        for sql in [
            "SELECT * FROM Датчик",
            r#"SELECT * FROM "Датчик""#,
            "SELECT * FROM `Датчик`",
        ] {
            assert_eq!(
                (
                    "greptime".to_string(),
                    "public".to_string(),
                    "Датчик".to_string()
                ),
                table_idents_to_full_name(&extract_single(sql), &query_ctx).unwrap(),
                "{sql}"
            );
        }

        // ASCII letters still fold, so the ASCII part of a mixed name is lowered.
        assert_eq!(
            (
                "greptime".to_string(),
                "public".to_string(),
                "Датчик_prod".to_string()
            ),
            table_idents_to_full_name(&extract_single("SELECT * FROM Датчик_PROD"), &query_ctx)
                .unwrap()
        );
        assert_eq!(
            (
                "greptime".to_string(),
                "public".to_string(),
                "Датчик_Prod".to_string()
            ),
            table_idents_to_full_name(
                &extract_single(r#"SELECT * FROM "Датчик_Prod""#),
                &query_ctx
            )
            .unwrap()
        );
    }
}
