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

use std::collections::HashSet;

use catalog::system_schema::pg_catalog;
use common_catalog::consts::{DEFAULT_SCHEMA_NAME, PG_CATALOG_NAME};
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_query::Output;
use common_telemetry::{debug, warn};
use session::context::{Channel, QueryContextRef};
use session::table_name::table_idents_to_full_name;
use snafu::{IntoError, ResultExt};
use sql::ast::{Ident, ObjectName, ObjectNamePart, ObjectNamePartExt, normalize_ident};
use sql::statements::comment::CommentObject;
use sql::statements::copy::{Copy, CopyDatabase};
use sql::statements::statement::Statement;
use sql::util::{extract_tables_from_statement_checked, visit_query_table_names_mut};

use crate::error::{
    CatalogSnafu, Error, ExternalSnafu, InvalidSqlSnafu, PermissionSnafu, Result,
    TableOperationSnafu,
};
use crate::instance::Instance;

impl Instance {
    /// Filters unauthorized candidates before selecting an existing schema.
    pub(crate) async fn set_search_path(
        &self,
        schemas: Vec<String>,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        let mut authorized = Vec::with_capacity(schemas.len());
        let provider = self.plugins.get::<auth::UserProviderRef>();
        let user = query_ctx.current_user();
        for schema in schemas {
            let schema = if schema == "$user" {
                user.username().to_string()
            } else {
                schema
            };
            if schema.is_empty() {
                continue;
            }
            if let Some(provider) = &provider {
                match provider
                    .authorize(query_ctx.current_catalog(), &schema, &user)
                    .await
                {
                    Ok(()) => {}
                    Err(error)
                        if matches!(
                            error.status_code(),
                            StatusCode::PermissionDenied | StatusCode::AccessDenied
                        ) =>
                    {
                        debug!(user = user.username(), protocol = %query_ctx.channel(),
                            catalog = query_ctx.current_catalog(), schema = %schema,
                            process_id = query_ctx.process_id(), reason = %error.status_code(),
                            "Skipping unauthorized search_path candidate");
                        continue;
                    }
                    Err(error) => return Err(error).context(PermissionSnafu),
                }
            }
            authorized.push(schema);
        }
        self.statement_executor
            .set_search_path(authorized, query_ctx)
            .await
            .context(TableOperationSnafu)
    }

    /// Authorizes an explicit database access without changing the session.
    pub(crate) async fn authorize_database(
        &self,
        catalog: &str,
        schema: &str,
        query_ctx: &QueryContextRef,
    ) -> Result<()> {
        let Some(provider) = self.plugins.get::<auth::UserProviderRef>() else {
            return Ok(());
        };
        let user = query_ctx.current_user();
        if let Err(error) = provider.authorize(catalog, schema, &user).await {
            if matches!(
                error.status_code(),
                StatusCode::PermissionDenied | StatusCode::AccessDenied
            ) {
                warn!(user = user.username(), protocol = %query_ctx.channel(), catalog, schema,
                    previous_schema = %query_ctx.current_schema(), process_id = query_ctx.process_id(),
                    reason = %error.status_code(), "Database access denied");
            }
            return Err(error).context(PermissionSnafu);
        }
        Ok(())
    }

    /// Resolve an authorized stateless request's omitted schema before gRPC
    /// and SQL interceptors, matching HTTP SQL. Stateful sessions never opt in.
    pub(crate) async fn maybe_bind_default_schema(
        &self,
        query_ctx: &QueryContextRef,
    ) -> Result<()> {
        if !query_ctx.take_allow_default_schema_fallback() || !query_ctx.current_schema().is_empty()
        {
            return Ok(());
        }
        if self
            .is_valid_schema_inner(query_ctx.current_catalog(), DEFAULT_SCHEMA_NAME)
            .await?
        {
            query_ctx.set_current_schema(DEFAULT_SCHEMA_NAME);
        }
        Ok(())
    }

    /// Resolves reads left bare by the PostgreSQL wire parser before the statement is authorized.
    pub(crate) async fn bind_pg_catalog_reads(
        &self,
        stmt: &mut Statement,
        query_ctx: &QueryContextRef,
    ) -> Result<()> {
        if query_ctx.channel() != Channel::Postgres {
            return Ok(());
        }
        let schema = query_ctx.current_schema();
        if schema == PG_CATALOG_NAME {
            return Ok(());
        }

        let mut candidates = HashSet::new();
        visit_read_table_names_mut(stmt, |name| {
            if let Some(table) = bare_table_name(name)
                && pg_catalog::is_pg_catalog_table(&table)
            {
                candidates.insert(table);
            }
        });

        let catalog = query_ctx.current_catalog();
        let mut missing = HashSet::new();
        for table in candidates {
            if !self
                .catalog_manager
                .table_exists(catalog, &schema, &table, Some(query_ctx))
                .await
                .context(CatalogSnafu)?
            {
                missing.insert(table);
            }
        }
        if !missing.is_empty() {
            visit_read_table_names_mut(stmt, |name| {
                if bare_table_name(name).is_some_and(|table| missing.contains(&table)) {
                    name.0
                        .insert(0, ObjectNamePart::Identifier(Ident::new(PG_CATALOG_NAME)));
                }
            });
        }
        Ok(())
    }

    /// Checks explicit targets before planning when no default scope is authorized.
    pub(crate) async fn check_unselected_database(
        &self,
        stmt: &Statement,
        query_ctx: &QueryContextRef,
    ) -> Result<()> {
        if !matches!(
            query_ctx.channel(),
            Channel::Mysql | Channel::HttpSql | Channel::Grpc
        ) || !query_ctx.current_schema().is_empty()
        {
            return Ok(());
        }
        for (catalog, schema) in resolve_database_scopes(stmt, query_ctx)? {
            self.authorize_database(&catalog, &schema, query_ctx)
                .await?;
        }
        Ok(())
    }
}

fn bare_table_name(name: &ObjectName) -> Option<String> {
    match name.0.as_slice() {
        [part] => part.as_ident().map(normalize_ident),
        _ => None,
    }
}

fn visit_read_table_names_mut(stmt: &mut Statement, mut visit: impl FnMut(&mut ObjectName)) {
    match stmt {
        Statement::DescribeTable(desc) => visit(desc.name_mut()),
        Statement::Query(query) => visit_query_table_names_mut(query, visit),
        Statement::DeclareCursor(cursor) => visit_query_table_names_mut(&mut cursor.query, visit),
        Statement::Explain(explain) => visit_read_table_names_mut(&mut explain.statement, visit),
        Statement::CreateView(view) => visit_read_table_names_mut(&mut view.query, visit),
        Statement::Copy(Copy::CopyQueryTo(copy)) => {
            visit_read_table_names_mut(&mut copy.query, visit)
        }
        _ => {}
    }
}

fn resolve_database_scopes(
    stmt: &Statement,
    query_ctx: &QueryContextRef,
) -> Result<HashSet<(String, String)>> {
    let mut scopes = HashSet::new();
    let tables = extract_tables_from_statement_checked(stmt).ok_or_else(no_database_selected)?;
    for table in tables {
        let (catalog, schema, _) = table_idents_to_full_name(&table, query_ctx)
            .map_err(BoxedError::new)
            .context(ExternalSnafu)?;
        if schema.is_empty() {
            return Err(no_database_selected());
        }
        scopes.insert((catalog, schema));
    }
    match classify_statement_database_scope(stmt, query_ctx)? {
        StatementDatabaseScope::Explicit(catalog, schema) => {
            scopes.insert((catalog, schema));
        }
        StatementDatabaseScope::NoDatabaseRequired => {}
        StatementDatabaseScope::TablesRequired
        | StatementDatabaseScope::RequiresSelectedDatabase => {
            if scopes.is_empty() {
                return Err(no_database_selected());
            }
        }
    }
    Ok(scopes)
}

enum StatementDatabaseScope {
    /// The statement explicitly names a database, as in SHOW TABLES FROM db.
    Explicit(String, String),
    /// Table extraction must yield at least one target.
    TablesRequired,
    /// The statement can run without a database if it references no tables.
    NoDatabaseRequired,
    /// The statement can legitimately yield no tables but then needs a selected database.
    RequiresSelectedDatabase,
}

fn classify_statement_database_scope(
    stmt: &Statement,
    query_ctx: &QueryContextRef,
) -> Result<StatementDatabaseScope> {
    match stmt {
        Statement::Explain(explain) => {
            classify_statement_database_scope(&explain.statement, query_ctx)
        }
        Statement::ShowTables(show) => {
            explicit_optional_database(show.database.as_ref().map(|d| d.value.as_str()), query_ctx)
        }
        Statement::ShowTableStatus(show) => {
            explicit_optional_database(show.database.as_ref().map(|d| d.value.as_str()), query_ctx)
        }
        Statement::ShowViews(show) => {
            explicit_optional_database(show.database.as_ref().map(|d| d.value.as_str()), query_ctx)
        }
        Statement::CreateDatabase(create) => explicit_database_name(&create.name, query_ctx),
        Statement::AlterDatabase(alter) => explicit_database_name(alter.database_name(), query_ctx),
        Statement::DropDatabase(drop) => explicit_database_name(drop.name(), query_ctx),
        Statement::ShowCreateDatabase(show) => {
            explicit_database_name(&show.database_name, query_ctx)
        }
        Statement::Copy(copy) => match copy {
            Copy::CopyDatabase(CopyDatabase::To(args) | CopyDatabase::From(args)) => {
                explicit_database_name(&args.database_name, query_ctx)
            }
            Copy::CopyTable(_) => Ok(StatementDatabaseScope::TablesRequired),
            Copy::CopyQueryTo(_) => Ok(StatementDatabaseScope::RequiresSelectedDatabase),
        },
        Statement::Comment(comment) => match &comment.object {
            CommentObject::Flow(_) => Ok(StatementDatabaseScope::NoDatabaseRequired),
            CommentObject::Table(_) | CommentObject::Column { .. } => {
                Ok(StatementDatabaseScope::TablesRequired)
            }
        },
        Statement::Query(_)
        | Statement::Use(_)
        | Statement::SetVariables(_)
        | Statement::ShowVariables(_)
        | Statement::ShowDatabases(_)
        | Statement::ShowCharset(_)
        | Statement::ShowCollation(_)
        | Statement::ShowStatus(_)
        | Statement::ShowSearchPath(_)
        | Statement::ShowProcesslist(_)
        | Statement::ShowFlows(_)
        | Statement::ShowFlowStatus(_)
        | Statement::ShowCreateFlow(_)
        | Statement::DropFlow(_)
        | Statement::Kill(_) => Ok(StatementDatabaseScope::NoDatabaseRequired),
        #[cfg(feature = "enterprise")]
        Statement::ShowTriggers(_)
        | Statement::ShowCreateTrigger(_)
        | Statement::DropTrigger(_) => Ok(StatementDatabaseScope::NoDatabaseRequired),
        #[cfg(feature = "enterprise")]
        Statement::AlterTrigger(alter) => match &alter.operation.trigger_on {
            None => Ok(StatementDatabaseScope::NoDatabaseRequired),
            Some(_) => Ok(StatementDatabaseScope::RequiresSelectedDatabase),
        },
        Statement::Insert(_)
        | Statement::Delete(_)
        | Statement::CreateTable(_)
        | Statement::CreateExternalTable(_)
        | Statement::CreateTableLike(_)
        | Statement::CreateFlow(_)
        | Statement::CreateView(_)
        | Statement::DropTable(_)
        | Statement::DropView(_)
        | Statement::AlterTable(_)
        | Statement::TruncateTable(_)
        | Statement::DescribeTable(_)
        | Statement::ShowCreateTable(_)
        | Statement::ShowCreateView(_)
        | Statement::ShowColumns(_)
        | Statement::ShowIndex(_)
        | Statement::ShowRegion(_) => Ok(StatementDatabaseScope::TablesRequired),
        #[cfg(feature = "enterprise")]
        Statement::UndropTable(_) => Ok(StatementDatabaseScope::TablesRequired),
        Statement::Admin(_)
        | Statement::Tql(_)
        | Statement::DeclareCursor(_)
        | Statement::FetchCursor(_)
        | Statement::CloseCursor(_) => Ok(StatementDatabaseScope::RequiresSelectedDatabase),
        #[cfg(feature = "enterprise")]
        Statement::CreateTrigger(_) => Ok(StatementDatabaseScope::RequiresSelectedDatabase),
    }
}

fn explicit_optional_database(
    database: Option<&str>,
    query_ctx: &QueryContextRef,
) -> Result<StatementDatabaseScope> {
    let schema = database
        .filter(|schema| !schema.is_empty())
        .ok_or_else(no_database_selected)?;
    Ok(StatementDatabaseScope::Explicit(
        query_ctx.current_catalog().to_string(),
        schema.to_string(),
    ))
}

fn explicit_database_name(
    name: &ObjectName,
    query_ctx: &QueryContextRef,
) -> Result<StatementDatabaseScope> {
    let (catalog, schema) = match &name.0[..] {
        [schema] => (
            query_ctx.current_catalog().to_string(),
            schema.to_string_unquoted(),
        ),
        [catalog, schema] => (catalog.to_string_unquoted(), schema.to_string_unquoted()),
        _ => {
            return InvalidSqlSnafu {
                err_msg: format!("Invalid database name: {name}"),
            }
            .fail();
        }
    };
    if schema.is_empty() {
        return Err(no_database_selected());
    }
    Ok(StatementDatabaseScope::Explicit(catalog, schema))
}

fn no_database_selected() -> Error {
    ExternalSnafu.into_error(BoxedError::new(
        session::SessionError::NoDatabaseSelected {},
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use common_error::ext::ErrorExt;
    use session::context::QueryContext;
    use sql::dialect::GreptimeDbDialect;
    use sql::parser::{ParseOptions, ParserContext};

    use super::resolve_database_scopes;

    fn parse_one(sql: &str) -> sql::statements::statement::Statement {
        ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
            .unwrap()
            .remove(0)
    }

    #[test]
    fn test_catalog_scoped_and_session_statements() {
        let ctx = Arc::new(QueryContext::with("greptime", ""));
        for sql in [
            "SHOW FLOWS",
            "SHOW FLOW STATUS",
            "SHOW CREATE FLOW greptime.rollup",
            "SHOW CREATE FLOW rollup",
            "DROP FLOW rollup",
            "COMMENT ON FLOW rollup IS 'desc'",
            "COMMENT ON FLOW greptime.rollup IS 'desc'",
            "SHOW SEARCH_PATH",
            #[cfg(feature = "enterprise")]
            "SHOW TRIGGERS",
            #[cfg(feature = "enterprise")]
            "SHOW CREATE TRIGGER greptime.my_trigger",
            #[cfg(feature = "enterprise")]
            "SHOW CREATE TRIGGER my_trigger",
            #[cfg(feature = "enterprise")]
            "DROP TRIGGER my_trigger",
            #[cfg(feature = "enterprise")]
            "ALTER TRIGGER my_trigger RENAME TO renamed_trigger",
        ] {
            let scopes = resolve_database_scopes(&parse_one(sql), &ctx).unwrap();
            assert!(scopes.is_empty(), "{sql}: {scopes:?}");
        }
    }

    #[test]
    fn test_explicit_database_scopes() {
        let ctx = Arc::new(QueryContext::with("greptime", ""));
        let expected = HashSet::from([("greptime".to_string(), "analytics".to_string())]);
        for sql in [
            "CREATE FLOW f SINK TO analytics.sink AS SELECT * FROM analytics.src",
            "COMMENT ON TABLE analytics.t IS 'desc'",
            "SHOW TABLES FROM analytics",
            "EXPLAIN SELECT * FROM analytics.src",
            #[cfg(feature = "enterprise")]
            "CREATE TRIGGER my_trigger ON (SELECT * FROM analytics.src) EVERY '1 minute' NOTIFY (WEBHOOK alert URL 'http://127.0.0.1:8080')",
            #[cfg(feature = "enterprise")]
            "ALTER TRIGGER my_trigger ON (SELECT * FROM analytics.src) EVERY '1 minute'",
        ] {
            assert_eq!(
                expected,
                resolve_database_scopes(&parse_one(sql), &ctx).unwrap(),
                "{sql}"
            );
        }
    }

    #[test]
    fn test_unselected_database_rejects_missing_scopes() {
        let ctx = Arc::new(QueryContext::with("greptime", ""));
        for sql in [
            "ADMIN flush_table('public.t')",
            "SHOW TABLES",
            "SHOW CREATE TABLE t",
            "COMMENT ON TABLE t IS 'desc'",
            "CREATE FLOW f SINK TO sink AS SELECT * FROM analytics.src",
            "CREATE FLOW f SINK TO analytics.sink AS SELECT * FROM src",
            "COPY (SELECT 1) TO '/tmp/out.parquet'",
            "TQL EVAL (0, 10, '5s') 1",
            #[cfg(feature = "enterprise")]
            "CREATE TRIGGER my_trigger ON (SELECT 1) EVERY '1 minute' NOTIFY (WEBHOOK alert URL 'http://127.0.0.1:8080')",
            #[cfg(feature = "enterprise")]
            "ALTER TRIGGER my_trigger ON (SELECT * FROM src) EVERY '1 minute'",
            #[cfg(feature = "enterprise")]
            "ALTER TRIGGER my_trigger ON (SELECT 1) EVERY '1 minute'",
        ] {
            let err = resolve_database_scopes(&parse_one(sql), &ctx).unwrap_err();
            let message = err.output_msg();
            assert!(message.contains("No database selected"), "{sql}: {message}");
        }
    }
}
