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
use std::ops::ControlFlow;

use common_catalog::consts::DEFAULT_SCHEMA_NAME;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_query::Output;
use common_telemetry::{debug, warn};
use session::context::{Channel, QueryContextRef};
use session::table_name::table_idents_to_full_name;
use snafu::{IntoError, ResultExt};
use sql::ast::ObjectNamePartExt;
use sql::statements::comment::CommentObject;
use sql::statements::copy::{Copy, CopyDatabase};
use sql::statements::query::Query;
use sql::statements::show::ShowKind;
use sql::statements::statement::Statement;
use sql::util::extract_tables_from_statement_checked;
use sqlparser::ast::{Expr, ObjectName, TableFactor, Visit, Visitor};

use crate::error::{
    Error, ExternalSnafu, InvalidSqlSnafu, PermissionSnafu, Result, TableOperationSnafu,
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

    /// Lazily resolves [`DEFAULT_SCHEMA_NAME`] after parsing when a stateless SQL
    /// request omitted a database selector and was authorized for `public`.
    ///
    /// Must run after `parse_stmt` and before `SqlQueryInterceptor::post_parsing` so
    /// schema-dependent rewrites (e.g. `EeSqlQueryInterceptor` binding unqualified
    /// `SHOW TABLES` or 1-part system-schema relations) observe the resolved schema.
    ///
    /// Only runs when explicitly opted in via `allow_default_fallback` so stateful
    /// MySQL unselected-DB sessions, PostgreSQL empty `search_path` sessions, and
    /// callers without `public` access never auto-bind `public`.
    pub(crate) async fn maybe_bind_default_schema(
        &self,
        stmts: &[Statement],
        allow_default_fallback: bool,
        query_ctx: &QueryContextRef,
    ) -> Result<()> {
        if !allow_default_fallback || !query_ctx.current_schema().is_empty() || stmts.is_empty() {
            return Ok(());
        }
        if stmts.iter().all(is_known_schema_independent) {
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
            explicit_optional_database(show.database.as_deref(), query_ctx)
        }
        Statement::ShowTableStatus(show) => {
            explicit_optional_database(show.database.as_deref(), query_ctx)
        }
        Statement::ShowViews(show) => {
            explicit_optional_database(show.database.as_deref(), query_ctx)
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

/// Returns `true` only for statements provably independent of `query_ctx.current_schema()`.
///
/// This allowlist is intentionally tiny and fail-closed:
/// - Because `KvBackendCatalogManager::schema_exists` reads through `CachedKvBackend::get`,
///   resolving `public` on a warm frontend is an in-memory cache hit (0 metasrv RPCs),
///   so conservative false negatives have negligible steady-state cost.
/// - Conversely, a false positive would change observable behavior on statements that
///   read `current_schema()` directly or indirectly: e.g. `SELECT DATABASE()` / `SCHEMA()` /
///   `CURRENT_SCHEMA()` / `CURRENT_SCHEMAS(...)`, `SHOW SEARCH_PATH`, `SHOW ... WHERE ...`
///   expressions, admin functions (`ensure_admin_privilege`), unqualified tables/views, and
///   `DROP DATABASE public` (which compares against `current_schema()` to return `SchemaInUse`).
pub(crate) fn is_known_schema_independent(stmt: &Statement) -> bool {
    match stmt {
        Statement::Query(query) => is_table_and_function_free_query(query),
        Statement::Explain(explain) => is_known_schema_independent(&explain.statement),
        Statement::ShowDatabases(show) => matches!(show.kind, ShowKind::All | ShowKind::Like(_)),
        Statement::ShowCharset(kind) | Statement::ShowCollation(kind) => {
            matches!(kind, ShowKind::All | ShowKind::Like(_))
        }
        Statement::ShowStatus(_) | Statement::ShowVariables(_) | Statement::Use(_) => true,
        Statement::SetVariables(set) => set.search_path().is_none(),
        _ => false,
    }
}

/// Returns `true` only for constant/literal queries with no tables, CTEs, subqueries,
/// functions, or identifiers (e.g. `SELECT 1`, `SELECT 1 + 2 AS s`, `VALUES (1)`).
fn is_table_and_function_free_query(query: &Query) -> bool {
    struct SchemaDependencyFinder;

    impl Visitor for SchemaDependencyFinder {
        type Break = ();

        fn pre_visit_relation(&mut self, _relation: &ObjectName) -> ControlFlow<Self::Break> {
            ControlFlow::Break(())
        }

        fn pre_visit_table_factor(
            &mut self,
            _table_factor: &TableFactor,
        ) -> ControlFlow<Self::Break> {
            ControlFlow::Break(())
        }

        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
            // Reject functions (e.g. `DATABASE()`, `CURRENT_SCHEMA()`, admin UDFs),
            // identifiers (including niladic keywords like `CURRENT_SCHEMA`), and
            // subqueries so no schema-observing or table-referencing expression slips through.
            if matches!(
                expr,
                Expr::Function(_)
                    | Expr::Identifier(_)
                    | Expr::CompoundIdentifier(_)
                    | Expr::Subquery(_)
                    | Expr::InSubquery { .. }
                    | Expr::Exists { .. }
            ) {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }

    if query.hybrid_cte.is_some() || query.inner.with.is_some() {
        return false;
    }

    query.inner.visit(&mut SchemaDependencyFinder).is_continue()
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use common_error::ext::ErrorExt;
    use session::context::QueryContext;
    use sql::dialect::GreptimeDbDialect;
    use sql::parser::{ParseOptions, ParserContext};

    use super::{is_known_schema_independent, resolve_database_scopes};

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

    #[test]
    fn test_is_known_schema_independent_allowlist() {
        for sql in [
            "SELECT 1",
            "SELECT 1 + 2 AS sum, 'ok'",
            "VALUES (1, 'a')",
            "EXPLAIN SELECT 1",
            "SHOW DATABASES",
            "SHOW DATABASES LIKE 'p%'",
            "SHOW CHARSET",
            "SHOW COLLATION LIKE 'utf8%'",
            "SHOW STATUS",
            "SHOW VARIABLES TIME_ZONE",
            "USE analytics",
            "SET TIME_ZONE = 'UTC'",
        ] {
            assert!(
                is_known_schema_independent(&parse_one(sql)),
                "expected schema-independent: {sql}"
            );
        }

        for sql in [
            "SELECT * FROM t",
            "SELECT * FROM analytics.t",
            "SELECT DATABASE()",
            "SELECT SCHEMA()",
            "SELECT CURRENT_SCHEMA()",
            "SELECT CURRENT_SCHEMA",
            "SELECT CURRENT_SCHEMAS(false)",
            "SELECT flush_table('t')",
            "SELECT (SELECT 1)",
            "WITH cte AS (SELECT 1) SELECT * FROM cte",
            "SHOW DATABASES WHERE Database = DATABASE()",
            "SHOW TABLES",
            "SHOW TABLES FROM analytics",
            "SHOW SEARCH_PATH",
            "DROP DATABASE public",
            "ALTER DATABASE public SET 'ttl' = '1d'",
            "SET search_path TO public",
            "ADMIN flush_table('t')",
        ] {
            assert!(
                !is_known_schema_independent(&parse_one(sql)),
                "expected default-schema resolution: {sql}"
            );
        }
    }
}
