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

use std::str::FromStr;

use chrono::{DateTime, Utc};
use snafu::{OptionExt, ResultExt};
use sqlparser::ast::{Ident, Query, SetExpr, Value};
use sqlparser::dialect::Dialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError, ParserOptions};
use sqlparser::tokenizer::{Token, TokenWithSpan};

use crate::ast::{Expr, ObjectName};
use crate::error::{self, InvalidSqlSnafu, Result, SyntaxSnafu};
use crate::parsers::tql_parser;
use crate::statements::kill::Kill;
use crate::statements::statement::Statement;
use crate::statements::transform_statements;

pub const FLOW: &str = "FLOW";

/// The maximum set-expression nesting depth allowed in a single query, i.e. the
/// number of chained `UNION` / `EXCEPT` / `INTERSECT` operations (and
/// parenthesized subqueries) in its body.
///
/// Parsing such a chain is iterative and cheap, but later stages each recurse
/// once per level: cloning the statement in `TryFrom<&Statement> for
/// DfStatement`, the Substrait encode in `PlanRewriter::new`, DataFusion's
/// `insert_to_plan`, and sqlparser's own `Clone` / `Display` / `Drop` / `span`
/// impls. A long enough chain overflows the worker thread's stack and aborts the
/// whole process (see #11064). Rejecting over-deep chains right after parsing
/// bounds every one of those paths with a single limit.
///
/// The limit is deliberately conservative: GreptimeDB polls queries on 2 MiB
/// worker stacks, where the overflow is reached in the low thousands of
/// branches, so this leaves a wide safety margin while staying far above any
/// realistic query.
const MAX_SET_EXPR_DEPTH: usize = 400;

/// Returns the maximum set-expression nesting depth of `query`.
///
/// The walk is iterative (an explicit stack, not recursion) so that measuring a
/// deep chain cannot itself overflow the thread stack.
fn set_expr_depth(query: &Query) -> usize {
    let mut max_depth = 0;
    // Each entry is a set expression and the nesting depth at which it sits.
    let mut stack = vec![(query.body.as_ref(), 1usize)];
    while let Some((expr, depth)) = stack.pop() {
        max_depth = max_depth.max(depth);
        match expr {
            SetExpr::SetOperation { left, right, .. } => {
                stack.push((left.as_ref(), depth + 1));
                stack.push((right.as_ref(), depth + 1));
            }
            SetExpr::Query(inner) => {
                stack.push((inner.body.as_ref(), depth + 1));
            }
            _ => {}
        }
    }
    max_depth
}

/// SQL Parser options.
#[derive(Clone, Debug, Default)]
pub struct ParseOptions {
    /// If set, TQL parameter expressions containing `now()` will be evaluated
    /// against this scheduled time instead of wall-clock time.
    pub scheduled_time: Option<DateTime<Utc>>,
}

/// GrepTime SQL parser context, a simple wrapper for Datafusion SQL parser.
pub struct ParserContext<'a> {
    pub(crate) parser: Parser<'a>,
    pub(crate) sql: &'a str,
    /// Optional scheduled time for `now()` evaluation in TQL parameters.
    pub(crate) scheduled_time: Option<DateTime<Utc>>,
}

impl ParserContext<'_> {
    /// Construct a new ParserContext.
    pub fn new<'a>(dialect: &'a dyn Dialect, sql: &'a str) -> Result<ParserContext<'a>> {
        let parser = Parser::new(dialect)
            .with_options(ParserOptions::new().with_trailing_commas(true))
            .try_with_sql(sql)
            .context(SyntaxSnafu)?;

        Ok(ParserContext {
            parser,
            sql,
            scheduled_time: None,
        })
    }

    /// Parses parser context to Query.
    pub fn parser_query(&mut self) -> Result<Box<Query>> {
        self.parser.parse_query().context(SyntaxSnafu)
    }

    /// Parses SQL with given dialect
    pub fn create_with_dialect(
        sql: &str,
        dialect: &dyn Dialect,
        opts: ParseOptions,
    ) -> Result<Vec<Statement>> {
        let mut stmts: Vec<Statement> = Vec::new();

        let mut parser_ctx = ParserContext::new(dialect, sql)?;
        parser_ctx.scheduled_time = opts.scheduled_time;

        let mut expecting_statement_delimiter = false;
        loop {
            // ignore empty statements (between successive statement delimiters)
            while parser_ctx.parser.consume_token(&Token::SemiColon) {
                expecting_statement_delimiter = false;
            }

            if parser_ctx.parser.peek_token() == Token::EOF {
                break;
            }
            if expecting_statement_delimiter {
                return parser_ctx.unsupported(parser_ctx.peek_token_as_string());
            }

            let statement = parser_ctx.parse_statement()?;
            // Reject over-deep set-expression chains before any later stage walks
            // the statement recursively (see `MAX_SET_EXPR_DEPTH`). This runs
            // before `transform_statements` below, which also recurses.
            if let Statement::Query(query) = &statement {
                let depth = set_expr_depth(&query.inner);
                if depth > MAX_SET_EXPR_DEPTH {
                    return InvalidSqlSnafu {
                        msg: format!(
                            "query set-expression chain is too deep ({depth} levels, limit \
                             {MAX_SET_EXPR_DEPTH}); reduce the number of \
                             UNION/EXCEPT/INTERSECT branches"
                        ),
                    }
                    .fail();
                }
            }
            stmts.push(statement);
            expecting_statement_delimiter = true;
        }

        transform_statements(&mut stmts)?;

        Ok(stmts)
    }

    pub fn parse_table_name(sql: &str, dialect: &dyn Dialect) -> Result<ObjectName> {
        let parser = Parser::new(dialect)
            .with_options(ParserOptions::new().with_trailing_commas(true))
            .try_with_sql(sql)
            .context(SyntaxSnafu)?;
        ParserContext {
            parser,
            sql,
            scheduled_time: None,
        }
        .intern_parse_table_name()
    }

    pub(crate) fn intern_parse_table_name(&mut self) -> Result<ObjectName> {
        let raw_table_name =
            self.parser
                .parse_object_name(false)
                .context(error::UnexpectedSnafu {
                    expected: "a table name",
                    actual: self.parser.peek_token().to_string(),
                })?;
        Self::canonicalize_object_name(raw_table_name)
    }

    /// [`Self::parse_table_name`] that also refuses a text the dialect parses only
    /// as a prefix of itself.
    ///
    /// [`Self::parse_table_name`] reads one object name and stops at the first token
    /// it cannot use, so `"a"."b" trailing` would otherwise resolve to `a.b` with the
    /// rest silently dropped.
    pub fn parse_table_name_fully(sql: &str, dialect: &dyn Dialect) -> Result<ObjectName> {
        let parser = Parser::new(dialect)
            .with_options(ParserOptions::new().with_trailing_commas(true))
            .try_with_sql(sql)
            .context(SyntaxSnafu)?;
        let mut context = ParserContext {
            parser,
            sql,
            scheduled_time: None,
        };
        let name = context.intern_parse_table_name()?;
        let trailing = context.parser.peek_token();
        if trailing.token != Token::EOF {
            return error::UnexpectedTokenSnafu {
                expected: "the end of the table name",
                actual: trailing.to_string(),
            }
            .fail();
        }
        Ok(name)
    }

    pub fn parse_function(sql: &str, dialect: &dyn Dialect) -> Result<Expr> {
        let mut parser = Parser::new(dialect)
            .with_options(ParserOptions::new().with_trailing_commas(true))
            .try_with_sql(sql)
            .context(SyntaxSnafu)?;

        let function_name = parser.parse_identifier().context(SyntaxSnafu)?;
        parser
            .parse_function(vec![function_name].into())
            .context(SyntaxSnafu)
    }

    /// Parses parser context to a set of statements.
    pub fn parse_statement(&mut self) -> Result<Statement> {
        match self.parser.peek_token().token {
            Token::Word(w) => match w.keyword {
                Keyword::CREATE => {
                    let _ = self.parser.next_token();
                    self.parse_create()
                }

                Keyword::EXPLAIN => {
                    let _ = self.parser.next_token();
                    self.parse_explain()
                }

                Keyword::SHOW => {
                    let _ = self.parser.next_token();
                    self.parse_show()
                }

                Keyword::DELETE => self.parse_delete(),

                Keyword::DESCRIBE | Keyword::DESC => {
                    let _ = self.parser.next_token();
                    self.parse_describe()
                }

                Keyword::INSERT => self.parse_insert(),

                Keyword::REPLACE => self.parse_replace(),

                Keyword::SELECT | Keyword::VALUES => self.parse_query(),

                Keyword::WITH => self.parse_with_tql(),

                Keyword::ALTER => self.parse_alter(),

                Keyword::DROP => self.parse_drop(),

                Keyword::COPY => self.parse_copy(),

                Keyword::TRUNCATE => self.parse_truncate(),

                Keyword::COMMENT => self.parse_comment(),

                Keyword::SET => self.parse_set_variables(),

                Keyword::ADMIN => self.parse_admin_command(),

                Keyword::NoKeyword
                    if w.quote_style.is_none() && w.value.to_uppercase() == tql_parser::TQL =>
                {
                    self.parse_tql(false)
                }

                #[cfg(feature = "enterprise")]
                Keyword::NoKeyword
                    if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("UNDROP") =>
                {
                    self.parse_undrop_table()
                }

                Keyword::DECLARE => self.parse_declare_cursor(),

                Keyword::FETCH => self.parse_fetch_cursor(),

                Keyword::CLOSE => self.parse_close_cursor(),

                Keyword::USE => {
                    let _ = self.parser.next_token();

                    let database_name = self.parser.parse_identifier().with_context(|_| {
                        error::UnexpectedSnafu {
                            expected: "a database name",
                            actual: self.peek_token_as_string(),
                        }
                    })?;
                    Ok(Statement::Use(
                        Self::canonicalize_identifier(database_name).value,
                    ))
                }

                Keyword::KILL => {
                    let _ = self.parser.next_token();
                    let kill = if self.parser.parse_keyword(Keyword::QUERY) {
                        // MySQL KILL QUERY <connection id> statements
                        let connection_id_exp =
                            self.parser.parse_number_value().with_context(|_| {
                                error::UnexpectedSnafu {
                                    expected: "MySQL numeric connection id",
                                    actual: self.peek_token_as_string(),
                                }
                            })?;
                        let Value::Number(s, _) = connection_id_exp.value else {
                            return error::UnexpectedTokenSnafu {
                                expected: "MySQL numeric connection id",
                                actual: connection_id_exp.to_string(),
                            }
                            .fail();
                        };

                        let connection_id = u32::from_str(&s).map_err(|_| {
                            error::UnexpectedTokenSnafu {
                                expected: "MySQL numeric connection id",
                                actual: s,
                            }
                            .build()
                        })?;
                        Kill::ConnectionId(connection_id)
                    } else {
                        let process_id_ident =
                            self.parser.parse_literal_string().with_context(|_| {
                                error::UnexpectedSnafu {
                                    expected: "process id string literal",
                                    actual: self.peek_token_as_string(),
                                }
                            })?;
                        Kill::ProcessId(process_id_ident)
                    };

                    Ok(Statement::Kill(kill))
                }

                _ => self.unsupported(self.peek_token_as_string()),
            },
            Token::LParen => self.parse_query(),
            unexpected => self.unsupported(unexpected.to_string()),
        }
    }

    /// Parses MySQL style 'PREPARE stmt_name FROM stmt' into a (stmt_name, stmt) tuple.
    pub fn parse_mysql_prepare_stmt(sql: &str, dialect: &dyn Dialect) -> Result<(String, String)> {
        ParserContext::new(dialect, sql)?.parse_mysql_prepare()
    }

    /// Parses MySQL style 'EXECUTE stmt_name USING param_list' into a stmt_name string and a list of parameters.
    pub fn parse_mysql_execute_stmt(
        sql: &str,
        dialect: &dyn Dialect,
    ) -> Result<(String, Vec<Expr>)> {
        ParserContext::new(dialect, sql)?.parse_mysql_execute()
    }

    /// Parses MySQL style 'DEALLOCATE stmt_name' into a stmt_name string.
    pub fn parse_mysql_deallocate_stmt(sql: &str, dialect: &dyn Dialect) -> Result<String> {
        ParserContext::new(dialect, sql)?.parse_deallocate()
    }

    /// Raises an "unsupported statement" error.
    pub fn unsupported<T>(&self, keyword: String) -> Result<T> {
        error::UnsupportedSnafu { keyword }.fail()
    }

    // Report unexpected token
    pub(crate) fn expected<T>(&self, expected: &str, found: TokenWithSpan) -> Result<T> {
        Err(ParserError::ParserError(format!(
            "Expected {expected}, found: {found}",
        )))
        .context(SyntaxSnafu)
    }

    pub fn matches_keyword(&mut self, expected: Keyword) -> bool {
        match self.parser.peek_token().token {
            Token::Word(w) => w.keyword == expected,
            _ => false,
        }
    }

    pub fn consume_token(&mut self, expected: &str) -> bool {
        if self.peek_token_as_string().to_uppercase() == *expected.to_uppercase() {
            let _ = self.parser.next_token();
            true
        } else {
            false
        }
    }

    #[inline]
    pub(crate) fn peek_token_as_string(&self) -> String {
        self.parser.peek_token().to_string()
    }

    /// Canonicalize the identifier to lowercase if it's not quoted.
    ///
    /// Delegates to [crate::ast::normalize_ident] so DDL, lookup and planning
    /// fold names with one rule.
    pub fn canonicalize_identifier(ident: Ident) -> Ident {
        if ident.quote_style.is_some() {
            ident
        } else {
            Ident::new(crate::ast::normalize_ident(&ident))
        }
    }

    /// Like [canonicalize_identifier] but for [ObjectName].
    pub(crate) fn canonicalize_object_name(object_name: ObjectName) -> Result<ObjectName> {
        object_name
            .0
            .into_iter()
            .map(|x| {
                x.as_ident()
                    .cloned()
                    .map(Self::canonicalize_identifier)
                    .with_context(|| InvalidSqlSnafu {
                        msg: format!("not an ident: '{x}'"),
                    })
            })
            .collect::<Result<Vec<_>>>()
            .map(Into::into)
    }

    /// Simply a shortcut for sqlparser's same name method `parse_object_name`,
    /// but with constant argument "false".
    /// Because the argument is always "false" for us (it's introduced by BigQuery),
    /// we don't want to write it again and again.
    pub(crate) fn parse_object_name(&mut self) -> std::result::Result<ObjectName, ParserError> {
        self.parser.parse_object_name(false)
    }
}

#[cfg(test)]
mod tests {

    use datatypes::prelude::ConcreteDataType;
    use sqlparser::dialect::MySqlDialect;

    use super::*;
    use crate::ast::ObjectNamePartExt;
    use crate::dialect::GreptimeDbDialect;
    use crate::statements::create::CreateTable;
    use crate::statements::sql_data_type_to_concrete_data_type;

    #[test]
    fn reject_deep_set_expr_chain() {
        // Regression for #11064: a long `UNION ALL` chain used to abort the whole
        // process with a stack overflow in the stages that run after parsing.
        // Parsing is iterative, so we reject over-deep chains right after it. The
        // check runs on a deliberately small (1 MiB) stack here to prove that
        // neither the depth walk nor the error path depends on a deep stack.
        std::thread::Builder::new()
            .stack_size(1024 * 1024)
            .spawn(|| {
                let branch = " UNION ALL SELECT 1 AS a";

                let too_deep = format!("SELECT 1 AS a{}", branch.repeat(MAX_SET_EXPR_DEPTH + 50));
                let err = ParserContext::create_with_dialect(
                    &too_deep,
                    &GreptimeDbDialect {},
                    ParseOptions::default(),
                )
                .unwrap_err();
                assert!(
                    matches!(err, error::Error::InvalidSql { .. }),
                    "expected InvalidSql, got {err:?}"
                );

                // A shallow chain is unaffected.
                let shallow = format!("SELECT 1 AS a{}", branch.repeat(5));
                let stmts = ParserContext::create_with_dialect(
                    &shallow,
                    &GreptimeDbDialect {},
                    ParseOptions::default(),
                )
                .unwrap();
                assert_eq!(stmts.len(), 1);
                assert!(matches!(stmts[0], Statement::Query(_)));
            })
            .unwrap()
            .join()
            .unwrap();
    }

    fn test_timestamp_precision(sql: &str, expected_type: ConcreteDataType) {
        match ParserContext::create_with_dialect(
            sql,
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap()
        .pop()
        .unwrap()
        {
            Statement::CreateTable(CreateTable { columns, .. }) => {
                let ts_col = columns.first().unwrap();
                assert_eq!(
                    expected_type,
                    sql_data_type_to_concrete_data_type(ts_col.data_type()).unwrap()
                );
            }
            _ => unreachable!(),
        }
    }

    #[test]
    pub fn test_create_table_with_precision() {
        test_timestamp_precision(
            "create table demo (ts timestamp time index, cnt int);",
            ConcreteDataType::timestamp_millisecond_datatype(),
        );
        test_timestamp_precision(
            "create table demo (ts timestamp(0) time index, cnt int);",
            ConcreteDataType::timestamp_second_datatype(),
        );
        test_timestamp_precision(
            "create table demo (ts timestamp(3) time index, cnt int);",
            ConcreteDataType::timestamp_millisecond_datatype(),
        );
        test_timestamp_precision(
            "create table demo (ts timestamp(6) time index, cnt int);",
            ConcreteDataType::timestamp_microsecond_datatype(),
        );
        test_timestamp_precision(
            "create table demo (ts timestamp(9) time index, cnt int);",
            ConcreteDataType::timestamp_nanosecond_datatype(),
        );
    }

    #[test]
    #[should_panic]
    pub fn test_create_table_with_invalid_precision() {
        test_timestamp_precision(
            "create table demo (ts timestamp(1) time index, cnt int);",
            ConcreteDataType::timestamp_millisecond_datatype(),
        );
    }

    #[test]
    pub fn test_unquoted_non_ascii_identifier_stored_as_queried() {
        let stmt = ParserContext::create_with_dialect(
            "CREATE TABLE \u{212A}PI (ts TIMESTAMP TIME INDEX)",
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap()
        .remove(0);
        let Statement::CreateTable(CreateTable { name, .. }) = stmt else {
            unreachable!()
        };
        let crate::ast::ObjectNamePart::Identifier(stored) = &name.0[0] else {
            unreachable!()
        };
        // ASCII folding only: the Kelvin sign keeps its spelling, `PI` folds.
        assert_eq!("\u{212A}pi", stored.value);

        let stmt = ParserContext::create_with_dialect(
            "SELECT * FROM \u{212A}PI",
            &GreptimeDbDialect {},
            ParseOptions::default(),
        )
        .unwrap()
        .remove(0);
        let queried = crate::util::extract_tables_from_statement_checked(&stmt)
            .unwrap()
            .next()
            .unwrap();

        assert_eq!(1, queried.0.len());
        assert_eq!(stored.value, queried.0[0].to_string_normalized());
    }

    #[test]
    pub fn test_parse_table_name() {
        let table_name = "a.b.c";

        let object_name =
            ParserContext::parse_table_name(table_name, &GreptimeDbDialect {}).unwrap();

        assert_eq!(object_name.0.len(), 3);
        assert_eq!(object_name.to_string(), table_name);

        let table_name = "a.b";

        let object_name =
            ParserContext::parse_table_name(table_name, &GreptimeDbDialect {}).unwrap();

        assert_eq!(object_name.0.len(), 2);
        assert_eq!(object_name.to_string(), table_name);

        let table_name = "Test.\"public-test\"";

        let object_name =
            ParserContext::parse_table_name(table_name, &GreptimeDbDialect {}).unwrap();

        assert_eq!(object_name.0.len(), 2);
        assert_eq!(object_name.to_string(), table_name.to_ascii_lowercase());

        let table_name = "HelloWorld";

        let object_name =
            ParserContext::parse_table_name(table_name, &GreptimeDbDialect {}).unwrap();

        assert_eq!(object_name.0.len(), 1);
        assert_eq!(object_name.to_string(), table_name.to_ascii_lowercase());
    }

    #[test]
    pub fn test_parse_table_name_fully_refuses_trailing_input() {
        let parsed = ParserContext::parse_table_name_fully("a.b", &GreptimeDbDialect {})
            .expect("a complete table name parses");
        assert_eq!(parsed.to_string(), "a.b");
        assert!(
            ParserContext::parse_table_name_fully("a.b trailing", &GreptimeDbDialect {}).is_err()
        );
    }

    #[test]
    pub fn test_parse_mysql_prepare_stmt() {
        let sql = "PREPARE stmt1 FROM 'SELECT * FROM t1 WHERE id = ?';";
        let (stmt_name, stmt) =
            ParserContext::parse_mysql_prepare_stmt(sql, &MySqlDialect {}).unwrap();
        assert_eq!(stmt_name, "stmt1");
        assert_eq!(stmt, "SELECT * FROM t1 WHERE id = ?");

        let sql = "PREPARE stmt2 FROM \"SELECT * FROM t1 WHERE id = ?\"";
        let (stmt_name, stmt) =
            ParserContext::parse_mysql_prepare_stmt(sql, &MySqlDialect {}).unwrap();
        assert_eq!(stmt_name, "stmt2");
        assert_eq!(stmt, "SELECT * FROM t1 WHERE id = ?");
    }

    #[test]
    pub fn test_parse_mysql_execute_stmt() {
        let sql = "EXECUTE stmt1 USING 1, 'hello';";
        let (stmt_name, params) =
            ParserContext::parse_mysql_execute_stmt(sql, &GreptimeDbDialect {}).unwrap();
        assert_eq!(stmt_name, "stmt1");
        assert_eq!(params.len(), 2);
        assert_eq!(params[0].to_string(), "1");
        assert_eq!(params[1].to_string(), "'hello'");

        let sql = "EXECUTE stmt2;";
        let (stmt_name, params) =
            ParserContext::parse_mysql_execute_stmt(sql, &GreptimeDbDialect {}).unwrap();
        assert_eq!(stmt_name, "stmt2");
        assert_eq!(params.len(), 0);

        let sql = "EXECUTE stmt3 USING 231, 'hello', \"2003-03-1\", NULL, ;";
        let (stmt_name, params) =
            ParserContext::parse_mysql_execute_stmt(sql, &GreptimeDbDialect {}).unwrap();
        assert_eq!(stmt_name, "stmt3");
        assert_eq!(params.len(), 4);
        assert_eq!(params[0].to_string(), "231");
        assert_eq!(params[1].to_string(), "'hello'");
        assert_eq!(params[2].to_string(), "\"2003-03-1\"");
        assert_eq!(params[3].to_string(), "NULL");
    }

    #[test]
    pub fn test_parse_mysql_deallocate_stmt() {
        let sql = "DEALLOCATE stmt1;";
        let stmt_name = ParserContext::parse_mysql_deallocate_stmt(sql, &MySqlDialect {}).unwrap();
        assert_eq!(stmt_name, "stmt1");

        let sql = "DEALLOCATE stmt2";
        let stmt_name = ParserContext::parse_mysql_deallocate_stmt(sql, &MySqlDialect {}).unwrap();
        assert_eq!(stmt_name, "stmt2");
    }

    #[test]
    pub fn test_parse_kill_query_statement() {
        use crate::statements::kill::Kill;

        // Test MySQL-style KILL QUERY with connection ID
        let sql = "KILL QUERY 123";
        let statements =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();

        assert_eq!(statements.len(), 1);
        match &statements[0] {
            Statement::Kill(Kill::ConnectionId(connection_id)) => {
                assert_eq!(*connection_id, 123);
            }
            _ => panic!("Expected Kill::ConnectionId statement"),
        }

        // Test with larger connection ID
        let sql = "KILL QUERY 999999";
        let statements =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();

        assert_eq!(statements.len(), 1);
        match &statements[0] {
            Statement::Kill(Kill::ConnectionId(connection_id)) => {
                assert_eq!(*connection_id, 999999);
            }
            _ => panic!("Expected Kill::ConnectionId statement"),
        }
    }

    #[test]
    pub fn test_parse_kill_process_statement() {
        use crate::statements::kill::Kill;

        // Test KILL with process ID string
        let sql = "KILL 'process-123'";
        let statements =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();

        assert_eq!(statements.len(), 1);
        match &statements[0] {
            Statement::Kill(Kill::ProcessId(process_id)) => {
                assert_eq!(process_id, "process-123");
            }
            _ => panic!("Expected Kill::ProcessId statement"),
        }

        // Test with double quotes
        let sql = "KILL \"process-456\"";
        let statements =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();

        assert_eq!(statements.len(), 1);
        match &statements[0] {
            Statement::Kill(Kill::ProcessId(process_id)) => {
                assert_eq!(process_id, "process-456");
            }
            _ => panic!("Expected Kill::ProcessId statement"),
        }

        // Test with UUID-like process ID
        let sql = "KILL 'f47ac10b-58cc-4372-a567-0e02b2c3d479'";
        let statements =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();

        assert_eq!(statements.len(), 1);
        match &statements[0] {
            Statement::Kill(Kill::ProcessId(process_id)) => {
                assert_eq!(process_id, "f47ac10b-58cc-4372-a567-0e02b2c3d479");
            }
            _ => panic!("Expected Kill::ProcessId statement"),
        }
    }

    #[test]
    pub fn test_parse_kill_statement_errors() {
        // Test KILL QUERY without connection ID
        let sql = "KILL QUERY";
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default());
        assert!(result.is_err());

        // Test KILL QUERY with non-numeric connection ID
        let sql = "KILL QUERY 'not-a-number'";
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default());
        assert!(result.is_err());

        // Test KILL without any argument
        let sql = "KILL";
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default());
        assert!(result.is_err());

        // Test KILL QUERY with connection ID that's too large for u32
        let sql = "KILL QUERY 4294967296"; // u32::MAX + 1
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default());
        assert!(result.is_err());
    }

    #[test]
    pub fn test_parse_kill_statement_edge_cases() {
        use crate::statements::kill::Kill;

        // Test KILL QUERY with zero connection ID
        let sql = "KILL QUERY 0";
        let statements =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();

        assert_eq!(statements.len(), 1);
        match &statements[0] {
            Statement::Kill(Kill::ConnectionId(connection_id)) => {
                assert_eq!(*connection_id, 0);
            }
            _ => panic!("Expected Kill::ConnectionId statement"),
        }

        // Test KILL QUERY with maximum u32 value
        let sql = "KILL QUERY 4294967295"; // u32::MAX
        let statements =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();

        assert_eq!(statements.len(), 1);
        match &statements[0] {
            Statement::Kill(Kill::ConnectionId(connection_id)) => {
                assert_eq!(*connection_id, 4294967295);
            }
            _ => panic!("Expected Kill::ConnectionId statement"),
        }

        // Test KILL with empty string process ID
        let sql = "KILL ''";
        let statements =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();

        assert_eq!(statements.len(), 1);
        match &statements[0] {
            Statement::Kill(Kill::ProcessId(process_id)) => {
                assert_eq!(process_id, "");
            }
            _ => panic!("Expected Kill::ProcessId statement"),
        }
    }

    #[test]
    pub fn test_parse_kill_statement_case_insensitive() {
        use crate::statements::kill::Kill;

        // Test lowercase
        let sql = "kill query 123";
        let statements =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();

        assert_eq!(statements.len(), 1);
        match &statements[0] {
            Statement::Kill(Kill::ConnectionId(connection_id)) => {
                assert_eq!(*connection_id, 123);
            }
            _ => panic!("Expected Kill::ConnectionId statement"),
        }

        // Test mixed case
        let sql = "Kill Query 456";
        let statements =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default())
                .unwrap();

        assert_eq!(statements.len(), 1);
        match &statements[0] {
            Statement::Kill(Kill::ConnectionId(connection_id)) => {
                assert_eq!(*connection_id, 456);
            }
            _ => panic!("Expected Kill::ConnectionId statement"),
        }
    }
}
