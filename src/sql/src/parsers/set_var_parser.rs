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

use snafu::ResultExt;
use sqlparser::ast::{Set, Statement as SpStatement};

use crate::ast::{Ident, ObjectName};
use crate::error::{self, Result};
use crate::parser::ParserContext;
use crate::statements::set_variables::SetVariables;
use crate::statements::statement::Statement;

/// SET variables statement parser implementation
impl ParserContext<'_> {
    pub(crate) fn parse_set_variables(&mut self) -> Result<Statement> {
        let spstatement = self.parser.parse_statement().context(error::SyntaxSnafu)?;
        match spstatement {
            SpStatement::Set(set) => match set {
                Set::SingleAssignment {
                    scope: _,
                    hivevar,
                    variable,
                    values,
                } if !hivevar => Ok(Statement::SetVariables(SetVariables {
                    variable,
                    value: values,
                })),

                Set::SetTimeZone { local: _, value } => Ok(Statement::SetVariables(SetVariables {
                    variable: ObjectName::from(vec![Ident::new("TIMEZONE")]),
                    value: vec![value],
                })),

                set => error::UnsupportedSnafu {
                    keyword: set.to_string(),
                }
                .fail(),
            },
            unexp => error::UnsupportedSnafu {
                keyword: unexp.to_string(),
            }
            .fail(),
        }
    }
}

#[cfg(test)]
mod tests {
    use sqlparser::ast::{Expr, Ident, ObjectName, Value};

    use super::*;
    use crate::dialect::{GenericDialect, GreptimeDbDialect, MySqlDialect, PostgreSqlDialect};
    use crate::parser::ParseOptions;

    fn assert_mysql_parse_result(sql: &str, indent_str: &str, expr: Expr) {
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default());
        let mut stmts = result.unwrap();
        assert_eq!(
            stmts.pop().unwrap(),
            Statement::SetVariables(SetVariables {
                variable: ObjectName::from(vec![Ident::new(indent_str)]),
                value: vec![expr]
            })
        );
    }

    fn assert_pg_parse_result(sql: &str, indent: &str, expr: Expr) {
        let result =
            ParserContext::create_with_dialect(sql, &GreptimeDbDialect {}, ParseOptions::default());
        let mut stmts = result.unwrap();
        assert_eq!(
            stmts.pop().unwrap(),
            Statement::SetVariables(SetVariables {
                variable: ObjectName::from(vec![Ident::new(indent)]),
                value: vec![expr],
            })
        );
    }

    #[test]
    pub fn test_set_timezone() {
        let expected_utc_expr = Expr::Value(Value::SingleQuotedString("UTC".to_string()).into());
        // mysql style
        let sql = "SET time_zone = 'UTC'";
        assert_mysql_parse_result(sql, "time_zone", expected_utc_expr.clone());
        // session or local style
        let sql = "SET LOCAL time_zone = 'UTC'";
        assert_mysql_parse_result(sql, "time_zone", expected_utc_expr.clone());
        let sql = "SET SESSION time_zone = 'UTC'";
        assert_mysql_parse_result(sql, "time_zone", expected_utc_expr.clone());

        // postgresql style
        let sql = "SET TIMEZONE TO 'UTC'";
        assert_pg_parse_result(sql, "TIMEZONE", expected_utc_expr.clone());
        let sql = "SET TIMEZONE 'UTC'";
        assert_pg_parse_result(sql, "TIMEZONE", expected_utc_expr);
    }

    #[test]
    pub fn test_set_query_timeout() {
        let expected_query_timeout_expr =
            Expr::Value(Value::Number("5000".to_string(), false).into());
        // mysql style
        let sql = "SET MAX_EXECUTION_TIME = 5000";
        assert_mysql_parse_result(
            sql,
            "MAX_EXECUTION_TIME",
            expected_query_timeout_expr.clone(),
        );
        // session or local style
        let sql = "SET LOCAL MAX_EXECUTION_TIME = 5000";
        assert_mysql_parse_result(
            sql,
            "MAX_EXECUTION_TIME",
            expected_query_timeout_expr.clone(),
        );
        let sql = "SET SESSION MAX_EXECUTION_TIME = 5000";
        assert_mysql_parse_result(
            sql,
            "MAX_EXECUTION_TIME",
            expected_query_timeout_expr.clone(),
        );

        // postgresql style
        let sql = "SET STATEMENT_TIMEOUT = 5000";
        assert_pg_parse_result(
            sql,
            "STATEMENT_TIMEOUT",
            expected_query_timeout_expr.clone(),
        );
        let sql = "SET STATEMENT_TIMEOUT TO 5000";
        assert_pg_parse_result(sql, "STATEMENT_TIMEOUT", expected_query_timeout_expr);
    }

    #[test]
    fn test_set_query_option_dialects_and_case() {
        let cases = [
            (
                "SET query_parallelism = 4",
                &MySqlDialect {} as &dyn sqlparser::dialect::Dialect,
                "query_parallelism",
                "4",
            ),
            (
                "SET QUERY.ALLOW_QUERY_FALLBACK TO false",
                &PostgreSqlDialect {},
                "QUERY.ALLOW_QUERY_FALLBACK",
                "false",
            ),
            (
                "SET datafusion.optimizer.enable_topk_dynamic_filter_pushdown = true",
                &GenericDialect {},
                "datafusion.optimizer.enable_topk_dynamic_filter_pushdown",
                "true",
            ),
        ];
        for (sql, dialect, variable, value) in cases {
            let result =
                ParserContext::create_with_dialect(sql, dialect, ParseOptions::default()).unwrap();
            let [Statement::SetVariables(set)] = result.as_slice() else {
                panic!("unexpected SET parse result for {sql}");
            };
            assert_eq!(set.variable.to_string(), variable);
            assert_eq!(set.value.len(), 1);
            assert_eq!(set.value[0].to_string(), value, "{sql}");
        }
    }

    #[test]
    fn test_unsupported_set_variant_remains_rejected() {
        let result = ParserContext::create_with_dialect(
            "SET ROLE admin",
            &GreptimeDbDialect {},
            ParseOptions::default(),
        );
        assert!(result.is_err());
    }
}
