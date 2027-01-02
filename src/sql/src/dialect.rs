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

use sqlparser::dialect::Precedence;
pub use sqlparser::dialect::{Dialect, GenericDialect, MySqlDialect, PostgreSqlDialect};
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::Token;

/// GreptimeDb dialect
#[derive(Debug, Clone)]
pub struct GreptimeDbDialect {}

impl Dialect for GreptimeDbDialect {
    fn is_identifier_start(&self, ch: char) -> bool {
        ch.is_alphabetic() || ch == '_' || ch == '#' || ch == '@'
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        ch.is_alphabetic()
            || ch.is_ascii_digit()
            || ch == '@'
            || ch == '$'
            || ch == '#'
            || ch == '_'
    }

    // Accepts both `identifier` and "identifier".
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        ch == '`' || ch == '"'
    }

    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> {
        // PostgreSQL binds these operators more tightly than comparisons and
        // IS NULL. Otherwise `j @@ '$.active' = true` compares the path to true.
        match parser.peek_token_ref().token {
            Token::AtQuestion | Token::AtAt => Some(Ok(self.prec_value(Precedence::Eq) + 1)),
            _ => None,
        }
    }

    fn supports_filter_during_aggregation(&self) -> bool {
        true
    }

    fn supports_struct_literal(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use sqlparser::ast::{BinaryOperator, Expr};

    use super::*;

    #[test]
    fn test_json_path_operator_precedence() {
        for (op, expected) in [
            ("@?", BinaryOperator::AtQuestion),
            ("@@", BinaryOperator::AtAt),
        ] {
            for suffix in ["= true", "IS NULL", "AND other"] {
                let sql = format!("j {op} '$.active' {suffix}");
                let expr = Parser::new(&GreptimeDbDialect {})
                    .try_with_sql(&sql)
                    .unwrap()
                    .parse_expr()
                    .unwrap();
                let (Expr::BinaryOp { left, .. } | Expr::IsNull(left)) = expr else {
                    panic!("unexpected expression: {sql}");
                };
                assert!(
                    matches!(*left, Expr::BinaryOp { op, .. } if op == expected),
                    "{sql}"
                );
            }
        }
    }
}
