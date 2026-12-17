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

//! Renders a translated [`SqlPred`] into a MySQL `WHERE` clause with bound
//! parameters.
//!
//! The translator ([`crate::filter::translate`]) is the single source of
//! truth for "can this filter be pushed down?"; this module only renders its
//! output and never re-decides.

use datafusion_expr::expr::Expr;
use datatypes::prelude::{ConcreteDataType, Value};
use datatypes::schema::Schema;
use mysql_async::Value as MySqlValue;

use crate::filter::{CmpOp, SqlPred, translate};
use crate::mysql::connection::quote_ident;

/// MySQL rejects a single statement with more than 65,535 bound parameters.
const MAX_BOUND_PARAMS: usize = 65_535;

/// Translates `filters` into a MySQL `WHERE` clause (without the `WHERE`
/// keyword) plus the bound parameters, in placeholder order.
///
/// A filter that cannot be translated or rendered is skipped; the local filter
/// still re-applies it. Returns `None` when nothing could be pushed down.
pub(crate) fn build_where(filters: &[Expr], schema: &Schema) -> (Option<String>, Vec<MySqlValue>) {
    let mut clauses = Vec::new();
    let mut params = Vec::new();

    for filter in filters {
        let Some(pred) = translate(filter, schema) else {
            continue;
        };
        // Render each predicate into its own temporary parameter vector; only
        // merge on success so a mid-render failure never desynchronizes the
        // `?` placeholder order.
        let mut clause = String::new();
        let mut local_params = Vec::new();
        if render(&pred, &mut clause, &mut local_params) {
            if params.len() + local_params.len() > MAX_BOUND_PARAMS {
                continue;
            }
            // A top-level `OR` joined with `AND` must keep its parentheses:
            // `A AND B OR C` would otherwise parse as `(A AND B) OR C` and
            // return a much larger superset than intended. DataFusion splits
            // `A AND (B OR C)` into two filters before this point.
            if matches!(pred, SqlPred::Or(_)) {
                clause = format!("({clause})");
            }
            clauses.push(clause);
            params.extend(local_params);
        }
    }

    if clauses.is_empty() {
        (None, Vec::new())
    } else {
        (Some(clauses.join(" AND ")), params)
    }
}

/// Renders a single predicate into `out`, pushing any bound parameters into
/// `params`. Returns `false` when a literal cannot be encoded, in which case the
/// predicate must be skipped (and the caller discards `params`).
fn render(pred: &SqlPred, out: &mut String, params: &mut Vec<MySqlValue>) -> bool {
    match pred {
        SqlPred::And(children) => {
            let mut parts = Vec::with_capacity(children.len());
            for child in children {
                let mut part = String::new();
                if !render(child, &mut part, params) {
                    return false;
                }
                // SQL precedence: AND binds tighter than OR, so an `Or` child
                // of an `And` needs parentheses.
                if matches!(child, SqlPred::Or(_)) {
                    parts.push(format!("({part})"));
                } else {
                    parts.push(part);
                }
            }
            out.push_str(&parts.join(" AND "));
            true
        }
        SqlPred::Or(children) => {
            let mut parts = Vec::with_capacity(children.len());
            for child in children {
                let mut part = String::new();
                if !render(child, &mut part, params) {
                    return false;
                }
                parts.push(part);
            }
            out.push_str(&parts.join(" OR "));
            true
        }
        SqlPred::Cmp {
            column,
            data_type,
            op,
            literal,
        } => {
            let Some(param) = scalar_to_param(literal, data_type) else {
                return false;
            };
            out.push_str(&format!("{} {} ?", quote_ident(column), op_str(*op)));
            params.push(param);
            true
        }
        SqlPred::IsNull(column) => {
            out.push_str(&format!("{} IS NULL", quote_ident(column)));
            true
        }
        SqlPred::IsNotNull(column) => {
            out.push_str(&format!("{} IS NOT NULL", quote_ident(column)));
            true
        }
        SqlPred::In {
            column,
            data_type,
            literals,
        } => {
            let mut local = Vec::with_capacity(literals.len());
            for literal in literals {
                let Some(param) = scalar_to_param(literal, data_type) else {
                    return false;
                };
                local.push(param);
            }
            let placeholders = vec!["?"; literals.len()].join(", ");
            out.push_str(&format!("{} IN ({placeholders})", quote_ident(column)));
            params.extend(local);
            true
        }
    }
}

fn op_str(op: CmpOp) -> &'static str {
    match op {
        CmpOp::Eq => "=",
        CmpOp::NotEq => "<>",
        CmpOp::Lt => "<",
        CmpOp::LtEq => "<=",
        CmpOp::Gt => ">",
        CmpOp::GtEq => ">=",
    }
}

/// Encodes a literal as a bound parameter for the binary protocol, keyed by the
/// column type. Returns `None` for a type mismatch, a type not pushed in phase 1
/// (`Date`/`Timestamp`/`Time`/`Json`/collections), or a non-ASCII string literal
/// (which the remote column's charset may not be able to represent).
fn scalar_to_param(literal: &Value, data_type: &ConcreteDataType) -> Option<MySqlValue> {
    use ConcreteDataType::{
        Binary, Boolean, Decimal128, Float32, Float64, Int8, Int16, Int32, Int64, String, UInt8,
        UInt16, UInt32, UInt64,
    };

    match (data_type, literal) {
        (Boolean(_), Value::Boolean(v)) => Some(MySqlValue::Int(*v as i64)),
        (Int8(_), Value::Int8(v)) => Some(MySqlValue::Int(*v as i64)),
        (Int16(_), Value::Int16(v)) => Some(MySqlValue::Int(*v as i64)),
        (Int32(_), Value::Int32(v)) => Some(MySqlValue::Int(*v as i64)),
        (Int64(_), Value::Int64(v)) => Some(MySqlValue::Int(*v)),
        (UInt8(_), Value::UInt8(v)) => Some(MySqlValue::UInt(*v as u64)),
        (UInt16(_), Value::UInt16(v)) => Some(MySqlValue::UInt(*v as u64)),
        (UInt32(_), Value::UInt32(v)) => Some(MySqlValue::UInt(*v as u64)),
        (UInt64(_), Value::UInt64(v)) => Some(MySqlValue::UInt(*v)),
        (Float32(_), Value::Float32(v)) => Some(MySqlValue::Float(v.0)),
        (Float64(_), Value::Float64(v)) => Some(MySqlValue::Double(v.0)),
        // The binary protocol transports a DECIMAL as its string bytes.
        (Decimal128(_), Value::Decimal128(v)) => {
            Some(MySqlValue::Bytes(v.to_string().into_bytes()))
        }
        (String(_), Value::String(v)) => {
            let s = v.as_utf8();
            // A non-ASCII literal may not be representable in the remote
            // column's charset (the frozen schema does not retain it): MySQL
            // would abort the whole statement with error 3988, which Inexact
            // pushdown cannot recover from. Skip it and let the local filter
            // evaluate the predicate.
            if s.is_ascii() {
                Some(MySqlValue::Bytes(s.as_bytes().to_vec()))
            } else {
                None
            }
        }
        (Binary(_), Value::Binary(v)) => Some(MySqlValue::Bytes(v.to_vec())),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datatypes::prelude::ConcreteDataType;
    use mysql_async::Value as MySqlValue;

    #[test]
    fn test_op_str() {
        assert_eq!(op_str(CmpOp::Eq), "=");
        assert_eq!(op_str(CmpOp::NotEq), "<>");
        assert_eq!(op_str(CmpOp::Lt), "<");
        assert_eq!(op_str(CmpOp::LtEq), "<=");
        assert_eq!(op_str(CmpOp::Gt), ">");
        assert_eq!(op_str(CmpOp::GtEq), ">=");
    }

    #[test]
    fn test_scalar_to_param() {
        assert_eq!(
            scalar_to_param(&Value::Boolean(true), &ConcreteDataType::boolean_datatype()),
            Some(MySqlValue::Int(1))
        );
        assert_eq!(
            scalar_to_param(&Value::Int64(42), &ConcreteDataType::int64_datatype()),
            Some(MySqlValue::Int(42))
        );
        assert_eq!(
            scalar_to_param(&Value::UInt64(42), &ConcreteDataType::uint64_datatype()),
            Some(MySqlValue::UInt(42))
        );
        assert_eq!(
            scalar_to_param(&Value::from("paid"), &ConcreteDataType::string_datatype()),
            Some(MySqlValue::Bytes(b"paid".to_vec()))
        );
        // Type mismatch: an Int64 literal on a String column must not be encoded.
        assert_eq!(
            scalar_to_param(&Value::Int64(1), &ConcreteDataType::string_datatype()),
            None
        );
        // Unsupported type: Date/Timestamp are not pushed in phase 1.
        assert_eq!(
            scalar_to_param(&Value::Null, &ConcreteDataType::date_datatype()),
            None
        );
    }

    #[test]
    fn test_scalar_to_param_rejects_non_ascii_string() {
        // ASCII strings stay bound parameters.
        assert_eq!(
            scalar_to_param(&Value::from("abc"), &ConcreteDataType::string_datatype()),
            Some(MySqlValue::Bytes(b"abc".to_vec()))
        );
        // A non-ASCII literal may not be representable in the remote column's
        // charset (MySQL error 3988); it must be skipped so the local filter
        // evaluates it.
        assert_eq!(
            scalar_to_param(&Value::from("😀"), &ConcreteDataType::string_datatype()),
            None
        );
        assert_eq!(
            scalar_to_param(&Value::from("café"), &ConcreteDataType::string_datatype()),
            None
        );
    }

    #[test]
    fn test_render_skips_non_ascii_string_eq_and_in() {
        // `s = '😀'` must not be pushed.
        let pred = SqlPred::Cmp {
            column: "s".to_string(),
            data_type: ConcreteDataType::string_datatype(),
            op: CmpOp::Eq,
            literal: Value::from("😀"),
        };
        let mut sql = String::new();
        let mut params = Vec::new();
        assert!(!render(&pred, &mut sql, &mut params));
        assert!(sql.is_empty());
        assert!(params.is_empty());

        // `s IN ('abc', '😀')` must be skipped as a whole once any literal is
        // non-ASCII.
        let pred = SqlPred::In {
            column: "s".to_string(),
            data_type: ConcreteDataType::string_datatype(),
            literals: vec![Value::from("abc"), Value::from("😀")],
        };
        let mut sql = String::new();
        let mut params = Vec::new();
        assert!(!render(&pred, &mut sql, &mut params));
        assert!(sql.is_empty());
        assert!(params.is_empty());
    }

    #[test]
    fn test_render_cmp_in_is_null() {
        let pred = SqlPred::Cmp {
            column: "id".to_string(),
            data_type: ConcreteDataType::int64_datatype(),
            op: CmpOp::Eq,
            literal: Value::Int64(5),
        };
        let mut sql = String::new();
        let mut params = Vec::new();
        assert!(render(&pred, &mut sql, &mut params));
        assert_eq!(sql, "`id` = ?");
        assert_eq!(params, vec![MySqlValue::Int(5)]);

        let pred = SqlPred::In {
            column: "status".to_string(),
            data_type: ConcreteDataType::string_datatype(),
            literals: vec![Value::from("paid"), Value::from("shipped")],
        };
        let mut sql = String::new();
        let mut params = Vec::new();
        assert!(render(&pred, &mut sql, &mut params));
        assert_eq!(sql, "`status` IN (?, ?)");
        assert_eq!(params.len(), 2);

        let pred = SqlPred::IsNull("note".to_string());
        let mut sql = String::new();
        let mut params = Vec::new();
        assert!(render(&pred, &mut sql, &mut params));
        assert_eq!(sql, "`note` IS NULL");
        assert!(params.is_empty());
    }

    #[test]
    fn test_render_and_or_parentheses() {
        // `And(Or(...), Cmp)` must parenthesize the `Or`.
        let pred = SqlPred::And(vec![
            SqlPred::Or(vec![
                SqlPred::Cmp {
                    column: "a".to_string(),
                    data_type: ConcreteDataType::int64_datatype(),
                    op: CmpOp::Eq,
                    literal: Value::Int64(1),
                },
                SqlPred::Cmp {
                    column: "b".to_string(),
                    data_type: ConcreteDataType::int64_datatype(),
                    op: CmpOp::Eq,
                    literal: Value::Int64(2),
                },
            ]),
            SqlPred::Cmp {
                column: "c".to_string(),
                data_type: ConcreteDataType::int64_datatype(),
                op: CmpOp::Eq,
                literal: Value::Int64(3),
            },
        ]);
        let mut sql = String::new();
        let mut params = Vec::new();
        assert!(render(&pred, &mut sql, &mut params));
        assert_eq!(sql, "(`a` = ? OR `b` = ?) AND `c` = ?");
        assert_eq!(params.len(), 3);
    }

    #[test]
    fn test_build_where_parenthesizes_or() {
        use datafusion_expr::{col, lit};
        use datatypes::schema::{ColumnSchema, Schema};

        let schema = Schema::new(vec![
            ColumnSchema::new("user_id", ConcreteDataType::int64_datatype(), false),
            ColumnSchema::new("status", ConcreteDataType::string_datatype(), false),
        ]);

        // DataFusion splits `user_id = 5 AND (status = 'paid' OR status =
        // 'shipped')` into two filters before the scan; the top-level OR
        // conjunct must keep its parentheses when joined with AND, or the
        // remote WHERE parses as `(user_id = ? AND status = ?) OR status = ?`.
        let filters = vec![
            col("user_id").eq(lit(5i64)),
            col("status")
                .eq(lit("paid"))
                .or(col("status").eq(lit("shipped"))),
        ];
        let (where_clause, params) = build_where(&filters, &schema);
        assert_eq!(
            where_clause.as_deref(),
            Some("`user_id` = ? AND (`status` = ? OR `status` = ?)")
        );
        assert_eq!(params.len(), 3);
    }

    #[test]
    fn test_build_where_skips_predicate_over_param_limit() {
        use datafusion_expr::{col, lit};
        use datatypes::schema::{ColumnSchema, Schema};

        let schema = Schema::new(vec![ColumnSchema::new(
            "id",
            ConcreteDataType::int64_datatype(),
            false,
        )]);

        // A single IN list over the limit is dropped entirely.
        let over: Vec<_> = (0..=MAX_BOUND_PARAMS).map(|i| lit(i as i64)).collect();
        let (where_clause, params) = build_where(&[col("id").in_list(over, false)], &schema);
        assert_eq!(where_clause, None);
        assert!(params.is_empty());

        // Two individually valid IN lists that together exceed the limit: the
        // first is pushed, the second is skipped.
        let first: Vec<_> = (0..40_000).map(|i| lit(i as i64)).collect();
        let second: Vec<_> = (40_000..80_000).map(|i| lit(i as i64)).collect();
        let (where_clause, params) = build_where(
            &[
                col("id").in_list(first, false),
                col("id").in_list(second, false),
            ],
            &schema,
        );
        let clause = where_clause.expect("the first IN list must be pushed");
        assert!(clause.starts_with("`id` IN ("));
        assert_eq!(params.len(), 40_000);
    }
}
