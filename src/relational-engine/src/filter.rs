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

//! Dialect-agnostic predicate IR for relational external-table pushdown, plus
//! the single DataFusion-coupled entry point ([`translate`]) that produces it.
//!
//! [`translate`] is the one place that decides whether a filter can be pushed
//! down to a relational external table; the dialect renderers (for example
//! [`crate::mysql::filter`]) consume its [`SqlPred`] output and never re-decide.

use datafusion_common::Column;
use datafusion_expr::expr::InList;
use datafusion_expr::{BinaryExpr, Expr, Operator};
use datatypes::prelude::{ConcreteDataType, Value};
use datatypes::schema::Schema;

/// A dialect-agnostic predicate, produced by the translator and consumed by the
/// dialect renderer.
///
/// `Cmp` and `In` carry the column type so the renderer can encode the literal
/// as a bound parameter without a second schema lookup.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SqlPred {
    And(Vec<SqlPred>),
    Or(Vec<SqlPred>),
    Cmp {
        column: String,
        data_type: ConcreteDataType,
        op: CmpOp,
        literal: Value,
    },
    IsNull(String),
    IsNotNull(String),
    In {
        column: String,
        data_type: ConcreteDataType,
        literals: Vec<Value>,
    },
}

/// Comparison operators supported by [`SqlPred::Cmp`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CmpOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

/// Translates `expr` into a pushable [`SqlPred`], or `None` if it cannot be
/// translated safely.
pub(crate) fn translate(expr: &Expr, schema: &Schema) -> Option<SqlPred> {
    match expr {
        Expr::BinaryExpr(bin) => translate_binary(bin, schema),
        Expr::IsNull(inner) => translate_null_test(inner.as_ref(), schema, false),
        Expr::IsNotNull(inner) => translate_null_test(inner.as_ref(), schema, true),
        Expr::InList(list) => translate_in_list(list, schema),
        _ => None,
    }
}

fn translate_binary(bin: &BinaryExpr, schema: &Schema) -> Option<SqlPred> {
    match bin.op {
        Operator::And | Operator::Or => {
            let left = translate(bin.left.as_ref(), schema)?;
            let right = translate(bin.right.as_ref(), schema)?;
            let pred = if bin.op == Operator::And {
                SqlPred::And(vec![left, right])
            } else {
                SqlPred::Or(vec![left, right])
            };
            Some(pred)
        }
        Operator::Eq
        | Operator::NotEq
        | Operator::Lt
        | Operator::LtEq
        | Operator::Gt
        | Operator::GtEq => translate_cmp(bin.left.as_ref(), bin.op, bin.right.as_ref(), schema),
        _ => None,
    }
}

fn translate_cmp(left: &Expr, op: Operator, right: &Expr, schema: &Schema) -> Option<SqlPred> {
    // `column <op> literal`, or the flipped `literal <op> column`.
    let (column, literal, flipped) = match (left, right) {
        (Expr::Column(column), Expr::Literal(scalar, _)) => {
            let literal = Value::try_from(scalar.clone()).ok()?;
            (column, literal, false)
        }
        (Expr::Literal(scalar, _), Expr::Column(column)) => {
            let literal = Value::try_from(scalar.clone()).ok()?;
            (column, literal, true)
        }
        _ => return None,
    };

    let data_type = column_data_type(column, schema)?;
    let op = if flipped { op.swap()? } else { op };
    let cmp_op = match op {
        Operator::Eq => CmpOp::Eq,
        Operator::NotEq => CmpOp::NotEq,
        Operator::Lt => CmpOp::Lt,
        Operator::LtEq => CmpOp::LtEq,
        Operator::Gt => CmpOp::Gt,
        Operator::GtEq => CmpOp::GtEq,
        _ => return None,
    };

    // `= NULL` is never rewritten to `IS NULL`. Rejecting it is a conservative
    // restriction rather than a superset violation, so it is left to the local
    // filter.
    if matches!(literal, Value::Null) {
        return None;
    }

    if is_non_finite_float(&literal) {
        return None;
    }

    if !cmp_op_allowed(cmp_op, &data_type) {
        return None;
    }

    Some(SqlPred::Cmp {
        column: column.name.clone(),
        data_type,
        op: cmp_op,
        literal,
    })
}

fn translate_null_test(inner: &Expr, schema: &Schema, is_not: bool) -> Option<SqlPred> {
    let Expr::Column(column) = inner else {
        return None;
    };
    // Existence check: the synthetic time index (`greptime_timestamp`) is
    // excluded by `column_data_type`, so a filter on it is rejected here.
    column_data_type(column, schema)?;
    Some(if is_not {
        SqlPred::IsNotNull(column.name.clone())
    } else {
        SqlPred::IsNull(column.name.clone())
    })
}

fn translate_in_list(list: &InList, schema: &Schema) -> Option<SqlPred> {
    // `NOT IN` is not in the whitelist; `Not` support is a later RFC.
    if list.negated {
        return None;
    }
    let Expr::Column(column) = list.expr.as_ref() else {
        return None;
    };
    let data_type = column_data_type(column, schema)?;

    // `col IN ()` is a syntax error; DataFusion usually constant-folds it away,
    // but reject it defensively.
    if list.list.is_empty() {
        return None;
    }

    let mut literals = Vec::with_capacity(list.list.len());
    for item in &list.list {
        let Expr::Literal(scalar, _) = item else {
            return None;
        };
        let literal = Value::try_from(scalar.clone()).ok()?;
        // A NULL in the IN list is a conservative restriction rather than a
        // superset violation, so reject it defensively.
        if matches!(literal, Value::Null) {
            return None;
        }
        if is_non_finite_float(&literal) {
            return None;
        }
        literals.push(literal);
    }

    Some(SqlPred::In {
        column: column.name.clone(),
        data_type,
        literals,
    })
}

fn column_data_type(column: &Column, schema: &Schema) -> Option<ConcreteDataType> {
    // The synthetic time index is filled locally, so a filter on it is not
    // pushable and must fail the existence check here.
    schema
        .column_schema_by_name(&column.name)
        .filter(|column_schema| !column_schema.is_time_index())
        .map(|column_schema| column_schema.data_type.clone())
}

/// The superset invariant, applied per comparison operator and column type.
///
/// A predicate may only be pushed when its remote result is a superset of the
/// local result. For a `_ci`-collated string column, `=` is a superset but
/// `<>` and the ordering comparisons are not (they drop rows), so only `Eq` is
/// allowed; every other frozen column type keeps all six comparisons.
fn cmp_op_allowed(op: CmpOp, data_type: &ConcreteDataType) -> bool {
    match data_type {
        ConcreteDataType::String(_) => matches!(op, CmpOp::Eq),
        _ => true,
    }
}

fn is_non_finite_float(literal: &Value) -> bool {
    match literal {
        Value::Float32(v) => !v.0.is_finite(),
        Value::Float64(v) => !v.0.is_finite(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use datafusion_common::ScalarValue;
    use datafusion_expr::{col, lit};
    use datatypes::schema::ColumnSchema;

    use super::*;

    /// A two-column schema: `id` (Int64) and `name` (String).
    fn schema() -> Schema {
        Schema::new(vec![
            ColumnSchema::new("id", ConcreteDataType::int64_datatype(), false),
            ColumnSchema::new("name", ConcreteDataType::string_datatype(), false),
        ])
    }

    fn cmp(column: &str, data_type: ConcreteDataType, op: CmpOp, literal: Value) -> SqlPred {
        SqlPred::Cmp {
            column: column.to_string(),
            data_type,
            op,
            literal,
        }
    }

    #[test]
    fn test_translate_comparisons_on_int() {
        let schema = schema();
        assert_eq!(
            translate(&col("id").eq(lit(5i64)), &schema),
            Some(cmp(
                "id",
                ConcreteDataType::int64_datatype(),
                CmpOp::Eq,
                Value::Int64(5)
            ))
        );
        assert_eq!(
            translate(&col("id").not_eq(lit(5i64)), &schema),
            Some(cmp(
                "id",
                ConcreteDataType::int64_datatype(),
                CmpOp::NotEq,
                Value::Int64(5)
            ))
        );
        assert_eq!(
            translate(&col("id").lt(lit(5i64)), &schema),
            Some(cmp(
                "id",
                ConcreteDataType::int64_datatype(),
                CmpOp::Lt,
                Value::Int64(5)
            ))
        );
        assert_eq!(
            translate(&col("id").lt_eq(lit(5i64)), &schema),
            Some(cmp(
                "id",
                ConcreteDataType::int64_datatype(),
                CmpOp::LtEq,
                Value::Int64(5)
            ))
        );
        assert_eq!(
            translate(&col("id").gt(lit(5i64)), &schema),
            Some(cmp(
                "id",
                ConcreteDataType::int64_datatype(),
                CmpOp::Gt,
                Value::Int64(5)
            ))
        );
        assert_eq!(
            translate(&col("id").gt_eq(lit(5i64)), &schema),
            Some(cmp(
                "id",
                ConcreteDataType::int64_datatype(),
                CmpOp::GtEq,
                Value::Int64(5)
            ))
        );
    }

    #[test]
    fn test_translate_flipped_comparison() {
        let schema = schema();
        // `5 < id` is rewritten to `id > 5`, and so on.
        assert_eq!(
            translate(&lit(5i64).lt(col("id")), &schema),
            Some(cmp(
                "id",
                ConcreteDataType::int64_datatype(),
                CmpOp::Gt,
                Value::Int64(5)
            ))
        );
        assert_eq!(
            translate(&lit(5i64).lt_eq(col("id")), &schema),
            Some(cmp(
                "id",
                ConcreteDataType::int64_datatype(),
                CmpOp::GtEq,
                Value::Int64(5)
            ))
        );
        assert_eq!(
            translate(&lit(5i64).gt(col("id")), &schema),
            Some(cmp(
                "id",
                ConcreteDataType::int64_datatype(),
                CmpOp::Lt,
                Value::Int64(5)
            ))
        );
        assert_eq!(
            translate(&lit(5i64).gt_eq(col("id")), &schema),
            Some(cmp(
                "id",
                ConcreteDataType::int64_datatype(),
                CmpOp::LtEq,
                Value::Int64(5)
            ))
        );
        // `=` is symmetric, so it stays `id = 5`.
        assert_eq!(
            translate(&lit(5i64).eq(col("id")), &schema),
            Some(cmp(
                "id",
                ConcreteDataType::int64_datatype(),
                CmpOp::Eq,
                Value::Int64(5)
            ))
        );
    }

    #[test]
    fn test_translate_string_column_only_eq() {
        let schema = schema();
        // `=` is a superset for a `_ci`-collated string column, so it is pushed.
        assert_eq!(
            translate(&col("name").eq(lit("alice")), &schema),
            Some(cmp(
                "name",
                ConcreteDataType::string_datatype(),
                CmpOp::Eq,
                Value::from("alice")
            ))
        );
        // `<>` and the ordering comparisons drop rows under `_ci` collation, so
        // they must be rejected (left to the local filter).
        assert_eq!(translate(&col("name").not_eq(lit("alice")), &schema), None);
        assert_eq!(translate(&col("name").lt(lit("alice")), &schema), None);
        assert_eq!(translate(&col("name").gt(lit("alice")), &schema), None);
    }

    #[test]
    fn test_translate_eq_null_is_rejected() {
        let schema = schema();
        // `id = NULL` uses three-valued logic; pushing it would not be a
        // superset, so it must stay local.
        let null = Expr::Literal(ScalarValue::Int64(None), None);
        assert_eq!(translate(&col("id").eq(null), &schema), None);
    }

    #[test]
    fn test_translate_unknown_column_is_rejected() {
        let schema = schema();
        assert_eq!(translate(&col("missing").eq(lit(5i64)), &schema), None);
        assert_eq!(translate(&col("missing").is_null(), &schema), None);
    }

    #[test]
    fn test_translate_non_literal_comparison_is_rejected() {
        let schema = schema();
        // `id = id` has no literal operand, so it cannot be pushed.
        assert_eq!(translate(&col("id").eq(col("id")), &schema), None);
    }

    #[test]
    fn test_translate_is_null() {
        let schema = schema();
        assert_eq!(
            translate(&col("name").is_null(), &schema),
            Some(SqlPred::IsNull("name".to_string()))
        );
        assert_eq!(
            translate(&col("name").is_not_null(), &schema),
            Some(SqlPred::IsNotNull("name".to_string()))
        );
        // A non-column operand is rejected.
        assert_eq!(translate(&lit("x").is_null(), &schema), None);
    }

    #[test]
    fn test_translate_in_list() {
        let schema = schema();
        assert_eq!(
            translate(
                &col("id").in_list(vec![lit(1i64), lit(2i64)], false),
                &schema
            ),
            Some(SqlPred::In {
                column: "id".to_string(),
                data_type: ConcreteDataType::int64_datatype(),
                literals: vec![Value::Int64(1), Value::Int64(2)],
            })
        );

        // `NOT IN` is not in the whitelist.
        assert_eq!(
            translate(&col("id").in_list(vec![lit(1i64)], true), &schema),
            None
        );
        // A NULL in the list breaks the superset invariant via three-valued logic.
        let with_null = Expr::Literal(ScalarValue::Int64(None), None);
        assert_eq!(
            translate(
                &col("id").in_list(vec![lit(1i64), with_null], false),
                &schema
            ),
            None
        );
        // A non-literal item is rejected.
        assert_eq!(
            translate(&col("id").in_list(vec![col("name")], false), &schema),
            None
        );
        // Unknown column and empty list are rejected.
        assert_eq!(
            translate(&col("missing").in_list(vec![lit(1i64)], false), &schema),
            None
        );
        assert_eq!(translate(&col("id").in_list(vec![], false), &schema), None);
    }

    #[test]
    fn test_translate_non_finite_float_is_rejected() {
        let schema = Schema::new(vec![
            ColumnSchema::new("f64", ConcreteDataType::float64_datatype(), false),
            ColumnSchema::new("f32", ConcreteDataType::float32_datatype(), false),
        ]);

        for v in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(translate(&col("f64").lt(lit(v)), &schema), None);
            assert_eq!(translate(&lit(v).lt(col("f64")), &schema), None);
            assert_eq!(
                translate(&col("f64").in_list(vec![lit(v)], false), &schema),
                None
            );
        }

        for v in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            assert_eq!(translate(&col("f32").lt(lit(v)), &schema), None);
            assert_eq!(
                translate(&col("f32").in_list(vec![lit(v)], false), &schema),
                None
            );
        }

        assert!(translate(&col("f64").lt(lit(1.5f64)), &schema).is_some());
        assert!(translate(&col("f32").lt(lit(1.5f32)), &schema).is_some());
    }

    #[test]
    fn test_translate_and_or_recursion() {
        let schema = schema();
        let and = col("id").eq(lit(5i64)).and(col("name").eq(lit("alice")));
        assert_eq!(
            translate(&and, &schema),
            Some(SqlPred::And(vec![
                cmp(
                    "id",
                    ConcreteDataType::int64_datatype(),
                    CmpOp::Eq,
                    Value::Int64(5)
                ),
                cmp(
                    "name",
                    ConcreteDataType::string_datatype(),
                    CmpOp::Eq,
                    Value::from("alice")
                ),
            ]))
        );

        let or = col("id").eq(lit(5i64)).or(col("id").eq(lit(6i64)));
        assert_eq!(
            translate(&or, &schema),
            Some(SqlPred::Or(vec![
                cmp(
                    "id",
                    ConcreteDataType::int64_datatype(),
                    CmpOp::Eq,
                    Value::Int64(5)
                ),
                cmp(
                    "id",
                    ConcreteDataType::int64_datatype(),
                    CmpOp::Eq,
                    Value::Int64(6)
                ),
            ]))
        );

        // One non-pushable branch rejects the whole `AND`/`OR`.
        assert_eq!(
            translate(
                &col("id")
                    .eq(lit(5i64))
                    .and(col("name").not_eq(lit("alice"))),
                &schema
            ),
            None
        );
    }

    #[test]
    fn test_translate_unsupported_expr_is_rejected() {
        let schema = schema();
        // Bare literals, columns, and `LIKE` are not pushable.
        assert_eq!(translate(&lit(5i64), &schema), None);
        assert_eq!(translate(&col("id"), &schema), None);
        assert_eq!(translate(&col("name").like(lit("a%")), &schema), None);
    }
}
