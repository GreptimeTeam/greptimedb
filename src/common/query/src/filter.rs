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

//! Translates a DataFusion [`Expr`] into the dialect-agnostic
//! [`common_relational::filter::SqlPred`].
//!
//! This is the single place that decides whether a filter can be pushed down to
//! a relational external table: the execution side calls it once per filter,
//! and `None` means "skip, let the local filter handle it".

use common_relational::filter::{CmpOp, SqlPred};
use datafusion_common::{Column, ScalarValue};
use datafusion_expr::expr::InList;
use datafusion_expr::{BinaryExpr, Expr, Operator};
use datatypes::prelude::{ConcreteDataType, Value};
use datatypes::schema::Schema;

/// Translates `expr` into a pushable [`SqlPred`], or `None` if it cannot be
/// translated safely.
pub fn translate(expr: &Expr, schema: &Schema) -> Option<SqlPred> {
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
        | Operator::GtEq => {
            translate_cmp(bin.left.as_ref(), bin.op, bin.right.as_ref(), schema)
        }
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
    let cmp_op = match if flipped { flip(op) } else { op } {
        Operator::Eq => CmpOp::Eq,
        Operator::NotEq => CmpOp::NotEq,
        Operator::Lt => CmpOp::Lt,
        Operator::LtEq => CmpOp::LtEq,
        Operator::Gt => CmpOp::Gt,
        Operator::GtEq => CmpOp::GtEq,
        _ => return None,
    };

    // `= NULL` is never rewritten to `IS NULL`: three-valued logic means the
    // remote comparison would not match a superset, so it is left to the local
    // filter.
    if matches!(literal, Value::Null) {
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
    // Existence check: a column not in the remote schema (e.g. the synthetic
    // `greptime_timestamp`) is structurally rejected here.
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
        // `col IN (1, NULL)` breaks the superset invariant via three-valued
        // logic, so reject it defensively.
        if matches!(literal, Value::Null) {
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
    schema
        .column_schema_by_name(&column.name)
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

/// Flips a comparison so the column is always on the left: `literal < col`
/// becomes `col > literal`.
fn flip(op: Operator) -> Operator {
    match op {
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        other => other,
    }
}
