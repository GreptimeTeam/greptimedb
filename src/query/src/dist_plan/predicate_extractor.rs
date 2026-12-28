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

//! Predicate extraction for partition pruning.
//!
//! [`PredicateExtractor`] extract a list of [`PartitionExpr`] from given [`LogicalPlan`].

use std::collections::HashSet;

use common_telemetry::debug;
use datafusion_common::Result as DfResult;
use datafusion_expr::utils::{expr_to_columns, split_conjunction};
use datafusion_expr::{Expr, LogicalPlan, Operator};
use datatypes::value::Value;
use partition::expr::{Operand, PartitionExpr, RestrictedOp};

/// Longest IN list used for region pruning. A longer list adds no partition constraint.
pub(crate) const MAX_IN_LIST_VALUES: usize = 1024;

/// Extracts a list of [`PartitionExpr`] from given [`LogicalPlan`]
pub struct PredicateExtractor;

impl PredicateExtractor {
    /// Pricing needs every conjunct to concern partition columns. Ordinary pruning
    /// can salvage one useful conjunct from a mixed predicate and ignore the rest.
    pub(crate) fn is_partition_predicate(expr: &Expr, columns: &HashSet<String>) -> bool {
        !columns.is_empty() && DataFusionExprConverter::is_partition_expr(expr, columns)
    }

    /// Extracts partition constraints that apply to the underlying table scan.
    pub fn extract_partition_expressions(
        plan: &LogicalPlan,
        partition_columns: &[String],
    ) -> DfResult<Vec<PartitionExpr>> {
        let (filter_exprs, pushed_filters) = Self::scan_filters(plan);
        if filter_exprs.is_empty() && pushed_filters.is_empty() {
            return Ok(Vec::new());
        }

        // The pruner treats separate expressions as alternatives. TableScan filters are conjunctive.
        let mut partition_exprs = Vec::with_capacity(filter_exprs.len() + 1);
        let partition_set: HashSet<String> = partition_columns.iter().cloned().collect();

        for filter_expr in filter_exprs {
            Self::append_filter_constraints(
                std::iter::once(filter_expr),
                &partition_set,
                &mut partition_exprs,
            );
        }
        if !pushed_filters.is_empty() {
            Self::append_filter_constraints(pushed_filters, &partition_set, &mut partition_exprs);
        }

        debug!(
            "Extracted {} partition expressions from logical plan for partition columns: {:?}",
            partition_exprs.len(),
            partition_columns
        );

        Ok(partition_exprs)
    }

    /// Extracts partition constraints from filters that apply to the same rows.
    fn append_filter_constraints<'a>(
        filters: impl IntoIterator<Item = &'a Expr>,
        partition_columns: &HashSet<String>,
        partition_exprs: &mut Vec<PartitionExpr>,
    ) {
        let constraints: Vec<PartitionExpr> = filters
            .into_iter()
            .filter_map(|filter| Self::extract_conjunction(filter, partition_columns))
            .collect();

        // Keep conjuncts in one AND expression, not as alternatives.
        let Some(partition_expr) = combine_exprs(constraints, RestrictedOp::And) else {
            return;
        };

        match ExpressionChecker::check_expression_for_pruning(&partition_expr, partition_columns) {
            ExpressionCheckResult::UseAsIs(expr) => partition_exprs.push(expr),
            ExpressionCheckResult::UsePartial(exprs) => partition_exprs.extend(exprs),
            ExpressionCheckResult::Drop => {
                debug!(
                    "Dropping mixed expression for correctness: {}",
                    partition_expr
                );
            }
        }
    }

    /// Extracts conjunctive partition constraints from `expr`, keeping the grouping of the
    /// original AND tree and skipping conjuncts that reference no partition column.
    fn extract_conjunction(
        expr: &Expr,
        partition_columns: &HashSet<String>,
    ) -> Option<PartitionExpr> {
        match expr {
            Expr::Alias(alias) => Self::extract_conjunction(&alias.expr, partition_columns),
            Expr::BinaryExpr(binary) if binary.op == Operator::And => {
                let lhs = Self::extract_conjunction(&binary.left, partition_columns);
                let rhs = Self::extract_conjunction(&binary.right, partition_columns);
                match (lhs, rhs) {
                    (Some(lhs), Some(rhs)) => Some(join_exprs(lhs, RestrictedOp::And, rhs)),
                    (lhs, rhs) => lhs.or(rhs),
                }
            }
            conjunct => {
                if !Self::references_partition_column(conjunct, partition_columns) {
                    debug!("Skipping filter conjunct that references no partition column");
                    return None;
                }
                match DataFusionExprConverter::convert(conjunct) {
                    Ok(expr) => Some(expr),
                    Err(err) => {
                        debug!(
                            "Failed to convert filter conjunct to PartitionExpr: {}, skipping",
                            err
                        );
                        None
                    }
                }
            }
        }
    }

    /// Whether converting `expr` can contribute a partition constraint.
    fn references_partition_column(expr: &Expr, partition_columns: &HashSet<String>) -> bool {
        let mut columns = HashSet::new();
        if expr_to_columns(expr, &mut columns).is_err() {
            return true;
        }
        columns
            .iter()
            .any(|column| partition_columns.contains(&column.name))
    }

    /// Extracts the literal equalities that every matching row of a single scan must satisfy.
    ///
    /// Each returned expression restricts one column to one literal or to any of several
    /// literals joined by OR. See [`equality_alternatives`].
    pub(crate) fn extract_scan_equalities(
        plan: &LogicalPlan,
        partition_columns: &[String],
    ) -> Vec<PartitionExpr> {
        let (filters, pushed_filters) = Self::scan_filters(plan);
        let partition_set: HashSet<String> = partition_columns.iter().cloned().collect();
        filters
            .into_iter()
            .chain(pushed_filters)
            .flat_map(split_conjunction)
            // Converting a long IN list is expensive, so check its column first.
            .filter(|predicate| Self::references_partition_column(predicate, &partition_set))
            .filter_map(|predicate| DataFusionExprConverter::convert(predicate).ok())
            .filter(|expr| equality_alternatives(expr).is_some())
            .collect()
    }

    /// Returns the filters immediately above a single scan and those pushed into it.
    /// A projection can redefine a column, and a limit selects rows before an outer filter.
    fn scan_filters(mut plan: &LogicalPlan) -> (Vec<&Expr>, &[Expr]) {
        let mut predicates = Vec::new();
        loop {
            match plan {
                LogicalPlan::TableScan(scan) => {
                    if scan.fetch.is_some() {
                        predicates.clear();
                    }
                    return (predicates, &scan.filters);
                }
                LogicalPlan::Filter(filter) => {
                    predicates.push(&filter.predicate);
                    plan = &filter.input;
                }
                _ => {
                    predicates.clear();
                    let [input] = plan.inputs()[..] else {
                        return (Vec::new(), &[]);
                    };
                    plan = input;
                }
            }
        }
    }
}

/// Returns the column and literals of `column = a OR column = b OR ...`, or of a single equality.
/// IN lists take this form too: the optimizer rewrites short ones, and
/// [`DataFusionExprConverter`] expands the rest.
pub(crate) fn equality_alternatives(expr: &PartitionExpr) -> Option<(&str, Vec<&Value>)> {
    let mut column = None;
    let mut literals = Vec::new();
    let mut pending = vec![expr];
    while let Some(expr) = pending.pop() {
        match (expr.lhs(), expr.op(), expr.rhs()) {
            (Operand::Expr(lhs), RestrictedOp::Or, Operand::Expr(rhs)) => {
                pending.extend([rhs, lhs]);
            }
            (Operand::Column(name), RestrictedOp::Eq, Operand::Value(literal)) => {
                if *column.get_or_insert(name.as_str()) != name.as_str() {
                    return None;
                }
                literals.push(literal);
            }
            _ => return None,
        }
    }
    Some((column?, literals))
}

/// Joins expressions with `op`, pairing adjacent operands level by level so a wide list does
/// not produce a deep tree.
fn combine_exprs(mut exprs: Vec<PartitionExpr>, op: RestrictedOp) -> Option<PartitionExpr> {
    while exprs.len() > 1 {
        let mut next = Vec::with_capacity(exprs.len().div_ceil(2));
        let mut pending = None;
        for expr in exprs {
            match pending.take() {
                Some(lhs) => next.push(join_exprs(lhs, op.clone(), expr)),
                None => pending = Some(expr),
            }
        }
        next.extend(pending);
        exprs = next;
    }
    exprs.pop()
}

/// Joins two converted expressions with AND or OR without re-canonicalizing either operand:
/// both are already canonical, and neither operator swaps its operands.
fn join_exprs(lhs: PartitionExpr, op: RestrictedOp, rhs: PartitionExpr) -> PartitionExpr {
    PartitionExpr {
        lhs: Box::new(Operand::Expr(lhs)),
        op,
        rhs: Box::new(Operand::Expr(rhs)),
    }
}

/// Result of analyzing an expression for partition pruning safety
#[derive(Debug, Clone)]
enum ExpressionCheckResult {
    /// Expression is safe to use as-is for pruning (only involves partition columns)
    UseAsIs(PartitionExpr),
    /// Extract only these parts for AND expressions (mixed with non-partition columns)
    UsePartial(Vec<PartitionExpr>),
    /// Drop the entire expression (unsafe for pruning, e.g., OR with non-partition columns)
    Drop,
}

/// Checks expressions to determine safe pruning strategies for mixed partition/non-partition expressions
struct ExpressionChecker;

impl ExpressionChecker {
    /// Check a partition expression to determine how it should be handled for safe pruning
    fn check_expression_for_pruning(
        expr: &PartitionExpr,
        partition_columns: &HashSet<String>,
    ) -> ExpressionCheckResult {
        match expr.op() {
            RestrictedOp::And => {
                // For AND expressions, we can extract only the partition-related parts
                // because if any part fails, the entire AND fails
                let mut partition_constraints = Vec::new();
                Self::extract_and_constraints(expr, partition_columns, &mut partition_constraints);

                if partition_constraints.is_empty() {
                    ExpressionCheckResult::Drop
                } else if Self::expr_only_involves_partition_columns(expr, partition_columns) {
                    // If the entire expression only involves partition columns, use as-is
                    ExpressionCheckResult::UseAsIs(expr.clone())
                } else {
                    // Mixed expression: return only the partition parts
                    ExpressionCheckResult::UsePartial(partition_constraints)
                }
            }
            RestrictedOp::Or => {
                // For OR expressions, we can only use them if ALL branches involve only partition columns
                // because if any branch involves non-partition columns, we cannot safely prune
                if Self::expr_only_involves_partition_columns(expr, partition_columns) {
                    ExpressionCheckResult::UseAsIs(expr.clone())
                } else {
                    // Mixed OR expression: must drop entirely for safety
                    ExpressionCheckResult::Drop
                }
            }
            _ => {
                // For comparison operations (=, <, >, etc.), check if they only involve partition columns
                if Self::expr_only_involves_partition_columns(expr, partition_columns) {
                    ExpressionCheckResult::UseAsIs(expr.clone())
                } else {
                    ExpressionCheckResult::Drop
                }
            }
        }
    }

    /// Extract partition-related constraints from AND expressions recursively
    fn extract_and_constraints(
        expr: &PartitionExpr,
        partition_columns: &HashSet<String>,
        result: &mut Vec<PartitionExpr>,
    ) {
        if let RestrictedOp::And = expr.op() {
            // Recursively process both sides of AND
            Self::extract_constraints_from_operand(expr.lhs(), partition_columns, result);
            Self::extract_constraints_from_operand(expr.rhs(), partition_columns, result);
        } else {
            // Non-AND expression: check if it involves partition columns
            if Self::expr_only_involves_partition_columns(expr, partition_columns) {
                result.push(expr.clone());
            }
        }
    }

    /// Extract constraints from an operand (which might be a column, value, or nested expression)
    fn extract_constraints_from_operand(
        operand: &Operand,
        partition_columns: &HashSet<String>,
        result: &mut Vec<PartitionExpr>,
    ) {
        match operand {
            Operand::Column(_) | Operand::Value(_) | Operand::IcebergHash(_) => {
                // This shouldn't happen in well-formed expressions
            }
            Operand::Expr(expr) => {
                Self::extract_and_constraints(expr, partition_columns, result);
            }
        }
    }

    /// Check if an expression involves ONLY partition columns
    fn expr_only_involves_partition_columns(
        expr: &PartitionExpr,
        partition_columns: &HashSet<String>,
    ) -> bool {
        Self::operand_only_involves_partition_columns(expr.lhs(), partition_columns)
            && Self::operand_only_involves_partition_columns(expr.rhs(), partition_columns)
    }

    /// Check if an operand involves ONLY partition columns or values
    fn operand_only_involves_partition_columns(
        operand: &Operand,
        partition_columns: &HashSet<String>,
    ) -> bool {
        match operand {
            Operand::Column(col) => partition_columns.contains(col),
            Operand::IcebergHash(hash) => partition_columns.contains(hash.column()),
            Operand::Value(_) => true, // Values are always safe
            Operand::Expr(expr) => {
                Self::expr_only_involves_partition_columns(expr, partition_columns)
            }
        }
    }
}

/// Converts DataFusion expressions to PartitionExpr
struct DataFusionExprConverter;

impl DataFusionExprConverter {
    /// Convert DataFusion Expr to PartitionExpr
    pub fn convert(expr: &Expr) -> DfResult<PartitionExpr> {
        match expr {
            Expr::BinaryExpr(binary_expr) => {
                let lhs = Self::convert_to_operand(&binary_expr.left)?;
                let rhs = Self::convert_to_operand(&binary_expr.right)?;
                let op = Self::convert_operator(&binary_expr.op)?;

                Ok(PartitionExpr::new(lhs, op, rhs))
            }
            Expr::InList(inlist_expr) => {
                // Convert col IN (val1, val2, val3) to col = val1 OR col = val2 OR col = val3
                // Handle negation: col NOT IN (val1, val2) to col != val1 AND col != val2
                if inlist_expr.list.len() > MAX_IN_LIST_VALUES {
                    return Err(datafusion_common::DataFusionError::Plan(format!(
                        "InList with {} values exceeds the pruning limit of {MAX_IN_LIST_VALUES}",
                        inlist_expr.list.len()
                    )));
                }

                let column_operand = Self::convert_to_operand(&inlist_expr.expr)?;

                let op = if inlist_expr.negated {
                    RestrictedOp::NotEq
                } else {
                    RestrictedOp::Eq
                };

                let connector_op = if inlist_expr.negated {
                    RestrictedOp::And // NOT IN becomes col != val1 AND col != val2
                } else {
                    RestrictedOp::Or // IN becomes col = val1 OR col = val2
                };

                // Convert each value in the list to an equality/inequality expression
                let mut expressions = Vec::new();
                for value_expr in &inlist_expr.list {
                    let value_operand = Self::convert_to_operand(value_expr)?;
                    expressions.push(PartitionExpr::new(
                        column_operand.clone(),
                        op.clone(),
                        value_operand,
                    ));
                }

                combine_exprs(expressions, connector_op).ok_or_else(|| {
                    datafusion_common::DataFusionError::Plan(
                        "InList with empty list is not supported".to_string(),
                    )
                })
            }
            Expr::Between(between_expr) => {
                // Convert col BETWEEN low AND high to col >= low AND col <= high
                // Handle negation: col NOT BETWEEN low AND high to col < low OR col > high
                let column_operand = Self::convert_to_operand(&between_expr.expr)?;
                let low_operand = Self::convert_to_operand(&between_expr.low)?;
                let high_operand = Self::convert_to_operand(&between_expr.high)?;

                if between_expr.negated {
                    // NOT BETWEEN: col < low OR col > high
                    let left_expr =
                        PartitionExpr::new(column_operand.clone(), RestrictedOp::Lt, low_operand);
                    let right_expr =
                        PartitionExpr::new(column_operand, RestrictedOp::Gt, high_operand);
                    Ok(PartitionExpr::new(
                        Operand::Expr(left_expr),
                        RestrictedOp::Or,
                        Operand::Expr(right_expr),
                    ))
                } else {
                    // BETWEEN: col >= low AND col <= high
                    let left_expr =
                        PartitionExpr::new(column_operand.clone(), RestrictedOp::GtEq, low_operand);
                    let right_expr =
                        PartitionExpr::new(column_operand, RestrictedOp::LtEq, high_operand);
                    Ok(PartitionExpr::new(
                        Operand::Expr(left_expr),
                        RestrictedOp::And,
                        Operand::Expr(right_expr),
                    ))
                }
            }
            Expr::IsNull(expr) => {
                // Convert col IS NULL to a PartitionExpr
                let column_operand = Self::convert_to_operand(expr)?;
                Ok(PartitionExpr::new(
                    column_operand,
                    RestrictedOp::Eq,
                    Operand::Value(Value::Null),
                ))
            }
            Expr::IsNotNull(expr) => {
                // Convert col IS NOT NULL to a PartitionExpr
                let column_operand = Self::convert_to_operand(expr)?;
                Ok(PartitionExpr::new(
                    column_operand,
                    RestrictedOp::NotEq,
                    Operand::Value(Value::Null),
                ))
            }
            Expr::Not(expr) => {
                // Handle NOT expressions by inverting the inner expression
                match expr.as_ref() {
                    Expr::BinaryExpr(binary_expr) => {
                        let lhs = Self::convert_to_operand(&binary_expr.left)?;
                        let rhs = Self::convert_to_operand(&binary_expr.right)?;
                        let inverted_op = Self::invert_operator(&binary_expr.op)?;

                        Ok(PartitionExpr::new(lhs, inverted_op, rhs))
                    }
                    Expr::IsNull(inner_expr) => {
                        // NOT (col IS NULL) becomes col IS NOT NULL
                        let column_operand = Self::convert_to_operand(inner_expr)?;
                        Ok(PartitionExpr::new(
                            column_operand,
                            RestrictedOp::NotEq,
                            Operand::Value(Value::Null),
                        ))
                    }
                    Expr::IsNotNull(inner_expr) => {
                        // NOT (col IS NOT NULL) becomes col IS NULL
                        let column_operand = Self::convert_to_operand(inner_expr)?;
                        Ok(PartitionExpr::new(
                            column_operand,
                            RestrictedOp::Eq,
                            Operand::Value(Value::Null),
                        ))
                    }
                    _ => {
                        debug!(
                            "Unsupported NOT expression for partition pruning: {:?}",
                            expr
                        );
                        Err(datafusion_common::DataFusionError::Plan(format!(
                            "NOT expression with inner type {:?} not supported for partition pruning",
                            expr
                        )))
                    }
                }
            }
            _ => Err(datafusion_common::DataFusionError::Plan(format!(
                "Unsupported expression type for conversion: {:?}",
                expr
            ))),
        }
    }

    /// Convert DataFusion Expr to Operand
    fn convert_to_operand(expr: &Expr) -> DfResult<Operand> {
        match expr {
            Expr::Column(col) => {
                // Handle qualified column names (table.column) by extracting just the column name
                // For partition pruning, we typically only care about the column name itself
                let column_name = if let Some(relation) = &col.relation {
                    debug!(
                        "Using qualified column reference: {}.{}",
                        relation, col.name
                    );
                    col.name.clone()
                } else {
                    col.name.clone()
                };
                Ok(Operand::Column(column_name))
            }
            Expr::Literal(scalar_value, _) => {
                let value = Value::try_from(scalar_value.clone()).map_err(|err| {
                    datafusion_common::DataFusionError::Plan(format!(
                        "Failed to convert literal for partition pruning: {err}"
                    ))
                })?;
                Ok(Operand::Value(value))
            }
            Expr::Alias(alias_expr) => {
                // Unwrap alias to get the actual expression
                Self::convert_to_operand(&alias_expr.expr)
            }
            Expr::Cast(cast_expr) => {
                // Column casts need input type/value equivalence proof; literals must use the actual cast value.
                if let Expr::Literal(value, _) = cast_expr.expr.as_ref() {
                    let value = value.cast_to(cast_expr.field.data_type())?;
                    let value = Value::try_from(value).map_err(|err| {
                        datafusion_common::DataFusionError::Plan(format!(
                            "Failed to convert cast literal for partition pruning: {err}"
                        ))
                    })?;
                    Ok(Operand::Value(value))
                } else {
                    debug!("Skipping cast expression for partition pruning: {:?}", expr);
                    Err(datafusion_common::DataFusionError::Plan(
                        "Cast expression not supported for partition pruning".to_string(),
                    ))
                }
            }
            other => {
                let partition_expr = Self::convert(other)?;
                Ok(Operand::Expr(partition_expr))
            }
        }
    }

    /// Checks whether `expr` converts to a [`PartitionExpr`] referencing only `columns`,
    /// without allocating or expanding large `IN` lists into `PartitionExpr` trees.
    fn is_partition_expr(expr: &Expr, columns: &HashSet<String>) -> bool {
        match expr {
            Expr::BinaryExpr(binary_expr) => {
                Self::convert_operator(&binary_expr.op).is_ok()
                    && Self::is_partition_operand(&binary_expr.left, columns)
                    && Self::is_partition_operand(&binary_expr.right, columns)
            }
            Expr::InList(inlist_expr) => {
                !inlist_expr.list.is_empty()
                    && inlist_expr.list.len() <= MAX_IN_LIST_VALUES
                    && Self::is_partition_operand(&inlist_expr.expr, columns)
                    && inlist_expr
                        .list
                        .iter()
                        .all(|value| Self::is_partition_operand(value, columns))
            }
            Expr::Between(between_expr) => {
                Self::is_partition_operand(&between_expr.expr, columns)
                    && Self::is_partition_operand(&between_expr.low, columns)
                    && Self::is_partition_operand(&between_expr.high, columns)
            }
            Expr::IsNull(expr) | Expr::IsNotNull(expr) => Self::is_partition_operand(expr, columns),
            Expr::Not(expr) => match expr.as_ref() {
                Expr::BinaryExpr(binary_expr) => {
                    Self::invert_operator(&binary_expr.op).is_ok()
                        && Self::is_partition_operand(&binary_expr.left, columns)
                        && Self::is_partition_operand(&binary_expr.right, columns)
                }
                Expr::IsNull(inner) | Expr::IsNotNull(inner) => {
                    Self::is_partition_operand(inner, columns)
                }
                _ => false,
            },
            _ => false,
        }
    }

    fn is_partition_operand(expr: &Expr, columns: &HashSet<String>) -> bool {
        match expr {
            Expr::Column(col) => columns.contains(&col.name),
            Expr::Literal(scalar_value, _) => Value::try_from(scalar_value.clone()).is_ok(),
            Expr::Alias(alias_expr) => Self::is_partition_operand(&alias_expr.expr, columns),
            Expr::Cast(cast_expr) => {
                matches!(
                    cast_expr.expr.as_ref(),
                    Expr::Literal(value, _)
                        if value
                            .cast_to(cast_expr.field.data_type())
                            .is_ok_and(|casted| Value::try_from(casted).is_ok())
                )
            }
            other => Self::is_partition_expr(other, columns),
        }
    }

    /// Convert DataFusion Operator to RestrictedOp
    fn convert_operator(op: &Operator) -> DfResult<RestrictedOp> {
        match op {
            Operator::Eq => Ok(RestrictedOp::Eq),
            Operator::NotEq => Ok(RestrictedOp::NotEq),
            Operator::Lt => Ok(RestrictedOp::Lt),
            Operator::LtEq => Ok(RestrictedOp::LtEq),
            Operator::Gt => Ok(RestrictedOp::Gt),
            Operator::GtEq => Ok(RestrictedOp::GtEq),
            Operator::And => Ok(RestrictedOp::And),
            Operator::Or => Ok(RestrictedOp::Or),
            _ => Err(datafusion_common::DataFusionError::Plan(format!(
                "Unsupported operator: {:?}",
                op
            ))),
        }
    }

    /// Invert a DataFusion Operator for NOT expressions
    fn invert_operator(op: &Operator) -> DfResult<RestrictedOp> {
        let Some(negated) = op.negate() else {
            return Err(datafusion_common::DataFusionError::Plan(format!(
                "Cannot invert operator: {:?}",
                op
            )));
        };
        Self::convert_operator(&negated)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::Column;
    use datafusion::datasource::DefaultTableSource;
    use datafusion_expr::{LogicalPlanBuilder, col, lit};
    use datatypes::value::Value;
    use partition::expr::{Operand, PartitionExpr, RestrictedOp};

    use super::*;

    #[test]
    fn scan_equalities_accept_alternatives_on_one_column() {
        let columns = ["user_id".to_string(), "value".to_string()];
        let extract = |predicate: Expr| {
            let plan = LogicalPlanBuilder::from(create_test_table_scan())
                .filter(predicate)
                .unwrap()
                .build()
                .unwrap();
            PredicateExtractor::extract_scan_equalities(&plan, &columns)
        };
        let user = |id: i64| col("user_id").eq(lit(id));
        let ids = || (0..5i64).map(lit).collect::<Vec<_>>();

        for (predicate, expected) in [
            (user(0), 1),
            (user(0).or(user(1)).or(user(2)), 3),
            (col("user_id").in_list(ids(), false), 5),
        ] {
            let equalities = extract(predicate);
            let [equality] = &equalities[..] else {
                panic!("expected one equality, got {equalities:?}");
            };
            let (column, literals) = equality_alternatives(equality).unwrap();
            assert_eq!(column, "user_id");
            let expected = (0..expected).map(Value::Int64).collect::<Vec<_>>();
            assert_eq!(literals, expected.iter().collect::<Vec<_>>());
        }

        for predicate in [
            col("user_id").in_list(ids(), true),
            user(0).or(col("value").eq(lit(1i64))),
            user(0).or(col("user_id").gt(lit(1i64))),
        ] {
            assert!(extract(predicate).is_empty());
        }
    }

    fn create_test_table_scan() -> LogicalPlan {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("user_id", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));

        let empty_table = datafusion::datasource::empty::EmptyTable::new(schema);
        let table_source = Arc::new(DefaultTableSource::new(Arc::new(empty_table)));

        LogicalPlanBuilder::scan("test", table_source, None)
            .unwrap()
            .build()
            .unwrap()
    }

    struct FilterTestCase {
        name: &'static str,
        filter_expr: Expr,
        expected_partition_exprs: Vec<PartitionExpr>,
        partition_columns: Vec<&'static str>,
    }

    impl FilterTestCase {
        fn new(
            name: &'static str,
            filter_expr: Expr,
            expected_partition_exprs: Vec<PartitionExpr>,
            partition_columns: Vec<&'static str>,
        ) -> Self {
            Self {
                name,
                filter_expr,
                expected_partition_exprs,
                partition_columns,
            }
        }
    }

    /// Helper to check partition expressions for a set of test cases.
    fn check_partition_expressions(cases: Vec<FilterTestCase>) {
        for case in cases {
            let table_scan = create_test_table_scan();
            let filter = case.filter_expr.clone();

            let plan = LogicalPlanBuilder::from(table_scan)
                .filter(filter)
                .unwrap()
                .build()
                .unwrap();

            let partition_columns: Vec<String> = case
                .partition_columns
                .iter()
                .map(|s| s.to_string())
                .collect();
            let partition_exprs =
                PredicateExtractor::extract_partition_expressions(&plan, &partition_columns)
                    .unwrap();
            let expected = case.expected_partition_exprs.clone();
            assert_eq!(
                partition_exprs, expected,
                "Test case '{}': expected partition expressions {:?}, got {:?}",
                case.name, expected, partition_exprs
            );
        }
    }

    #[test]
    fn test_extracts_table_scan_filters() {
        let table_scan = create_test_table_scan();
        let filter = col("user_id").gt_eq(lit(100i64));
        let LogicalPlan::TableScan(scan) = table_scan else {
            panic!("expected test table scan");
        };
        let plan = LogicalPlan::TableScan(datafusion_expr::logical_plan::TableScan {
            filters: vec![filter],
            ..scan
        });

        let partition_exprs =
            PredicateExtractor::extract_partition_expressions(&plan, &["user_id".to_string()])
                .unwrap();

        assert_eq!(
            partition_exprs,
            vec![PartitionExpr::new(
                Operand::Column("user_id".to_string()),
                RestrictedOp::GtEq,
                Operand::Value(Value::Int64(100)),
            )]
        );
    }

    #[test]
    fn test_dictionary_cast_preserves_partition_constraint() {
        let dictionary_type =
            DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8));
        let filter = col("tag").eq(Expr::Cast(datafusion_expr::Cast::new(
            Box::new(lit("b")),
            dictionary_type,
        )));

        let partition_expr = DataFusionExprConverter::convert(&filter).unwrap();
        assert_eq!(
            partition_expr,
            PartitionExpr::new(
                Operand::Column("tag".to_string()),
                RestrictedOp::Eq,
                Operand::Value(Value::String("b".into())),
            )
        );
    }

    #[test]
    fn test_cast_literals_are_evaluated_and_column_casts_are_skipped() {
        let casts = [
            (DataType::Int64, lit(1i64)),
            (DataType::Float32, lit(1.0f32)),
            (DataType::Utf8, lit("1")),
            (DataType::Date32, lit(1i32)),
            (
                DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Nanosecond, None),
                lit(1i64),
            ),
        ];
        for (data_type, value) in casts {
            let cast = Expr::Cast(datafusion_expr::Cast::new(
                Box::new(col("user_id")),
                data_type,
            ));
            assert!(DataFusionExprConverter::convert(&cast.eq(value)).is_err());
        }

        let chain = Expr::Cast(datafusion_expr::Cast::new(
            Box::new(Expr::Cast(datafusion_expr::Cast::new(
                Box::new(col("user_id")),
                DataType::Float64,
            ))),
            DataType::Int64,
        ));
        assert!(DataFusionExprConverter::convert(&chain.eq(lit(1i64))).is_err());

        let cast_int = Expr::Cast(datafusion_expr::Cast::new(
            Box::new(lit(1.5f64)),
            DataType::Int64,
        ));
        assert_eq!(
            DataFusionExprConverter::convert(&col("user_id").eq(cast_int))
                .unwrap()
                .rhs(),
            &Operand::Value(Value::Int64(1))
        );

        let cast_string = Expr::Cast(datafusion_expr::Cast::new(
            Box::new(lit("12")),
            DataType::Int64,
        ));
        assert_eq!(
            DataFusionExprConverter::convert(&col("user_id").eq(cast_string))
                .unwrap()
                .rhs(),
            &Operand::Value(Value::Int64(12))
        );

        let unsupported = Expr::Cast(datafusion_expr::Cast::new(
            Box::new(lit(1i64)),
            DataType::Decimal256(10, 2),
        ));
        assert!(DataFusionExprConverter::convert_to_operand(&unsupported).is_err());
    }

    #[test]
    fn test_cast_predicates_are_skipped_in_and_and_or() {
        let cast = Expr::Cast(datafusion_expr::Cast::new(
            Box::new(col("user_id")),
            DataType::Float32,
        ));
        let lower = PartitionExpr::new(
            Operand::Column("user_id".to_string()),
            RestrictedOp::GtEq,
            Operand::Value(Value::Int64(1)),
        );
        let upper = PartitionExpr::new(
            Operand::Column("user_id".to_string()),
            RestrictedOp::Lt,
            Operand::Value(Value::Int64(10)),
        );
        let bounds = PartitionExpr::new(
            Operand::Expr(lower.clone()),
            RestrictedOp::And,
            Operand::Expr(upper.clone()),
        );
        check_partition_expressions(vec![
            FilterTestCase::new(
                "cast_in_and_preserves_partition_bound",
                col("user_id")
                    .eq(lit(1i64))
                    .and(cast.clone().eq(lit(1.0f32))),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::Eq,
                    Operand::Value(Value::Int64(1)),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "cast_between_two_bounds_preserves_both",
                col("user_id")
                    .gt_eq(lit(1i64))
                    .and(col("user_id").lt(lit(10i64)))
                    .and(cast.clone().eq(lit(1.0f32))),
                vec![bounds.clone()],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "cast_left_of_bounds_preserves_both",
                cast.clone()
                    .eq(lit(1.0f32))
                    .and(col("user_id").gt_eq(lit(1i64)))
                    .and(col("user_id").lt(lit(10i64))),
                vec![bounds.clone()],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "cast_between_bounds_preserves_both",
                col("user_id")
                    .gt_eq(lit(1i64))
                    .and(cast.clone().eq(lit(1.0f32)))
                    .and(col("user_id").lt(lit(10i64))),
                vec![bounds],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "is_not_null_cast_preserves_partition_bound",
                col("user_id").eq(lit(1i64)).and(
                    Expr::Cast(datafusion_expr::Cast::new(
                        Box::new(col("value")),
                        DataType::Int32,
                    ))
                    .is_not_null(),
                ),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::Eq,
                    Operand::Value(Value::Int64(1)),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "all_unsupported_conjunction_is_dropped",
                Expr::Cast(datafusion_expr::Cast::new(
                    Box::new(col("value")),
                    DataType::Int32,
                ))
                .eq(lit(1i32))
                .and(
                    Expr::Cast(datafusion_expr::Cast::new(
                        Box::new(col("timestamp")),
                        DataType::Float32,
                    ))
                    .eq(lit(1.0f32)),
                ),
                vec![],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "nested_and_with_or_side_preserves_bound",
                col("user_id").eq(lit(1i64)).and(
                    col("user_id")
                        .eq(lit(2i64))
                        .or(cast.clone().eq(lit(1.0f32))),
                ),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::Eq,
                    Operand::Value(Value::Int64(1)),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "or_with_nested_and_cast_drops_whole_expression",
                col("user_id")
                    .eq(lit(1i64))
                    .and(cast.clone().eq(lit(1.0f32)))
                    .or(col("user_id").eq(lit(2i64))),
                vec![],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "cast_in_or_drops_entire_predicate",
                col("user_id").eq(lit(1i64)).or(cast.eq(lit(1.0f32))),
                vec![],
                vec!["user_id"],
            ),
        ]);
    }

    #[test]
    fn test_skips_filter_conjuncts_without_partition_columns() {
        let large_in_list: Vec<Expr> = (0..1024).map(|i| lit(i as i64)).collect();
        let cases = vec![
            FilterTestCase::new(
                "non_partition_inlist",
                col("value").in_list(large_in_list.clone(), false),
                vec![],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "partition_bound_with_non_partition_inlist",
                col("user_id")
                    .eq(lit(100i64))
                    .and(col("value").in_list(large_in_list, false)),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::Eq,
                    Operand::Value(Value::Int64(100)),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "partition_inlist_still_expands",
                col("user_id").in_list(vec![lit(1i64), lit(2i64)], false),
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::Eq,
                        Operand::Value(Value::Int64(1)),
                    )),
                    RestrictedOp::Or,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::Eq,
                        Operand::Value(Value::Int64(2)),
                    )),
                )],
                vec!["user_id"],
            ),
        ];
        check_partition_expressions(cases);
    }

    #[test]
    fn test_skips_table_scan_inlist_without_partition_column() {
        let table_scan = create_test_table_scan();
        let LogicalPlan::TableScan(scan) = table_scan else {
            panic!("expected test table scan");
        };
        let ids: Vec<Expr> = (0..1024).map(|i| lit(i as i64)).collect();
        let plan = LogicalPlan::TableScan(datafusion_expr::logical_plan::TableScan {
            filters: vec![
                col("value").in_list(ids, false),
                col("user_id").eq(lit(7i64)),
            ],
            ..scan
        });

        let partition_exprs =
            PredicateExtractor::extract_partition_expressions(&plan, &["user_id".to_string()])
                .unwrap();

        assert_eq!(
            partition_exprs,
            vec![PartitionExpr::new(
                Operand::Column("user_id".to_string()),
                RestrictedOp::Eq,
                Operand::Value(Value::Int64(7)),
            )]
        );
    }

    fn balanced_conjunction(mut conjuncts: Vec<Expr>) -> Expr {
        while conjuncts.len() > 1 {
            let mut next = Vec::with_capacity(conjuncts.len().div_ceil(2));
            let mut pending: Option<Expr> = None;
            for conjunct in conjuncts {
                match pending.take() {
                    Some(lhs) => next.push(lhs.and(conjunct)),
                    None => pending = Some(conjunct),
                }
            }
            if let Some(remainder) = pending {
                next.push(remainder);
            }
            conjuncts = next;
        }
        conjuncts.pop().expect("at least one conjunct")
    }

    /// Counts non-AND leaves and AND nesting depth without recursing, so checking a wide tree
    /// cannot exhaust the test stack.
    fn conjunction_shape(expr: &PartitionExpr) -> (usize, usize) {
        let mut leaves = 0;
        let mut max_depth = 0;
        let mut stack = vec![(expr, 0usize)];
        while let Some((current, depth)) = stack.pop() {
            max_depth = max_depth.max(depth);
            if let RestrictedOp::And = current.op() {
                for operand in [current.lhs(), current.rhs()] {
                    if let Operand::Expr(child) = operand {
                        stack.push((child, depth + 1));
                    }
                }
            } else {
                leaves += 1;
            }
        }
        (leaves, max_depth)
    }

    #[test]
    fn test_wide_conjunction_stays_balanced_and_keeps_every_conjunct() {
        const PARTITION_CONJUNCTS: usize = 1024;
        let expected_depth = PARTITION_CONJUNCTS.trailing_zeros() as usize;

        let mut conjuncts = Vec::with_capacity(PARTITION_CONJUNCTS * 2);
        for i in 0..PARTITION_CONJUNCTS {
            conjuncts.push(col("user_id").eq(lit(i as i64)));
            conjuncts.push(col("value").eq(lit(i as i64)));
        }
        let plan = LogicalPlanBuilder::from(create_test_table_scan())
            .filter(balanced_conjunction(conjuncts))
            .unwrap()
            .build()
            .unwrap();

        let partition_exprs =
            PredicateExtractor::extract_partition_expressions(&plan, &["user_id".to_string()])
                .unwrap();
        assert_eq!(partition_exprs.len(), 1);
        let (leaves, depth) = conjunction_shape(&partition_exprs[0]);
        assert_eq!(
            leaves, PARTITION_CONJUNCTS,
            "non-partition conjuncts must be skipped, partition conjuncts kept"
        );
        assert!(
            depth <= expected_depth,
            "filter predicate depth {depth} exceeds balanced bound {expected_depth}"
        );

        let LogicalPlan::TableScan(scan) = create_test_table_scan() else {
            panic!("expected test table scan");
        };
        let filters = (0..PARTITION_CONJUNCTS)
            .map(|i| col("user_id").eq(lit(i as i64)))
            .collect();
        let scan_plan =
            LogicalPlan::TableScan(datafusion_expr::logical_plan::TableScan { filters, ..scan });

        let partition_exprs =
            PredicateExtractor::extract_partition_expressions(&scan_plan, &["user_id".to_string()])
                .unwrap();
        assert_eq!(partition_exprs.len(), 1);
        let (leaves, depth) = conjunction_shape(&partition_exprs[0]);
        assert_eq!(leaves, PARTITION_CONJUNCTS, "scan filters must not be lost");
        assert!(
            depth <= expected_depth,
            "scan filter depth {depth} exceeds balanced bound {expected_depth}"
        );
    }

    #[test]
    fn test_combines_table_scan_filters_as_conjunction() {
        let table_scan = create_test_table_scan();
        let filter_a = col("user_id").eq(lit(10i64));
        let filter_b = col("value").eq(lit(20i64));
        let LogicalPlan::TableScan(scan) = table_scan else {
            panic!("expected test table scan");
        };
        let plan = LogicalPlan::TableScan(datafusion_expr::logical_plan::TableScan {
            filters: vec![filter_a.clone(), filter_b.clone()],
            ..scan.clone()
        });
        let partition_columns = ["user_id".to_string(), "value".to_string()];
        let expected = vec![PartitionExpr::new(
            Operand::Expr(PartitionExpr::new(
                Operand::Column("user_id".to_string()),
                RestrictedOp::Eq,
                Operand::Value(Value::Int64(10)),
            )),
            RestrictedOp::And,
            Operand::Expr(PartitionExpr::new(
                Operand::Column("value".to_string()),
                RestrictedOp::Eq,
                Operand::Value(Value::Int64(20)),
            )),
        )];

        let partition_exprs =
            PredicateExtractor::extract_partition_expressions(&plan, &partition_columns).unwrap();
        assert_eq!(partition_exprs, expected);

        let unsupported = Expr::Cast(datafusion_expr::Cast::new(
            Box::new(col("timestamp")),
            DataType::Float32,
        ))
        .eq(lit(1.0f32));
        let plan = LogicalPlan::TableScan(datafusion_expr::logical_plan::TableScan {
            filters: vec![filter_a, unsupported, filter_b],
            ..scan
        });

        let partition_exprs =
            PredicateExtractor::extract_partition_expressions(&plan, &partition_columns).unwrap();

        assert_eq!(partition_exprs, expected);
    }

    #[test]
    fn test_basic_constraints_extraction() {
        let cases = vec![
            FilterTestCase::new(
                "non_partition_column_ignored",
                col("value").gt_eq(lit(100i64)),
                vec![],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "simple_constraint",
                col("user_id").gt_eq(lit(100i64)),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::GtEq,
                    Operand::Value(Value::Int64(100)),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "or_expression",
                col("user_id")
                    .eq(lit(100i64))
                    .or(col("user_id").eq(lit(200i64))),
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::Eq,
                        Operand::Value(Value::Int64(100)),
                    )),
                    RestrictedOp::Or,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::Eq,
                        Operand::Value(Value::Int64(200)),
                    )),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "complex_and_or",
                col("user_id")
                    .gt_eq(lit(100i64))
                    .and(col("user_id").lt(lit(200i64)))
                    .or(col("user_id")
                        .gt_eq(lit(300i64))
                        .and(col("user_id").lt(lit(400i64)))),
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("user_id".to_string()),
                            RestrictedOp::GtEq,
                            Operand::Value(Value::Int64(100)),
                        )),
                        RestrictedOp::And,
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("user_id".to_string()),
                            RestrictedOp::Lt,
                            Operand::Value(Value::Int64(200)),
                        )),
                    )),
                    RestrictedOp::Or,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("user_id".to_string()),
                            RestrictedOp::GtEq,
                            Operand::Value(Value::Int64(300)),
                        )),
                        RestrictedOp::And,
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("user_id".to_string()),
                            RestrictedOp::Lt,
                            Operand::Value(Value::Int64(400)),
                        )),
                    )),
                )],
                vec!["user_id"],
            ),
        ];
        check_partition_expressions(cases);
    }

    #[test]
    fn test_alias_expressions() {
        let cases = vec![
            FilterTestCase::new(
                "simple_alias",
                col("user_id").alias("uid").eq(lit(100i64)),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::Eq,
                    Operand::Value(Value::Int64(100)),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "nested_alias",
                col("user_id").alias("uid").alias("u").gt_eq(lit(50i64)),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::GtEq,
                    Operand::Value(Value::Int64(50)),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "complex_alias_with_and_or",
                col("user_id")
                    .alias("uid")
                    .gt_eq(lit(100i64))
                    .and(col("user_id").alias("u").lt(lit(200i64)))
                    .or(col("user_id").alias("id").eq(lit(300i64))),
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("user_id".to_string()),
                            RestrictedOp::GtEq,
                            Operand::Value(Value::Int64(100)),
                        )),
                        RestrictedOp::And,
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("user_id".to_string()),
                            RestrictedOp::Lt,
                            Operand::Value(Value::Int64(200)),
                        )),
                    )),
                    RestrictedOp::Or,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::Eq,
                        Operand::Value(Value::Int64(300)),
                    )),
                )],
                vec!["user_id"],
            ),
        ];
        check_partition_expressions(cases);
    }

    #[test]
    fn test_inlist_expressions() {
        let cases = vec![
            FilterTestCase::new(
                "simple_inlist",
                col("user_id").in_list(vec![lit(100i64), lit(200i64), lit(300i64)], false),
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("user_id".to_string()),
                            RestrictedOp::Eq,
                            Operand::Value(Value::Int64(100)),
                        )),
                        RestrictedOp::Or,
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("user_id".to_string()),
                            RestrictedOp::Eq,
                            Operand::Value(Value::Int64(200)),
                        )),
                    )),
                    RestrictedOp::Or,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::Eq,
                        Operand::Value(Value::Int64(300)),
                    )),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "negated_inlist",
                col("user_id").in_list(vec![lit(100i64), lit(200i64)], true),
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::NotEq,
                        Operand::Value(Value::Int64(100)),
                    )),
                    RestrictedOp::And,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::NotEq,
                        Operand::Value(Value::Int64(200)),
                    )),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "inlist_with_alias",
                col("user_id")
                    .alias("uid")
                    .in_list(vec![lit(100i64), lit(200i64)], false),
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::Eq,
                        Operand::Value(Value::Int64(100)),
                    )),
                    RestrictedOp::Or,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::Eq,
                        Operand::Value(Value::Int64(200)),
                    )),
                )],
                vec!["user_id"],
            ),
        ];
        check_partition_expressions(cases);
    }

    #[test]
    fn test_between_expressions() {
        let cases = vec![
            FilterTestCase::new(
                "simple_between",
                col("user_id").between(lit(100i64), lit(200i64)),
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::GtEq,
                        Operand::Value(Value::Int64(100)),
                    )),
                    RestrictedOp::And,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::LtEq,
                        Operand::Value(Value::Int64(200)),
                    )),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "negated_between",
                Expr::Between(datafusion_expr::Between {
                    expr: Box::new(col("user_id")),
                    negated: true,
                    low: Box::new(lit(100i64)),
                    high: Box::new(lit(200i64)),
                }),
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::Lt,
                        Operand::Value(Value::Int64(100)),
                    )),
                    RestrictedOp::Or,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::Gt,
                        Operand::Value(Value::Int64(200)),
                    )),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "between_with_alias",
                col("user_id")
                    .alias("uid")
                    .between(lit(100i64), lit(200i64)),
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::GtEq,
                        Operand::Value(Value::Int64(100)),
                    )),
                    RestrictedOp::And,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::LtEq,
                        Operand::Value(Value::Int64(200)),
                    )),
                )],
                vec!["user_id"],
            ),
        ];
        check_partition_expressions(cases);
    }

    #[test]
    fn test_null_expressions() {
        let cases = vec![
            FilterTestCase::new(
                "is_null",
                col("user_id").is_null(),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::Eq,
                    Operand::Value(Value::Null),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "is_not_null",
                col("user_id").is_not_null(),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::NotEq,
                    Operand::Value(Value::Null),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "null_with_alias",
                col("user_id").alias("uid").is_null(),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::Eq,
                    Operand::Value(Value::Null),
                )],
                vec!["user_id"],
            ),
        ];
        check_partition_expressions(cases);
    }

    #[test]
    fn test_cast_expressions() {
        let cases = vec![
            FilterTestCase::new(
                "column_cast_requires_type_proof",
                Expr::Cast(datafusion_expr::Cast::new(
                    Box::new(col("user_id")),
                    DataType::Int64,
                ))
                .eq(lit(100i64)),
                vec![],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "cast_with_alias_requires_type_proof",
                Expr::Cast(datafusion_expr::Cast::new(
                    Box::new(col("user_id").alias("uid")),
                    DataType::Int64,
                ))
                .eq(lit(100i64)),
                vec![],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "unsafe_cast",
                Expr::Cast(datafusion_expr::Cast::new(
                    Box::new(col("user_id")),
                    DataType::List(std::sync::Arc::new(
                        datafusion::arrow::datatypes::Field::new("item", DataType::Int32, true),
                    )),
                ))
                .eq(lit(100i64)),
                vec![],
                vec!["user_id"],
            ),
        ];
        check_partition_expressions(cases);
    }

    #[test]
    fn test_not_expressions() {
        let cases = vec![
            FilterTestCase::new(
                "not_equality",
                Expr::Not(Box::new(col("user_id").eq(lit(100i64)))),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::NotEq,
                    Operand::Value(Value::Int64(100)),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "not_comparison",
                Expr::Not(Box::new(col("user_id").lt(lit(100i64)))),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::GtEq,
                    Operand::Value(Value::Int64(100)),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "not_is_null",
                Expr::Not(Box::new(col("user_id").is_null())),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::NotEq,
                    Operand::Value(Value::Null),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "not_with_alias",
                Expr::Not(Box::new(col("user_id").alias("uid").eq(lit(100i64)))),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::NotEq,
                    Operand::Value(Value::Int64(100)),
                )],
                vec!["user_id"],
            ),
        ];
        check_partition_expressions(cases);
    }

    #[test]
    fn test_edge_cases() {
        let cases = vec![
            FilterTestCase::new(
                "qualified_column_name",
                {
                    let qualified_col = Expr::Column(Column::new(Some("test"), "user_id"));
                    qualified_col.eq(lit(100i64))
                },
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::Eq,
                    Operand::Value(Value::Int64(100)),
                )],
                vec!["user_id"],
            ),
            FilterTestCase::new(
                "comprehensive_combinations",
                {
                    let in_expr = col("user_id")
                        .alias("uid")
                        .in_list(vec![lit(100i64), lit(200i64)], false);
                    let between_expr = col("user_id").between(lit(300i64), lit(400i64));
                    in_expr.or(between_expr)
                },
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("user_id".to_string()),
                            RestrictedOp::Eq,
                            Operand::Value(Value::Int64(100)),
                        )),
                        RestrictedOp::Or,
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("user_id".to_string()),
                            RestrictedOp::Eq,
                            Operand::Value(Value::Int64(200)),
                        )),
                    )),
                    RestrictedOp::Or,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("user_id".to_string()),
                            RestrictedOp::GtEq,
                            Operand::Value(Value::Int64(300)),
                        )),
                        RestrictedOp::And,
                        Operand::Expr(PartitionExpr::new(
                            Operand::Column("user_id".to_string()),
                            RestrictedOp::LtEq,
                            Operand::Value(Value::Int64(400)),
                        )),
                    )),
                )],
                vec!["user_id"],
            ),
        ];
        check_partition_expressions(cases);
    }

    #[test]
    fn test_mixed_partition_non_partition_expressions() {
        let cases = vec![
            // Mixed AND expression - should extract only partition part
            FilterTestCase::new(
                "mixed_and_expression",
                col("user_id")
                    .eq(lit(100i64))
                    .and(col("value").gt(lit(50i64))),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::Eq,
                    Operand::Value(Value::Int64(100)),
                )],
                vec!["user_id"],
            ),
            // Mixed OR expression - should be dropped entirely
            FilterTestCase::new(
                "mixed_or_expression",
                col("user_id")
                    .between(lit(1i64), lit(10i64))
                    .or(col("value").gt(lit(50i64))),
                vec![], // Empty result - expression should be dropped
                vec!["user_id"],
            ),
            // Complex mixed AND expression with multiple parts
            FilterTestCase::new(
                "complex_mixed_and",
                col("user_id")
                    .gt_eq(lit(100i64))
                    .and(col("value").eq(lit(200i64)))
                    .and(col("timestamp").lt(lit(1000i64))),
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::GtEq,
                        Operand::Value(Value::Int64(100)),
                    )),
                    RestrictedOp::And,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("timestamp".to_string()),
                        RestrictedOp::Lt,
                        Operand::Value(Value::Int64(1000)),
                    )),
                )],
                vec!["user_id", "timestamp"], // Both partition columns
            ),
            // Pure partition expression - should be kept as-is
            FilterTestCase::new(
                "pure_partition_and",
                col("user_id")
                    .gt_eq(lit(100i64))
                    .and(col("timestamp").lt(lit(1000i64))),
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::GtEq,
                        Operand::Value(Value::Int64(100)),
                    )),
                    RestrictedOp::And,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("timestamp".to_string()),
                        RestrictedOp::Lt,
                        Operand::Value(Value::Int64(1000)),
                    )),
                )],
                vec!["user_id", "timestamp"],
            ),
            // Pure partition OR expression - should be kept as-is
            FilterTestCase::new(
                "pure_partition_or",
                col("user_id")
                    .eq(lit(100i64))
                    .or(col("user_id").eq(lit(200i64))),
                vec![PartitionExpr::new(
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::Eq,
                        Operand::Value(Value::Int64(100)),
                    )),
                    RestrictedOp::Or,
                    Operand::Expr(PartitionExpr::new(
                        Operand::Column("user_id".to_string()),
                        RestrictedOp::Eq,
                        Operand::Value(Value::Int64(200)),
                    )),
                )],
                vec!["user_id"],
            ),
            // Pure non-partition expression - should be dropped
            FilterTestCase::new(
                "pure_non_partition",
                col("value").gt_eq(lit(100i64)),
                vec![], // Empty result - no partition columns involved
                vec!["user_id"],
            ),
            // Complex nested mixed expression
            FilterTestCase::new(
                "nested_mixed_expression",
                (col("user_id")
                    .eq(lit(100i64))
                    .and(col("value").gt(lit(50i64))))
                .or(col("user_id").eq(lit(200i64))),
                vec![], // Empty result - OR with mixed sub-expression should be dropped
                vec!["user_id"],
            ),
            // AND with nested OR (mixed) - should extract partition parts only
            FilterTestCase::new(
                "and_with_nested_mixed_or",
                col("user_id")
                    .gt_eq(lit(100i64))
                    .and(col("value").eq(lit(1i64)).or(col("value").eq(lit(2i64)))),
                vec![PartitionExpr::new(
                    Operand::Column("user_id".to_string()),
                    RestrictedOp::GtEq,
                    Operand::Value(Value::Int64(100)),
                )],
                vec!["user_id"],
            ),
        ];
        check_partition_expressions(cases);
    }

    #[test]
    fn test_is_partition_predicate_checks_columns_without_inlist_expansion() {
        let columns = HashSet::from(["user_id".to_string()]);
        let large_list = (0..MAX_IN_LIST_VALUES as i64).map(lit).collect::<Vec<_>>();
        let oversized_list = (0..=MAX_IN_LIST_VALUES as i64).map(lit).collect::<Vec<_>>();

        // Non-partition column with a large IN list short-circuits immediately.
        assert!(!PredicateExtractor::is_partition_predicate(
            &col("value").in_list(large_list.clone(), false),
            &columns,
        ));
        assert!(PredicateExtractor::is_partition_predicate(
            &col("user_id").in_list(large_list.clone(), false),
            &columns,
        ));
        assert!(
            DataFusionExprConverter::convert(&col("user_id").in_list(large_list, false)).is_ok()
        );
        // Oversized IN lists exceed the pruning limit and must match `convert` rejection.
        for negated in [false, true] {
            let expr = col("user_id").in_list(oversized_list.clone(), negated);
            assert!(DataFusionExprConverter::convert(&expr).is_err());
            assert!(!PredicateExtractor::is_partition_predicate(&expr, &columns));
        }

        let unsupported_cast = Expr::Cast(datafusion_expr::Cast::new(
            Box::new(lit(1i64)),
            DataType::Decimal256(10, 2),
        ));
        let valid_cast = Expr::Cast(datafusion_expr::Cast::new(
            Box::new(lit("12")),
            DataType::Int64,
        ));
        let column_cast = Expr::Cast(datafusion_expr::Cast::new(
            Box::new(col("user_id")),
            DataType::Int64,
        ));
        let cases = [
            (col("user_id").in_list(vec![], false), false),
            (
                col("user_id").in_list(vec![lit(1i64), col("value")], false),
                false,
            ),
            (
                col("user_id").in_list(vec![lit(1i64), unsupported_cast], false),
                false,
            ),
            (col("user_id").eq(valid_cast), true),
            (column_cast.eq(lit(1i64)), false),
            (col("user_id").between(lit(1i64), lit(10i64)), true),
            (col("user_id").between(lit(1i64), col("value")), false),
            (!col("user_id").is_null(), true),
            (
                !col("user_id").in_list(vec![lit(1i64), lit(2i64)], false),
                true,
            ),
            (
                Expr::Not(Box::new(
                    col("user_id").in_list(vec![lit(1i64), lit(2i64)], false),
                )),
                false,
            ),
        ];
        for (expr, expected) in cases {
            let reference = DataFusionExprConverter::convert(&expr).is_ok_and(|converted| {
                ExpressionChecker::expr_only_involves_partition_columns(&converted, &columns)
            });
            assert_eq!(expected, reference, "reference mismatch for {expr}");
            assert_eq!(
                expected,
                PredicateExtractor::is_partition_predicate(&expr, &columns),
                "predicate mismatch for {expr}"
            );
        }
        assert!(!PredicateExtractor::is_partition_predicate(
            &col("user_id").eq(lit(1i64)),
            &HashSet::new(),
        ));
    }
}
