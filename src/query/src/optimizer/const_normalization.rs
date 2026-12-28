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

use std::sync::Arc;

use arrow_schema::{DataType, TimeUnit as ArrowTimeUnit};
use datafusion::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeRewriter};
use datafusion_common::{DFSchema, DFSchemaRef, Result, ScalarValue};
use datafusion_expr::expr::{Cast, InList, Like, TryCast};
use datafusion_expr::{Between, BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, lit};
use datafusion_expr_common::casts::try_cast_literal_to_type;
use datafusion_optimizer::analyzer::AnalyzerRule;

/// ConstNormalizationRule rewrites castable constants against their
/// non-constant comparison operand ahead of filter pushdown.
#[derive(Debug)]
pub struct ConstNormalizationRule;

impl AnalyzerRule for ConstNormalizationRule {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform(|plan| match plan {
            LogicalPlan::Filter(filter) => {
                let schema = filter.input.schema().clone();
                rewrite_plan_exprs(LogicalPlan::Filter(filter), schema)
            }
            LogicalPlan::TableScan(scan) => {
                if scan.filters.is_empty() {
                    return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
                }
                let schema = Arc::new(DFSchema::try_from_qualified_schema(
                    scan.table_name.clone(),
                    &scan.source.schema(),
                )?);
                rewrite_plan_exprs(LogicalPlan::TableScan(scan), schema)
            }
            _ => Ok(Transformed::no(plan)),
        })
        .map(|x| x.data)
    }

    fn name(&self) -> &str {
        "ConstNormalizationRule"
    }
}

fn rewrite_plan_exprs(plan: LogicalPlan, schema: DFSchemaRef) -> Result<Transformed<LogicalPlan>> {
    let mut rewriter = ConstNormalizationRewriter { schema };
    plan.map_expressions(|expr| expr.rewrite(&mut rewriter))
}

struct ConstNormalizationRewriter {
    schema: DFSchemaRef,
}

impl TreeNodeRewriter for ConstNormalizationRewriter {
    type Node = Expr;

    fn f_down(&mut self, expr: Expr) -> Result<Transformed<Expr>> {
        let recursion = if matches!(
            expr,
            Expr::Exists(_) | Expr::InSubquery(_) | Expr::ScalarSubquery(_)
        ) {
            TreeNodeRecursion::Jump
        } else {
            TreeNodeRecursion::Continue
        };

        Ok(Transformed::new(expr, false, recursion))
    }

    fn f_up(&mut self, expr: Expr) -> Result<Transformed<Expr>> {
        rewrite_expr_node(expr, &self.schema)
    }
}

fn rewrite_expr_node(expr: Expr, schema: &DFSchemaRef) -> Result<Transformed<Expr>> {
    // Borrow while checking eligibility: cloning unchanged subtrees here can overflow
    // the stack even though DataFusion protects the surrounding rewrite traversal.
    let rewritten = match &expr {
        Expr::BinaryExpr(binary) => rewrite_binary_expr(binary, schema)?,
        Expr::Between(between) => rewrite_between_expr(between, schema)?,
        Expr::InList(in_list) => rewrite_in_list_expr(in_list, schema)?,
        Expr::Like(like) => rewrite_like_expr(like, PatternMatchKind::Like, schema)?,
        Expr::SimilarTo(like) => rewrite_like_expr(like, PatternMatchKind::SimilarTo, schema)?,
        _ => None,
    };
    Ok(match rewritten {
        Some(rewritten) => Transformed::yes(rewritten),
        None => Transformed::no(expr),
    })
}

fn rewrite_between_expr(between: &Between, schema: &DFSchemaRef) -> Result<Option<Expr>> {
    let Between {
        expr,
        negated,
        low,
        high,
    } = between;
    let Some((target, constants)) =
        extract_rewrite_operands(expr, [low.as_ref(), high.as_ref()], schema)?
    else {
        return Ok(None);
    };

    if let Some(mut constants) = target.normalize_constants(&constants) {
        let high = constants
            .pop()
            .expect("between normalization expects high constant");
        let low = constants
            .pop()
            .expect("between normalization expects low constant");
        return Ok(Some(Expr::Between(Between {
            expr: Box::new(target.expr.clone()),
            negated: *negated,
            low: Box::new(lit(low)),
            high: Box::new(lit(high)),
        })));
    }

    Ok((!negated)
        .then(|| target.normalize_timestamp_between(&constants[0], &constants[1]))
        .flatten())
}

fn rewrite_in_list_expr(in_list: &InList, schema: &DFSchemaRef) -> Result<Option<Expr>> {
    let InList {
        expr,
        list,
        negated,
    } = in_list;
    let Some((target, constants)) = extract_rewrite_operands(expr, list, schema)? else {
        return Ok(None);
    };

    Ok(target.normalize_constants(&constants).map(|constants| {
        target
            .expr
            .clone()
            .in_list(constants.into_iter().map(lit).collect(), *negated)
    }))
}

fn rewrite_like_expr(
    like: &Like,
    kind: PatternMatchKind,
    schema: &DFSchemaRef,
) -> Result<Option<Expr>> {
    let Like {
        negated,
        expr,
        pattern,
        escape_char,
        case_insensitive,
    } = like;
    let Some((target, constants)) = extract_rewrite_operands(expr, [pattern.as_ref()], schema)?
    else {
        return Ok(None);
    };
    let Some(mut constants) = target.normalize_pattern_constants(&constants) else {
        return Ok(None);
    };

    let pattern = lit(constants
        .pop()
        .expect("pattern normalization expects one constant"));
    let like = Like::new(
        *negated,
        Box::new(target.expr.clone()),
        Box::new(pattern),
        *escape_char,
        *case_insensitive,
    );
    let rewritten = match kind {
        PatternMatchKind::Like => Expr::Like(like),
        PatternMatchKind::SimilarTo => Expr::SimilarTo(like),
    };
    Ok(Some(rewritten))
}

fn rewrite_binary_expr(binary: &BinaryExpr, schema: &DFSchemaRef) -> Result<Option<Expr>> {
    if let Some(expr) = rewrite_dictionary_string_regex(binary, schema)? {
        return Ok(Some(expr));
    }

    if !binary.op.supports_propagation() {
        return Ok(None);
    }

    let BinaryExpr { left, op, right } = binary;
    if let Some(expr) = rewrite_binary_side(left, *op, right, schema)? {
        return Ok(Some(expr));
    }

    let Some(swapped_op) = op.swap() else {
        return Ok(None);
    };

    rewrite_binary_side(right, swapped_op, left, schema)
}

/// Removes the string coercion/schema-reconciliation cast present before physical regex planning.
///
/// Keeping the dictionary input lets DataFusion's physical regex kernel evaluate scalar patterns
/// against dictionary values instead of materializing the string column first.
fn rewrite_dictionary_string_regex(
    binary: &BinaryExpr,
    schema: &DFSchemaRef,
) -> Result<Option<Expr>> {
    let BinaryExpr { left, op, right } = binary;
    if !matches!(
        op,
        Operator::RegexMatch
            | Operator::RegexIMatch
            | Operator::RegexNotMatch
            | Operator::RegexNotIMatch
    ) || !matches!(right.as_literal(), Some(ScalarValue::Utf8(Some(_))))
    {
        return Ok(None);
    }

    let Some((CastInputKind::Cast, source, DataType::Utf8)) = extract_cast_input(left) else {
        return Ok(None);
    };
    if !matches!(source, Expr::Column(_))
        || !matches!(
            source.get_type(schema)?,
            DataType::Dictionary(key_type, value_type)
                if key_type.as_ref() == &DataType::UInt32 && value_type.as_ref() == &DataType::Utf8
        )
    {
        return Ok(None);
    }

    Ok(Some(Expr::BinaryExpr(BinaryExpr {
        left: Box::new(source.clone()),
        op: *op,
        right: right.clone(),
    })))
}

fn rewrite_binary_side(
    target_expr: &Expr,
    op: Operator,
    constant_expr: &Expr,
    schema: &DFSchemaRef,
) -> Result<Option<Expr>> {
    let Some((target, constants)) = extract_rewrite_operands(target_expr, [constant_expr], schema)?
    else {
        return Ok(None);
    };

    if let Some(mut constants) = target.normalize_constants(&constants) {
        let constant = constants
            .pop()
            .expect("binary normalization expects one constant");
        return Ok(Some(Expr::BinaryExpr(BinaryExpr {
            left: Box::new(target.expr.clone()),
            op,
            right: Box::new(lit(constant)),
        })));
    }

    Ok(target.normalize_timestamp_binary(op, &constants[0]))
}

fn extract_rewrite_operands<'a, 'b>(
    target_expr: &'a Expr,
    constant_exprs: impl IntoIterator<Item = &'b Expr>,
    schema: &DFSchemaRef,
) -> Result<Option<(NormalizationTarget<'a>, Vec<ScalarValue>)>> {
    let Some(target) = extract_normalization_target(target_expr, schema)? else {
        return Ok(None);
    };

    extract_constant_scalars(constant_exprs)
        .map(|constants| constants.map(|constants| (target, constants)))
}

#[derive(Clone)]
struct NormalizationTarget<'a> {
    expr: &'a Expr,
    data_type: DataType,
    kind: NormalizationKind,
}

#[derive(Clone)]
enum NormalizationKind {
    /// The cast preserves every source value exactly, so literals can be cast directly.
    Lossless,
    /// The cast drops timestamp precision and must widen predicate bounds to preserve semantics.
    TimestampDowncast {
        source_unit: ArrowTimeUnit,
        target_unit: ArrowTimeUnit,
        timezone: Option<Arc<str>>,
    },
}

impl NormalizationTarget<'_> {
    /// Normalizes constants for rewrites that can preserve the original predicate with a direct
    /// literal cast. Timestamp precision-changing casts are handled by timestamp-specific helpers.
    fn normalize_constants(&self, constants: &[ScalarValue]) -> Option<Vec<ScalarValue>> {
        constants
            .iter()
            .map(|constant| self.normalize_constant(constant))
            .collect()
    }

    fn normalize_constant(&self, constant: &ScalarValue) -> Option<ScalarValue> {
        match self.kind {
            NormalizationKind::TimestampDowncast { .. } => None,
            NormalizationKind::Lossless => try_cast_literal_to_type(constant, &self.data_type),
        }
    }

    /// Normalizes a pattern without wrapping it in the column's dictionary type.
    ///
    /// DataFusion's LIKE coercion keeps a Utf8 dictionary column as is and casts the pattern to
    /// Utf8; a dictionary-typed pattern is not a valid physical LIKE pattern, and a scan may
    /// publish that column as plain Utf8.
    fn normalize_pattern_constants(&self, constants: &[ScalarValue]) -> Option<Vec<ScalarValue>> {
        let pattern_type = match &self.data_type {
            DataType::Dictionary(_, value_type) => value_type.as_ref(),
            data_type => data_type,
        };

        constants
            .iter()
            .map(|constant| match self.kind {
                NormalizationKind::TimestampDowncast { .. } => None,
                NormalizationKind::Lossless => try_cast_literal_to_type(constant, pattern_type),
            })
            .collect()
    }

    /// Rewrites predicates over timestamp downcasts into source-side half-open bounds.
    fn normalize_timestamp_binary(&self, op: Operator, constant: &ScalarValue) -> Option<Expr> {
        let NormalizationKind::TimestampDowncast {
            source_unit,
            target_unit,
            timezone,
        } = &self.kind
        else {
            return None;
        };

        let constant = constant
            .cast_to(&DataType::Timestamp(*target_unit, timezone.clone()))
            .ok()?;
        let value = timestamp_scalar_value(&constant)?;
        let bound = match op {
            Operator::GtEq => lower_bound_for_ge(value, *source_unit, *target_unit)?,
            Operator::Gt => lower_bound_for_ge(value.checked_add(1)?, *source_unit, *target_unit)?,
            Operator::Lt => lower_bound_for_ge(value, *source_unit, *target_unit)?,
            Operator::LtEq => {
                lower_bound_for_ge(value.checked_add(1)?, *source_unit, *target_unit)?
            }
            _ => return None,
        };

        let normalized_op = match op {
            Operator::GtEq | Operator::Gt => Operator::GtEq,
            Operator::Lt | Operator::LtEq => Operator::Lt,
            _ => return None,
        };

        Some(match normalized_op {
            Operator::GtEq => self.expr.clone().gt_eq(lit(timestamp_scalar(
                *source_unit,
                timezone.clone(),
                bound,
            ))),
            Operator::Lt => {
                self.expr
                    .clone()
                    .lt(lit(timestamp_scalar(*source_unit, timezone.clone(), bound)))
            }
            _ => unreachable!("timestamp normalization only rewrites to >= or <"),
        })
    }

    /// Rewrites `BETWEEN` over timestamp downcasts into an inclusive lower bound and exclusive
    /// upper bound over the source timestamp unit.
    fn normalize_timestamp_between(&self, low: &ScalarValue, high: &ScalarValue) -> Option<Expr> {
        let NormalizationKind::TimestampDowncast {
            source_unit,
            target_unit,
            timezone,
        } = &self.kind
        else {
            return None;
        };

        let target_type = DataType::Timestamp(*target_unit, timezone.clone());
        let low = low.cast_to(&target_type).ok()?;
        let high = high.cast_to(&target_type).ok()?;
        let low = timestamp_scalar_value(&low)?;
        let high = timestamp_scalar_value(&high)?;

        let lower = lower_bound_for_ge(low, *source_unit, *target_unit)?;
        let upper = lower_bound_for_ge(high.checked_add(1)?, *source_unit, *target_unit)?;

        Some(
            self.expr
                .clone()
                .gt_eq(lit(timestamp_scalar(*source_unit, timezone.clone(), lower)))
                .and(self.expr.clone().lt(lit(timestamp_scalar(
                    *source_unit,
                    timezone.clone(),
                    upper,
                )))),
        )
    }
}

/// Returns the non-constant side we should normalize against.
///
/// Plain expressions normalize literals to their own type. Cast expressions only participate when
/// the cast is lossless or when timestamp downcasts can be rewritten as wider source-side bounds.
fn extract_normalization_target<'a>(
    expr: &'a Expr,
    schema: &DFSchemaRef,
) -> Result<Option<NormalizationTarget<'a>>> {
    if extract_constant_scalar(expr)?.is_some() {
        return Ok(None);
    }

    let Some((_, source_expr, target_type)) = extract_cast_input(expr) else {
        return Ok(Some(NormalizationTarget {
            expr,
            data_type: expr.get_type(schema)?,
            kind: NormalizationKind::Lossless,
        }));
    };

    let data_type = source_expr.get_type(schema)?;
    let Some(kind) = classify_normalization_kind(&data_type, target_type) else {
        return Ok(None);
    };

    Ok(Some(NormalizationTarget {
        expr: source_expr,
        data_type,
        kind,
    }))
}

fn classify_normalization_kind(
    source_type: &DataType,
    target_type: &DataType,
) -> Option<NormalizationKind> {
    // Timestamp casts that change precision need boundary-aware rewrites. A finer target literal
    // may not map exactly back to the coarser source unit, so the generic lossless path is only
    // safe for timestamp casts that keep the same unit.
    if is_lossless_cast(source_type, target_type) {
        return Some(NormalizationKind::Lossless);
    }

    match (source_type, target_type) {
        (
            DataType::Timestamp(source_unit, source_tz),
            DataType::Timestamp(target_unit, target_tz),
        ) if source_tz == target_tz
            && time_unit_rank(*source_unit) > time_unit_rank(*target_unit) =>
        {
            Some(NormalizationKind::TimestampDowncast {
                source_unit: *source_unit,
                target_unit: *target_unit,
                timezone: source_tz.clone(),
            })
        }
        _ => None,
    }
}

/// Returns whether every value of `source_type` is representable in `target_type`.
fn is_lossless_cast(source_type: &DataType, target_type: &DataType) -> bool {
    match (source_type, target_type) {
        (DataType::Int8, DataType::Int16 | DataType::Int32 | DataType::Int64)
        | (DataType::Int16, DataType::Int32 | DataType::Int64)
        | (DataType::Int32, DataType::Int64)
        | (DataType::UInt8, DataType::UInt16 | DataType::UInt32 | DataType::UInt64)
        | (DataType::UInt8, DataType::Int16 | DataType::Int32 | DataType::Int64)
        | (DataType::UInt16, DataType::UInt32 | DataType::UInt64)
        | (DataType::UInt16, DataType::Int32 | DataType::Int64)
        | (DataType::UInt32, DataType::UInt64 | DataType::Int64)
        | (DataType::Utf8, DataType::Utf8View | DataType::LargeUtf8) => true,
        (
            DataType::Timestamp(source_unit, source_tz),
            DataType::Timestamp(target_unit, target_tz),
        ) => source_tz == target_tz && source_unit == target_unit,
        _ => false,
    }
}

#[derive(Clone, Copy)]
enum PatternMatchKind {
    Like,
    SimilarTo,
}

fn extract_constant_scalars<'a>(
    exprs: impl IntoIterator<Item = &'a Expr>,
) -> Result<Option<Vec<ScalarValue>>> {
    let exprs = exprs.into_iter();
    let mut values = Vec::with_capacity(exprs.size_hint().0);
    for expr in exprs {
        let Some(value) = extract_constant_scalar(expr)? else {
            return Ok(None);
        };
        values.push(value);
    }

    Ok(Some(values))
}

/// Extracts a literal scalar from an expression, folding constant `CAST` and `TRY_CAST` nodes.
fn extract_constant_scalar(expr: &Expr) -> Result<Option<ScalarValue>> {
    if let Some(value) = expr.as_literal() {
        return Ok(Some(value.clone()));
    }

    let Some((kind, expr, data_type)) = extract_cast_input(expr) else {
        return Ok(None);
    };

    match kind {
        CastInputKind::Cast => extract_constant_scalar(expr)?
            .map(|value| value.cast_to(data_type))
            .transpose(),
        CastInputKind::TryCast => {
            Ok(extract_constant_scalar(expr)?.and_then(|value| value.cast_to(data_type).ok()))
        }
    }
}

#[derive(Clone, Copy)]
enum CastInputKind {
    Cast,
    TryCast,
}

/// Returns the input expression and target type for `CAST` and `TRY_CAST` expressions.
fn extract_cast_input(expr: &Expr) -> Option<(CastInputKind, &Expr, &DataType)> {
    match expr {
        Expr::Cast(Cast { expr, field }) => {
            Some((CastInputKind::Cast, expr.as_ref(), field.data_type()))
        }
        Expr::TryCast(TryCast { expr, field }) => {
            Some((CastInputKind::TryCast, expr.as_ref(), field.data_type()))
        }
        _ => None,
    }
}

fn time_unit_rank(unit: ArrowTimeUnit) -> usize {
    match unit {
        ArrowTimeUnit::Second => 0,
        ArrowTimeUnit::Millisecond => 1,
        ArrowTimeUnit::Microsecond => 2,
        ArrowTimeUnit::Nanosecond => 3,
    }
}

fn time_unit_scale(unit: ArrowTimeUnit) -> i64 {
    match unit {
        ArrowTimeUnit::Second => 1,
        ArrowTimeUnit::Millisecond => 1_000,
        ArrowTimeUnit::Microsecond => 1_000_000,
        ArrowTimeUnit::Nanosecond => 1_000_000_000,
    }
}

/// Returns the number of source-unit ticks in one target-unit tick for finer-to-coarser casts.
fn finer_to_coarser_ratio(source_unit: ArrowTimeUnit, target_unit: ArrowTimeUnit) -> Option<i64> {
    let source_scale = time_unit_scale(source_unit);
    let target_scale = time_unit_scale(target_unit);
    (source_scale >= target_scale).then_some(source_scale / target_scale)
}

/// Returns the smallest source-unit timestamp whose downcast is greater than or equal to
/// `target_value`.
///
/// DataFusion timestamp downcasts truncate toward zero. For non-positive buckets that means the
/// bucket starts before `target_value * ratio`, so `<= x` can be rewritten as `< lower_bound(x+1)`
/// without dropping rows near zero or across negative boundaries.
fn lower_bound_for_ge(
    target_value: i64,
    source_unit: ArrowTimeUnit,
    target_unit: ArrowTimeUnit,
) -> Option<i64> {
    let ratio = finer_to_coarser_ratio(source_unit, target_unit)?;
    let base = target_value.checked_mul(ratio)?;
    if target_value <= 0 {
        base.checked_sub(ratio - 1)
    } else {
        Some(base)
    }
}

fn timestamp_scalar_value(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::TimestampSecond(Some(value), _)
        | ScalarValue::TimestampMillisecond(Some(value), _)
        | ScalarValue::TimestampMicrosecond(Some(value), _)
        | ScalarValue::TimestampNanosecond(Some(value), _) => Some(*value),
        _ => None,
    }
}

fn timestamp_scalar(unit: ArrowTimeUnit, timezone: Option<Arc<str>>, value: i64) -> ScalarValue {
    match unit {
        ArrowTimeUnit::Second => ScalarValue::TimestampSecond(Some(value), timezone),
        ArrowTimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(value), timezone),
        ArrowTimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(value), timezone),
        ArrowTimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(value), timezone),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{AsArray, BooleanArray, DictionaryArray, StringArray, UInt32Array};
    use arrow_schema::{DataType, TimeUnit as ArrowTimeUnit};
    use async_trait::async_trait;
    use common_time::Timestamp;
    use common_time::range::TimestampRange;
    use common_time::timestamp::TimeUnit;
    use datafusion::catalog::Session;
    use datafusion::config::ConfigOptions;
    use datafusion::datasource::{MemTable, TableProvider, provider_as_source};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::execution::context::SessionContext;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::{ExecutionPlan, collect};
    use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
    use datafusion_common::arrow::datatypes::Field;
    use datafusion_common::{DFSchema, ScalarValue, ToDFSchema};
    use datafusion_expr::expr::{Between, BinaryExpr, Like};
    use datafusion_expr::expr_fn::{cast, col, try_cast};
    use datafusion_expr::expr_rewriter::unnormalize_col;
    use datafusion_expr::{
        Expr, LogicalPlan, LogicalPlanBuilder, Operator, TableProviderFilterPushDown, TableScan,
        TableSource, TableType, lit,
    };
    use datafusion_optimizer::analyzer::AnalyzerRule;
    use datafusion_optimizer::optimizer::{Optimizer, OptimizerContext};
    use datafusion_optimizer::push_down_filter::PushDownFilter;
    use datafusion_optimizer::simplify_expressions::SimplifyExpressions;
    use table::predicate::{Predicate, build_time_range_predicate};

    use super::{
        ConstNormalizationRule, PatternMatchKind, lower_bound_for_ge,
        rewrite_dictionary_string_regex, try_cast_literal_to_type,
    };

    #[test]
    fn test_normalize_deep_predicate() {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let mut predicate = col("t.v").eq(lit(0_i64));
                for value in 1..1024_i64 {
                    predicate = predicate.or(col("t.v").eq(lit(value)));
                }
                let schema = test_schema(vec![Field::new("v", DataType::Int32, false)]);
                // Construct the filter directly to isolate this rule from other planner passes.
                let plan = analyze_plan(LogicalPlan::Filter(
                    datafusion_expr::Filter::try_new(predicate, Arc::new(build_scan_plan(schema)))
                        .unwrap(),
                ));
                let LogicalPlan::Filter(filter) = plan else {
                    panic!("expected filter");
                };
                // Inspect and consume the chain without recursive formatting or equality.
                let mut predicate = filter.predicate;
                for value in (1..1024_i32).rev() {
                    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = predicate else {
                        panic!("expected binary predicate");
                    };
                    assert_eq!(op, Operator::Or);
                    assert_eq!(*right, col("t.v").eq(lit(value)));
                    predicate = *left;
                }
                assert_eq!(predicate, col("t.v").eq(lit(0_i32)));
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn test_normalize_direct_integer_cast_comparison() {
        assert_filter_plan(
            vec![Field::new("v", DataType::Int32, false)],
            cast(col("v"), DataType::Int64).gt_eq(lit(42_i64)),
            "Filter: t.v >= Int32(42)\n  TableScan: t",
        );
    }

    #[test]
    fn test_normalize_non_column_operand() {
        assert_filter_plan(
            vec![Field::new("v", DataType::Int32, false)],
            cast(col("v") + lit(1_i32), DataType::Int64).gt_eq(lit(42_i64)),
            "Filter: t.v + Int32(1) >= Int32(42)\n  TableScan: t",
        );
    }

    #[test]
    fn test_normalize_swapped_binary_comparison() {
        assert_filter_plan(
            vec![Field::new("v", DataType::Int16, false)],
            lit(42_i64).lt_eq(cast(col("v"), DataType::Int64)),
            "Filter: t.v >= Int16(42)\n  TableScan: t",
        );
    }

    #[test]
    fn test_normalize_try_cast_target() {
        assert_filter_plan(
            vec![Field::new("v", DataType::Int16, false)],
            try_cast(col("v"), DataType::Int64).gt_eq(lit(42_i64)),
            "Filter: t.v >= Int16(42)\n  TableScan: t",
        );
    }

    #[test]
    fn test_normalize_casted_constants() {
        let fields = vec![Field::new("v", DataType::Int16, false)];
        let cases = [
            (
                col("v").gt_eq(cast(lit(42_i8), DataType::Int64)),
                "Filter: t.v >= Int16(42)\n  TableScan: t",
            ),
            (
                col("v").in_list(
                    vec![
                        cast(lit(1_i8), DataType::Int64),
                        try_cast(lit(2_i8), DataType::Int64),
                    ],
                    false,
                ),
                "Filter: t.v IN ([Int16(1), Int16(2)])\n  TableScan: t",
            ),
        ];

        for (predicate, expected) in cases {
            assert_filter_plan(fields.clone(), predicate, expected);
        }
    }

    #[test]
    fn test_normalize_plain_integer_literals() {
        let fields = vec![Field::new("v", DataType::Int16, false)];
        let cases = [
            (
                col("v").gt_eq(lit(42_i64)),
                "Filter: t.v >= Int16(42)\n  TableScan: t",
            ),
            (
                col("v").in_list(vec![lit(1_i64), lit(2_i64)], false),
                "Filter: t.v IN ([Int16(1), Int16(2)])\n  TableScan: t",
            ),
            (
                col("v").between(lit(3_i64), lit(5_i64)),
                "Filter: t.v BETWEEN Int16(3) AND Int16(5)\n  TableScan: t",
            ),
        ];

        for (predicate, expected) in cases {
            assert_filter_plan(fields.clone(), predicate, expected);
        }
    }

    #[test]
    fn test_normalize_unsigned_to_signed_literals() {
        let cases = [
            (
                vec![Field::new("v", DataType::UInt8, false)],
                cast(col("v"), DataType::Int16).lt_eq(lit(255_i16)),
                "Filter: t.v <= UInt8(255)\n  TableScan: t",
            ),
            (
                vec![Field::new("v", DataType::UInt16, false)],
                cast(col("v"), DataType::Int32).gt_eq(lit(42_i32)),
                "Filter: t.v >= UInt16(42)\n  TableScan: t",
            ),
            (
                vec![Field::new("v", DataType::UInt32, false)],
                cast(col("v"), DataType::Int64).between(lit(3_i64), lit(5_i64)),
                "Filter: t.v BETWEEN UInt32(3) AND UInt32(5)\n  TableScan: t",
            ),
        ];

        for (fields, predicate, expected) in cases {
            assert_filter_plan(fields, predicate, expected);
        }
    }

    #[test]
    fn test_normalize_in_list_and_between() {
        let fields = vec![Field::new("v", DataType::Int16, false)];
        let cases = [
            (
                cast(col("v"), DataType::Int64).in_list(vec![lit(1_i64), lit(2_i64)], false),
                "Filter: t.v IN ([Int16(1), Int16(2)])\n  TableScan: t",
            ),
            (
                cast(col("v"), DataType::Int64).between(lit(3_i64), lit(5_i64)),
                "Filter: t.v BETWEEN Int16(3) AND Int16(5)\n  TableScan: t",
            ),
        ];

        for (predicate, expected) in cases {
            assert_filter_plan(fields.clone(), predicate, expected);
        }
    }

    #[test]
    fn test_keep_non_lossless_literal_unchanged() {
        assert_filter_plan(
            vec![Field::new("v", DataType::Int16, false)],
            col("v").gt_eq(lit(100_000_i64)),
            "Filter: t.v >= Int64(100000)\n  TableScan: t",
        );
    }

    #[test]
    fn test_normalize_scan_filters() {
        let scan = build_scan_plan(test_schema(vec![Field::new("v", DataType::Int16, false)]));
        let LogicalPlan::TableScan(scan) = scan else {
            panic!("expected table scan");
        };
        let plan = LogicalPlan::TableScan(TableScan {
            filters: vec![cast(col("v"), DataType::Int64).gt_eq(lit(42_i64))],
            ..scan
        });

        let analyzed = analyze_plan(plan);

        assert_eq!(
            vec![col("v").gt_eq(lit(42_i16))],
            extract_scan_filters(&analyzed)
        );
    }

    #[test]
    fn test_normalize_negated_between() {
        assert_filter_plan(
            vec![Field::new("v", DataType::Int16, false)],
            Expr::Between(Between {
                expr: Box::new(cast(col("v"), DataType::Int64)),
                negated: true,
                low: Box::new(lit(3_i64)),
                high: Box::new(lit(5_i64)),
            }),
            "Filter: t.v NOT BETWEEN Int16(3) AND Int16(5)\n  TableScan: t",
        );
    }

    #[test]
    fn test_normalize_like_literal() {
        assert_pattern_match_plan(
            PatternMatchKind::Like,
            ScalarValue::LargeUtf8(Some("api%".to_string())),
            "Filter: t.s LIKE Utf8(\"api%\")\n  TableScan: t",
        );
    }

    #[test]
    fn test_normalize_similar_to_literal() {
        assert_pattern_match_plan(
            PatternMatchKind::SimilarTo,
            ScalarValue::LargeUtf8(Some("api.*".to_string())),
            "Filter: t.s SIMILAR TO Utf8(\"api.*\")\n  TableScan: t",
        );
    }

    #[tokio::test]
    async fn test_dictionary_regex_filter_keeps_dictionary_input() {
        let dictionary_type =
            DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8));
        let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "host",
            dictionary_type.clone(),
            true,
        )]));
        let host = DictionaryArray::new(
            UInt32Array::from(vec![Some(0), Some(1), Some(2), None, Some(3)]),
            Arc::new(StringArray::from(vec![
                Some("api"),
                Some("API"),
                Some("db"),
                None,
            ])),
        );
        let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(host)],
        )
        .unwrap();

        for (op, expected_rows) in [
            (Operator::RegexMatch, 1),
            (Operator::RegexIMatch, 2),
            (Operator::RegexNotMatch, 2),
            (Operator::RegexNotIMatch, 1),
        ] {
            let table = MemTable::try_new(schema.clone(), vec![vec![batch.clone()]]).unwrap();
            let predicate = Expr::BinaryExpr(BinaryExpr {
                // This string coercion/schema-reconciliation cast is present before physical
                // regex planning and would bypass DataFusion's dictionary-aware scalar regex
                // kernel.
                left: Box::new(cast(col("host"), DataType::Utf8)),
                op,
                right: Box::new(lit("^api$")),
            });
            let plan = LogicalPlanBuilder::scan("t", provider_as_source(Arc::new(table)), None)
                .unwrap()
                .filter(predicate)
                .unwrap()
                .build()
                .unwrap();
            let analyzed = analyze_plan(plan);

            let LogicalPlan::Filter(filter) = &analyzed else {
                panic!("expected filter plan");
            };
            let Expr::BinaryExpr(BinaryExpr { left, .. }) = &filter.predicate else {
                panic!("expected regex binary predicate");
            };
            assert!(matches!(left.as_ref(), Expr::Column(_)));

            let session_state = SessionStateBuilder::new().with_default_features().build();
            let physical_plan = DefaultPhysicalPlanner::default()
                .create_physical_plan(&analyzed, &session_state)
                .await
                .unwrap();
            let filter = physical_plan
                .downcast_ref::<FilterExec>()
                .expect("regex residual must remain a FilterExec");
            assert!(matches!(
                filter.schema().field(0).data_type(),
                DataType::Dictionary(_, value_type) if value_type.as_ref() == &DataType::Utf8
            ));
            assert!(!format!("{:?}", filter.predicate()).contains("Cast"));

            let batches = collect(physical_plan, SessionContext::new().task_ctx())
                .await
                .unwrap();
            assert_eq!(
                expected_rows,
                batches.iter().map(|batch| batch.num_rows()).sum::<usize>()
            );
        }
    }

    #[test]
    fn test_dictionary_regex_rewrite_requires_scalar_utf8_pattern() {
        assert_filter_left_is_cast(
            vec![
                Field::new(
                    "host",
                    DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
                    true,
                ),
                Field::new("pattern", DataType::Utf8, true),
            ],
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(cast(col("host"), DataType::Utf8)),
                op: Operator::RegexMatch,
                right: Box::new(col("pattern")),
            }),
        );
    }

    #[test]
    fn test_dictionary_regex_rewrite_excludes_non_regex_and_non_utf8_dictionary() {
        assert_filter_left_is_cast(
            vec![Field::new(
                "host",
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
                true,
            )],
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(cast(col("host"), DataType::Utf8)),
                op: Operator::Eq,
                right: Box::new(lit("api")),
            }),
        );
        assert_filter_left_is_cast(
            vec![Field::new(
                "host",
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::LargeUtf8)),
                true,
            )],
            Expr::BinaryExpr(BinaryExpr {
                left: Box::new(cast(col("host"), DataType::Utf8)),
                op: Operator::RegexMatch,
                right: Box::new(lit("^api$")),
            }),
        );
    }

    #[test]
    fn test_dictionary_regex_rewrite_requires_exact_contract() {
        let dictionary_utf8 = || {
            vec![Field::new(
                "host",
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
                true,
            )]
        };

        for op in [
            Operator::RegexMatch,
            Operator::RegexIMatch,
            Operator::RegexNotMatch,
            Operator::RegexNotIMatch,
        ] {
            let rewritten = rewrite_dictionary_regex(
                dictionary_utf8(),
                cast(col("host"), DataType::Utf8),
                lit("^api$"),
                op,
            );
            assert!(matches!(
                rewritten,
                Some(Expr::BinaryExpr(BinaryExpr { left, .. })) if matches!(left.as_ref(), Expr::Column(_))
            ));
        }

        for left in [
            try_cast(col("host"), DataType::Utf8),
            cast(cast(col("host"), DataType::Utf8), DataType::Utf8),
        ] {
            assert!(
                rewrite_dictionary_regex(
                    dictionary_utf8(),
                    left,
                    lit("^api$"),
                    Operator::RegexMatch,
                )
                .is_none()
            );
        }
        assert!(
            rewrite_dictionary_regex(
                dictionary_utf8(),
                cast(col("host"), DataType::Utf8),
                lit(ScalarValue::Utf8(None)),
                Operator::RegexMatch,
            )
            .is_none()
        );
        assert!(
            rewrite_dictionary_regex(
                vec![Field::new(
                    "host",
                    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                    true,
                )],
                cast(col("host"), DataType::Utf8),
                lit("^api$"),
                Operator::RegexMatch,
            )
            .is_none()
        );
    }

    #[test]
    fn test_dictionary_like_pattern_stays_utf8_for_utf8_scan() {
        let dictionary_type =
            DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8));
        let logical_fields = vec![Field::new("host", dictionary_type, true)];
        let scan_schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "host",
            DataType::Utf8,
            true,
        )]));
        let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
            scan_schema.clone(),
            vec![Arc::new(StringArray::from(vec![
                Some("grid-1"),
                Some("grid-2"),
                Some("api-1"),
                None,
            ]))],
        )
        .unwrap();

        for (negated, expected) in [
            (
                false,
                BooleanArray::from(vec![Some(true), Some(true), Some(false), None]),
            ),
            (
                true,
                BooleanArray::from(vec![Some(false), Some(false), Some(true), None]),
            ),
        ] {
            let analyzed = analyze_filter(
                logical_fields.clone(),
                Expr::Like(Like::new(
                    negated,
                    Box::new(col("host")),
                    Box::new(lit("grid%")),
                    None,
                    false,
                )),
            );
            let LogicalPlan::Filter(filter) = analyzed else {
                panic!("expected filter plan");
            };
            let predicate = unnormalize_col(filter.predicate);
            let Expr::Like(Like { pattern, .. }) = &predicate else {
                panic!("expected LIKE predicate");
            };
            assert_eq!(
                Some(&ScalarValue::Utf8(Some("grid%".to_string()))),
                pattern.as_ref().as_literal()
            );

            let physical = Predicate::to_physical_expr(&predicate, &scan_schema)
                .expect("LIKE on a dictionary tag must plan against its Utf8 scan schema");
            let result = physical
                .evaluate(&batch)
                .unwrap()
                .into_array(batch.num_rows())
                .unwrap();
            assert_eq!(&expected, result.as_boolean());
        }
    }

    #[test]
    fn test_dictionary_like_scan_filter_stays_utf8() {
        let scan = build_scan_plan(test_schema(vec![Field::new(
            "host",
            DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
            true,
        )]));
        let LogicalPlan::TableScan(scan) = scan else {
            panic!("expected table scan");
        };
        let plan = LogicalPlan::TableScan(TableScan {
            filters: vec![Expr::Like(Like::new(
                true,
                Box::new(col("host")),
                Box::new(lit("grid%")),
                None,
                false,
            ))],
            ..scan
        });

        let analyzed = analyze_plan(plan);
        let filters = extract_scan_filters(&analyzed);
        let Expr::Like(Like { pattern, .. }) = &filters[0] else {
            panic!("expected LIKE filter");
        };
        assert_eq!(
            Some(&ScalarValue::Utf8(Some("grid%".to_string()))),
            pattern.as_ref().as_literal()
        );
    }

    #[test]
    fn test_normalize_direct_timestamp_filter() {
        assert_timestamp_pushdown(
            vec![
                Field::new(
                    "ts",
                    DataType::Timestamp(ArrowTimeUnit::Nanosecond, None),
                    false,
                ),
                Field::new("tag", DataType::Utf8, true),
            ],
            ts_cast_to_ms()
                .gt_eq(ts_ms_literal(-299_999))
                .and(ts_cast_to_ms().lt_eq(ts_ms_literal(10_000)))
                .and(col("tag").eq(lit("api"))),
            "Filter: t.ts >= TimestampNanosecond(-299999999999, None) AND t.ts < TimestampNanosecond(10001000000, None) AND t.tag = Utf8(\"api\")\n  TableScan: t",
            "TableScan: t, full_filters=[t.ts >= TimestampNanosecond(-299999999999, None), t.ts < TimestampNanosecond(10001000000, None), t.tag = Utf8(\"api\")]",
            TimestampRange::new_inclusive(
                Some(Timestamp::new_nanosecond(-299_999_999_999)),
                Some(Timestamp::new_nanosecond(10_000_999_999)),
            ),
        );
    }

    #[test]
    fn test_normalize_timestamp_between_filter() {
        assert_timestamp_pushdown(
            vec![Field::new(
                "ts",
                DataType::Timestamp(ArrowTimeUnit::Nanosecond, None),
                false,
            )],
            ts_cast_to_ms().between(ts_ms_literal(-299_999), ts_ms_literal(10_000)),
            "Filter: t.ts >= TimestampNanosecond(-299999999999, None) AND t.ts < TimestampNanosecond(10001000000, None)\n  TableScan: t",
            "TableScan: t, full_filters=[t.ts >= TimestampNanosecond(-299999999999, None), t.ts < TimestampNanosecond(10001000000, None)]",
            TimestampRange::new_inclusive(
                Some(Timestamp::new_nanosecond(-299_999_999_999)),
                Some(Timestamp::new_nanosecond(10_000_999_999)),
            ),
        );
    }

    #[test]
    fn test_normalize_strict_timestamp_filter() {
        assert_timestamp_pushdown(
            vec![Field::new(
                "ts",
                DataType::Timestamp(ArrowTimeUnit::Nanosecond, None),
                false,
            )],
            ts_cast_to_ms()
                .gt(ts_ms_literal(10_000))
                .and(ts_cast_to_ms().lt(ts_ms_literal(20_000))),
            "Filter: t.ts >= TimestampNanosecond(10001000000, None) AND t.ts < TimestampNanosecond(20000000000, None)\n  TableScan: t",
            "TableScan: t, full_filters=[t.ts >= TimestampNanosecond(10001000000, None), t.ts < TimestampNanosecond(20000000000, None)]",
            TimestampRange::new_inclusive(
                Some(Timestamp::new_nanosecond(10_001_000_000)),
                Some(Timestamp::new_nanosecond(19_999_999_999)),
            ),
        );
    }

    #[test]
    fn test_normalize_zero_boundary_timestamp_filter() {
        let fields = vec![Field::new(
            "ts",
            DataType::Timestamp(ArrowTimeUnit::Nanosecond, None),
            false,
        )];

        assert_timestamp_pushdown(
            fields.clone(),
            ts_cast_to_ms().gt_eq(ts_ms_literal(0)),
            "Filter: t.ts >= TimestampNanosecond(-999999, None)\n  TableScan: t",
            "TableScan: t, full_filters=[t.ts >= TimestampNanosecond(-999999, None)]",
            TimestampRange::from_start(Timestamp::new_nanosecond(-999_999)),
        );

        assert_timestamp_pushdown(
            fields.clone(),
            ts_cast_to_ms().lt(ts_ms_literal(0)),
            "Filter: t.ts < TimestampNanosecond(-999999, None)\n  TableScan: t",
            "TableScan: t, full_filters=[t.ts < TimestampNanosecond(-999999, None)]",
            TimestampRange::until_end(Timestamp::new_nanosecond(-999_999), false),
        );

        assert_timestamp_pushdown(
            fields,
            ts_cast_to_ms().between(ts_ms_literal(0), ts_ms_literal(0)),
            "Filter: t.ts >= TimestampNanosecond(-999999, None) AND t.ts < TimestampNanosecond(1000000, None)\n  TableScan: t",
            "TableScan: t, full_filters=[t.ts >= TimestampNanosecond(-999999, None), t.ts < TimestampNanosecond(1000000, None)]",
            TimestampRange::new_inclusive(
                Some(Timestamp::new_nanosecond(-999_999)),
                Some(Timestamp::new_nanosecond(999_999)),
            ),
        );
    }

    #[test]
    fn test_timestamp_downcast_contract_matches_datafusion_casts() {
        let cases = [
            (-1_000_001, -1),
            (-1_000_000, -1),
            (-999_999, 0),
            (-1, 0),
            (0, 0),
            (999_999, 0),
            (1_000_000, 1),
        ];

        for (source, expected) in cases {
            let casted = try_cast_literal_to_type(
                &ScalarValue::TimestampNanosecond(Some(source), None),
                &DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            )
            .unwrap();
            assert_eq!(
                ScalarValue::TimestampMillisecond(Some(expected), None),
                casted
            );
        }

        assert_eq!(
            Some(-1_999_999),
            lower_bound_for_ge(-1, ArrowTimeUnit::Nanosecond, ArrowTimeUnit::Millisecond)
        );
        assert_eq!(
            Some(-999_999),
            lower_bound_for_ge(0, ArrowTimeUnit::Nanosecond, ArrowTimeUnit::Millisecond)
        );
        assert_eq!(
            Some(1_000_000),
            lower_bound_for_ge(1, ArrowTimeUnit::Nanosecond, ArrowTimeUnit::Millisecond)
        );
    }

    #[test]
    fn test_normalize_plain_timestamp_literals() {
        assert_timestamp_pushdown(
            vec![Field::new(
                "ts",
                DataType::Timestamp(ArrowTimeUnit::Nanosecond, None),
                false,
            )],
            col("ts")
                .gt_eq(ts_ms_literal(-299_999))
                .and(col("ts").lt_eq(ts_ms_literal(10_000))),
            "Filter: t.ts >= TimestampNanosecond(-299999000000, None) AND t.ts <= TimestampNanosecond(10000000000, None)\n  TableScan: t",
            "TableScan: t, full_filters=[t.ts >= TimestampNanosecond(-299999000000, None), t.ts <= TimestampNanosecond(10000000000, None)]",
            TimestampRange::new_inclusive(
                Some(Timestamp::new_nanosecond(-299_999_000_000)),
                Some(Timestamp::new_nanosecond(10_000_000_000)),
            ),
        );
    }

    #[test]
    fn test_keep_timestamp_upcast_filter_unchanged() {
        assert_filter_plan(
            vec![Field::new(
                "ts",
                DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                false,
            )],
            cast(
                col("ts"),
                DataType::Timestamp(ArrowTimeUnit::Nanosecond, None),
            )
            .gt_eq(lit(ScalarValue::TimestampNanosecond(Some(1), None))),
            "Filter: CAST(t.ts AS Timestamp(ns)) >= TimestampNanosecond(1, None)\n  TableScan: t",
        );
    }

    #[test]
    fn test_const_normalization_vs_datafusion_cast_preimage_overlap() {
        struct Case {
            name: &'static str,
            fields: Vec<Field>,
            predicate: Expr,
            expected_greptime: &'static str,
            expected_datafusion: &'static str,
        }

        let cases = [
            Case {
                name: "integer widening binary",
                fields: vec![Field::new("v", DataType::Int16, false)],
                predicate: cast(col("v"), DataType::Int64).gt_eq(lit(42_i64)),
                expected_greptime: "Filter: t.v >= Int16(42)\n  TableScan: t",
                expected_datafusion: "Filter: t.v >= Int16(42)\n  TableScan: t",
            },
            Case {
                name: "swapped integer comparison",
                fields: vec![Field::new("v", DataType::Int16, false)],
                predicate: lit(42_i64).lt_eq(cast(col("v"), DataType::Int64)),
                expected_greptime: "Filter: t.v >= Int16(42)\n  TableScan: t",
                expected_datafusion: "Filter: t.v >= Int16(42)\n  TableScan: t",
            },
            Case {
                name: "try_cast integer widening binary",
                fields: vec![Field::new("v", DataType::Int16, false)],
                predicate: try_cast(col("v"), DataType::Int64).gt_eq(lit(42_i64)),
                expected_greptime: "Filter: t.v >= Int16(42)\n  TableScan: t",
                expected_datafusion: "Filter: t.v >= Int16(42)\n  TableScan: t",
            },
            Case {
                name: "exact in-list",
                fields: vec![Field::new("v", DataType::Int16, false)],
                predicate: cast(col("v"), DataType::Int64)
                    .in_list(vec![lit(1_i64), lit(2_i64)], false),
                expected_greptime: "Filter: t.v IN ([Int16(1), Int16(2)])\n  TableScan: t",
                expected_datafusion: "Filter: t.v = Int16(1) OR t.v = Int16(2)\n  TableScan: t",
            },
            Case {
                name: "integer between",
                fields: vec![Field::new("v", DataType::Int16, false)],
                predicate: cast(col("v"), DataType::Int64).between(lit(3_i64), lit(5_i64)),
                expected_greptime: "Filter: t.v BETWEEN Int16(3) AND Int16(5)\n  TableScan: t",
                expected_datafusion: "Filter: t.v >= Int16(3) AND t.v <= Int16(5)\n  TableScan: t",
            },
            Case {
                name: "not between",
                fields: vec![Field::new("v", DataType::Int16, false)],
                predicate: Expr::Between(Between {
                    expr: Box::new(cast(col("v"), DataType::Int64)),
                    negated: true,
                    low: Box::new(lit(3_i64)),
                    high: Box::new(lit(5_i64)),
                }),
                expected_greptime: "Filter: t.v NOT BETWEEN Int16(3) AND Int16(5)\n  TableScan: t",
                expected_datafusion: "Filter: t.v < Int16(3) OR t.v > Int16(5)\n  TableScan: t",
            },
            Case {
                name: "plain literal",
                fields: vec![Field::new("v", DataType::Int16, false)],
                predicate: col("v").gt_eq(lit(42_i64)),
                expected_greptime: "Filter: t.v >= Int16(42)\n  TableScan: t",
                expected_datafusion: "Filter: t.v >= Int64(42)\n  TableScan: t",
            },
            Case {
                name: "casted constant",
                fields: vec![Field::new("v", DataType::Int16, false)],
                predicate: col("v").gt_eq(cast(lit(42_i8), DataType::Int64)),
                expected_greptime: "Filter: t.v >= Int16(42)\n  TableScan: t",
                expected_datafusion: "Filter: t.v >= Int64(42)\n  TableScan: t",
            },
            Case {
                name: "timestamp downcast equality",
                fields: vec![Field::new(
                    "ts_ns",
                    DataType::Timestamp(ArrowTimeUnit::Nanosecond, None),
                    false,
                )],
                predicate: cast(
                    col("ts_ns"),
                    DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                )
                .eq(ts_ms_literal(5000)),
                expected_greptime: "Filter: CAST(t.ts_ns AS Timestamp(ms)) = TimestampMillisecond(5000, None)\n  TableScan: t",
                expected_datafusion: "Filter: t.ts_ns >= TimestampNanosecond(5000000000, None) AND t.ts_ns < TimestampNanosecond(5001000000, None)\n  TableScan: t",
            },
            Case {
                name: "timestamp widening exact",
                fields: vec![Field::new(
                    "ts_ms",
                    DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                    false,
                )],
                predicate: cast(
                    col("ts_ms"),
                    DataType::Timestamp(ArrowTimeUnit::Nanosecond, None),
                )
                .eq(lit(ScalarValue::TimestampNanosecond(
                    Some(5_000_000_000),
                    None,
                ))),
                expected_greptime: "Filter: CAST(t.ts_ms AS Timestamp(ns)) = TimestampNanosecond(5000000000, None)\n  TableScan: t",
                expected_datafusion: "Filter: t.ts_ms = TimestampMillisecond(5000, None)\n  TableScan: t",
            },
            Case {
                name: "timestamp widening try_cast exact",
                fields: vec![Field::new(
                    "ts_ms",
                    DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                    false,
                )],
                predicate: try_cast(
                    col("ts_ms"),
                    DataType::Timestamp(ArrowTimeUnit::Nanosecond, None),
                )
                .eq(lit(ScalarValue::TimestampNanosecond(
                    Some(5_000_000_000),
                    None,
                ))),
                expected_greptime: "Filter: TRY_CAST(t.ts_ms AS Timestamp(ns)) = TimestampNanosecond(5000000000, None)\n  TableScan: t",
                expected_datafusion: "Filter: t.ts_ms = TimestampMillisecond(5000, None)\n  TableScan: t",
            },
        ];

        for case in cases {
            let greptime =
                greptime_const_normalized_filter(case.fields.clone(), case.predicate.clone());
            let datafusion = datafusion_simplified_filter(case.fields, case.predicate);
            assert_eq!(case.expected_greptime, greptime, "{} greptime", case.name);
            assert_eq!(
                case.expected_datafusion, datafusion,
                "{} datafusion",
                case.name
            );
        }
    }

    fn assert_pattern_match_plan(kind: PatternMatchKind, pattern: ScalarValue, expected: &str) {
        let predicate = match kind {
            PatternMatchKind::Like => Expr::Like(Like::new(
                false,
                Box::new(cast(col("s"), DataType::LargeUtf8)),
                Box::new(lit(pattern)),
                None,
                false,
            )),
            PatternMatchKind::SimilarTo => Expr::SimilarTo(Like::new(
                false,
                Box::new(cast(col("s"), DataType::LargeUtf8)),
                Box::new(lit(pattern)),
                None,
                false,
            )),
        };

        assert_filter_plan(
            vec![Field::new("s", DataType::Utf8, false)],
            predicate,
            expected,
        );
    }

    fn assert_filter_plan(fields: Vec<Field>, predicate: Expr, expected: &str) {
        assert_eq!(expected, analyze_filter(fields, predicate).to_string());
    }

    fn assert_filter_left_is_cast(fields: Vec<Field>, predicate: Expr) {
        let analyzed = analyze_filter(fields, predicate);
        let LogicalPlan::Filter(filter) = analyzed else {
            panic!("expected filter plan");
        };
        let Expr::BinaryExpr(BinaryExpr { left, .. }) = filter.predicate else {
            panic!("expected binary predicate");
        };
        assert!(matches!(left.as_ref(), Expr::Cast(_)));
    }

    fn rewrite_dictionary_regex(
        fields: Vec<Field>,
        left: Expr,
        right: Expr,
        op: Operator,
    ) -> Option<Expr> {
        rewrite_dictionary_string_regex(
            &BinaryExpr {
                left: Box::new(left),
                op,
                right: Box::new(right),
            },
            &test_schema(fields),
        )
        .unwrap()
    }

    fn assert_timestamp_pushdown(
        fields: Vec<Field>,
        predicate: Expr,
        expected_analyzed: &str,
        expected_pushed: &str,
        expected_range: TimestampRange,
    ) {
        let analyzed = analyze_filter(fields, predicate);
        assert_eq!(expected_analyzed, analyzed.to_string());

        let pushed = push_down_filters(analyzed);
        assert_eq!(expected_pushed, pushed.to_string());

        let range =
            build_time_range_predicate("ts", TimeUnit::Nanosecond, &extract_scan_filters(&pushed));
        assert_eq!(expected_range, range);
    }

    fn analyze_filter(fields: Vec<Field>, predicate: Expr) -> LogicalPlan {
        analyze_plan(build_filter_plan(test_schema(fields), predicate))
    }

    fn greptime_const_normalized_filter(fields: Vec<Field>, predicate: Expr) -> String {
        analyze_filter(fields, predicate).to_string()
    }

    fn datafusion_simplified_filter(fields: Vec<Field>, predicate: Expr) -> String {
        let plan = build_filter_plan(test_schema(fields), predicate);
        Optimizer::with_rules(vec![Arc::new(SimplifyExpressions::new())])
            .optimize(plan, &OptimizerContext::new(), |_, _| {})
            .unwrap()
            .to_string()
    }

    fn analyze_plan(plan: LogicalPlan) -> LogicalPlan {
        ConstNormalizationRule
            .analyze(plan, &ConfigOptions::default())
            .unwrap()
    }

    fn build_filter_plan(schema: Arc<DFSchema>, predicate: Expr) -> LogicalPlan {
        LogicalPlanBuilder::scan("t", test_source(schema), None)
            .unwrap()
            .filter(predicate)
            .unwrap()
            .build()
            .unwrap()
    }

    fn build_scan_plan(schema: Arc<DFSchema>) -> LogicalPlan {
        LogicalPlanBuilder::scan("t", test_source(schema), None)
            .unwrap()
            .build()
            .unwrap()
    }

    fn push_down_filters(plan: LogicalPlan) -> LogicalPlan {
        Optimizer::with_rules(vec![Arc::new(PushDownFilter::new())])
            .optimize(plan, &OptimizerContext::new(), |_, _| {})
            .unwrap()
    }

    fn ts_cast_to_ms() -> Expr {
        cast(
            col("ts"),
            DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
        )
    }

    fn ts_ms_literal(value: i64) -> Expr {
        lit(ScalarValue::TimestampMillisecond(Some(value), None))
    }

    fn extract_scan_filters(plan: &LogicalPlan) -> Vec<Expr> {
        match plan {
            LogicalPlan::TableScan(scan) => scan.filters.clone(),
            _ => plan
                .inputs()
                .into_iter()
                .flat_map(extract_scan_filters)
                .collect(),
        }
    }

    fn test_schema(fields: Vec<Field>) -> Arc<DFSchema> {
        arrow_schema::Schema::new(fields).to_dfschema_ref().unwrap()
    }

    fn test_source(schema: Arc<DFSchema>) -> Arc<dyn TableSource> {
        let table = ExactPushdownProvider {
            schema: Arc::new(schema.as_ref().as_arrow().clone()),
        };
        provider_as_source(Arc::new(table))
    }

    #[derive(Debug)]
    struct ExactPushdownProvider {
        schema: arrow_schema::SchemaRef,
    }

    #[async_trait]
    impl TableProvider for ExactPushdownProvider {
        fn schema(&self) -> arrow_schema::SchemaRef {
            self.schema.clone()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            _state: &dyn Session,
            _projection: Option<&Vec<usize>>,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            unreachable!("scan should not be called in const_normalization tests")
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
            Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
        }
    }
}
