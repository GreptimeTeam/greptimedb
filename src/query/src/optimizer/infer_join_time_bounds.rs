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
use std::sync::Arc;

use arrow_schema::DataType;
use datafusion_common::tree_node::Transformed;
use datafusion_common::{
    Column, DFSchema, ExprSchema, NullEquality, Result, ScalarValue, qualified_name,
};
use datafusion_expr::expr::BinaryExpr;
use datafusion_expr::utils::split_conjunction;
use datafusion_expr::{
    Expr, Filter, Join, JoinType, LogicalPlan, Operator, TableProviderFilterPushDown, TableScan,
    and,
};
use datafusion_optimizer::optimizer::ApplyOrder;
use datafusion_optimizer::{OptimizerConfig, OptimizerRule};

/// Restates an upper time bound of the preserved join input on the pruned one.
///
/// `LEFT JOIN history ON history.ts <= probe.ts` cannot prune `history` for
/// `probe.ts = 409` unless `history.ts <= 409` is written above `history`.
/// The bound is only inferred from predicates that are enforced on the join
/// inputs, and never from a join condition alone, so a pruned row is always one
/// that no row of the preserved input could match.
#[derive(Debug)]
pub(crate) struct InferJoinTimeBoundsRule;

impl OptimizerRule for InferJoinTimeBoundsRule {
    fn name(&self) -> &str {
        "infer_join_time_bounds"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(join) = plan else {
            return Ok(Transformed::no(plan));
        };
        let Some(predicate) = inferred_right_filter(&join)? else {
            return Ok(Transformed::no(LogicalPlan::Join(join)));
        };
        let mut join = join;
        join.right = Arc::new(LogicalPlan::Filter(Filter::try_new(
            predicate,
            Arc::clone(&join.right),
        )?));
        Ok(Transformed::yes(LogicalPlan::Join(join)))
    }
}

/// Pruning the right input keeps every left row, and any dropped right row could
/// not satisfy the join condition for any kept left row.
fn prunes_right_input(join: &Join) -> bool {
    match join.join_type {
        JoinType::Inner | JoinType::Left => true,
        JoinType::LeftAnti => {
            join.null_equality == NullEquality::NullEqualsNothing && !join.null_aware
        }
        _ => false,
    }
}

fn inferred_right_filter(join: &Join) -> Result<Option<Expr>> {
    if !prunes_right_input(join) {
        return Ok(None);
    }
    let mut predicate: Option<Expr> = None;
    for (right_column, left_column) in right_bounded_columns(join) {
        let (Some(left_type), Some(right_type)) = (
            timestamp_type(join.left.schema(), &left_column),
            timestamp_type(join.right.schema(), &right_column),
        ) else {
            continue;
        };
        if left_type != right_type {
            continue;
        }
        let Some(bound) = upper_bound(&join.left, &left_column)? else {
            continue;
        };
        if bound.is_null() || bound.data_type() != right_type {
            continue;
        }
        if has_upper_bound(&join.right, &right_column, &bound)? {
            continue;
        }
        let bound = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(Expr::Column(right_column)),
            Operator::LtEq,
            Box::new(Expr::Literal(bound, None)),
        ));
        predicate = Some(match predicate {
            Some(previous) => and(previous, bound),
            None => bound,
        });
    }
    // Only a join that has a bound to add pays for inspecting the right input.
    if predicate.is_some() && !right_input_passes_rows_through(&join.right) {
        return Ok(None);
    }
    Ok(predicate)
}

fn timestamp_type(schema: &DFSchema, column: &Column) -> Option<DataType> {
    let data_type = schema.field_from_column(column).ok()?.data_type();
    matches!(data_type, DataType::Timestamp(..)).then(|| data_type.clone())
}

/// Column pairs `(right, left)` where the join condition implies
/// `right <= left`, so an upper bound of `left` also bounds `right`.
fn right_bounded_columns(join: &Join) -> Vec<(Column, Column)> {
    if !join_condition_is_total(join) {
        return Vec::new();
    }
    let mut pairs = Vec::new();
    for (left, right) in &join.on {
        if let Some(pair) = right_bounded_pair(join, left, Operator::Eq, right) {
            pairs.push(pair);
        }
    }
    if let Some(filter) = &join.filter {
        for conjunct in split_conjunction(filter) {
            let Expr::BinaryExpr(binary) = conjunct else {
                continue;
            };
            if let Some(pair) =
                right_bounded_pair(join, binary.left.as_ref(), binary.op, binary.right.as_ref())
            {
                pairs.push(pair);
            }
        }
    }
    pairs
}

fn right_bounded_pair(
    join: &Join,
    left: &Expr,
    operator: Operator,
    right: &Expr,
) -> Option<(Column, Column)> {
    let (Expr::Column(left_column), Expr::Column(right_column)) = (left, right) else {
        return None;
    };
    let left_in_left = join.left.schema().has_column(left_column);
    let left_in_right = join.right.schema().has_column(left_column);
    let right_in_left = join.left.schema().has_column(right_column);
    let right_in_right = join.right.schema().has_column(right_column);
    match (left_in_left, left_in_right, right_in_left, right_in_right) {
        (false, true, true, false)
            if matches!(operator, Operator::Eq | Operator::LtEq | Operator::Lt) =>
        {
            Some((left_column.clone(), right_column.clone()))
        }
        (true, false, false, true)
            if matches!(operator, Operator::Eq | Operator::GtEq | Operator::Gt) =>
        {
            Some((right_column.clone(), left_column.clone()))
        }
        _ => None,
    }
}

/// The join condition is only evaluated for the pairs that pruning keeps, so a
/// sibling that can fail — `10 / (t.value - d.value) > 0`, a cast, `random()` —
/// rejects the inference.
fn join_condition_is_total(join: &Join) -> bool {
    join.on
        .iter()
        .all(|(left, right)| is_key_operand(left) && is_key_operand(right))
        && join.filter.as_ref().is_none_or(|filter| {
            split_conjunction(filter)
                .into_iter()
                .all(is_total_expression)
        })
}

fn is_key_operand(expr: &Expr) -> bool {
    matches!(expr, Expr::Column(_) | Expr::Literal(..))
}

/// `Filter` pushdown sinks the inferred predicate through every node it can, so
/// the right input may only chain a scan without a fetch, a filter, an alias
/// and a projection of columns, literals and aliases. A row-selecting node such
/// as `Distinct` or `Limit` would decide its rows among the filtered ones, and
/// pruned rows are never computed, so nothing below may fail.
fn right_input_passes_rows_through(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(scan) => {
            scan.fetch.is_none() && scan.filters.iter().all(is_total_expression)
        }
        LogicalPlan::Filter(filter) => {
            is_total_expression(&filter.predicate) && right_input_passes_rows_through(&filter.input)
        }
        LogicalPlan::SubqueryAlias(alias) => right_input_passes_rows_through(&alias.input),
        LogicalPlan::Projection(projection) => {
            has_distinct_flat_names(&projection.schema)
                && projection.expr.iter().all(is_passthrough_expression)
                && right_input_passes_rows_through(&projection.input)
        }
        _ => false,
    }
}

/// `PushDownFilter` keys its projection rewrite map by `qualified_name` but
/// looks a predicate column up by `Column::flat_name`, so a projection that
/// emits two fields with one flat name, `hist_d.ts` and `500 AS hist_d.ts`,
/// turns `hist_d.ts <= 409` into `500 <= 409` below it.
fn has_distinct_flat_names(schema: &DFSchema) -> bool {
    let mut names = HashSet::with_capacity(schema.fields().len());
    schema
        .iter()
        .all(|(qualifier, field)| names.insert(qualified_name(qualifier, field.name())))
}

fn is_passthrough_expression(expr: &Expr) -> bool {
    match expr {
        Expr::Column(_) | Expr::Literal(..) => true,
        Expr::Alias(alias) => is_passthrough_expression(&alias.expr),
        _ => false,
    }
}

fn is_total_expression(expr: &Expr) -> bool {
    match expr {
        Expr::Column(_) | Expr::Literal(..) | Expr::Placeholder(_) => true,
        Expr::Alias(alias) => is_total_expression(&alias.expr),
        Expr::Not(inner) => is_total_expression(inner),
        Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::IsTrue(inner)
        | Expr::IsFalse(inner)
        | Expr::IsUnknown(inner)
        | Expr::IsNotTrue(inner)
        | Expr::IsNotFalse(inner)
        | Expr::IsNotUnknown(inner) => is_total_expression(inner),
        Expr::BinaryExpr(binary) => {
            matches!(
                binary.op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
                    | Operator::And
                    | Operator::Or
            ) && is_total_expression(&binary.left)
                && is_total_expression(&binary.right)
        }
        _ => false,
    }
}

fn upper_bound(plan: &LogicalPlan, column: &Column) -> Result<Option<ScalarValue>> {
    let mut bounds = Vec::new();
    collect_upper_bounds(plan, column, ScanFilters::EnforcedOnly, &mut bounds)?;
    Ok(bounds.pop())
}

fn has_upper_bound(plan: &LogicalPlan, column: &Column, expected: &ScalarValue) -> Result<bool> {
    let mut bounds = Vec::new();
    collect_upper_bounds(plan, column, ScanFilters::Advertised, &mut bounds)?;
    Ok(bounds.iter().any(|bound| bound == expected))
}

/// Whether `TableScan.filters` can be read as bounds on the rows a scan emits.
#[derive(Clone, Copy)]
enum ScanFilters {
    /// Only filters the provider reports as `Exact` are enforced by the scan.
    /// An `Inexact` filter is a pruning hint: the scan may still emit rows that
    /// violate it, and only the `Filter` above the scan bounds those.
    EnforcedOnly,
    /// A filter the scan already carries covers the bound, so inferring it a
    /// second time is redundant even though the provider does not enforce it.
    Advertised,
}

/// Collects the upper bounds that `plan` enforces on every row it emits.
///
/// Only nodes that pass rows through unchanged are crossed: a bound below a
/// `Limit`, an aggregate or the null-padded side of an outer join says nothing
/// about the output of that node.
fn collect_upper_bounds(
    plan: &LogicalPlan,
    column: &Column,
    scan_filters: ScanFilters,
    bounds: &mut Vec<ScalarValue>,
) -> Result<()> {
    let schema = plan.schema();
    match plan {
        LogicalPlan::Filter(filter) => {
            collect_conjunct_bounds(&filter.predicate, schema, column, bounds);
            collect_upper_bounds(&filter.input, column, scan_filters, bounds)
        }
        LogicalPlan::TableScan(scan) => {
            for predicate in scan_bounds(scan, scan_filters) {
                collect_conjunct_bounds(predicate, schema, column, bounds);
            }
            Ok(())
        }
        LogicalPlan::SubqueryAlias(alias) => match input_column(schema, column, &alias.input) {
            Some(inner) => collect_upper_bounds(&alias.input, &inner, scan_filters, bounds),
            None => Ok(()),
        },
        LogicalPlan::Projection(projection) => {
            let Ok(index) = schema.index_of_column(column) else {
                return Ok(());
            };
            let expr = match &projection.expr[index] {
                Expr::Alias(alias) => alias.expr.as_ref(),
                expr => expr,
            };
            match expr {
                Expr::Column(inner) => {
                    collect_upper_bounds(&projection.input, inner, scan_filters, bounds)
                }
                _ => Ok(()),
            }
        }
        LogicalPlan::Join(join) => match preserved_input(join, column) {
            Some(input) => collect_upper_bounds(input, column, scan_filters, bounds),
            None => Ok(()),
        },
        _ => Ok(()),
    }
}

fn scan_bounds(scan: &TableScan, scan_filters: ScanFilters) -> Vec<&Expr> {
    if matches!(scan_filters, ScanFilters::Advertised) {
        return scan.filters.iter().collect();
    }
    // The provider is the only authority on whether it enforces a filter it
    // accepted, and it answers per filter list, in order.
    let filters: Vec<&Expr> = scan.filters.iter().collect();
    let Ok(pushdown) = scan.source.supports_filters_pushdown(&filters) else {
        return Vec::new();
    };
    filters
        .into_iter()
        .zip(pushdown)
        .filter_map(|(filter, pushdown)| {
            matches!(pushdown, TableProviderFilterPushDown::Exact).then_some(filter)
        })
        .collect()
}

/// Input whose rows reach the join output with `column` unchanged.
fn preserved_input<'a>(join: &'a Join, column: &Column) -> Option<&'a LogicalPlan> {
    let in_left = join.left.schema().has_column(column);
    let in_right = join.right.schema().has_column(column);
    if in_left == in_right {
        return None;
    }
    match join.join_type {
        JoinType::Inner => Some(if in_left { &join.left } else { &join.right }),
        JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti if in_left => Some(&join.left),
        JoinType::Right if in_right => Some(&join.right),
        _ => None,
    }
}

fn input_column(schema: &DFSchema, column: &Column, input: &LogicalPlan) -> Option<Column> {
    let index = schema.index_of_column(column).ok()?;
    let (qualifier, field) = input.schema().qualified_field(index);
    Some(Column::new(qualifier.cloned(), field.name()))
}

fn collect_conjunct_bounds(
    predicate: &Expr,
    schema: &DFSchema,
    column: &Column,
    bounds: &mut Vec<ScalarValue>,
) {
    for conjunct in split_conjunction(predicate) {
        if let Some(bound) = implied_upper_bound(conjunct, schema, column) {
            bounds.push(bound);
        }
    }
}

fn implied_upper_bound(conjunct: &Expr, schema: &DFSchema, column: &Column) -> Option<ScalarValue> {
    let Expr::BinaryExpr(binary) = conjunct else {
        return None;
    };
    let (literal, operator) = match (binary.left.as_ref(), binary.right.as_ref()) {
        (Expr::Column(candidate), literal) if candidate == column => (literal, binary.op),
        (literal, Expr::Column(candidate)) if candidate == column => (literal, binary.op.swap()?),
        _ => return None,
    };
    if !matches!(operator, Operator::Eq | Operator::LtEq | Operator::Lt) {
        return None;
    }
    let Expr::Literal(bound, _) = literal else {
        return None;
    };
    let data_type = schema.field_from_column(column).ok()?.data_type();
    (!bound.is_null() && bound.data_type() == *data_type).then(|| bound.clone())
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, Int64Array, StringArray, TimestampMillisecondArray};
    use arrow::datatypes::{Field, Schema, SchemaRef, TimeUnit};
    use arrow::record_batch::RecordBatch;
    use arrow::util::pretty::pretty_format_batches;
    use datafusion::catalog::Session;
    use datafusion::datasource::{MemTable, TableProvider, TableType, provider_as_source};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::SessionContext;
    use datafusion_common::TableReference;
    use datafusion_expr::{
        Distinct, DistinctOn, LogicalPlanBuilder, Projection, SortExpr,
        TableProviderFilterPushDown, col, lit,
    };
    use datafusion_optimizer::OptimizerContext;
    use datafusion_optimizer::optimizer::Optimizer;
    use datafusion_optimizer::push_down_filter::PushDownFilter;

    use super::*;

    const SEED: i64 = 409;

    /// Behave like a GreptimeDB table: time-index filters reach the scan and an
    /// ancestor filter keeps them enforced.
    #[derive(Debug)]
    struct PushdownTable {
        inner: Arc<MemTable>,
        pushdown: TableProviderFilterPushDown,
    }

    #[async_trait::async_trait]
    impl TableProvider for PushdownTable {
        fn schema(&self) -> SchemaRef {
            self.inner.schema()
        }

        fn table_type(&self) -> TableType {
            self.inner.table_type()
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> Result<Vec<TableProviderFilterPushDown>> {
            Ok(vec![self.pushdown.clone(); filters.len()])
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
            self.inner.scan(state, projection, filters, limit).await
        }
    }

    fn timestamp_type() -> DataType {
        DataType::Timestamp(TimeUnit::Millisecond, None)
    }

    fn timestamp(value: i64) -> ScalarValue {
        ScalarValue::TimestampMillisecond(Some(value), None)
    }

    fn table_schema(ts_type: DataType) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("ts", ts_type, false),
            Field::new("host", DataType::Utf8, false),
            Field::new("value", DataType::Int64, true),
        ]))
    }

    fn ts_array(ts_type: &DataType) -> ArrayRef {
        match ts_type {
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                Arc::new(TimestampMillisecondArray::from(vec![100, 409, 500]))
            }
            _ => Arc::new(Int64Array::from(vec![100, 409, 500])),
        }
    }

    fn provider(ts_type: DataType, hosts: &[&str]) -> Arc<dyn TableProvider> {
        provider_with_pushdown(ts_type, hosts, TableProviderFilterPushDown::Inexact)
    }

    fn provider_with_pushdown(
        ts_type: DataType,
        hosts: &[&str],
        pushdown: TableProviderFilterPushDown,
    ) -> Arc<dyn TableProvider> {
        let schema = table_schema(ts_type.clone());
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                ts_array(&ts_type),
                Arc::new(StringArray::from(hosts.to_vec())),
                Arc::new(Int64Array::from(vec![1, 2, 3])),
            ],
        )
        .unwrap();
        let inner = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap());
        Arc::new(PushdownTable { inner, pushdown })
    }

    fn context() -> SessionContext {
        SessionContext::new()
    }

    fn ts_column(column: &str) -> Expr {
        col(Column::from_qualified_name(column))
    }

    fn seed() -> Expr {
        ts_column("hist_t.ts").lt_eq(lit(timestamp(SEED)))
    }

    fn bin(left: Expr, op: Operator, right: Expr) -> Expr {
        Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
    }

    fn scan(name: &str, ts_type: DataType) -> LogicalPlan {
        LogicalPlanBuilder::scan(
            name,
            provider_as_source(provider(ts_type, hosts(name))),
            None,
        )
        .unwrap()
        .build()
        .unwrap()
    }

    // `hist_h` never matches the probe, so the anti join keeps its rows.
    fn hosts(name: &str) -> &'static [&'static str] {
        if name == "hist_h" {
            &["x", "y", "x"]
        } else {
            &["a", "b", "a"]
        }
    }

    fn scan_with_pushdown(name: &str, pushdown: TableProviderFilterPushDown) -> LogicalPlan {
        LogicalPlanBuilder::scan(
            name,
            provider_as_source(provider_with_pushdown(
                timestamp_type(),
                hosts(name),
                pushdown,
            )),
            None,
        )
        .unwrap()
        .build()
        .unwrap()
    }

    fn aliased(name: &str, alias: &str) -> LogicalPlan {
        LogicalPlanBuilder::from(scan(name, timestamp_type()))
            .alias(TableReference::bare(alias))
            .unwrap()
            .build()
            .unwrap()
    }

    fn filter(plan: LogicalPlan, predicate: Expr) -> LogicalPlan {
        LogicalPlanBuilder::from(plan)
            .filter(predicate)
            .unwrap()
            .build()
            .unwrap()
    }

    fn join(
        left: LogicalPlan,
        right: LogicalPlan,
        join_type: JoinType,
        on: Vec<Expr>,
    ) -> LogicalPlan {
        LogicalPlanBuilder::from(left)
            .join_on(right, join_type, on)
            .unwrap()
            .build()
            .unwrap()
    }

    fn optimize(plan: LogicalPlan) -> LogicalPlan {
        Optimizer::with_rules(vec![Arc::new(InferJoinTimeBoundsRule)])
            .optimize(plan, &OptimizerContext::new(), |_, _| {})
            .unwrap()
    }

    fn optimize_with_pushdown(plan: LogicalPlan) -> LogicalPlan {
        Optimizer::with_rules(vec![
            Arc::new(PushDownFilter::new()),
            Arc::new(InferJoinTimeBoundsRule),
        ])
        .optimize(plan, &OptimizerContext::new(), |_, _| {})
        .unwrap()
    }

    async fn rows(ctx: &SessionContext, plan: LogicalPlan) -> Vec<String> {
        let batches = ctx
            .execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rows: Vec<String> = pretty_format_batches(&batches)
            .unwrap()
            .to_string()
            .lines()
            .filter(|line| line.starts_with("| "))
            .map(str::to_string)
            .collect();
        rows.sort();
        rows
    }

    fn find_scan<'a>(
        plan: &'a LogicalPlan,
        table: &str,
    ) -> Option<&'a datafusion_expr::logical_plan::TableScan> {
        if let LogicalPlan::TableScan(scan) = plan
            && scan.table_name.to_string() == table
        {
            return Some(scan);
        }
        plan.inputs()
            .into_iter()
            .find_map(|input| find_scan(input, table))
    }

    fn scan_filters(plan: &LogicalPlan, table: &str) -> Vec<Expr> {
        find_scan(plan, table)
            .map(|scan| {
                scan.filters
                    .iter()
                    .flat_map(|filter| split_conjunction(filter))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    fn plan_expressions(plan: &LogicalPlan) -> Vec<Expr> {
        let mut expressions = plan.expressions();
        if let LogicalPlan::TableScan(scan) = plan {
            expressions.extend(scan.filters.iter().cloned());
        }
        for input in plan.inputs() {
            expressions.extend(plan_expressions(input));
        }
        expressions
    }

    fn bound(column: &str) -> Expr {
        ts_column(column).lt_eq(lit(timestamp(SEED)))
    }

    fn bound_on_right_input(plan: &LogicalPlan) -> Expr {
        let LogicalPlan::Join(join) = plan else {
            panic!("expected a join:\n{plan}");
        };
        let LogicalPlan::Filter(filter) = join.right.as_ref() else {
            panic!("expected a filter above the right input:\n{plan}");
        };
        filter.predicate.clone()
    }

    fn target_plan() -> LogicalPlan {
        let probe = filter(
            aliased("hist_t", "t"),
            ts_column("t.ts").eq(lit(timestamp(SEED))),
        );
        let chain = join(
            probe,
            aliased("hist_d", "d"),
            JoinType::Inner,
            vec![ts_column("d.ts").lt_eq(ts_column("t.ts"))],
        );
        let chain = join(
            chain,
            aliased("hist_n", "n"),
            JoinType::Inner,
            vec![ts_column("n.ts").lt_eq(ts_column("d.ts"))],
        );
        let chain = join(
            chain,
            aliased("hist_newer", "newer"),
            JoinType::Left,
            vec![
                ts_column("newer.ts").gt(ts_column("n.ts")),
                ts_column("newer.ts").lt_eq(ts_column("t.ts")),
            ],
        );
        let chain = join(
            chain,
            aliased("hist_newer_d", "newer_d"),
            JoinType::Left,
            vec![
                ts_column("newer_d.ts").gt(ts_column("d.ts")),
                ts_column("newer_d.ts").lt_eq(ts_column("t.ts")),
            ],
        );
        join(
            chain,
            aliased("hist_h", "h"),
            JoinType::LeftAnti,
            vec![
                ts_column("h.host").eq(ts_column("t.host")),
                ts_column("h.ts").lt_eq(ts_column("t.ts")),
            ],
        )
    }

    #[tokio::test]
    async fn bound_reaches_every_history_scan() {
        let ctx = context();
        let plan = target_plan();
        let optimized = optimize_with_pushdown(plan.clone());

        for table in ["hist_d", "hist_n", "hist_newer", "hist_newer_d", "hist_h"] {
            assert!(
                scan_filters(&optimized, table).contains(&bound(&format!("{table}.ts"))),
                "{table} must carry the inferred bound:\n{optimized}"
            );
        }
        // The probe keeps only its own filter.
        assert_eq!(
            vec![ts_column("hist_t.ts").eq(lit(timestamp(SEED)))],
            scan_filters(&optimized, "hist_t"),
            "{optimized}"
        );

        let plan_str = optimized.to_string();
        for predicate in [
            "newer.ts > n.ts",
            "newer.ts <= t.ts",
            "newer_d.ts > d.ts",
            "newer_d.ts <= t.ts",
            "h.ts <= t.ts",
        ] {
            assert!(
                plan_str.contains(predicate),
                "join condition {predicate} must be kept:\n{plan_str}"
            );
        }
        assert_eq!(optimized, optimize_with_pushdown(optimized.clone()));

        let expected = rows(&ctx, plan).await;
        assert!(expected.len() > 1, "{expected:?}");
        assert_eq!(expected, rows(&ctx, optimized).await);
    }

    #[test]
    fn left_deep_chain_bounds_each_history_scan() {
        let chain = join(
            filter(scan("hist_t", timestamp_type()), seed()),
            aliased("hist_d", "d"),
            JoinType::Inner,
            vec![ts_column("d.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        let chain = join(
            chain,
            aliased("hist_newer", "newer"),
            JoinType::Left,
            vec![
                ts_column("newer.ts").gt(ts_column("d.ts")),
                ts_column("newer.ts").lt_eq(ts_column("hist_t.ts")),
            ],
        );
        let plan = join(
            chain,
            aliased("hist_newer_d", "newer_d"),
            JoinType::Left,
            vec![
                ts_column("newer_d.ts").gt(ts_column("d.ts")),
                ts_column("newer_d.ts").lt_eq(ts_column("hist_t.ts")),
            ],
        );

        let optimized = optimize(plan);
        assert_eq!(bound("newer_d.ts"), bound_on_right_input(&optimized));
        let LogicalPlan::Join(plain) = &optimized else {
            panic!("expected a join:\n{optimized}");
        };
        assert!(
            !matches!(plain.left.as_ref(), LogicalPlan::Filter(_)),
            "the preserved input must not be pruned:\n{optimized}"
        );
        let LogicalPlan::Join(chain) = plain.left.as_ref() else {
            panic!("expected a nested join:\n{optimized}");
        };
        assert_eq!(
            bound("newer.ts"),
            bound_on_right_input(&LogicalPlan::Join(chain.clone()))
        );
        let LogicalPlan::Join(inner) = chain.left.as_ref() else {
            panic!("expected a nested join:\n{optimized}");
        };
        assert_eq!(
            bound("d.ts"),
            bound_on_right_input(&LogicalPlan::Join(inner.clone()))
        );
        assert_eq!(optimized, optimize(optimized.clone()));
    }

    #[test]
    fn equality_seed_bounds_the_right_input() {
        let plan = join(
            filter(
                scan("hist_t", timestamp_type()),
                ts_column("hist_t.ts").eq(lit(timestamp(SEED))),
            ),
            aliased("hist_d", "d"),
            JoinType::Inner,
            vec![ts_column("d.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        let optimized = optimize(plan.clone());
        assert_ne!(plan, optimized);
        assert_eq!(bound("d.ts"), bound_on_right_input(&optimized));
    }

    #[test]
    fn strict_operands_relax_to_a_non_strict_bound() {
        let plan = join(
            filter(
                scan("hist_t", timestamp_type()),
                ts_column("hist_t.ts").lt(lit(timestamp(SEED))),
            ),
            aliased("hist_d", "d"),
            JoinType::Inner,
            vec![ts_column("d.ts").lt(ts_column("hist_t.ts"))],
        );
        let optimized = optimize(plan);
        assert_eq!(bound("d.ts"), bound_on_right_input(&optimized));
    }

    #[test]
    fn null_safe_anti_join_prunes_right_input() {
        let plan = join(
            filter(scan("hist_t", timestamp_type()), seed()),
            aliased("hist_h", "h"),
            JoinType::LeftAnti,
            vec![
                ts_column("h.host").eq(ts_column("hist_t.host")),
                ts_column("h.ts").lt_eq(ts_column("hist_t.ts")),
            ],
        );
        let optimized = optimize(plan.clone());
        assert_ne!(plan, optimized);
        assert_eq!(bound("h.ts"), bound_on_right_input(&optimized));
    }

    #[test]
    fn repeated_scans_and_aliases_are_idempotent() {
        let plan = join(
            filter(
                aliased("hist_t", "a"),
                ts_column("a.ts").eq(lit(timestamp(SEED))),
            ),
            aliased("hist_t", "b"),
            JoinType::Inner,
            vec![ts_column("b.ts").lt_eq(ts_column("a.ts"))],
        );
        let once = optimize(plan);
        let twice = optimize(once.clone());
        assert_eq!(once, twice);
        assert_eq!(bound("b.ts"), bound_on_right_input(&once));
        let LogicalPlan::Join(join) = &once else {
            panic!("expected a join:\n{once}");
        };
        let LogicalPlan::Filter(seed) = join.left.as_ref() else {
            panic!("expected the seed filter to survive:\n{once}");
        };
        assert_eq!(ts_column("a.ts").eq(lit(timestamp(SEED))), seed.predicate);
    }

    #[test]
    fn join_condition_alone_is_not_a_bound() {
        let plan = join(
            scan("hist_t", timestamp_type()),
            aliased("hist_d", "d"),
            JoinType::Inner,
            vec![ts_column("d.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        assert_eq!(plan, optimize(plan.clone()));
    }

    #[test]
    fn lower_bounds_do_not_bound() {
        let plan = join(
            filter(
                scan("hist_t", timestamp_type()),
                ts_column("hist_t.ts").gt_eq(lit(timestamp(SEED))),
            ),
            aliased("hist_d", "d"),
            JoinType::Inner,
            vec![ts_column("d.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        assert_eq!(plan, optimize(plan.clone()));
    }

    #[test]
    fn reversed_inequality_does_not_bound() {
        let plan = join(
            filter(scan("hist_t", timestamp_type()), seed()),
            aliased("hist_d", "d"),
            JoinType::Inner,
            vec![ts_column("d.ts").gt_eq(ts_column("hist_t.ts"))],
        );
        assert_eq!(plan, optimize(plan.clone()));
    }

    #[test]
    fn non_timestamp_columns_are_not_bounded() {
        let left = filter(
            scan("hist_t", DataType::Int64),
            ts_column("hist_t.ts").lt_eq(lit(409_i64)),
        );
        let plan = join(
            left,
            scan("hist_d", DataType::Int64),
            JoinType::Inner,
            vec![ts_column("hist_d.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        assert_eq!(plan, optimize(plan.clone()));
    }

    #[test]
    fn cast_seed_is_not_a_bound() {
        let left = filter(
            scan("hist_t", timestamp_type()),
            datafusion_expr::cast(ts_column("hist_t.ts"), DataType::Int64).lt_eq(lit(SEED)),
        );
        let plan = join(
            left,
            aliased("hist_d", "d"),
            JoinType::Inner,
            vec![ts_column("d.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        assert_eq!(plan, optimize(plan.clone()));
    }

    #[test]
    fn limit_boundary_is_not_crossed() {
        let left = LogicalPlanBuilder::from(filter(scan("hist_t", timestamp_type()), seed()))
            .limit(0, Some(10))
            .unwrap()
            .build()
            .unwrap();
        let plan = join(
            left,
            aliased("hist_d", "d"),
            JoinType::Inner,
            vec![ts_column("d.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        assert_eq!(plan, optimize(plan.clone()));
    }

    #[test]
    fn other_join_types_and_null_aware_anti_joins_are_not_pruned() {
        for join_type in [JoinType::LeftSemi, JoinType::Right, JoinType::Full] {
            let plan = join(
                filter(scan("hist_t", timestamp_type()), seed()),
                aliased("hist_d", "d"),
                join_type,
                vec![ts_column("d.ts").lt_eq(ts_column("hist_t.ts"))],
            );
            assert_eq!(plan, optimize(plan.clone()), "{join_type}");
        }

        let mut plan = join(
            filter(scan("hist_t", timestamp_type()), seed()),
            aliased("hist_h", "h"),
            JoinType::LeftAnti,
            vec![ts_column("h.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        let LogicalPlan::Join(join) = &mut plan else {
            unreachable!()
        };
        join.null_aware = true;
        assert_eq!(plan, optimize(plan.clone()));
    }

    #[test]
    fn inexact_scan_filter_is_not_a_bound() {
        // `scan_with_filters` keeps the predicate only as an `Inexact` hint, so
        // the probe may still emit `t.ts = 500` and match `h.ts = 500`.
        let probe = LogicalPlanBuilder::scan_with_filters(
            "hist_t",
            provider_as_source(provider(timestamp_type(), hosts("hist_t"))),
            None,
            vec![seed()],
        )
        .unwrap()
        .build()
        .unwrap();
        let plan = join(
            probe,
            aliased("hist_d", "d"),
            JoinType::Inner,
            vec![ts_column("d.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        assert_eq!(vec![seed()], scan_filters(&plan, "hist_t"));
        assert_eq!(plan, optimize(plan.clone()));
    }

    #[test]
    fn exact_scan_filter_is_a_bound() {
        let probe = LogicalPlanBuilder::scan_with_filters(
            "hist_t",
            provider_as_source(provider_with_pushdown(
                timestamp_type(),
                hosts("hist_t"),
                TableProviderFilterPushDown::Exact,
            )),
            None,
            vec![seed()],
        )
        .unwrap()
        .build()
        .unwrap();
        let right = LogicalPlanBuilder::from(scan_with_pushdown(
            "hist_d",
            TableProviderFilterPushDown::Exact,
        ))
        .alias(TableReference::bare("d"))
        .unwrap()
        .build()
        .unwrap();
        let plan = join(
            probe,
            right,
            JoinType::Inner,
            vec![ts_column("d.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        let optimized = optimize(plan);
        assert_eq!(bound("d.ts"), bound_on_right_input(&optimized));

        // `Exact` lets `PushDownFilter` drop the enforcing filter, so the scan
        // filter itself has to stop the rule from inferring the bound again.
        let pushed = optimize_with_pushdown(optimized);
        assert!(
            scan_filters(&pushed, "hist_d").contains(&bound("hist_d.ts")),
            "{pushed}"
        );
        assert_eq!(pushed, optimize_with_pushdown(pushed.clone()));
    }

    #[test]
    fn fallible_join_condition_sibling_blocks_pruning() {
        let division = bin(
            bin(
                lit(10_i64),
                Operator::Divide,
                bin(
                    ts_column("hist_t.value"),
                    Operator::Minus,
                    ts_column("d.value"),
                ),
            ),
            Operator::Gt,
            lit(0_i64),
        );
        let plan = join(
            filter(scan("hist_t", timestamp_type()), seed()),
            aliased("hist_d", "d"),
            JoinType::Inner,
            vec![
                ts_column("hist_t.host").eq(ts_column("d.host")),
                division,
                ts_column("d.ts").lt_eq(ts_column("hist_t.ts")),
            ],
        );
        let LogicalPlan::Join(join) = &plan else {
            unreachable!()
        };
        assert!(
            join.filter.is_some(),
            "expected the division sibling in the join filter:\n{plan}"
        );
        assert_eq!(plan, optimize(plan.clone()));
    }

    #[test]
    fn fallible_join_key_blocks_pruning() {
        let mut plan = join(
            filter(scan("hist_t", timestamp_type()), seed()),
            aliased("hist_d", "d"),
            JoinType::Inner,
            vec![
                ts_column("hist_t.host").eq(ts_column("d.host")),
                ts_column("d.ts").lt_eq(ts_column("hist_t.ts")),
            ],
        );
        let LogicalPlan::Join(join) = &mut plan else {
            unreachable!()
        };
        join.on = vec![(
            datafusion_expr::cast(ts_column("hist_t.host"), DataType::Int64),
            datafusion_expr::cast(ts_column("d.host"), DataType::Int64),
        )];
        assert_eq!(plan, optimize(plan.clone()));
    }

    #[test]
    fn alias_wrapped_projection_still_prunes() {
        let right = LogicalPlanBuilder::from(scan("hist_d", timestamp_type()))
            .project(vec![
                ts_column("hist_d.ts"),
                ts_column("hist_d.host"),
                ts_column("hist_d.value").alias("v"),
                lit(1_i64).alias("one"),
            ])
            .unwrap()
            .alias(TableReference::bare("d"))
            .unwrap()
            .build()
            .unwrap();
        let plan = join(
            filter(scan("hist_t", timestamp_type()), seed()),
            right,
            JoinType::Inner,
            vec![ts_column("d.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        let optimized = optimize_with_pushdown(plan);
        assert!(
            scan_filters(&optimized, "hist_d").contains(&bound("hist_d.ts")),
            "{optimized}"
        );
    }

    // `SELECT DISTINCT ON (host) ... ORDER BY host, ts DESC` keeps `ts = 500`
    // of host `a`, while a `ts` filter below the distinct keeps `ts = 100`.
    fn distinct_on_right_input() -> LogicalPlan {
        let distinct = DistinctOn::try_new(
            vec![ts_column("hist_d.host")],
            vec![
                ts_column("hist_d.host"),
                ts_column("hist_d.ts"),
                ts_column("hist_d.value"),
            ],
            Some(vec![
                SortExpr::new(ts_column("hist_d.host"), true, false),
                SortExpr::new(ts_column("hist_d.ts"), false, true),
            ]),
            Arc::new(scan("hist_d", timestamp_type())),
        )
        .unwrap();
        LogicalPlanBuilder::from(LogicalPlan::Distinct(Distinct::On(distinct)))
            .alias(TableReference::bare("d"))
            .unwrap()
            .build()
            .unwrap()
    }

    #[test]
    fn distinct_on_right_input_blocks_pruning() {
        let plan = join(
            filter(scan("hist_t", timestamp_type()), seed()),
            distinct_on_right_input(),
            JoinType::Inner,
            vec![ts_column("d.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        let optimized = optimize_with_pushdown(plan);
        assert!(
            !plan_expressions(&optimized).contains(&bound("d.ts")),
            "a bound above `DISTINCT ON` would sink below it:\n{optimized}"
        );
        assert!(
            !scan_filters(&optimized, "hist_d").contains(&bound("hist_d.ts")),
            "the bound must not reach the `DISTINCT ON` scan:\n{optimized}"
        );
        assert_eq!(optimized, optimize_with_pushdown(optimized.clone()));
    }

    #[test]
    fn fallible_right_input_blocks_pruning() {
        let right = LogicalPlanBuilder::from(scan("hist_d", timestamp_type()))
            .project(vec![
                ts_column("hist_d.ts"),
                bin(ts_column("hist_d.value"), Operator::Divide, lit(0_i64)).alias("ratio"),
            ])
            .unwrap()
            .alias(TableReference::bare("d"))
            .unwrap()
            .build()
            .unwrap();
        let plan = join(
            filter(scan("hist_t", timestamp_type()), seed()),
            right,
            JoinType::Inner,
            vec![ts_column("d.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        assert_eq!(plan, optimize(plan.clone()));
    }

    fn duplicate_flat_name_right_input() -> LogicalPlan {
        let projection = Projection::try_new(
            vec![
                ts_column("hist_d.ts"),
                lit(timestamp(500)).alias("hist_d.ts"),
            ],
            Arc::new(scan("hist_d", timestamp_type())),
        )
        .unwrap();
        let flat_names: Vec<String> = projection
            .schema
            .iter()
            .map(|(qualifier, field)| qualified_name(qualifier, field.name()))
            .collect();
        assert_eq!(vec!["hist_d.ts", "hist_d.ts"], flat_names);
        LogicalPlanBuilder::from(LogicalPlan::Projection(projection))
            .alias(TableReference::bare("d"))
            .unwrap()
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn duplicate_flat_name_projection_blocks_pruning() {
        let ctx = context();
        let plan = join(
            filter(scan("hist_t", timestamp_type()), seed()),
            duplicate_flat_name_right_input(),
            JoinType::Inner,
            vec![ts_column("d.ts").lt_eq(ts_column("hist_t.ts"))],
        );
        assert_eq!(plan, optimize(plan.clone()));

        let optimized = optimize_with_pushdown(plan.clone());
        assert!(
            !plan_expressions(&optimized).contains(&bound("d.ts")),
            "a bound above the projection would be rewritten to `500 <= 409`:\n{optimized}"
        );
        assert!(
            !scan_filters(&optimized, "hist_d").contains(&bound("hist_d.ts")),
            "the bound must not reach the scan below the projection:\n{optimized}"
        );
        assert_eq!(optimized, optimize_with_pushdown(optimized.clone()));

        let expected = rows(&ctx, plan).await;
        assert!(!expected.is_empty(), "{expected:?}");
        assert_eq!(expected, rows(&ctx, optimized).await);
    }
}
