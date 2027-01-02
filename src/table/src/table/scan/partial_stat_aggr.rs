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

//! Answers scalar aggregates (or the metadata-proven part of a split scan)
//! from region metadata statistics.
//!
//! [`PartialStatAggrRule`] wraps a partial aggregate over a split region scan
//! in a [`PartialStatAggrExec`]: the scan is replaced by its residual scan, and
//! one synthesized partial-state row from metadata is merged into the final
//! aggregate once. When a complete scan's statistics are proven without a
//! residual split (for example, extrema-only proofs or all-NULL columns that
//! DataFusion's `AggregateStatistics` did not fold), the partial aggregate is
//! replaced directly by a zero-child in-memory state batch so later rules can
//! never penetrate to an empty residual scan.

use std::fmt;
use std::sync::Arc;

use datafusion_common::arrow::datatypes::{DataType, FieldRef, SchemaRef};
use datafusion_common::arrow::record_batch::RecordBatch;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, Result, ScalarValue};
use datafusion_datasource::memory::MemorySourceConfig;
use datafusion_execution::TaskContext;
use datafusion_expr::{AggregateUDF, Expr, Operator};
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;
use datafusion_physical_expr::expressions::NotExpr;
use datafusion_physical_expr::utils::split_disjunction;
use datafusion_physical_expr::{
    EquivalenceProperties, PhysicalExpr, ScalarFunctionExpr, split_conjunction,
};
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion_physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion_physical_plan::expressions::{Column, Literal};
use datafusion_physical_plan::filter::FilterExec;
use datafusion_physical_plan::projection::ProjectionExec;
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use futures::{StreamExt, stream};
use store_api::region_engine::{ExactValueStat, MetadataAggrStats};
use store_api::storage::{ColumnId, StatAggrKind};

use crate::table::scan::{RegionScanExec, TermSelectionRule};

/// Appends one synthesized partial-aggregate state batch from metadata to the
/// partial states produced by a wrapped residual scan.
///
/// Partition 0 emits `state_batch` after the wrapped plan's own batches. The
/// final aggregate merges all state rows, so the metadata statistics contribute
/// exactly once regardless of how many partitions the residual scan uses or
/// whether any residual partition emits rows.
#[derive(Debug)]
pub struct PartialStatAggrExec {
    input: Arc<dyn ExecutionPlan>,
    state_batch: RecordBatch,
    exact_rows: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl PartialStatAggrExec {
    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        state_batch: RecordBatch,
        exact_rows: Option<usize>,
    ) -> Result<Self> {
        let schema = input.schema();
        let state_batch = if state_batch.schema() == schema {
            state_batch
        } else {
            RecordBatch::try_new(schema.clone(), state_batch.columns().to_vec())?
        };
        let input_properties = input.properties();
        // The extra state row can differ from the input's rows, so the input's
        // ordering, equivalent values, uniqueness and partition keys do not hold.
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(
                input_properties.output_partitioning().partition_count(),
            ),
            input_properties.emission_type,
            input_properties.boundedness,
        ));
        Ok(Self {
            input,
            state_batch,
            exact_rows,
            properties,
        })
    }
}

impl DisplayAs for PartialStatAggrExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match self.exact_rows {
            Some(rows) => write!(f, "PartialStatAggrExec: exact_rows={rows}"),
            None => write!(
                f,
                "PartialStatAggrExec: state_rows={}",
                self.state_batch.num_rows()
            ),
        }
    }
}

impl ExecutionPlan for PartialStatAggrExec {
    fn name(&self) -> &str {
        "PartialStatAggrExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = <[_; 1]>::try_from(children).map_err(|_| {
            DataFusionError::Internal("PartialStatAggrExec requires exactly one child".to_string())
        })?;
        Ok(Arc::new(Self::try_new(
            input,
            self.state_batch.clone(),
            self.exact_rows,
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        if partition != 0 {
            return Ok(input);
        }
        let state = self.state_batch.clone();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.input.schema(),
            input.chain(stream::once(async move { Ok(state) })),
        )))
    }
}

/// An aggregate argument rebound through any intermediate projection back to
/// the underlying [`RegionScanExec`].
enum ResolvedArg {
    Literal(ScalarValue),
    ScanColumn {
        column_id: ColumnId,
        field: FieldRef,
    },
}

/// Rewrites ungrouped `COUNT`, `MIN`, and `MAX` aggregates over a region scan
/// when the region prepared metadata statistics.
#[derive(Debug)]
pub struct PartialStatAggrRule {
    classify_aggr: fn(&AggregateUDF) -> Option<StatAggrKind>,
}

fn is_phrase_function(name: &str) -> bool {
    common_base::tokenizer::phrase_function_tokenizer(name).is_some()
}

impl PartialStatAggrRule {
    /// Creates a rule using the engine's classifier for builtin `COUNT`, `MIN`,
    /// `MAX`, and their distributed state wrappers.
    pub fn new(classify_aggr: fn(&AggregateUDF) -> Option<StatAggrKind>) -> Self {
        Self { classify_aggr }
    }

    /// Returns the region scan under `input`, through at most one pure
    /// column/literal projection.
    fn region_scan(
        input: &Arc<dyn ExecutionPlan>,
    ) -> Option<(&RegionScanExec, Option<&ProjectionExec>)> {
        if let Some(scan) = input.downcast_ref::<RegionScanExec>() {
            return Some((scan, None));
        }
        let projection = input.downcast_ref::<ProjectionExec>()?;
        if !projection.expr().iter().all(|expr| {
            expr.expr.is::<Column>()
                || expr
                    .expr
                    .downcast_ref::<Literal>()
                    .is_some_and(|literal| !literal.value().is_null())
        }) {
            return None;
        }
        let scan = projection.input().downcast_ref::<RegionScanExec>()?;
        Some((scan, Some(projection)))
    }

    /// Returns the region scan under a filter that the scan's term count
    /// answers: `[empty projection] -> filter -> [projection] -> scan`, where
    /// the filter is exactly the `matches_term` leaves pushed into the scan
    /// and every aggregate argument is a literal. The projection under the
    /// filter is the one common subexpression elimination adds for a shared
    /// `lower(column)`.
    fn term_filtered_scan(aggregate: &AggregateExec) -> Option<&RegionScanExec> {
        if aggregate
            .aggr_expr()
            .iter()
            .any(|expr| expr.expressions().iter().any(|arg| !arg.is::<Literal>()))
        {
            return None;
        }
        let input = aggregate.input();
        let child = match input.downcast_ref::<ProjectionExec>() {
            Some(projection) if projection.expr().is_empty() => projection.input(),
            _ => input,
        };
        let filter = child.downcast_ref::<FilterExec>()?;
        if filter.fetch().is_some() {
            return None;
        }
        let mut chain = Vec::new();
        let mut plan = filter.input();
        let scan = loop {
            if let Some(scan) = plan.downcast_ref::<RegionScanExec>() {
                break scan;
            }
            // Only row-preserving operators may sit between the filter and
            // the scan.
            if !plan.is::<ProjectionExec>() && !plan.is::<RepartitionExec>() {
                return None;
            }
            chain.push(plan.as_ref());
            let [child] = plan.children()[..] else {
                return None;
            };
            plan = child;
        };
        Self::is_term_filter(scan, &chain, filter.predicate()).then_some(scan)
    }

    /// Whether `predicate` is the conjunction of the scan's term clauses with
    /// nothing else: any other condition would be dropped with the filter.
    /// Other pushed filters are applied by the scan itself.
    fn is_term_filter(
        scan: &RegionScanExec,
        chain: &[&dyn ExecutionPlan],
        predicate: &Arc<dyn PhysicalExpr>,
    ) -> bool {
        Self::term_filter_rest(&scan.request().filters, &scan.schema(), chain, predicate)
            .is_some_and(|rest| rest.is_empty())
    }

    /// Matches each term clause of `filters`, a possibly negated disjunction
    /// of `matches_term` calls, with its own conjunct of `predicate`, and
    /// returns the other conjuncts. Clauses and the calls within one match in
    /// any order. `schema` is the output of the scan `filters` were pushed to.
    pub(crate) fn term_filter_rest<'a>(
        filters: &[Expr],
        schema: &SchemaRef,
        chain: &[&dyn ExecutionPlan],
        predicate: &'a Arc<dyn PhysicalExpr>,
    ) -> Option<Vec<&'a Arc<dyn PhysicalExpr>>> {
        let mut clauses = Vec::new();
        for expr in filters {
            for expr in datafusion_expr::utils::split_conjunction(expr) {
                let (negated, expr) = match expr {
                    Expr::Not(inner) => (true, inner.as_ref()),
                    expr => (false, expr),
                };
                let calls: Option<Vec<_>> =
                    datafusion_expr::utils::split_binary(expr, Operator::Or)
                        .into_iter()
                        .map(|expr| match expr {
                            Expr::ScalarFunction(func)
                                if func.name() == "matches_term"
                                    || is_phrase_function(func.name()) =>
                            {
                                Some(func)
                            }
                            _ => None,
                        })
                        .collect();
                if let Some(calls) = calls {
                    clauses.push((negated, calls));
                }
            }
        }
        match_clauses(&clauses, predicate, |func, leaf| {
            Self::is_term_leaf(schema, chain, func, leaf)
        })
    }

    /// Whether the physical `predicate` is the logical `func`, which must be
    /// `matches_term(lower(column), literal)` or a registered phrase function
    /// `f(column, literal)` on a scan column.
    fn is_term_leaf(
        schema: &SchemaRef,
        chain: &[&dyn ExecutionPlan],
        func: &datafusion_expr::expr::ScalarFunction,
        predicate: &Arc<dyn PhysicalExpr>,
    ) -> bool {
        if is_phrase_function(func.name()) {
            return Self::is_phrase_leaf(schema, chain, func, predicate);
        }
        let [Expr::ScalarFunction(lower), Expr::Literal(term, _)] = func.args.as_slice() else {
            return false;
        };
        let [Expr::Column(column)] = lower.args.as_slice() else {
            return false;
        };
        let Some(physical) = predicate.downcast_ref::<ScalarFunctionExpr>() else {
            return false;
        };
        let [arg, literal] = physical.args() else {
            return false;
        };
        // `lower(column)` may be computed by a projection in the chain.
        let Some((arg, level)) = Self::source_expr(arg, chain, 0) else {
            return false;
        };
        let Some(physical_lower) = arg.downcast_ref::<ScalarFunctionExpr>() else {
            return false;
        };
        let [field] = physical_lower.args() else {
            return false;
        };
        let field = Self::source_expr(field, chain, level)
            .filter(|(_, level)| *level == chain.len())
            .and_then(|(field, _)| field.downcast_ref::<Column>());
        func.name() == "matches_term"
            && lower.name() == "lower"
            && physical.fun() == func.func.as_ref()
            && physical_lower.fun() == lower.func.as_ref()
            && field.is_some_and(|field| {
                field.name() == column.name
                    && schema.index_of(&column.name).ok() == Some(field.index())
            })
            && literal
                .downcast_ref::<Literal>()
                .is_some_and(|literal| !literal.value().is_null() && literal.value() == term)
    }

    /// Whether the physical `predicate` is `func`, a phrase function call
    /// `f(column, literal)` on a scan column.
    fn is_phrase_leaf(
        schema: &SchemaRef,
        chain: &[&dyn ExecutionPlan],
        func: &datafusion_expr::expr::ScalarFunction,
        predicate: &Arc<dyn PhysicalExpr>,
    ) -> bool {
        let [Expr::Column(column), Expr::Literal(phrase, _)] = func.args.as_slice() else {
            return false;
        };
        let Some(physical) = predicate.downcast_ref::<ScalarFunctionExpr>() else {
            return false;
        };
        let [field, literal] = physical.args() else {
            return false;
        };
        let field = Self::source_expr(field, chain, 0)
            .filter(|(_, level)| *level == chain.len())
            .and_then(|(field, _)| field.downcast_ref::<Column>());
        physical.fun() == func.func.as_ref()
            && field.is_some_and(|field| {
                field.name() == column.name
                    && schema.index_of(&column.name).ok() == Some(field.index())
            })
            && literal
                .downcast_ref::<Literal>()
                .is_some_and(|literal| !literal.value().is_null() && literal.value() == phrase)
    }

    /// Follows `expr`, evaluated on the output of `chain[level]`, down the
    /// chain while it is a column that a projection computes. Returns the
    /// expression and the level whose output it is evaluated on; the chain's
    /// length means the scan's output.
    pub(crate) fn source_expr<'a>(
        mut expr: &'a Arc<dyn PhysicalExpr>,
        chain: &[&'a dyn ExecutionPlan],
        mut level: usize,
    ) -> Option<(&'a Arc<dyn PhysicalExpr>, usize)> {
        while let Some(plan) = chain.get(level) {
            if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
                let Some(column) = expr.downcast_ref::<Column>() else {
                    break;
                };
                let projected = projection.expr().get(column.index())?;
                if projected.alias != column.name() {
                    return None;
                }
                expr = &projected.expr;
            }
            level += 1;
        }
        Some((expr, level))
    }

    /// Replaces the region scan at the bottom of a single-child chain.
    pub(crate) fn replace_scan(
        plan: &Arc<dyn ExecutionPlan>,
        residual: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if plan.is::<RegionScanExec>() {
            return Ok(residual);
        }
        let [child] = plan.children()[..] else {
            return Err(DataFusionError::Internal(
                "statistics split expects a single-child chain".to_string(),
            ));
        };
        let child = Self::replace_scan(child, residual)?;
        plan.clone().replace_children(
            vec![child],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn resolve_arg(
        arg: &Arc<dyn PhysicalExpr>,
        input_schema: &SchemaRef,
        projection: Option<&ProjectionExec>,
        scan: &RegionScanExec,
    ) -> Option<ResolvedArg> {
        if let Some(literal) = arg.downcast_ref::<Literal>() {
            return Some(ResolvedArg::Literal(literal.value().clone()));
        }
        let column = arg.downcast_ref::<Column>()?;
        let input_field = input_schema.fields().get(column.index())?;
        if input_field.name() != column.name() {
            return None;
        }
        let scan_column = match projection {
            Some(proj) => {
                let proj_expr = proj.expr().get(column.index())?;
                if proj_expr.alias != column.name() {
                    return None;
                }
                if let Some(literal) = proj_expr.expr.downcast_ref::<Literal>() {
                    return Some(ResolvedArg::Literal(literal.value().clone()));
                }
                proj_expr.expr.downcast_ref::<Column>()?
            }
            None => column,
        };
        let scan_schema = scan.schema();
        let scan_field = scan_schema.fields().get(scan_column.index())?.clone();
        if scan_field.name() != scan_column.name() {
            return None;
        }
        let column_id = scan.column_id_by_name(scan_field.name())?;
        Some(ResolvedArg::ScanColumn {
            column_id,
            field: scan_field,
        })
    }

    fn synthesize_expr_state(
        &self,
        expr: &AggregateFunctionExpr,
        state_field: &FieldRef,
        input_schema: &SchemaRef,
        projection: Option<&ProjectionExec>,
        scan: &RegionScanExec,
        stats: &MetadataAggrStats,
    ) -> Option<ScalarValue> {
        if expr.is_distinct() || !expr.order_bys().is_empty() {
            return None;
        }
        let kind = (self.classify_aggr)(expr.fun())?;
        let resolved: Vec<ResolvedArg> = expr
            .expressions()
            .iter()
            .map(|arg| Self::resolve_arg(arg, input_schema, projection, scan))
            .collect::<Option<Vec<_>>>()?;

        match kind {
            StatAggrKind::Count => {
                let exact_rows = stats.exact_rows?;
                let non_null_rows = if resolved.iter().all(|arg| match arg {
                    ResolvedArg::Literal(val) => !val.is_null(),
                    ResolvedArg::ScanColumn { field, .. } => !field.is_nullable(),
                }) {
                    exact_rows
                } else if let [ResolvedArg::ScanColumn { column_id, .. }] = resolved.as_slice() {
                    let null_count = stats.columns.get(column_id)?.null_count?;
                    exact_rows.checked_sub(null_count)?
                } else {
                    return None;
                };
                if state_field.data_type() != &DataType::Int64 {
                    return None;
                }
                let count = i64::try_from(non_null_rows).ok()?;
                Some(ScalarValue::Int64(Some(count)))
            }
            StatAggrKind::Min | StatAggrKind::Max => {
                let [ResolvedArg::ScanColumn { column_id, .. }] = resolved.as_slice() else {
                    return None;
                };
                let col_stats = stats.columns.get(column_id)?;
                let value_stat = match kind {
                    StatAggrKind::Min => &col_stats.min_value,
                    StatAggrKind::Max => &col_stats.max_value,
                    StatAggrKind::Count => unreachable!(),
                };
                match value_stat {
                    ExactValueStat::Absent => None,
                    ExactValueStat::AllNull => {
                        if !state_field.is_nullable() {
                            return None;
                        }
                        ScalarValue::try_from(state_field.data_type()).ok()
                    }
                    ExactValueStat::Value(val) => (!val.is_null()
                        && &val.data_type() == state_field.data_type())
                    .then(|| val.clone()),
                }
            }
        }
    }

    fn build_state_batch(
        &self,
        aggregate: &AggregateExec,
        projection: Option<&ProjectionExec>,
        scan: &RegionScanExec,
        stats: &MetadataAggrStats,
        partial_schema: &SchemaRef,
    ) -> Result<Option<RecordBatch>> {
        if partial_schema.fields().len() != aggregate.aggr_expr().len() {
            return Ok(None);
        }
        let input_schema = aggregate.input_schema();
        let mut scalars = Vec::with_capacity(aggregate.aggr_expr().len());
        for (expr, state_field) in aggregate
            .aggr_expr()
            .iter()
            .zip(partial_schema.fields().iter())
        {
            let Some(scalar) = self.synthesize_expr_state(
                expr,
                state_field,
                &input_schema,
                projection,
                scan,
                stats,
            ) else {
                return Ok(None);
            };
            scalars.push(scalar);
        }
        let columns = scalars
            .into_iter()
            .map(|scalar| scalar.to_array_of_size(1))
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(RecordBatch::try_new(partial_schema.clone(), columns)?))
    }

    fn partial(
        aggregate: &AggregateExec,
        input: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<AggregateExec>> {
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            aggregate.group_expr().clone(),
            aggregate.aggr_expr().to_vec(),
            aggregate.filter_expr().to_vec(),
            input,
            aggregate.input_schema(),
        )?))
    }

    fn finish_mode(
        aggregate: &AggregateExec,
        partial_plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if aggregate.mode() == &AggregateMode::Partial {
            return Ok(partial_plan);
        }
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            aggregate.group_expr().clone(),
            aggregate.aggr_expr().to_vec(),
            aggregate.filter_expr().to_vec(),
            partial_plan,
            aggregate.input_schema(),
        )?))
    }

    fn rewrite(&self, plan: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
        let Some(aggregate) = plan.downcast_ref::<AggregateExec>() else {
            return Ok(Transformed::no(plan));
        };
        if !matches!(
            aggregate.mode(),
            AggregateMode::Partial | AggregateMode::Single | AggregateMode::SinglePartitioned
        ) || !aggregate.group_expr().is_empty()
            || aggregate.aggr_expr().is_empty()
            || aggregate.filter_expr().iter().any(Option::is_some)
        {
            return Ok(Transformed::no(plan));
        }

        let input = aggregate.input();
        let (scan, projection) = if let Some(scan) = Self::term_filtered_scan(aggregate) {
            (scan, None)
        } else if let Some(pair) = Self::region_scan(input) {
            pair
        } else {
            return Ok(Transformed::no(plan));
        };

        if let Some(split_stats) = scan.peek_statistics_split_stats() {
            let probe_partial = Self::partial(aggregate, input.clone())?;
            let partial_schema = probe_partial.schema();
            let Some(state_batch) =
                self.build_state_batch(aggregate, projection, scan, &split_stats, &partial_schema)?
            else {
                return Ok(Transformed::no(plan));
            };
            // Pre-validate final-aggregate construction before consuming the
            // shared scanner's one-shot split.
            if aggregate.mode() != &AggregateMode::Partial {
                let probe_wrapped: Arc<dyn ExecutionPlan> = Arc::new(PartialStatAggrExec::try_new(
                    probe_partial,
                    state_batch.clone(),
                    split_stats.exact_rows,
                )?);
                let _ = Self::finish_mode(aggregate, probe_wrapped)?;
            }

            let Some((taken_stats, residual)) = scan.take_statistics_split()? else {
                return Ok(Transformed::no(plan));
            };
            debug_assert_eq!(taken_stats, split_stats);
            let residual_input = TermSelectionRule::select_residual(
                Self::replace_scan(input, Arc::new(residual))?,
                &scan.request().filters,
            )?;
            let wrapped: Arc<dyn ExecutionPlan> = Arc::new(PartialStatAggrExec::try_new(
                Self::partial(aggregate, residual_input)?,
                state_batch,
                taken_stats.exact_rows,
            )?);
            return Ok(Transformed::yes(Self::finish_mode(aggregate, wrapped)?));
        }

        if let Some(complete_stats) = scan.peek_complete_metadata_aggr_stats() {
            let partial_schema = Self::partial(aggregate, input.clone())?.schema();
            let Some(state_batch) = self.build_state_batch(
                aggregate,
                projection,
                scan,
                &complete_stats,
                &partial_schema,
            )?
            else {
                return Ok(Transformed::no(plan));
            };
            // Replace the partial phase directly with a zero-child memory source
            // rather than an empty residual scan, so `AggregateStatistics` can
            // never traverse down to an empty residual and drop `state_batch`.
            let state_source: Arc<dyn ExecutionPlan> =
                MemorySourceConfig::try_new_exec(&[vec![state_batch]], partial_schema, None)?;
            return Ok(Transformed::yes(Self::finish_mode(
                aggregate,
                state_source,
            )?));
        }

        Ok(Transformed::no(plan))
    }
}

impl PhysicalOptimizerRule for PartialStatAggrRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| self.rewrite(plan)).data()
    }

    fn name(&self) -> &str {
        "partial_stat_aggr"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Matches each of `clauses`, a possibly negated disjunction of leaves, with
/// its own conjunct of `predicate` and returns the other conjuncts. Clauses
/// and the leaves within one match in any order, but a leaf only matches
/// within its own clause. Returns `None` if a clause has no match or no
/// clause is positive.
fn match_clauses<'a, L>(
    clauses: &[(bool, Vec<L>)],
    predicate: &'a Arc<dyn PhysicalExpr>,
    leaf_matches: impl Fn(&L, &Arc<dyn PhysicalExpr>) -> bool,
) -> Option<Vec<&'a Arc<dyn PhysicalExpr>>> {
    if clauses.iter().all(|(negated, _)| *negated) {
        return None;
    }
    let conjuncts = split_conjunction(predicate);
    let mut used = vec![false; conjuncts.len()];
    for (negated, leaves) in clauses {
        let found = conjuncts.iter().enumerate().position(|(i, conjunct)| {
            let clause = match conjunct.downcast_ref::<NotExpr>() {
                Some(not) if *negated => not.arg(),
                None if !negated => *conjunct,
                _ => return false,
            };
            let disjuncts = split_disjunction(clause);
            if used[i] || disjuncts.len() != leaves.len() {
                return false;
            }
            let mut taken = vec![false; disjuncts.len()];
            leaves.iter().all(|leaf| {
                let found = disjuncts
                    .iter()
                    .enumerate()
                    .position(|(j, expr)| !taken[j] && leaf_matches(leaf, expr));
                found.map(|j| taken[j] = true).is_some()
            })
        })?;
        used[found] = true;
    }
    Some(
        conjuncts
            .into_iter()
            .zip(used)
            .filter_map(|(conjunct, used)| (!used).then_some(conjunct))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::prelude::SessionContext;
    use datafusion_common::arrow::array::{ArrayRef, AsArray, Int64Array};
    use datafusion_common::arrow::datatypes::{Field, Int64Type, Schema};
    use datafusion_common::{Constraint, Constraints};
    use datafusion_physical_expr::{AcrossPartitions, ConstExpr, PhysicalSortExpr};

    use super::*;

    #[derive(Debug)]
    struct InputWithProperties(Arc<PlanProperties>);

    impl DisplayAs for InputWithProperties {
        fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "InputWithProperties")
        }
    }

    impl ExecutionPlan for InputWithProperties {
        fn name(&self) -> &str {
            "InputWithProperties"
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.0
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        fn apply_expressions(
            &self,
            _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
        ) -> Result<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            assert!(children.is_empty());
            Ok(self)
        }

        fn execute(&self, _: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
            unreachable!("the test only inspects plan properties")
        }
    }

    #[test]
    fn test_partial_stat_aggr_exec_recomputes_child_properties() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("c", DataType::Int64, false),
        ]));
        let state_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![10])) as ArrayRef,
                Arc::new(Int64Array::from(vec![20])) as ArrayRef,
                Arc::new(Int64Array::from(vec![30])) as ArrayRef,
            ],
        )
        .unwrap();
        let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let b: Arc<dyn PhysicalExpr> = Arc::new(Column::new("b", 1));
        let c: Arc<dyn PhysicalExpr> = Arc::new(Column::new("c", 2));
        let ordering = PhysicalSortExpr::new(a.clone(), Default::default());
        let constraints = Constraints::new_unverified(vec![Constraint::Unique(vec![0])]);
        let mut equivalence =
            EquivalenceProperties::new_with_orderings(schema.clone(), [[ordering]]);
        equivalence.add_equal_conditions(a.clone(), b).unwrap();
        equivalence
            .add_constants([ConstExpr::new(c, AcrossPartitions::Uniform(None))])
            .unwrap();
        equivalence.set_constraints(constraints.clone());

        let input = |partitions| {
            let partitioning = Partitioning::Hash(vec![a.clone()], partitions);
            let input = Arc::new(InputWithProperties(Arc::new(PlanProperties::new(
                equivalence.clone(),
                partitioning.clone(),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ))));
            let properties = input.properties();
            let equivalence = properties.equivalence_properties();
            assert!(properties.output_ordering().is_some());
            assert_eq!(
                equivalence
                    .eq_group()
                    .get_equivalence_class(&a)
                    .unwrap()
                    .len(),
                2
            );
            assert_eq!(equivalence.constants().len(), 1);
            assert_eq!(equivalence.constraints(), &constraints);
            assert_eq!(properties.output_partitioning(), &partitioning);
            input
        };
        let assert_wrapped = |plan: &dyn ExecutionPlan, partitions| {
            let properties = plan.properties();
            let equivalence = properties.equivalence_properties();
            assert_eq!(plan.schema(), schema);
            assert!(
                matches!(properties.output_partitioning(), Partitioning::UnknownPartitioning(n) if *n == partitions)
            );
            assert!(properties.output_ordering().is_none());
            assert!(equivalence.eq_group().is_empty());
            assert!(equivalence.constants().is_empty());
            assert!(equivalence.constraints().is_empty());
        };

        let plan = Arc::new(PartialStatAggrExec::try_new(input(2), state_batch, Some(10)).unwrap());
        assert_wrapped(plan.as_ref(), 2);
        let replaced = plan
            .replace_children(
                vec![input(3)],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .unwrap();
        assert_wrapped(replaced.as_ref(), 3);
    }

    #[test]
    fn test_match_clauses_groups_leaves_by_clause() {
        use datafusion_physical_expr::expressions::{BinaryExpr, not};

        let leaf = |name: &str| -> Arc<dyn PhysicalExpr> { Arc::new(Column::new(name, 0)) };
        let binary = |left, op, right| -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(left, op, right))
        };
        let or = |left, right| binary(left, datafusion_expr::Operator::Or, right);
        let and = |left, right| binary(left, datafusion_expr::Operator::And, right);
        let rest = |clauses: &[(bool, Vec<&str>)], predicate: &Arc<dyn PhysicalExpr>| {
            match_clauses(clauses, predicate, |name, expr| {
                expr.downcast_ref::<Column>()
                    .is_some_and(|column| column.name() == *name)
            })
            .map(|rest| {
                rest.iter()
                    .map(|expr| expr.downcast_ref::<Column>().unwrap().name().to_string())
                    .collect::<Vec<_>>()
            })
        };
        let matches = |clauses: &[(bool, Vec<&str>)], predicate: &Arc<dyn PhysicalExpr>| {
            rest(clauses, predicate).is_some_and(|rest| rest.is_empty())
        };
        // (a OR b) AND c
        let clauses = [(false, vec!["a", "b"]), (false, vec!["c"])];
        assert!(matches(&clauses, &and(leaf("c"), or(leaf("b"), leaf("a")))));
        // Same leaves, other clauses.
        assert!(!matches(
            &clauses,
            &and(leaf("a"), or(leaf("b"), leaf("c")))
        ));
        assert!(!matches(
            &clauses,
            &or(leaf("a"), and(leaf("b"), leaf("c")))
        ));
        // Polarity is part of the clause.
        let negated = [(false, vec!["a"]), (true, vec!["b", "c"])];
        assert!(matches(
            &negated,
            &and(not(or(leaf("c"), leaf("b"))).unwrap(), leaf("a"))
        ));
        assert!(!matches(
            &negated,
            &and(
                leaf("a"),
                or(not(leaf("b")).unwrap(), not(leaf("c")).unwrap())
            )
        ));
        // A posting complement would include NULL rows.
        assert!(!matches(&[(true, vec!["a"])], &not(leaf("a")).unwrap()));
        // Conjuncts outside the clauses are returned.
        assert_eq!(
            rest(
                &clauses,
                &and(and(leaf("x"), or(leaf("b"), leaf("a"))), leaf("c"))
            ),
            Some(vec!["x".to_string()])
        );
        assert_eq!(rest(&clauses, &and(leaf("x"), leaf("c"))), None);
    }

    #[tokio::test]
    async fn test_metadata_rows_merge_into_one_state_row() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("count", DataType::Int64, true),
            Field::new("min_ts", DataType::Int64, true),
            Field::new("max_ts", DataType::Int64, true),
        ]));
        let state = |count: i64, min_ts: i64, max_ts: i64| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![count])),
                    Arc::new(Int64Array::from(vec![min_ts])),
                    Arc::new(Int64Array::from(vec![max_ts])),
                ],
            )
            .unwrap()
        };
        // The last partition emits no state row.
        let input = MemorySourceConfig::try_new_exec(
            &[vec![state(5, 100, 500)], vec![state(7, 200, 900)], vec![]],
            schema.clone(),
            None,
        )
        .unwrap();
        let plan =
            Arc::new(PartialStatAggrExec::try_new(input, state(10, 50, 800), Some(10)).unwrap());
        let ctx = SessionContext::new();
        let mut states = Vec::new();
        for partition in 0..3 {
            let batches = datafusion::physical_plan::common::collect(
                plan.execute(partition, ctx.task_ctx()).unwrap(),
            )
            .await
            .unwrap();
            states.push(
                batches
                    .iter()
                    .flat_map(|batch| {
                        let counts = batch.column(0).as_primitive::<Int64Type>().values();
                        let mins = batch.column(1).as_primitive::<Int64Type>().values();
                        let maxs = batch.column(2).as_primitive::<Int64Type>().values();
                        (0..batch.num_rows()).map(move |i| (counts[i], mins[i], maxs[i]))
                    })
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(
            states,
            [
                vec![(5, 100, 500), (10, 50, 800)],
                vec![(7, 200, 900)],
                vec![]
            ]
        );
    }
}
