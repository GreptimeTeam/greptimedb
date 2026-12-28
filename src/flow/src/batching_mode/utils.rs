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

//! some utils for helping with batching mode

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use catalog::CatalogManagerRef;
use common_error::ext::BoxedError;
use common_function::aggrs::aggr_wrapper::get_aggr_func;
use common_telemetry::debug;
use datafusion::arrow::datatypes::DataType as ArrowDataType;
use datafusion::datasource::DefaultTableSource;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::Expr;
use datafusion::sql::unparser::Unparser;
use datafusion_common::tree_node::{
    Transformed, TreeNode as _, TreeNodeRecursion, TreeNodeRewriter, TreeNodeVisitor,
};
use datafusion_common::{
    Column, DFSchema, DataFusionError, NullEquality, ScalarValue, TableReference,
};
use datafusion_expr::logical_plan::{Aggregate, TableScanBuilder};
use datafusion_expr::{
    Distinct, ExprSchemable, JoinType, LogicalPlan, LogicalPlanBuilder, Operator, Projection, and,
    binary_expr, bitwise_and, bitwise_or, bitwise_xor, is_null, or, when,
};
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::{ColumnSchema, SchemaRef};
use promql_parser::parser::{Expr as PromExpr, LabelModifier, token};
use query::QueryEngineRef;
use query::parser::{DEFAULT_LOOKBACK_STRING, PromQuery, QueryLanguageParser, QueryStatement};
use session::context::QueryContextRef;
use snafu::{OptionExt, ResultExt, ensure};
use sql::parser::{ParseOptions, ParserContext};
use sql::statements::statement::Statement;
use sql::statements::tql::Tql;
use table::TableRef;
use table::table::adapter::DfTableProviderAdapter;

use crate::adapter::{AUTO_CREATED_PLACEHOLDER_TS_COL, AUTO_CREATED_UPDATE_AT_TS_COL};
use crate::df_optimizer::apply_df_optimizer;
use crate::error::{DatafusionSnafu, ExternalSnafu, InvalidQuerySnafu, TableNotFoundSnafu};
use crate::{Error, TableName};

#[cfg(test)]
mod test;

/// Describes how one aggregate output field should be merged with the
/// corresponding existing field in the sink table.
///
/// `output_field_name` is the final output/sink schema field name produced by
/// the delta plan and read from the sink table. It is not a DataFusion `Column`
/// reference. It may contain dots or other non-identifier characters when the
/// query keeps DataFusion's raw aggregate output name, e.g.
/// `max(numbers_with_ts.number)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncrementalAggregateMergeColumn {
    /// Delta-plan field containing the aggregate result/state column. Repeated
    /// projections intentionally share this field while using distinct outputs.
    pub input_field_name: String,
    /// Final output/sink field name for the aggregate result/state column.
    ///
    pub output_field_name: String,
    pub merge_op: IncrementalAggregateMergeOp,
}

impl IncrementalAggregateMergeColumn {
    /// Create a new merge column whose delta and output fields have the same name.
    pub fn new(output_field_name: String, merge_op: IncrementalAggregateMergeOp) -> Self {
        Self {
            input_field_name: output_field_name.clone(),
            output_field_name,
            merge_op,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IncrementalAggregateMergeOp {
    Sum,
    Min,
    Max,
    BoolAnd,
    BoolOr,
    BitAnd,
    BitOr,
    BitXor,
    StateDeltaMerge {
        function_name: &'static str,
        params: Vec<Expr>,
    },
}

/// Analysis result for an incremental aggregate plan.
///
/// `group_key_names` and each merge column's `output_field_name` are final
/// output/sink schema field names used to project both the delta plan and the
/// sink table before the left-join merge. They are not DataFusion logical-plan
/// `Column` references; callers must attach qualifiers structurally instead of
/// formatting qualified names as strings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncrementalAggregateAnalysis {
    /// Final output/sink field names for group keys used as merge join keys.
    pub group_key_names: Vec<String>,
    pub merge_columns: Vec<IncrementalAggregateMergeColumn>,
    /// Literal output fields that can be passed through from the delta plan.
    pub literal_columns: Vec<String>,
    /// Final output field order from the original aggregate plan.
    pub output_field_names: Vec<String>,
    pub unsupported_exprs: Vec<String>,
}

fn unqualified_col(name: impl Into<String>) -> Expr {
    Expr::Column(Column::from_name(name.into()))
}

fn qualified_col(qualifier: &str, name: impl Into<String>) -> Expr {
    Expr::Column(Column::new(Some(qualifier), name.into()))
}

fn qualified_column(qualifier: &str, name: impl Into<String>) -> Column {
    Column::new(Some(qualifier), name.into())
}

fn find_group_key_names(plan: &LogicalPlan) -> Result<Vec<String>, Error> {
    let mut group_finder = FindGroupByFinalName::default();
    plan.visit(&mut group_finder)
        .with_context(|_| DatafusionSnafu {
            context: format!("Failed to inspect group-by columns from logical plan: {plan:?}"),
        })?;

    let mut group_key_names = group_finder
        .get_group_expr_names()
        .unwrap_or_default()
        .into_iter()
        .collect::<Vec<_>>();
    group_key_names.sort();
    Ok(group_key_names)
}

fn has_grouping_set(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate(aggregate) => aggregate
            .group_expr
            .iter()
            .any(|expr| matches!(expr, Expr::GroupingSet(_))),
        _ => plan.inputs().into_iter().any(has_grouping_set),
    }
}

fn has_aggregate(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate(_) => true,
        _ => plan.inputs().into_iter().any(has_aggregate),
    }
}

fn peel_subquery_aliases(mut plan: &LogicalPlan) -> &LogicalPlan {
    while let LogicalPlan::SubqueryAlias(alias) = plan {
        plan = alias.input.as_ref();
    }
    plan
}

fn extract_incremental_aggregate(plan: &LogicalPlan) -> Result<Option<&Aggregate>, String> {
    // Supported final shape: optional output Projection directly over one
    // Aggregate. Post-aggregate filters (HAVING), ordering, limits,
    // distinct/window/union/extension nodes are intentionally not accepted.
    let plan = match plan {
        LogicalPlan::Projection(projection) => projection.input.as_ref(),
        _ => plan,
    };

    match plan {
        LogicalPlan::Aggregate(aggregate) => {
            check_input_plan_shape(aggregate.input.as_ref())?;
            Ok(Some(aggregate))
        }
        LogicalPlan::Filter(filter) if has_aggregate(filter.input.as_ref()) => Err(
            "unsupported post-aggregate filter (HAVING) in incremental aggregate rewrite"
                .to_string(),
        ),
        _ if has_aggregate(plan) => Err(
            "unsupported post-aggregate plan shape in incremental aggregate rewrite".to_string(),
        ),
        _ => Ok(None),
    }
}

/// Supported aggregate input shape: row-level filters stacked over a single
/// table scan, where `SubqueryAlias` is a transparent wrapper for
/// `FROM table AS alias`.
///
/// A flow can legitimately stack several `Filter` layers: its own retained
/// predicate (`EXPIRE AFTER`) and the user's `WHERE` each become one, because
/// `AddFilterRewriter` reaches the scan first and stacks its predicate above it.
/// Stacked row-level predicates are one conjunction over the same rows, which is
/// what the incremental rewrite needs from its delta input.
fn check_input_plan_shape(plan: &LogicalPlan) -> Result<(), String> {
    let mut plan = plan;
    loop {
        plan = peel_subquery_aliases(plan);
        match plan {
            LogicalPlan::TableScan(_) => return Ok(()),
            LogicalPlan::Filter(filter) => plan = filter.input.as_ref(),
            _ => {
                return Err(
                    "unsupported aggregate input plan shape in incremental aggregate rewrite"
                        .to_string(),
                );
            }
        }
    }
}

#[derive(Debug, Default)]
struct OutputProjectionInfo {
    has_top_level_projection: bool,
    /// Aggregate expression name and projected output field, in projection order.
    aggregate_outputs: Vec<(String, String)>,
    literal_columns: HashSet<String>,
    output_field_names: Vec<String>,
}

impl OutputProjectionInfo {
    fn output_field_name_set(&self) -> HashSet<String> {
        self.output_field_names.iter().cloned().collect()
    }

    fn duplicate_output_names(&self) -> Vec<String> {
        let mut seen = HashSet::new();
        let mut duplicates = BTreeSet::new();
        for name in &self.output_field_names {
            if !seen.insert(name.clone()) {
                duplicates.insert(name.clone());
            }
        }
        duplicates.into_iter().collect()
    }
}

fn collect_output_projection_info(plan: &LogicalPlan) -> OutputProjectionInfo {
    let mut projection_info = OutputProjectionInfo {
        has_top_level_projection: matches!(plan, LogicalPlan::Projection(_)),
        output_field_names: plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect(),
        ..Default::default()
    };

    if let LogicalPlan::Projection(projection) = plan {
        for expr in &projection.expr {
            match expr {
                Expr::Alias(alias) => {
                    // Only a direct aggregate output column has the same
                    // merge semantics as the original resolver. In particular,
                    // do not mine aggregate columns through CAST/TryCast or
                    // other output wrappers.
                    let alias_name = alias.name.clone();
                    if let Expr::Column(column) = alias.expr.as_ref() {
                        projection_info
                            .aggregate_outputs
                            .push((column.name.clone(), alias_name));
                    } else if let Expr::Alias(inner_alias) = alias.expr.as_ref()
                        && inner_alias.name.eq_ignore_ascii_case("count(*)")
                        && let Expr::Column(column) = inner_alias.expr.as_ref()
                    {
                        projection_info
                            .aggregate_outputs
                            .push((column.name.clone(), alias_name));
                    } else if is_passthrough_output_column(&alias_name, alias.expr.as_ref()) {
                        projection_info.literal_columns.insert(alias_name);
                    }
                }
                Expr::Column(col) => {
                    projection_info
                        .aggregate_outputs
                        .push((col.name.clone(), col.name.clone()));
                }
                Expr::Literal(_, _) => {
                    projection_info
                        .literal_columns
                        .insert(expr.qualified_name().1);
                }
                _ => {}
            }
        }
    }

    if projection_info
        .output_field_names
        .iter()
        .any(|name| name == AUTO_CREATED_PLACEHOLDER_TS_COL)
    {
        projection_info
            .literal_columns
            .insert(AUTO_CREATED_PLACEHOLDER_TS_COL.to_string());
    }

    projection_info
}

fn is_passthrough_output_column(alias_name: &str, expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(_, _))
        || match alias_name {
            AUTO_CREATED_UPDATE_AT_TS_COL => expr == &datafusion::prelude::now(),
            AUTO_CREATED_PLACEHOLDER_TS_COL => is_literal_or_cast_literal(expr),
            _ => false,
        }
}

fn is_literal_or_cast_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_, _) => true,
        Expr::Cast(cast) => is_literal_or_cast_literal(cast.expr.as_ref()),
        Expr::TryCast(cast) => is_literal_or_cast_literal(cast.expr.as_ref()),
        _ => false,
    }
}

fn merge_op_for_aggregate_expr(
    aggr_expr: &Expr,
    input_schema: &DFSchema,
) -> Result<IncrementalAggregateMergeOp, String> {
    let Some(aggr_func) = get_aggr_func(aggr_expr) else {
        return Err(aggr_expr.to_string());
    };
    if aggr_func.params.distinct {
        return Err(format!("unsupported DISTINCT aggregate: {aggr_expr}"));
    }
    if !aggr_func.params.order_by.is_empty() {
        return Err(format!("unsupported aggregate ORDER BY: {aggr_expr}"));
    }
    if aggr_func.params.null_treatment.is_some() {
        return Err(format!("unsupported aggregate NULL treatment: {aggr_expr}"));
    }

    let state_delta_merge = |function_name, params| {
        Ok(IncrementalAggregateMergeOp::StateDeltaMerge {
            function_name,
            params,
        })
    };
    match aggr_func.func.name().to_ascii_lowercase().as_str() {
        "sum" | "count" => Ok(IncrementalAggregateMergeOp::Sum),
        "min" => Ok(IncrementalAggregateMergeOp::Min),
        "max" => Ok(IncrementalAggregateMergeOp::Max),
        "bool_and" => Ok(IncrementalAggregateMergeOp::BoolAnd),
        "bool_or" => Ok(IncrementalAggregateMergeOp::BoolOr),
        "bit_and" => Ok(IncrementalAggregateMergeOp::BitAnd),
        "bit_or" => Ok(IncrementalAggregateMergeOp::BitOr),
        "bit_xor" => Ok(IncrementalAggregateMergeOp::BitXor),
        // Preserve state-family parameters; value coercion is handled by the aggregate.
        "avg_state" if aggr_func.params.args.len() == 1 => {
            state_delta_merge("__avg_state_delta_merge", vec![])
        }
        "hll" if aggr_func.params.args.len() == 1 => state_delta_merge("__hll_delta_merge", vec![]),
        "stddev_pop_state" if aggr_func.params.args.len() == 1 => {
            state_delta_merge("__stddev_pop_state_delta_merge", vec![])
        }
        "uddsketch_state" if aggr_func.params.args.len() == 3 => {
            let [bucket_size, error_rate, _] = aggr_func.params.args.as_slice() else {
                unreachable!();
            };
            if !matches!(bucket_size, Expr::Literal(ScalarValue::Int64(Some(_)), _))
                || !matches!(error_rate, Expr::Literal(ScalarValue::Float64(Some(_)), _))
            {
                return Err(aggr_expr.to_string());
            }
            state_delta_merge(
                "__uddsketch_state_delta_merge",
                vec![bucket_size.clone(), error_rate.clone()],
            )
        }
        // AVG's binary merge form is admitted because its state argument is
        // already the aggregate result stored by the sink.
        "avg_merge"
            if aggr_func.params.args.len() == 1
                && aggr_func.params.args[0].get_type(input_schema).ok()
                    == Some(ArrowDataType::Binary) =>
        {
            state_delta_merge("__avg_state_delta_merge", vec![])
        }
        _ => Err(aggr_expr.to_string()),
    }
}

fn resolve_aggregate_output_fields(
    aggr_expr: &Expr,
    projection_info: &OutputProjectionInfo,
    output_field_name_set: &HashSet<String>,
) -> Vec<(String, String)> {
    // qualified_name() returns (Option<String>, String) where the second
    // element is the unqualified column/alias name. This relies on
    // DataFusion's internal naming convention: aggregate expressions
    // emit a column named after the aggregate itself (e.g. "SUM(x)").
    // Keep every matching projection occurrence because DataFusion can share
    // one aggregate input field for identical expressions.
    let raw_name = aggr_expr.qualified_name().1;
    if projection_info.has_top_level_projection {
        projection_info
            .aggregate_outputs
            .iter()
            .filter(|(input_name, _)| input_name == &raw_name)
            .cloned()
            .collect()
    } else if output_field_name_set.contains(&raw_name) {
        vec![(raw_name.clone(), raw_name)]
    } else {
        vec![]
    }
}

fn find_uncovered_output_fields(
    projection_info: &OutputProjectionInfo,
    group_key_names: &[String],
    merge_columns: &[IncrementalAggregateMergeColumn],
) -> Vec<String> {
    let group_key_names = group_key_names.iter().cloned().collect::<HashSet<_>>();
    let merge_column_names = merge_columns
        .iter()
        .map(|c| c.output_field_name.clone())
        .collect::<HashSet<_>>();

    projection_info
        .output_field_names
        .iter()
        .filter(|name| {
            !group_key_names.contains(*name)
                && !merge_column_names.contains(*name)
                && !projection_info.literal_columns.contains(*name)
                // Auto-created sink columns injected by ColumnMatcherRewriter
                // are not part of the original aggregate semantics and must
                // not prevent incremental aggregate rewrites.
                && name.as_str() != AUTO_CREATED_UPDATE_AT_TS_COL
                && name.as_str() != AUTO_CREATED_PLACEHOLDER_TS_COL
        })
        .cloned()
        .collect()
}

fn find_unsupported_group_key_projection_outputs(
    plan: &LogicalPlan,
    aggregate: &Aggregate,
    group_key_names: &[String],
) -> Vec<String> {
    let LogicalPlan::Projection(projection) = plan else {
        return vec![];
    };

    let group_key_names = group_key_names.iter().cloned().collect::<HashSet<_>>();
    let group_expr_names = aggregate
        .group_expr
        .iter()
        .filter_map(|expr| expr.name_for_alias().ok())
        .collect::<HashSet<_>>();
    projection
        .expr
        .iter()
        .filter_map(|expr| {
            let output_name = expr.qualified_name().1;
            if !group_key_names.contains(&output_name) {
                return None;
            }

            let source_name = match expr {
                Expr::Alias(alias) => alias.expr.name_for_alias().ok(),
                _ => expr.name_for_alias().ok(),
            };
            if source_name.is_some_and(|name| group_expr_names.contains(&name)) {
                None
            } else {
                Some(format!(
                    "unsupported group key output field is not a transparent group expression: {output_name}"
                ))
            }
        })
        .collect()
}

pub fn analyze_incremental_aggregate_plan(
    plan: &LogicalPlan,
) -> Result<Option<IncrementalAggregateAnalysis>, Error> {
    let group_key_names = find_group_key_names(plan)?;
    let aggregate = match extract_incremental_aggregate(plan) {
        Ok(Some(aggregate)) => aggregate,
        Ok(None) => return Ok(None),
        Err(reason) => {
            let projection_info = collect_output_projection_info(plan);
            let mut unsupported_exprs = projection_info
                .duplicate_output_names()
                .into_iter()
                .map(|name| format!("duplicate output field name: {name}"))
                .collect::<Vec<_>>();
            unsupported_exprs.push(reason);
            return Ok(Some(IncrementalAggregateAnalysis {
                group_key_names,
                merge_columns: vec![],
                literal_columns: vec![],
                output_field_names: projection_info.output_field_names,
                unsupported_exprs,
            }));
        }
    };
    let aggr_exprs = aggregate.aggr_expr.clone();
    let projection_info = collect_output_projection_info(plan);
    let output_field_name_set = projection_info.output_field_name_set();

    let mut merge_columns = Vec::with_capacity(aggr_exprs.len());
    let mut unsupported_exprs = projection_info
        .duplicate_output_names()
        .into_iter()
        .map(|name| format!("duplicate output field name: {name}"))
        .collect::<Vec<_>>();
    if has_grouping_set(plan) {
        unsupported_exprs.push(
            "unsupported GROUPING SETS/CUBE/ROLLUP in incremental aggregate rewrite".to_string(),
        );
    }
    if group_key_names.is_empty() {
        unsupported_exprs
            .push("unsupported global aggregate in incremental aggregate rewrite".to_string());
    }
    unsupported_exprs.extend(find_unsupported_group_key_projection_outputs(
        plan,
        aggregate,
        &group_key_names,
    ));
    for aggr_expr in aggr_exprs {
        let merge_op = match merge_op_for_aggregate_expr(&aggr_expr, aggregate.input.schema()) {
            Ok(merge_op) => merge_op,
            Err(reason) => {
                unsupported_exprs.push(reason);
                continue;
            }
        };
        let aggregate_outputs =
            resolve_aggregate_output_fields(&aggr_expr, &projection_info, &output_field_name_set);
        if aggregate_outputs.is_empty() {
            unsupported_exprs.push(aggr_expr.to_string());
            continue;
        }
        let Some((_, input_field_name)) = aggregate_outputs.first() else {
            continue;
        };
        let input_field_name = input_field_name.clone();
        for (_, output_field_name) in aggregate_outputs {
            merge_columns.push(IncrementalAggregateMergeColumn {
                input_field_name: input_field_name.clone(),
                output_field_name,
                merge_op: merge_op.clone(),
            });
        }
    }
    if projection_info.has_top_level_projection {
        let output_positions = projection_info
            .output_field_names
            .iter()
            .enumerate()
            .map(|(position, name)| (name.as_str(), position))
            .collect::<HashMap<_, _>>();
        merge_columns.sort_by_key(|column| {
            output_positions
                .get(column.output_field_name.as_str())
                .copied()
                .unwrap_or(usize::MAX)
        });
    }
    unsupported_exprs.extend(
        find_uncovered_output_fields(&projection_info, &group_key_names, &merge_columns)
            .into_iter()
            .map(|name| format!("unsupported output field: {name}")),
    );
    if !unsupported_exprs.is_empty() {
        merge_columns.clear();
    }
    let mut literal_columns = projection_info
        .literal_columns
        .into_iter()
        .collect::<Vec<_>>();
    literal_columns.sort();

    Ok(Some(IncrementalAggregateAnalysis {
        group_key_names,
        merge_columns,
        literal_columns,
        output_field_names: projection_info.output_field_names,
        unsupported_exprs,
    }))
}

/// Rewrites one incremental aggregate delta plan by left-joining it with the
/// existing sink-table state and projecting merged aggregate outputs.
///
/// For a grouped aggregate such as:
///
/// ```text
/// SELECT max(number) AS number, ts FROM numbers_with_ts GROUP BY ts
/// ```
///
/// the rewrite is roughly:
///
/// ```text
/// delta = SELECT ts, number FROM <delta_plan> AS __flow_delta
/// sink_scan = SELECT * FROM <sink_table> [WHERE <sink_dirty_filter>]
/// sink  = SELECT ts, number FROM sink_scan AS __flow_sink
/// SELECT
///   CASE
///     WHEN __flow_sink.number IS NULL THEN __flow_delta.number
///     WHEN __flow_delta.number >= __flow_sink.number THEN __flow_delta.number
///     ELSE __flow_sink.number
///   END AS number,
///   __flow_delta.ts AS ts
/// FROM delta
/// LEFT JOIN sink
///   ON __flow_delta.ts IS NOT DISTINCT FROM __flow_sink.ts
/// ```
///
/// If `sink_dirty_filter` is provided, it is applied to the sink table scan
/// before projection, aliasing, and the left join. The predicate must reference
/// raw sink table columns structurally (unqualified), before the `__flow_sink`
/// alias exists.
pub async fn rewrite_incremental_aggregate_with_sink_merge(
    delta_plan: &LogicalPlan,
    analysis: &IncrementalAggregateAnalysis,
    engine: &QueryEngineRef,
    sink_table: TableRef,
    sink_table_name: &TableName,
    sink_dirty_filter: Option<Expr>,
) -> Result<LogicalPlan, Error> {
    ensure!(
        analysis.unsupported_exprs.is_empty(),
        InvalidQuerySnafu {
            reason: format!(
                "UNSUPPORTED_INCREMENTAL_AGG: unsupported aggregate expressions {:?}",
                analysis.unsupported_exprs
            )
        }
    );

    ensure!(
        !analysis.merge_columns.is_empty(),
        InvalidQuerySnafu {
            reason:
                "UNSUPPORTED_INCREMENTAL_AGG: aggregate query has no mergeable aggregate columns"
                    .to_string()
        }
    );

    ensure!(
        !analysis.group_key_names.is_empty(),
        InvalidQuerySnafu {
            reason: "UNSUPPORTED_INCREMENTAL_AGG: global aggregate query is not supported"
                .to_string()
        }
    );

    let delta_alias = "__flow_delta";
    let sink_alias = "__flow_sink";

    let state_merge = analysis.merge_columns.iter().any(|column| {
        matches!(
            &column.merge_op,
            IncrementalAggregateMergeOp::StateDeltaMerge { .. }
        )
    });
    let mut selected_columns = analysis.group_key_names.clone();
    selected_columns.extend(
        analysis
            .merge_columns
            .iter()
            .map(|c| c.output_field_name.clone()),
    );
    let mut selected_column_names = HashSet::new();
    selected_columns.retain(|name| selected_column_names.insert(name.clone()));
    let mut delta_selected_columns = analysis.group_key_names.clone();
    delta_selected_columns.extend(
        analysis
            .merge_columns
            .iter()
            .map(|c| c.input_field_name.clone()),
    );
    delta_selected_columns.extend(analysis.literal_columns.iter().cloned());
    let mut delta_selected_column_names = HashSet::new();
    delta_selected_columns.retain(|name| delta_selected_column_names.insert(name.clone()));

    let delta_selected_exprs = delta_selected_columns
        .iter()
        .cloned()
        .map(unqualified_col)
        .collect::<Vec<_>>();
    let delta_selected = LogicalPlanBuilder::from(delta_plan.clone())
        .project(delta_selected_exprs)
        .with_context(|_| DatafusionSnafu {
            context: "Failed to project delta plan for incremental sink merge".to_string(),
        })?
        .alias(delta_alias)
        .with_context(|_| DatafusionSnafu {
            context: "Failed to alias delta plan for incremental sink merge".to_string(),
        })?
        .build()
        .with_context(|_| DatafusionSnafu {
            context: "Failed to build projected delta plan for incremental sink merge".to_string(),
        })?;

    let table_provider = Arc::new(DfTableProviderAdapter::new(sink_table));
    let table_source = Arc::new(DefaultTableSource::new(table_provider));
    let sink_scan = LogicalPlan::TableScan(
        TableScanBuilder::new(
            TableReference::Full {
                catalog: sink_table_name[0].clone().into(),
                schema: sink_table_name[1].clone().into(),
                table: sink_table_name[2].clone().into(),
            },
            table_source,
        )
        .build()
        .with_context(|_| DatafusionSnafu {
            context: "Failed to build sink table scan for incremental sink merge".to_string(),
        })?,
    );

    let sink_selected_exprs = selected_columns
        .iter()
        .cloned()
        .map(unqualified_col)
        .collect::<Vec<_>>();
    let sink_input = if let Some(predicate) = sink_dirty_filter {
        LogicalPlanBuilder::from(sink_scan)
            .filter(predicate)
            .with_context(|_| DatafusionSnafu {
                context: "Failed to filter sink table scan for incremental sink merge".to_string(),
            })?
            .build()
            .with_context(|_| DatafusionSnafu {
                context: "Failed to build filtered sink plan for incremental sink merge"
                    .to_string(),
            })?
    } else {
        sink_scan
    };

    let sink_selected = LogicalPlanBuilder::from(sink_input)
        .project(sink_selected_exprs)
        .with_context(|_| DatafusionSnafu {
            context: "Failed to project sink table scan for incremental sink merge".to_string(),
        })?
        .alias(sink_alias)
        .with_context(|_| DatafusionSnafu {
            context: "Failed to alias sink plan for incremental sink merge".to_string(),
        })?
        .build()
        .with_context(|_| DatafusionSnafu {
            context: "Failed to build projected sink plan for incremental sink merge".to_string(),
        })?;

    let join_keys = (
        analysis
            .group_key_names
            .iter()
            .cloned()
            .map(|c| qualified_column(delta_alias, c))
            .collect::<Vec<_>>(),
        analysis
            .group_key_names
            .iter()
            .cloned()
            .map(|c| qualified_column(sink_alias, c))
            .collect::<Vec<_>>(),
    );

    let joined = LogicalPlanBuilder::from(delta_selected)
        .join_detailed(
            sink_selected,
            JoinType::Left,
            join_keys,
            None,
            NullEquality::NullEqualsNull,
        )
        .with_context(|_| DatafusionSnafu {
            context: "Failed to left join delta and sink plans for incremental sink merge"
                .to_string(),
        })?
        .build()
        .with_context(|_| DatafusionSnafu {
            context: "Failed to build left join plan for incremental sink merge".to_string(),
        })?;

    let group_key_names = analysis.group_key_names.iter().collect::<HashSet<_>>();
    let literal_columns = analysis.literal_columns.iter().collect::<HashSet<_>>();
    let merge_columns = analysis
        .merge_columns
        .iter()
        .map(|c| (&c.output_field_name, c))
        .collect::<HashMap<_, _>>();

    let mut ordinary_exprs = Vec::with_capacity(analysis.output_field_names.len());
    let mut state_aggr_exprs = Vec::new();
    for output_field_name in &analysis.output_field_names {
        if group_key_names.contains(output_field_name)
            || literal_columns.contains(output_field_name)
        {
            let expr =
                qualified_col(delta_alias, output_field_name.clone()).alias(output_field_name);
            ordinary_exprs.push(expr);
        } else if let Some(merge_col) = merge_columns.get(output_field_name) {
            if matches!(
                &merge_col.merge_op,
                IncrementalAggregateMergeOp::StateDeltaMerge { .. }
            ) {
                state_aggr_exprs.push(build_state_delta_merge_expr(engine, merge_col)?);
            } else {
                let expr = build_left_join_merge_expr(delta_alias, sink_alias, merge_col)?;
                ordinary_exprs.push(expr);
            }
        } else {
            return InvalidQuerySnafu {
                reason: format!(
                    "UNSUPPORTED_INCREMENTAL_AGG: output field {output_field_name} is not covered by group keys, literals, or merge columns"
                ),
            }
            .fail();
        }
    }

    if state_merge {
        let aggregated = LogicalPlanBuilder::from(joined)
            .aggregate(ordinary_exprs, state_aggr_exprs)
            .with_context(|_| DatafusionSnafu {
                context: "Failed to aggregate state delta merge plan".to_string(),
            })?
            .build()
            .with_context(|_| DatafusionSnafu {
                context: "Failed to build state delta merge plan".to_string(),
            })?;
        let output_exprs = analysis
            .output_field_names
            .iter()
            .cloned()
            .map(unqualified_col)
            .collect::<Vec<_>>();
        LogicalPlanBuilder::from(aggregated)
            .project(output_exprs)
            .with_context(|_| DatafusionSnafu {
                context: "Failed to project state delta merge plan".to_string(),
            })?
            .build()
            .with_context(|_| DatafusionSnafu {
                context: "Failed to finalize incremental aggregate sink merge plan".to_string(),
            })
    } else {
        LogicalPlanBuilder::from(joined)
            .project(ordinary_exprs)
            .with_context(|_| DatafusionSnafu {
                context: "Failed to build projection merge plan for incremental sink merge"
                    .to_string(),
            })?
            .build()
            .with_context(|_| DatafusionSnafu {
                context: "Failed to finalize incremental aggregate sink merge plan".to_string(),
            })
    }
}

fn build_state_delta_merge_expr(
    engine: &QueryEngineRef,
    merge_col: &IncrementalAggregateMergeColumn,
) -> Result<Expr, Error> {
    let (function_name, params) = match &merge_col.merge_op {
        IncrementalAggregateMergeOp::StateDeltaMerge {
            function_name,
            params,
        } => (*function_name, params.clone()),
        _ => {
            return InvalidQuerySnafu {
                reason: "non-state aggregate passed to state delta merge".to_string(),
            }
            .fail();
        }
    };
    let Some(udaf) = engine
        .engine_state()
        .aggr_function(function_name)
        .or_else(|| {
            engine
                .engine_state()
                .session_state()
                .aggregate_functions()
                .get(function_name)
                .map(|udaf| udaf.as_ref().clone())
        })
    else {
        return InvalidQuerySnafu {
            reason: format!("Aggregate function {function_name} is not registered"),
        }
        .fail();
    };
    let mut args = params;
    args.push(qualified_col(
        "__flow_delta",
        merge_col.input_field_name.clone(),
    ));
    args.push(qualified_col(
        "__flow_sink",
        merge_col.output_field_name.clone(),
    ));
    Ok(udaf.call(args).alias(merge_col.output_field_name.clone()))
}

fn build_left_join_merge_expr(
    delta_alias: &str,
    sink_alias: &str,
    merge_col: &IncrementalAggregateMergeColumn,
) -> Result<Expr, Error> {
    let left = qualified_col(delta_alias, merge_col.input_field_name.clone());
    let right = qualified_col(sink_alias, merge_col.output_field_name.clone());
    let merged = match merge_col.merge_op.clone() {
        IncrementalAggregateMergeOp::Sum => when(is_null(left.clone()), right.clone())
            .when(is_null(right.clone()), left.clone())
            .otherwise(binary_expr(left.clone(), Operator::Plus, right.clone()))
            .with_context(|_| DatafusionSnafu {
                context: "Failed to build SUM merge expression".to_string(),
            })?,
        IncrementalAggregateMergeOp::Min => when(is_null(right.clone()), left.clone())
            .when(left.clone().lt_eq(right.clone()), left.clone())
            .otherwise(right.clone())
            .with_context(|_| DatafusionSnafu {
                context: "Failed to build MIN merge expression".to_string(),
            })?,
        IncrementalAggregateMergeOp::Max => when(is_null(right.clone()), left.clone())
            .when(left.clone().gt_eq(right.clone()), left.clone())
            .otherwise(right.clone())
            .with_context(|_| DatafusionSnafu {
                context: "Failed to build MAX merge expression".to_string(),
            })?,
        IncrementalAggregateMergeOp::BoolAnd => when(is_null(left.clone()), right.clone())
            .when(is_null(right.clone()), left.clone())
            .otherwise(and(left.clone(), right.clone()))
            .with_context(|_| DatafusionSnafu {
                context: "Failed to build BOOL_AND merge expression".to_string(),
            })?,
        IncrementalAggregateMergeOp::BoolOr => when(is_null(left.clone()), right.clone())
            .when(is_null(right.clone()), left.clone())
            .otherwise(or(left.clone(), right.clone()))
            .with_context(|_| DatafusionSnafu {
                context: "Failed to build BOOL_OR merge expression".to_string(),
            })?,
        IncrementalAggregateMergeOp::BitAnd => when(is_null(left.clone()), right.clone())
            .when(is_null(right.clone()), left.clone())
            .otherwise(bitwise_and(left.clone(), right.clone()))
            .with_context(|_| DatafusionSnafu {
                context: "Failed to build BIT_AND merge expression".to_string(),
            })?,
        IncrementalAggregateMergeOp::BitOr => when(is_null(left.clone()), right.clone())
            .when(is_null(right.clone()), left.clone())
            .otherwise(bitwise_or(left.clone(), right.clone()))
            .with_context(|_| DatafusionSnafu {
                context: "Failed to build BIT_OR merge expression".to_string(),
            })?,
        IncrementalAggregateMergeOp::BitXor => when(is_null(left.clone()), right.clone())
            .when(is_null(right.clone()), left.clone())
            .otherwise(bitwise_xor(left.clone(), right.clone()))
            .with_context(|_| DatafusionSnafu {
                context: "Failed to build BIT_XOR merge expression".to_string(),
            })?,
        IncrementalAggregateMergeOp::StateDeltaMerge { .. } => {
            return InvalidQuerySnafu {
                reason: "state aggregate must be built with its delta UDAF".to_string(),
            }
            .fail();
        }
    };
    Ok(merged.alias(merge_col.output_field_name.clone()))
}

pub async fn get_table_info_df_schema(
    catalog_mr: CatalogManagerRef,
    table_name: TableName,
) -> Result<(TableRef, Arc<DFSchema>), Error> {
    let full_table_name = table_name.clone().join(".");
    let table = catalog_mr
        .table(&table_name[0], &table_name[1], &table_name[2], None)
        .await
        .map_err(BoxedError::new)
        .context(ExternalSnafu)?
        .context(TableNotFoundSnafu {
            name: &full_table_name,
        })?;
    let table_info = table.table_info();

    let schema = table_info.meta.schema.clone();

    let df_schema: Arc<DFSchema> = Arc::new(
        schema
            .arrow_schema()
            .clone()
            .try_into()
            .with_context(|_| DatafusionSnafu {
                context: format!(
                    "Failed to convert arrow schema to datafusion schema, arrow_schema={:?}",
                    schema.arrow_schema()
                ),
            })?,
    );
    Ok((table, df_schema))
}

/// Convert sql to datafusion logical plan
/// Also support TQL (but only Eval not Explain or Analyze)
pub async fn sql_to_df_plan(
    query_ctx: QueryContextRef,
    engine: QueryEngineRef,
    sql: &str,
    optimize: bool,
) -> Result<LogicalPlan, Error> {
    let query_stmt = parse_flow_query(&query_ctx, sql)?;
    let plan = engine
        .planner()
        .plan_relation(&query_stmt, query_ctx.clone())
        .await
        .map_err(BoxedError::new)
        .context(ExternalSnafu)?;
    if optimize {
        apply_df_optimizer(plan, &query_ctx).await
    } else {
        Ok(plan)
    }
}

/// Plans a flow's output with the relation schema whenever it can be published.
pub async fn sql_to_df_plan_for_flow(
    query_ctx: QueryContextRef,
    engine: QueryEngineRef,
    sql: &str,
    optimize: bool,
) -> Result<LogicalPlan, Error> {
    let query_stmt = parse_flow_query(&query_ctx, sql)?;
    let planner = engine.planner();
    let plan = match planner.plan_relation(&query_stmt, query_ctx.clone()).await {
        Ok(plan) => plan,
        Err(err @ query::error::Error::NativeColumnsNotPublishable { .. }) => {
            if !can_drop_metric_name(&query_stmt) {
                return Err(BoxedError::new(err)).context(ExternalSnafu);
            }
            let plan = planner
                .plan(&query_stmt, query_ctx.clone())
                .await
                .map_err(BoxedError::new)
                .context(ExternalSnafu)?;
            if !query::promql::planner::plan_is_native(&plan)
                || !plan.schema().fields().iter().any(|field| {
                    field.name() == METRIC_NAME_COLUMN
                        && datatypes::schema::is_metric_name_field(field)
                })
            {
                return Err(BoxedError::new(err)).context(ExternalSnafu);
            }
            let exprs = plan
                .schema()
                .iter()
                .filter(|(_, field)| field.name() != METRIC_NAME_COLUMN)
                .map(|(qualifier, field)| {
                    Expr::Column(Column::new(qualifier.cloned(), field.name()))
                })
                .collect::<Vec<_>>();
            LogicalPlanBuilder::from(plan)
                .project(exprs)
                .and_then(LogicalPlanBuilder::build)
                .context(DatafusionSnafu {
                    context: "Failed to remove the native PromQL metric-name column".to_string(),
                })?
        }
        Err(err) => return Err(BoxedError::new(err)).context(ExternalSnafu),
    };
    if optimize {
        apply_df_optimizer(plan, &query_ctx).await
    } else {
        Ok(plan)
    }
}

pub(crate) const METRIC_NAME_COLUMN: &str = "__name__";

fn can_drop_metric_name(query_stmt: &QueryStatement) -> bool {
    let QueryStatement::Promql(eval, _) = query_stmt else {
        return false;
    };
    let expr = strip_parens(&eval.expr);
    let Some(tables) = sql::util::extract_tables_from_prom_expr_checked(expr) else {
        return false;
    };
    if tables.count() != 1 {
        return false;
    }
    is_count_values_without_metric_name(expr) || is_histogram_quantile_over_sum_by_le(expr)
}

fn strip_parens(mut expr: &PromExpr) -> &PromExpr {
    while let PromExpr::Paren(paren) = expr {
        expr = paren.expr.as_ref();
    }
    expr
}

fn is_count_values_without_metric_name(expr: &PromExpr) -> bool {
    let PromExpr::Aggregate(aggregate) = expr else {
        return false;
    };
    aggregate.op.id() == token::T_COUNT_VALUES
        && matches!(
            aggregate.param.as_deref(),
            Some(PromExpr::StringLiteral(label)) if label.val != METRIC_NAME_COLUMN
        )
        && !matches!(
            &aggregate.modifier,
            Some(LabelModifier::Include(labels))
                if labels.labels.iter().any(|label| label == METRIC_NAME_COLUMN)
        )
}

/// The proven classic-histogram shape: `histogram_quantile(..., sum by (le, ...) (...))`.
///
/// `sum by` can keep only the listed labels, and the list names `le` while excluding `__name__`.
/// Aggregates that preserve input labels, such as `topk`, are not covered.
fn is_histogram_quantile_over_sum_by_le(expr: &PromExpr) -> bool {
    let PromExpr::Call(call) = expr else {
        return false;
    };
    if call.func.name != "histogram_quantile" || call.args.args.len() != 2 {
        return false;
    }
    let PromExpr::Aggregate(aggregate) = strip_parens(call.args.args[1].as_ref()) else {
        return false;
    };
    aggregate.op.id() == token::T_SUM
        && matches!(
            &aggregate.modifier,
            Some(LabelModifier::Include(labels))
                if labels.labels.iter().any(|label| label == "le")
                    && !labels.labels.iter().any(|label| label == METRIC_NAME_COLUMN)
        )
}

pub(crate) async fn sql_to_df_plan_for_sink(
    query_ctx: QueryContextRef,
    engine: QueryEngineRef,
    sql: &str,
    sink_schema: &datatypes::schema::Schema,
    optimize: bool,
) -> Result<LogicalPlan, Error> {
    if sink_schema
        .column_schema_by_name(METRIC_NAME_COLUMN)
        .is_none()
    {
        return sql_to_df_plan_for_flow(query_ctx, engine, sql, optimize).await;
    }
    let query_stmt = parse_flow_query(&query_ctx, sql)?;
    let plan = engine
        .planner()
        .plan(&query_stmt, query_ctx.clone())
        .await
        .map_err(BoxedError::new)
        .context(ExternalSnafu)?;
    if optimize {
        apply_df_optimizer(plan, &query_ctx).await
    } else {
        Ok(plan)
    }
}

fn parse_flow_query(query_ctx: &QueryContextRef, sql: &str) -> Result<QueryStatement, Error> {
    let scheduled_time = query::options::parse_scheduled_time_datetime(&query_ctx.extensions())
        .map_err(BoxedError::new)
        .context(ExternalSnafu)?;
    let stmts = ParserContext::create_with_dialect(
        sql,
        query_ctx.sql_dialect(),
        ParseOptions { scheduled_time },
    )
    .map_err(BoxedError::new)
    .context(ExternalSnafu)?;

    ensure!(
        stmts.len() == 1,
        InvalidQuerySnafu {
            reason: format!("Expect only one statement, found {}", stmts.len())
        }
    );
    let stmt = &stmts[0];
    let query_stmt = match stmt {
        Statement::Tql(tql) => match tql {
            Tql::Eval(eval) => {
                let eval = eval.clone();
                let promql = PromQuery {
                    start: eval.start,
                    end: eval.end,
                    step: eval.step,
                    query: eval.query,
                    lookback: eval
                        .lookback
                        .unwrap_or_else(|| DEFAULT_LOOKBACK_STRING.to_string()),
                    alias: eval.alias.clone(),
                };

                QueryLanguageParser::parse_promql(&promql, query_ctx)
                    .map_err(BoxedError::new)
                    .context(ExternalSnafu)?
            }
            _ => InvalidQuerySnafu {
                reason: format!("TQL statement {tql:?} is not supported, expect only TQL EVAL"),
            }
            .fail()?,
        },
        _ => QueryStatement::Sql(stmt.clone()),
    };
    Ok(query_stmt)
}

/// Generate a plan that matches the schema of the sink table
/// from given sql by alias and adding auto columns
pub(crate) async fn gen_plan_with_matching_schema(
    sql: &str,
    query_ctx: QueryContextRef,
    engine: QueryEngineRef,
    sink_table_schema: SchemaRef,
    primary_key_indices: &[usize],
    allow_partial: bool,
) -> Result<LogicalPlan, Error> {
    gen_plan_with_matching_schema_and_values(
        sql,
        query_ctx,
        engine,
        sink_table_schema,
        primary_key_indices,
        allow_partial,
        &BTreeMap::new(),
    )
    .await
}

/// Generate a schema-matching plan with extension-owned typed sink values.
pub(crate) async fn gen_plan_with_matching_schema_and_values(
    sql: &str,
    query_ctx: QueryContextRef,
    engine: QueryEngineRef,
    sink_table_schema: SchemaRef,
    primary_key_indices: &[usize],
    allow_partial: bool,
    values: &BTreeMap<String, ScalarValue>,
) -> Result<LogicalPlan, Error> {
    let plan = sql_to_df_plan_for_sink(query_ctx, engine, sql, &sink_table_schema, false).await?;

    let mut add_auto_column = ColumnMatcherRewriter::new_with_values(
        sink_table_schema,
        primary_key_indices.to_vec(),
        allow_partial,
        values.clone(),
    );
    let plan = plan
        .clone()
        .rewrite(&mut add_auto_column)
        .with_context(|_| DatafusionSnafu {
            context: "Failed to rewrite plan".to_string(),
        })?
        .data;
    Ok(plan)
}

pub fn df_plan_to_sql(plan: &LogicalPlan) -> Result<String, Error> {
    /// A dialect that forces identifiers to be quoted when they contain
    /// anything other than lowercase alphanumerics and underscores, or start
    /// with a digit.
    ///
    /// Unquoted identifiers are normalized to lowercase by the SQL parser, so
    /// uppercase letters need quoting to preserve case. Special characters
    /// (e.g. ':' in Prometheus-style table names like
    /// `kube_pod_cpu_cores:sum`, '.', '-', spaces) and digit-leading names
    /// (e.g. `123metrics`) would produce invalid SQL if left unquoted, so they
    /// are quoted as well. SQL keywords are intentionally not checked here:
    /// quoting every ALL_KEYWORDS member would also quote common column names
    /// like `number`; the unparse failure path has an InsertIntoPlan fallback.
    struct ForceQuoteIdentifiers;
    impl datafusion::sql::unparser::dialect::Dialect for ForceQuoteIdentifiers {
        fn identifier_quote_style(&self, identifier: &str) -> Option<char> {
            let is_plain = !identifier.is_empty()
                && !identifier.starts_with(|c: char| c.is_ascii_digit())
                && identifier
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
            if is_plain { None } else { Some('"') }
        }
    }
    let unparser = Unparser::new(&ForceQuoteIdentifiers);
    // first make all column qualified
    let sql = unparser
        .plan_to_sql(plan)
        .with_context(|_e| DatafusionSnafu {
            context: format!("Failed to unparse logical plan {plan:?}"),
        })?;
    Ok(sql.to_string())
}

/// Returns whether `expr` directly renames the group by expression `group_expr`.
///
/// Renames are identified only by expression name. Derived unary expressions are not group
/// keys, even when they reference a single group key column. A PromQL `count_values("label",
/// metric)` plan lands here too: it groups by the formatted sample value
/// (`prom_float_to_string(value)`) and projects that group key column as the generated label.
fn is_alias_of_group_expr(group_expr: &Expr, expr: &Expr) -> DfResult<bool> {
    Ok(group_expr.name_for_alias()? == expr.name_for_alias()?)
}

/// Helper to find the innermost group by expr in schema, return None if no group by expr
#[derive(Debug, Clone, Default)]
pub struct FindGroupByFinalName {
    group_exprs: Option<HashSet<datafusion_expr::Expr>>,
}

impl FindGroupByFinalName {
    pub fn get_group_expr_names(&self) -> Option<HashSet<String>> {
        self.group_exprs
            .as_ref()
            .map(|exprs| exprs.iter().map(|expr| expr.qualified_name().1).collect())
    }
}

impl TreeNodeVisitor<'_> for FindGroupByFinalName {
    type Node = LogicalPlan;

    fn f_down(&mut self, node: &Self::Node) -> datafusion_common::Result<TreeNodeRecursion> {
        if let LogicalPlan::Aggregate(aggregate) = node {
            self.group_exprs = Some(aggregate.group_expr.iter().cloned().collect());
            debug!(
                "FindGroupByFinalName: Get Group by exprs from Aggregate: {:?}",
                self.group_exprs
            );
        } else if let LogicalPlan::Distinct(distinct) = node {
            debug!("FindGroupByFinalName: Distinct: {}", node);
            match distinct {
                Distinct::All(input) => {
                    if let LogicalPlan::TableScan(table_scan) = &**input {
                        // get column from field_qualifier, projection and projected_schema:
                        let len = table_scan.projected_schema.fields().len();
                        let columns = (0..len)
                            .map(|f| {
                                let (qualifier, field) =
                                    table_scan.projected_schema.qualified_field(f);
                                datafusion_common::Column::new(qualifier.cloned(), field.name())
                            })
                            .map(datafusion_expr::Expr::Column);
                        self.group_exprs = Some(columns.collect());
                    } else {
                        self.group_exprs = Some(input.expressions().iter().cloned().collect())
                    }
                }
                Distinct::On(distinct_on) => {
                    self.group_exprs = Some(distinct_on.on_expr.iter().cloned().collect())
                }
            }
            debug!(
                "FindGroupByFinalName: Get Group by exprs from Distinct: {:?}",
                self.group_exprs
            );
        }

        Ok(TreeNodeRecursion::Continue)
    }

    /// Applies only direct, name-matched aliases when propagating group expressions upward.
    fn f_up(&mut self, node: &Self::Node) -> datafusion_common::Result<TreeNodeRecursion> {
        if let LogicalPlan::Projection(projection) = node {
            // Only direct aliases of group expressions rename group keys. Derived unary
            // expressions remain ordinary projected columns.
            for expr in &projection.expr {
                let Some(group_exprs) = &mut self.group_exprs else {
                    return Ok(TreeNodeRecursion::Continue);
                };
                if let datafusion_expr::Expr::Alias(alias) = expr {
                    // if a alias exist, replace with the new alias
                    let mut renamed_group_expr = None;
                    for group_expr in group_exprs.iter() {
                        if is_alias_of_group_expr(group_expr, alias.expr.as_ref())? {
                            renamed_group_expr = Some(group_expr.clone());
                            break;
                        }
                    }
                    if let Some(group_expr) = renamed_group_expr {
                        group_exprs.remove(&group_expr);
                        group_exprs.insert(expr.clone());
                    }
                }
            }
        }
        debug!("Aliased group by exprs: {:?}", self.group_exprs);
        Ok(TreeNodeRecursion::Continue)
    }
}

/// Optionally add to the final select columns like `update_at` if the sink table has such column
/// (which doesn't necessary need to have exact name just need to be a extra timestamp column)
/// and `__ts_placeholder`(this column need to have exact this name and be a timestamp)
/// with values like `now()` and `0`
///
/// it also give existing columns alias to column in sink table if needed
#[derive(Debug)]
pub struct ColumnMatcherRewriter {
    /// Schema used to match the ordinary flow output. It excludes injected values.
    pub schema: SchemaRef,
    sink_schema: SchemaRef,
    values: BTreeMap<String, ScalarValue>,
    pub is_rewritten: bool,
    pub primary_key_indices: Vec<usize>,
    pub allow_partial: bool,
}

impl ColumnMatcherRewriter {
    pub fn new(schema: SchemaRef, primary_key_indices: Vec<usize>, allow_partial: bool) -> Self {
        Self {
            schema: schema.clone(),
            sink_schema: schema,
            values: BTreeMap::new(),
            is_rewritten: false,
            primary_key_indices,
            allow_partial,
        }
    }

    /// Match ordinary output against the sink schema excluding typed values, then inject those
    /// values in physical sink-column order.
    pub fn new_with_values(
        sink_schema: SchemaRef,
        primary_key_indices: Vec<usize>,
        allow_partial: bool,
        values: BTreeMap<String, ScalarValue>,
    ) -> Self {
        let value_names = values.keys().collect::<BTreeSet<_>>();
        let ordinary_columns = sink_schema
            .column_schemas()
            .iter()
            .filter(|column| !value_names.contains(&column.name))
            .cloned()
            .collect();
        let ordinary_schema = Arc::new(datatypes::schema::Schema::new(ordinary_columns));
        let ordinary_primary_key_indices = primary_key_indices
            .into_iter()
            .filter_map(|index| {
                let name = &sink_schema.column_schemas()[index].name;
                ordinary_schema
                    .column_schemas()
                    .iter()
                    .position(|column| column.name == *name)
            })
            .collect();
        Self {
            schema: ordinary_schema,
            sink_schema,
            values,
            is_rewritten: false,
            primary_key_indices: ordinary_primary_key_indices,
            allow_partial,
        }
    }

    fn validate_values(&self, output_exprs: &[Expr]) -> DfResult<()> {
        let output_names = output_exprs
            .iter()
            .map(|expr| expr.qualified_name().1)
            .collect::<Vec<_>>();
        let duplicated = duplicate_names(&output_names);
        if !duplicated.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "Flow output schema contains duplicate column(s) {:?}. {}",
                duplicated,
                format_flow_sink_schema_mismatch(output_exprs, self.sink_schema.as_ref())
            )));
        }
        for (name, value) in &self.values {
            let Some(column) = self
                .sink_schema
                .column_schemas()
                .iter()
                .find(|column| column.name == *name)
            else {
                return Err(DataFusionError::Plan(format!(
                    "Injected flow value column '{name}' is not found in sink schema"
                )));
            };
            if output_names.iter().any(|output| output == name) {
                return Err(DataFusionError::Plan(format!(
                    "Injected flow value column '{name}' collides with flow output"
                )));
            }
            let value_type = ConcreteDataType::from_arrow_type(&value.data_type());
            if value_type != column.data_type {
                return Err(DataFusionError::Plan(format!(
                    "Injected flow value column '{name}' has type {:?}, but sink column has type {:?}",
                    value_type, column.data_type
                )));
            }
        }
        Ok(())
    }

    fn inject_values_in_physical_order(&self, exprs: Vec<Expr>) -> DfResult<Vec<Expr>> {
        if self.values.is_empty() {
            return Ok(exprs);
        }
        let mut ordinary = exprs
            .into_iter()
            .map(|expr| (expr.qualified_name().1, expr))
            .collect::<HashMap<_, _>>();
        self.sink_schema
            .column_schemas()
            .iter()
            .map(|column| {
                if let Some(value) = self.values.get(&column.name) {
                    Ok(Expr::Literal(value.clone(), None).alias(column.name.clone()))
                } else {
                    ordinary.remove(&column.name).ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Flow output is missing sink column '{}' after schema matching",
                            column.name
                        ))
                    })
                }
            })
            .collect()
    }

    /// modify the exprs in place so that it matches the schema and some auto columns are added
    fn modify_project_exprs(
        &mut self,
        mut exprs: Vec<Expr>,
        input_schema: &DFSchema,
    ) -> DfResult<Vec<Expr>> {
        self.validate_values(&exprs)?;
        if self.allow_partial {
            let exprs = self.modify_project_exprs_with_partial(exprs)?;
            return self.inject_values_in_physical_order(exprs);
        }

        let original_exprs = exprs.clone();

        let all_names = self
            .schema
            .column_schemas()
            .iter()
            .map(|c| c.name.clone())
            .collect::<BTreeSet<_>>();
        // add columns if have different column count
        let query_col_cnt = exprs.len();
        let table_col_cnt = self.schema.column_schemas().len();
        debug!("query_col_cnt={query_col_cnt}, table_col_cnt={table_col_cnt}");

        let placeholder_ts_expr =
            datafusion::logical_expr::lit(ScalarValue::TimestampMillisecond(Some(0), None))
                .alias(AUTO_CREATED_PLACEHOLDER_TS_COL);

        if query_col_cnt == table_col_cnt {
            // still need to add alias, see below
        } else if query_col_cnt + 1 == table_col_cnt {
            let last_col_schema = self.schema.column_schemas().last().unwrap();

            // if time index column is auto created add it
            if last_col_schema.name == AUTO_CREATED_PLACEHOLDER_TS_COL
                && self.schema.timestamp_index() == Some(table_col_cnt - 1)
            {
                exprs.push(placeholder_ts_expr);
            } else if last_col_schema.data_type.is_timestamp() {
                // is the update at column
                exprs.push(datafusion::prelude::now().alias(&last_col_schema.name));
            } else {
                return Err(DataFusionError::Plan(format_flow_sink_schema_mismatch(
                    &original_exprs,
                    self.schema.as_ref(),
                )));
            }
        } else if query_col_cnt + 2 == table_col_cnt {
            let mut col_iter = self.schema.column_schemas().iter().rev();
            let last_col_schema = col_iter.next().unwrap();
            let second_last_col_schema = col_iter.next().unwrap();
            if second_last_col_schema.data_type.is_timestamp() {
                exprs.push(datafusion::prelude::now().alias(&second_last_col_schema.name));
            } else {
                return Err(DataFusionError::Plan(format!(
                    "Expect the second last column in the table to be timestamp column, found column {} with type {:?}",
                    second_last_col_schema.name, second_last_col_schema.data_type
                )));
            }

            if last_col_schema.name == AUTO_CREATED_PLACEHOLDER_TS_COL
                && self.schema.timestamp_index() == Some(table_col_cnt - 1)
            {
                exprs.push(placeholder_ts_expr);
            } else {
                return Err(DataFusionError::Plan(format!(
                    "Expect timestamp column {}, found {:?}",
                    AUTO_CREATED_PLACEHOLDER_TS_COL, last_col_schema
                )));
            }
        } else {
            return Err(DataFusionError::Plan(format_flow_sink_schema_mismatch(
                &original_exprs,
                self.schema.as_ref(),
            )));
        }

        self.inject_values_in_physical_order(self.match_extra_output_columns(
            exprs,
            input_schema,
            &original_exprs,
            &all_names,
        )?)
    }

    /// Match flow output columns whose names are not in the sink schema by the same position only.
    ///
    /// This keeps the legacy "omit output aliases and map by position" behavior, but only when the
    /// sink column at the same index is actually missing from the flow output. If the extra output
    /// would be aliased to a sink column that already exists elsewhere, report a schema mismatch
    /// instead of guessing another sink column by type.
    ///
    /// In particular, this intentionally rejects cross-position remaps like
    /// `record_time_window2 -> record_time_window`: they are easy to confuse with real schema
    /// mismatches and should be fixed by giving the flow output the sink column name explicitly.
    fn match_extra_output_columns(
        &self,
        mut exprs: Vec<Expr>,
        input_schema: &DFSchema,
        original_exprs: &[Expr],
        all_names: &BTreeSet<String>,
    ) -> DfResult<Vec<Expr>> {
        let mut output_names = exprs
            .iter()
            .map(|expr| expr.qualified_name().1)
            .collect::<Vec<_>>();
        let output_name_set = output_names.iter().cloned().collect::<BTreeSet<_>>();
        let extra_expr_indices = output_names
            .iter()
            .enumerate()
            .filter_map(|(idx, name)| (!all_names.contains(name)).then_some(idx))
            .collect::<Vec<_>>();
        let missing_sink_indices = self
            .schema
            .column_schemas()
            .iter()
            .enumerate()
            .filter_map(|(idx, column)| (!output_name_set.contains(&column.name)).then_some(idx))
            .collect::<Vec<_>>();

        if extra_expr_indices.is_empty() && missing_sink_indices.is_empty() {
            return Ok(exprs);
        }

        if extra_expr_indices.len() != missing_sink_indices.len() {
            return Err(DataFusionError::Plan(format_flow_sink_schema_mismatch(
                original_exprs,
                self.schema.as_ref(),
            )));
        }

        let mut positional_matches = Vec::new();
        for expr_idx in extra_expr_indices {
            if !missing_sink_indices.contains(&expr_idx) {
                return Err(DataFusionError::Plan(format_flow_sink_schema_mismatch(
                    original_exprs,
                    self.schema.as_ref(),
                )));
            }

            let target_col_schema = &self.schema.column_schemas()[expr_idx];
            let expr_type =
                ConcreteDataType::from_arrow_type(&exprs[expr_idx].get_type(input_schema)?);
            if is_obviously_incompatible_positional_match(&expr_type, &target_col_schema.data_type)
            {
                return Err(DataFusionError::Plan(format!(
                    "Cannot match flow output column '{}' to sink column '{}' by position: incompatible data types, flow output type is {:?}, sink column type is {:?}. {}",
                    output_names[expr_idx],
                    target_col_schema.name,
                    expr_type,
                    target_col_schema.data_type,
                    format_flow_sink_schema_mismatch(original_exprs, self.schema.as_ref())
                )));
            }

            let target_name = target_col_schema.name.clone();
            positional_matches.push(format!(
                "{} -> {} (flow output type: {:?}, sink column type: {:?})",
                output_names[expr_idx], target_name, expr_type, target_col_schema.data_type
            ));
            exprs[expr_idx] = exprs[expr_idx].clone().alias(target_name.clone());
            output_names[expr_idx] = target_name;
        }

        if !positional_matches.is_empty() {
            debug!(
                "Matched flow output columns to sink columns by position: {:?}",
                positional_matches
            );
        }

        let duplicated_output_names = duplicate_names(&output_names);
        if !duplicated_output_names.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "Flow output schema contains duplicate column(s) after schema matching {:?}. {}",
                duplicated_output_names,
                format_flow_sink_schema_mismatch(&exprs, self.schema.as_ref())
            )));
        }

        Ok(exprs)
    }

    fn modify_project_exprs_with_partial(&mut self, exprs: Vec<Expr>) -> DfResult<Vec<Expr>> {
        let table_col_cnt = self.schema.column_schemas().len();
        let query_col_cnt = exprs.len();

        if query_col_cnt > table_col_cnt {
            return Err(DataFusionError::Plan(format_flow_sink_schema_mismatch(
                &exprs,
                self.schema.as_ref(),
            )));
        }

        let name_to_expr: HashMap<String, Expr> = exprs
            .clone()
            .into_iter()
            .map(|e| (e.qualified_name().1, e))
            .collect();

        let required_columns = self.required_columns_for_partial();
        let missing: Vec<_> = required_columns
            .iter()
            .filter(|name| !name_to_expr.contains_key(*name))
            .cloned()
            .collect();
        if !missing.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "Column(s) {:?} required by sink table are missing from flow output when merge_mode=last_non_null. {}",
                missing,
                format_flow_sink_schema_mismatch(&exprs, self.schema.as_ref())
            )));
        }

        let placeholder_ts_expr =
            datafusion::logical_expr::lit(ScalarValue::TimestampMillisecond(Some(0), None))
                .alias(AUTO_CREATED_PLACEHOLDER_TS_COL);

        let timestamp_index = self.schema.timestamp_index();
        let mut remap = name_to_expr;
        let mut new_exprs = Vec::with_capacity(table_col_cnt);

        for (idx, col_schema) in self.schema.column_schemas().iter().enumerate() {
            let col_name = col_schema.name.clone();
            if let Some(expr) = remap.remove(&col_name) {
                let expr = if expr.qualified_name().1 == col_name {
                    expr
                } else {
                    expr.alias(col_name.clone())
                };
                new_exprs.push(expr);
                continue;
            }

            if col_name == AUTO_CREATED_PLACEHOLDER_TS_COL && timestamp_index == Some(idx) {
                new_exprs.push(placeholder_ts_expr.clone());
                continue;
            }

            if col_name == AUTO_CREATED_UPDATE_AT_TS_COL && col_schema.data_type.is_timestamp() {
                new_exprs.push(datafusion::prelude::now().alias(&col_name));
                continue;
            }

            new_exprs.push(Self::null_expr(col_schema));
        }

        if !remap.is_empty() {
            let extra: Vec<_> = remap.keys().cloned().collect();
            return Err(DataFusionError::Plan(format!(
                "Flow output has extra column(s) {:?} not found in sink schema when merge_mode=last_non_null. {}",
                extra,
                format_flow_sink_schema_mismatch(&exprs, self.schema.as_ref())
            )));
        }

        Ok(new_exprs)
    }

    fn null_expr(col_schema: &ColumnSchema) -> Expr {
        Expr::Literal(ScalarValue::Null, None).alias(col_schema.name.clone())
    }

    fn required_columns_for_partial(&self) -> HashSet<String> {
        let mut required = HashSet::new();
        for idx in &self.primary_key_indices {
            if let Some(col) = self.schema.column_schemas().get(*idx) {
                required.insert(col.name.clone());
            }
        }

        if let Some(ts_idx) = self.schema.timestamp_index()
            && let Some(col) = self.schema.column_schemas().get(ts_idx)
            && col.name != AUTO_CREATED_PLACEHOLDER_TS_COL
        {
            required.insert(col.name.clone());
        }

        required
    }
}

fn is_obviously_incompatible_positional_match(
    expr_type: &ConcreteDataType,
    sink_type: &ConcreteDataType,
) -> bool {
    // This is a coarse type-family guard for legacy positional aliasing, not a strict type equality
    // check. For example, numeric width/sign differences are allowed here and left to downstream
    // coercion, and untyped NULL can be coerced to any target type. Clearly different families such
    // as timestamp vs string are rejected early.
    if expr_type.is_null() || expr_type == sink_type {
        return false;
    }

    expr_type.is_timestamp() != sink_type.is_timestamp()
        || expr_type.is_string() != sink_type.is_string()
        || expr_type.is_boolean() != sink_type.is_boolean()
        || expr_type.is_json() != sink_type.is_json()
        || expr_type.is_vector() != sink_type.is_vector()
}

fn duplicate_names(names: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut duplicated = BTreeSet::new();
    for name in names {
        if !seen.insert(name.as_str()) {
            duplicated.insert(name.as_str());
        }
    }
    duplicated.into_iter().map(str::to_string).collect()
}

fn format_flow_sink_schema_mismatch(
    query_exprs: &[Expr],
    sink_schema: &datatypes::schema::Schema,
) -> String {
    let flow_output_columns = query_exprs
        .iter()
        .map(|expr| expr.qualified_name().1)
        .collect::<Vec<_>>();
    let sink_table_columns = sink_schema
        .column_schemas()
        .iter()
        .map(|col| col.name.clone())
        .collect::<Vec<_>>();

    let flow_output_set = flow_output_columns.iter().cloned().collect::<HashSet<_>>();
    let sink_table_set = sink_table_columns.iter().cloned().collect::<HashSet<_>>();

    let mut extra_flow_columns = flow_output_columns
        .iter()
        .filter(|name| !sink_table_set.contains(*name))
        .cloned()
        .collect::<Vec<_>>();
    extra_flow_columns.sort();
    extra_flow_columns.dedup();

    let mut missing_sink_columns = sink_table_columns
        .iter()
        .filter(|name| !flow_output_set.contains(*name))
        .cloned()
        .collect::<Vec<_>>();
    missing_sink_columns.sort();
    missing_sink_columns.dedup();

    format!(
        "Flow output schema does not match sink table schema: found {} flow output columns and {} sink table columns. flow output columns: {:?}, sink table columns: {:?}, extra flow columns not in sink: {:?}, missing sink columns from flow output: {:?}",
        flow_output_columns.len(),
        sink_table_columns.len(),
        flow_output_columns,
        sink_table_columns,
        extra_flow_columns,
        missing_sink_columns
    )
}

impl TreeNodeRewriter for ColumnMatcherRewriter {
    type Node = LogicalPlan;
    fn f_down(&mut self, mut node: Self::Node) -> DfResult<Transformed<Self::Node>> {
        if self.is_rewritten {
            return Ok(Transformed::no(node));
        }

        // if is distinct all, wrap it in a projection
        if let LogicalPlan::Distinct(Distinct::All(_)) = &node {
            let mut exprs = vec![];

            for field in node.schema().fields().iter() {
                exprs.push(Expr::Column(datafusion::common::Column::new_unqualified(
                    field.name(),
                )));
            }

            let projection =
                LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(node.clone()))?);

            node = projection;
        }
        // handle table_scan by wrap it in a projection
        else if let LogicalPlan::TableScan(table_scan) = node {
            let mut exprs = vec![];

            for field in table_scan.projected_schema.fields().iter() {
                exprs.push(Expr::Column(datafusion::common::Column::new(
                    Some(table_scan.table_name.clone()),
                    field.name(),
                )));
            }

            let projection = LogicalPlan::Projection(Projection::try_new(
                exprs,
                Arc::new(LogicalPlan::TableScan(table_scan)),
            )?);

            node = projection;
        }

        // only do rewrite if found the outermost projection
        // if the outermost node is projection, can rewrite the exprs
        // if not, wrap it in a projection
        if let LogicalPlan::Projection(project) = &node {
            let exprs = project.expr.clone();
            let exprs = self.modify_project_exprs(exprs, project.input.schema())?;

            self.is_rewritten = true;
            let new_plan =
                node.with_new_exprs(exprs, node.inputs().into_iter().cloned().collect())?;
            Ok(Transformed::yes(new_plan))
        } else {
            // wrap the logical plan in a projection
            let mut exprs = vec![];
            for field in node.schema().fields().iter() {
                exprs.push(Expr::Column(datafusion::common::Column::new_unqualified(
                    field.name(),
                )));
            }
            let exprs = self.modify_project_exprs(exprs, node.schema())?;
            self.is_rewritten = true;
            let new_plan =
                LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(node.clone()))?);
            Ok(Transformed::yes(new_plan))
        }
    }

    /// We might add new columns, so we need to recompute the schema
    fn f_up(&mut self, node: Self::Node) -> DfResult<Transformed<Self::Node>> {
        node.recompute_schema().map(Transformed::yes)
    }
}

/// Append `extra_filter` to the first `Filter` reached by the bottom-up (`f_up`) rewrite, or wrap
/// the first `TableScan` reached in a new `Filter`.
///
/// `f_up` visits children before their parent, so a `TableScan` is reached before any `Filter`
/// above it: for a plain `Filter(WHERE, TableScan)` the added predicate is therefore stacked as a
/// new `Filter` above the scan rather than merged into the user's `WHERE`. Only the first match is
/// rewritten.
#[derive(Debug)]
pub struct AddFilterRewriter {
    extra_filter: Expr,
    is_rewritten: bool,
}

impl AddFilterRewriter {
    pub fn new(filter: Expr) -> Self {
        Self {
            extra_filter: filter,
            is_rewritten: false,
        }
    }
}

impl TreeNodeRewriter for AddFilterRewriter {
    type Node = LogicalPlan;
    fn f_up(&mut self, node: Self::Node) -> DfResult<Transformed<Self::Node>> {
        if self.is_rewritten {
            return Ok(Transformed::no(node));
        }
        match node {
            LogicalPlan::Filter(mut filter) => {
                filter.predicate = filter.predicate.and(self.extra_filter.clone());
                self.is_rewritten = true;
                Ok(Transformed::yes(LogicalPlan::Filter(filter)))
            }
            LogicalPlan::TableScan(_) => {
                // add a new filter
                let filter =
                    datafusion_expr::Filter::try_new(self.extra_filter.clone(), Arc::new(node))?;
                self.is_rewritten = true;
                Ok(Transformed::yes(LogicalPlan::Filter(filter)))
            }
            _ => Ok(Transformed::no(node)),
        }
    }
}

#[cfg(test)]
mod native_flow_tests {
    use std::sync::Arc;

    use api::v1::column_def::try_as_column_schema;
    use catalog::RegisterTableRequest;
    use catalog::memory::new_memory_catalog_manager;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use query::options::QueryOptions;
    use query::{QueryEngineFactory, QueryEngineRef};
    use session::context::{QueryContext, QueryContextRef};
    use table::metadata::{TableInfoBuilder, TableMetaBuilder};
    use table::test_util::EmptyTable;

    use super::*;
    use crate::batching_mode::table_creator::{QueryType, create_table_with_expr};

    fn native_engine() -> QueryEngineRef {
        let catalog = new_memory_catalog_manager().unwrap();
        for (table_id, name, tags) in [
            (1026, "http_requests", &["host"][..]),
            (1027, "other_requests", &["host"][..]),
            (1028, "histogram_requests", &["le", "tag4", "tag5"][..]),
        ] {
            let mut columns = vec![
                ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
            ];
            columns.extend(
                tags.iter()
                    .map(|tag| ColumnSchema::new(*tag, ConcreteDataType::string_datatype(), true)),
            );
            columns.push(ColumnSchema::new(
                "val",
                ConcreteDataType::float64_datatype(),
                true,
            ));
            let meta = TableMetaBuilder::empty()
                .schema(Arc::new(Schema::new(columns)))
                .primary_key_indices((1..=tags.len()).collect())
                .value_indices(vec![tags.len() + 1])
                .engine("mito".to_string())
                .next_column_id(8)
                .build()
                .unwrap();
            let info = TableInfoBuilder::default()
                .table_id(table_id)
                .name(name.to_string())
                .meta(meta)
                .build()
                .unwrap();
            catalog
                .register_table_sync(RegisterTableRequest {
                    catalog: "greptime".to_string(),
                    schema: "public".to_string(),
                    table_name: name.to_string(),
                    table_id,
                    table: EmptyTable::from_table_info(&info),
                })
                .unwrap();
        }
        QueryEngineFactory::new(
            catalog,
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine()
    }

    fn native_context() -> QueryContextRef {
        let mut ctx = QueryContext::arc().as_ref().clone();
        ctx.set_extension(query::promql::planner::NATIVE_PROMQL_EXTENSION_KEY, "true");
        Arc::new(ctx)
    }

    fn sink_schema(plan: &LogicalPlan) -> (Arc<Schema>, Vec<usize>) {
        let create = create_table_with_expr(
            plan,
            &["greptime".into(), "public".into(), "sink".into()],
            &QueryType::Tql,
        )
        .unwrap();
        let columns = create
            .column_defs
            .iter()
            .map(|def| try_as_column_schema(def).unwrap())
            .collect::<Vec<_>>();
        let primary_keys = create
            .primary_keys
            .iter()
            .map(|key| {
                columns
                    .iter()
                    .position(|column| &column.name == key)
                    .unwrap()
            })
            .collect();
        (Arc::new(Schema::new(columns)), primary_keys)
    }

    fn field_names(plan: &LogicalPlan) -> Vec<&str> {
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect()
    }

    #[tokio::test]
    async fn test_native_flow_relation_schema_and_count_values_fallback() {
        let engine = native_engine();
        let ctx = native_context();
        let planner = engine.planner();
        let rate = "TQL EVAL (0, 15, '5s') rate(http_requests[5m])";
        let stmt = parse_flow_query(&ctx, rate).unwrap();
        let expected = planner.plan_relation(&stmt, ctx.clone()).await.unwrap();
        let plan = sql_to_df_plan_for_flow(ctx.clone(), engine.clone(), rate, false)
            .await
            .unwrap();
        assert_eq!(plan.schema(), expected.schema());
        assert!(query::promql::planner::plan_is_native(&plan));
        let (rate_schema, rate_primary_keys) = sink_schema(&plan);
        let rate_matched = gen_plan_with_matching_schema(
            rate,
            ctx.clone(),
            engine.clone(),
            rate_schema,
            &rate_primary_keys,
            false,
        )
        .await
        .unwrap();
        assert!(query::promql::planner::plan_is_native(&rate_matched));
        assert_eq!(field_names(&plan), field_names(&rate_matched));
        assert!(
            plan.schema()
                .fields()
                .iter()
                .all(|field| field.name() != METRIC_NAME_COLUMN)
        );

        for count in [
            r#"TQL EVAL (0, 15, '5s') count_values("status_code", http_requests)"#,
            r#"TQL EVAL (0, 15, '5s') ((count_values("status_code", http_requests)))"#,
        ] {
            let stmt = parse_flow_query(&ctx, count).unwrap();
            assert!(matches!(
                planner.plan_relation(&stmt, ctx.clone()).await,
                Err(query::error::Error::NativeColumnsNotPublishable { .. })
            ));
            let native = planner.plan(&stmt, ctx.clone()).await.unwrap();
            let native_float_columns = native
                .schema()
                .fields()
                .iter()
                .filter(|field| field.data_type() == &ArrowDataType::Float64)
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>();
            assert_eq!(native_float_columns.len(), 1);
            for optimize in [false, true] {
                let plan = sql_to_df_plan_for_flow(ctx.clone(), engine.clone(), count, optimize)
                    .await
                    .unwrap();
                assert!(query::promql::planner::plan_is_native(&plan));
                assert_eq!(
                    field_names(&plan),
                    field_names(&native)
                        .into_iter()
                        .filter(|name| *name != METRIC_NAME_COLUMN)
                        .collect::<Vec<_>>()
                );
                assert_eq!(
                    plan.schema()
                        .fields()
                        .iter()
                        .filter(|field| field.data_type() == &ArrowDataType::Float64)
                        .map(|field| field.name().as_str())
                        .collect::<Vec<_>>(),
                    native_float_columns
                );
                let (schema, primary_keys) = sink_schema(&plan);
                assert_eq!(primary_keys.len(), 1);
                assert_eq!(schema.column_schemas()[primary_keys[0]].name, "status_code");
                let matched = gen_plan_with_matching_schema(
                    count,
                    ctx.clone(),
                    engine.clone(),
                    schema,
                    &primary_keys,
                    false,
                )
                .await
                .unwrap();
                assert!(query::promql::planner::plan_is_native(&matched));
                assert_eq!(field_names(&plan), field_names(&matched));
            }
        }
    }

    #[tokio::test]
    async fn test_histogram_quantile_fallback_drops_only_synthetic_metric_name() {
        let engine = native_engine();
        let ctx = native_context();
        let planner = engine.planner();
        let histogram = r#"TQL EVAL (0, 15, '5s') histogram_quantile(0.5, sum by (le, tag4, tag5) (avg_over_time(histogram_requests[30m])))"#;
        let stmt = parse_flow_query(&ctx, histogram).unwrap();
        assert!(matches!(
            planner.plan_relation(&stmt, ctx.clone()).await,
            Err(query::error::Error::NativeColumnsNotPublishable { .. })
        ));
        let native = planner.plan(&stmt, ctx.clone()).await.unwrap();
        let native_names = field_names(&native)
            .into_iter()
            .filter(|name| *name != METRIC_NAME_COLUMN)
            .collect::<Vec<_>>();

        for optimize in [false, true] {
            let plan = sql_to_df_plan_for_flow(ctx.clone(), engine.clone(), histogram, optimize)
                .await
                .unwrap();
            assert!(query::promql::planner::plan_is_native(&plan));
            assert_eq!(field_names(&plan), native_names);
            assert!(field_names(&plan).contains(&"tag4"));
            assert!(field_names(&plan).contains(&"tag5"));
            assert!(!field_names(&plan).contains(&"le"));
            assert!(
                plan.schema()
                    .fields()
                    .iter()
                    .all(|field| field.name() != METRIC_NAME_COLUMN)
            );

            let (schema, primary_keys) = sink_schema(&plan);
            let primary_key_names = primary_keys
                .iter()
                .map(|index| schema.column_schemas()[*index].name.as_str())
                .collect::<Vec<_>>();
            assert_eq!(primary_key_names, vec!["tag4", "tag5"]);
            let matched = gen_plan_with_matching_schema(
                histogram,
                ctx.clone(),
                engine.clone(),
                schema,
                &primary_keys,
                false,
            )
            .await
            .unwrap();
            assert!(query::promql::planner::plan_is_native(&matched));
            assert_eq!(field_names(&plan), field_names(&matched));
        }
    }

    #[test]
    fn test_metric_name_fallback_rejects_series_identity_loss() {
        let ctx = native_context();
        for (query, allowed) in [
            (r#"count_values("sample", http_requests)"#, true),
            (r#"((count_values("sample", http_requests)))"#, true),
            (r#"count_values by (host) ("sample", http_requests)"#, true),
            (
                r#"count_values by (__name__) ("sample", http_requests)"#,
                false,
            ),
            (r#"count_values("__name__", http_requests)"#, false),
            (
                r#"count_values("sample", http_requests or other_requests)"#,
                false,
            ),
            (r#"count_values("sample", {__name__=~"http_.*"})"#, false),
            (r#"rate(http_requests[5m])"#, false),
            (
                r#"histogram_quantile(0.5, sum by (le, tag4, tag5) (avg_over_time(histogram_requests[30m])))"#,
                true,
            ),
            (
                r#"histogram_quantile(0.5, (sum by (le, tag4, tag5) (avg_over_time(histogram_requests[30m]))))"#,
                true,
            ),
            (
                r#"histogram_quantile(0.5, sum without (le) (avg_over_time(histogram_requests[30m])))"#,
                false,
            ),
            (
                r#"histogram_quantile(0.5, sum by (tag4, tag5) (avg_over_time(histogram_requests[30m])))"#,
                false,
            ),
            (
                r#"histogram_quantile(0.5, topk(1, histogram_requests))"#,
                false,
            ),
            (
                r#"histogram_quantile(0.5, sum by (__name__, le, tag4, tag5) (avg_over_time(histogram_requests[30m])))"#,
                false,
            ),
            (r#"histogram_quantile(0.5, histogram_requests)"#, false),
            (
                r#"histogram_quantile(0.5, sum by (le) (avg_over_time({__name__=~"histogram_.*"}[30m])))"#,
                false,
            ),
            (
                r#"histogram_quantile(0.5, count_values("__name__", histogram_requests))"#,
                false,
            ),
        ] {
            let sql = format!("TQL EVAL (0, 15, '5s') {query}");
            let stmt = parse_flow_query(&ctx, &sql).unwrap();
            assert_eq!(allowed, can_drop_metric_name(&stmt), "{query}");
        }
    }

    #[tokio::test]
    async fn test_native_flow_keeps_existing_metric_name_sink_and_other_errors() {
        let engine = native_engine();
        let ctx = native_context();
        let sql = r#"TQL EVAL (0, 15, '5s') label_replace(http_requests, "__name__", "same", "__name__", "(.*)")"#;
        let stmt = parse_flow_query(&ctx, sql).unwrap();
        assert!(
            engine
                .planner()
                .plan_relation(&stmt, ctx.clone())
                .await
                .is_err()
        );
        assert!(
            sql_to_df_plan_for_flow(ctx.clone(), engine.clone(), sql, false)
                .await
                .is_err()
        );
        let native = engine.planner().plan(&stmt, ctx.clone()).await.unwrap();
        let (schema, primary_keys) = sink_schema(&native);
        assert!(
            primary_keys
                .iter()
                .any(|index| schema.column_schemas()[*index].name == METRIC_NAME_COLUMN)
        );
        let planned = sql_to_df_plan_for_sink(ctx.clone(), engine.clone(), sql, &schema, false)
            .await
            .unwrap();
        assert_eq!(native.schema(), planned.schema());
        let matched = gen_plan_with_matching_schema(
            sql,
            ctx.clone(),
            engine.clone(),
            schema,
            &primary_keys,
            false,
        )
        .await
        .unwrap();
        assert!(
            matched
                .schema()
                .fields()
                .iter()
                .any(|field| field.name() == METRIC_NAME_COLUMN)
        );

        let invalid = "TQL EVAL (0, 15, '5s') rate(http_requests[5m], http_requests[5m])";
        assert!(parse_flow_query(&ctx, invalid).is_err());
        assert!(
            sql_to_df_plan_for_flow(ctx, engine, invalid, false)
                .await
                .is_err()
        );
    }
}
