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

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;

use arrow_schema::DataType;
use catalog_api::table_source::DfTableSourceProvider;
use chrono::{DateTime, Utc};
use common_function::aggrs::aggr_wrapper::get_aggr_func;
use common_time::interval::{MS_PER_DAY, NANOS_PER_MILLI};
use common_time::timestamp::TimeUnit;
use common_time::{IntervalDayTime, IntervalMonthDayNano, IntervalYearMonth, Timestamp, Timezone};
use datafusion::datasource::DefaultTableSource;
use datafusion::prelude::Column;
use datafusion::scalar::ScalarValue;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeRewriter};
use datafusion_common::{DFSchema, DataFusionError, Result as DFResult};
use datafusion_expr::expr::WildcardOptions;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::utils::expr_to_columns;
use datafusion_expr::{
    Aggregate, Analyze, Cast, Distinct, DistinctOn, Explain, Expr, ExprSchemable, Extension,
    Literal, LogicalPlan, LogicalPlanBuilder, Projection,
};
use datafusion_optimizer::simplify_expressions::ExprSimplifier;
use datatypes::prelude::ConcreteDataType;
use datatypes::schema::TIME_INDEX_KEY;
use promql_parser::util::parse_duration;
use session::context::QueryContextRef;
use snafu::{OptionExt, ResultExt, ensure};
use table::table::adapter::DfTableProviderAdapter;

use crate::error::{
    CatalogSnafu, RangeQuerySnafu, Result, TimeIndexNotFoundSnafu, UnknownTableSnafu,
};
use crate::range_select::plan::{Fill, RangeFn, RangeSelect};

/// `RangeExprRewriter` will recursively search certain `Expr`, find all `range_fn` scalar udf contained in `Expr`,
/// and collect the information required by the RangeSelect query,
/// and finally modify the `range_fn` scalar udf to an ordinary column field.
pub struct RangeExprRewriter<'a> {
    input_plan: &'a Arc<LogicalPlan>,
    align: Duration,
    align_to: i64,
    by: Vec<Expr>,
    /// Use `BTreeSet` to avoid in case like `avg(a) RANGE '5m' + avg(a) RANGE '5m'`, duplicate range expr `avg(a) RANGE '5m'` be calculate twice
    range_fn: BTreeSet<RangeFn>,
    sub_aggr: &'a Aggregate,
    query_ctx: &'a QueryContextRef,
}

impl RangeExprRewriter<'_> {
    pub fn get_range_expr(&self, args: &[Expr], i: usize) -> DFResult<Expr> {
        match args.get(i) {
            Some(Expr::Column(column)) => {
                let index = self.sub_aggr.schema.index_of_column(column)?;
                let len = self.sub_aggr.group_expr.len();
                self.sub_aggr
                    .aggr_expr
                    .get(index - len)
                    .cloned()
                    .ok_or(DataFusionError::Plan(
                        "Range expr not found in underlying Aggregate Plan".into(),
                    ))
            }
            Some(Expr::Alias(alias)) => {
                self.get_range_expr(std::slice::from_ref(alias.expr.as_ref()), 0)
            }
            other => Err(dispose_parse_error(other)),
        }
    }
}

#[inline]
fn dispose_parse_error(expr: Option<&Expr>) -> DataFusionError {
    DataFusionError::Plan(
        expr.map(|x| {
            format!(
                "Illegal argument `{}` in range select query",
                x.schema_name()
            )
        })
        .unwrap_or("Missing argument in range select query".into()),
    )
}

fn parse_str_expr(args: &[Expr], i: usize) -> DFResult<&str> {
    match args.get(i) {
        Some(Expr::Literal(ScalarValue::Utf8(Some(str)), _)) => Ok(str.as_str()),
        other => Err(dispose_parse_error(other)),
    }
}

fn parse_expr_to_string(args: &[Expr], i: usize) -> DFResult<String> {
    match args.get(i) {
        Some(Expr::Literal(ScalarValue::Utf8(Some(str)), _)) => Ok(str.clone()),
        Some(expr) => Ok(expr.schema_name().to_string()),
        None => Err(dispose_parse_error(None)),
    }
}

fn time_millisecond_overflow(expr: &Expr) -> DataFusionError {
    DataFusionError::Plan(format!(
        "overflow converting `{}` to milliseconds in range select query",
        expr.schema_name()
    ))
}

fn seconds_to_millisecond(seconds: i64, expr: &Expr) -> DFResult<i64> {
    seconds
        .checked_mul(1_000)
        .ok_or_else(|| time_millisecond_overflow(expr))
}

/// Parse a duration expr:
/// 1. duration string (e.g. `'1h'`)
/// 2. Interval expr (e.g. `INTERVAL '1 year 3 hours 20 minutes'`)
/// 3. An interval expr can be evaluated at the logical plan stage (e.g. `INTERVAL '2' day - INTERVAL '1' day`)
fn parse_duration_expr(args: &[Expr], i: usize) -> DFResult<Duration> {
    match args.get(i) {
        Some(Expr::Literal(ScalarValue::Utf8(Some(str)), _)) => {
            parse_duration(str).map_err(DataFusionError::Plan)
        }
        Some(expr) => {
            let ms = evaluate_expr_to_millisecond(args, i, true, None)?;
            if ms <= 0 {
                return Err(dispose_parse_error(Some(expr)));
            }
            Ok(Duration::from_millis(ms as u64))
        }
        None => Err(dispose_parse_error(None)),
    }
}

/// Evaluate a time calculation expr, case like:
/// 1. `INTERVAL '1' day + INTERVAL '1 year 2 hours 3 minutes'`
/// 2. `now() - INTERVAL '1' day` (when `interval_only==false`)
///
/// Output a millisecond timestamp
///
/// if `interval_only==true`, only accept expr with all interval type (case 2 will return a error)
fn evaluate_expr_to_millisecond(
    args: &[Expr],
    i: usize,
    interval_only: bool,
    scheduled_time: Option<DateTime<Utc>>,
) -> DFResult<i64> {
    let Some(expr) = args.get(i) else {
        return Err(dispose_parse_error(None));
    };
    if interval_only && !interval_only_in_expr(expr) {
        return Err(dispose_parse_error(Some(expr)));
    }
    let info = match scheduled_time {
        Some(dt) => SimplifyContext::builder()
            .with_query_execution_start_time(Some(dt))
            .build(),
        None => SimplifyContext::builder().with_current_time().build(),
    };
    let simplify_expr = ExprSimplifier::new(info).simplify(expr.clone())?;
    match simplify_expr {
        Expr::Literal(ScalarValue::TimestampNanosecond(ts_nanos, _), _) => {
            ts_nanos.map(|v| v.div_euclid(NANOS_PER_MILLI))
        }
        Expr::Literal(ScalarValue::DurationNanosecond(ts_nanos), _) => {
            ts_nanos.map(|v| v / NANOS_PER_MILLI)
        }
        Expr::Literal(ScalarValue::TimestampMicrosecond(ts_micros, _), _) => {
            ts_micros.map(|v| v.div_euclid(1_000))
        }
        Expr::Literal(ScalarValue::DurationMicrosecond(ts_micros), _) => {
            ts_micros.map(|v| v / 1_000)
        }
        Expr::Literal(ScalarValue::TimestampMillisecond(ts_millis, _), _)
        | Expr::Literal(ScalarValue::DurationMillisecond(ts_millis), _) => ts_millis,
        Expr::Literal(ScalarValue::TimestampSecond(ts_secs, _), _)
        | Expr::Literal(ScalarValue::DurationSecond(ts_secs), _) => ts_secs
            .map(|v| seconds_to_millisecond(v, expr))
            .transpose()?,
        // We don't support interval with months as days in a month is unclear.
        Expr::Literal(ScalarValue::IntervalYearMonth(interval), _) => interval
            .map(|v| {
                let interval = IntervalYearMonth::from_i32(v);
                if interval.months != 0 {
                    return Err(DataFusionError::Plan(format!(
                        "Year or month interval is not allowed in range query: {}",
                        expr.schema_name()
                    )));
                }

                Ok(0)
            })
            .transpose()?,
        Expr::Literal(ScalarValue::IntervalDayTime(interval), _) => interval.map(|v| {
            let interval = IntervalDayTime::from(v);
            interval.as_millis()
        }),
        Expr::Literal(ScalarValue::IntervalMonthDayNano(interval), _) => interval
            .map(|v| {
                let interval = IntervalMonthDayNano::from(v);
                if interval.months != 0 {
                    return Err(DataFusionError::Plan(format!(
                        "Year or month interval is not allowed in range query: {}",
                        expr.schema_name()
                    )));
                }

                let day_millis = (interval.days as i64)
                    .checked_mul(MS_PER_DAY)
                    .ok_or_else(|| time_millisecond_overflow(expr))?;
                let nanosecond_millis = interval.nanoseconds.div_euclid(NANOS_PER_MILLI);
                day_millis
                    .checked_add(nanosecond_millis)
                    .ok_or_else(|| time_millisecond_overflow(expr))
            })
            .transpose()?,
        _ => None,
    }
    .ok_or_else(|| {
        DataFusionError::Plan(format!(
            "{} is not a expr can be evaluate and use in range query",
            expr.schema_name()
        ))
    })
}

/// Parse the `align to` clause and return a UTC timestamp with unit of millisecond,
/// which is used as the basis for dividing time slot during the align operation.
/// 1. NOW: align to current execute time
/// 2. Timestamp string: align to specific timestamp
/// 3. An expr can be evaluated at the logical plan stage (e.g. `now() - INTERVAL '1' day`)
/// 4. leave empty (as Default Option): align to local midnight in the zone's standard time
fn parse_align_to(
    args: &[Expr],
    i: usize,
    timezone: Option<&Timezone>,
    scheduled_time: Option<DateTime<Utc>>,
) -> DFResult<i64> {
    let Ok(s) = parse_str_expr(args, i) else {
        return evaluate_expr_to_millisecond(args, i, false, scheduled_time);
    };
    let upper = s.to_uppercase();
    match upper.as_str() {
        "NOW" => {
            return Ok(scheduled_time
                .map(|dt| dt.timestamp_millis())
                .unwrap_or_else(|| Timestamp::current_millis().value()));
        }
        // default align to local midnight in the zone's standard time
        "" => {
            let Some(timezone) = timezone else {
                return Ok(0);
            };
            let now = scheduled_time.unwrap_or_else(Utc::now);
            return Ok(-timezone.standard_offset_at(now) * 1000);
        }
        _ => (),
    }

    Timestamp::from_str(s, timezone)
        .map_err(|e| {
            DataFusionError::Plan(format!(
                "Illegal `align to` argument `{}` in range select query, can't be parse as NOW/CALENDAR/Timestamp, error: {}",
                s, e
            ))
        })?.convert_to(TimeUnit::Millisecond).map(|x|x.value()).ok_or(DataFusionError::Plan(format!(
            "Illegal `align to` argument `{}` in range select query, can't be convert to a valid Timestamp",
            s
        ))
        )
}

fn parse_expr_list(args: &[Expr], start: usize, len: usize) -> DFResult<Vec<Expr>> {
    let mut outs = Vec::with_capacity(len);
    for i in start..start + len {
        outs.push(match &args.get(i) {
            Some(
                Expr::Column(_)
                | Expr::Literal(_, _)
                | Expr::BinaryExpr(_)
                | Expr::ScalarFunction(_),
            ) => args[i].clone(),
            Some(Expr::Alias(alias)) if matches!(*alias.expr, Expr::ScalarFunction(_)) => {
                args[i].clone()
            }
            other => {
                return Err(dispose_parse_error(*other));
            }
        });
    }
    Ok(outs)
}

macro_rules! inconsistent_check {
    ($self: ident.$name: ident, $cond: expr) => {
        if $cond && $self.$name != $name {
            return Err(DataFusionError::Plan(
                concat!(
                    "Inconsistent ",
                    stringify!($name),
                    " given in Range Function Rewrite"
                )
                .into(),
            ));
        } else {
            $self.$name = $name;
        }
    };
}

impl TreeNodeRewriter for RangeExprRewriter<'_> {
    type Node = Expr;

    fn f_down(&mut self, node: Expr) -> DFResult<Transformed<Expr>> {
        if let Expr::ScalarFunction(func) = &node
            && func.name() == "range_fn"
        {
            // `range_fn(func, range, fill, byc, [byv], align, to)`
            // `[byv]` are variadic arguments, byc indicate the length of arguments
            let range_expr = self.get_range_expr(&func.args, 0)?;
            let range = parse_duration_expr(&func.args, 1)?;
            let byc = str::parse::<usize>(parse_str_expr(&func.args, 3)?)
                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            let by = parse_expr_list(&func.args, 4, byc)?;
            let align = parse_duration_expr(&func.args, byc + 4)?;
            let scheduled_time =
                crate::options::parse_scheduled_time_datetime(&self.query_ctx.extensions())
                    .map_err(|err| DataFusionError::Plan(err.to_string()))?;
            let align_to = parse_align_to(
                &func.args,
                byc + 5,
                Some(&self.query_ctx.timezone()),
                scheduled_time,
            )?;
            let mut data_type = range_expr.get_type(self.input_plan.schema())?;
            let mut need_cast = false;
            let fill = Fill::try_from_str(parse_str_expr(&func.args, 2)?, &data_type)?;
            if matches!(fill, Some(Fill::Linear)) && data_type.is_integer() {
                data_type = DataType::Float64;
                need_cast = true;
            }
            inconsistent_check!(self.by, !self.by.is_empty());
            inconsistent_check!(self.align, self.align != Duration::default());
            inconsistent_check!(self.align_to, self.align_to != 0);
            let range_fn = RangeFn {
                name: if let Some(fill) = &fill {
                    format!(
                        "{} RANGE {} FILL {}",
                        range_expr.schema_name(),
                        parse_expr_to_string(&func.args, 1)?,
                        fill
                    )
                } else {
                    format!(
                        "{} RANGE {}",
                        range_expr.schema_name(),
                        parse_expr_to_string(&func.args, 1)?,
                    )
                },
                data_type,
                expr: range_expr,
                range,
                fill,
                need_cast,
            };
            let alias = Expr::Column(Column::from_name(range_fn.name.clone()));
            self.range_fn.insert(range_fn);
            return Ok(Transformed::yes(alias));
        }
        Ok(Transformed::no(node))
    }
}

/// In order to implement RangeSelect query like `avg(field_0) RANGE '5m' FILL NULL`,
/// All RangeSelect query items are converted into udf scalar function in sql parse stage, with format like `range_fn(avg(field_0), .....)`.
/// `range_fn` contains all the parameters we need to execute RangeSelect.
/// In order to correctly execute the query process of range select, we need to modify the query plan generated by datafusion.
/// We need to recursively find the entire LogicalPlan, and find all `range_fn` scalar udf contained in the project plan,
/// collecting info we need to generate RangeSelect Query LogicalPlan and rewrite th original LogicalPlan.
pub struct RangePlanRewriter {
    table_provider: DfTableSourceProvider,
    query_ctx: QueryContextRef,
}

impl RangePlanRewriter {
    pub fn new(table_provider: DfTableSourceProvider, query_ctx: QueryContextRef) -> Self {
        Self {
            table_provider,
            query_ctx,
        }
    }

    pub async fn rewrite(&mut self, plan: LogicalPlan) -> Result<LogicalPlan> {
        match self.rewrite_logical_plan(&plan).await? {
            Some(new_plan) => Ok(new_plan),
            None => Ok(plan),
        }
    }

    /// Rewrites `plan` bottom-up and returns `None` if nothing changed.
    ///
    /// The walk uses explicit stacks rather than recursion because plans such as long
    /// `UNION ALL` chains can be deep enough to overflow the thread stack.
    async fn rewrite_logical_plan(&mut self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        let mut pending = vec![plan];
        let mut nodes = vec![];
        while let Some(node) = pending.pop() {
            let inputs = node.inputs();
            pending.extend(inputs.iter().copied());
            nodes.push((node, inputs));
        }
        // In reverse, `nodes` lists every node after all of its inputs, which come in order,
        // so the results of a node's inputs are the last entries of `rewritten`.
        let mut rewritten = vec![];
        for (node, inputs) in nodes.into_iter().rev() {
            let new_inputs = rewritten.split_off(rewritten.len() - inputs.len());
            rewritten.push(self.rewrite_plan_node(node, inputs, new_inputs).await?);
        }
        Ok(rewritten.pop().flatten())
    }

    /// Rewrites a single node, given the rewrite results of its `inputs`.
    async fn rewrite_plan_node(
        &mut self,
        plan: &LogicalPlan,
        inputs: Vec<&LogicalPlan>,
        new_inputs: Vec<Option<LogicalPlan>>,
    ) -> Result<Option<LogicalPlan>> {
        match plan {
            LogicalPlan::Projection(Projection { expr, input, .. })
                if have_range_in_exprs(expr) =>
            {
                let (aggr_plan, input) = if let LogicalPlan::Aggregate(aggr) = input.as_ref() {
                    // Expr like `rate(max(a) RANGE '6m') RANGE '6m'` have legal syntax but illegal semantic.
                    if have_range_in_exprs(&aggr.aggr_expr) {
                        return RangeQuerySnafu {
                            msg: "Nest Range Query is not allowed",
                        }
                        .fail();
                    }
                    (aggr, aggr.input.clone())
                } else {
                    return RangeQuerySnafu {
                        msg: "Window functions is not allowed in Range Query",
                    }
                    .fail();
                };
                let query_ctx = self.query_ctx.clone();
                let mut range_rewriter = RangeExprRewriter {
                    input_plan: &input,
                    align: Duration::default(),
                    align_to: 0,
                    by: vec![],
                    range_fn: BTreeSet::new(),
                    sub_aggr: aggr_plan,
                    query_ctx: &query_ctx,
                };
                let new_expr = expr
                    .iter()
                    .map(|expr| expr.clone().rewrite(&mut range_rewriter).map(|x| x.data))
                    .collect::<DFResult<Vec<_>>>()?;
                let need_default_by = range_rewriter.by.is_empty();
                let (time_index, default_by) =
                    self.get_index_by(input.schema(), need_default_by).await?;
                if need_default_by {
                    range_rewriter.by = default_by;
                }
                let range_exprs = range_rewriter.range_fn.into_iter().collect::<Vec<_>>();
                let input = Arc::new(build_range_input_projection(
                    input.as_ref(),
                    &range_exprs,
                    &time_index,
                    &range_rewriter.by,
                )?);
                let range_select = RangeSelect::try_new(
                    input,
                    range_exprs,
                    range_rewriter.align,
                    range_rewriter.align_to,
                    time_index,
                    range_rewriter.by,
                    &new_expr,
                )?;
                let no_additional_project = range_select.schema_project.is_some();
                let range_plan = LogicalPlan::Extension(Extension {
                    node: Arc::new(range_select),
                });
                if no_additional_project {
                    Ok(Some(range_plan))
                } else {
                    let project_plan = LogicalPlanBuilder::from(range_plan)
                        .project(new_expr)
                        .and_then(|x| x.build())?;
                    Ok(Some(project_plan))
                }
            }
            _ => {
                if new_inputs.iter().any(|x| x.is_some()) {
                    let inputs: Vec<LogicalPlan> = new_inputs
                        .into_iter()
                        .zip(inputs)
                        .map(|(x, y)| match x {
                            Some(plan) => plan,
                            None => y.clone(),
                        })
                        .collect();
                    // Due to the limitations of Datafusion, for `LogicalPlan::Analyze` and `LogicalPlan::Explain`,
                    // directly using the method `with_new_inputs` to rebuild a new `LogicalPlan` will cause an error,
                    // so here we directly use the `LogicalPlanBuilder` to build a new plan.
                    let plan = match plan {
                        LogicalPlan::Analyze(Analyze { verbose, .. }) => {
                            ensure!(
                                inputs.len() == 1,
                                RangeQuerySnafu {
                                    msg: "Illegal subplan nums when rewrite Analyze logical plan",
                                }
                            );
                            LogicalPlanBuilder::from(inputs[0].clone())
                                .explain(*verbose, true)?
                                .build()
                        }
                        LogicalPlan::Explain(Explain { verbose, .. }) => {
                            ensure!(
                                inputs.len() == 1,
                                RangeQuerySnafu {
                                    msg: "Illegal subplan nums when rewrite Explain logical plan",
                                }
                            );
                            LogicalPlanBuilder::from(inputs[0].clone())
                                .explain(*verbose, false)?
                                .build()
                        }
                        LogicalPlan::Distinct(Distinct::On(DistinctOn {
                            on_expr,
                            select_expr,
                            sort_expr,
                            ..
                        })) => {
                            ensure!(
                                inputs.len() == 1,
                                RangeQuerySnafu {
                                    msg: "Illegal subplan nums when rewrite DistinctOn logical plan",
                                }
                            );
                            LogicalPlanBuilder::from(inputs[0].clone())
                                .distinct_on(
                                    on_expr.clone(),
                                    select_expr.clone(),
                                    sort_expr.clone(),
                                )?
                                .build()
                        }
                        _ => plan.with_new_exprs(plan.expressions(), inputs),
                    }?;
                    Ok(Some(plan))
                } else {
                    Ok(None)
                }
            }
        }
    }

    /// Finds the time index column and default row-key grouping from the input schema.
    ///
    /// Returns `(time_index, [row_columns])` to the rewriter. If the user omits `BY`,
    /// `[row_columns]` is used as the default time-series grouping.
    ///
    /// For derived inputs such as subqueries, joins, or set operations, the source table
    /// qualifier may no longer resolve back to a table provider. In that case we can still
    /// recover the time index from column metadata, but we cannot safely reconstruct the
    /// original row-key columns, so omitted `BY` must be rejected by the caller.
    async fn get_index_by(
        &mut self,
        schema: &Arc<DFSchema>,
        need_default_by: bool,
    ) -> Result<(Expr, Vec<Expr>)> {
        #[allow(deprecated)]
        let mut time_index_expr = Expr::Wildcard {
            qualifier: None,
            options: Box::new(WildcardOptions::default()),
        };
        let mut default_by = vec![];
        let metadata_time_index_expr = (0..schema.fields().len()).find_map(|i| {
            let (qualifier, field) = schema.qualified_field(i);
            if field.metadata().contains_key(TIME_INDEX_KEY)
                && matches!(field.data_type(), DataType::Timestamp(_, _))
            {
                Some(Expr::Column(Column::new(
                    qualifier.cloned(),
                    field.name().clone(),
                )))
            } else {
                None
            }
        });
        for i in 0..schema.fields().len() {
            let (qualifier, _) = schema.qualified_field(i);
            if let Some(table_ref) = qualifier {
                let table_source = match self.table_provider.resolve_table(table_ref.clone()).await
                {
                    Ok(table_source) => table_source,
                    Err(error) => {
                        // `TableNotExist` here usually means the qualifier now refers to a derived
                        // input instead of a base table. Skip it and let the checks below take the
                        // time index from field metadata or report `TimeIndexNotFound`.
                        if matches!(&error, catalog_api::error::Error::TableNotExist { .. }) {
                            continue;
                        }
                        return Err(error).context(CatalogSnafu);
                    }
                };
                let table = table_source
                    .downcast_ref::<DefaultTableSource>()
                    .context(UnknownTableSnafu)?
                    .table_provider
                    .downcast_ref::<DfTableProviderAdapter>()
                    .context(UnknownTableSnafu)?
                    .table();
                let schema = table.schema();
                let time_index_column =
                    schema
                        .timestamp_column()
                        .with_context(|| TimeIndexNotFoundSnafu {
                            table: table_ref.to_string(),
                        })?;
                // assert time_index's datatype is timestamp
                if let ConcreteDataType::Timestamp(_) = time_index_column.data_type {
                    default_by = table
                        .table_info()
                        .meta
                        .row_key_column_names()
                        .map(|key| Expr::Column(Column::new(Some(table_ref.clone()), key)))
                        .collect();
                    // If the user does not specify a primary key when creating a table,
                    // then by default all data will be aggregated into one time series,
                    // which is equivalent to using `by(1)` in SQL
                    if default_by.is_empty() {
                        default_by = vec![1.lit()];
                    }
                    time_index_expr = Expr::Column(Column::new(
                        Some(table_ref.clone()),
                        time_index_column.name.clone(),
                    ));
                }
            }
        }
        #[allow(deprecated)]
        if matches!(time_index_expr, Expr::Wildcard { .. })
            && let Some(expr) = metadata_time_index_expr
        {
            common_telemetry::debug!(
                "Range query falling back to time-index metadata for derived input schema: {}",
                schema
            );
            ensure!(
                !need_default_by,
                RangeQuerySnafu {
                    msg: "Cannot infer default BY columns from derived range query input"
                }
            );
            time_index_expr = expr;
        }
        #[allow(deprecated)]
        if matches!(time_index_expr, Expr::Wildcard { .. }) {
            TimeIndexNotFoundSnafu {
                table: schema.to_string(),
            }
            .fail()
        } else {
            Ok((time_index_expr, default_by))
        }
    }
}

/// Builds the narrow child projection required by [`RangeSelect`].
///
/// The physical Range implementation consumes aggregate arguments and aggregate
/// ordering expressions, but does not support aggregate `FILTER` expressions.
fn build_range_input_projection(
    input: &LogicalPlan,
    range_exprs: &[RangeFn],
    time_expr: &Expr,
    by_exprs: &[Expr],
) -> DFResult<LogicalPlan> {
    let mut required_columns = HashSet::new();
    for range_expr in range_exprs {
        let range_expr = match &range_expr.expr {
            Expr::Alias(alias) => alias.expr.as_ref(),
            expr => expr,
        };
        let Some(aggr) = get_aggr_func(range_expr) else {
            return Err(DataFusionError::Plan(format!(
                "Unexpected Expr: {} in RangeSelect",
                range_expr
            )));
        };
        if aggr.params.filter.is_some() {
            return Err(DataFusionError::NotImplemented(
                "Range aggregate FILTER is unsupported".to_string(),
            ));
        }
        for expr in &aggr.params.args {
            expr_to_columns(expr, &mut required_columns)?;
        }
        for sort_expr in &aggr.params.order_by {
            expr_to_columns(&sort_expr.expr, &mut required_columns)?;
        }
    }
    expr_to_columns(time_expr, &mut required_columns)?;
    for by_expr in by_exprs {
        expr_to_columns(by_expr, &mut required_columns)?;
    }

    let required_indices = required_columns
        .iter()
        .map(|column| input.schema().index_of_column(column))
        .collect::<DFResult<BTreeSet<_>>>()?;
    let projection = required_indices
        .into_iter()
        .map(|index| {
            let (qualifier, field) = input.schema().qualified_field(index);
            Expr::Column(Column::new(qualifier.cloned(), field.name()))
        })
        .collect::<Vec<_>>();
    LogicalPlanBuilder::from(input.clone())
        .project(projection)?
        .build()
}

fn have_range_in_exprs(exprs: &[Expr]) -> bool {
    exprs.iter().any(|expr| {
        let mut find_range = false;
        let _ = expr.apply(|expr| {
            Ok(match expr {
                Expr::ScalarFunction(func) if func.name() == "range_fn" => {
                    find_range = true;
                    TreeNodeRecursion::Stop
                }
                _ => TreeNodeRecursion::Continue,
            })
        });
        find_range
    })
}

fn interval_only_in_expr(expr: &Expr) -> bool {
    let mut all_interval = true;
    let _ = expr.apply(|expr| {
        // A cast expression for an interval.
        if matches!(
            expr,
            Expr::Cast(Cast {
                expr,
                field,
            }) if matches!(field.data_type(), DataType::Interval(_))
                && matches!(&**expr, Expr::Literal(ScalarValue::Utf8(_), _))
        ) {
            // Skip the `Utf8` child checked above, but keep walking the siblings:
            // `Stop` would end the whole walk and accept `'1 day'::INTERVAL + now()`.
            return Ok(TreeNodeRecursion::Jump);
        }

        if !(matches!(
            expr,
            Expr::Literal(ScalarValue::IntervalDayTime(_), _)
                | Expr::Literal(ScalarValue::IntervalMonthDayNano(_), _)
                | Expr::Literal(ScalarValue::IntervalYearMonth(_), _)
                | Expr::BinaryExpr(_)
        ) || matches!(
            expr,
            Expr::Cast(Cast { field, .. }) if matches!(field.data_type(), DataType::Interval(_))
        )) {
            all_interval = false;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    });

    all_interval
}

#[cfg(test)]
mod test {

    use arrow::datatypes::{IntervalUnit, TimeUnit};
    use catalog::RegisterTableRequest;
    use catalog::memory::MemoryCatalogManager;
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
    use common_function::function::FunctionContext;
    use common_function::function_registry::FUNCTION_REGISTRY;
    use common_query::test_util::DummyDecoder;
    use common_time::IntervalYearMonth;
    use datafusion::functions_aggregate::expr_fn::avg;
    use datafusion_common::TableReference;
    use datafusion_expr::{BinaryExpr, Literal, Operator, UserDefinedLogicalNodeCore, col};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use session::context::{QueryContext, QueryContextBuilder};
    use table::metadata::{TableInfoBuilder, TableMetaBuilder};
    use table::table::TableRef;
    use table::test_util::EmptyTable;

    use super::*;
    use crate::options::QueryOptions;
    use crate::parser::QueryLanguageParser;
    use crate::{QueryEngineFactory, QueryEngineRef};

    async fn create_test_engine() -> QueryEngineRef {
        create_test_engine_with_tables(&["test"], false).await
    }

    async fn create_union_test_engine() -> QueryEngineRef {
        create_test_engine_with_tables(&["test_0", "test_1"], true).await
    }

    async fn create_test_engine_with_tables(
        table_names: &[&str],
        with_extra_timestamp: bool,
    ) -> QueryEngineRef {
        let catalog_list = MemoryCatalogManager::with_default_setup();
        for (i, table_name) in table_names.iter().enumerate() {
            let table = create_test_table(table_name, with_extra_timestamp);
            assert!(
                catalog_list
                    .register_table_sync(RegisterTableRequest {
                        catalog: DEFAULT_CATALOG_NAME.to_string(),
                        schema: DEFAULT_SCHEMA_NAME.to_string(),
                        table_name: (*table_name).to_string(),
                        table_id: 1024 + i as u32,
                        table,
                    })
                    .is_ok()
            );
        }
        QueryEngineFactory::new(
            catalog_list,
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine()
    }

    fn create_test_table(table_name: &str, with_extra_timestamp: bool) -> TableRef {
        let mut columns = vec![];
        for i in 0..5 {
            columns.push(ColumnSchema::new(
                format!("tag_{i}"),
                ConcreteDataType::string_datatype(),
                false,
            ));
        }
        columns.push(
            ColumnSchema::new(
                "timestamp".to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        );
        if with_extra_timestamp {
            columns.push(ColumnSchema::new(
                "timestamp_2".to_string(),
                ConcreteDataType::timestamp_millisecond_datatype(),
                true,
            ));
        }
        for i in 0..5 {
            columns.push(ColumnSchema::new(
                format!("field_{i}"),
                ConcreteDataType::float64_datatype(),
                true,
            ));
        }
        let schema = Arc::new(Schema::new(columns));
        let table_meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices((0..5).collect())
            .value_indices(if with_extra_timestamp {
                (6..12).collect()
            } else {
                (6..11).collect()
            })
            .next_column_id(1024)
            .build()
            .unwrap();
        let table_info = TableInfoBuilder::default()
            .name(table_name)
            .meta(table_meta)
            .build()
            .unwrap();
        EmptyTable::from_table_info(&table_info)
    }

    async fn do_query(sql: &str) -> Result<LogicalPlan> {
        let stmt = QueryLanguageParser::parse_sql(sql, &QueryContext::arc()).unwrap();
        let engine = create_test_engine().await;
        engine.planner().plan(&stmt, QueryContext::arc()).await
    }

    async fn do_query_with_ctx(sql: &str, query_ctx: QueryContextRef) -> Result<LogicalPlan> {
        let stmt = QueryLanguageParser::parse_sql(sql, &query_ctx).unwrap();
        let engine = create_test_engine().await;
        engine.planner().plan(&stmt, query_ctx).await
    }

    async fn do_union_query(sql: &str) -> Result<LogicalPlan> {
        let stmt = QueryLanguageParser::parse_sql(sql, &QueryContext::arc()).unwrap();
        let engine = create_union_test_engine().await;
        engine.planner().plan(&stmt, QueryContext::arc()).await
    }

    async fn query_plan_compare(sql: &str, expected: String) {
        let plan = do_query(sql).await.unwrap();
        assert_eq!(plan.display_indent_schema().to_string(), expected);
    }

    #[tokio::test]
    async fn range_align_to_now_uses_scheduled_time_extension() {
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(
                    crate::options::FLOW_SCHEDULED_TIME_MILLIS.to_string(),
                    "1700000000123".to_string(),
                )
                .build(),
        );
        let query = r#"SELECT timestamp, tag_0, tag_1, avg(field_0) RANGE '5m' FROM test ALIGN '1h' TO NOW by (tag_0,tag_1);"#;
        let plan = do_query_with_ctx(query, query_ctx).await.unwrap();

        assert!(
            plan.display_indent_schema()
                .to_string()
                .contains("align_to=1700000000123ms")
        );
    }

    #[tokio::test]
    async fn range_no_project() {
        let query = r#"SELECT timestamp, tag_0, tag_1, avg(field_0 + field_1) RANGE '5m' FROM test ALIGN '1h' by (tag_0,tag_1);"#;
        let expected = String::from(
            "RangeSelect: range_exprs=[avg(test.field_0 + test.field_1) RANGE 5m], align=3600000ms, align_to=0ms, align_by=[test.tag_0, test.tag_1], time_index=timestamp [timestamp:Timestamp(ms), tag_0:Utf8, tag_1:Utf8, avg(test.field_0 + test.field_1) RANGE 5m:Float64;N]\
            \n  Projection: test.tag_0, test.tag_1, test.timestamp, test.field_0, test.field_1 [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n    TableScan: test [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N, field_3:Float64;N, field_4:Float64;N]",
        );
        query_plan_compare(query, expected).await;
    }

    #[tokio::test]
    async fn range_select_rewrite_projects_required_input_columns() {
        let query = r#"SELECT timestamp, tag_0, tag_1, avg(field_0 + field_1) RANGE '5m' FROM test ALIGN '1h' by (tag_0,tag_1);"#;
        let plan = do_query(query).await.unwrap();
        let LogicalPlan::Extension(extension) = plan else {
            panic!("expected RangeSelect rewrite output, got: {plan}");
        };
        let range_select = extension
            .node
            .as_any()
            .downcast_ref::<RangeSelect>()
            .expect("expected RangeSelect extension");

        let LogicalPlan::Projection(projection) = range_select.input.as_ref() else {
            panic!(
                "expected a narrow Projection below RangeSelect, got: {}",
                range_select.input
            );
        };
        assert_eq!(
            projection
                .schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec!["tag_0", "tag_1", "timestamp", "field_0", "field_1",]
        );
        assert_eq!(
            range_select
                .schema
                .fields()
                .iter()
                .map(|field| (
                    field.name().as_str(),
                    field.data_type().clone(),
                    field.is_nullable()
                ))
                .collect::<Vec<_>>(),
            vec![
                (
                    "timestamp",
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    false
                ),
                ("tag_0", DataType::Utf8, false),
                ("tag_1", DataType::Utf8, false),
                (
                    "avg(test.field_0 + test.field_1) RANGE 5m",
                    DataType::Float64,
                    true,
                ),
            ]
        );
        assert_eq!(
            range_select.schema.qualified_field(0).0,
            projection.schema.qualified_field(2).0
        );
        assert_eq!(
            range_select.schema.qualified_field(1).0,
            projection.schema.qualified_field(0).0
        );
    }

    async fn assert_range_select_input_columns(sql: &str, expected: &[&str]) {
        let plan = do_query(sql).await.unwrap();
        let LogicalPlan::Extension(extension) = plan else {
            panic!("expected RangeSelect rewrite output, got: {plan}");
        };
        let range_select = extension
            .node
            .as_any()
            .downcast_ref::<RangeSelect>()
            .expect("expected RangeSelect extension");
        let LogicalPlan::Projection(projection) = range_select.input.as_ref() else {
            panic!("expected narrow Projection, got: {}", range_select.input);
        };
        assert_eq!(
            projection
                .schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            expected
        );
    }

    #[tokio::test]
    async fn range_select_input_projection_collects_range_dependencies() {
        assert_range_select_input_columns(
            r#"SELECT timestamp, tag_0, avg(field_0 + field_1) RANGE '5m', sum(field_2) RANGE '5m' FROM test ALIGN '1h' BY (tag_0);"#,
            &["tag_0", "timestamp", "field_0", "field_1", "field_2"],
        )
        .await;
        assert_range_select_input_columns(
            r#"SELECT timestamp, tag_0, last_value(field_0 ORDER BY field_2) RANGE '5m' FROM test ALIGN '1h' BY (tag_0);"#,
            &["tag_0", "timestamp", "field_0", "field_2"],
        )
        .await;
        assert_range_select_input_columns(
            r#"SELECT timestamp, count(*) RANGE '5m' FILL NULL FROM test ALIGN '1h';"#,
            &["tag_0", "tag_1", "tag_2", "tag_3", "tag_4", "timestamp"],
        )
        .await;
        assert_range_select_input_columns(
            r#"SELECT timestamp, count(1) RANGE '5m' FILL PREV FROM test ALIGN '1h' BY (tag_0);"#,
            &["tag_0", "timestamp"],
        )
        .await;
    }

    #[tokio::test]
    async fn range_select_input_projection_collects_nested_alias_dependencies() {
        let plan = do_query(
            r#"SELECT timestamp, tag_0, avg(field_0 + field_1) RANGE '5m' FROM test ALIGN '1h' BY (tag_0);"#,
        )
        .await
        .unwrap();
        let LogicalPlan::Extension(extension) = plan else {
            panic!("expected RangeSelect rewrite output, got: {plan}");
        };
        let range_select = extension
            .node
            .as_any()
            .downcast_ref::<RangeSelect>()
            .expect("expected RangeSelect extension");
        let mut range_exprs = range_select.range_expr.clone();
        range_exprs[0].expr = range_exprs[0]
            .expr
            .clone()
            .alias("inner_alias")
            .alias("outer_alias");

        let input = build_range_input_projection(
            range_select.input.as_ref(),
            &range_exprs,
            &range_select.time_expr,
            &range_select.by,
        )
        .unwrap();
        let LogicalPlan::Projection(projection) = input else {
            panic!("expected narrow Projection, got: {input}");
        };
        assert_eq!(
            projection
                .schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["tag_0", "timestamp", "field_0", "field_1"],
        );
    }

    #[tokio::test]
    async fn range_select_physical_plan_accepts_nested_aggregate_aliases() {
        let query_ctx = QueryContext::arc();
        let stmt = QueryLanguageParser::parse_sql(
            r#"SELECT timestamp, tag_0, avg(field_0) RANGE '5m' FROM test ALIGN '1h' BY (tag_0);"#,
            &query_ctx,
        )
        .unwrap();
        let engine = create_test_engine().await;
        let plan = engine
            .planner()
            .plan(&stmt, query_ctx.clone())
            .await
            .unwrap();
        let LogicalPlan::Extension(extension) = plan else {
            panic!("expected RangeSelect rewrite output, got: {plan}");
        };
        let range_select = extension
            .node
            .as_any()
            .downcast_ref::<RangeSelect>()
            .expect("expected RangeSelect extension");
        let mut exprs = range_select.expressions();
        exprs[0] = exprs[0].clone().alias("inner_alias").alias("outer_alias");
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(
                range_select
                    .with_exprs_and_inputs(exprs, vec![range_select.input.as_ref().clone()])
                    .unwrap(),
            ),
        });

        engine.execute(plan, query_ctx).await.unwrap();
    }

    #[tokio::test]
    async fn range_select_input_projection_resolves_derived_aliases() {
        let plan = do_query(
            r#"SELECT d.ts, d.group_tag, avg(d.value) RANGE '5m' FROM (SELECT timestamp AS ts, tag_0 AS group_tag, field_0 AS value, field_4 AS ignored FROM test) AS d ALIGN '1h' BY (d.group_tag);"#,
        )
        .await
        .unwrap();
        let LogicalPlan::Extension(extension) = plan else {
            panic!("expected RangeSelect rewrite output, got: {plan}");
        };
        let range_select = extension
            .node
            .as_any()
            .downcast_ref::<RangeSelect>()
            .expect("expected RangeSelect extension");
        let LogicalPlan::Projection(projection) = range_select.input.as_ref() else {
            panic!("expected narrow Projection, got: {}", range_select.input);
        };
        assert_eq!(
            projection
                .schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["ts", "group_tag", "value"],
        );
        assert!(
            projection
                .schema
                .fields()
                .iter()
                .enumerate()
                .all(|(index, _)| projection
                    .schema
                    .qualified_field(index)
                    .0
                    .unwrap()
                    .to_string()
                    == "d")
        );
    }

    #[tokio::test]
    async fn range_select_rejects_aggregate_filter() {
        let error = do_query(
            r#"SELECT timestamp, tag_0, avg(field_0) FILTER (WHERE field_1 > 0) RANGE '5m' FROM test ALIGN '1h' BY (tag_0);"#,
        )
        .await
        .unwrap_err()
        .to_string();
        assert_eq!(
            error,
            "This feature is not implemented: Range aggregate FILTER is unsupported"
        );
    }

    #[tokio::test]
    async fn range_expr_calculation() {
        let query = r#"SELECT (avg(field_0 + field_1)/4) RANGE '5m' FROM test ALIGN '1h' by (tag_0,tag_1);"#;
        let expected = String::from(
            "Projection: avg(test.field_0 + test.field_1) RANGE 5m / Int64(4) [avg(test.field_0 + test.field_1) RANGE 5m / Int64(4):Float64;N]\
            \n  RangeSelect: range_exprs=[avg(test.field_0 + test.field_1) RANGE 5m], align=3600000ms, align_to=0ms, align_by=[test.tag_0, test.tag_1], time_index=timestamp [avg(test.field_0 + test.field_1) RANGE 5m:Float64;N, timestamp:Timestamp(ms), tag_0:Utf8, tag_1:Utf8]\
            \n    Projection: test.tag_0, test.tag_1, test.timestamp, test.field_0, test.field_1 [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n      TableScan: test [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N, field_3:Float64;N, field_4:Float64;N]",
        );
        query_plan_compare(query, expected).await;
    }

    #[tokio::test]
    async fn range_multi_args() {
        let query =
            r#"SELECT (covar(field_0 + field_1, field_1)/4) RANGE '5m' FROM test ALIGN '1h';"#;
        let expected = String::from(
            "Projection: covar_samp(test.field_0 + test.field_1,test.field_1) RANGE 5m / Int64(4) [covar_samp(test.field_0 + test.field_1,test.field_1) RANGE 5m / Int64(4):Float64;N]\
            \n  RangeSelect: range_exprs=[covar_samp(test.field_0 + test.field_1,test.field_1) RANGE 5m], align=3600000ms, align_to=0ms, align_by=[test.tag_0, test.tag_1, test.tag_2, test.tag_3, test.tag_4], time_index=timestamp [covar_samp(test.field_0 + test.field_1,test.field_1) RANGE 5m:Float64;N, timestamp:Timestamp(ms), tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8]\
            \n    Projection: test.tag_0, test.tag_1, test.tag_2, test.tag_3, test.tag_4, test.timestamp, test.field_0, test.field_1 [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n      TableScan: test [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N, field_3:Float64;N, field_4:Float64;N]",
        );
        query_plan_compare(query, expected).await;
    }

    #[tokio::test]
    async fn range_calculation() {
        let query = r#"SELECT ((avg(field_0)+sum(field_1))/4) RANGE '5m' FROM test ALIGN '1h' by (tag_0,tag_1) FILL NULL;"#;
        let expected = String::from(
            "Projection: (avg(test.field_0) RANGE 5m FILL NULL + sum(test.field_1) RANGE 5m FILL NULL) / Int64(4) [avg(test.field_0) RANGE 5m FILL NULL + sum(test.field_1) RANGE 5m FILL NULL / Int64(4):Float64;N]\
            \n  RangeSelect: range_exprs=[avg(test.field_0) RANGE 5m FILL NULL, sum(test.field_1) RANGE 5m FILL NULL], align=3600000ms, align_to=0ms, align_by=[test.tag_0, test.tag_1], time_index=timestamp [avg(test.field_0) RANGE 5m FILL NULL:Float64;N, sum(test.field_1) RANGE 5m FILL NULL:Float64;N, timestamp:Timestamp(ms), tag_0:Utf8, tag_1:Utf8]\
            \n    Projection: test.tag_0, test.tag_1, test.timestamp, test.field_0, test.field_1 [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n      TableScan: test [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N, field_3:Float64;N, field_4:Float64;N]",
        );
        query_plan_compare(query, expected).await;
    }

    #[tokio::test]
    async fn range_as_sub_query() {
        let query = r#"SELECT foo + 1 from (SELECT ((avg(field_0)+sum(field_1))/4) RANGE '5m' as foo FROM test ALIGN '1h' by (tag_0,tag_1) FILL NULL) where foo > 1;"#;
        let expected = String::from(
            "Projection: foo + Int64(1) [foo + Int64(1):Float64;N]\
            \n  Filter: foo > Int64(1) [foo:Float64;N]\
            \n    Projection: (avg(test.field_0) RANGE 5m FILL NULL + sum(test.field_1) RANGE 5m FILL NULL) / Int64(4) AS foo [foo:Float64;N]\
            \n      RangeSelect: range_exprs=[avg(test.field_0) RANGE 5m FILL NULL, sum(test.field_1) RANGE 5m FILL NULL], align=3600000ms, align_to=0ms, align_by=[test.tag_0, test.tag_1], time_index=timestamp [avg(test.field_0) RANGE 5m FILL NULL:Float64;N, sum(test.field_1) RANGE 5m FILL NULL:Float64;N, timestamp:Timestamp(ms), tag_0:Utf8, tag_1:Utf8]\
            \n        Projection: test.tag_0, test.tag_1, test.timestamp, test.field_0, test.field_1 [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n          TableScan: test [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N, field_3:Float64;N, field_4:Float64;N]",
        );
        query_plan_compare(query, expected).await;
    }

    #[tokio::test]
    async fn range_from_nest_query() {
        let query = r#"SELECT ((avg(a)+sum(b))/4) RANGE '5m' FROM (SELECT field_0 as a, field_1 as b, tag_0 as c, tag_1 as d, timestamp from test where field_0 > 1.0) ALIGN '1h' by (c, d) FILL NULL;"#;
        let expected = String::from(
            "Projection: (avg(a) RANGE 5m FILL NULL + sum(b) RANGE 5m FILL NULL) / Int64(4) [avg(a) RANGE 5m FILL NULL + sum(b) RANGE 5m FILL NULL / Int64(4):Float64;N]\
            \n  RangeSelect: range_exprs=[avg(a) RANGE 5m FILL NULL, sum(b) RANGE 5m FILL NULL], align=3600000ms, align_to=0ms, align_by=[c, d], time_index=timestamp [avg(a) RANGE 5m FILL NULL:Float64;N, sum(b) RANGE 5m FILL NULL:Float64;N, timestamp:Timestamp(ms), c:Utf8, d:Utf8]\
            \n    Projection: a, b, c, d, test.timestamp [a:Float64;N, b:Float64;N, c:Utf8, d:Utf8, timestamp:Timestamp(ms)]\
            \n      Projection: test.field_0 AS a, test.field_1 AS b, test.tag_0 AS c, test.tag_1 AS d, test.timestamp [a:Float64;N, b:Float64;N, c:Utf8, d:Utf8, timestamp:Timestamp(ms)]\
            \n        Filter: test.field_0 > Float64(1) [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N, field_3:Float64;N, field_4:Float64;N]\
            \n          TableScan: test [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N, field_3:Float64;N, field_4:Float64;N]",
        );
        query_plan_compare(query, expected).await;
    }

    #[tokio::test]
    async fn range_from_union_query() {
        let queries = [
            r#"SELECT timestamp, tag_0, avg(field_0) RANGE '5m'
            FROM (
                SELECT timestamp, tag_0, field_0, timestamp_2 FROM test_0
                UNION ALL
                SELECT timestamp, tag_0, field_0, timestamp_2 FROM test_1
            )
            WHERE timestamp >= '1970-01-01 00:00:00'
            ALIGN '1h' by (tag_0)"#,
            r#"SELECT tmp.timestamp, tmp.tag_0, avg(tmp.field_0) RANGE '5m'
            FROM (
                SELECT timestamp, tag_0, field_0, timestamp_2 FROM test_0
                UNION ALL
                SELECT timestamp, tag_0, field_0, timestamp_2 FROM test_1
            ) AS tmp
            WHERE tmp.timestamp >= '1970-01-01 00:00:00'
            ALIGN '1h' by (tmp.tag_0)"#,
        ];

        for query in queries {
            let plan = do_union_query(query)
                .await
                .unwrap()
                .display_indent_schema()
                .to_string();

            assert!(plan.contains("RangeSelect"));
            assert!(plan.contains("Union"));
            assert!(plan.contains("time_index=timestamp"));
        }
    }

    #[tokio::test]
    async fn range_from_derived_query_without_by_err() {
        let queries = [
            r#"SELECT timestamp, tag_0, avg(field_0) RANGE '5m'
            FROM (
                SELECT timestamp, tag_0, field_0, timestamp_2 FROM test_0
                UNION ALL
                SELECT timestamp, tag_0, field_0, timestamp_2 FROM test_1
            )
            WHERE timestamp >= '1970-01-01 00:00:00'
            ALIGN '1h'"#,
            r#"SELECT tmp.timestamp, tmp.tag_0, avg(tmp.field_0) RANGE '5m'
            FROM (
                SELECT timestamp, tag_0, field_0, timestamp_2 FROM test_0
                UNION ALL
                SELECT timestamp, tag_0, field_0, timestamp_2 FROM test_1
            ) AS tmp
            WHERE tmp.timestamp >= '1970-01-01 00:00:00'
            ALIGN '1h'"#,
        ];

        for query in queries {
            assert_eq!(
                do_union_query(query).await.unwrap_err().to_string(),
                "Range Query: Cannot infer default BY columns from derived range query input"
            );
        }
    }

    #[test]
    fn range_rewrite_deep_union_all() {
        // Regression for #9356: release builds poll queries on 2 MiB worker stacks.
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async {
                        let engine = create_test_engine().await;
                        let table_provider = || {
                            DfTableSourceProvider::new(
                                engine.engine_state().catalog_manager().clone(),
                                false,
                                QueryContext::arc(),
                                DummyDecoder::arc(),
                                false,
                            )
                        };
                        // Construct the plans of 400 branches joined by `UNION ALL` directly
                        // to isolate this rewrite from other planner passes.
                        let union_all = |select: LogicalPlan| {
                            let mut builder = LogicalPlanBuilder::from(select.clone());
                            for _ in 1..400 {
                                builder = builder.union(select.clone()).unwrap();
                            }
                            builder
                        };

                        // `SELECT 1 AS a UNION ALL ...`
                        let select = LogicalPlanBuilder::empty(true)
                            .project(vec![1.lit().alias("a")])
                            .unwrap()
                            .build()
                            .unwrap();
                        let plan = RangePlanRewriter::new(table_provider(), QueryContext::arc())
                            .rewrite(union_all(select).build().unwrap())
                            .await
                            .unwrap();
                        assert!(matches!(plan, LogicalPlan::Union(_)));

                        // `SELECT timestamp, tag_0, avg(field_0) RANGE '5m' FROM
                        // (SELECT timestamp, tag_0, field_0 FROM test UNION ALL ...) ALIGN '1h' BY (tag_0)`
                        let source = table_provider()
                            .resolve_table(TableReference::bare("test"))
                            .await
                            .unwrap();
                        let select = LogicalPlanBuilder::scan("test", source, None)
                            .unwrap()
                            .project(vec![col("timestamp"), col("tag_0"), col("field_0")])
                            .unwrap()
                            .build()
                            .unwrap();
                        let range_fn = FUNCTION_REGISTRY
                            .get_function("range_fn")
                            .unwrap()
                            .provide(FunctionContext::default())
                            .call(vec![
                                Expr::Column(Column::from_name("avg(field_0)")),
                                "5m".lit(),
                                "".lit(),
                                "1".lit(),
                                col("tag_0"),
                                "1h".lit(),
                                "".lit(),
                            ]);
                        let plan = union_all(select)
                            .aggregate(
                                vec![col("tag_0"), col("timestamp")],
                                vec![avg(col("field_0"))],
                            )
                            .unwrap()
                            .project(vec![col("timestamp"), col("tag_0"), range_fn])
                            .unwrap()
                            .build()
                            .unwrap();
                        let plan = RangePlanRewriter::new(table_provider(), QueryContext::arc())
                            .rewrite(plan)
                            .await
                            .unwrap();
                        let LogicalPlan::Extension(extension) = plan else {
                            panic!("expected RangeSelect rewrite output");
                        };
                        assert!(extension.node.as_any().is::<RangeSelect>());
                    })
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn range_deep_union_all_sql() {
        // Regression for #9356 through the SQL planner: debug builds poll queries on 8 MiB worker
        // stacks. Chains a little longer than this one still overflow there while cloning the
        // statement in `TryFrom<&Statement> for DfStatement`.
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async {
                        let union_all = |select: &str| vec![select; 400].join(" UNION ALL ");

                        let plan = do_query(&union_all("SELECT 1 AS a")).await.unwrap();
                        assert!(matches!(plan, LogicalPlan::Union(_)));

                        let query = format!(
                            "SELECT timestamp, tag_0, avg(field_0) RANGE '5m' FROM ({}) ALIGN '1h' BY (tag_0)",
                            union_all("SELECT timestamp, tag_0, field_0 FROM test")
                        );
                        let plan = do_query(&query).await.unwrap();
                        let LogicalPlan::Extension(extension) = plan else {
                            panic!("expected RangeSelect rewrite output");
                        };
                        assert!(extension.node.as_any().is::<RangeSelect>());
                    })
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[tokio::test]
    async fn range_in_expr() {
        let query = r#"SELECT sin(avg(field_0 + field_1) RANGE '5m' + 1) FROM test ALIGN '1h' by (tag_0,tag_1);"#;
        let expected = String::from(
            "Projection: sin(avg(test.field_0 + test.field_1) RANGE 5m + Int64(1)) [sin(avg(test.field_0 + test.field_1) RANGE 5m + Int64(1)):Float64;N]\
            \n  RangeSelect: range_exprs=[avg(test.field_0 + test.field_1) RANGE 5m], align=3600000ms, align_to=0ms, align_by=[test.tag_0, test.tag_1], time_index=timestamp [avg(test.field_0 + test.field_1) RANGE 5m:Float64;N, timestamp:Timestamp(ms), tag_0:Utf8, tag_1:Utf8]\
            \n    Projection: test.tag_0, test.tag_1, test.timestamp, test.field_0, test.field_1 [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n      TableScan: test [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N, field_3:Float64;N, field_4:Float64;N]",
        );
        query_plan_compare(query, expected).await;
    }

    #[tokio::test]
    async fn duplicate_range_expr() {
        let query = r#"SELECT avg(field_0) RANGE '5m' FILL 6.0 + avg(field_0) RANGE '5m' FILL 6.0 FROM test ALIGN '1h' by (tag_0,tag_1);"#;
        let expected = String::from(
            "Projection: avg(test.field_0) RANGE 5m FILL 6 + avg(test.field_0) RANGE 5m FILL 6 [avg(test.field_0) RANGE 5m FILL 6 + avg(test.field_0) RANGE 5m FILL 6:Float64]\
            \n  RangeSelect: range_exprs=[avg(test.field_0) RANGE 5m FILL 6], align=3600000ms, align_to=0ms, align_by=[test.tag_0, test.tag_1], time_index=timestamp [avg(test.field_0) RANGE 5m FILL 6:Float64, timestamp:Timestamp(ms), tag_0:Utf8, tag_1:Utf8]\
            \n    Projection: test.tag_0, test.tag_1, test.timestamp, test.field_0 [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N]\
            \n      TableScan: test [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N, field_3:Float64;N, field_4:Float64;N]",
        );
        query_plan_compare(query, expected).await;
    }

    #[tokio::test]
    async fn deep_nest_range_expr() {
        let query = r#"SELECT round(sin(avg(field_0 + field_1) RANGE '5m' + 1)) FROM test ALIGN '1h' by (tag_0,tag_1);"#;
        let expected = String::from(
            "Projection: round(sin(avg(test.field_0 + test.field_1) RANGE 5m + Int64(1))) [round(sin(avg(test.field_0 + test.field_1) RANGE 5m + Int64(1))):Float64;N]\
            \n  RangeSelect: range_exprs=[avg(test.field_0 + test.field_1) RANGE 5m], align=3600000ms, align_to=0ms, align_by=[test.tag_0, test.tag_1], time_index=timestamp [avg(test.field_0 + test.field_1) RANGE 5m:Float64;N, timestamp:Timestamp(ms), tag_0:Utf8, tag_1:Utf8]\
            \n    Projection: test.tag_0, test.tag_1, test.timestamp, test.field_0, test.field_1 [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n      TableScan: test [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N, field_3:Float64;N, field_4:Float64;N]",
        );
        query_plan_compare(query, expected).await;
    }

    #[tokio::test]
    async fn complex_range_expr() {
        let query = r#"SELECT gcd(CAST(max(field_0 + 1) Range '5m' FILL NULL AS Int64), CAST(tag_0 AS Int64)) + round(max(field_2+1) Range '6m' FILL NULL + 1) + max(field_2+3) Range '10m' FILL NULL * CAST(tag_1 AS Float64) + 1 FROM test ALIGN '1h' by (tag_0, tag_1);"#;
        let expected = String::from(
            "Projection: gcd(arrow_cast(max(test.field_0 + Int64(1)) RANGE 5m FILL NULL, Utf8(\"Int64\")), arrow_cast(test.tag_0, Utf8(\"Int64\"))) + round(max(test.field_2 + Int64(1)) RANGE 6m FILL NULL + Int64(1)) + max(test.field_2 + Int64(3)) RANGE 10m FILL NULL * arrow_cast(test.tag_1, Utf8(\"Float64\")) + Int64(1) [gcd(arrow_cast(max(test.field_0 + Int64(1)) RANGE 5m FILL NULL,Utf8(\"Int64\")),arrow_cast(test.tag_0,Utf8(\"Int64\"))) + round(max(test.field_2 + Int64(1)) RANGE 6m FILL NULL + Int64(1)) + max(test.field_2 + Int64(3)) RANGE 10m FILL NULL * arrow_cast(test.tag_1,Utf8(\"Float64\")) + Int64(1):Float64;N]\
            \n  RangeSelect: range_exprs=[max(test.field_0 + Int64(1)) RANGE 5m FILL NULL, max(test.field_2 + Int64(1)) RANGE 6m FILL NULL, max(test.field_2 + Int64(3)) RANGE 10m FILL NULL], align=3600000ms, align_to=0ms, align_by=[test.tag_0, test.tag_1], time_index=timestamp [max(test.field_0 + Int64(1)) RANGE 5m FILL NULL:Float64;N, max(test.field_2 + Int64(1)) RANGE 6m FILL NULL:Float64;N, max(test.field_2 + Int64(3)) RANGE 10m FILL NULL:Float64;N, timestamp:Timestamp(ms), tag_0:Utf8, tag_1:Utf8]\
            \n    Projection: test.tag_0, test.tag_1, test.timestamp, test.field_0, test.field_2 [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_2:Float64;N]\
            \n      TableScan: test [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N, field_3:Float64;N, field_4:Float64;N]",
        );
        query_plan_compare(query, expected).await;
    }

    #[tokio::test]
    async fn range_linear_on_integer() {
        let query = r#"SELECT min(CAST(field_0 AS Int64) + CAST(field_1 AS Int64)) RANGE '5m' FILL LINEAR FROM test ALIGN '1h' by (tag_0,tag_1);"#;
        let expected = String::from(
            "RangeSelect: range_exprs=[min(arrow_cast(test.field_0,Utf8(\"Int64\")) + arrow_cast(test.field_1,Utf8(\"Int64\"))) RANGE 5m FILL LINEAR], align=3600000ms, align_to=0ms, align_by=[test.tag_0, test.tag_1], time_index=timestamp [min(arrow_cast(test.field_0,Utf8(\"Int64\")) + arrow_cast(test.field_1,Utf8(\"Int64\"))) RANGE 5m FILL LINEAR:Float64;N]\
            \n  Projection: test.tag_0, test.tag_1, test.timestamp, test.field_0, test.field_1 [tag_0:Utf8, tag_1:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N]\
            \n    TableScan: test [tag_0:Utf8, tag_1:Utf8, tag_2:Utf8, tag_3:Utf8, tag_4:Utf8, timestamp:Timestamp(ms), field_0:Float64;N, field_1:Float64;N, field_2:Float64;N, field_3:Float64;N, field_4:Float64;N]",
        );
        query_plan_compare(query, expected).await;
    }

    #[tokio::test]
    async fn range_nest_range_err() {
        let query = r#"SELECT sum(avg(field_0 + field_1) RANGE '5m' + 1) RANGE '5m' + 1 FROM test ALIGN '1h' by (tag_0,tag_1);"#;
        assert_eq!(
            do_query(query).await.unwrap_err().to_string(),
            "Failed to plan SQL"
        )
    }

    #[tokio::test]
    /// Start directly from the rewritten SQL and check whether the error reported by the range expression rewriting is as expected.
    /// the right argument is `range_fn(avg(field_0), '5m', 'NULL', '0', '1h')`
    async fn range_argument_err_1() {
        let query = r#"SELECT range_fn('5m', avg(field_0), 'NULL', '1', tag_0, '1h') FROM test group by tag_0;"#;
        let error = do_query(query).await.unwrap_err().to_string();
        assert_eq!(
            error,
            "Error during planning: Illegal argument `Utf8(\"5m\")` in range select query"
        )
    }

    #[tokio::test]
    async fn range_argument_err_2() {
        let query = r#"SELECT range_fn(avg(field_0), 5, 'NULL', '1', tag_0, '1h') FROM test group by tag_0;"#;
        let error = do_query(query).await.unwrap_err().to_string();
        assert_eq!(
            error,
            "Error during planning: Illegal argument `Int64(5)` in range select query"
        )
    }

    #[test]
    fn qbs_timestamp_submillisecond_uses_floor() {
        let assert_timestamp_millis = |timestamp: ScalarValue, expected: i64| {
            let args = vec![timestamp.lit()];
            assert_eq!(
                evaluate_expr_to_millisecond(&args, 0, false, None).unwrap(),
                expected
            );
            assert_eq!(parse_align_to(&args, 0, None, None).unwrap(), expected);
        };

        assert_timestamp_millis(ScalarValue::TimestampNanosecond(Some(-1), None), -1);
        assert_timestamp_millis(ScalarValue::TimestampMicrosecond(Some(-1), None), -1);
        assert_timestamp_millis(ScalarValue::TimestampNanosecond(Some(999_999), None), 0);
        assert_timestamp_millis(ScalarValue::TimestampMicrosecond(Some(999), None), 0);
        assert_timestamp_millis(
            ScalarValue::TimestampNanosecond(Some(-NANOS_PER_MILLI), None),
            -1,
        );
        assert_timestamp_millis(ScalarValue::TimestampMicrosecond(Some(-1_000), None), -1);
    }

    #[test]
    fn qbs_second_to_millisecond_safe_thresholds() {
        let max_safe_seconds = i64::MAX / 1_000;
        let min_safe_seconds = i64::MIN / 1_000;

        for seconds in [min_safe_seconds, max_safe_seconds] {
            let expected = seconds * 1_000;
            let args = vec![ScalarValue::TimestampSecond(Some(seconds), None).lit()];
            assert_eq!(
                evaluate_expr_to_millisecond(&args, 0, false, None).unwrap(),
                expected
            );

            let args = vec![ScalarValue::DurationSecond(Some(seconds)).lit()];
            assert_eq!(
                evaluate_expr_to_millisecond(&args, 0, false, None).unwrap(),
                expected
            );
        }
    }

    fn assert_millisecond_overflow(result: DFResult<i64>, source_expr: &Expr) {
        let error = result.unwrap_err();
        let DataFusionError::Plan(message) = error else {
            panic!("expected a plan error");
        };
        assert!(message.contains("overflow"));
        let source_expr_name = source_expr.schema_name().to_string();
        assert!(message.contains(&source_expr_name));
    }

    #[test]
    fn qbs_second_to_millisecond_timestamp_positive_overflow_is_error() {
        let args = vec![ScalarValue::TimestampSecond(Some(i64::MAX / 1_000 + 1), None).lit()];
        assert_millisecond_overflow(
            evaluate_expr_to_millisecond(&args, 0, false, None),
            &args[0],
        );
    }

    #[test]
    fn qbs_second_to_millisecond_timestamp_negative_overflow_is_error() {
        let args = vec![ScalarValue::TimestampSecond(Some(i64::MIN / 1_000 - 1), None).lit()];
        assert_millisecond_overflow(
            evaluate_expr_to_millisecond(&args, 0, false, None),
            &args[0],
        );
    }

    #[test]
    fn qbs_second_to_millisecond_duration_positive_overflow_is_error() {
        let args = vec![ScalarValue::DurationSecond(Some(i64::MAX / 1_000 + 1)).lit()];
        assert_millisecond_overflow(
            evaluate_expr_to_millisecond(&args, 0, false, None),
            &args[0],
        );
    }

    #[test]
    fn qbs_second_to_millisecond_duration_negative_overflow_is_error() {
        let args = vec![ScalarValue::DurationSecond(Some(i64::MIN / 1_000 - 1)).lit()];
        assert_millisecond_overflow(
            evaluate_expr_to_millisecond(&args, 0, false, None),
            &args[0],
        );
    }

    #[test]
    fn qbs_duration_submillisecond_contract() {
        // Arrow Duration literals are not accepted by the public interval-only parser.
        let args = vec![ScalarValue::DurationNanosecond(Some(-1)).lit()];
        assert!(parse_duration_expr(&args, 0).is_err());
        let args = vec![ScalarValue::DurationNanosecond(Some(999_999)).lit()];
        assert!(parse_duration_expr(&args, 0).is_err());
        let args = vec![ScalarValue::DurationNanosecond(Some(NANOS_PER_MILLI)).lit()];
        assert!(parse_duration_expr(&args, 0).is_err());

        let args = vec!["1ms".lit()];
        assert_eq!(
            parse_duration_expr(&args, 0).unwrap(),
            Duration::from_millis(1)
        );

        let args = vec![
            ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(0, 0, -1).into()))
                .lit(),
        ];
        assert!(parse_duration_expr(&args, 0).is_err());
        let args = vec![
            ScalarValue::IntervalMonthDayNano(Some(
                IntervalMonthDayNano::new(0, 0, 999_999).into(),
            ))
            .lit(),
        ];
        assert!(parse_duration_expr(&args, 0).is_err());
        let args = vec![
            ScalarValue::IntervalMonthDayNano(Some(
                IntervalMonthDayNano::new(0, 0, NANOS_PER_MILLI).into(),
            ))
            .lit(),
        ];
        assert_eq!(
            parse_duration_expr(&args, 0).unwrap(),
            Duration::from_millis(1)
        );

        let args = vec![
            ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(0, 1, -1).into()))
                .lit(),
        ];
        assert_eq!(
            parse_duration_expr(&args, 0).unwrap(),
            Duration::from_millis(MS_PER_DAY as u64 - 1)
        );
        let args = vec![
            ScalarValue::IntervalMonthDayNano(Some(
                IntervalMonthDayNano::new(0, 1, 999_999).into(),
            ))
            .lit(),
        ];
        assert_eq!(
            parse_duration_expr(&args, 0).unwrap(),
            Duration::from_millis(MS_PER_DAY as u64)
        );
    }

    #[test]
    fn test_parse_duration_expr() {
        // test IntervalYearMonth
        let interval = IntervalYearMonth::new(10);
        let args = vec![ScalarValue::IntervalYearMonth(Some(interval.to_i32())).lit()];
        assert!(parse_duration_expr(&args, 0).is_err(),);
        // test IntervalDayTime
        let interval = IntervalDayTime::new(10, 10);
        let args = vec![ScalarValue::IntervalDayTime(Some(interval.into())).lit()];
        assert_eq!(
            parse_duration_expr(&args, 0).unwrap().as_millis() as i64,
            interval.as_millis()
        );
        // test IntervalMonthDayNano
        let interval = IntervalMonthDayNano::new(0, 10, 10);
        let args = vec![ScalarValue::IntervalMonthDayNano(Some(interval.into())).lit()];
        assert_eq!(
            parse_duration_expr(&args, 0).unwrap().as_millis() as i64,
            interval.days as i64 * MS_PER_DAY + interval.nanoseconds.div_euclid(NANOS_PER_MILLI),
        );
        // test Duration
        let args = vec!["1y4w".lit()];
        assert_eq!(
            parse_duration_expr(&args, 0).unwrap(),
            parse_duration("1y4w").unwrap()
        );
        // test cast expression
        let args = vec![Expr::Cast(Cast::new(
            Box::new("15 minutes".lit()),
            DataType::Interval(IntervalUnit::MonthDayNano),
        ))];
        assert_eq!(
            parse_duration_expr(&args, 0).unwrap(),
            parse_duration("15m").unwrap()
        );
        // test index err
        assert!(parse_duration_expr(&args, 10).is_err());
        // test evaluate expr
        let args = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(
                ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(0, 10).into())).lit(),
            ),
            op: Operator::Plus,
            right: Box::new(
                ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(0, 10).into())).lit(),
            ),
        })];
        assert_eq!(
            parse_duration_expr(&args, 0).unwrap(),
            Duration::from_millis(20)
        );
        let args = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(
                ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(0, 10).into())).lit(),
            ),
            op: Operator::Minus,
            right: Box::new(
                ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(0, 10).into())).lit(),
            ),
        })];
        // test zero interval error
        assert!(parse_duration_expr(&args, 0).is_err());
        // test must all be interval
        let args = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(
                ScalarValue::IntervalYearMonth(Some(IntervalYearMonth::new(10).to_i32())).lit(),
            ),
            op: Operator::Minus,
            right: Box::new(ScalarValue::Time64Microsecond(Some(0)).lit()),
        })];
        assert!(parse_duration_expr(&args, 0).is_err());
    }

    #[test]
    fn test_parse_align_to() {
        // test NOW
        let args = vec!["NOW".lit()];
        let epsinon =
            parse_align_to(&args, 0, None, None).unwrap() - Timestamp::current_millis().value();
        assert!(epsinon.abs() < 100);
        let scheduled_time = DateTime::from_timestamp(1_700_000_000, 123_000_000).unwrap();
        assert_eq!(
            scheduled_time.timestamp_millis(),
            parse_align_to(&args, 0, None, Some(scheduled_time)).unwrap()
        );
        // test default
        let args = vec!["".lit()];
        assert_eq!(0, parse_align_to(&args, 0, None, None).unwrap());
        // test default with timezone: local midnight in the session timezone
        let args = vec!["".lit()];
        assert_eq!(
            36000 * 1000,
            parse_align_to(
                &args,
                0,
                Some(&Timezone::from_tz_string("HST").unwrap()),
                None
            )
            .unwrap()
        );
        assert_eq!(
            -28800 * 1000,
            parse_align_to(
                &args,
                0,
                Some(&Timezone::from_tz_string("Asia/Shanghai").unwrap()),
                None
            )
            .unwrap()
        );
        // Almaty was +06:00 at the scheduled time and has been +05:00 since 2024-03-01
        assert_eq!(
            -21600 * 1000,
            parse_align_to(
                &args,
                0,
                Some(&Timezone::from_tz_string("Asia/Almaty").unwrap()),
                Some(scheduled_time)
            )
            .unwrap()
        );

        // test Timestamp
        let args = vec!["1970-01-01T00:00:00+08:00".lit()];
        assert_eq!(
            parse_align_to(&args, 0, None, None).unwrap(),
            -8 * 60 * 60 * 1000
        );
        // timezone
        let args = vec!["1970-01-01T00:00:00".lit()];
        assert_eq!(
            parse_align_to(
                &args,
                0,
                Some(&Timezone::from_tz_string("Asia/Shanghai").unwrap()),
                None
            )
            .unwrap(),
            -8 * 60 * 60 * 1000
        );
        // test evaluate expr
        let args = vec![Expr::BinaryExpr(BinaryExpr {
            left: Box::new(
                ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(0, 10).into())).lit(),
            ),
            op: Operator::Plus,
            right: Box::new(
                ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(0, 10).into())).lit(),
            ),
        })];
        assert_eq!(parse_align_to(&args, 0, None, None).unwrap(), 20);
    }

    #[test]
    fn test_interval_only() {
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(ScalarValue::DurationMillisecond(Some(20)).lit()),
            op: Operator::Minus,
            right: Box::new(
                ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(10, 0).into())).lit(),
            ),
        });
        assert!(!interval_only_in_expr(&expr));
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(
                ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(10, 0).into())).lit(),
            ),
            op: Operator::Minus,
            right: Box::new(
                ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(10, 0).into())).lit(),
            ),
        });
        assert!(interval_only_in_expr(&expr));

        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Cast(Cast::new(
                Box::new("15 minute".lit()),
                DataType::Interval(IntervalUnit::MonthDayNano),
            ))),
            op: Operator::Minus,
            right: Box::new(
                ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(10, 0).into())).lit(),
            ),
        });
        assert!(interval_only_in_expr(&expr));

        let expr = Expr::Cast(Cast::new(
            Box::new(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(Expr::Cast(Cast::new(
                    Box::new("15 minute".lit()),
                    DataType::Interval(IntervalUnit::MonthDayNano),
                ))),
                op: Operator::Minus,
                right: Box::new(
                    ScalarValue::IntervalDayTime(Some(IntervalDayTime::new(10, 0).into())).lit(),
                ),
            })),
            DataType::Interval(IntervalUnit::MonthDayNano),
        ));

        assert!(interval_only_in_expr(&expr));

        // `'1 day'::INTERVAL + now()`: a string cast to an interval must not end the walk
        // before the other operand is checked.
        let expr = Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Cast(Cast::new(
                Box::new("1 day".lit()),
                DataType::Interval(IntervalUnit::MonthDayNano),
            ))),
            op: Operator::Plus,
            right: Box::new(datafusion_functions::datetime::expr_fn::now()),
        });
        assert!(!interval_only_in_expr(&expr));
    }
}
