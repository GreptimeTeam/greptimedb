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

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fmt::Display;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use arrow::compute::{self, CastOptions, cast_with_options, take_arrays};
use arrow_schema::{DataType, Field, Schema, SchemaRef, SortOptions, TimeUnit};
use common_function::aggrs::aggr_wrapper::get_aggr_func;
use common_recordbatch::DfSendableRecordBatchStream;
use common_time::interval::NANOS_PER_MILLI;
use datafusion::catalog::Session;
use datafusion::common::Result as DataFusionResult;
use datafusion::error::Result as DfResult;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::physical_plan::aggregates::group_values::{GroupValues, new_group_values};
use datafusion::physical_plan::aggregates::order::GroupOrdering;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, RecordBatchStream,
    SendableRecordBatchStream, apply_expression_roots,
};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{DFSchema, DFSchemaRef, DataFusionError, ScalarValue};
use datafusion_expr::utils::{COUNT_STAR_EXPANSION, exprlist_to_fields};
use datafusion_expr::{
    Accumulator, EmitTo, Expr, ExprSchemable, LogicalPlan, UserDefinedLogicalNodeCore, lit,
};
use datafusion_physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion_physical_expr::{
    Distribution, EquivalenceProperties, Partitioning, PhysicalExpr, PhysicalSortExpr,
    create_physical_expr, create_physical_sort_expr,
};
use datatypes::arrow::array::{
    Array, ArrayRef, AsArray, TimestampMillisecondArray, TimestampMillisecondBuilder, UInt32Array,
    UInt64Builder,
};
use datatypes::arrow::datatypes::{
    ArrowPrimitiveType, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
};
use datatypes::arrow::record_batch::RecordBatch;
use futures::{Stream, ready};
use futures_util::StreamExt;
use snafu::ensure;

use crate::error::{RangeQuerySnafu, Result};

type Millisecond = <TimestampMillisecondType as ArrowPrimitiveType>::Native;

#[derive(PartialEq, Eq, Debug, Hash, Clone)]
pub enum Fill {
    Null,
    Prev,
    Linear,
    Const(ScalarValue),
}

impl Display for Fill {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Fill::Null => write!(f, "NULL"),
            Fill::Prev => write!(f, "PREV"),
            Fill::Linear => write!(f, "LINEAR"),
            Fill::Const(x) => write!(f, "{}", x),
        }
    }
}

impl Fill {
    pub fn try_from_str(value: &str, datatype: &DataType) -> DfResult<Option<Self>> {
        let s = value.to_uppercase();
        match s.as_str() {
            "" => Ok(None),
            "NULL" => Ok(Some(Self::Null)),
            "PREV" => Ok(Some(Self::Prev)),
            "LINEAR" => {
                if datatype.is_numeric() {
                    Ok(Some(Self::Linear))
                } else {
                    Err(DataFusionError::Plan(format!(
                        "Use FILL LINEAR on Non-numeric DataType {}",
                        datatype
                    )))
                }
            }
            _ => ScalarValue::try_from_string(s.clone(), datatype)
                .map_err(|err| {
                    DataFusionError::Plan(format!(
                        "{} is not a valid fill option, fail to convert to a const value. {{ {} }}",
                        s, err
                    ))
                })
                .map(|x| Some(Fill::Const(x))),
        }
    }

    /// The input `data` contains data on a complete time series.
    /// If the filling strategy is `PREV` or `LINEAR`, caller must be ensured that the incoming `ts`&`data` is ascending time order.
    pub fn apply_fill_strategy(&self, ts: &[i64], data: &mut [ScalarValue]) -> DfResult<()> {
        // No calculation need in `Fill::Null`
        if matches!(self, Fill::Null) {
            return Ok(());
        }
        let len = data.len();
        if *self == Fill::Linear {
            return Self::fill_linear(ts, data);
        }
        for i in 0..len {
            if data[i].is_null() {
                match self {
                    Fill::Prev => {
                        if i != 0 {
                            data[i] = data[i - 1].clone()
                        }
                    }
                    // The calculation of linear interpolation is relatively complicated.
                    // `Self::fill_linear` is used to dispose `Fill::Linear`.
                    // No calculation need in `Fill::Null`
                    Fill::Linear | Fill::Null => unreachable!(),
                    Fill::Const(v) => data[i] = v.clone(),
                }
            }
        }
        Ok(())
    }

    fn fill_linear(ts: &[i64], data: &mut [ScalarValue]) -> DfResult<()> {
        let not_null_num = data
            .iter()
            .fold(0, |acc, x| if x.is_null() { acc } else { acc + 1 });
        // We need at least two non-empty data points to perform linear interpolation
        if not_null_num < 2 {
            return Ok(());
        }
        let mut index = 0;
        let mut head: Option<usize> = None;
        let mut tail: Option<usize> = None;
        while index < data.len() {
            // find null interval [start, end)
            // start is null, end is not-null
            let start = data[index..]
                .iter()
                .position(ScalarValue::is_null)
                .unwrap_or(data.len() - index)
                + index;
            if start == data.len() {
                break;
            }
            let end = data[start..]
                .iter()
                .position(|r| !r.is_null())
                .unwrap_or(data.len() - start)
                + start;
            index = end + 1;
            // head or tail null dispose later, record start/end first
            if start == 0 {
                head = Some(end);
            } else if end == data.len() {
                tail = Some(start);
            } else {
                linear_interpolation(ts, data, start - 1, end, start, end)?;
            }
        }
        // dispose head null interval
        if let Some(end) = head {
            linear_interpolation(ts, data, end, end + 1, 0, end)?;
        }
        // dispose tail null interval
        if let Some(start) = tail {
            linear_interpolation(ts, data, start - 2, start - 1, start, data.len())?;
        }
        Ok(())
    }
}

/// use `(ts[i1], data[i1])`, `(ts[i2], data[i2])` as endpoint, linearly interpolates element over the interval `[start, end)`
fn linear_interpolation(
    ts: &[i64],
    data: &mut [ScalarValue],
    i1: usize,
    i2: usize,
    start: usize,
    end: usize,
) -> DfResult<()> {
    let (x0, x1) = (ts[i1] as f64, ts[i2] as f64);
    let (y0, y1, is_float32) = match (&data[i1], &data[i2]) {
        (ScalarValue::Float64(Some(y0)), ScalarValue::Float64(Some(y1))) => (*y0, *y1, false),
        (ScalarValue::Float32(Some(y0)), ScalarValue::Float32(Some(y1))) => {
            (*y0 as f64, *y1 as f64, true)
        }
        _ => {
            return Err(DataFusionError::Execution(
                "RangePlan: Apply Fill LINEAR strategy on Non-floating type".to_string(),
            ));
        }
    };
    // To avoid divide zero error, kind of defensive programming
    if x1 == x0 {
        return Err(DataFusionError::Execution(
            "RangePlan: Linear interpolation using the same coordinate points".to_string(),
        ));
    }
    for i in start..end {
        let val = y0 + (y1 - y0) / (x1 - x0) * (ts[i] as f64 - x0);
        data[i] = if is_float32 {
            ScalarValue::Float32(Some(val as f32))
        } else {
            ScalarValue::Float64(Some(val))
        }
    }
    Ok(())
}

#[derive(Eq, Clone, Debug)]
pub struct RangeFn {
    /// with format like `max(a) RANGE 300s [FILL NULL]`
    pub name: String,
    pub data_type: DataType,
    pub expr: Expr,
    pub range: Duration,
    pub fill: Option<Fill>,
    /// If the `FIll` strategy is `Linear` and the output is an integer,
    /// it is possible to calculate a floating point number.
    /// So for `FILL==LINEAR`, the entire data will be implicitly converted to Float type
    /// If `need_cast==true`, `data_type` may not consist with type `expr` generated.
    pub need_cast: bool,
}

impl PartialEq for RangeFn {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl PartialOrd for RangeFn {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RangeFn {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.name.cmp(&other.name)
    }
}

impl std::hash::Hash for RangeFn {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl Display for RangeFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.name)
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct RangeSelect {
    /// The incoming logical plan
    pub input: Arc<LogicalPlan>,
    /// all range expressions
    pub range_expr: Vec<RangeFn>,
    pub align: Duration,
    pub align_to: i64,
    pub time_index: String,
    pub time_expr: Expr,
    pub by: Vec<Expr>,
    pub schema: DFSchemaRef,
    pub by_schema: DFSchemaRef,
    /// If the `schema` of the `RangeSelect` happens to be the same as the content of the upper-level Projection Plan,
    /// the final output needs to be `project` through `schema_project`,
    /// so that we can omit the upper-level Projection Plan.
    pub schema_project: Option<Vec<usize>>,
    /// The schema before run projection, follow the order of `range expr | time index | by columns`
    /// `schema_before_project  ----  schema_project ----> schema`
    /// if `schema_project==None` then `schema_before_project==schema`
    pub schema_before_project: DFSchemaRef,
}

impl PartialOrd for RangeSelect {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        // Compare fields in order excluding `schema`, `by_schema`, `schema_before_project`.
        match self.input.partial_cmp(&other.input) {
            Some(Ordering::Equal) => {}
            ord => return ord,
        }
        match self.range_expr.partial_cmp(&other.range_expr) {
            Some(Ordering::Equal) => {}
            ord => return ord,
        }
        match self.align.partial_cmp(&other.align) {
            Some(Ordering::Equal) => {}
            ord => return ord,
        }
        match self.align_to.partial_cmp(&other.align_to) {
            Some(Ordering::Equal) => {}
            ord => return ord,
        }
        match self.time_index.partial_cmp(&other.time_index) {
            Some(Ordering::Equal) => {}
            ord => return ord,
        }
        match self.time_expr.partial_cmp(&other.time_expr) {
            Some(Ordering::Equal) => {}
            ord => return ord,
        }
        match self.by.partial_cmp(&other.by) {
            Some(Ordering::Equal) => {}
            ord => return ord,
        }
        self.schema_project.partial_cmp(&other.schema_project)
    }
}

impl RangeSelect {
    pub fn try_new(
        input: Arc<LogicalPlan>,
        range_expr: Vec<RangeFn>,
        align: Duration,
        align_to: i64,
        time_index: Expr,
        by: Vec<Expr>,
        projection_expr: &[Expr],
    ) -> Result<Self> {
        ensure!(
            align.as_millis() != 0,
            RangeQuerySnafu {
                msg: "Can't use 0 as align in Range Query"
            }
        );
        for expr in &range_expr {
            ensure!(
                expr.range.as_millis() != 0,
                RangeQuerySnafu {
                    msg: format!(
                        "Invalid Range expr `{}`, Can't use 0 as range in Range Query",
                        expr.name
                    )
                }
            );
        }
        let mut fields = range_expr
            .iter()
            .map(
                |RangeFn {
                     name,
                     data_type,
                     fill,
                     ..
                 }| {
                    let field = Field::new(
                        name,
                        data_type.clone(),
                        // Only when data fill with Const option, the data can't be null
                        !matches!(fill, Some(Fill::Const(..))),
                    );
                    Ok((None, Arc::new(field)))
                },
            )
            .collect::<DfResult<Vec<_>>>()?;
        // add align_ts
        let ts_field = time_index.to_field(input.schema().as_ref())?;
        let time_index_name = ts_field.1.name().clone();
        fields.push(ts_field);
        // add by
        let by_fields = exprlist_to_fields(&by, &input)?;
        fields.extend(by_fields.clone());
        let schema_before_project = Arc::new(DFSchema::new_with_metadata(
            fields,
            input.schema().metadata().clone(),
        )?);
        let by_schema = Arc::new(DFSchema::new_with_metadata(
            by_fields,
            input.schema().metadata().clone(),
        )?);
        // If the results of project plan can be obtained directly from range plan without any additional
        // calculations, no project plan is required. We can simply project the final output of the range
        // plan to produce the final result.
        let schema_project = projection_expr
            .iter()
            .map(|project_expr| {
                if let Expr::Column(column) = project_expr {
                    schema_before_project
                        .index_of_column_by_name(column.relation.as_ref(), &column.name)
                        .ok_or(())
                } else {
                    let (qualifier, field) = project_expr
                        .to_field(input.schema().as_ref())
                        .map_err(|_| ())?;
                    schema_before_project
                        .index_of_column_by_name(qualifier.as_ref(), field.name())
                        .ok_or(())
                }
            })
            .collect::<std::result::Result<Vec<usize>, ()>>()
            .ok();
        let schema = if let Some(project) = &schema_project {
            let project_field = project
                .iter()
                .map(|i| {
                    let f = schema_before_project.qualified_field(*i);
                    (f.0.cloned(), f.1.clone())
                })
                .collect();
            Arc::new(DFSchema::new_with_metadata(
                project_field,
                input.schema().metadata().clone(),
            )?)
        } else {
            schema_before_project.clone()
        };
        Ok(Self {
            input,
            range_expr,
            align,
            align_to,
            time_index: time_index_name,
            time_expr: time_index,
            schema,
            by_schema,
            by,
            schema_project,
            schema_before_project,
        })
    }
}

impl UserDefinedLogicalNodeCore for RangeSelect {
    fn name(&self) -> &str {
        "RangeSelect"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        self.range_expr
            .iter()
            .map(|expr| expr.expr.clone())
            .chain([self.time_expr.clone()])
            .chain(self.by.clone())
            .collect()
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "RangeSelect: range_exprs=[{}], align={}ms, align_to={}ms, align_by=[{}], time_index={}",
            self.range_expr
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
            self.align.as_millis(),
            self.align_to,
            self.by
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
            self.time_index
        )
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> DataFusionResult<Self> {
        if inputs.is_empty() {
            return Err(DataFusionError::Plan(
                "RangeSelect: inputs is empty".to_string(),
            ));
        }
        if exprs.len() != self.range_expr.len() + self.by.len() + 1 {
            return Err(DataFusionError::Plan(
                "RangeSelect: exprs length not match".to_string(),
            ));
        }

        let range_expr = exprs
            .iter()
            .zip(self.range_expr.iter())
            .map(|(e, range)| RangeFn {
                name: range.name.clone(),
                data_type: range.data_type.clone(),
                expr: e.clone(),
                range: range.range,
                fill: range.fill.clone(),
                need_cast: range.need_cast,
            })
            .collect();
        let time_expr = exprs[self.range_expr.len()].clone();
        let by = exprs[self.range_expr.len() + 1..].to_vec();
        Ok(Self {
            align: self.align,
            align_to: self.align_to,
            range_expr,
            input: Arc::new(inputs[0].clone()),
            time_index: self.time_index.clone(),
            time_expr,
            schema: self.schema.clone(),
            by,
            by_schema: self.by_schema.clone(),
            schema_project: self.schema_project.clone(),
            schema_before_project: self.schema_before_project.clone(),
        })
    }
}

impl RangeSelect {
    fn create_physical_expr_list(
        &self,
        is_count_aggr: bool,
        exprs: &[Expr],
        df_schema: &Arc<DFSchema>,
        session: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> DfResult<Vec<Arc<dyn PhysicalExpr>>> {
        exprs
            .iter()
            .map(|e| match e {
                // `count(*)` will be rewritten by `CountWildcardRule` into `count(1)` when optimizing logical plan.
                // The modification occurs after range plan rewrite.
                // At this time, aggregate plan has been replaced by a custom range plan,
                // so `CountWildcardRule` has not been applied.
                // We manually modify it when creating the physical plan.
                #[expect(deprecated)]
                Expr::Wildcard { .. } if is_count_aggr => create_physical_expr(
                    &lit(COUNT_STAR_EXPANSION),
                    df_schema.as_ref(),
                    session.execution_props(),
                    planning_ctx,
                ),
                _ => create_physical_expr(
                    e,
                    df_schema.as_ref(),
                    session.execution_props(),
                    planning_ctx,
                ),
            })
            .collect::<DfResult<Vec<_>>>()
    }

    pub fn to_execution_plan(
        &self,
        logical_input: &LogicalPlan,
        exec_input: Arc<dyn ExecutionPlan>,
        session: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let fields: Vec<_> = self
            .schema_before_project
            .fields()
            .iter()
            .map(|field| Field::new(field.name(), field.data_type().clone(), field.is_nullable()))
            .collect();
        let by_fields: Vec<_> = self
            .by_schema
            .fields()
            .iter()
            .map(|field| Field::new(field.name(), field.data_type().clone(), field.is_nullable()))
            .collect();
        let input_dfschema = logical_input.schema();
        let input_schema = exec_input.schema();
        let range_exec: Vec<RangeFnExec> = self
            .range_expr
            .iter()
            .map(|range_fn| {
                let name = range_fn.expr.schema_name().to_string();
                let range_expr = match &range_fn.expr {
                    Expr::Alias(expr) => expr.expr.as_ref(),
                    others => others,
                };

                let expr = match get_aggr_func(range_expr) {
                    Some(aggr)
                        if (aggr.func.name() == "last_value"
                            || aggr.func.name() == "first_value") =>
                    {
                        let order_by = if !aggr.params.order_by.is_empty() {
                            aggr.params
                                .order_by
                                .iter()
                                .map(|x| {
                                    create_physical_sort_expr(
                                        x,
                                        input_dfschema.as_ref(),
                                        session.execution_props(),
                                        planning_ctx,
                                    )
                                })
                                .collect::<DfResult<Vec<_>>>()?
                        } else {
                            // if user not assign order by, time index is needed as default ordering
                            let time_index = create_physical_expr(
                                &self.time_expr,
                                input_dfschema.as_ref(),
                                session.execution_props(),
                                planning_ctx,
                            )?;
                            vec![PhysicalSortExpr {
                                expr: time_index,
                                options: SortOptions {
                                    descending: false,
                                    nulls_first: false,
                                },
                            }]
                        };
                        let arg = self.create_physical_expr_list(
                            false,
                            &aggr.params.args,
                            input_dfschema,
                            session,
                            planning_ctx,
                        )?;
                        // first_value/last_value has only one param.
                        // The param have been checked by datafusion in logical plan stage.
                        // We can safely assume that there is only one element here.
                        AggregateExprBuilder::new(aggr.func.clone(), arg)
                            .schema(input_schema.clone())
                            .order_by(order_by)
                            .alias(name)
                            .build()
                    }
                    Some(aggr) => {
                        let order_by = if !aggr.params.order_by.is_empty() {
                            aggr.params
                                .order_by
                                .iter()
                                .map(|x| {
                                    create_physical_sort_expr(
                                        x,
                                        input_dfschema.as_ref(),
                                        session.execution_props(),
                                        planning_ctx,
                                    )
                                })
                                .collect::<DfResult<Vec<_>>>()?
                        } else {
                            vec![]
                        };
                        let distinct = aggr.params.distinct;
                        // TODO(discord9): add default null treatment?

                        let input_phy_exprs = self.create_physical_expr_list(
                            aggr.func.name() == "count",
                            &aggr.params.args,
                            input_dfschema,
                            session,
                            planning_ctx,
                        )?;
                        AggregateExprBuilder::new(aggr.func.clone(), input_phy_exprs)
                            .schema(input_schema.clone())
                            .order_by(order_by)
                            .with_distinct(distinct)
                            .alias(name)
                            .build()
                    }
                    None => Err(DataFusionError::Plan(format!(
                        "Unexpected Expr: {} in RangeSelect",
                        range_fn.expr
                    ))),
                }?;
                Ok(RangeFnExec {
                    expr: Arc::new(expr),
                    range: duration_to_millis(range_fn.range)?,
                    fill: range_fn.fill.clone(),
                    need_cast: if range_fn.need_cast {
                        Some(range_fn.data_type.clone())
                    } else {
                        None
                    },
                })
            })
            .collect::<DfResult<Vec<_>>>()?;
        let schema_before_project = Arc::new(Schema::new(fields));
        let schema = if let Some(project) = &self.schema_project {
            Arc::new(schema_before_project.project(project)?)
        } else {
            schema_before_project.clone()
        };
        let by =
            self.create_physical_expr_list(false, &self.by, input_dfschema, session, planning_ctx)?;
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Arc::new(RangeSelectExec {
            input: exec_input,
            range_exec,
            align: duration_to_millis(self.align)?,
            align_to: self.align_to,
            by,
            time_index: self.time_index.clone(),
            schema,
            by_schema: Arc::new(Schema::new(by_fields)),
            metric: ExecutionPlanMetricsSet::new(),
            schema_before_project,
            schema_project: self.schema_project.clone(),
            cache,
        }))
    }
}

/// Range function expression.
#[derive(Debug, Clone)]
struct RangeFnExec {
    expr: Arc<AggregateFunctionExpr>,
    range: Millisecond,
    fill: Option<Fill>,
    need_cast: Option<DataType>,
}

impl RangeFnExec {
    /// Returns the expressions to pass to the aggregator.
    /// It also adds the order by expressions to the list of expressions.
    /// Order-sensitive aggregators, such as `FIRST_VALUE(x ORDER BY y)` requires this.
    fn expressions(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        let mut exprs = self.expr.expressions();
        exprs.extend(self.expr.order_bys().iter().map(|sort| sort.expr.clone()));
        exprs
    }
}

impl Display for RangeFnExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(fill) = &self.fill {
            write!(
                f,
                "{} RANGE {}s FILL {}",
                self.expr.name(),
                self.range / 1000,
                fill
            )
        } else {
            write!(f, "{} RANGE {}s", self.expr.name(), self.range / 1000)
        }
    }
}

#[derive(Debug)]
pub struct RangeSelectExec {
    input: Arc<dyn ExecutionPlan>,
    range_exec: Vec<RangeFnExec>,
    align: Millisecond,
    align_to: i64,
    time_index: String,
    by: Vec<Arc<dyn PhysicalExpr>>,
    schema: SchemaRef,
    by_schema: SchemaRef,
    metric: ExecutionPlanMetricsSet,
    schema_project: Option<Vec<usize>>,
    schema_before_project: SchemaRef,
    cache: Arc<PlanProperties>,
}

impl DisplayAs for RangeSelectExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(f, "RangeSelectExec: ")?;
                let range_expr_strs: Vec<String> =
                    self.range_exec.iter().map(RangeFnExec::to_string).collect();
                let by: Vec<String> = self.by.iter().map(|e| e.to_string()).collect();
                write!(
                    f,
                    "range_expr=[{}], align={}ms, align_to={}ms, align_by=[{}], time_index={}",
                    range_expr_strs.join(", "),
                    self.align,
                    self.align_to,
                    by.join(", "),
                    self.time_index,
                )?;
            }
        }
        Ok(())
    }
}

impl ExecutionPlan for RangeSelectExec {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        apply_expression_roots(
            self.range_exec
                .iter()
                .flat_map(RangeFnExec::expressions)
                .chain(self.by.iter().cloned()),
            f,
        )
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        assert!(!children.is_empty());
        Ok(Arc::new(Self {
            input: children[0].clone(),
            range_exec: self.range_exec.clone(),
            time_index: self.time_index.clone(),
            by: self.by.clone(),
            align: self.align,
            align_to: self.align_to,
            schema: self.schema.clone(),
            by_schema: self.by_schema.clone(),
            metric: self.metric.clone(),
            schema_before_project: self.schema_before_project.clone(),
            schema_project: self.schema_project.clone(),
            cache: self.cache.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<DfSendableRecordBatchStream> {
        let baseline_metric = BaselineMetrics::new(&self.metric, partition);
        let batch_size = context.session_config().batch_size();
        let input = self.input.execute(partition, context)?;
        let schema = input.schema();
        let time_index = schema
            .column_with_name(&self.time_index)
            .ok_or(DataFusionError::Execution(
                "time index column not found".into(),
            ))?
            .0;
        Ok(Box::pin(RangeSelectStream {
            batch_size,
            schema: self.schema.clone(),
            range_exec: self.range_exec.clone(),
            input,
            group_values: new_group_values(self.by_schema.clone(), &GroupOrdering::None)?,
            time_index,
            align: self.align,
            align_to: self.align_to,
            by: self.by.clone(),
            series: Vec::new(),
            exec_state: ExecutionState::ReadingInput,
            num_windows: 0,
            metric: baseline_metric,
            schema_project: self.schema_project.clone(),
            schema_before_project: self.schema_before_project.clone(),
            output_batch: None,
            output_batch_offset: 0,
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metric.clone_inner())
    }

    fn name(&self) -> &str {
        "RanegSelectExec"
    }
}

struct RangeSelectStream {
    batch_size: usize,
    /// the schema of output column
    schema: SchemaRef,
    range_exec: Vec<RangeFnExec>,
    input: SendableRecordBatchStream,
    /// Column index of TIME INDEX column's position in the input schema
    time_index: usize,
    /// the unit of `align` is millisecond
    align: Millisecond,
    align_to: i64,
    by: Vec<Arc<dyn PhysicalExpr>>,
    exec_state: ExecutionState,
    /// Assigns stable IDs to complete BY tuples across batches, including hash collisions.
    group_values: Box<dyn GroupValues>,
    /// Accumulators indexed by the dense group IDs from `group_values`.
    series: Vec<SeriesState>,
    /// Number of populated windows before gap filling.
    num_windows: usize,
    metric: BaselineMetrics,
    schema_project: Option<Vec<usize>>,
    schema_before_project: SchemaRef,
    output_batch: Option<RecordBatch>,
    output_batch_offset: usize,
}

/// Accumulators for a series, ordered by window start and then by range expression.
type SeriesState = BTreeMap<Millisecond, Vec<Box<dyn Accumulator>>>;

/// Converts a `RANGE` or `ALIGN` duration to the positive milliseconds the operator computes with.
fn duration_to_millis(duration: Duration) -> DfResult<Millisecond> {
    match Millisecond::try_from(duration.as_millis()) {
        Ok(millis) if millis > 0 => Ok(millis),
        _ => Err(DataFusionError::Plan(format!(
            "RANGE and ALIGN must be between 1 and {} ms, got {} ms",
            Millisecond::MAX,
            duration.as_millis()
        ))),
    }
}

/// A window that has rows.
struct WindowRows {
    group_id: usize,
    align_ts: Millisecond,
    /// The part of the row list from [`assign_windows`] that belongs to this window.
    rows: Range<usize>,
}

/// Assigns the rows of a batch to the aligned windows of their groups.
///
/// Returns a list of row indices, and the windows that have rows, ordered by group and time. Each
/// window sees its rows in input order, since an aggregate can depend on it. A window that starts
/// or ends outside the range of [`Millisecond`] is left out. Row indices and group IDs must fit in
/// 32 bits, see [`MAX_GROUPS`] and [`MAX_BATCH_ROWS`].
///
/// Sorted by group and time, the rows of a window are contiguous, so windows share the sorted rows.
/// Only a window whose sorted rows are not in input order gets its own copy of them. The list is
/// never longer than the sum of the window sizes, and it has no row twice if time is in order
/// inside every group.
fn assign_windows(
    align_to: i64,
    range: Millisecond,
    align: Millisecond,
    ts_column: &[Millisecond],
    group_ids: &[usize],
) -> (Vec<u32>, Vec<WindowRows>) {
    // Times below are counted from `origin`, the smallest aligned timestamp, and fit in a `u64`.
    // Windows start at multiples of `align`. The last one that ends at a valid timestamp starts at
    // `last_window`.
    let origin = Millisecond::MIN
        + (align_to.rem_euclid(align) - Millisecond::MIN.rem_euclid(align)).rem_euclid(align);
    let (range, align) = (range as u64, align as u64);
    let last_window = (Millisecond::MAX.abs_diff(origin) - range) / align * align;

    // Orders by group, time and row: 32 bits of the group ID, 64 of the time, 32 of the row index.
    let sort_key = |group_id: usize, time: u64, row: usize| {
        (group_id as u128) << 96 | (time as u128) << 32 | row as u128
    };
    let group_of = |key: u128| (key >> 96) as usize;
    let time_of = |key: u128| (key >> 32) as u64;
    let row_of = |key: u128| key as u32;

    // Every window starts at a multiple of `align` and ends `end_offset` after one. A key holds the
    // time of its row rounded down to the last such point. No window starts or ends after that
    // point and at or before the row, so comparing either time with the start or the end of a
    // window gives the same answer. Rows between two points are in the same windows, and with equal
    // times they stay in input order.
    let end_offset = range % align;
    let mut keys = Vec::with_capacity(ts_column.len());
    for (row, (&ts, &group_id)) in ts_column.iter().zip(group_ids).enumerate() {
        if ts < origin {
            continue;
        }
        let time = ts.abs_diff(origin);
        let offset = time % align;
        // A row can also fall between two windows when `range` is smaller than `align`.
        if offset < range && time < last_window + range {
            let after_point = if offset < end_offset {
                offset
            } else {
                offset - end_offset
            };
            keys.push(sort_key(group_id, time - after_point, row));
        }
    }
    keys.sort_unstable();

    let mut rows = Vec::with_capacity(keys.len());
    let mut windows = Vec::new();
    // `start..end` are the keys of the current window. Neither bound ever moves back.
    let (mut start, mut end) = (0, 0);
    let mut window = 0;
    // The last key whose row comes before the row of its predecessor in the input. Keys are compared
    // only within a window and `start` only grows, so the rows of the current window are out of
    // order exactly if this is after `start`.
    let mut unordered = 0;
    // Where the last window that shares its rows ends in `keys`.
    let mut shared_end = 0;
    while start < keys.len() {
        let group_id = group_of(keys[start]);
        window = if start < end {
            // The previous window left this row for the next one.
            window + align
        } else {
            // No window had this row yet. Skips to the first one that has it. That is `last_window`
            // at most, because only rows before the end of that window have a key.
            time_of(keys[start])
                .checked_sub(range)
                .map_or(0, |time| (time / align + 1) * align)
        };

        let end_key = sort_key(group_id, window + range, 0);
        while end < keys.len() && keys[end] < end_key {
            if end > start && row_of(keys[end]) < row_of(keys[end - 1]) {
                unordered = end;
            }
            end += 1;
        }
        // Both branches leave the rows of the window at the end of `rows`.
        if unordered > start {
            let copy = rows.len();
            rows.extend(keys[start..end].iter().map(|&key| row_of(key)));
            rows[copy..].sort_unstable();
        } else {
            // If the previous window shares its rows, they are at the end of `rows`, so only the
            // rows after them are added. After a window with its own copy all rows are added:
            // `start` is then not before `unordered`, which is not before `shared_end`.
            let unshared = &keys[start.max(shared_end)..end];
            rows.extend(unshared.iter().map(|&key| row_of(key)));
            shared_end = end;
        }
        windows.push(WindowRows {
            group_id,
            // Fits, since `window` is `last_window` at most.
            align_ts: origin.saturating_add_unsigned(window),
            rows: rows.len() - (end - start)..rows.len(),
        });

        // Skips the rows that are not in the next window. After `last_window` there is none.
        while start < end && (window == last_window || time_of(keys[start]) - window < align) {
            start += 1;
        }
    }
    (rows, windows)
}

/// The most groups of a `RANGE` query. [`assign_windows`] keeps 32 bits of a group ID.
const MAX_GROUPS: u64 = u32::MAX as u64;
/// The most rows of an input batch. Their indices go up to `u32::MAX`, and [`assign_windows`] keeps
/// 32 bits of a row index.
const MAX_BATCH_ROWS: u64 = 1 << 32;

fn check_sort_key_limit(count: usize, limit: u64, counted: &str) -> DfResult<()> {
    if count as u64 > limit {
        return Err(DataFusionError::Execution(format!(
            "RANGE query has more than {limit} {counted}"
        )));
    }
    Ok(())
}

fn cast_scalar_values(values: &mut [ScalarValue], data_type: &DataType) -> DfResult<()> {
    let array = ScalarValue::iter_to_array(values.to_vec())?;
    let cast_array = cast_with_options(&array, data_type, &CastOptions::default())?;
    for (i, value) in values.iter_mut().enumerate() {
        *value = ScalarValue::try_from_array(&cast_array, i)?;
    }
    Ok(())
}

impl RangeSelectStream {
    fn evaluate_many(
        &self,
        batch: &RecordBatch,
        exprs: &[Arc<dyn PhysicalExpr>],
    ) -> DfResult<Vec<ArrayRef>> {
        exprs
            .iter()
            .map(|expr| {
                let value = expr.evaluate(batch)?;
                value.into_array(batch.num_rows())
            })
            .collect::<DfResult<Vec<_>>>()
    }

    fn update_range_context(&mut self, batch: RecordBatch) -> DfResult<()> {
        let _timer = self.metric.elapsed_compute().timer();
        check_sort_key_limit(batch.num_rows(), MAX_BATCH_ROWS, "rows in a batch")?;
        let ts_column = batch.column(self.time_index);
        // `compute::cast` divides toward zero, so a pre-1970 value with a sub-millisecond part
        // moves up by 1ms, and one in the last millisecond before a slot start lands in the next
        // slot. Floor them instead.
        let ts_column: ArrayRef = match ts_column.data_type() {
            DataType::Timestamp(TimeUnit::Millisecond, _) => ts_column.clone(),
            DataType::Timestamp(TimeUnit::Microsecond, _) => Arc::new(
                ts_column
                    .as_primitive::<TimestampMicrosecondType>()
                    .unary::<_, TimestampMillisecondType>(|v| v.div_euclid(1_000)),
            ),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => Arc::new(
                ts_column
                    .as_primitive::<TimestampNanosecondType>()
                    .unary::<_, TimestampMillisecondType>(|v| v.div_euclid(NANOS_PER_MILLI)),
            ),
            _ => compute::cast(
                ts_column.as_ref(),
                &DataType::Timestamp(TimeUnit::Millisecond, None),
            )?,
        };
        let ts_column_ref = ts_column
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .ok_or_else(|| {
                DataFusionError::Execution(
                    "Time index Column downcast to TimestampMillisecondArray failed".into(),
                )
            })?;
        let by_arrays = self.evaluate_many(&batch, &self.by)?;
        let mut group_ids = Vec::new();
        self.group_values.intern(&by_arrays, &mut group_ids)?;
        check_sort_key_limit(self.group_values.len(), MAX_GROUPS, "groups")?;
        self.series
            .resize_with(self.group_values.len(), SeriesState::default);

        for (i, range) in self.range_exec.iter().enumerate() {
            let args = self.evaluate_many(&batch, &range.expressions())?;
            let (rows, windows) = assign_windows(
                self.align_to,
                range.range,
                self.align,
                ts_column_ref.values(),
                &group_ids,
            );
            let args = take_arrays(&args, &UInt32Array::from(rows), None)?;
            for window in windows {
                let sliced_arrays: Vec<_> = args
                    .iter()
                    .map(|array| array.slice(window.rows.start, window.rows.len()))
                    .collect();
                let accumulators = match self.series[window.group_id].entry(window.align_ts) {
                    Entry::Occupied(e) => e.into_mut(),
                    Entry::Vacant(e) => {
                        let accumulators = self
                            .range_exec
                            .iter()
                            .map(|range| range.expr.create_accumulator())
                            .collect::<DfResult<Vec<_>>>()?;
                        self.num_windows += 1;
                        e.insert(accumulators)
                    }
                };
                accumulators[i].update_batch(&sliced_arrays)?;
            }
        }
        Ok(())
    }

    fn generate_output(&mut self) -> DfResult<RecordBatch> {
        let _timer = self.metric.elapsed_compute().timer();
        if self.num_windows == 0 {
            return Ok(RecordBatch::new_empty(self.schema.clone()));
        }
        // 1 for time index column
        let mut columns: Vec<Arc<dyn Array>> =
            Vec::with_capacity(1 + self.range_exec.len() + self.by.len());
        let mut ts_builder = TimestampMillisecondBuilder::with_capacity(self.num_windows);
        let mut all_scalar = vec![Vec::with_capacity(self.num_windows); self.range_exec.len()];
        let mut output_groups = UInt64Builder::with_capacity(self.num_windows);
        let mut start_index = 0;
        // If any range expr need fill, we need fill both the missing align_ts and null value.
        let need_fill_output = self.range_exec.iter().any(|range| range.fill.is_some());
        // The padding value for each accumulator
        let padding_values = self
            .range_exec
            .iter()
            .map(|e| e.expr.create_accumulator()?.evaluate())
            .collect::<DfResult<Vec<_>>>()?;
        for (group_id, align_ts_accumulator) in self.series.iter_mut().enumerate() {
            let align_ts = if need_fill_output {
                let (Some((&begin_ts, _)), Some((&end_ts, _))) = (
                    align_ts_accumulator.first_key_value(),
                    align_ts_accumulator.last_key_value(),
                ) else {
                    continue;
                };
                (begin_ts..=end_ts).step_by(self.align as usize).collect()
            } else {
                align_ts_accumulator.keys().copied().collect::<Vec<_>>()
            };
            for ts in &align_ts {
                if let Some(slot) = align_ts_accumulator.get_mut(ts) {
                    for (column, acc) in all_scalar.iter_mut().zip(slot.iter_mut()) {
                        column.push(acc.evaluate()?);
                    }
                } else {
                    // fill null in empty time solt
                    for (column, padding) in all_scalar.iter_mut().zip(padding_values.iter()) {
                        column.push(padding.clone())
                    }
                }
            }
            ts_builder.append_slice(&align_ts);
            // apply fill strategy on time series
            for (
                i,
                RangeFnExec {
                    fill, need_cast, ..
                },
            ) in self.range_exec.iter().enumerate()
            {
                let time_series_data =
                    &mut all_scalar[i][start_index..start_index + align_ts.len()];
                if let Some(data_type) = need_cast {
                    cast_scalar_values(time_series_data, data_type)?;
                }
                if let Some(fill) = fill {
                    fill.apply_fill_strategy(&align_ts, time_series_data)?;
                }
            }
            output_groups.append_value_n(group_id as u64, align_ts.len());
            start_index += align_ts.len();
        }
        for column_scalar in all_scalar {
            columns.push(ScalarValue::iter_to_array(column_scalar)?);
        }
        let ts_column = ts_builder.finish();
        // output schema before project follow the order of range expr | time index | by columns
        let ts_column = compute::cast(
            &ts_column,
            self.schema_before_project.field(columns.len()).data_type(),
        )?;
        columns.push(ts_column);
        let by_columns = self.group_values.emit(EmitTo::All)?;
        columns.extend(take_arrays(&by_columns, &output_groups.finish(), None)?);
        let output = RecordBatch::try_new(self.schema_before_project.clone(), columns)?;
        let project_output = if let Some(project) = &self.schema_project {
            output.project(project)?
        } else {
            output
        };
        Ok(project_output)
    }

    fn next_output_batch(&mut self) -> DfResult<Option<RecordBatch>> {
        if self.output_batch.is_none() {
            self.output_batch = Some(self.generate_output()?);
            self.output_batch_offset = 0;
        }

        let num_rows = self.output_batch.as_ref().unwrap().num_rows();
        if num_rows == 0 {
            self.output_batch = None;
            self.output_batch_offset = 0;
            return Ok(None);
        }

        if self.output_batch_offset == 0 && num_rows <= self.batch_size {
            return Ok(self.output_batch.take());
        }

        let offset = self.output_batch_offset;
        let len = (num_rows - offset).min(self.batch_size);
        let batch = self.output_batch.as_ref().unwrap().slice(offset, len);
        self.output_batch_offset += len;

        if self.output_batch_offset >= num_rows {
            self.output_batch = None;
            self.output_batch_offset = 0;
        }

        Ok(Some(batch))
    }
}

enum ExecutionState {
    ReadingInput,
    ProducingOutput,
    Done,
}

impl RecordBatchStream for RangeSelectStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

impl Stream for RangeSelectStream {
    type Item = DataFusionResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match self.exec_state {
                ExecutionState::ReadingInput => {
                    match ready!(self.input.poll_next_unpin(cx)) {
                        // new batch to aggregate
                        Some(Ok(batch)) => {
                            if let Err(e) = self.update_range_context(batch) {
                                common_telemetry::debug!(
                                    "RangeSelectStream cannot update range context, schema: {:?}, err: {:?}",
                                    self.schema,
                                    e
                                );
                                return Poll::Ready(Some(Err(e)));
                            }
                        }
                        // inner had error, return to caller
                        Some(Err(e)) => return Poll::Ready(Some(Err(e))),
                        // inner is done, producing output
                        None => {
                            self.exec_state = ExecutionState::ProducingOutput;
                        }
                    }
                }
                ExecutionState::ProducingOutput => {
                    let result = self.next_output_batch();
                    return match result {
                        // made output
                        Ok(Some(batch)) => {
                            if self.output_batch.is_none() {
                                self.exec_state = ExecutionState::Done;
                            }
                            Poll::Ready(Some(Ok(batch)))
                        }
                        Ok(None) => {
                            self.exec_state = ExecutionState::Done;
                            Poll::Ready(None)
                        }
                        // error making output
                        Err(error) => Poll::Ready(Some(Err(error))),
                    };
                }
                ExecutionState::Done => return Poll::Ready(None),
            }
        }
    }
}

#[cfg(test)]
mod test {
    macro_rules! nullable_array {
        ($builder:ident,) => {
        };
        ($array_type:ident ; $($tail:tt)*) => {
            paste::item! {
                {
                    let mut builder = arrow::array::[<$array_type Builder>]::new();
                    nullable_array!(builder, $($tail)*);
                    builder.finish()
                }
            }
        };
        ($builder:ident, null) => {
            $builder.append_null();
        };
        ($builder:ident, null, $($tail:tt)*) => {
            $builder.append_null();
            nullable_array!($builder, $($tail)*);
        };
        ($builder:ident, $value:literal) => {
            $builder.append_value($value);
        };
        ($builder:ident, $value:literal, $($tail:tt)*) => {
            $builder.append_value($value);
            nullable_array!($builder, $($tail)*);
        };
    }

    use std::collections::BTreeSet;
    use std::sync::{Arc, Mutex};

    use arrow_schema::SortOptions;
    use datafusion::arrow::datatypes::{
        ArrowPrimitiveType, DataType, Field, Int64Type, Schema, TimestampMillisecondType,
    };
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::functions_aggregate::{first_last, min_max};
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::prelude::SessionContext;
    use datafusion_physical_expr::PhysicalSortExpr;
    use datafusion_physical_expr::expressions::Column;
    use datatypes::arrow::array::{Float64Array, Int64Array, TimestampMillisecondArray};
    use datatypes::arrow_array::StringArray;

    use super::*;

    const TIME_INDEX_COLUMN: &str = "timestamp";

    fn prepare_test_data(is_float: bool, is_gap: bool) -> DataSourceExec {
        let schema = Arc::new(Schema::new(vec![
            Field::new(TIME_INDEX_COLUMN, TimestampMillisecondType::DATA_TYPE, true),
            Field::new(
                "value",
                if is_float {
                    DataType::Float64
                } else {
                    DataType::Int64
                },
                true,
            ),
            Field::new("host", DataType::Utf8, true),
        ]));
        let timestamp_column: Arc<dyn Array> = if !is_gap {
            Arc::new(TimestampMillisecondArray::from(vec![
                0, 5_000, 10_000, 15_000, 20_000, // host 1 every 5s
                0, 5_000, 10_000, 15_000, 20_000, // host 2 every 5s
            ])) as _
        } else {
            Arc::new(TimestampMillisecondArray::from(vec![
                0, 15_000, // host 1 every 5s, missing data on 5_000, 10_000
                0, 15_000, // host 2 every 5s, missing data on 5_000, 10_000
            ])) as _
        };
        let mut host = vec!["host1"; timestamp_column.len() / 2];
        host.extend(vec!["host2"; timestamp_column.len() / 2]);
        let mut value_column: Arc<dyn Array> = if is_gap {
            Arc::new(nullable_array!(Int64;
                0, 6, // data for host 1
                6, 12 // data for host 2
            )) as _
        } else {
            Arc::new(nullable_array!(Int64;
                0, null, 1, null, 2, // data for host 1
                3, null, 4, null, 5 // data for host 2
            )) as _
        };
        if is_float {
            value_column =
                cast_with_options(&value_column, &DataType::Float64, &CastOptions::default())
                    .unwrap();
        }
        let host_column: Arc<dyn Array> = Arc::new(StringArray::from(host)) as _;
        let data = RecordBatch::try_new(
            schema.clone(),
            vec![timestamp_column, value_column, host_column],
        )
        .unwrap();

        DataSourceExec::new(Arc::new(
            MemorySourceConfig::try_new(&[vec![data]], schema, None).unwrap(),
        ))
    }

    fn prepare_empty_test_data(is_float: bool) -> DataSourceExec {
        let schema = Arc::new(Schema::new(vec![
            Field::new(TIME_INDEX_COLUMN, TimestampMillisecondType::DATA_TYPE, true),
            Field::new(
                "value",
                if is_float {
                    DataType::Float64
                } else {
                    DataType::Int64
                },
                true,
            ),
            Field::new("host", DataType::Utf8, true),
        ]));
        let timestamp_column: Arc<dyn Array> =
            Arc::new(TimestampMillisecondArray::from(Vec::<i64>::new())) as _;
        let value_column: Arc<dyn Array> = if is_float {
            Arc::new(Float64Array::from(Vec::<Option<f64>>::new())) as _
        } else {
            Arc::new(Int64Array::from(Vec::<Option<i64>>::new())) as _
        };
        let host_column: Arc<dyn Array> =
            Arc::new(StringArray::from(Vec::<Option<&str>>::new())) as _;
        let data = RecordBatch::try_new(
            schema.clone(),
            vec![timestamp_column, value_column, host_column],
        )
        .unwrap();

        DataSourceExec::new(Arc::new(
            MemorySourceConfig::try_new(&[vec![data]], schema, None).unwrap(),
        ))
    }

    async fn collect_range_select_test(
        range1: Millisecond,
        range2: Millisecond,
        align: Millisecond,
        fill: Option<Fill>,
        is_float: bool,
        is_gap: bool,
        batch_size: usize,
    ) -> Vec<RecordBatch> {
        let data_type = if is_float {
            DataType::Float64
        } else {
            DataType::Int64
        };
        let (need_cast, schema_data_type) = if !is_float && matches!(fill, Some(Fill::Linear)) {
            // data_type = DataType::Float64;
            (Some(DataType::Float64), DataType::Float64)
        } else {
            (None, data_type.clone())
        };
        let memory_exec = Arc::new(prepare_test_data(is_float, is_gap));
        let schema = Arc::new(Schema::new(vec![
            Field::new("MIN(value)", schema_data_type.clone(), true),
            Field::new("MAX(value)", schema_data_type, true),
            Field::new(TIME_INDEX_COLUMN, TimestampMillisecondType::DATA_TYPE, true),
            Field::new("host", DataType::Utf8, true),
        ]));
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let input_schema = memory_exec.schema().clone();
        let range_select_exec = Arc::new(RangeSelectExec {
            input: memory_exec,
            range_exec: vec![
                RangeFnExec {
                    expr: Arc::new(
                        AggregateExprBuilder::new(
                            min_max::min_udaf(),
                            vec![Arc::new(Column::new("value", 1))],
                        )
                        .schema(input_schema.clone())
                        .alias("MIN(value)")
                        .build()
                        .unwrap(),
                    ),
                    range: range1,
                    fill: fill.clone(),
                    need_cast: need_cast.clone(),
                },
                RangeFnExec {
                    expr: Arc::new(
                        AggregateExprBuilder::new(
                            min_max::max_udaf(),
                            vec![Arc::new(Column::new("value", 1))],
                        )
                        .schema(input_schema.clone())
                        .alias("MAX(value)")
                        .build()
                        .unwrap(),
                    ),
                    range: range2,
                    fill,
                    need_cast,
                },
            ],
            align,
            align_to: 0,
            by: vec![Arc::new(Column::new("host", 2))],
            time_index: TIME_INDEX_COLUMN.to_string(),
            schema: schema.clone(),
            schema_before_project: schema.clone(),
            schema_project: None,
            by_schema: Arc::new(Schema::new(vec![Field::new("host", DataType::Utf8, true)])),
            metric: ExecutionPlanMetricsSet::new(),
            cache,
        });
        let sort_exec = SortExec::new(
            [
                PhysicalSortExpr {
                    expr: Arc::new(Column::new("host", 3)),
                    options: SortOptions {
                        descending: false,
                        nulls_first: true,
                    },
                },
                PhysicalSortExpr {
                    expr: Arc::new(Column::new(TIME_INDEX_COLUMN, 2)),
                    options: SortOptions {
                        descending: false,
                        nulls_first: true,
                    },
                },
            ]
            .into(),
            range_select_exec,
        );
        let session_context = SessionContext::new_with_config(
            datafusion::execution::config::SessionConfig::new().with_batch_size(batch_size),
        );
        datafusion::physical_plan::collect(Arc::new(sort_exec), session_context.task_ctx())
            .await
            .unwrap()
    }

    async fn do_range_select_test(
        range1: Millisecond,
        range2: Millisecond,
        align: Millisecond,
        fill: Option<Fill>,
        is_float: bool,
        is_gap: bool,
        expected: String,
    ) {
        let result =
            collect_range_select_test(range1, range2, align, fill, is_float, is_gap, 8192).await;

        let result_literal = arrow::util::pretty::pretty_format_batches(&result)
            .unwrap()
            .to_string();

        assert_eq!(result_literal, expected);
    }

    async fn collect_ten_second_range(
        batches: Vec<RecordBatch>,
        aggregate: Expr,
        by: Vec<Expr>,
        projection: &[Expr],
    ) -> DfResult<Vec<RecordBatch>> {
        let range_fn = RangeFn {
            name: "total".to_string(),
            data_type: DataType::Int64,
            expr: aggregate,
            range: Duration::from_secs(10),
            fill: None,
            need_cast: false,
        };
        collect_range(batches, vec![range_fn], by, projection).await
    }

    async fn collect_range(
        batches: Vec<RecordBatch>,
        range_expr: Vec<RangeFn>,
        by: Vec<Expr>,
        projection: &[Expr],
    ) -> DfResult<Vec<RecordBatch>> {
        let (plan, ctx) = plan_range(batches, range_expr, by, projection).await;
        datafusion::physical_plan::collect(plan, ctx.task_ctx()).await
    }

    async fn plan_range(
        batches: Vec<RecordBatch>,
        range_expr: Vec<RangeFn>,
        by: Vec<Expr>,
        projection: &[Expr],
    ) -> (Arc<dyn ExecutionPlan>, SessionContext) {
        use datafusion::execution::config::SessionConfig;
        use datafusion_expr::col;

        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        let input = ctx.read_batches(batches).unwrap();
        let logical = Arc::new(input.logical_plan().clone());
        let range = RangeSelect::try_new(
            logical.clone(),
            range_expr,
            Duration::from_secs(60),
            0,
            col("ts"),
            by,
            projection,
        )
        .unwrap();
        let plan = range
            .to_execution_plan(
                &logical,
                input.create_physical_plan().await.unwrap(),
                &ctx.state(),
                &PhysicalPlanningContext::default(),
            )
            .unwrap();
        (plan, ctx)
    }

    #[tokio::test]
    async fn range_keeps_swapped_tags_separate_across_batches() {
        use datafusion::functions_aggregate::expr_fn::sum;
        use datafusion_expr::col;

        // With a shared first tag, swapping the last two strings produces the same
        // DataFusion hash. Each route must keep its own accumulator across batches.
        let batch = |ts: [i64; 2], src: &str, dst: &str, values: [i64; 2]| {
            let tags = |a: &str, b: &str| Arc::new(StringArray::from(vec![a, b])) as ArrayRef;
            let ts = Arc::new(TimestampMillisecondArray::from(ts.to_vec()));
            RecordBatch::try_from_iter([
                ("ts", ts as ArrayRef),
                ("host", tags("api", "api")),
                ("src", tags(src, dst)),
                ("dst", tags(dst, src)),
                ("v", Arc::new(Int64Array::from(values.to_vec())) as ArrayRef),
            ])
            .unwrap()
        };
        let result = collect_ten_second_range(
            vec![
                batch([1000; 2], "us", "eu", [10, 90]),
                batch([2000; 2], "eu", "us", [3, 7]),
                // Only the second row falls in the first ten seconds of the minute.
                batch([30_000, 3000], "eu", "us", [100, 1]),
            ],
            sum(col("v")),
            vec![col("host"), col("src"), col("dst")],
            &[col("src"), col("dst"), col("total")],
        )
        .await
        .unwrap();
        datafusion::assert_batches_sorted_eq!(
            [
                "+-----+-----+-------+",
                "| src | dst | total |",
                "+-----+-----+-------+",
                "| eu  | us  | 93    |",
                "| us  | eu  | 18    |",
                "+-----+-----+-------+",
            ],
            &result
        );
    }

    #[tokio::test]
    async fn range_evaluates_arguments_outside_windows_across_batch_boundaries() {
        use datafusion::functions_aggregate::expr_fn::sum;
        use datafusion_expr::{cast, col};

        let batch = RecordBatch::try_from_iter([
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(vec![1_000, 30_000])) as ArrayRef,
            ),
            ("host", Arc::new(StringArray::from(vec!["a", "a"])) as _),
            ("v", Arc::new(StringArray::from(vec!["1", "bad"])) as _),
        ])
        .unwrap();

        // The second row is outside the window. Its cast must still fail, even
        // when the first row is returned by the source in a separate batch.
        for batches in [
            vec![batch.clone()],
            vec![batch.slice(0, 1), batch.slice(1, 1)],
        ] {
            let err = collect_ten_second_range(
                batches,
                sum(cast(col("v"), DataType::Int64)),
                vec![col("host")],
                &[col("total")],
            )
            .await
            .unwrap_err();
            assert!(
                err.to_string().contains("Cannot cast string 'bad'"),
                "{err}"
            );
        }
    }

    /// The rows of each window, ordered by group and time.
    type RowsOfWindows = Vec<((usize, Millisecond), Vec<u32>)>;

    /// The windows of each row, computed in `i128` so that nothing overflows.
    fn windows_by_definition(
        align_to: i64,
        range: Millisecond,
        align: Millisecond,
        ts_column: &[Millisecond],
        group_ids: &[usize],
    ) -> RowsOfWindows {
        let mut windows = BTreeMap::<_, Vec<u32>>::new();
        for (row, (&ts, &group_id)) in ts_column.iter().zip(group_ids).enumerate() {
            let last = ts as i128 - (ts as i128 - align_to as i128).rem_euclid(align as i128);
            for align_ts in (0..).map(|slot| last - slot * align as i128) {
                let end = align_ts + range as i128;
                if end <= ts as i128 {
                    break;
                }
                if let (Ok(align_ts), Ok(_)) = (i64::try_from(align_ts), i64::try_from(end)) {
                    windows
                        .entry((group_id, align_ts))
                        .or_default()
                        .push(row as u32);
                }
            }
        }
        windows.into_iter().collect()
    }

    /// The row list from [`assign_windows`], and the rows of each window.
    fn assigned_windows(
        align_to: i64,
        range: Millisecond,
        align: Millisecond,
        ts_column: &[Millisecond],
        group_ids: &[usize],
    ) -> (Vec<u32>, RowsOfWindows) {
        let (rows, windows) = assign_windows(align_to, range, align, ts_column, group_ids);
        let windows = windows
            .into_iter()
            .map(|window| {
                let key = (window.group_id, window.align_ts);
                (key, rows[window.rows].to_vec())
            })
            .collect();
        (rows, windows)
    }

    #[test]
    fn assign_windows_matches_definition() {
        let mut rng = fastrand::Rng::with_seed(0);
        for (range, align) in [(5, 5), (50, 5), (12, 5), (6, 5), (3, 5), (1, 5), (7, 1)] {
            for case in 0..300 {
                let around = [0, Millisecond::MIN, Millisecond::MAX][case % 3];
                let align_to = [0, -28_800_000, 1_700_000_000_000][case % 9 / 3] + rng.i64(-7..7);
                let num_rows = rng.usize(0..40);
                let mut batch: Vec<_> = (0..num_rows)
                    .map(|_| (rng.usize(0..3), rng.i64(-60..60).saturating_add(around)))
                    .collect();
                match case % 4 {
                    // In time order, groups interleaved.
                    0 => batch.sort_unstable_by_key(|&(_, ts)| ts),
                    // Group after group, each in time order.
                    1 => batch.sort_unstable(),
                    // In time order, then two rows picked at random are swapped.
                    2 if num_rows > 0 => {
                        batch.sort_unstable_by_key(|&(_, ts)| ts);
                        batch.swap(rng.usize(0..num_rows), rng.usize(0..num_rows));
                    }
                    _ => {}
                }
                let (group_ids, ts_column): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
                let in_order = (0..3).all(|group_id| {
                    let rows = ts_column.iter().zip(&group_ids);
                    rows.filter(|row| *row.1 == group_id)
                        .map(|row| row.0)
                        .is_sorted()
                });
                let context = format!("{align_to} {range} {align} {ts_column:?} {group_ids:?}");

                let expected =
                    windows_by_definition(align_to, range, align, &ts_column, &group_ids);
                let (rows, windows) =
                    assigned_windows(align_to, range, align, &ts_column, &group_ids);
                if in_order {
                    // Windows share all their rows.
                    let used: BTreeSet<_> = expected.iter().flat_map(|window| &window.1).collect();
                    assert_eq!(used.len(), rows.len(), "{context}");
                } else {
                    let window_sizes = expected.iter().map(|window| window.1.len());
                    assert!(rows.len() <= window_sizes.sum(), "{context}");
                }
                assert_eq!(expected, windows, "{context}");
            }
        }
    }

    #[test]
    fn assign_windows_at_timestamp_limits() {
        const MIN: Millisecond = Millisecond::MIN;
        const MAX: Millisecond = Millisecond::MAX;

        let check = |(align_to, range, align), ts_column: &[_], expected: &[(_, Vec<u32>)]| {
            let group_ids = vec![0; ts_column.len()];
            let (_, windows) = assigned_windows(align_to, range, align, ts_column, &group_ids);
            let windows: Vec<_> = windows
                .into_iter()
                .map(|((_, align_ts), rows)| (align_ts, rows))
                .collect();
            assert_eq!(expected, windows, "{align_to} {range} {align}");
        };

        // `RANGE` smaller than `ALIGN`: the second row falls between two windows.
        check((-5, 5, 10), &[MAX - 8, MAX - 4], &[(MAX - 12, vec![0])]);
        check((0, 5, 10), &[MAX - 7, MAX], &[(MAX - 7, vec![0])]);
        // `ALIGN '1d'` in UTC+8.
        check(
            (-28_800_000, 600_000, 86_400_000),
            &[9223372036800000000, 9223372036851951616],
            &[(9223372036800000000, vec![0])],
        );
        // Rows whose windows would all start before `MIN`.
        check((1, 20, 7), &[MIN, MIN + 5], &[(MIN + 2, vec![1])]);
        check((0, 3, 3), &[MIN, MIN + 1, MIN + 2], &[(MIN + 2, vec![2])]);
        // `MAX` is in no window, since the end of a window is exclusive.
        check((1, 6, 2), &[MAX, MAX - 1], &[(MAX - 6, vec![1])]);
        // One window in all: the one before it would start before `MIN`, the next would end after
        // `MAX`.
        check(
            (-2, MAX, MAX),
            &[-3, -2, MAX - 3, MAX - 2],
            &[(-2, vec![1, 2])],
        );
        // The longest `RANGE`: the last window starts at 0 and ends at `MAX`.
        check(
            (0, MAX, 1),
            &[MIN, MIN + 1, MAX - 1, MAX],
            &[(MIN, vec![0, 1]), (MIN + 1, vec![1]), (0, vec![2])],
        );
        // `ALIGN TO` at either end.
        check(
            (MIN, 4, 3),
            &[MIN, MIN + 3],
            &[(MIN, vec![0, 1]), (MIN + 3, vec![1])],
        );
        check((MAX, 4, 3), &[MAX - 3, MAX], &[(MAX - 6, vec![0])]);
        check(
            (0, 6, 2),
            &[MIN, MIN + 5, MAX - 10],
            &[
                (MIN, vec![0, 1]),
                (MIN + 2, vec![1]),
                (MIN + 4, vec![1]),
                (MAX - 15, vec![2]),
                (MAX - 13, vec![2]),
                (MAX - 11, vec![2]),
            ],
        );
    }

    #[test]
    fn assign_windows_keeps_largest_group_id() {
        let (ts_column, group_ids) = ([10, 10], [0, u32::MAX as usize - 1]);
        let expected = windows_by_definition(0, 10, 5, &ts_column, &group_ids);
        let (_, windows) = assigned_windows(0, 10, 5, &ts_column, &group_ids);
        assert_eq!(expected, windows);
    }

    #[test]
    fn duration_to_millis_checks_i64_range() {
        let largest = Duration::from_millis(Millisecond::MAX as u64);
        assert_eq!(Millisecond::MAX, duration_to_millis(largest).unwrap());
        assert_eq!(1, duration_to_millis(Duration::from_millis(1)).unwrap());
        // The last one is 1 ms after wrapping around the 64 bits.
        let wrapping = Duration::from_millis(u64::MAX) + Duration::from_millis(2);
        for duration in [Duration::ZERO, largest + Duration::from_millis(1), wrapping] {
            let error = duration_to_millis(duration).unwrap_err();
            assert_eq!(
                format!(
                    "Error during planning: RANGE and ALIGN must be between 1 and \
                     9223372036854775807 ms, got {} ms",
                    duration.as_millis()
                ),
                error.strip_backtrace()
            );
        }
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn sort_key_limits() {
        for (limit, count, counted) in [
            (MAX_GROUPS, u32::MAX as usize, "groups"),
            (MAX_BATCH_ROWS, u32::MAX as usize + 1, "rows in a batch"),
        ] {
            check_sort_key_limit(count, limit, counted).unwrap();
            let error = check_sort_key_limit(count + 1, limit, counted).unwrap_err();
            assert_eq!(
                format!("Execution error: RANGE query has more than {count} {counted}"),
                error.strip_backtrace()
            );
        }
    }

    #[tokio::test]
    #[cfg(target_pointer_width = "64")]
    async fn range_refuses_oversized_batch_before_reading_it() {
        use datafusion::arrow::record_batch::RecordBatchOptions;
        use datafusion::functions_aggregate::expr_fn::sum;
        use datafusion::physical_plan::test::exec::MockExec;
        use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
        use datafusion_expr::col;

        let batch = RecordBatch::try_from_iter([
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(vec![0])) as ArrayRef,
            ),
            ("host", Arc::new(StringArray::from(vec!["a"])) as _),
            ("v", Arc::new(Int64Array::from(vec![1])) as _),
        ])
        .unwrap();
        let range_fn = RangeFn {
            name: "total".to_string(),
            data_type: DataType::Int64,
            expr: sum(col("v")),
            range: Duration::from_secs(10),
            fill: None,
            need_cast: false,
        };
        let (plan, ctx) = plan_range(
            vec![batch.clone()],
            vec![range_fn],
            vec![col("host")],
            &[col("host"), col("ts"), col("total")],
        )
        .await;
        // The batch has a row count and no column, so reading a column of it panics.
        let options = RecordBatchOptions::new().with_row_count(Some(MAX_BATCH_ROWS as usize + 1));
        let oversized =
            RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap();
        let input = MockExec::new(vec![Ok(oversized)], batch.schema());
        let plan = plan
            .replace_children(
                vec![Arc::new(input)],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .unwrap();

        let error = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .unwrap_err();
        assert_eq!(
            "Execution error: RANGE query has more than 4294967296 rows in a batch",
            error.strip_backtrace()
        );
    }

    /// Records the argument of every `update_batch` call.
    #[derive(Debug)]
    struct RecordingAccumulator(Arc<Mutex<Vec<Vec<i64>>>>);

    impl Accumulator for RecordingAccumulator {
        fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
            let values = values[0].as_primitive::<Int64Type>().values().to_vec();
            self.0.lock().unwrap().push(values);
            Ok(())
        }

        fn evaluate(&mut self) -> DfResult<ScalarValue> {
            Ok(ScalarValue::Int64(None))
        }

        fn size(&self) -> usize {
            0
        }

        fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
            Ok(vec![])
        }

        fn merge_batch(&mut self, _states: &[ArrayRef]) -> DfResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn range_updates_each_window_once_per_batch() {
        use datafusion::prelude::create_udaf;
        use datafusion_expr::{Volatility, col};

        let updates = Arc::new(Mutex::new(Vec::new()));
        let recorded = updates.clone();
        let record = create_udaf(
            "record",
            vec![DataType::Int64],
            Arc::new(DataType::Int64),
            Volatility::Immutable,
            Arc::new(move |_| Ok(Box::new(RecordingAccumulator(recorded.clone())))),
            Arc::new(vec![DataType::Int64]),
        );
        let batch = |seconds: &[i64], values: &[i64]| {
            let ts = seconds.iter().map(|second| second * 1000);
            RecordBatch::try_from_iter([
                (
                    "ts",
                    Arc::new(TimestampMillisecondArray::from_iter_values(ts)) as ArrayRef,
                ),
                (
                    "host",
                    Arc::new(StringArray::from(vec!["a"; values.len()])) as _,
                ),
                ("v", Arc::new(Int64Array::from(values.to_vec())) as _),
            ])
            .unwrap()
        };
        let range_fn = RangeFn {
            name: "recorded".to_string(),
            data_type: DataType::Int64,
            expr: record.call(vec![col("v")]),
            range: Duration::from_secs(120),
            fill: None,
            need_cast: false,
        };
        // Windows start every 60 seconds. The one at 0 has both rows of the first batch, in input
        // order, and the row of the second.
        collect_range(
            vec![batch(&[70, 10], &[1, 2]), batch(&[80], &[3])],
            vec![range_fn],
            vec![col("host")],
            &[col("host"), col("ts"), col("recorded")],
        )
        .await
        .unwrap();

        let mut updates = updates.lock().unwrap().clone();
        updates.sort_unstable();
        assert_eq!(
            vec![vec![1], vec![1, 2], vec![2], vec![3], vec![3]],
            updates
        );
    }

    /// Several ranges in one query over rows that are not in time order, some before 1970, some with
    /// a NULL argument, some in no window of the shortest range.
    #[tokio::test]
    async fn range_result_keeps_input_order_and_ignores_batch_boundaries() {
        use datafusion::functions_aggregate::expr_fn::{array_agg, count_distinct, sum};
        use datafusion_expr::col;

        let rows = [
            ("a", 70, Some(1)),
            ("a", -10, Some(2)),
            ("b", 20, Some(3)),
            ("a", 50, None),
            ("a", 65, Some(1)),
            ("b", 170, Some(4)),
            ("a", 10, Some(5)),
            ("b", 5, Some(6)),
        ];
        let batch = RecordBatch::try_from_iter_with_nullable([
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from_iter_values(
                    rows.iter().map(|row| row.1 * 1000),
                )) as ArrayRef,
                false,
            ),
            (
                "host",
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))) as _,
                false,
            ),
            (
                "v",
                Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.2))) as _,
                true,
            ),
        ])
        .unwrap();
        let range_fn = |name: &str, data_type, expr, seconds| RangeFn {
            name: name.to_string(),
            data_type,
            expr,
            range: Duration::from_secs(seconds),
            fill: Some(Fill::Null),
            need_cast: false,
        };

        for batch_rows in [1, 3, rows.len()] {
            let batches = (0..rows.len())
                .step_by(batch_rows)
                .map(|offset| batch.slice(offset, batch_rows.min(rows.len() - offset)))
                .collect();
            let result = collect_range(
                batches,
                vec![
                    range_fn(
                        "listed",
                        DataType::new_list(DataType::Int64, true),
                        array_agg(col("v")),
                        90,
                    ),
                    range_fn("different", DataType::Int64, count_distinct(col("v")), 120),
                    range_fn("early", DataType::Int64, sum(col("v")), 15),
                ],
                vec![col("host")],
                &[
                    col("host"),
                    col("ts"),
                    col("listed"),
                    col("different"),
                    col("early"),
                ],
            )
            .await
            .unwrap();
            datafusion::assert_batches_eq!(
                [
                    "+------+---------------------+-------------+-----------+-------+",
                    "| host | ts                  | listed      | different | early |",
                    "+------+---------------------+-------------+-----------+-------+",
                    "| a    | 1969-12-31T23:58:00 |             | 1         |       |",
                    "| a    | 1969-12-31T23:59:00 | [2, 5]      | 2         |       |",
                    "| a    | 1970-01-01T00:00:00 | [1, , 1, 5] | 2         | 5     |",
                    "| a    | 1970-01-01T00:01:00 | [1, 1]      | 1         | 2     |",
                    "| b    | 1969-12-31T23:59:00 | [3, 6]      | 2         |       |",
                    "| b    | 1970-01-01T00:00:00 | [3, 6]      | 2         | 6     |",
                    "| b    | 1970-01-01T00:01:00 |             | 1         |       |",
                    "| b    | 1970-01-01T00:02:00 | [4]         | 1         |       |",
                    "+------+---------------------+-------------+-----------+-------+",
                ],
                &result
            );
        }
    }

    #[tokio::test]
    async fn range_10s_align_1000s() {
        let expected = String::from(
            "+------------+------------+---------------------+-------+\
            \n| MIN(value) | MAX(value) | timestamp           | host  |\
            \n+------------+------------+---------------------+-------+\
            \n| 0.0        | 0.0        | 1970-01-01T00:00:00 | host1 |\
            \n| 3.0        | 3.0        | 1970-01-01T00:00:00 | host2 |\
            \n+------------+------------+---------------------+-------+",
        );
        do_range_select_test(
            10_000,
            10_000,
            1_000_000,
            Some(Fill::Null),
            true,
            false,
            expected,
        )
        .await;
    }

    #[tokio::test]
    async fn range_fill_null() {
        let expected = String::from(
            "+------------+------------+---------------------+-------+\
            \n| MIN(value) | MAX(value) | timestamp           | host  |\
            \n+------------+------------+---------------------+-------+\
            \n| 0.0        |            | 1969-12-31T23:59:55 | host1 |\
            \n| 0.0        | 0.0        | 1970-01-01T00:00:00 | host1 |\
            \n| 1.0        |            | 1970-01-01T00:00:05 | host1 |\
            \n| 1.0        | 1.0        | 1970-01-01T00:00:10 | host1 |\
            \n| 2.0        |            | 1970-01-01T00:00:15 | host1 |\
            \n| 2.0        | 2.0        | 1970-01-01T00:00:20 | host1 |\
            \n| 3.0        |            | 1969-12-31T23:59:55 | host2 |\
            \n| 3.0        | 3.0        | 1970-01-01T00:00:00 | host2 |\
            \n| 4.0        |            | 1970-01-01T00:00:05 | host2 |\
            \n| 4.0        | 4.0        | 1970-01-01T00:00:10 | host2 |\
            \n| 5.0        |            | 1970-01-01T00:00:15 | host2 |\
            \n| 5.0        | 5.0        | 1970-01-01T00:00:20 | host2 |\
            \n+------------+------------+---------------------+-------+",
        );
        do_range_select_test(
            10_000,
            5_000,
            5_000,
            Some(Fill::Null),
            true,
            false,
            expected,
        )
        .await;
    }

    #[tokio::test]
    async fn range_fill_prev() {
        let expected = String::from(
            "+------------+------------+---------------------+-------+\
            \n| MIN(value) | MAX(value) | timestamp           | host  |\
            \n+------------+------------+---------------------+-------+\
            \n| 0.0        |            | 1969-12-31T23:59:55 | host1 |\
            \n| 0.0        | 0.0        | 1970-01-01T00:00:00 | host1 |\
            \n| 1.0        | 0.0        | 1970-01-01T00:00:05 | host1 |\
            \n| 1.0        | 1.0        | 1970-01-01T00:00:10 | host1 |\
            \n| 2.0        | 1.0        | 1970-01-01T00:00:15 | host1 |\
            \n| 2.0        | 2.0        | 1970-01-01T00:00:20 | host1 |\
            \n| 3.0        |            | 1969-12-31T23:59:55 | host2 |\
            \n| 3.0        | 3.0        | 1970-01-01T00:00:00 | host2 |\
            \n| 4.0        | 3.0        | 1970-01-01T00:00:05 | host2 |\
            \n| 4.0        | 4.0        | 1970-01-01T00:00:10 | host2 |\
            \n| 5.0        | 4.0        | 1970-01-01T00:00:15 | host2 |\
            \n| 5.0        | 5.0        | 1970-01-01T00:00:20 | host2 |\
            \n+------------+------------+---------------------+-------+",
        );
        do_range_select_test(
            10_000,
            5_000,
            5_000,
            Some(Fill::Prev),
            true,
            false,
            expected,
        )
        .await;
    }

    #[tokio::test]
    async fn range_fill_linear() {
        let expected = String::from(
            "+------------+------------+---------------------+-------+\
            \n| MIN(value) | MAX(value) | timestamp           | host  |\
            \n+------------+------------+---------------------+-------+\
            \n| 0.0        | -0.5       | 1969-12-31T23:59:55 | host1 |\
            \n| 0.0        | 0.0        | 1970-01-01T00:00:00 | host1 |\
            \n| 1.0        | 0.5        | 1970-01-01T00:00:05 | host1 |\
            \n| 1.0        | 1.0        | 1970-01-01T00:00:10 | host1 |\
            \n| 2.0        | 1.5        | 1970-01-01T00:00:15 | host1 |\
            \n| 2.0        | 2.0        | 1970-01-01T00:00:20 | host1 |\
            \n| 3.0        | 2.5        | 1969-12-31T23:59:55 | host2 |\
            \n| 3.0        | 3.0        | 1970-01-01T00:00:00 | host2 |\
            \n| 4.0        | 3.5        | 1970-01-01T00:00:05 | host2 |\
            \n| 4.0        | 4.0        | 1970-01-01T00:00:10 | host2 |\
            \n| 5.0        | 4.5        | 1970-01-01T00:00:15 | host2 |\
            \n| 5.0        | 5.0        | 1970-01-01T00:00:20 | host2 |\
            \n+------------+------------+---------------------+-------+",
        );
        do_range_select_test(
            10_000,
            5_000,
            5_000,
            Some(Fill::Linear),
            true,
            false,
            expected,
        )
        .await;
    }

    #[tokio::test]
    async fn range_fill_integer_linear() {
        let expected = String::from(
            "+------------+------------+---------------------+-------+\
            \n| MIN(value) | MAX(value) | timestamp           | host  |\
            \n+------------+------------+---------------------+-------+\
            \n| 0.0        | -0.5       | 1969-12-31T23:59:55 | host1 |\
            \n| 0.0        | 0.0        | 1970-01-01T00:00:00 | host1 |\
            \n| 1.0        | 0.5        | 1970-01-01T00:00:05 | host1 |\
            \n| 1.0        | 1.0        | 1970-01-01T00:00:10 | host1 |\
            \n| 2.0        | 1.5        | 1970-01-01T00:00:15 | host1 |\
            \n| 2.0        | 2.0        | 1970-01-01T00:00:20 | host1 |\
            \n| 3.0        | 2.5        | 1969-12-31T23:59:55 | host2 |\
            \n| 3.0        | 3.0        | 1970-01-01T00:00:00 | host2 |\
            \n| 4.0        | 3.5        | 1970-01-01T00:00:05 | host2 |\
            \n| 4.0        | 4.0        | 1970-01-01T00:00:10 | host2 |\
            \n| 5.0        | 4.5        | 1970-01-01T00:00:15 | host2 |\
            \n| 5.0        | 5.0        | 1970-01-01T00:00:20 | host2 |\
            \n+------------+------------+---------------------+-------+",
        );
        do_range_select_test(
            10_000,
            5_000,
            5_000,
            Some(Fill::Linear),
            false,
            false,
            expected,
        )
        .await;
    }

    #[tokio::test]
    async fn range_fill_const() {
        let expected = String::from(
            "+------------+------------+---------------------+-------+\
            \n| MIN(value) | MAX(value) | timestamp           | host  |\
            \n+------------+------------+---------------------+-------+\
            \n| 0.0        | 6.6        | 1969-12-31T23:59:55 | host1 |\
            \n| 0.0        | 0.0        | 1970-01-01T00:00:00 | host1 |\
            \n| 1.0        | 6.6        | 1970-01-01T00:00:05 | host1 |\
            \n| 1.0        | 1.0        | 1970-01-01T00:00:10 | host1 |\
            \n| 2.0        | 6.6        | 1970-01-01T00:00:15 | host1 |\
            \n| 2.0        | 2.0        | 1970-01-01T00:00:20 | host1 |\
            \n| 3.0        | 6.6        | 1969-12-31T23:59:55 | host2 |\
            \n| 3.0        | 3.0        | 1970-01-01T00:00:00 | host2 |\
            \n| 4.0        | 6.6        | 1970-01-01T00:00:05 | host2 |\
            \n| 4.0        | 4.0        | 1970-01-01T00:00:10 | host2 |\
            \n| 5.0        | 6.6        | 1970-01-01T00:00:15 | host2 |\
            \n| 5.0        | 5.0        | 1970-01-01T00:00:20 | host2 |\
            \n+------------+------------+---------------------+-------+",
        );
        do_range_select_test(
            10_000,
            5_000,
            5_000,
            Some(Fill::Const(ScalarValue::Float64(Some(6.6)))),
            true,
            false,
            expected,
        )
        .await;
    }

    #[tokio::test]
    async fn range_fill_gap() {
        let expected = String::from(
            "+------------+------------+---------------------+-------+\
            \n| MIN(value) | MAX(value) | timestamp           | host  |\
            \n+------------+------------+---------------------+-------+\
            \n| 0.0        | 0.0        | 1970-01-01T00:00:00 | host1 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:15 | host1 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:00 | host2 |\
            \n| 12.0       | 12.0       | 1970-01-01T00:00:15 | host2 |\
            \n+------------+------------+---------------------+-------+",
        );
        do_range_select_test(5_000, 5_000, 5_000, None, true, true, expected).await;
        let expected = String::from(
            "+------------+------------+---------------------+-------+\
            \n| MIN(value) | MAX(value) | timestamp           | host  |\
            \n+------------+------------+---------------------+-------+\
            \n| 0.0        | 0.0        | 1970-01-01T00:00:00 | host1 |\
            \n|            |            | 1970-01-01T00:00:05 | host1 |\
            \n|            |            | 1970-01-01T00:00:10 | host1 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:15 | host1 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:00 | host2 |\
            \n|            |            | 1970-01-01T00:00:05 | host2 |\
            \n|            |            | 1970-01-01T00:00:10 | host2 |\
            \n| 12.0       | 12.0       | 1970-01-01T00:00:15 | host2 |\
            \n+------------+------------+---------------------+-------+",
        );
        do_range_select_test(5_000, 5_000, 5_000, Some(Fill::Null), true, true, expected).await;
        let expected = String::from(
            "+------------+------------+---------------------+-------+\
            \n| MIN(value) | MAX(value) | timestamp           | host  |\
            \n+------------+------------+---------------------+-------+\
            \n| 0.0        | 0.0        | 1970-01-01T00:00:00 | host1 |\
            \n| 0.0        | 0.0        | 1970-01-01T00:00:05 | host1 |\
            \n| 0.0        | 0.0        | 1970-01-01T00:00:10 | host1 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:15 | host1 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:00 | host2 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:05 | host2 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:10 | host2 |\
            \n| 12.0       | 12.0       | 1970-01-01T00:00:15 | host2 |\
            \n+------------+------------+---------------------+-------+",
        );
        do_range_select_test(5_000, 5_000, 5_000, Some(Fill::Prev), true, true, expected).await;
        let expected = String::from(
            "+------------+------------+---------------------+-------+\
            \n| MIN(value) | MAX(value) | timestamp           | host  |\
            \n+------------+------------+---------------------+-------+\
            \n| 0.0        | 0.0        | 1970-01-01T00:00:00 | host1 |\
            \n| 2.0        | 2.0        | 1970-01-01T00:00:05 | host1 |\
            \n| 4.0        | 4.0        | 1970-01-01T00:00:10 | host1 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:15 | host1 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:00 | host2 |\
            \n| 8.0        | 8.0        | 1970-01-01T00:00:05 | host2 |\
            \n| 10.0       | 10.0       | 1970-01-01T00:00:10 | host2 |\
            \n| 12.0       | 12.0       | 1970-01-01T00:00:15 | host2 |\
            \n+------------+------------+---------------------+-------+",
        );
        do_range_select_test(
            5_000,
            5_000,
            5_000,
            Some(Fill::Linear),
            true,
            true,
            expected,
        )
        .await;
        let expected = String::from(
            "+------------+------------+---------------------+-------+\
            \n| MIN(value) | MAX(value) | timestamp           | host  |\
            \n+------------+------------+---------------------+-------+\
            \n| 0.0        | 0.0        | 1970-01-01T00:00:00 | host1 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:05 | host1 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:10 | host1 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:15 | host1 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:00 | host2 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:05 | host2 |\
            \n| 6.0        | 6.0        | 1970-01-01T00:00:10 | host2 |\
            \n| 12.0       | 12.0       | 1970-01-01T00:00:15 | host2 |\
            \n+------------+------------+---------------------+-------+",
        );
        do_range_select_test(
            5_000,
            5_000,
            5_000,
            Some(Fill::Const(ScalarValue::Float64(Some(6.0)))),
            true,
            true,
            expected,
        )
        .await;
    }

    #[test]
    fn range_select_apply_expressions_visits_owned_roots() {
        let input = Arc::new(prepare_test_data(true, false));
        let input_schema = input.schema().clone();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "FIRST_VALUE(value)",
            DataType::Float64,
            true,
        )]));
        let range_select = RangeSelectExec {
            input,
            range_exec: vec![RangeFnExec {
                expr: Arc::new(
                    AggregateExprBuilder::new(
                        first_last::first_value_udaf(),
                        vec![Arc::new(Column::new("value", 1))],
                    )
                    .schema(input_schema)
                    .order_by(vec![PhysicalSortExpr {
                        expr: Arc::new(Column::new(TIME_INDEX_COLUMN, 0)),
                        options: SortOptions::default(),
                    }])
                    .alias("FIRST_VALUE(value)")
                    .build()
                    .unwrap(),
                ),
                range: 10_000,
                fill: None,
                need_cast: None,
            }],
            align: 5_000,
            align_to: 0,
            time_index: TIME_INDEX_COLUMN.to_string(),
            by: vec![Arc::new(Column::new("host", 2))],
            schema: schema.clone(),
            by_schema: Arc::new(Schema::empty()),
            metric: ExecutionPlanMetricsSet::new(),
            schema_project: None,
            schema_before_project: schema.clone(),
            cache: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        };
        assert_eq!(range_select.range_exec[0].expr.order_bys().len(), 1);

        let mut visited = Vec::new();
        assert_eq!(
            range_select
                .apply_expressions(&mut |expr| {
                    visited.push(expr.to_string());
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap(),
            TreeNodeRecursion::Continue
        );
        assert_eq!(visited, ["value@1", "timestamp@0", "host@2"]);

        let mut stopped = Vec::new();
        assert_eq!(
            range_select
                .apply_expressions(&mut |expr| {
                    stopped.push(expr.to_string());
                    Ok(TreeNodeRecursion::Stop)
                })
                .unwrap(),
            TreeNodeRecursion::Stop
        );
        assert_eq!(stopped, ["value@1"]);

        assert_eq!(
            range_select
                .apply_expressions(&mut |_| {
                    Err(DataFusionError::Execution("apply failure".into()))
                })
                .unwrap_err()
                .to_string(),
            "Execution error: apply failure"
        );
    }

    #[tokio::test]
    async fn range_select_respects_session_batch_size() {
        let result =
            collect_range_select_test(10_000, 5_000, 5_000, Some(Fill::Null), true, false, 3).await;

        let row_counts = result
            .iter()
            .map(|batch| batch.num_rows())
            .collect::<Vec<_>>();
        assert_eq!(vec![3, 3, 3, 3], row_counts);
    }

    #[tokio::test]
    async fn range_select_skips_empty_output_batch() {
        let memory_exec = Arc::new(prepare_empty_test_data(true));
        let schema = Arc::new(Schema::new(vec![
            Field::new("MIN(value)", DataType::Float64, true),
            Field::new("MAX(value)", DataType::Float64, true),
            Field::new(TIME_INDEX_COLUMN, TimestampMillisecondType::DATA_TYPE, true),
            Field::new("host", DataType::Utf8, true),
        ]));
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let input_schema = memory_exec.schema().clone();
        let range_select_exec = Arc::new(RangeSelectExec {
            input: memory_exec,
            range_exec: vec![
                RangeFnExec {
                    expr: Arc::new(
                        AggregateExprBuilder::new(
                            min_max::min_udaf(),
                            vec![Arc::new(Column::new("value", 1))],
                        )
                        .schema(input_schema.clone())
                        .alias("MIN(value)")
                        .build()
                        .unwrap(),
                    ),
                    range: 10_000,
                    fill: Some(Fill::Null),
                    need_cast: None,
                },
                RangeFnExec {
                    expr: Arc::new(
                        AggregateExprBuilder::new(
                            min_max::max_udaf(),
                            vec![Arc::new(Column::new("value", 1))],
                        )
                        .schema(input_schema)
                        .alias("MAX(value)")
                        .build()
                        .unwrap(),
                    ),
                    range: 5_000,
                    fill: Some(Fill::Null),
                    need_cast: None,
                },
            ],
            align: 5_000,
            align_to: 0,
            by: vec![Arc::new(Column::new("host", 2))],
            time_index: TIME_INDEX_COLUMN.to_string(),
            schema: schema.clone(),
            schema_before_project: schema.clone(),
            schema_project: None,
            by_schema: Arc::new(Schema::new(vec![Field::new("host", DataType::Utf8, true)])),
            metric: ExecutionPlanMetricsSet::new(),
            cache,
        });
        let session_context = SessionContext::new();
        let result =
            datafusion::physical_plan::collect(range_select_exec, session_context.task_ctx())
                .await
                .unwrap();

        assert!(result.is_empty());
    }

    #[test]
    fn fill_test() {
        assert!(Fill::try_from_str("", &DataType::UInt8).unwrap().is_none());
        assert!(Fill::try_from_str("Linear", &DataType::UInt8).unwrap() == Some(Fill::Linear));
        assert_eq!(
            Fill::try_from_str("Linear", &DataType::Boolean)
                .unwrap_err()
                .to_string(),
            "Error during planning: Use FILL LINEAR on Non-numeric DataType Boolean"
        );
        assert_eq!(
            Fill::try_from_str("WHAT", &DataType::UInt8)
                .unwrap_err()
                .to_string(),
            "Error during planning: WHAT is not a valid fill option, fail to convert to a const value. { Arrow error: Cast error: Cannot cast string 'WHAT' to value of UInt8 type }"
        );
        assert_eq!(
            Fill::try_from_str("8.0", &DataType::UInt8)
                .unwrap_err()
                .to_string(),
            "Error during planning: 8.0 is not a valid fill option, fail to convert to a const value. { Arrow error: Cast error: Cannot cast string '8.0' to value of UInt8 type }"
        );
        assert!(
            Fill::try_from_str("8", &DataType::UInt8).unwrap()
                == Some(Fill::Const(ScalarValue::UInt8(Some(8))))
        );
        let mut test1 = vec![
            ScalarValue::UInt8(Some(8)),
            ScalarValue::UInt8(None),
            ScalarValue::UInt8(Some(9)),
        ];
        Fill::Null.apply_fill_strategy(&[], &mut test1).unwrap();
        assert_eq!(test1[1], ScalarValue::UInt8(None));
        Fill::Prev.apply_fill_strategy(&[], &mut test1).unwrap();
        assert_eq!(test1[1], ScalarValue::UInt8(Some(8)));
        test1[1] = ScalarValue::UInt8(None);
        Fill::Const(ScalarValue::UInt8(Some(10)))
            .apply_fill_strategy(&[], &mut test1)
            .unwrap();
        assert_eq!(test1[1], ScalarValue::UInt8(Some(10)));
    }

    #[test]
    fn test_fill_linear() {
        let ts = vec![1, 2, 3, 4, 5];
        let mut test = vec![
            ScalarValue::Float32(Some(1.0)),
            ScalarValue::Float32(None),
            ScalarValue::Float32(Some(3.0)),
            ScalarValue::Float32(None),
            ScalarValue::Float32(Some(5.0)),
        ];
        Fill::Linear.apply_fill_strategy(&ts, &mut test).unwrap();
        let mut test1 = vec![
            ScalarValue::Float32(None),
            ScalarValue::Float32(Some(2.0)),
            ScalarValue::Float32(None),
            ScalarValue::Float32(Some(4.0)),
            ScalarValue::Float32(None),
        ];
        Fill::Linear.apply_fill_strategy(&ts, &mut test1).unwrap();
        assert_eq!(test, test1);
        // test linear interpolation on irregularly spaced ts/data
        let ts = vec![
            1,   // None
            3,   // 1.0
            8,   // 11.0
            30,  // None
            88,  // 10.0
            108, // 5.0
            128, // None
        ];
        let mut test = vec![
            ScalarValue::Float64(None),
            ScalarValue::Float64(Some(1.0)),
            ScalarValue::Float64(Some(11.0)),
            ScalarValue::Float64(None),
            ScalarValue::Float64(Some(10.0)),
            ScalarValue::Float64(Some(5.0)),
            ScalarValue::Float64(None),
        ];
        Fill::Linear.apply_fill_strategy(&ts, &mut test).unwrap();
        let data: Vec<_> = test
            .into_iter()
            .map(|x| {
                let ScalarValue::Float64(Some(f)) = x else {
                    unreachable!()
                };
                f
            })
            .collect();
        assert_eq!(data, vec![-3.0, 1.0, 11.0, 10.725, 10.0, 5.0, 0.0]);
        // test corner case
        let ts = vec![1];
        let test = vec![ScalarValue::Float32(None)];
        let mut test1 = test.clone();
        Fill::Linear.apply_fill_strategy(&ts, &mut test1).unwrap();
        assert_eq!(test, test1);
    }
}
