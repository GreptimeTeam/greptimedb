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

use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, StringArray,
    TimestampMillisecondArray, UInt64Array,
};
use arrow::record_batch::RecordBatch;
use arrow_schema::SchemaRef;
use common_telemetry::init_default_ut_logging;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::DefaultTableSource;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::functions_aggregate::approx_percentile_cont::approx_percentile_cont_udaf;
use datafusion::functions_aggregate::array_agg::array_agg_udaf;
use datafusion::functions_aggregate::average::avg_udaf;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::nth_value::nth_value_udaf;
use datafusion::functions_aggregate::percentile_cont::percentile_cont_udaf;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::optimizer::AnalyzerRule;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercion;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use datafusion::prelude::SessionContext;
use datafusion_common::arrow::array::AsArray;
use datafusion_common::arrow::datatypes::{Float64Type, UInt64Type};
use datafusion_common::{Column, Result, TableReference};
use datafusion_expr::expr::{AggregateFunction, NullTreatment};
use datafusion_expr::function::AccumulatorArgs;
use datafusion_expr::{
    Aggregate, AggregateUDFImpl, ColumnarValue, Expr, LogicalPlan, ScalarFunctionArgs, SortExpr,
    TableScanBuilder, TypeSignature, lit,
};
use datafusion_physical_expr::aggregate::AggregateExprBuilder;
use datafusion_physical_expr::expressions::{Column as PhysicalColumn, col, lit as physical_lit};
use datafusion_physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use futures::{Stream, StreamExt as _};
use hyperloglogplus::HyperLogLog;
use pretty_assertions::assert_eq;
use uddsketch::UddSketchRef;

use super::*;
use crate::aggrs::approximate::hll::{HllState, HllStateType};
use crate::aggrs::approximate::uddsketch::UddSketchState;
use crate::aggrs::approximate::welford::{WelfordAccumulator, WelfordState};
use crate::aggrs::count_hash::CountHash;
use crate::function::Function as _;
use crate::function_registry::FUNCTION_REGISTRY;
use crate::scalars::hll_count::HllCalcFunction;
use crate::scalars::uddsketch_calc::UddSketchCalcFunction;

#[derive(Debug)]
pub struct MockInputExec {
    input: Vec<RecordBatch>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl MockInputExec {
    pub fn new(input: Vec<RecordBatch>, schema: SchemaRef) -> Self {
        Self {
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema.clone()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            input,
            schema,
        }
    }
}

impl DisplayAs for MockInputExec {
    fn fmt_as(&self, _t: DisplayFormatType, _f: &mut std::fmt::Formatter) -> std::fmt::Result {
        unimplemented!()
    }
}

impl ExecutionPlan for MockInputExec {
    fn name(&self) -> &str {
        "MockInputExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let stream = MockStream {
            stream: self.input.clone(),
            schema: self.schema.clone(),
            idx: 0,
        };
        Ok(Box::pin(stream))
    }
}

struct MockStream {
    stream: Vec<RecordBatch>,
    schema: SchemaRef,
    idx: usize,
}

impl Stream for MockStream {
    type Item = datafusion_common::Result<RecordBatch>;
    fn poll_next(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<datafusion_common::Result<RecordBatch>>> {
        if self.idx < self.stream.len() {
            let ret = self.stream[self.idx].clone();
            self.idx += 1;
            Poll::Ready(Some(Ok(ret)))
        } else {
            Poll::Ready(None)
        }
    }
}

impl RecordBatchStream for MockStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[derive(Debug)]
struct DummyTableProvider {
    schema: Arc<arrow_schema::Schema>,
    record_batch: Mutex<Option<RecordBatch>>,
}

impl DummyTableProvider {
    #[allow(unused)]
    pub fn new(schema: Arc<arrow_schema::Schema>, record_batch: Option<RecordBatch>) -> Self {
        Self {
            schema,
            record_batch: Mutex::new(record_batch),
        }
    }

    pub fn with_ts(record_batch: Option<RecordBatch>) -> Self {
        Self {
            schema: Arc::new(arrow_schema::Schema::new(vec![
                Field::new("number", DataType::Int64, true),
                Field::new(
                    "ts",
                    DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                    false,
                ),
            ])),
            record_batch: Mutex::new(record_batch),
        }
    }
}

impl Default for DummyTableProvider {
    fn default() -> Self {
        Self {
            schema: Arc::new(arrow_schema::Schema::new(vec![Field::new(
                "number",
                DataType::Int64,
                true,
            )])),
            record_batch: Mutex::new(None),
        }
    }
}

#[async_trait::async_trait]
impl TableProvider for DummyTableProvider {
    fn schema(&self) -> Arc<arrow_schema::Schema> {
        self.schema.clone()
    }

    fn table_type(&self) -> datafusion_expr::TableType {
        datafusion_expr::TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        _projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let input: Vec<RecordBatch> = self
            .record_batch
            .lock()
            .unwrap()
            .clone()
            .map(|r| vec![r])
            .unwrap_or_default();
        Ok(Arc::new(MockInputExec::new(input, self.schema.clone())))
    }
}

fn dummy_table_scan() -> LogicalPlan {
    let table_provider = Arc::new(DummyTableProvider::default());
    let table_source = DefaultTableSource::new(table_provider);
    LogicalPlan::TableScan(
        TableScanBuilder::new(TableReference::bare("Number"), Arc::new(table_source))
            .with_projection(None)
            .with_filters(vec![])
            .with_fetch(None)
            .build()
            .unwrap(),
    )
}

fn dummy_table_scan_with_ts() -> LogicalPlan {
    let table_provider = Arc::new(DummyTableProvider::with_ts(None));
    let table_source = DefaultTableSource::new(table_provider);
    LogicalPlan::TableScan(
        TableScanBuilder::new(TableReference::bare("Number"), Arc::new(table_source))
            .with_projection(None)
            .with_filters(vec![])
            .with_fetch(None)
            .build()
            .unwrap(),
    )
}

fn percentile_table_scan(schema: SchemaRef, batch: Option<RecordBatch>) -> LogicalPlan {
    let table_provider = Arc::new(DummyTableProvider::new(schema, batch));
    let table_source = DefaultTableSource::new(table_provider);
    LogicalPlan::TableScan(
        TableScanBuilder::new(TableReference::bare("TestTable"), Arc::new(table_source))
            .with_projection(None)
            .with_filters(vec![])
            .with_fetch(None)
            .build()
            .unwrap(),
    )
}

fn percentile_cont_agg(
    value: Expr,
    percentile: Expr,
    distinct: bool,
    filter: Option<Box<Expr>>,
    order_by: Vec<SortExpr>,
) -> Expr {
    Expr::AggregateFunction(AggregateFunction::new_udf(
        percentile_cont_udaf(),
        vec![value, percentile],
        distinct,
        filter,
        order_by,
        None,
    ))
}

fn split_percentile_cont_plan(schema: SchemaRef, aggr_exprs: Vec<Expr>) -> StepAggrPlan {
    let scan = percentile_table_scan(schema, None);
    let aggr = Aggregate::try_new(Arc::new(scan), vec![], aggr_exprs).unwrap();
    StateMergeHelper::split_aggr_node(aggr).unwrap()
}

fn create_avg_state_groups_accumulator() -> Box<dyn GroupsAccumulator> {
    let state_wrapper = StateWrapper::new((*avg_udaf()).clone()).unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
        "number",
        DataType::Float64,
        true,
    )]));
    let expr = col("number", &schema).unwrap();
    let expr_field = expr.return_field(&schema).unwrap();
    let return_field = Arc::new(Field::new(
        "__avg_state(number)",
        state_wrapper.return_type(&[DataType::Float64]).unwrap(),
        true,
    ));
    let exprs = [expr];
    let expr_fields = [expr_field];
    let acc_args = AccumulatorArgs {
        return_field,
        schema: &schema,
        ignore_nulls: false,
        order_bys: &[],
        is_reversed: false,
        name: "__avg_state(number)",
        is_distinct: false,
        exprs: &exprs,
        expr_fields: &expr_fields,
    };

    assert!(state_wrapper.groups_accumulator_supported(acc_args.clone()));
    state_wrapper.create_groups_accumulator(acc_args).unwrap()
}

#[tokio::test]
async fn test_sum_udaf() {
    let ctx = SessionContext::new();

    let sum = datafusion::functions_aggregate::sum::sum_udaf();
    let sum = (*sum).clone();
    let original_aggr = Aggregate::try_new(
        Arc::new(dummy_table_scan()),
        vec![],
        vec![Expr::AggregateFunction(AggregateFunction::new_udf(
            Arc::new(sum.clone()),
            vec![Expr::Column(Column::new_unqualified("number"))],
            false,
            None,
            vec![],
            None,
        ))],
    )
    .unwrap();
    let res = StateMergeHelper::split_aggr_node(original_aggr).unwrap();

    let expected_lower_plan = LogicalPlan::Aggregate(
        Aggregate::try_new(
            Arc::new(dummy_table_scan()),
            vec![],
            vec![Expr::AggregateFunction(AggregateFunction::new_udf(
                Arc::new(StateWrapper::new(sum.clone()).unwrap().into()),
                vec![Expr::Column(Column::new_unqualified("number"))],
                false,
                None,
                vec![],
                None,
            ))],
        )
        .unwrap(),
    )
    .recompute_schema()
    .unwrap();
    assert_eq!(&res.lower_state, &expected_lower_plan);

    let merge_input_fields = vec![Arc::new(Field::new("number", DataType::Int64, true))];
    let expected_merge_plan = LogicalPlan::Aggregate(
        Aggregate::try_new(
            Arc::new(expected_lower_plan),
            vec![],
            vec![
                Expr::AggregateFunction(AggregateFunction::new_udf(
                    Arc::new(
                        MergeWrapper::new(
                            sum.clone(),
                            Arc::new(
                                AggregateExprBuilder::new(
                                    Arc::new(sum.clone()),
                                    vec![Arc::new(
                                        datafusion::physical_expr::expressions::Column::new(
                                            "number", 0,
                                        ),
                                    )],
                                )
                                .schema(Arc::new(dummy_table_scan().schema().as_arrow().clone()))
                                .alias("sum(number)")
                                .build()
                                .unwrap(),
                            ),
                            merge_input_fields,
                        )
                        .unwrap()
                        .into(),
                    ),
                    vec![Expr::Column(Column::new_unqualified("__sum_state(number)"))],
                    false,
                    None,
                    vec![],
                    None,
                ))
                .alias("sum(number)"),
            ],
        )
        .unwrap(),
    );
    assert_eq!(&res.upper_merge, &expected_merge_plan);

    let phy_aggr_state_plan = DefaultPhysicalPlanner::default()
        .create_physical_plan(&res.lower_state, &ctx.state())
        .await
        .unwrap();
    let aggr_exec = phy_aggr_state_plan.downcast_ref::<AggregateExec>().unwrap();
    let aggr_func_expr = &aggr_exec.aggr_expr()[0];
    let mut state_accum = aggr_func_expr.create_accumulator().unwrap();

    // evaluate the state function
    let input = Int64Array::from(vec![Some(1), Some(2), None, Some(3)]);
    let values = vec![Arc::new(input) as arrow::array::ArrayRef];

    state_accum.update_batch(&values).unwrap();
    let state = state_accum.state().unwrap();
    assert_eq!(state.len(), 1);
    assert_eq!(state[0], ScalarValue::Int64(Some(6)));

    let eval_res = state_accum.evaluate().unwrap();
    assert_eq!(
        eval_res,
        ScalarValue::Struct(Arc::new(
            StructArray::try_new(
                vec![Field::new("sum[sum]", DataType::Int64, true)].into(),
                vec![Arc::new(Int64Array::from(vec![Some(6)]))],
                None,
            )
            .unwrap(),
        ))
    );

    let phy_aggr_merge_plan = DefaultPhysicalPlanner::default()
        .create_physical_plan(&res.upper_merge, &ctx.state())
        .await
        .unwrap();
    let aggr_exec = phy_aggr_merge_plan.downcast_ref::<AggregateExec>().unwrap();
    let aggr_func_expr = &aggr_exec.aggr_expr()[0];
    let mut merge_accum = aggr_func_expr.create_accumulator().unwrap();

    let merge_input =
        vec![Arc::new(Int64Array::from(vec![Some(6), Some(42), None])) as arrow::array::ArrayRef];
    let merge_input_struct_arr = StructArray::try_new(
        vec![Field::new("sum[sum]", DataType::Int64, true)].into(),
        merge_input,
        None,
    )
    .unwrap();

    merge_accum
        .update_batch(&[Arc::new(merge_input_struct_arr)])
        .unwrap();
    let merge_state = merge_accum.state().unwrap();
    assert_eq!(merge_state.len(), 1);
    assert_eq!(merge_state[0], ScalarValue::Int64(Some(48)));

    let merge_eval_res = merge_accum.evaluate().unwrap();
    assert_eq!(merge_eval_res, ScalarValue::Int64(Some(48)));
}

#[tokio::test]
async fn test_avg_udaf() {
    let ctx = SessionContext::new();

    let avg = datafusion::functions_aggregate::average::avg_udaf();
    let avg = (*avg).clone();

    let original_aggr = Aggregate::try_new(
        Arc::new(dummy_table_scan()),
        vec![],
        vec![Expr::AggregateFunction(AggregateFunction::new_udf(
            Arc::new(avg.clone()),
            vec![Expr::Column(Column::new_unqualified("number"))],
            false,
            None,
            vec![],
            None,
        ))],
    )
    .unwrap();
    let res = StateMergeHelper::split_aggr_node(original_aggr).unwrap();

    let state_func: Arc<AggregateUDF> = Arc::new(StateWrapper::new(avg.clone()).unwrap().into());
    let expected_aggr_state_plan = LogicalPlan::Aggregate(
        Aggregate::try_new(
            Arc::new(dummy_table_scan()),
            vec![],
            vec![Expr::AggregateFunction(AggregateFunction::new_udf(
                state_func,
                vec![Expr::Column(Column::new_unqualified("number"))],
                false,
                None,
                vec![],
                None,
            ))],
        )
        .unwrap(),
    );
    // type coerced so avg aggr function can function correctly
    let coerced_aggr_state_plan = TypeCoercion::new()
        .analyze(expected_aggr_state_plan.clone(), &Default::default())
        .unwrap();
    assert_eq!(&res.lower_state, &coerced_aggr_state_plan);
    assert_eq!(
        res.lower_state.schema().as_arrow(),
        &arrow_schema::Schema::new(vec![Field::new(
            "__avg_state(number)",
            DataType::Struct(
                vec![
                    Field::new("avg[count]", DataType::UInt64, true),
                    Field::new("avg[sum]", DataType::Float64, true)
                ]
                .into()
            ),
            true,
        )])
    );

    let merge_input_fields = vec![Arc::new(Field::new("number", DataType::Float64, true))];
    let expected_merge_fn = MergeWrapper::new(
        avg.clone(),
        Arc::new(
            AggregateExprBuilder::new(
                Arc::new(avg.clone()),
                vec![Arc::new(
                    datafusion::physical_expr::expressions::Column::new("number", 0),
                )],
            )
            .schema(Arc::new(dummy_table_scan().schema().as_arrow().clone()))
            .alias("avg(number)")
            .build()
            .unwrap(),
        ),
        // coerced to float64
        merge_input_fields,
    )
    .unwrap();

    let expected_merge_plan = LogicalPlan::Aggregate(
        Aggregate::try_new(
            Arc::new(coerced_aggr_state_plan.clone()),
            vec![],
            vec![
                Expr::AggregateFunction(AggregateFunction::new_udf(
                    Arc::new(expected_merge_fn.into()),
                    vec![Expr::Column(Column::new_unqualified("__avg_state(number)"))],
                    false,
                    None,
                    vec![],
                    None,
                ))
                .alias("avg(number)"),
            ],
        )
        .unwrap(),
    );
    assert_eq!(&res.upper_merge, &expected_merge_plan);

    let phy_aggr_state_plan = DefaultPhysicalPlanner::default()
        .create_physical_plan(&coerced_aggr_state_plan, &ctx.state())
        .await
        .unwrap();
    let aggr_exec = phy_aggr_state_plan.downcast_ref::<AggregateExec>().unwrap();
    let aggr_func_expr = &aggr_exec.aggr_expr()[0];
    let mut state_accum = aggr_func_expr.create_accumulator().unwrap();

    // evaluate the state function
    let input = Float64Array::from(vec![Some(1.), Some(2.), None, Some(3.)]);
    let values = vec![Arc::new(input) as arrow::array::ArrayRef];

    state_accum.update_batch(&values).unwrap();
    let state = state_accum.state().unwrap();
    assert_eq!(state.len(), 2);
    assert_eq!(state[0], ScalarValue::UInt64(Some(3)));
    assert_eq!(state[1], ScalarValue::Float64(Some(6.)));

    let eval_res = state_accum.evaluate().unwrap();
    let expected = Arc::new(
        StructArray::try_new(
            vec![
                Field::new("avg[count]", DataType::UInt64, true),
                Field::new("avg[sum]", DataType::Float64, true),
            ]
            .into(),
            vec![
                Arc::new(UInt64Array::from(vec![Some(3)])),
                Arc::new(Float64Array::from(vec![Some(6.)])),
            ],
            None,
        )
        .unwrap(),
    );
    assert_eq!(eval_res, ScalarValue::Struct(expected));

    let phy_aggr_merge_plan = DefaultPhysicalPlanner::default()
        .create_physical_plan(&res.upper_merge, &ctx.state())
        .await
        .unwrap();
    let aggr_exec = phy_aggr_merge_plan.downcast_ref::<AggregateExec>().unwrap();
    let aggr_func_expr = &aggr_exec.aggr_expr()[0];

    let mut merge_accum = aggr_func_expr.create_accumulator().unwrap();

    let merge_input = vec![
        Arc::new(UInt64Array::from(vec![Some(3), Some(42), None])) as arrow::array::ArrayRef,
        Arc::new(Float64Array::from(vec![Some(48.), Some(84.), None])),
    ];
    let merge_input_struct_arr = StructArray::try_new(
        vec![
            Field::new("avg[count]", DataType::UInt64, true),
            Field::new("avg[sum]", DataType::Float64, true),
        ]
        .into(),
        merge_input,
        None,
    )
    .unwrap();

    merge_accum
        .update_batch(&[Arc::new(merge_input_struct_arr)])
        .unwrap();
    let merge_state = merge_accum.state().unwrap();
    assert_eq!(merge_state.len(), 2);
    assert_eq!(merge_state[0], ScalarValue::UInt64(Some(45)));
    assert_eq!(merge_state[1], ScalarValue::Float64(Some(132.)));

    let merge_eval_res = merge_accum.evaluate().unwrap();
    // the merge function returns the average, which is 132 / 45
    assert_eq!(merge_eval_res, ScalarValue::Float64(Some(132. / 45_f64)));
}

#[tokio::test]
async fn test_last_value_order_by_udaf() {
    init_default_ut_logging();
    let ctx = SessionContext::new();

    let last_value = datafusion::functions_aggregate::first_last::last_value_udaf();
    let last_value = (*last_value).clone();

    let original_aggr = Aggregate::try_new(
        Arc::new(dummy_table_scan_with_ts()),
        vec![],
        vec![Expr::AggregateFunction(AggregateFunction::new_udf(
            Arc::new(last_value.clone()),
            vec![Expr::Column(Column::new_unqualified("ts"))],
            false,
            None,
            vec![datafusion_expr::expr::Sort::new(
                Expr::Column(Column::new_unqualified("ts")),
                true,
                true,
            )],
            None,
        ))],
    )
    .unwrap();
    let res = StateMergeHelper::split_aggr_node(original_aggr).unwrap();

    let state_func: Arc<AggregateUDF> =
        Arc::new(StateWrapper::new(last_value.clone()).unwrap().into());

    let expected_aggr_state_plan = LogicalPlan::Aggregate(
        Aggregate::try_new(
            Arc::new(dummy_table_scan_with_ts()),
            vec![],
            vec![Expr::AggregateFunction(AggregateFunction::new_udf(
                state_func,
                vec![Expr::Column(Column::new_unqualified("ts"))],
                false,
                None,
                vec![datafusion_expr::expr::Sort::new(
                    Expr::Column(Column::new_unqualified("ts")),
                    true,
                    true,
                )],
                None,
            ))],
        )
        .unwrap(),
    );
    // fix the ordering & distinct info of the state udaf, as they are not set in the wrapper.
    let fixed_aggr_state_plan = FixStateUdafOrderingAnalyzer {}
        .analyze(expected_aggr_state_plan.clone(), &Default::default())
        .unwrap();

    assert_eq!(&res.lower_state, &fixed_aggr_state_plan);

    // schema is the state fields of the last_value udaf
    assert_eq!(
        res.lower_state.schema().as_arrow(),
        &arrow_schema::Schema::new(vec![Field::new(
            "__last_value_state(ts) ORDER BY [ts ASC NULLS FIRST]",
            DataType::Struct(
                vec![
                    Field::new(
                        "last_value[last_value]",
                        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                        true
                    ),
                    Field::new(
                        "ts",
                        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                        true
                    ), // ordering field is added to state fields too
                    Field::new("last_value[last_value_is_set]", DataType::Boolean, true)
                ]
                .into()
            ),
            true,
        )])
    );

    let phy_aggr_state_plan = DefaultPhysicalPlanner::default()
        .create_physical_plan(&fixed_aggr_state_plan, &ctx.state())
        .await
        .unwrap();
    let aggr_exec = phy_aggr_state_plan.downcast_ref::<AggregateExec>().unwrap();
    let aggr_func_expr = &aggr_exec.aggr_expr()[0];

    let merge_input_fields = vec![Arc::new(Field::new(
        "ts",
        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
        false,
    ))];
    let expected_merge_fn = MergeWrapper::new(
        last_value.clone(),
        aggr_func_expr.clone(),
        merge_input_fields,
    )
    .unwrap();

    let expected_merge_plan = LogicalPlan::Aggregate(
        Aggregate::try_new(
            Arc::new(fixed_aggr_state_plan.clone()),
            vec![],
            vec![
                Expr::AggregateFunction(AggregateFunction::new_udf(
                    Arc::new(expected_merge_fn.into()),
                    vec![Expr::Column(Column::new_unqualified(
                        "__last_value_state(ts) ORDER BY [ts ASC NULLS FIRST]",
                    ))],
                    false,
                    None,
                    vec![],
                    None,
                ))
                .alias("last_value(ts) ORDER BY [ts ASC NULLS FIRST]"),
            ],
        )
        .unwrap(),
    );
    assert_eq!(&res.upper_merge, &expected_merge_plan);

    let mut state_accum = aggr_func_expr.create_accumulator().unwrap();

    // evaluate the state function
    let input = Arc::new(TimestampMillisecondArray::from(vec![
        Some(1),
        Some(2),
        None,
        Some(3),
    ])) as arrow::array::ArrayRef;
    // notice since sorting exist, the input must have two columns, one for the value, one for the ordering
    let values = vec![input.clone(), input];

    state_accum.update_batch(&values).unwrap();

    let state = state_accum.state().unwrap();

    assert_eq!(state.len(), 3);
    assert_eq!(state[0], ScalarValue::TimestampMillisecond(Some(3), None));
    assert_eq!(state[1], ScalarValue::TimestampMillisecond(Some(3), None));
    assert_eq!(state[2], ScalarValue::Boolean(Some(true)));

    let eval_res = state_accum.evaluate().unwrap();
    let expected = Arc::new(
        StructArray::try_new(
            vec![
                Field::new(
                    "last_value[last_value]",
                    DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                    true,
                ),
                Field::new(
                    "ts",
                    DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                    true,
                ),
                Field::new("last_value[last_value_is_set]", DataType::Boolean, true),
            ]
            .into(),
            vec![
                Arc::new(TimestampMillisecondArray::from(vec![Some(3)])),
                Arc::new(TimestampMillisecondArray::from(vec![Some(3)])),
                Arc::new(BooleanArray::from(vec![Some(true)])),
            ],
            None,
        )
        .unwrap(),
    );
    assert_eq!(eval_res, ScalarValue::Struct(expected));

    let phy_aggr_merge_plan = DefaultPhysicalPlanner::default()
        .create_physical_plan(&res.upper_merge, &ctx.state())
        .await
        .unwrap();
    let aggr_exec = phy_aggr_merge_plan.downcast_ref::<AggregateExec>().unwrap();
    let aggr_func_expr = &aggr_exec.aggr_expr()[0];

    let mut merge_accum = aggr_func_expr.create_accumulator().unwrap();

    let merge_input = vec![
        Arc::new(Int64Array::from(vec![Some(3), Some(4)])) as arrow::array::ArrayRef,
        Arc::new(Int64Array::from(vec![Some(3), Some(4)])),
        Arc::new(BooleanArray::from(vec![Some(true), Some(true)])),
    ];
    let merge_input_struct_arr = StructArray::try_new(
        vec![
            Field::new("last_value[last_value]", DataType::Int64, true),
            Field::new("number", DataType::Int64, true),
            Field::new("is_set", DataType::Boolean, true),
        ]
        .into(),
        merge_input,
        None,
    )
    .unwrap();

    merge_accum
        .update_batch(&[Arc::new(merge_input_struct_arr)])
        .unwrap();
    let merge_state = merge_accum.state().unwrap();
    assert_eq!(merge_state.len(), 3);
    assert_eq!(merge_state[0], ScalarValue::Int64(Some(4)));
    assert_eq!(merge_state[1], ScalarValue::Int64(Some(4)));
    assert_eq!(merge_state[2], ScalarValue::Boolean(Some(true)));

    let merge_eval_res = merge_accum.evaluate().unwrap();
    // the merge function returns the last value, which is 4
    assert_eq!(merge_eval_res, ScalarValue::Int64(Some(4)));
}

#[test]
fn test_avg_state_groups_accumulator_evaluate() {
    let mut state_accum = create_avg_state_groups_accumulator();
    let values = vec![Arc::new(Float64Array::from(vec![
        Some(1.0),
        Some(2.0),
        None,
        Some(3.0),
        Some(4.0),
        Some(5.0),
    ])) as ArrayRef];
    let group_indices = vec![0, 1, 0, 0, 1, 2];

    state_accum
        .update_batch(&values, &group_indices, None, 3)
        .unwrap();

    let result = state_accum.evaluate(EmitTo::All).unwrap();
    let result = result.as_any().downcast_ref::<StructArray>().unwrap();

    assert_eq!(
        result
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap(),
        &UInt64Array::from(vec![2, 2, 1])
    );
    assert_eq!(
        result
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap(),
        &Float64Array::from(vec![4.0, 6.0, 5.0])
    );
}

#[test]
fn test_avg_state_groups_accumulator_state_merge_evaluate() {
    let mut source_accum = create_avg_state_groups_accumulator();
    let source_values = vec![Arc::new(Float64Array::from(vec![
        Some(1.0),
        Some(2.0),
        None,
        Some(3.0),
        Some(4.0),
        Some(5.0),
    ])) as ArrayRef];
    let source_group_indices = vec![0, 1, 0, 0, 1, 2];

    source_accum
        .update_batch(&source_values, &source_group_indices, None, 3)
        .unwrap();
    let source_state = source_accum.state(EmitTo::All).unwrap();

    let mut merged_accum = create_avg_state_groups_accumulator();
    let merged_values =
        vec![Arc::new(Float64Array::from(vec![Some(10.0), Some(20.0), Some(30.0)])) as ArrayRef];
    let merged_group_indices = vec![0, 1, 2];

    merged_accum
        .update_batch(&merged_values, &merged_group_indices, None, 3)
        .unwrap();
    merged_accum
        .merge_batch(&source_state, &[1, 2, 0], 3)
        .unwrap();

    let result = merged_accum.evaluate(EmitTo::All).unwrap();
    let result = result.as_any().downcast_ref::<StructArray>().unwrap();

    assert_eq!(
        result
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap(),
        &UInt64Array::from(vec![2, 3, 3])
    );
    assert_eq!(
        result
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap(),
        &Float64Array::from(vec![15.0, 24.0, 36.0])
    );
}

#[test]
fn test_registered_hll_delta_merge_semantics() {
    let hll = FUNCTION_REGISTRY
        .get_aggr_func(&aggr_delta_merge_func_name("hll"))
        .expect("global approximate functions register hll delta merge");
    assert_eq!(hll.name(), "__hll_delta_merge");
    assert_eq!(
        hll.signature().type_signature,
        TypeSignature::Exact(vec![DataType::Binary, DataType::Binary])
    );

    let schema = Arc::new(arrow_schema::Schema::new(vec![
        Field::new("delta", DataType::Binary, true),
        Field::new("persisted", DataType::Binary, true),
    ]));
    let expr = AggregateExprBuilder::new(
        Arc::new(hll),
        vec![
            Arc::new(PhysicalColumn::new("delta", 0)),
            Arc::new(PhysicalColumn::new("persisted", 1)),
        ],
    )
    .schema(schema)
    .alias("hll_delta_merge")
    .build()
    .unwrap();
    let mut accum = expr.create_accumulator().unwrap();

    let mut delta = HllState::new();
    delta
        .update_batch(&[Arc::new(StringArray::from(vec![Some("delta")]))])
        .unwrap();
    let mut persisted = HllState::new();
    persisted
        .update_batch(&[Arc::new(StringArray::from(vec![Some("persisted")]))])
        .unwrap();
    let ScalarValue::Binary(Some(delta)) = delta.evaluate().unwrap() else {
        panic!("HLL state must be binary");
    };
    let ScalarValue::Binary(Some(persisted)) = persisted.evaluate().unwrap() else {
        panic!("HLL state must be binary");
    };

    accum
        .update_batch(&[
            Arc::new(BinaryArray::from(vec![Some(delta.as_slice())])),
            Arc::new(BinaryArray::from(vec![Some(persisted.as_slice())])),
        ])
        .unwrap();
    let ScalarValue::Binary(Some(merged)) = accum.evaluate().unwrap() else {
        panic!("HLL delta merge state must be binary");
    };
    let mut merged: HllStateType = bincode::deserialize(&merged).unwrap();
    assert_eq!(merged.count().trunc() as u32, 2);
}

#[test]
fn test_registered_welford_delta_merge_semantics() {
    let welford = FUNCTION_REGISTRY
        .get_aggr_func(&aggr_delta_merge_func_name("stddev_pop_state"))
        .expect("global approximate functions register Welford delta merge");
    assert_eq!(welford.name(), "__stddev_pop_state_delta_merge");
    assert_eq!(
        welford.signature().type_signature,
        TypeSignature::Exact(vec![DataType::Binary, DataType::Binary])
    );

    let schema = Arc::new(arrow_schema::Schema::new(vec![
        Field::new("delta", DataType::Binary, true),
        Field::new("persisted", DataType::Binary, true),
    ]));
    let expr = AggregateExprBuilder::new(
        Arc::new(welford),
        vec![
            Arc::new(PhysicalColumn::new("delta", 0)),
            Arc::new(PhysicalColumn::new("persisted", 1)),
        ],
    )
    .schema(schema)
    .alias("stddev_pop_state_delta_merge")
    .build()
    .unwrap();

    fn state(values: &[f64]) -> Vec<u8> {
        let mut accumulator = WelfordAccumulator::default();
        accumulator
            .update_batch(&[Arc::new(Float64Array::from(
                values.iter().copied().map(Some).collect::<Vec<_>>(),
            )) as ArrayRef])
            .unwrap();
        let ScalarValue::Binary(Some(state)) = accumulator.evaluate().unwrap() else {
            panic!("Welford state must be binary");
        };
        state
    }

    let delta = state(&[1.0, 2.0]);
    let persisted = state(&[3.0, 4.0]);
    let expected = state(&[1.0, 2.0, 3.0, 4.0]);

    for (delta, persisted, expected) in [
        (Some(delta.as_slice()), None, state(&[1.0, 2.0])),
        (None, Some(persisted.as_slice()), state(&[3.0, 4.0])),
        (None, None, state(&[])),
        (Some(delta.as_slice()), Some(persisted.as_slice()), expected),
    ] {
        let mut accum = expr.create_accumulator().unwrap();
        accum
            .update_batch(&[
                Arc::new(BinaryArray::from(vec![delta])),
                Arc::new(BinaryArray::from(vec![persisted])),
            ])
            .unwrap();
        let ScalarValue::Binary(Some(merged)) = accum.evaluate().unwrap() else {
            panic!("Welford delta merge state must be binary");
        };
        assert_eq!(
            WelfordState::decode(&merged).unwrap(),
            WelfordState::decode(&expected).unwrap()
        );
    }
}

#[test]
fn test_registered_uddsketch_delta_merge_semantics() {
    let uddsketch = FUNCTION_REGISTRY
        .get_aggr_func(&aggr_delta_merge_func_name("uddsketch_state"))
        .expect("global approximate functions register uddsketch delta merge");
    assert_eq!(uddsketch.name(), "__uddsketch_state_delta_merge");
    assert_eq!(
        uddsketch.signature().type_signature,
        TypeSignature::Exact(vec![
            DataType::Int64,
            DataType::Float64,
            DataType::Binary,
            DataType::Binary,
        ])
    );

    let schema = Arc::new(arrow_schema::Schema::new(vec![
        Field::new("delta", DataType::Binary, true),
        Field::new("persisted", DataType::Binary, true),
    ]));
    let expr = AggregateExprBuilder::new(
        Arc::new(uddsketch),
        vec![
            physical_lit(10_i64),
            physical_lit(0.01_f64),
            Arc::new(PhysicalColumn::new("delta", 0)),
            Arc::new(PhysicalColumn::new("persisted", 1)),
        ],
    )
    .schema(schema)
    .alias("uddsketch_delta_merge")
    .build()
    .unwrap();
    let mut accum = expr.create_accumulator().unwrap();

    let mut delta = UddSketchState::new(10, 0.01).unwrap();
    delta
        .update_batch(&[
            Arc::new(Int64Array::from(vec![10])) as ArrayRef,
            Arc::new(Float64Array::from(vec![0.01])) as ArrayRef,
            Arc::new(Float64Array::from(vec![2.0])) as ArrayRef,
        ])
        .unwrap();
    let mut persisted = UddSketchState::new(10, 0.01).unwrap();
    persisted
        .update_batch(&[
            Arc::new(Int64Array::from(vec![10])) as ArrayRef,
            Arc::new(Float64Array::from(vec![0.01])) as ArrayRef,
            Arc::new(Float64Array::from(vec![1.0])) as ArrayRef,
        ])
        .unwrap();
    let ScalarValue::Binary(Some(delta)) = delta.evaluate().unwrap() else {
        panic!("UDDSketch state must be binary");
    };
    let ScalarValue::Binary(Some(persisted)) = persisted.evaluate().unwrap() else {
        panic!("UDDSketch state must be binary");
    };

    accum
        .update_batch(&[
            Arc::new(Int64Array::from(vec![10])) as ArrayRef,
            Arc::new(Float64Array::from(vec![0.01])) as ArrayRef,
            Arc::new(BinaryArray::from(vec![Some(delta.as_slice())])),
            Arc::new(BinaryArray::from(vec![Some(persisted.as_slice())])),
        ])
        .unwrap();
    let ScalarValue::Binary(Some(merged)) = accum.evaluate().unwrap() else {
        panic!("UDDSketch delta merge state must be binary");
    };
    let merged = UddSketchRef::parse(&merged).unwrap();
    assert_eq!(merged.count(), 2);
    let median = merged.quantile(0.5).unwrap().unwrap();
    assert!((1.0..=2.0).contains(&median));
}

#[tokio::test]
async fn test_udaf_correct_eval_result() {
    struct TestCase {
        func: Arc<AggregateUDF>,
        args: Vec<Expr>,
        input_schema: SchemaRef,
        input: Vec<ArrayRef>,
        expected_output: Option<ScalarValue>,
        // extra check function on the final array result
        expected_fn: Option<ExpectedFn>,
        distinct: bool,
        filter: Option<Box<Expr>>,
        order_by: Vec<SortExpr>,
        null_treatment: Option<NullTreatment>,
    }
    type ExpectedFn = fn(ArrayRef) -> bool;

    let test_cases = vec![
        TestCase {
            func: sum_udaf(),
            input_schema: Arc::new(arrow_schema::Schema::new(vec![Field::new(
                "number",
                DataType::Int64,
                true,
            )])),
            args: vec![Expr::Column(Column::new_unqualified("number"))],
            input: vec![Arc::new(Int64Array::from(vec![
                Some(1),
                Some(2),
                None,
                Some(3),
            ]))],
            expected_output: Some(ScalarValue::Int64(Some(6))),
            expected_fn: None,
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        },
        TestCase {
            func: count_udaf(),
            input_schema: Arc::new(arrow_schema::Schema::new(vec![Field::new(
                "str_val",
                DataType::Utf8,
                true,
            )])),
            args: vec![Expr::Column(Column::new_unqualified("str_val"))],
            input: vec![Arc::new(StringArray::from(vec![
                Some("hello"),
                Some("world"),
                None,
                Some("what"),
            ]))],
            expected_output: Some(ScalarValue::Int64(Some(3))),
            expected_fn: None,
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        },
        TestCase {
            func: avg_udaf(),
            input_schema: Arc::new(arrow_schema::Schema::new(vec![Field::new(
                "number",
                DataType::Int64,
                true,
            )])),
            args: vec![Expr::Column(Column::new_unqualified("number"))],
            input: vec![Arc::new(Int64Array::from(vec![
                Some(1),
                Some(2),
                None,
                Some(3),
            ]))],
            expected_output: Some(ScalarValue::Float64(Some(2.0))),
            expected_fn: None,
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        },
        TestCase {
            func: Arc::new(CountHash::udf_impl()),
            input_schema: Arc::new(arrow_schema::Schema::new(vec![Field::new(
                "number",
                DataType::Int64,
                true,
            )])),
            args: vec![Expr::Column(Column::new_unqualified("number"))],
            input: vec![Arc::new(Int64Array::from(vec![
                Some(1),
                Some(2),
                None,
                Some(3),
                Some(3),
                Some(3),
            ]))],
            expected_output: Some(ScalarValue::Int64(Some(4))),
            expected_fn: None,
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        },
        TestCase {
            func: Arc::new(UddSketchState::state_udf_impl()),
            input_schema: Arc::new(arrow_schema::Schema::new(vec![Field::new(
                "number",
                DataType::Float64,
                true,
            )])),
            args: vec![
                lit(128i64),
                lit(0.05f64),
                Expr::Column(Column::new_unqualified("number")),
            ],
            input: vec![Arc::new(Float64Array::from(vec![
                Some(1.),
                Some(2.),
                None,
                Some(3.),
                Some(3.),
                Some(3.),
            ]))],
            expected_output: None,
            expected_fn: Some(|arr| {
                let percent = ScalarValue::Float64(Some(0.5)).to_array().unwrap();
                let percent = ColumnarValue::Array(percent);
                let state = ColumnarValue::Array(arr);
                let udd_calc = UddSketchCalcFunction::default();
                let res = udd_calc
                    .invoke_with_args(ScalarFunctionArgs {
                        args: vec![percent, state],
                        arg_fields: vec![],
                        number_rows: 1,
                        return_field: Arc::new(Field::new("x", DataType::Float64, false)),
                        config_options: Arc::new(Default::default()),
                    })
                    .unwrap();
                let binding = res.to_array(1).unwrap();
                let res_arr = binding.as_primitive::<Float64Type>();
                assert!(res_arr.len() == 1);
                assert!((res_arr.value(0) - 2.856578984907706f64).abs() <= f64::EPSILON);
                true
            }),
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        },
        TestCase {
            func: Arc::new(HllState::state_udf_impl()),
            input_schema: Arc::new(arrow_schema::Schema::new(vec![Field::new(
                "word",
                DataType::Utf8,
                true,
            )])),
            args: vec![Expr::Column(Column::new_unqualified("word"))],
            input: vec![Arc::new(StringArray::from(vec![
                Some("foo"),
                Some("bar"),
                None,
                Some("baz"),
                Some("baz"),
            ]))],
            expected_output: None,
            expected_fn: Some(|arr| {
                let number_rows = arr.len();
                let state = ColumnarValue::Array(arr);
                let hll_calc = HllCalcFunction::default();
                let res = hll_calc
                    .invoke_with_args(ScalarFunctionArgs {
                        args: vec![state],
                        arg_fields: vec![],
                        number_rows,
                        return_field: Arc::new(Field::new("x", DataType::UInt64, false)),
                        config_options: Arc::new(Default::default()),
                    })
                    .unwrap();
                let binding = res.to_array(1).unwrap();
                let res_arr = binding.as_primitive::<UInt64Type>();
                assert!(res_arr.len() == 1);
                assert_eq!(res_arr.value(0), 3);
                true
            }),
            distinct: false,
            filter: None,
            order_by: vec![],
            null_treatment: None,
        },
        // The ordering state of `array_agg` nests the ORDER BY fields in `List(Struct(..))`.
        TestCase {
            func: array_agg_udaf(),
            input_schema: Arc::new(arrow_schema::Schema::new(vec![
                Field::new("number", DataType::Float64, true),
                Field::new(
                    "ts",
                    DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
                    false,
                ),
            ])),
            args: vec![Expr::Column(Column::new_unqualified("number"))],
            input: vec![
                Arc::new(Float64Array::from(vec![Some(3.), Some(1.), Some(2.)])),
                Arc::new(TimestampMillisecondArray::from(vec![3000, 1000, 2000])),
            ],
            expected_output: Some(ScalarValue::List(ScalarValue::new_list_nullable(
                &[
                    ScalarValue::Float64(Some(1.)),
                    ScalarValue::Float64(Some(2.)),
                    ScalarValue::Float64(Some(3.)),
                ],
                &DataType::Float64,
            ))),
            expected_fn: None,
            distinct: false,
            filter: None,
            order_by: vec![SortExpr::new(
                Expr::Column(Column::new_unqualified("ts")),
                true,
                true,
            )],
            null_treatment: None,
        },
        // TODO(discord9): udd_merge/hll_merge/geo_path/quantile_aggr tests
    ];
    let test_table_ref = TableReference::bare("TestTable");

    for case in test_cases {
        let ctx = SessionContext::new();
        let table_provider = DummyTableProvider::new(
            case.input_schema.clone(),
            Some(RecordBatch::try_new(case.input_schema.clone(), case.input.clone()).unwrap()),
        );
        let table_source = DefaultTableSource::new(Arc::new(table_provider));
        let logical_plan = LogicalPlan::TableScan(
            TableScanBuilder::new(test_table_ref.clone(), Arc::new(table_source))
                .with_projection(None)
                .with_filters(vec![])
                .with_fetch(None)
                .build()
                .unwrap(),
        );

        let args = case.args;

        let aggr_expr = Expr::AggregateFunction(AggregateFunction::new_udf(
            case.func.clone(),
            args,
            case.distinct,
            case.filter,
            case.order_by,
            case.null_treatment,
        ));

        let aggr_plan = LogicalPlan::Aggregate(
            Aggregate::try_new(Arc::new(logical_plan), vec![], vec![aggr_expr]).unwrap(),
        );

        // make sure the aggr_plan is type coerced
        let aggr_plan = TypeCoercion::new()
            .analyze(aggr_plan, &Default::default())
            .unwrap();

        // first eval the original aggregate function
        let phy_full_aggr_plan = DefaultPhysicalPlanner::default()
            .create_physical_plan(&aggr_plan, &ctx.state())
            .await
            .unwrap();

        {
            let unsplit_result = execute_phy_plan(&phy_full_aggr_plan).await.unwrap();
            assert_eq!(unsplit_result.len(), 1);
            let unsplit_batch = &unsplit_result[0];
            assert_eq!(unsplit_batch.num_columns(), 1);
            assert_eq!(unsplit_batch.num_rows(), 1);
            let unsplit_col = unsplit_batch.column(0);
            if let Some(expected_output) = &case.expected_output {
                assert_eq!(unsplit_col.data_type(), &expected_output.data_type());
                assert_eq!(unsplit_col.len(), 1);
                assert_eq!(unsplit_col, &expected_output.to_array().unwrap());
            }

            if let Some(expected_fn) = &case.expected_fn {
                assert!(expected_fn(unsplit_col.clone()));
            }
        }
        let LogicalPlan::Aggregate(aggr_plan) = aggr_plan else {
            panic!("Expected Aggregate plan");
        };
        let split_plan = StateMergeHelper::split_aggr_node(aggr_plan).unwrap();

        let phy_upper_plan = DefaultPhysicalPlanner::default()
            .create_physical_plan(&split_plan.upper_merge, &ctx.state())
            .await
            .unwrap();

        // since upper plan use lower plan as input, execute upper plan should also execute lower plan
        // which should give the same result as the original aggregate function
        {
            let split_res = execute_phy_plan(&phy_upper_plan).await.unwrap();

            assert_eq!(split_res.len(), 1);
            let split_batch = &split_res[0];
            assert_eq!(split_batch.num_columns(), 1);
            assert_eq!(split_batch.num_rows(), 1);
            let split_col = split_batch.column(0);
            if let Some(expected_output) = &case.expected_output {
                assert_eq!(split_col.data_type(), &expected_output.data_type());
                assert_eq!(split_col.len(), 1);
                assert_eq!(split_col, &expected_output.to_array().unwrap());
            }

            if let Some(expected_fn) = &case.expected_fn {
                assert!(expected_fn(split_col.clone()));
            }
        }
    }
}

async fn execute_phy_plan(
    phy_plan: &Arc<dyn ExecutionPlan>,
) -> datafusion_common::Result<Vec<RecordBatch>> {
    let task_ctx = Arc::new(TaskContext::default());
    let mut stream = phy_plan.execute(0, task_ctx)?;
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        batches.push(batch?);
    }
    Ok(batches)
}

#[test]
fn test_state_struct_array_rejects_mismatched_state() {
    let fields = Fields::from(vec![Field::new("sum", DataType::Int64, true)]);
    let arrays: Vec<ArrayRef> = vec![Arc::new(Float64Array::from(vec![1.0]))];
    let err = state_struct_array(&fields, arrays).unwrap_err();
    assert!(
        err.to_string()
            .contains("State field `sum` expects type Int64, but the accumulator produced Float64"),
        "{err}"
    );
}

#[test]
fn test_state_struct_array_keeps_child_order() {
    let int_field = |name: &str| Field::new(name, DataType::Int64, true);
    // Same child types, names crossed: children must stay in place, not be matched by name.
    let produced = StructArray::from(vec![
        (
            Arc::new(int_field("a")),
            Arc::new(Int64Array::from(vec![10])) as ArrayRef,
        ),
        (
            Arc::new(int_field("b")),
            Arc::new(Int64Array::from(vec![20])) as ArrayRef,
        ),
    ]);
    let declared = Fields::from(vec![Field::new(
        "state",
        DataType::Struct(Fields::from(vec![int_field("b"), int_field("a")])),
        true,
    )]);

    let state = state_struct_array(&declared, vec![Arc::new(produced)]).unwrap();
    let state = state.column(0).as_struct();
    assert_eq!(
        state
            .column_by_name("b")
            .unwrap()
            .as_primitive::<arrow::datatypes::Int64Type>()
            .value(0),
        10
    );
    assert_eq!(
        state
            .column_by_name("a")
            .unwrap()
            .as_primitive::<arrow::datatypes::Int64Type>()
            .value(0),
        20
    );
}

#[test]
fn test_hard_ordered_aggr_not_steppable() {
    let order_by = vec![SortExpr::new(
        Expr::Column(Column::new_unqualified("ts")),
        true,
        true,
    )];
    let aggr = |func: Arc<AggregateUDF>, args: Vec<Expr>| {
        Expr::AggregateFunction(AggregateFunction::new_udf(
            func,
            args,
            false,
            None,
            order_by.clone(),
            None,
        ))
    };
    let number = Expr::Column(Column::new_unqualified("number"));

    assert!(!is_all_aggr_exprs_steppable(&[aggr(
        nth_value_udaf(),
        vec![number.clone(), lit(2i64)],
    )]));
    assert!(is_all_aggr_exprs_steppable(&[aggr(
        array_agg_udaf(),
        vec![number.clone()]
    )]));
    // WITHIN GROUP (ORDER BY number)
    assert!(is_all_aggr_exprs_steppable(&[aggr(
        approx_percentile_cont_udaf(),
        vec![number, lit(0.5f64)]
    )]));
}

#[tokio::test]
async fn test_split_shares_percentile_cont_state_across_percentiles() {
    let ctx = SessionContext::new();
    let schema: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![Field::new(
        "number",
        DataType::Float64,
        true,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Float64Array::from(vec![
            Some(1.0),
            Some(2.0),
            None,
            Some(3.0),
            Some(4.0),
        ])) as ArrayRef],
    )
    .unwrap();

    let number = || Expr::Column(Column::new_unqualified("number"));
    let plan = LogicalPlan::Aggregate(
        Aggregate::try_new(
            Arc::new(percentile_table_scan(schema, Some(batch))),
            vec![],
            vec![
                percentile_cont_agg(number(), lit(0.25f64), false, None, vec![]),
                percentile_cont_agg(number(), lit(0.75f64), false, None, vec![]),
            ],
        )
        .unwrap(),
    );

    let phy_unsplit = ctx.state().create_physical_plan(&plan).await.unwrap();
    let unsplit = execute_phy_plan(&phy_unsplit).await.unwrap();
    assert_eq!(unsplit.len(), 1);
    assert_eq!(unsplit[0].num_columns(), 2);
    assert_eq!(unsplit[0].num_rows(), 1);

    let LogicalPlan::Aggregate(aggr) = plan else {
        panic!("expected aggregate plan");
    };
    let split = StateMergeHelper::split_aggr_node(aggr).unwrap();

    let LogicalPlan::Aggregate(lower) = &split.lower_state else {
        panic!("expected lower aggregate plan");
    };
    assert_eq!(lower.aggr_expr.len(), 1, "{}", split.lower_state);
    let state_func = get_aggr_func(&lower.aggr_expr[0]).unwrap();
    assert_eq!(state_func.func.name(), "__percentile_cont_state");
    let state_col = split
        .lower_state
        .schema()
        .as_arrow()
        .field(0)
        .name()
        .clone();

    let LogicalPlan::Aggregate(upper) = &split.upper_merge else {
        panic!("expected upper aggregate plan");
    };
    assert_eq!(upper.aggr_expr.len(), 2);
    let mut merge_wrappers = Vec::new();
    for expr in &upper.aggr_expr {
        let aggr = get_aggr_func(expr).unwrap();
        assert_eq!(aggr.params.args.len(), 1);
        let Expr::Column(column) = &aggr.params.args[0] else {
            panic!("upper merge must reference the shared state column: {expr}");
        };
        assert_eq!(&column.name, &state_col);
        let wrapper = aggr
            .func
            .inner()
            .downcast_ref::<MergeWrapper>()
            .expect("upper merge must use MergeWrapper");
        merge_wrappers.push(wrapper);
    }
    assert_ne!(merge_wrappers[0].name(), merge_wrappers[1].name());
    assert_ne!(merge_wrappers[0], merge_wrappers[1]);

    let phy_split = ctx
        .state()
        .create_physical_plan(&split.upper_merge)
        .await
        .unwrap();
    let split_batches = execute_phy_plan(&phy_split).await.unwrap();
    assert_eq!(split_batches.len(), 1);
    assert_eq!(split_batches[0].num_columns(), 2);
    assert_eq!(split_batches[0].num_rows(), 1);
    assert_eq!(split_batches[0].column(0), unsplit[0].column(0));
    assert_eq!(split_batches[0].column(1), unsplit[0].column(1));
    assert_eq!(
        split_batches[0]
            .column(0)
            .as_primitive::<Float64Type>()
            .value(0),
        1.75
    );
    assert_eq!(
        split_batches[0]
            .column(1)
            .as_primitive::<Float64Type>()
            .value(0),
        3.25
    );
}

#[tokio::test]
async fn test_split_shares_ordered_percentile_samples_without_losing_direction() {
    let ctx = SessionContext::new();
    let schema: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![Field::new(
        "number",
        DataType::Float64,
        true,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Float64Array::from(vec![
            Some(1.0),
            Some(2.0),
            None,
            Some(3.0),
            Some(4.0),
        ])) as ArrayRef],
    )
    .unwrap();
    let number = || Expr::Column(Column::new_unqualified("number"));
    let ordered = |ascending| {
        percentile_cont_agg(
            number(),
            lit(0.25f64),
            false,
            None,
            vec![SortExpr::new(number(), ascending, true)],
        )
    };
    let plan = LogicalPlan::Aggregate(
        Aggregate::try_new(
            Arc::new(percentile_table_scan(schema, Some(batch))),
            vec![],
            vec![
                ordered(false).alias("descending"),
                ordered(true).alias("ascending"),
                percentile_cont_agg(number(), lit(0.75f64), false, None, vec![]).alias("direct"),
            ],
        )
        .unwrap(),
    );
    let LogicalPlan::Aggregate(aggr) = plan else {
        panic!("expected aggregate plan");
    };
    let split = StateMergeHelper::split_aggr_node(aggr).unwrap();
    let LogicalPlan::Aggregate(lower) = &split.lower_state else {
        panic!("expected lower aggregate");
    };
    assert_eq!(lower.aggr_expr.len(), 1);
    assert!(
        get_aggr_func(&lower.aggr_expr[0])
            .unwrap()
            .params
            .order_by
            .is_empty()
    );
    let LogicalPlan::Aggregate(upper) = &split.upper_merge else {
        panic!("expected upper aggregate");
    };
    let wrappers: Vec<_> = upper
        .aggr_expr
        .iter()
        .map(|expr| {
            get_aggr_func(expr)
                .unwrap()
                .func
                .inner()
                .downcast_ref::<MergeWrapper>()
                .unwrap()
        })
        .collect();
    assert_ne!(wrappers[0], wrappers[1]);
    assert_ne!(wrappers[0].name(), wrappers[1].name());
    let mut wrappers_by_identity = std::collections::HashSet::new();
    wrappers_by_identity.insert(wrappers[0]);
    wrappers_by_identity.insert(wrappers[1]);
    assert_eq!(wrappers_by_identity.len(), 2);
    let split_plan = ctx
        .state()
        .create_physical_plan(&split.upper_merge)
        .await
        .unwrap();
    let split_batches = execute_phy_plan(&split_plan).await.unwrap();
    for (index, expected) in [3.25, 1.75, 3.25].into_iter().enumerate() {
        assert_eq!(
            split_batches[0]
                .column(index)
                .as_primitive::<Float64Type>()
                .value(0),
            expected
        );
    }
}

#[test]
fn test_split_single_ordered_percentile_keeps_its_order() {
    let schema: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![Field::new(
        "number",
        DataType::Float64,
        true,
    )]));
    let number = Expr::Column(Column::new_unqualified("number"));
    let split = split_percentile_cont_plan(
        schema,
        vec![percentile_cont_agg(
            number.clone(),
            lit(0.25f64),
            false,
            None,
            vec![SortExpr::new(number, false, true)],
        )],
    );
    let LogicalPlan::Aggregate(lower) = &split.lower_state else {
        panic!("expected lower aggregate");
    };
    assert_eq!(lower.aggr_expr.len(), 1);
    let state = get_aggr_func(&lower.aggr_expr[0]).unwrap();
    assert_eq!(state.params.order_by.len(), 1);
    assert!(!state.params.order_by[0].asc);
}

#[test]
fn test_percentile_cont_state_does_not_depend_on_percentile() {
    let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
        "number",
        DataType::Float64,
        true,
    )]));
    let input: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(1.0),
        Some(2.0),
        None,
        Some(3.0),
        Some(4.0),
    ]));
    let state_for = |percentile: f64| {
        let wrapper = StateWrapper::new((*percentile_cont_udaf()).clone()).unwrap();
        let exprs = vec![col("number", &schema).unwrap(), physical_lit(percentile)];
        let expr_fields = exprs
            .iter()
            .map(|expr| expr.return_field(&schema).unwrap())
            .collect::<Vec<_>>();
        let return_field = Arc::new(Field::new(
            format!("__percentile_cont_state(number,{percentile})"),
            wrapper
                .return_type(&[DataType::Float64, DataType::Float64])
                .unwrap(),
            true,
        ));
        let acc_args = AccumulatorArgs {
            return_field,
            schema: &schema,
            ignore_nulls: false,
            order_bys: &[],
            is_reversed: false,
            name: "__percentile_cont_state(number)",
            is_distinct: false,
            exprs: &exprs,
            expr_fields: &expr_fields,
        };
        let mut accumulator = wrapper.accumulator(acc_args).unwrap();
        accumulator
            .update_batch(std::slice::from_ref(&input))
            .unwrap();
        accumulator.state().unwrap()
    };

    let p25 = state_for(0.25);
    let p75 = state_for(0.75);
    assert_eq!(p25, p75);
    assert_eq!(p25.len(), 1);
    assert!(matches!(&p25[0], ScalarValue::List(_)));
}

#[test]
fn test_split_does_not_share_unsupported_percentile_cont_state() {
    let schema: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![
        Field::new("number", DataType::Float64, true),
        Field::new("other", DataType::Float64, true),
        Field::new("p", DataType::Float64, true),
        Field::new("q", DataType::Float64, true),
    ]));
    let number = || Expr::Column(Column::new_unqualified("number"));
    let other = || Expr::Column(Column::new_unqualified("other"));
    let p = || Expr::Column(Column::new_unqualified("p"));
    let q = || Expr::Column(Column::new_unqualified("q"));
    let cases: Vec<(&str, Vec<Expr>)> = vec![
        (
            "different input",
            vec![
                percentile_cont_agg(number(), lit(0.25f64), false, None, vec![]),
                percentile_cont_agg(other(), lit(0.75f64), false, None, vec![]),
            ],
        ),
        (
            "distinct",
            vec![
                percentile_cont_agg(number(), lit(0.25f64), true, None, vec![]),
                percentile_cont_agg(number(), lit(0.75f64), true, None, vec![]),
            ],
        ),
        (
            "filtered",
            vec![
                percentile_cont_agg(
                    number(),
                    lit(0.25f64),
                    false,
                    Some(Box::new(number().gt(lit(0.0f64)))),
                    vec![],
                ),
                percentile_cont_agg(
                    number(),
                    lit(0.75f64),
                    false,
                    Some(Box::new(number().gt(lit(0.0f64)))),
                    vec![],
                ),
            ],
        ),
        (
            "mismatched order",
            vec![
                percentile_cont_agg(
                    number(),
                    lit(0.25f64),
                    false,
                    None,
                    vec![SortExpr::new(other(), true, true)],
                ),
                percentile_cont_agg(
                    number(),
                    lit(0.75f64),
                    false,
                    None,
                    vec![SortExpr::new(other(), false, true)],
                ),
            ],
        ),
        (
            "multiple order expressions",
            vec![
                percentile_cont_agg(
                    number(),
                    lit(0.25f64),
                    false,
                    None,
                    vec![
                        SortExpr::new(number(), true, true),
                        SortExpr::new(other(), true, true),
                    ],
                ),
                percentile_cont_agg(
                    number(),
                    lit(0.75f64),
                    false,
                    None,
                    vec![
                        SortExpr::new(number(), false, true),
                        SortExpr::new(other(), true, true),
                    ],
                ),
            ],
        ),
        (
            "null percentile",
            vec![
                percentile_cont_agg(number(), lit(0.25f64), false, None, vec![]),
                percentile_cont_agg(
                    number(),
                    lit(ScalarValue::Float64(None)),
                    false,
                    None,
                    vec![],
                ),
            ],
        ),
        (
            "non-column input",
            vec![
                percentile_cont_agg(lit(1.0f64), lit(0.25f64), false, None, vec![]),
                percentile_cont_agg(lit(1.0f64), lit(0.75f64), false, None, vec![]),
            ],
        ),
        (
            "non-literal percentile",
            vec![
                percentile_cont_agg(number(), p(), false, None, vec![]),
                percentile_cont_agg(number(), q(), false, None, vec![]),
            ],
        ),
        (
            "invalid percentile",
            vec![
                percentile_cont_agg(number(), lit(0.25f64), false, None, vec![]),
                percentile_cont_agg(number(), lit(1.5f64), false, None, vec![]),
            ],
        ),
    ];

    for (case, aggr_exprs) in cases {
        let split = split_percentile_cont_plan(schema.clone(), aggr_exprs);
        let LogicalPlan::Aggregate(lower) = &split.lower_state else {
            panic!("{case}: expected lower aggregate plan");
        };
        assert_eq!(
            lower.aggr_expr.len(),
            2,
            "{case}: unsupported percentile_cont aggregates must not share state:\n{}",
            split.lower_state
        );
    }
}
