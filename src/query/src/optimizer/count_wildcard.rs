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

use common_query::count_distinct_wildcard::CountDistinctWildcard;
use datafusion::datasource::DefaultTableSource;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::planner::AggregateFunctionPlanner;
use datafusion::functions_window::planner::WindowFunctionPlanner;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion, TreeNodeVisitor,
};
use datafusion_common::{Column, Result as DataFusionResult, ScalarValue, TableReference};
use datafusion_expr::planner::{ExprPlanner, PlannerResult, RawAggregateExpr, RawWindowExpr};
use datafusion_expr::utils::COUNT_STAR_EXPANSION;
use datafusion_expr::{AggregateUDF, Expr, LogicalPlan, WindowFunctionDefinition, col, lit};
use datafusion_optimizer::AnalyzerRule;
use datafusion_optimizer::utils::NamePreserver;
use table::table::adapter::DfTableProviderAdapter;

/// Prefers the time index over primary keys for unfiltered row counts.
/// A filter or grouping key that reads input columns lets the aggregate
/// count rows without adding the time index to the scan.
///
/// [`CountWildcardRule`]: datafusion::optimizer::analyzer::CountWildcardRule
#[derive(Debug)]
pub struct CountWildcardToTimeIndexRule;

impl AnalyzerRule for CountWildcardToTimeIndexRule {
    fn name(&self) -> &str {
        "count_wildcard_to_time_index_rule"
    }

    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::config::ConfigOptions,
    ) -> DataFusionResult<LogicalPlan> {
        plan.transform_down_with_subqueries(|plan| Self::rewrite(plan, Self::is_count_star))
            .data()
    }
}

impl CountWildcardToTimeIndexRule {
    /// Resolves every [`CountDistinctWildcard`] and keeps its column name. SQL planning
    /// calls this before returning the plan: `CREATE VIEW` encodes the plan to substrait
    /// before analysis, and the encoding keeps only the function name.
    pub fn resolve_count_distinct_wildcard(plan: LogicalPlan) -> DataFusionResult<LogicalPlan> {
        plan.transform_down_with_subqueries(|plan| {
            Self::rewrite(plan, |func, _, _| CountDistinctWildcard::is(func))
        })
        .data()
    }

    fn rewrite(
        plan: LogicalPlan,
        is_target: fn(&AggregateUDF, &[Expr], bool) -> bool,
    ) -> DataFusionResult<Transformed<LogicalPlan>> {
        let name_preserver = NamePreserver::new(&plan);
        let (time_index, can_count_rows) = Self::try_find_time_index_col(&plan);
        let new_arg = if let Some(time_index) = time_index {
            vec![col(time_index)]
        } else {
            vec![lit(COUNT_STAR_EXPANSION)]
        };
        let aggregate_arg = if can_count_rows && matches!(plan, LogicalPlan::Aggregate(_)) {
            vec![lit(COUNT_STAR_EXPANSION)]
        } else {
            new_arg.clone()
        };
        plan.map_expressions(|expr| {
            let original_name = name_preserver.save(&expr);
            let transformed_expr = expr.transform_up(|expr| match expr {
                Expr::WindowFunction(mut window_function)
                    if matches!(&window_function.fun,
                        WindowFunctionDefinition::AggregateUDF(udaf)
                            if is_target(udaf, &window_function.params.args, window_function.params.distinct)) =>
                {
                    window_function.fun = WindowFunctionDefinition::AggregateUDF(count_udaf());
                    window_function.params.args.clone_from(&new_arg);
                    Ok(Transformed::yes(Expr::WindowFunction(window_function)))
                }
                Expr::AggregateFunction(mut aggregate_function)
                    if is_target(
                        &aggregate_function.func,
                        &aggregate_function.params.args,
                        aggregate_function.params.distinct,
                    ) =>
                {
                    // `count(DISTINCT *)` counts distinct time index values.
                    let arg = if aggregate_function.params.distinct {
                        &new_arg
                    } else {
                        &aggregate_arg
                    };
                    aggregate_function.func = count_udaf();
                    aggregate_function.params.args.clone_from(arg);
                    Ok(Transformed::yes(Expr::AggregateFunction(
                        aggregate_function,
                    )))
                }
                _ => Ok(Transformed::no(expr)),
            })?;
            Ok(transformed_expr.update_data(|data| original_name.restore(data)))
        })
    }

    /// Returns the time index column to count, and whether an aggregate can count
    /// rows using columns already needed by a single-table scan.
    fn try_find_time_index_col(plan: &LogicalPlan) -> (Option<Column>, bool) {
        let mut finder = TimeIndexFinder::default();
        // Safety: `TimeIndexFinder` won't throw error.
        plan.visit(&mut finder).unwrap();
        let groups_by_column = matches!(plan, LogicalPlan::Aggregate(agg)
            if agg.group_expr.iter().any(Expr::any_column_refs));
        let can_count_rows = finder.simple_input && (finder.has_filter || groups_by_column);
        (Self::checked_time_index(plan, finder), can_count_rows)
    }

    fn checked_time_index(plan: &LogicalPlan, finder: TimeIndexFinder) -> Option<Column> {
        let col = finder.into_column();

        // The resolved time index must be present and non-nullable in the
        // immediate input schema. Schema-changing nodes can otherwise expose
        // a nullable field with the same name as the source time index, and
        // `count(<col>)` would then count fewer rows than `count(*)`.
        if let Some(col) = &col {
            // if more than one input, we give up and just use `count(1)`
            if plan.inputs().len() > 1 {
                return None;
            }
            // The guard above guarantees exactly one input here, so checking
            // the first input is equivalent to checking all inputs as the rule
            // used to: a plan with zero inputs also falls back to `count(1)`.
            let input = plan.inputs().first().copied()?;
            let Ok((_, field)) = input.schema().qualified_field_from_column(col) else {
                return None;
            };
            if field.is_nullable() {
                return None;
            }
        }

        col
    }
}

/// Utility functions from the original rule.
impl CountWildcardToTimeIndexRule {
    /// `count(1)` counts the same rows as `count(*)`, but `count(DISTINCT 1)` is at
    /// most 1. A `count(DISTINCT *)` planned from SQL is resolved earlier by
    /// [`Self::resolve_count_distinct_wildcard`].
    #[expect(deprecated)]
    fn is_count_star(func: &AggregateUDF, args: &[Expr], distinct: bool) -> bool {
        if func.name() != "count" {
            return false;
        }
        match args {
            [] => true,
            [Expr::Literal(ScalarValue::Int64(Some(1)), _)] => !distinct,
            [Expr::Wildcard { .. }] => true,
            _ => false,
        }
    }
}

/// Plans `count(DISTINCT *)` as DataFusion does, but with [`CountDistinctWildcard`] in
/// place of `count`.
#[derive(Debug)]
pub struct CountDistinctWildcardPlanner;

impl ExprPlanner for CountDistinctWildcardPlanner {
    fn plan_aggregate(
        &self,
        raw_expr: RawAggregateExpr,
    ) -> DataFusionResult<PlannerResult<RawAggregateExpr>> {
        if !raw_expr.distinct {
            return Ok(PlannerResult::Original(raw_expr));
        }
        Ok(match AggregateFunctionPlanner.plan_aggregate(raw_expr)? {
            PlannerResult::Planned(expr) => PlannerResult::Planned(tag_wildcard_expansion(expr)),
            original => original,
        })
    }

    fn plan_window(
        &self,
        raw_expr: RawWindowExpr,
    ) -> DataFusionResult<PlannerResult<RawWindowExpr>> {
        if !raw_expr.distinct {
            return Ok(PlannerResult::Original(raw_expr));
        }
        Ok(match WindowFunctionPlanner.plan_window(raw_expr)? {
            PlannerResult::Planned(expr) => PlannerResult::Planned(tag_wildcard_expansion(expr)),
            original => original,
        })
    }
}

/// Marks a `count(*)` planned by DataFusion, which is the count itself, optionally
/// under the alias that keeps its `count(*)` name.
fn tag_wildcard_expansion(expr: Expr) -> Expr {
    match expr {
        Expr::Alias(mut alias) => {
            *alias.expr = tag_wildcard_expansion(*alias.expr);
            Expr::Alias(alias)
        }
        Expr::AggregateFunction(mut function) => {
            function.func = CountDistinctWildcard::udaf();
            Expr::AggregateFunction(function)
        }
        Expr::WindowFunction(mut function) => {
            function.fun = WindowFunctionDefinition::AggregateUDF(CountDistinctWildcard::udaf());
            Expr::WindowFunction(function)
        }
        expr => expr,
    }
}

struct TimeIndexFinder {
    time_index_col: Option<String>,
    table_alias: Option<TableReference>,
    /// Whether rows are filtered between the plan and the table scan.
    has_filter: bool,
    /// Whether only filters, projections, and aliases sit between the plan and the scan.
    simple_input: bool,
    /// Whether the visit is at the plan itself.
    at_root: bool,
}

impl Default for TimeIndexFinder {
    fn default() -> Self {
        Self {
            time_index_col: None,
            table_alias: None,
            has_filter: false,
            simple_input: true,
            at_root: true,
        }
    }
}

impl TreeNodeVisitor<'_> for TimeIndexFinder {
    type Node = LogicalPlan;

    fn f_down(&mut self, node: &Self::Node) -> DataFusionResult<TreeNodeRecursion> {
        if let LogicalPlan::SubqueryAlias(subquery_alias) = node {
            self.table_alias
                .get_or_insert_with(|| subquery_alias.alias.clone());
        }

        let at_root = std::mem::replace(&mut self.at_root, false);
        match node {
            LogicalPlan::Filter(_) => self.has_filter = true,
            LogicalPlan::Projection(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::TableScan(_) => {}
            _ if at_root => {}
            _ => self.simple_input = false,
        }

        if let LogicalPlan::TableScan(table_scan) = &node
            && let Some(source) = table_scan.source.downcast_ref::<DefaultTableSource>()
            && let Some(adapter) = source
                .table_provider
                .downcast_ref::<DfTableProviderAdapter>()
        {
            let table_info = adapter.table().table_info();
            self.has_filter |= !table_scan.filters.is_empty();
            self.table_alias
                .get_or_insert(table_scan.table_name.clone());
            self.time_index_col = table_info
                .meta
                .schema
                .timestamp_column()
                .map(|c| c.name.clone());

            return Ok(TreeNodeRecursion::Stop);
        }

        if node.inputs().len() > 1 {
            // if more than one input, we give up and just use `count(1)`
            return Ok(TreeNodeRecursion::Stop);
        }

        Ok(TreeNodeRecursion::Continue)
    }

    fn f_up(&mut self, _node: &Self::Node) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Stop)
    }
}

impl TimeIndexFinder {
    fn into_column(self) -> Option<Column> {
        self.time_index_col
            .map(|c| Column::new(self.table_alias, c))
    }
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use common_catalog::consts::DEFAULT_CATALOG_NAME;
    use common_error::ext::{BoxedError, ErrorExt, StackError};
    use common_error::status_code::StatusCode;
    use common_recordbatch::{RecordBatch, SendableRecordBatchStream};
    use datafusion::functions_aggregate::count::count_all;
    use datafusion::functions_aggregate::min_max::max;
    use datafusion_common::{Column, TableReference};
    use datafusion_expr::LogicalPlanBuilder;
    use datafusion_expr::expr::{AggregateFunction, WindowFunction};
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema, SchemaBuilder};
    use datatypes::vectors::{Int64Vector, TimestampMillisecondVector, VectorRef};
    use store_api::data_source::DataSource;
    use store_api::storage::ScanRequest;
    use table::metadata::{FilterPushDownType, TableInfoBuilder, TableMetaBuilder, TableType};
    use table::table::numbers::NumbersTable;
    use table::test_util::MemTable;
    use table::{Table, TableRef};

    use super::*;

    #[test]
    fn uppercase_table_name() {
        let numbers_table = NumbersTable::table_with_name(0, "AbCdE".to_string());
        let table_source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(numbers_table),
        )));

        let plan = LogicalPlanBuilder::scan_with_filters("t", table_source, None, vec![])
            .unwrap()
            .aggregate(Vec::<Expr>::new(), vec![count_all()])
            .unwrap()
            .alias(r#""FgHiJ""#)
            .unwrap()
            .build()
            .unwrap();

        let mut finder = TimeIndexFinder::default();
        plan.visit(&mut finder).unwrap();

        assert_eq!(finder.table_alias, Some(TableReference::bare("FgHiJ")));
        assert!(finder.time_index_col.is_none());
    }

    #[test]
    fn bare_table_name_time_index() {
        let table_ref = TableReference::bare("multi_partitioned_test_1");
        let table =
            build_time_index_table("multi_partitioned_test_1", "public", DEFAULT_CATALOG_NAME);
        let table_source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(table),
        )));

        let plan =
            LogicalPlanBuilder::scan_with_filters(table_ref.clone(), table_source, None, vec![])
                .unwrap()
                .aggregate(Vec::<Expr>::new(), vec![count_all()])
                .unwrap()
                .build()
                .unwrap();

        let (time_index, _) = CountWildcardToTimeIndexRule::try_find_time_index_col(&plan);
        assert_eq!(
            time_index,
            Some(Column::new(Some(table_ref), "greptime_timestamp"))
        );
    }

    #[test]
    fn schema_qualified_table_name_time_index() {
        let table_ref = TableReference::partial("telemetry_events", "multi_partitioned_test_1");
        let table = build_time_index_table(
            "multi_partitioned_test_1",
            "telemetry_events",
            DEFAULT_CATALOG_NAME,
        );
        let table_source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(table),
        )));

        let plan =
            LogicalPlanBuilder::scan_with_filters(table_ref.clone(), table_source, None, vec![])
                .unwrap()
                .aggregate(Vec::<Expr>::new(), vec![count_all()])
                .unwrap()
                .build()
                .unwrap();

        let (time_index, _) = CountWildcardToTimeIndexRule::try_find_time_index_col(&plan);
        assert_eq!(
            time_index,
            Some(Column::new(Some(table_ref), "greptime_timestamp"))
        );
    }

    #[test]
    fn fully_qualified_table_name_time_index() {
        let table_ref = TableReference::full(
            "telemetry_catalog",
            "telemetry_events",
            "multi_partitioned_test_1",
        );
        let table = build_time_index_table(
            "multi_partitioned_test_1",
            "telemetry_events",
            "telemetry_catalog",
        );
        let table_source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(table),
        )));

        let plan =
            LogicalPlanBuilder::scan_with_filters(table_ref.clone(), table_source, None, vec![])
                .unwrap()
                .aggregate(Vec::<Expr>::new(), vec![count_all()])
                .unwrap()
                .build()
                .unwrap();

        let (time_index, _) = CountWildcardToTimeIndexRule::try_find_time_index_col(&plan);
        assert_eq!(
            time_index,
            Some(Column::new(Some(table_ref), "greptime_timestamp"))
        );
    }

    #[test]
    fn grouped_count_uses_columns_already_read() -> DataFusionResult<()> {
        let analyze = |groups: Vec<Expr>| {
            let plan = LogicalPlanBuilder::from(source_plan("source"))
                .aggregate(groups, vec![count_all()])?
                .build()?;
            CountWildcardToTimeIndexRule.analyze(plan, &Default::default())
        };
        assert_count_argument_literal_one(&analyze(vec![col("payload")])?);
        let key = datafusion_expr::cast(col("payload"), arrow_schema::DataType::Utf8);
        assert_count_argument_literal_one(&analyze(vec![lit(1), key.alias("k")])?);
        assert_count_argument_column(&analyze(vec![lit(1)])?, "source", "ts");
        Ok(())
    }

    #[test]
    fn count_wildcard_shape_matrix() {
        let config = datafusion::config::ConfigOptions::default();

        let direct = CountWildcardToTimeIndexRule
            .analyze(count_star(source_plan("source")), &config)
            .unwrap();
        assert_count_argument_column(&direct, "source", "ts");

        let simple_alias = count_star(
            LogicalPlanBuilder::from(source_plan("source"))
                .alias("projected")
                .unwrap()
                .build()
                .unwrap(),
        );
        let simple_alias = CountWildcardToTimeIndexRule
            .analyze(simple_alias, &config)
            .unwrap();
        assert_count_argument_column(&simple_alias, "projected", "ts");

        let nested_alias = count_star(
            LogicalPlanBuilder::from(source_plan("source"))
                .alias("inner")
                .unwrap()
                .alias("outer")
                .unwrap()
                .build()
                .unwrap(),
        );
        let nested_alias = CountWildcardToTimeIndexRule
            .analyze(nested_alias, &config)
            .unwrap();
        assert_count_argument_column(&nested_alias, "outer", "ts");

        let nested_rename = count_star(
            LogicalPlanBuilder::from(source_plan("source"))
                .project(vec![col("ts").alias("renamed")])
                .unwrap()
                .alias("projected")
                .unwrap()
                .build()
                .unwrap(),
        );
        let nested_rename = CountWildcardToTimeIndexRule
            .analyze(nested_rename, &config)
            .unwrap();
        assert_count_argument_literal_one(&nested_rename);

        let nested_rename_with_payload_reorder = count_star(
            LogicalPlanBuilder::from(source_plan("source"))
                .project(vec![col("payload"), col("ts").alias("renamed")])
                .unwrap()
                .alias("projected")
                .unwrap()
                .build()
                .unwrap(),
        );
        let nested_rename_with_payload_reorder = CountWildcardToTimeIndexRule
            .analyze(nested_rename_with_payload_reorder, &config)
            .unwrap();
        assert_count_argument_literal_one(&nested_rename_with_payload_reorder);

        let multi_input = count_star(
            LogicalPlanBuilder::from(source_plan("left"))
                .cross_join(source_plan("right"))
                .unwrap()
                .build()
                .unwrap(),
        );
        let multi_input = CountWildcardToTimeIndexRule
            .analyze(multi_input, &config)
            .unwrap();
        assert_count_argument_literal_one(&multi_input);

        // The scan reads `payload` for the filter, so counting the time index would
        // read one more column.
        let filtered = count_star(
            LogicalPlanBuilder::from(source_plan("source"))
                .filter(col("payload").gt(lit(10i64)))
                .unwrap()
                .build()
                .unwrap(),
        );
        let filtered = CountWildcardToTimeIndexRule
            .analyze(filtered, &config)
            .unwrap();
        assert_count_argument_literal_one(&filtered);

        // `count(DISTINCT *)` counts distinct time index values, with or without a filter,
        // while a `count(DISTINCT 1)` written by the user is at most 1.
        let count_distinct_star = |input: LogicalPlan| {
            #[expect(deprecated)]
            let wildcard = Expr::Wildcard {
                qualifier: None,
                options: Default::default(),
            };
            let PlannerResult::Planned(count) = CountDistinctWildcardPlanner
                .plan_aggregate(RawAggregateExpr {
                    func: datafusion::functions_aggregate::count::count_udaf(),
                    args: vec![wildcard],
                    distinct: true,
                    filter: None,
                    order_by: vec![],
                    null_treatment: None,
                })
                .unwrap()
            else {
                panic!("expected count(DISTINCT *) to be planned");
            };
            LogicalPlanBuilder::from(input)
                .aggregate(Vec::<Expr>::new(), vec![count])
                .unwrap()
                .build()
                .unwrap()
        };
        let filtered_source = || {
            LogicalPlanBuilder::from(source_plan("source"))
                .filter(col("payload").gt(lit(10i64)))
                .unwrap()
                .build()
                .unwrap()
        };
        for input in [source_plan("source"), filtered_source()] {
            let distinct_star = CountWildcardToTimeIndexRule::resolve_count_distinct_wildcard(
                count_distinct_star(input),
            )
            .unwrap();
            assert_count_argument_column(&distinct_star, "source", "ts");
        }
        let multi_input_distinct_star =
            CountWildcardToTimeIndexRule::resolve_count_distinct_wildcard(count_distinct_star(
                LogicalPlanBuilder::from(source_plan("left"))
                    .cross_join(source_plan("right"))
                    .unwrap()
                    .build()
                    .unwrap(),
            ))
            .unwrap();
        assert_count_argument_literal_one(&multi_input_distinct_star);
        // The marker must not outlive SQL planning.
        assert_eq!(
            count_aggregate(&multi_input_distinct_star).func.as_ref(),
            count_udaf().as_ref()
        );

        let distinct_one = LogicalPlanBuilder::from(filtered_source())
            .aggregate(
                Vec::<Expr>::new(),
                vec![datafusion::functions_aggregate::expr_fn::count_distinct(
                    lit(1i64),
                )],
            )
            .unwrap()
            .build()
            .unwrap();
        let distinct_one = CountWildcardToTimeIndexRule
            .analyze(distinct_one, &config)
            .unwrap();
        assert_count_argument_literal_one(&distinct_one);

        // A limit keeps the count above the rows the frontend receives, so it needs a column.
        let limited = count_star(
            LogicalPlanBuilder::from(source_plan("source"))
                .filter(col("payload").gt(lit(10i64)))
                .unwrap()
                .limit(0, Some(2))
                .unwrap()
                .build()
                .unwrap(),
        );
        let limited = CountWildcardToTimeIndexRule
            .analyze(limited, &config)
            .unwrap();
        assert_count_argument_column(&limited, "source", "ts");

        // A window passes every row to the frontend, which needs a column to carry them.
        let window = LogicalPlanBuilder::from(source_plan("source"))
            .filter(col("payload").gt(lit(10i64)))
            .unwrap()
            .window(vec![Expr::from(WindowFunction::new(
                WindowFunctionDefinition::AggregateUDF(
                    datafusion::functions_aggregate::count::count_udaf(),
                ),
                vec![lit(1i64)],
            ))])
            .unwrap()
            .build()
            .unwrap();
        let window = CountWildcardToTimeIndexRule
            .analyze(window, &config)
            .unwrap();
        let LogicalPlan::Window(window) = &window else {
            panic!("expected window plan, got {window:?}");
        };
        let Expr::WindowFunction(function) = unwrap_aliases(&window.window_expr[0]) else {
            panic!("expected window function");
        };
        assert!(matches!(
            function.params.args.as_slice(),
            [Expr::Column(column)] if column.name == "ts"
        ));
    }

    #[test]
    fn projection_name_collision_falls_back_to_literal_one() {
        let before = count_star(
            LogicalPlanBuilder::from(source_plan("source"))
                .project(vec![col("payload").alias("ts")])
                .unwrap()
                .alias("projected")
                .unwrap()
                .build()
                .unwrap(),
        );

        let aggregate = aggregate_plan(&before);
        let field = aggregate
            .input
            .schema()
            .qualified_field_with_name(Some(&TableReference::bare("projected")), "ts")
            .unwrap();
        assert!(field.1.is_nullable());

        let after = CountWildcardToTimeIndexRule
            .analyze(before, &datafusion::config::ConfigOptions::default())
            .unwrap();
        assert_count_argument_literal_one(&after);
    }

    #[test]
    fn inner_aggregate_nullable_time_index_name_falls_back_to_literal_one() {
        let before = count_star(
            LogicalPlanBuilder::from(source_plan("source"))
                .aggregate(Vec::<Expr>::new(), vec![max(col("payload")).alias("ts")])
                .unwrap()
                .alias("aggregated")
                .unwrap()
                .build()
                .unwrap(),
        );

        let aggregate = aggregate_plan(&before);
        let field = aggregate
            .input
            .schema()
            .qualified_field_with_name(Some(&TableReference::bare("aggregated")), "ts")
            .unwrap();
        assert!(field.1.is_nullable());

        let after = CountWildcardToTimeIndexRule
            .analyze(before, &datafusion::config::ConfigOptions::default())
            .unwrap();
        assert_count_argument_literal_one(&after);
    }

    fn source_plan(table_name: &str) -> LogicalPlan {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("payload", ConcreteDataType::int64_datatype(), true),
        ]));
        let columns: Vec<VectorRef> = vec![
            Arc::new(TimestampMillisecondVector::from_slice([1, 2, 3])),
            Arc::new(Int64Vector::from(vec![Some(10), None, Some(30)])),
        ];
        let table = MemTable::table(
            table_name,
            RecordBatch::new(schema, columns).expect("test record batch must be valid"),
        );
        let source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(table),
        )));
        LogicalPlanBuilder::scan_with_filters(table_name, source, None, vec![])
            .unwrap()
            .build()
            .unwrap()
    }

    fn count_star(input: LogicalPlan) -> LogicalPlan {
        LogicalPlanBuilder::from(input)
            .aggregate(Vec::<Expr>::new(), vec![count_all()])
            .unwrap()
            .build()
            .unwrap()
    }

    fn count_aggregate(plan: &LogicalPlan) -> &AggregateFunction {
        let LogicalPlan::Aggregate(aggregate) = plan else {
            panic!("expected aggregate plan, got {plan:?}");
        };
        assert_eq!(1, aggregate.aggr_expr.len());
        let expr = unwrap_aliases(&aggregate.aggr_expr[0]);
        let Expr::AggregateFunction(count) = expr else {
            panic!("expected count aggregate, got {:?}", aggregate.aggr_expr[0]);
        };
        assert_eq!("count", count.func.name());
        count
    }

    fn unwrap_aliases(expr: &Expr) -> &Expr {
        match expr {
            Expr::Alias(alias) => unwrap_aliases(alias.expr.as_ref()),
            expr => expr,
        }
    }

    fn assert_count_argument_column(plan: &LogicalPlan, relation: &str, name: &str) {
        let count = count_aggregate(plan);
        let [Expr::Column(column)] = count.params.args.as_slice() else {
            panic!(
                "expected one column count argument, got {:?}",
                count.params.args
            );
        };
        assert_eq!(Some(TableReference::bare(relation)), column.relation);
        assert_eq!(name, column.name);
    }

    fn assert_count_argument_literal_one(plan: &LogicalPlan) {
        let count = count_aggregate(plan);
        assert!(matches!(
            count.params.args.as_slice(),
            [Expr::Literal(ScalarValue::Int64(Some(1)), _)]
        ));
    }

    fn aggregate_plan(plan: &LogicalPlan) -> &datafusion_expr::logical_plan::Aggregate {
        let LogicalPlan::Aggregate(aggregate) = plan else {
            panic!("expected aggregate plan, got {plan:?}");
        };
        aggregate
    }

    fn build_time_index_table(table_name: &str, schema_name: &str, catalog_name: &str) -> TableRef {
        let column_schemas = vec![
            ColumnSchema::new(
                "greptime_timestamp",
                ConcreteDataType::timestamp_nanosecond_datatype(),
                false,
            )
            .with_time_index(true),
        ];
        let schema = SchemaBuilder::try_from_columns(column_schemas)
            .unwrap()
            .build()
            .unwrap();
        let meta = TableMetaBuilder::new_external_table()
            .schema(Arc::new(schema))
            .next_column_id(1)
            .build()
            .unwrap();
        let info = TableInfoBuilder::new(table_name.to_string(), meta)
            .table_id(1)
            .table_version(0)
            .catalog_name(catalog_name)
            .schema_name(schema_name)
            .table_type(TableType::Base)
            .build()
            .unwrap();
        let data_source = Arc::new(DummyDataSource);
        Arc::new(Table::new(
            Arc::new(info),
            FilterPushDownType::Unsupported,
            data_source,
        ))
    }

    struct DummyDataSource;

    impl DataSource for DummyDataSource {
        fn get_stream(
            &self,
            _request: ScanRequest,
        ) -> Result<SendableRecordBatchStream, BoxedError> {
            Err(BoxedError::new(DummyDataSourceError))
        }
    }

    #[derive(Debug)]
    struct DummyDataSourceError;

    impl std::fmt::Display for DummyDataSourceError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "dummy data source error")
        }
    }

    impl std::error::Error for DummyDataSourceError {}

    impl StackError for DummyDataSourceError {
        fn debug_fmt(&self, _: usize, _: &mut Vec<String>) {}

        fn next(&self) -> Option<&dyn StackError> {
            None
        }
    }

    impl ErrorExt for DummyDataSourceError {
        fn status_code(&self) -> StatusCode {
            StatusCode::Internal
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }
}
