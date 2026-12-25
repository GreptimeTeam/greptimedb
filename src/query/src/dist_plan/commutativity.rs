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

use common_function::aggrs::aggr_wrapper::{
    StateMergeHelper, get_aggr_func, is_all_aggr_exprs_steppable,
};
use common_telemetry::debug;
use datafusion::error::Result as DfResult;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::expr::NullTreatment;
use datafusion_expr::{Expr, LogicalPlan, UserDefinedLogicalNode};
use promql::extension_plan::{
    EmptyMetric, FusedOutputFormat, FusedSeries, InstantManipulate, RangeManipulate,
    RawSeriesSource, SeriesDivide, SeriesNormalize,
};
use promql::native::plan::{
    AggregateStage, NativeExpr, paired_candidate_ranking, reads_across_series,
};
use promql::native::segment::{independent_scan_pair, region_local_segment};
use store_api::metric_engine_consts::DATA_SCHEMA_TSID_COLUMN_NAME;

use crate::dist_plan::MergeScanLogicalPlan;
use crate::dist_plan::analyzer::AliasMapping;
use crate::dist_plan::merge_sort::{MergeSortLogicalPlan, merge_sort_transformer};
use crate::promql::planner::native::{same_table_scans, shared_raw_source};

/// generate the upper aggregation plan that will execute on the frontend.
/// Basically a logical plan resembling the following:
/// Projection:
///     Aggregate:
///
/// from Aggregate
///
/// The upper Projection exists sole to make sure parent plan can recognize the output
/// of the upper aggregation plan.
pub fn step_aggr_to_upper_aggr(
    aggr_plan: &LogicalPlan,
) -> datafusion_common::Result<TransformerAction> {
    let LogicalPlan::Aggregate(input_aggr) = aggr_plan else {
        return Err(datafusion_common::DataFusionError::Plan(
            "step_aggr_to_upper_aggr only accepts Aggregate plan".to_string(),
        ));
    };
    if !is_all_aggr_exprs_steppable(&input_aggr.aggr_expr) {
        return Err(datafusion_common::DataFusionError::NotImplemented(format!(
            "Some aggregate expressions are not steppable in [{}]",
            input_aggr
                .aggr_expr
                .iter()
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }

    let step_aggr_plan = StateMergeHelper::split_aggr_node(input_aggr.clone())?;

    Ok(TransformerAction {
        extra_parent_plans: vec![step_aggr_plan.upper_merge],
        new_child_plan: Some(step_aggr_plan.lower_state),
    })
}

pub enum Commutativity {
    Commutative,
    PartialCommutative,
    ConditionalCommutative(Option<Transformer>),
    TransformedCommutative {
        /// Return plans from parent to child order
        transformer: StageTransformer,
    },
    NonCommutative,
    Unimplemented,
    /// For unrelated plans like DDL
    Unsupported,
}

pub struct Categorizer {}

impl Categorizer {
    pub fn check_plan(
        plan: &LogicalPlan,
        partition_cols: Option<AliasMapping>,
    ) -> DfResult<Commutativity> {
        // Subquery is treated separately in `inspect_plan_with_subquery`. To avoid rewrite the
        // "maybe rewritten" plan, stop the check here.
        if has_subquery(plan)? {
            return Ok(Commutativity::Unimplemented);
        }

        let partition_cols = partition_cols.unwrap_or_default();

        let comm = match plan {
            LogicalPlan::Projection(proj) => {
                for expr in &proj.expr {
                    let commutativity = Self::check_expr(expr);
                    if !matches!(commutativity, Commutativity::Commutative) {
                        return Ok(commutativity);
                    }
                }
                Commutativity::Commutative
            }
            LogicalPlan::Filter(filter) => Self::check_expr(&filter.predicate),
            LogicalPlan::Window(_) => Commutativity::Unimplemented,
            LogicalPlan::Aggregate(aggr) => {
                // The pinned Substrait codec drops IGNORE NULLS, so keep these aggregates on the frontend.
                if aggr.aggr_expr.iter().any(|expr| {
                    get_aggr_func(expr).is_some_and(|func| {
                        func.params.null_treatment == Some(NullTreatment::IgnoreNulls)
                    })
                }) {
                    return Ok(Commutativity::NonCommutative);
                }
                // The state/merge split maps each group expression to one output column,
                // which doesn't hold for grouping sets.
                let has_grouping_set = aggr
                    .group_expr
                    .iter()
                    .any(|expr| matches!(expr, Expr::GroupingSet(_)));
                let is_all_steppable =
                    !has_grouping_set && is_all_aggr_exprs_steppable(&aggr.aggr_expr);
                let matches_partition = Self::check_partition(&aggr.group_expr, &partition_cols);
                if !matches_partition && is_all_steppable {
                    debug!("Plan is steppable: {plan}");
                    return Ok(Commutativity::TransformedCommutative {
                        transformer: Arc::new(|plan: &LogicalPlan| {
                            debug!("Before Step optimize: {plan}");
                            step_aggr_to_upper_aggr(plan).inspect_err(|err| {
                                common_telemetry::error!("Failed to step aggregate plan: {err:?}");
                            })
                        }),
                    });
                }
                if !matches_partition {
                    return Ok(Commutativity::NonCommutative);
                }
                for expr in &aggr.aggr_expr {
                    let commutativity = Self::check_expr(expr);
                    if !matches!(commutativity, Commutativity::Commutative) {
                        return Ok(commutativity);
                    }
                }
                // all group by expressions are partition columns can push down, unless
                // another push down(including `Limit` or `Sort`) is already in progress(which will then prevent next cond commutative node from being push down).
                // TODO(discord9): This is a temporary solution(that works), a better description of
                // commutativity is needed under this situation.
                Commutativity::ConditionalCommutative(None)
            }
            LogicalPlan::Sort(_sort) => {
                if partition_cols.is_empty() {
                    return Ok(Commutativity::Commutative);
                }

                // sort plan needs to consider column priority
                // Change Sort to MergeSort which assumes the input streams are already sorted hence can be more efficient.
                Commutativity::ConditionalCommutative(Some(Arc::new(merge_sort_transformer)))
            }
            LogicalPlan::Join(_) => Commutativity::NonCommutative,
            LogicalPlan::Repartition(_) => {
                // unsupported? or non-commutative
                Commutativity::Unimplemented
            }
            LogicalPlan::Union(_) => Commutativity::Unimplemented,
            LogicalPlan::TableScan(_) => Commutativity::Commutative,
            LogicalPlan::EmptyRelation(_) => Commutativity::NonCommutative,
            LogicalPlan::Subquery(_) => Commutativity::Unimplemented,
            LogicalPlan::SubqueryAlias(_) => Commutativity::Commutative,
            LogicalPlan::Limit(limit) => {
                // Only execute `fetch` on remote nodes.
                // wait for https://github.com/apache/arrow-datafusion/pull/7669
                if partition_cols.is_empty() && limit.fetch.is_some() {
                    Commutativity::Commutative
                } else if limit.skip.is_none() && limit.fetch.is_some() {
                    Commutativity::PartialCommutative
                } else {
                    Commutativity::Unimplemented
                }
            }
            LogicalPlan::Extension(extension) => {
                Self::check_extension_plan(extension.node.as_ref() as _, &partition_cols)
            }
            LogicalPlan::Distinct(_) => {
                if partition_cols.is_empty() {
                    Commutativity::Commutative
                } else {
                    Commutativity::PartialCommutative
                }
            }
            LogicalPlan::Unnest(_) => Commutativity::Commutative,
            LogicalPlan::Statement(_) => Commutativity::Unsupported,
            LogicalPlan::Values(_) => Commutativity::Unsupported,
            LogicalPlan::Explain(_) => Commutativity::Unsupported,
            LogicalPlan::Analyze(_) => Commutativity::Unsupported,
            LogicalPlan::DescribeTable(_) => Commutativity::Unsupported,
            LogicalPlan::Dml(_) => Commutativity::Unsupported,
            LogicalPlan::Ddl(_) => Commutativity::Unsupported,
            LogicalPlan::Copy(_) => Commutativity::Unsupported,
            LogicalPlan::RecursiveQuery(_) => Commutativity::Unsupported,
        };

        Ok(comm)
    }

    pub fn check_extension_plan(
        plan: &dyn UserDefinedLogicalNode,
        partition_cols: &AliasMapping,
    ) -> Commutativity {
        match plan.name() {
            name if name == SeriesDivide::name() => {
                let series_divide = plan.as_any().downcast_ref::<SeriesDivide>().unwrap();
                // Metric engine `__tsid` uniquely identifies a time-series. Treat a series divide
                // that keys by `__tsid` as commutative across regions so it can be pushed down.
                if series_divide
                    .tags()
                    .iter()
                    .any(|tag| tag == DATA_SCHEMA_TSID_COLUMN_NAME)
                {
                    return Commutativity::Commutative;
                }

                let tags = series_divide.tags().iter().collect::<HashSet<_>>();

                for all_alias in partition_cols.values() {
                    let all_alias = all_alias.iter().map(|c| &c.name).collect::<HashSet<_>>();
                    if tags.intersection(&all_alias).count() == 0 {
                        return Commutativity::NonCommutative;
                    }
                }

                Commutativity::Commutative
            }
            name if name == FusedSeries::name() => {
                let fused = plan.as_any().downcast_ref::<FusedSeries>().unwrap();
                if fused.is_canonical_producer() {
                    // A canonical producer merges the pieces of one label set that its own input
                    // partitions hold, and its physical canonical router collects those pieces from
                    // exactly those partitions. A region holds only part of a label set, so a
                    // producer there would answer a label set from one region's share whenever the
                    // pieces are spread. Nothing below the node changes that: a canonical cut wraps
                    // its inputs in sources independently of how the scan was chosen, so the shape
                    // is not a placement proof. The per-series rules below are not consulted: they
                    // describe what a node computes, not where the pieces of a label set are.
                    return Commutativity::NonCommutative;
                }
                // The raw-series reader supports one scan, the shared source over one scan, or an
                // independent pair of scans over one table. This classification is for
                // region-local execution only.
                let root = fused.tree().root();
                let children = fused.children();
                // A shared discovered source a route proof admitted binds several metric names over
                // its one scan and names every chunk it reads, so a producer over it binds no name
                // of its own. An unadmitted one is read above the regions, where every region's
                // answer arrives, and a producer over it would name nothing there.
                let shared = matches!(children, [child] if shared_raw_source(child).is_some());
                if children.len() == 1 {
                    if !shared && !matches!(children[0], LogicalPlan::TableScan(_)) {
                        return Commutativity::NonCommutative;
                    }
                } else if !same_table_scans(children) || !independent_scan_pair(root) {
                    return Commutativity::NonCommutative;
                }
                let binding = fused.binding();
                if binding.metric_name.is_none() && !shared {
                    return Commutativity::NonCommutative;
                }
                // A `Partial` root is safe below the region boundary only when its prefix itself
                // reads per-series work. Do not rely on split admission here: hand-built trees can
                // put a whole-vector operation below the aggregate. The `Final` half above the
                // exchange is not classified here because its input is the exchange, not a scan.
                let partial = matches!(
                    &root.expr,
                    NativeExpr::Aggregate { input, op }
                        if op.stage == AggregateStage::Partial && !reads_across_series(input)
                );
                // A gather of one raw scan does not establish region-global ownership. Cross-series
                // consumers need their existing split or frontend placement. An isolated candidate
                // ranking is not provable from its tree alone: the analyzer checks its pairing with
                // a global ranking before admitting it.
                if !region_local_segment(root) && !partial {
                    return Commutativity::NonCommutative;
                }

                // The multi-scan exception describes only in-process, same-table region-local
                // execution. It is not a claim that matching is globally commutative across regions.
                Commutativity::Commutative
            }
            // A region answers its own series of one table, which is what the node above the merge
            // scans reads from every region.
            name if name == RawSeriesSource::name() => {
                if matches!(plan.inputs().as_slice(), [LogicalPlan::TableScan(_)]) {
                    Commutativity::Commutative
                } else {
                    Commutativity::NonCommutative
                }
            }
            name if name == SeriesNormalize::name()
                || name == InstantManipulate::name()
                || name == RangeManipulate::name() =>
            {
                // They should always follows Series Divide.
                // Either all commutative or all non-commutative (which will be blocked by SeriesDivide).
                Commutativity::Commutative
            }
            name if name == EmptyMetric::name()
                || name == MergeScanLogicalPlan::name()
                || name == MergeSortLogicalPlan::name() =>
            {
                Commutativity::Unimplemented
            }
            _ => Commutativity::Unsupported,
        }
    }

    pub fn check_expr(expr: &Expr) -> Commutativity {
        #[allow(deprecated)]
        match expr {
            Expr::Column(_)
            | Expr::ScalarVariable(_, _)
            | Expr::Literal(_, _)
            | Expr::BinaryExpr(_)
            | Expr::Not(_)
            | Expr::IsNotNull(_)
            | Expr::IsNull(_)
            | Expr::IsTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsNotTrue(_)
            | Expr::IsNotFalse(_)
            | Expr::Negative(_)
            | Expr::Between(_)
            | Expr::Exists(_)
            | Expr::InList(_)
            | Expr::Like(_)
            | Expr::Case(_) => Commutativity::Commutative,
            // Annotation collection must not affect distribution. Keep scalar UDFs pushdownable;
            // TODO: Preserve datanode PromQL annotations through plan decoding, return them in
            // Flight stream metadata, and merge them on the frontend.
            Expr::ScalarFunction(_) => Commutativity::Commutative,
            Expr::AggregateFunction(_udaf) => Commutativity::Commutative,

            Expr::SimilarTo(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotUnknown(_)
            | Expr::WindowFunction(_)
            | Expr::InSubquery(_)
            | Expr::ScalarSubquery(_)
            | Expr::HigherOrderFunction(_)
            | Expr::Lambda(_)
            | Expr::LambdaVariable(_)
            | Expr::Wildcard { .. } => Commutativity::Unimplemented,

            Expr::Alias(alias) => Self::check_expr(&alias.expr),
            Expr::Cast(cast) => Self::check_expr(&cast.expr),
            Expr::TryCast(try_cast) => Self::check_expr(&try_cast.expr),

            Expr::Unnest(_)
            | Expr::GroupingSet(_)
            | Expr::Placeholder(_)
            | Expr::OuterReferenceColumn(_, _)
            | Expr::SetComparison(_) => Commutativity::Unimplemented,
        }
    }

    /// Return true if the given expr and partition cols satisfied the rule.
    /// In this case the plan can be treated as fully commutative.
    ///
    /// So only if every partition column is itself one of `exprs`, return true.
    /// Otherwise return false.
    ///
    /// An expression that only references a partition column, like `substr(host, 3, 1)`
    /// or `k % 2`, doesn't count: it can put rows from different partitions into the same
    /// group.
    fn check_partition(exprs: &[Expr], partition_cols: &AliasMapping) -> bool {
        let group_cols = exprs
            .iter()
            .filter_map(|expr| {
                let mut expr = expr;
                while let Expr::Alias(alias) = expr {
                    expr = &alias.expr;
                }
                match expr {
                    Expr::Column(column) => Some(column.name.clone()),
                    _ => None,
                }
            })
            .collect::<HashSet<_>>();
        for all_alias in partition_cols.values() {
            let all_alias = all_alias
                .iter()
                .map(|c| c.name.clone())
                .collect::<HashSet<_>>();
            // check if group columns intersect with all alias of partition columns
            // is empty, if it's empty, not all partition columns show up in `exprs`
            if group_cols.intersection(&all_alias).count() == 0 {
                return false;
            }
        }

        true
    }
}

/// Whether `candidate` is the isolated candidate of the global ranking `parent`.
///
/// The candidate's expression shape alone is not a placement proof: it must publish an evaluated
/// series frame to a parent fused ranking consuming it as its only input and ranking the same
/// fixed `topk` or `bottomk` over that frame, with the same direction, grouping and `k`. A ranking
/// without this direct paired parent stays non-commutative.
pub(crate) fn paired_isolated_candidate(candidate: &LogicalPlan, parent: &LogicalPlan) -> bool {
    let (LogicalPlan::Extension(candidate_ext), LogicalPlan::Extension(parent_ext)) =
        (candidate, parent)
    else {
        return false;
    };
    let Some(candidate_fused) = candidate_ext.node.as_any().downcast_ref::<FusedSeries>() else {
        return false;
    };
    let Some(parent_fused) = parent_ext.node.as_any().downcast_ref::<FusedSeries>() else {
        return false;
    };
    if candidate_fused.is_canonical_producer()
        || parent_fused.is_canonical_producer()
        || candidate_fused.format() != FusedOutputFormat::SeriesFrame
        || candidate_fused.binding().metric_name.is_none()
    {
        return false;
    }
    let [table_scan] = candidate_fused.children() else {
        return false;
    };
    if !matches!(table_scan, LogicalPlan::TableScan(_)) {
        return false;
    }
    let [child] = parent_fused.children() else {
        return false;
    };
    let LogicalPlan::Extension(child_ext) = child else {
        return false;
    };
    let Some(child_fused) = child_ext.node.as_any().downcast_ref::<FusedSeries>() else {
        return false;
    };
    child_fused == candidate_fused
        && paired_candidate_ranking(candidate_fused.tree().root(), parent_fused.tree().root())
}

/// Whether `fused` is a bare multi-scan node over one table that the analyzer places in a region.
///
/// Such a node matches its scans independently, so it is correct only when one region owns every
/// row.
pub(crate) fn requires_single_region_route(fused: &FusedSeries) -> bool {
    fused.children().len() > 1
        && matches!(
            Categorizer::check_extension_plan(fused, &AliasMapping::default()),
            Commutativity::Commutative
        )
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::time::{Duration, UNIX_EPOCH};

    use datafusion::arrow::datatypes::{
        DataType as ArrowDataType, Field, TimeUnit as ArrowTimeUnit,
    };
    use datafusion::common::{DFSchema, DFSchemaRef};
    use datafusion::datasource::DefaultTableSource;
    use datafusion_common::Column;
    use datafusion_common::config::ConfigOptions;
    use datafusion_expr::LogicalPlanBuilder;
    use datafusion_expr::expr::ScalarFunction;
    use datafusion_expr::{Extension, LogicalPlan, UserDefinedLogicalNodeCore};
    use datafusion_functions::core::coalesce;
    use datafusion_optimizer::analyzer::AnalyzerRule;
    use datatypes::series::SeriesOrdering;
    use datatypes::series::aggregate_state::{AggregateStateKind, StateComponent};
    use datatypes::series::samples::{FieldSpec, SeriesSchema};
    use promql::extension_plan::FieldKind;
    use promql::extension_plan::{FusedSeries, FusedSeriesBinding, RawSeriesSource};
    use promql::functions::{
        NativeHistogramDrop, NativeHistogramFraction, NativeHistogramQuantile,
    };
    use promql::native::plan::{
        AggregateKind, AggregateStage, AggregateStateSchema, BoundAggregate, BoundInput, Grouping,
        NativeExpr, NativeNode, NativeTree, NativeType,
    };
    use promql_parser::parser;
    use store_api::storage::RegionId;
    use substrait::{DFLogicalSubstraitConvertor, SubstraitPlan};

    use super::*;
    use crate::dist_plan::DistPlannerAnalyzer;
    use crate::optimizer::test_util::mock_table_provider;
    use crate::promql::native_compile::{compile, compile_selectors, statement_grid};
    use crate::promql::planner::native::requires_whole_series_route;
    use crate::query_engine::DefaultSerializer;

    #[test]
    fn series_divide_by_tsid_is_commutative() {
        let input = LogicalPlanBuilder::empty(false).build().unwrap();
        let series_divide = SeriesDivide::new(
            vec![DATA_SCHEMA_TSID_COLUMN_NAME.to_string()],
            "ts".to_string(),
            input,
        );

        let partition_cols: AliasMapping = BTreeMap::from([(
            "some_partition_col".to_string(),
            BTreeSet::from([Column::from_name("some_partition_col")]),
        )]);

        let commutativity = Categorizer::check_extension_plan(&series_divide, &partition_cols);
        assert!(matches!(commutativity, Commutativity::Commutative));
    }

    #[test]
    fn annotated_histogram_helpers_do_not_block_pushdown() {
        for udf in [
            NativeHistogramQuantile::scalar_udf(),
            NativeHistogramFraction::scalar_udf(),
            NativeHistogramDrop::warning_bool_false_udf(String::new(), None),
        ] {
            let helper = Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(udf), vec![]));
            let expr = Expr::ScalarFunction(ScalarFunction::new_udf(coalesce(), vec![helper]));
            assert!(matches!(
                Categorizer::check_expr(&expr),
                Commutativity::Commutative
            ));
        }
    }

    /// The statement one `FusedSeries` test node is bound to.
    fn native_statement() -> promql_parser::parser::EvalStmt {
        promql_parser::parser::EvalStmt {
            expr: parser::parse("some_metric").unwrap(),
            start: UNIX_EPOCH,
            end: UNIX_EPOCH
                .checked_add(Duration::from_secs(100_000))
                .unwrap(),
            interval: Duration::from_secs(5),
            lookback_delta: Duration::from_secs(1),
        }
    }

    /// A `FusedSeries` node over `input`, bound to the tree a bare selector compiles to.
    ///
    /// The tree is the simplest shape the compiler accepts, because what these tests change is
    /// where the node may be placed, not what it computes.
    pub(crate) fn fused_series_plan(input: LogicalPlan) -> LogicalPlan {
        fused_series_plan_named(input, Some("some_metric"))
    }

    fn fused_pair_plan(left: LogicalPlan, right: LogicalPlan) -> LogicalPlan {
        let mut stmt = native_statement();
        stmt.expr =
            parser::parse("some_metric{k0=\"left\"} + ignoring(k0) some_metric{k0=\"right\"}")
                .unwrap();
        let series_schema = Arc::new(SeriesSchema {
            fields: Arc::from([FieldSpec { name: "v0".into() }]),
            eval_grid: None,
        });
        let tree = compile_selectors(
            &stmt,
            &|_| Ok(Arc::clone(&series_schema)),
            SeriesOrdering::Contiguous,
            Some(FieldKind::Float),
        )
        .unwrap()
        .tree;
        let binding = FusedSeriesBinding {
            grid: statement_grid(&stmt).unwrap(),
            time_index: "ts".to_string(),
            tags: vec!["keep".to_string(), "k0".to_string()],
            metric_name: Some(Arc::from("some_metric")),
        };
        let output_schema: DFSchemaRef = Arc::new(
            DFSchema::new_with_metadata(
                vec![(
                    None,
                    Arc::new(Field::new("v0", ArrowDataType::Float64, true)),
                )],
                Default::default(),
            )
            .unwrap(),
        );
        LogicalPlan::Extension(Extension {
            node: Arc::new(
                FusedSeries::try_new(
                    Arc::from("some_metric{k0=\"left\"} + ignoring(k0) some_metric{k0=\"right\"}"),
                    tree,
                    binding,
                    vec![left, right],
                    output_schema,
                )
                .unwrap(),
            ),
        })
    }

    /// The same node, with the metric name it binds chosen by the caller.
    fn fused_series_plan_named(input: LogicalPlan, metric_name: Option<&str>) -> LogicalPlan {
        let stmt = native_statement();
        let series_schema = Arc::new(SeriesSchema {
            fields: Arc::from([FieldSpec { name: "v0".into() }]),
            eval_grid: None,
        });
        let tree = compile(
            &stmt,
            Arc::clone(&series_schema),
            SeriesOrdering::KeyThenTime,
        )
        .unwrap();
        let binding = FusedSeriesBinding {
            grid: statement_grid(&stmt).unwrap(),
            time_index: "ts".to_string(),
            tags: Vec::new(),
            metric_name: metric_name.map(Arc::from),
        };
        let output_schema: DFSchemaRef = Arc::new(
            DFSchema::new_with_metadata(
                vec![
                    (
                        None,
                        Arc::new(Field::new("v0", ArrowDataType::Float64, true)),
                    ),
                    (
                        None,
                        Arc::new(Field::new(
                            "ts",
                            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                            false,
                        )),
                    ),
                ],
                Default::default(),
            )
            .unwrap(),
        );

        LogicalPlan::Extension(Extension {
            node: Arc::new(
                FusedSeries::try_new(
                    Arc::from("some_metric"),
                    tree,
                    binding,
                    vec![input],
                    output_schema,
                )
                .unwrap(),
            ),
        })
    }

    /// A canonical producer of `some_metric` over `input`.
    ///
    /// The tree says what the compiler says at a canonical boundary - one evaluated vector merged by
    /// canonical label set - and the `Merge` root is what marks the node as the producer of that
    /// collection. The children are exactly what the caller supplies, so a test can hand the node
    /// the region's own scan and ask where such a node may run.
    fn canonical_producer_plan(input: LogicalPlan) -> LogicalPlan {
        let stmt = native_statement();
        let grid = statement_grid(&stmt).unwrap();
        let evaluated = NativeType::Samples(Arc::new(SeriesSchema {
            fields: Arc::from([FieldSpec { name: "v0".into() }]),
            eval_grid: Some(Arc::clone(&grid)),
        }));
        let merge = NativeNode {
            expr: NativeExpr::Merge {
                input: Box::new(NativeNode {
                    expr: NativeExpr::Input(BoundInput {
                        output: evaluated.clone(),
                        source_index: 0,
                        ordering: SeriesOrdering::KeyThenTime,
                        time_unit: Default::default(),
                    }),
                    output: evaluated.clone(),
                }),
            },
            output: evaluated,
        };
        let binding = FusedSeriesBinding {
            grid,
            time_index: "ts".to_string(),
            tags: Vec::new(),
            metric_name: Some(Arc::from("some_metric")),
        };
        let tree = NativeTree::try_new(merge).unwrap();
        LogicalPlan::Extension(Extension {
            node: Arc::new(
                FusedSeries::try_new_canonical_producer(
                    Arc::from("some_metric"),
                    tree,
                    binding,
                    vec![input],
                )
                .unwrap(),
            ),
        })
    }

    /// The region's own view of the metric's table: a scan whose provider is the region provider.
    pub(crate) fn table_scan_plan() -> LogicalPlan {
        let provider = mock_table_provider(RegionId::new(1, 1));
        LogicalPlanBuilder::scan(
            "some_metric",
            Arc::new(DefaultTableSource::new(Arc::new(provider))),
            None,
        )
        .unwrap()
        .build()
        .unwrap()
    }

    fn table_scan_plan_with_filter(value: &str) -> LogicalPlan {
        let LogicalPlan::TableScan(mut scan) = table_scan_plan() else {
            unreachable!();
        };
        scan.filters
            .push(datafusion_expr::col("k0").eq(datafusion_expr::lit(value)));
        LogicalPlan::TableScan(scan)
    }

    /// A `RawSeriesSource` adapter over `input`, with the label-set merge chosen by the caller.
    pub(crate) fn raw_source_plan(input: LogicalPlan, merges_label_sets: bool) -> LogicalPlan {
        let mut source = RawSeriesSource::try_new(
            Arc::from("some_metric"),
            vec!["host".to_string()],
            vec!["v0".to_string()],
            input,
        )
        .unwrap();
        if merges_label_sets {
            source = source.with_label_set_merge();
        }
        LogicalPlan::Extension(Extension {
            node: Arc::new(source),
        })
    }

    /// The source a shared discovered selector reads `input` through: two logical metrics bound
    /// over the one scan, which the source names per chunk once a route proof admits it.
    fn shared_source_plan(
        input: LogicalPlan,
        merges_label_sets: bool,
        names_from_scan: bool,
    ) -> LogicalPlan {
        let mut source = RawSeriesSource::try_new_with_bindings(
            vec![
                (1024, Arc::from("some_metric")),
                (1025, Arc::from("other_metric")),
            ],
            vec!["__name__".to_string(), "host".to_string()],
            vec!["v0".to_string()],
            input,
        )
        .unwrap();
        if merges_label_sets {
            source = source.with_label_set_merge();
        }
        if names_from_scan {
            source = source.with_names_from_scan();
        }
        LogicalPlan::Extension(Extension {
            node: Arc::new(source),
        })
    }

    fn holds_fused_series(plan: &LogicalPlan) -> bool {
        if let LogicalPlan::Extension(extension) = plan
            && extension.node.as_any().is::<FusedSeries>()
        {
            return true;
        }
        plan.inputs().into_iter().any(holds_fused_series)
    }

    /// An extension node with no `ExtensionSerializer` branch: neither one under its own name nor
    /// one it shares, since the serializer lists names and not shapes. It stands in for the nodes
    /// that cannot reach a region as bytes for their own reasons, which the encoding gate must keep
    /// honouring. The categorizer refuses it, as it refuses every name it does not know.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct UnserializableNode {
        input: LogicalPlan,
        schema: DFSchemaRef,
    }

    impl PartialOrd for UnserializableNode {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
            let ordering = self.input.partial_cmp(&other.input);
            match ordering {
                Some(std::cmp::Ordering::Equal) if self.schema != other.schema => None,
                ordering => ordering,
            }
        }
    }

    impl UnserializableNode {
        fn new(input: LogicalPlan) -> Self {
            let schema = input.schema().clone();
            Self { input, schema }
        }
    }

    impl UserDefinedLogicalNodeCore for UnserializableNode {
        fn name(&self) -> &str {
            "UnserializableNode"
        }

        fn inputs(&self) -> Vec<&LogicalPlan> {
            vec![&self.input]
        }

        fn schema(&self) -> &DFSchemaRef {
            &self.schema
        }

        fn expressions(&self) -> Vec<Expr> {
            vec![]
        }

        fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "UnserializableNode")
        }

        fn with_exprs_and_inputs(
            &self,
            _exprs: Vec<Expr>,
            mut inputs: Vec<LogicalPlan>,
        ) -> DfResult<Self> {
            Ok(Self::new(inputs.swap_remove(0)))
        }
    }

    /// The plan that node builds over `input`.
    fn unserializable_plan(input: LogicalPlan) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(UnserializableNode::new(input)),
        })
    }

    fn holds_unserializable_node(plan: &LogicalPlan) -> bool {
        if let LogicalPlan::Extension(extension) = plan
            && extension.node.as_any().is::<UnserializableNode>()
        {
            return true;
        }
        plan.inputs().into_iter().any(holds_unserializable_node)
    }

    fn holds_table_scan(plan: &LogicalPlan) -> bool {
        if matches!(plan, LogicalPlan::TableScan(_)) {
            return true;
        }
        plan.inputs().into_iter().any(holds_table_scan)
    }

    /// The merge scan `plan` is, if it is one.
    fn as_merge_scan(plan: &LogicalPlan) -> Option<&MergeScanLogicalPlan> {
        if let LogicalPlan::Extension(extension) = plan {
            extension
                .node
                .as_any()
                .downcast_ref::<MergeScanLogicalPlan>()
        } else {
            None
        }
    }

    /// The first merge scan in `plan`'s visible tree. A merge scan's remote input is not one of its
    /// children, so this does not look into one.
    fn first_merge_scan(plan: &LogicalPlan) -> Option<&MergeScanLogicalPlan> {
        if let Some(merge_scan) = as_merge_scan(plan) {
            return Some(merge_scan);
        }
        plan.inputs().into_iter().find_map(first_merge_scan)
    }

    fn analyze(analyzer: DistPlannerAnalyzer, plan: LogicalPlan) -> LogicalPlan {
        analyzer.analyze(plan, &ConfigOptions::default()).unwrap()
    }

    fn analyzed(analyzer: DistPlannerAnalyzer, plan: LogicalPlan) -> DfResult<LogicalPlan> {
        analyzer.analyze(plan, &ConfigOptions::default())
    }

    /// Whether the remote input of any merge scan in `plan` holds a node `wanted` accepts.
    fn any_remote_input_holds(plan: &LogicalPlan, wanted: fn(&LogicalPlan) -> bool) -> bool {
        let mut holds = false;
        plan.apply(|node| {
            if let Some(merge_scan) = as_merge_scan(node) {
                holds |= wanted(merge_scan.input());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        holds
    }

    #[test]
    fn fused_series_over_its_scan_is_commutative() {
        let plan = fused_series_plan(table_scan_plan());

        assert!(matches!(
            Categorizer::check_plan(&plan, None).unwrap(),
            Commutativity::Commutative
        ));
    }

    /// A complete `topk` over one bare scan has no paired global ranking above it, so it must not
    /// commute to the regions: two regions ranking their own series separately could emit both a
    /// 10 and a 9 instead of only the global 10.
    #[test]
    fn plain_topk_without_a_paired_global_rank_is_not_commutative() {
        let mut stmt = native_statement();
        stmt.expr = parser::parse("topk(1, some_metric)").unwrap();
        let series_schema = Arc::new(SeriesSchema {
            fields: Arc::from([FieldSpec { name: "v0".into() }]),
            eval_grid: None,
        });
        let tree = compile_selectors(
            &stmt,
            &|_| Ok(Arc::clone(&series_schema)),
            SeriesOrdering::Contiguous,
            Some(FieldKind::Float),
        )
        .unwrap()
        .tree;
        let output_schema: DFSchemaRef = Arc::new(
            DFSchema::new_with_metadata(
                vec![
                    (
                        None,
                        Arc::new(Field::new("v0", ArrowDataType::Float64, true)),
                    ),
                    (
                        None,
                        Arc::new(Field::new(
                            "ts",
                            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                            false,
                        )),
                    ),
                ],
                Default::default(),
            )
            .unwrap(),
        );
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(
                FusedSeries::try_new(
                    Arc::from("topk(1, some_metric)"),
                    tree,
                    FusedSeriesBinding {
                        grid: statement_grid(&stmt).unwrap(),
                        time_index: "ts".to_string(),
                        tags: Vec::new(),
                        metric_name: Some(Arc::from("some_metric")),
                    },
                    vec![table_scan_plan()],
                    output_schema,
                )
                .unwrap(),
            ),
        });
        assert!(matches!(
            Categorizer::check_plan(&plan, None).unwrap(),
            Commutativity::NonCommutative
        ));
        let analyzed = analyze(DistPlannerAnalyzer::default(), plan);
        assert!(
            !any_remote_input_holds(&analyzed, |plan| {
                matches!(plan, LogicalPlan::Extension(extension) if extension.node.as_any().is::<FusedSeries>())
            }),
            "the unpaired ranking must stay above the regions: {analyzed}"
        );
    }

    /// A fused node over a raw source stays above the regions: only a bare scan, or the shared
    /// source that names its own chunks over one, is a region-local input.
    #[test]
    fn fused_series_over_raw_source_is_not_commutative() {
        for merges_label_sets in [false, true] {
            let plan = fused_series_plan(raw_source_plan(table_scan_plan(), merges_label_sets));
            assert!(matches!(
                Categorizer::check_plan(&plan, None).unwrap(),
                Commutativity::NonCommutative
            ));
            let analyzed_plan = analyze(DistPlannerAnalyzer::default(), plan);
            assert!(
                !any_remote_input_holds(&analyzed_plan, holds_fused_series),
                "merges_label_sets={merges_label_sets}: {analyzed_plan}"
            );
        }
        // A shared source that merges one label set across regions is no region-local input
        // either: the merge has to see every region's answer of the set.
        let merging =
            fused_series_plan_named(shared_source_plan(table_scan_plan(), true, true), None);
        assert!(matches!(
            Categorizer::check_plan(&merging, None).unwrap(),
            Commutativity::NonCommutative
        ));
    }

    /// A canonical producer over a raw source stays above the regions, and a fused pair reads
    /// only bare scans.
    #[test]
    fn canonical_producer_and_fused_pair_over_raw_sources_stay_on_the_frontend() {
        let canonical = canonical_producer_plan(raw_source_plan(table_scan_plan(), false));
        assert!(matches!(
            Categorizer::check_plan(&canonical, None).unwrap(),
            Commutativity::NonCommutative
        ));

        let pair = fused_pair_plan(
            raw_source_plan(table_scan_plan(), false),
            raw_source_plan(table_scan_plan(), false),
        );
        let LogicalPlan::Extension(extension) = pair else {
            unreachable!();
        };
        assert!(matches!(
            Categorizer::check_extension_plan(extension.node.as_ref(), &AliasMapping::default()),
            Commutativity::NonCommutative
        ));
    }

    /// The region builds the node from the scan's own raw-series entrypoint, so an input that is
    /// not that scan leaves the node with nothing to read where it would be placed.
    #[test]
    fn fused_series_over_anything_but_a_scan_is_not_commutative() {
        let scan = table_scan_plan();
        let input = LogicalPlanBuilder::from(scan)
            .filter(datafusion_expr::col("k0").eq(datafusion_expr::lit("a")))
            .unwrap()
            .build()
            .unwrap();
        let plan = fused_series_plan(input);

        assert!(matches!(
            Categorizer::check_plan(&plan, None).unwrap(),
            Commutativity::NonCommutative
        ));
    }

    /// The region asks the scan for one named metric's series, so a node over a bare scan that
    /// binds no name cannot be built there.
    #[test]
    fn fused_series_that_binds_no_metric_name_is_not_commutative() {
        let plan = fused_series_plan_named(table_scan_plan(), None);

        assert!(matches!(
            Categorizer::check_plan(&plan, None).unwrap(),
            Commutativity::NonCommutative
        ));
    }

    /// A canonical producer never runs in a region, whatever its children look like: its router
    /// collects the pieces of one label set from exactly the partitions the producer runs on, and a
    /// region holds only part of a label set. A bare scan, or a shared source over one, underneath
    /// does not on its own admit the producer, so the node stays above the regions with its router.
    #[test]
    fn a_canonical_producer_is_not_commutative_even_over_a_bare_scan() {
        for input in [
            table_scan_plan(),
            shared_source_plan(table_scan_plan(), false, true),
        ] {
            let plan = canonical_producer_plan(input);
            let LogicalPlan::Extension(extension) = &plan else {
                unreachable!();
            };
            assert!(matches!(
                Categorizer::check_extension_plan(
                    extension.node.as_ref(),
                    &AliasMapping::default()
                ),
                Commutativity::NonCommutative
            ));
            assert!(matches!(
                Categorizer::check_plan(&plan, None).unwrap(),
                Commutativity::NonCommutative
            ));
        }
    }

    /// A tree built by something other than the compiler can hold a node that folds several
    /// series. The check is a property of the tree, so it is exercised on the node itself: the
    /// compiler emits no such node today, and nothing else would build a tree containing one.
    #[test]
    fn a_tree_that_folds_across_series_is_not_per_series() {
        let raw = NativeType::Samples(Arc::new(SeriesSchema {
            fields: Arc::from([FieldSpec { name: "v0".into() }]),
            eval_grid: None,
        }));
        let input = NativeNode {
            expr: NativeExpr::Input(BoundInput {
                output: raw.clone(),
                source_index: 0,
                ordering: SeriesOrdering::KeyThenTime,
                time_unit: Default::default(),
            }),
            output: raw,
        };
        let group = Grouping::By(Arc::from(["k0".into()]));
        let aggregate = NativeNode {
            expr: NativeExpr::Aggregate {
                input: Box::new(input),
                op: BoundAggregate {
                    kind: AggregateKind::Sum,
                    group: group.clone(),
                    stage: AggregateStage::Partial,
                    field_kind: FieldKind::Float,
                },
            },
            output: NativeType::AggregateState(Arc::new(AggregateStateSchema {
                group,
                kind: AggregateStateKind::Sum,
                components: Arc::from([StateComponent::Value, StateComponent::Compensation]),
                accumulators: Arc::from([]),
                grid: statement_grid(&native_statement()).unwrap(),
            })),
        };
        assert!(reads_across_series(&aggregate));

        // The same walk over what the compiler emits stays per-series.
        let single_selector = compile(
            &native_statement(),
            Arc::new(SeriesSchema {
                fields: Arc::from([FieldSpec { name: "v0".into() }]),
                eval_grid: None,
            }),
            SeriesOrdering::KeyThenTime,
        )
        .unwrap();
        assert!(!reads_across_series(single_selector.root()));
    }

    #[test]
    fn same_table_two_scan_fused_pair_is_region_local_commutative() {
        let pair = fused_pair_plan(
            table_scan_plan_with_filter("left"),
            table_scan_plan_with_filter("right"),
        );
        let LogicalPlan::Extension(extension) = pair else {
            unreachable!();
        };
        assert!(matches!(
            Categorizer::check_extension_plan(extension.node.as_ref(), &AliasMapping::default()),
            Commutativity::Commutative
        ));

        let other_table = LogicalPlanBuilder::scan(
            "other_metric",
            Arc::new(DefaultTableSource::new(Arc::new(mock_table_provider(
                RegionId::new(1, 1),
            )))),
            None,
        )
        .unwrap()
        .build()
        .unwrap();
        let pair = fused_pair_plan(table_scan_plan_with_filter("left"), other_table);
        let LogicalPlan::Extension(extension) = pair else {
            unreachable!();
        };
        assert!(matches!(
            Categorizer::check_extension_plan(extension.node.as_ref(), &AliasMapping::default()),
            Commutativity::NonCommutative
        ));
    }

    /// Two tables are two regions: the pair stays above them and each table's raw source rides
    /// in a merge scan of its own.
    #[test]
    fn cross_table_pair_runs_above_one_merge_scan_per_table() {
        let source = |scan: LogicalPlan, metric: &str| {
            LogicalPlan::Extension(Extension {
                node: Arc::new(
                    RawSeriesSource::try_new(
                        Arc::from(metric),
                        vec!["host".to_string()],
                        vec!["v0".to_string()],
                        scan,
                    )
                    .unwrap(),
                ),
            })
        };
        let other_table = LogicalPlanBuilder::scan(
            "other_metric",
            Arc::new(DefaultTableSource::new(Arc::new(mock_table_provider(
                RegionId::new(2, 1),
            )))),
            None,
        )
        .unwrap()
        .build()
        .unwrap();
        let pair = fused_pair_plan(
            source(table_scan_plan(), "some_metric"),
            source(other_table, "other_metric"),
        );

        let analyzed_plan = analyze(DistPlannerAnalyzer::default(), pair);
        let LogicalPlan::Extension(root) = &analyzed_plan else {
            panic!("the pair stays the root: {analyzed_plan}");
        };
        assert!(root.node.as_any().is::<FusedSeries>(), "{analyzed_plan}");
        let remote_tables = root
            .node
            .inputs()
            .into_iter()
            .map(|input| {
                let merge_scan = first_merge_scan(input).expect("each input is a merge scan");
                let LogicalPlan::Extension(remote) = merge_scan.input() else {
                    panic!("expected a raw source: {}", merge_scan.input());
                };
                let source = remote
                    .node
                    .as_any()
                    .downcast_ref::<RawSeriesSource>()
                    .expect("the region runs the raw source");
                let [LogicalPlan::TableScan(scan)] = remote.node.inputs()[..] else {
                    panic!("the raw source reads its scan: {}", merge_scan.input());
                };
                (
                    source.metric_name().to_string(),
                    scan.table_name.to_string(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            vec![
                ("some_metric".to_string(), "some_metric".to_string()),
                ("other_metric".to_string(), "other_metric".to_string()),
            ],
            remote_tables
        );
    }

    /// The number of merge scans in `plan`'s visible tree.
    fn merge_scan_count(plan: &LogicalPlan) -> usize {
        usize::from(as_merge_scan(plan).is_some())
            + plan
                .inputs()
                .into_iter()
                .map(merge_scan_count)
                .sum::<usize>()
    }

    /// Asserts the same-table pair landed, whole, in one merge scan's region input.
    ///
    /// What the pair computes survives placement: both selectors still read their own scan, with
    /// the filter each selector was built from, and the tree still names them by source index, so
    /// the first selector reads the first child.
    fn assert_pair_lands_in_one_region(plan: &LogicalPlan, label: &str) {
        assert_eq!(1, merge_scan_count(plan), "{label}: {plan}");
        let merge_scan = first_merge_scan(plan)
            .unwrap_or_else(|| panic!("{label}: expected one merge scan in: {plan}"));
        let remote = merge_scan.input();
        let fused = first_fused_series(remote)
            .unwrap_or_else(|| panic!("{label}: expected the pair in the region input: {remote}"));
        let children = fused.children();
        assert_eq!(
            2,
            children.len(),
            "{label}: expected the pair over exactly its two scans, got: {remote}"
        );
        let [LogicalPlan::TableScan(left), LogicalPlan::TableScan(right)] = children else {
            panic!("{label}: expected the pair to read two scans: {remote}");
        };
        assert_ne!(
            left.filters, right.filters,
            "{label}: each selector keeps its own filter: {remote}"
        );

        let NativeExpr::Binary { left, right, .. } = &fused.tree().root().expr else {
            panic!(
                "{label}: expected a binary root: {:?}",
                fused.tree().root().expr
            );
        };
        let NativeExpr::Instant { input: left, .. } = &left.expr else {
            panic!("{label}: expected a left selector: {:?}", left.expr);
        };
        let NativeExpr::Input(left) = &left.expr else {
            panic!("{label}: expected a left source: {:?}", left.expr);
        };
        let NativeExpr::Instant { input: right, .. } = &right.expr else {
            panic!("{label}: expected a right selector: {:?}", right.expr);
        };
        let NativeExpr::Input(right) = &right.expr else {
            panic!("{label}: expected a right source: {:?}", right.expr);
        };
        assert_eq!(
            (0, 1),
            (left.source_index, right.source_index),
            "{label}: the selectors keep their source indexes: {remote}"
        );
    }

    /// The pair is placed by what the plan is.
    ///
    /// One same-table pair, one placement: the whole pair lands in one merge scan's region input, no
    /// matter which wrappers a plan puts above it. The wrappers decide what the pair's input looks
    /// like only in that each selector keeps its own filter and its own source index.
    #[test]
    fn a_same_table_pair_lands_whole_in_one_region() {
        let pair = || {
            fused_pair_plan(
                table_scan_plan_with_filter("left"),
                table_scan_plan_with_filter("right"),
            )
        };
        let projection_over = |input: LogicalPlan| {
            LogicalPlanBuilder::from(input)
                .project(vec![datafusion_expr::col("v0")])
                .unwrap()
                .build()
                .unwrap()
        };
        let filter_over = |input: LogicalPlan| {
            LogicalPlanBuilder::from(input)
                .filter(datafusion_expr::col("v0").gt(datafusion_expr::lit(0.0f64)))
                .unwrap()
                .build()
                .unwrap()
        };
        let alias_over = |input: LogicalPlan| {
            LogicalPlanBuilder::from(input)
                .alias(datafusion_common::TableReference::bare("some_metric"))
                .unwrap()
                .build()
                .unwrap()
        };
        // One way to put a node above the plan under test.
        type Wrapper = fn(LogicalPlan) -> LogicalPlan;
        let wrapped: [(&str, Wrapper); 4] = [
            ("at the root", |pair| pair),
            ("under a projection", projection_over),
            ("under a filter", filter_over),
            ("under an alias", alias_over),
        ];

        for (label, wrap) in wrapped {
            let plan = wrap(pair());
            let analyzed_plan = analyzed(DistPlannerAnalyzer::default(), plan)
                .unwrap_or_else(|err| panic!("{label}: {err}"));
            assert_pair_lands_in_one_region(&analyzed_plan, label);
        }

        // The same wrappers stacked are still one pair in one region.
        let stacked = projection_over(filter_over(alias_over(pair())));
        let analyzed_plan = analyzed(DistPlannerAnalyzer::default(), stacked)
            .unwrap_or_else(|err| panic!("stacked: {err}"));
        assert_pair_lands_in_one_region(&analyzed_plan, "stacked");
    }

    /// Ordinary fused producers are serializable, and where they may run is a placement decision
    /// with no transport in it: the encoder carries the plan, the categorizer says if the region
    /// may have it.
    #[test]
    fn fused_series_encoding_and_placement_are_independent() {
        let plan = fused_series_plan(table_scan_plan());
        let encoded = DFLogicalSubstraitConvertor
            .encode(&plan, DefaultSerializer)
            .expect("FusedSeries uses its ordinary serializer");
        assert!(!encoded.is_empty());

        let in_process = analyze(DistPlannerAnalyzer::default(), plan.clone());
        assert!(any_remote_input_holds(&in_process, holds_fused_series));

        // A partial producer exports aggregate state, which the codec carries like any other
        // frame; whether it may be pushed below a region boundary is decided by the analyzer's
        // placement rules, not by the encoder.
        let split = split_aggregate_plan(table_scan_plan());
        let final_node = as_final_split(&split).expect("the split's final half");
        let [producer] = final_node.children() else {
            panic!("expected the final node to have one partial child: {split}")
        };
        assert!(
            DFLogicalSubstraitConvertor
                .encode(producer, DefaultSerializer)
                .is_ok(),
            "a state-exporting producer encodes like any other node"
        );
        let placed = analyze(DistPlannerAnalyzer::default(), split);
        assert!(as_final_split(&placed).is_some());
        let child = placed.inputs();
        let [child] = child.as_slice() else {
            panic!("expected the final node's input: {placed}")
        };
        let scan = first_merge_scan(child).expect("merge scan below the final node");
        let producer = first_fused_series(scan.input()).expect("partial producer in region input");
        assert!(matches!(
            &producer.tree().root().expr,
            NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial
        ));
        assert!(matches!(
            &producer.tree().root().output,
            NativeType::AggregateState(_)
        ));
    }

    /// A split aggregate over a scan and bound to `sum(some_metric)`.
    ///
    /// The compiler's tree is split into a `Partial` state-exporting node over the scan and a
    /// `Final` node above it, matching the two halves a query plans.
    fn split_aggregate_plan(input: LogicalPlan) -> LogicalPlan {
        split_aggregate_plan_bound(input, Some("some_metric"), Vec::new())
    }

    /// The same halves, bound by the caller: a shared discovered source names each chunk's metric
    /// itself, so its producer binds no name of its own.
    fn split_aggregate_plan_bound(
        input: LogicalPlan,
        metric_name: Option<&str>,
        tags: Vec<String>,
    ) -> LogicalPlan {
        let stmt = promql_parser::parser::EvalStmt {
            expr: parser::parse("sum(some_metric)").unwrap(),
            ..native_statement()
        };
        let series_schema = Arc::new(SeriesSchema {
            fields: Arc::from([FieldSpec { name: "v0".into() }]),
            eval_grid: None,
        });
        let tree = compile(
            &stmt,
            Arc::clone(&series_schema),
            SeriesOrdering::KeyThenTime,
        )
        .unwrap();
        let binding = FusedSeriesBinding {
            grid: statement_grid(&stmt).unwrap(),
            metric_name: metric_name.map(Arc::from),
            time_index: "ts".to_string(),
            tags,
        };
        let output_schema: DFSchemaRef = Arc::new(
            DFSchema::new_with_metadata(
                vec![
                    (
                        None,
                        Arc::new(Field::new(
                            "ts",
                            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                            false,
                        )),
                    ),
                    (
                        None,
                        Arc::new(Field::new("sum(v0)", ArrowDataType::Float64, true)),
                    ),
                ],
                Default::default(),
            )
            .unwrap(),
        );

        let (partial_tree, final_tree) =
            FusedSeries::split_aggregate(&tree, "ts").unwrap().unwrap();
        let partial = FusedSeries::try_new_state_export(
            Arc::from("sum(some_metric)"),
            partial_tree,
            binding.clone(),
            vec![input],
        )
        .unwrap();
        let final_node = FusedSeries::try_new(
            Arc::from("sum(some_metric)"),
            final_tree,
            binding,
            vec![LogicalPlan::Extension(Extension {
                node: Arc::new(partial),
            })],
            output_schema,
        )
        .unwrap();
        LogicalPlan::Extension(Extension {
            node: Arc::new(final_node),
        })
    }

    fn as_final_split(plan: &LogicalPlan) -> Option<&FusedSeries> {
        if let LogicalPlan::Extension(extension) = plan {
            extension
                .node
                .as_any()
                .downcast_ref::<FusedSeries>()
                .filter(|fused| fused.reads_aggregate_state())
        } else {
            None
        }
    }

    /// The first fused producer in `plan`'s visible tree.
    fn first_fused_series(plan: &LogicalPlan) -> Option<&FusedSeries> {
        if let LogicalPlan::Extension(extension) = plan
            && let Some(fused) = extension.node.as_any().downcast_ref::<FusedSeries>()
        {
            return Some(fused);
        }
        plan.inputs().into_iter().find_map(first_fused_series)
    }

    /// The final half stays above the cut; only the partial half is commutative.
    #[test]
    fn a_split_aggregate_is_commutative_only_below_the_cut() {
        let plan = split_aggregate_plan(table_scan_plan());
        assert!(matches!(
            Categorizer::check_plan(&plan, None).unwrap(),
            Commutativity::NonCommutative
        ));

        let final_node = as_final_split(&plan).unwrap();
        let [partial] = final_node.children() else {
            panic!("expected the final node to have one partial child: {plan}");
        };
        assert!(matches!(
            Categorizer::check_plan(partial, None).unwrap(),
            Commutativity::Commutative
        ));
    }

    /// The final half stays on the frontend and the partial half rides inside the region scan, for
    /// every deployment: the split aggregate's two halves are decided by what the plan is, so a
    /// stand-alone deployment and a distributed frontend share the structure.
    #[test]
    fn a_split_aggregate_finalizes_above_the_region() {
        let plan = split_aggregate_plan(table_scan_plan());
        assert!(
            DFLogicalSubstraitConvertor
                .encode(&plan, DefaultSerializer)
                .is_ok(),
            "a split plan encodes like any other plan; where it may run is a placement decision"
        );

        let analyzed_plan = analyze(DistPlannerAnalyzer::default(), plan);
        assert!(
            as_final_split(&analyzed_plan).is_some(),
            "the final node must stay on the frontend: {analyzed_plan}"
        );
        let final_node = as_final_split(&analyzed_plan).unwrap();
        let [child] = final_node.children() else {
            panic!("expected the final node to keep one input: {analyzed_plan}");
        };
        let merge_scan = first_merge_scan(child).unwrap_or_else(|| {
            panic!("expected a merge scan below the final node: {analyzed_plan}")
        });
        let partial = first_fused_series(merge_scan.input()).unwrap_or_else(|| {
            panic!("expected the partial node in the region input: {analyzed_plan}")
        });
        assert!(!partial.reads_aggregate_state());
        assert!(matches!(
            &partial.tree().root().expr,
            NativeExpr::Aggregate { op, .. } if op.stage == AggregateStage::Partial
        ));
        assert!(holds_table_scan(merge_scan.input()));
        // The analyzer, not the codec, decides placement: a split aggregate's partial producer is
        // region-local work and belongs below the boundary.
        assert!(
            any_remote_input_holds(&analyzed_plan, holds_fused_series),
            "the analyzer keeps the partial producer below the region boundary: {analyzed_plan}"
        );
    }

    /// A `Partial` over an admitted shared source is a region-local producer, and the whole-series
    /// route it was proven on is re-verified before it runs there.
    #[test]
    fn an_admitted_shared_partial_is_commutative() {
        let plan = split_aggregate_plan_bound(
            shared_source_plan(table_scan_plan(), false, true),
            None,
            vec!["__name__".to_string()],
        );
        let final_node = as_final_split(&plan).unwrap();
        let [partial] = final_node.children() else {
            panic!("expected the final node to have one partial child: {plan}");
        };
        assert!(matches!(
            Categorizer::check_plan(partial, None).unwrap(),
            Commutativity::Commutative
        ));
        assert!(requires_whole_series_route(as_producer(partial)), "{plan}");
    }

    /// A producer over a shared source no route proof admitted stays on the frontend, and claims no
    /// whole-series route: the regions answer it where every region's frames arrive.
    #[test]
    fn an_unadmitted_shared_producer_is_not_commutative() {
        let plan =
            fused_series_plan_named(shared_source_plan(table_scan_plan(), false, false), None);
        assert!(matches!(
            Categorizer::check_plan(&plan, None).unwrap(),
            Commutativity::NonCommutative
        ));
        assert!(!requires_whole_series_route(as_producer(&plan)), "{plan}");
    }

    /// The per-series prefix a regional cut carries is no aggregate, and it runs in the regions once
    /// a route proof admitted the shared source it reads.
    #[test]
    fn an_admitted_cut_over_a_shared_source_runs_in_the_regions() {
        let plan =
            fused_series_plan_named(shared_source_plan(table_scan_plan(), false, true), None);
        assert!(matches!(
            Categorizer::check_plan(&plan, None).unwrap(),
            Commutativity::Commutative
        ));
        assert!(requires_whole_series_route(as_producer(&plan)), "{plan}");

        let analyzed_plan = analyze(DistPlannerAnalyzer::default(), plan);
        let merge_scan = first_merge_scan(&analyzed_plan)
            .unwrap_or_else(|| panic!("expected a merge scan for the cut: {analyzed_plan}"));
        let cut = as_producer(merge_scan.input());
        assert!(!cut.reads_aggregate_state(), "{analyzed_plan}");
        assert!(
            shared_raw_source(&cut.children()[0]).is_some(),
            "the region reads the admitted source: {analyzed_plan}"
        );
    }

    /// The `FusedSeries` node a one-node test plan is.
    fn as_producer(plan: &LogicalPlan) -> &FusedSeries {
        let LogicalPlan::Extension(extension) = plan else {
            panic!("a producer is an extension node: {plan}");
        };
        extension
            .node
            .as_any()
            .downcast_ref::<FusedSeries>()
            .unwrap()
    }

    /// The final half of `plan`, with its partial input replaced by `producer`.
    fn final_over(plan: LogicalPlan, producer: LogicalPlan) -> LogicalPlan {
        let LogicalPlan::Extension(extension) = &plan else {
            panic!("a split aggregate is an extension node: {plan}");
        };
        let fused = extension
            .node
            .as_any()
            .downcast_ref::<FusedSeries>()
            .expect("a split aggregate's final half is a FusedSeries");
        // Qualified: both `UserDefinedLogicalNode` and `UserDefinedLogicalNodeCore` declare this
        // method, and only the latter's answer is the node itself.
        let rebuilt =
            UserDefinedLogicalNodeCore::with_exprs_and_inputs(fused, Vec::new(), vec![producer])
                .expect("the final node holds the one input it is given");
        LogicalPlan::Extension(Extension {
            node: Arc::new(rebuilt),
        })
    }

    /// A state-exporting producer satisfies the node above it, and nothing else. An ordinary
    /// values-producing fused child over the same scan travels with the plan the region runs, while
    /// the final half still never crosses: the categorizer places each by its own shape, and the
    /// encoder is not part of the decision.
    #[test]
    fn an_ordinary_producer_is_placed_by_encodability() {
        let scan = table_scan_plan();
        let split = split_aggregate_plan(scan.clone());
        let producer_placed = analyze(DistPlannerAnalyzer::default(), split.clone());
        assert!(
            any_remote_input_holds(&producer_placed, holds_fused_series),
            "the split's partial producer rides inside the final node: {producer_placed}"
        );

        let values = fused_series_plan(scan);
        let swapped = final_over(split, values);
        let analyzed = analyze(DistPlannerAnalyzer::default(), swapped);
        assert!(
            as_final_split(&analyzed).is_some(),
            "the final half never crosses the wire: {analyzed}"
        );
        assert!(
            any_remote_input_holds(&analyzed, holds_fused_series),
            "an ordinary fused node encodes, so the region may run it: {analyzed}"
        );
        assert!(
            any_remote_input_holds(&analyzed, holds_table_scan),
            "the region still reads the scan the producer reads: {analyzed}"
        );
    }

    /// A node the categorizer refuses draws the boundary at itself, whatever the transport: being
    /// unencodable is one more reason the region cannot run it, not the reason it stays above.
    #[test]
    fn a_plan_that_does_not_encode_for_another_reason_still_expands_at_that_node() {
        let plan = unserializable_plan(table_scan_plan());
        assert!(
            DFLogicalSubstraitConvertor
                .encode(&plan, DefaultSerializer)
                .is_err(),
            "the stand-in node has a serializer branch now, so it no longer proves anything"
        );

        let analyzed = analyze(DistPlannerAnalyzer::default(), plan);

        assert!(
            !any_remote_input_holds(&analyzed, holds_unserializable_node),
            "the analyzer placed a node the categorizer refuses: {analyzed}"
        );
        let inputs = analyzed.inputs();
        let [input] = inputs.as_slice() else {
            panic!("expected the node to keep one input in: {analyzed}");
        };
        // `expand` keeps a projection over the merge scan to restore the schema of what it wrapped.
        let merge_scan = first_merge_scan(input)
            .unwrap_or_else(|| panic!("expected the boundary right below the node in: {analyzed}"));
        assert!(
            holds_table_scan(merge_scan.input()),
            "expected the scan under the node to be the region input in: {analyzed}"
        );
    }
}

pub type Transformer = Arc<dyn Fn(&LogicalPlan) -> Option<LogicalPlan>>;

/// Returns transformer action that need to be applied
pub type StageTransformer = Arc<dyn Fn(&LogicalPlan) -> DfResult<TransformerAction>>;

/// The Action that a transformer should take on the plan.
pub struct TransformerAction {
    /// list of plans that need to be applied to parent plans, in the order of parent to child.
    /// i.e. if this returns `[Projection, Aggregate]`, then the parent plan should be transformed to
    /// ```ignore
    /// Original Parent Plan:
    ///     Projection:
    ///         Aggregate:
    ///             MergeScan: ...
    /// ```
    pub extra_parent_plans: Vec<LogicalPlan>,
    /// new child plan, if None, use the original plan.
    pub new_child_plan: Option<LogicalPlan>,
}

fn has_subquery(plan: &LogicalPlan) -> DfResult<bool> {
    let mut found = false;
    plan.apply_expressions(|e| {
        e.apply(|x| {
            if matches!(
                x,
                Expr::Exists(_) | Expr::InSubquery(_) | Expr::ScalarSubquery(_)
            ) {
                found = true;
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        })
    })?;
    Ok(found)
}

#[cfg(test)]
mod test {
    use datafusion_expr::{LogicalPlanBuilder, Sort};

    use super::*;

    #[test]
    fn sort_on_empty_partition() {
        let plan = LogicalPlan::Sort(Sort {
            expr: vec![],
            input: Arc::new(LogicalPlanBuilder::empty(false).build().unwrap()),
            fetch: None,
        });
        assert!(matches!(
            Categorizer::check_plan(&plan, Some(Default::default())).unwrap(),
            Commutativity::Commutative
        ));
    }
}
