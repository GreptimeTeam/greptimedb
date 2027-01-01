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

//! Planner, QueryEngine implementations based on DataFusion.

mod error;
mod json_expr_planner;
mod pg_oid_alias_expr_planner;
mod planner;

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_trait::async_trait;
use common_base::Plugins;
use common_catalog::consts::is_readonly_table;
use common_error::ext::BoxedError;
use common_function::function::FunctionContext;
use common_function::function_factory::ScalarFunctionFactory;
use common_meta::datanode::RegionStat;
use common_query::{Output, OutputData, OutputMeta};
use common_recordbatch::adapter::{
    RecordBatchMetrics, RecordBatchStreamAdapter, RegionQueryStatCounters, SERIES_SCAN_EXEC_NAME,
};
use common_recordbatch::{
    EmptyRecordBatchStream, OrderOption, RecordBatchStream, SendableRecordBatchStream,
};
use common_telemetry::tracing;
use datafusion::catalog::TableFunction;
use datafusion::dataframe::DataFrame;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::analyze::AnalyzeExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion_common::format::ExplainFormat;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchemaRef, ResolvedTableReference};
use datafusion_expr::{
    AggregateUDF, DmlStatement, LogicalPlan as DfLogicalPlan, LogicalPlan,
    UserDefinedLogicalNodeCore, WindowUDF, WriteOp,
};
use datatypes::extension::json::is_json2_extension_type;
use datatypes::prelude::VectorRef;
use datatypes::schema::{Schema, SchemaRef};
use futures::future::BoxFuture;
use futures::{FutureExt, Stream};
use futures_util::StreamExt;
use session::context::{QueryContextRef, QueryMemoryScope};
use snafu::{IntoError, OptionExt, ResultExt, ensure};
use sqlparser::ast::AnalyzeFormat;
use store_api::storage::ScanReadPolicy;
use table::TableRef;
use table::metadata::TableId;
use table::requests::{DeleteRequest, InsertRequest};
use table::table::scan::{REGION_SCAN_EXEC_NAME, RegionScanExec, SeriesScanExec};
use tracing::Span;

use crate::analyze::DistAnalyzeExec;
pub use crate::datafusion::planner::DfContextProviderAdapter;
use crate::dist_plan::{
    BroadcastMaterializeError, DistJoinStats, MaterializeExec, MergeScanExec, MergeScanLogicalPlan,
    RemoteDynFilterReceiverInjectorRef, SelectedProbeStats, aggregate_region_stats,
    candidate_joins, expected_region_ids,
};
#[cfg(feature = "enterprise")]
use crate::error::InvalidQueryContextExtensionSnafu;
#[cfg(not(feature = "enterprise"))]
use crate::error::UnsupportedFlowMemoryBudgetSnafu;
use crate::error::{
    CatalogSnafu, CreateRecordBatchSnafu, MissingTableMutationHandlerSnafu,
    MissingTimestampColumnSnafu, QueryExecutionSnafu, Result, TableMutationSnafu,
    TableNotFoundSnafu, TableReadOnlySnafu, UnsupportedExprSnafu,
};
use crate::executor::QueryExecutor;
use crate::metrics::{
    OnDone, QUERY_STAGE_ELAPSED, maybe_attach_region_watermark_metrics,
    should_collect_region_watermark_from_query_ctx,
};
use crate::optimizer::expr_depth;
use crate::options::FLOW_ID;
use crate::options::{FLOW_MAX_MEMORY_BYTES, ScheduledTimeExtension, scan_read_policy};
use crate::physical_wrapper::PhysicalPlanWrapperRef;
use crate::planner::{DfLogicalPlanner, LogicalPlanner};
use crate::query_engine::bounded_memory_pool;
use crate::query_engine::{DescribeResult, QueryEngineContext, QueryEngineState};
use crate::region_query::RegionReadLimiter;
use crate::table_progress::{TableProgress, TableWatermarkStream, merge_partitions};
use crate::{QueryEngine, metrics};

/// Query parallelism hint key.
/// This hint can be set in the query context to control the parallelism of the query execution.
pub const QUERY_PARALLELISM_HINT: &str = "query_parallelism";

/// Whether to fallback to the original plan when failed to push down.
pub const QUERY_FALLBACK_HINT: &str = "query_fallback";

fn query_load_region_id(plan: &Arc<dyn ExecutionPlan>) -> Option<u64> {
    let mut region_id = None;
    let mut stack = vec![plan.clone()];

    while let Some(plan) = stack.pop() {
        let scan_region_id = if plan.name() == REGION_SCAN_EXEC_NAME {
            plan.downcast_ref::<RegionScanExec>()
                .and_then(RegionScanExec::query_load_region_id)
        } else if plan.name() == SERIES_SCAN_EXEC_NAME {
            plan.downcast_ref::<SeriesScanExec>()
                .and_then(SeriesScanExec::query_load_region_id)
        } else {
            None
        };
        if let Some(scan_region_id) = scan_region_id {
            match region_id {
                Some(region_id) if region_id != scan_region_id => return None,
                Some(_) => {}
                None => region_id = Some(scan_region_id),
            }
        }
        stack.extend(plan.children().into_iter().cloned());
    }

    region_id
}

// Finds the region-owned query statistic counters from the local datanode scan plan.
//
// Unlike the Prometheus read-load reporting in `MergeScanExec`, the heartbeat
// counters must be updated before metrics leave the datanode process. The
// `RecordBatchStreamAdapter` that resolves `RecordBatchMetrics` does not know
// the owning `MitoRegion`, so we extract the counters from the scan execs and
// pass them to the adapter. If a plan contains scans from different regions,
// return `None` to avoid charging the whole plan metrics to one region.
fn query_stat_counters(plan: &Arc<dyn ExecutionPlan>) -> Option<RegionQueryStatCounters> {
    let mut counters: Option<RegionQueryStatCounters> = None;
    let mut stack = vec![plan.clone()];

    while let Some(plan) = stack.pop() {
        let scan_counters = if plan.name() == REGION_SCAN_EXEC_NAME {
            plan.downcast_ref::<RegionScanExec>()
                .and_then(RegionScanExec::query_stat_counters)
        } else if plan.name() == SERIES_SCAN_EXEC_NAME {
            plan.downcast_ref::<SeriesScanExec>()
                .and_then(SeriesScanExec::query_stat_counters)
        } else {
            None
        };
        if let Some(scan_counters) = scan_counters {
            match &counters {
                Some(counters)
                    if !Arc::ptr_eq(&counters.query_cpu_time, &scan_counters.query_cpu_time)
                        || !Arc::ptr_eq(
                            &counters.query_scanned_bytes,
                            &scan_counters.query_scanned_bytes,
                        ) =>
                {
                    return None;
                }
                Some(_) => {}
                None => counters = Some(scan_counters),
            }
        }
        stack.extend(plan.children().into_iter().cloned());
    }

    counters
}

/// Whether `plan` calls an async UDF anywhere below it, including the plan a merge stage ships to
/// the regions.
///
/// The retry of a failed broadcast materialization replays the query from its start, and an admin
/// UDF such as `flush_table`, `compact_table` or `migrate_region` would run its side effect a
/// second time. Nothing distinguishes such a function in the plan - they are registered as
/// `Volatility::Immutable` - so every async UDF of the plan is treated as side-effecting.
///
/// This is also the only check needed: every physical `AsyncFuncExec` comes from an async
/// `ScalarFunction` of the logical plan, and the walk covers the plan a merge stage ships to the
/// regions, which its physical plan hides. A [`MergeScanLogicalPlan`] keeps that input out of
/// [`LogicalPlan::inputs`] so that the optimizer does not descend into it, so it is followed here
/// explicitly.
fn calls_async_udf(plan: &LogicalPlan) -> datafusion_common::Result<bool> {
    #[cfg(test)]
    ASYNC_UDF_WALKS.with(|walks| walks.set(walks.get() + 1));

    let mut found = false;
    plan.apply_with_subqueries(|node| {
        if let DfLogicalPlan::Extension(extension) = node
            && let Some(merge_scan) = extension
                .node
                .as_any()
                .downcast_ref::<MergeScanLogicalPlan>()
        {
            found |= calls_async_udf(merge_scan.input())?;
        }
        if found || node.expressions().iter().any(calls_async_udf_in_expr) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

/// Whether a failed broadcast materialization of `physical_plan` may replay `plan` without it.
///
/// The conditions are read from cheap to expensive: the session opt-in, then whether the plan has
/// a stage that can fail on the materialization, and only then the walk of the logical plan, which
/// copies its expression trees. A plan without a broadcast stage - a log query chains thousands of
/// filters into one predicate - is never walked.
fn can_replay_without_broadcast(
    query_ctx: &QueryContextRef,
    physical_plan: &Arc<dyn ExecutionPlan>,
    plan: &LogicalPlan,
) -> datafusion_common::Result<bool> {
    Ok(query_ctx.configuration_parameter().experimental_dist_join()
        && MaterializeExec::is_in_plan(physical_plan)
        && !calls_async_udf(plan)?)
}

#[cfg(test)]
thread_local! {
    // Counts the walks of `calls_async_udf` on this thread, so a test can assert that a plan is
    // never walked.
    static ASYNC_UDF_WALKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Whether `expr`, or an expression below it, calls an async UDF.
fn calls_async_udf_in_expr(expr: &datafusion_expr::Expr) -> bool {
    let mut found = false;
    let _ = expr.apply(|node| {
        if let datafusion_expr::Expr::ScalarFunction(function) = node
            && function.func.as_async().is_some()
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

/// Whether `schema` describes a JSON2 column at a distributed boundary.
///
/// `JsonSchemaConcretizeRule` gives each `MergeScan` the concrete Arrow type its remote stage
/// emits, so a JSON2 column of a boundary is either still the raw empty `Struct` or the
/// concretized `large` type. Both keep the JSON2 extension marker.
fn has_json2_boundary_schema(schema: &DFSchemaRef) -> bool {
    schema.fields().iter().any(is_json2_extension_type)
}

#[derive(Clone)]
pub struct DatafusionQueryEngine {
    state: Arc<QueryEngineState>,
    plugins: Plugins,
}

impl DatafusionQueryEngine {
    pub fn new(state: Arc<QueryEngineState>, plugins: Plugins) -> Self {
        Self { state, plugins }
    }

    /// Rewrites a join of two distributed inputs into a materialized broadcast join when the
    /// statistics of the query favor a broadcast build side.
    ///
    /// Runs on the optimized plan: the columns of both sides are the ones the query reads, so the
    /// template and the materialized payload are as narrow as the plan itself. `stats` are the
    /// statistics of [`Self::dist_join_stats`]; without them no join can be priced.
    ///
    /// A steppable aggregate directly above the rewritten join is split as well: its partial
    /// state aggregate moves into the remote join template of the stage, and the frontend keeps
    /// the merge aggregate with the original output schema. A shape that cannot be split or
    /// shipped keeps the aggregate above the stage.
    ///
    /// Takes the optimized plan by value: most queries have no join to broadcast, and such a
    /// query gets its own plan back instead of a copy of the whole tree.
    ///
    /// The rewritten join runs on the regions that own the probe side, each of them reading the
    /// complete build side from the materialized data slot. That is only sound while every row
    /// the join adds on its own, i.e. the unmatched rows of an outer join, comes from the probe
    /// side: probe rows are the region-local ones, so each of them is null-extended by exactly
    /// one region. An unmatched row of the build side would be appended by every probe region.
    /// `INNER` joins add no such rows, and an outer join is only taken when its preserved side
    /// is the probe side (see the orientation decision below).
    ///
    /// `FULL`, the semi/anti/mark variants and null-aware joins stay on the frontend: `FULL`
    /// keeps the unmatched rows of both sides, the semi/anti/mark variants do not return both
    /// sides, and the Substrait round trip of the payload drops the null-aware flag.
    async fn maybe_materialize_broadcast(
        &self,
        optimized_plan: LogicalPlan,
        ctx: &QueryEngineContext,
        stats: Option<&DistJoinStats>,
    ) -> Result<LogicalPlan> {
        use crate::dist_plan::{
            MAX_BROADCAST_BUILD_BYTES, MaterializeBroadcastJoin, MaterializedInput,
            MergeScanLogicalPlan, restore_join_schema, side_base_table_id,
        };
        use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRewriter};
        use datafusion_expr::{Join, JoinType, LogicalPlan as DfLogicalPlan};

        // The query level fallback of a failed broadcast materialization replans with the switch
        // set, so its second plan is the frontend join instead of the same broadcast.
        if ctx.query_ctx().disable_broadcast_materialize() {
            return Ok(optimized_plan.clone());
        }

        /// The two boundaries of one side of a join, at the `MergeScan` that makes it distributed.
        struct JoinSide {
            /// The shell of the side over the input of its merge scan: the fragment the regions
            /// run.
            fragment: LogicalPlan,
            /// The shell of the side over the merge scan itself: the plan the frontend runs. Its
            /// bottom is the [`MergeScanLogicalPlan`] node, so a merge stage reads the side as a
            /// distributed scan.
            local: LogicalPlan,
            /// The merge scan of the side, shared by both boundaries.
            merge_scan: MergeScanLogicalPlan,
        }

        /// Splits `plan` into the two boundaries of a join side, or `None` when `plan` is not a
        /// shell of projections, filters and aliases above a `MergeScan`.
        ///
        /// Both boundaries carry the whole shell of the side: the fragment applies it above the
        /// input of the merge scan, the local plan applies it above the merge scan node. The
        /// fragment is what the regions run, so the shell still filters or computes the remote
        /// rows; the local plan is what the frontend evaluates, either joined as it is or
        /// materialized as a whole.
        fn strip_merge_scan(plan: &LogicalPlan) -> Option<JoinSide> {
            let (exprs, input) = match plan {
                DfLogicalPlan::Projection(projection) => {
                    (projection.expr.clone(), &projection.input)
                }
                DfLogicalPlan::Filter(filter) => (vec![filter.predicate.clone()], &filter.input),
                DfLogicalPlan::SubqueryAlias(alias) => (Vec::new(), &alias.input),
                DfLogicalPlan::Extension(extension) => {
                    let merge_scan = extension
                        .node
                        .as_any()
                        .downcast_ref::<MergeScanLogicalPlan>()?;
                    return Some(JoinSide {
                        fragment: merge_scan.input().clone(),
                        local: plan.clone(),
                        merge_scan: merge_scan.clone(),
                    });
                }
                _ => return None,
            };
            let inner = strip_merge_scan(input)?;
            let fragment = plan
                .with_new_exprs(exprs.clone(), vec![inner.fragment])
                .ok()?;
            let local = plan.with_new_exprs(exprs, vec![inner.local]).ok()?;
            Some(JoinSide {
                fragment,
                local,
                merge_scan: inner.merge_scan,
            })
        }

        // Subqueries would run once per probe region. Check every expression in the
        // remote join and in each projection or aggregate added to it for codec loss too.
        fn unsafe_regional_expr(expr: &datafusion_expr::Expr) -> bool {
            use datafusion_expr::Expr;
            expr.exists(|expr| {
                Ok(matches!(
                    expr,
                    Expr::ScalarSubquery(_)
                        | Expr::InSubquery(_)
                        | Expr::Exists(_)
                        | Expr::SetComparison(_)
                ) || unsafe_substrait_value(expr))
            })
            .unwrap_or(true)
        }

        /// Collects the joins of `plan` a broadcast stage can serve, in traversal order: every
        /// join whose two sides are shells of their distributed scans.
        ///
        /// The shape of a join is all this decides; whether the rewrite may take it depends on
        /// checks that need the statistics or the whole template (see the candidate loop of
        /// [`Self::maybe_materialize_broadcast`]), and a join they reject is skipped instead of
        /// keeping the frontend join of the plan.
        fn find_materializable_joins(
            plan: &LogicalPlan,
            found: &mut Vec<(Join, JoinSide, JoinSide)>,
        ) {
            // Volatile expressions are safe here: the small side is materialized
            // once on the frontend, so every region sees the same values.
            if let DfLogicalPlan::Join(join) = plan
                // The outer variants are the ones a partially replicated join can serve, see
                // the orientation decision of the rewrite. `FULL` and the semi/anti/mark
                // variants keep their frontend join.
                && matches!(
                    join.join_type,
                    JoinType::Inner | JoinType::Left | JoinType::Right
                )
                // A null-aware join (ANSI `NOT IN`) loses its flag on the way through the
                // Substrait payload of the regions, so it can never run remotely.
                && !join.null_aware
                // The pinned Substrait producer rejects `JoinConstraint::Using`, so a
                // materialized payload containing such a join could not be encoded.
                && join.join_constraint == datafusion_expr::JoinConstraint::On
                // A volatile join key is evaluated by the remote join on every probe
                // region, so materializing the input rows alone cannot make it
                // consistent. Keep such joins on the frontend.
                && !join
                    .on
                    .iter()
                    .any(|(left, right)| left.is_volatile() || right.is_volatile())
                // A subquery in the join condition would run once per probe region.
                && !join
                    .on
                    .iter()
                    .any(|(left, right)| unsafe_regional_expr(left) || unsafe_regional_expr(right))
                && !join.filter.as_ref().is_some_and(unsafe_regional_expr)
                && !join.on.is_empty()
                && let Some(left) = strip_merge_scan(&join.left)
                && let Some(right) = strip_merge_scan(&join.right)
                && !left.merge_scan.is_placeholder()
                && !right.merge_scan.is_placeholder()
            {
                found.push((join.clone(), left, right));
            }
            for input in plan.inputs() {
                find_materializable_joins(input, found);
            }
        }

        /// The first join of `plan`.
        fn first_join(plan: &LogicalPlan) -> Option<&Join> {
            if let DfLogicalPlan::Join(join) = plan {
                return Some(join);
            }
            plan.inputs()
                .into_iter()
                .find_map(|input| first_join(input))
        }

        /// The fields of either side that the join keys name, as their positions in the schema of
        /// that side, or `None` when a key does not name one of them.
        fn join_key_fields(join: &Join) -> Option<Vec<(usize, usize)>> {
            fn column(expr: &datafusion_expr::Expr) -> Option<&datafusion_common::Column> {
                match expr {
                    datafusion_expr::Expr::Column(column) => Some(column),
                    _ => None,
                }
            }

            join.on
                .iter()
                .map(|(left, right)| {
                    Some((
                        join.left.schema().index_of_column(column(left)?).ok()?,
                        join.right.schema().index_of_column(column(right)?).ok()?,
                    ))
                })
                .collect()
        }

        /// The fields of either side that the bare column keys of `join` name, as their positions
        /// in the schema of that side. An expression key is skipped: the producer moves its
        /// equality into the `filter`, where it no longer names a key of the decoded join.
        fn bare_join_key_fields(join: &Join) -> Vec<(usize, usize)> {
            join.on
                .iter()
                .filter_map(|(left, right)| {
                    let (datafusion_expr::Expr::Column(left), datafusion_expr::Expr::Column(right)) =
                        (left, right)
                    else {
                        return None;
                    };
                    Some((
                        join.left.schema().index_of_column(left).ok()?,
                        join.right.schema().index_of_column(right).ok()?,
                    ))
                })
                .collect()
        }

        // The codec restores scalar timestamp zones, not zones inside nested values. A folded
        // container also hides interval values from the scalar seconds range check.
        fn unsafe_substrait_value(expr: &datafusion_expr::Expr) -> bool {
            use arrow_schema::{DataType, IntervalUnit};
            use datafusion_common::ScalarValue;
            use datafusion_expr::Expr;

            fn unsafe_field(ty: &DataType) -> bool {
                match ty {
                    DataType::Timestamp(_, Some(zone)) => zone.as_ref() != "UTC",
                    DataType::Interval(IntervalUnit::MonthDayNano) => true,
                    DataType::List(f)
                    | DataType::LargeList(f)
                    | DataType::FixedSizeList(f, _)
                    | DataType::ListView(f)
                    | DataType::LargeListView(f)
                    | DataType::Map(f, _) => unsafe_field(f.data_type()),
                    DataType::Struct(fields) => fields.iter().any(|f| unsafe_field(f.data_type())),
                    DataType::Dictionary(_, value) => unsafe_field(value),
                    _ => ty.is_nested(),
                }
            }
            let ty = match expr {
                Expr::Literal(ScalarValue::IntervalMonthDayNano(Some(interval)), _) => {
                    return i32::try_from(interval.nanoseconds / 1_000_000_000).is_err();
                }
                Expr::Literal(value, _) => value.data_type(),
                Expr::Cast(cast) => cast.field.data_type().clone(),
                Expr::TryCast(cast) => cast.field.data_type().clone(),
                _ => return false,
            };
            (ty.is_nested() || matches!(ty, DataType::Dictionary(_, _))) && unsafe_field(&ty)
        }

        /// Whether the pinned Substrait consumer of the regions decodes `plan` into a join that
        /// keeps the keys and the `null_equality` of the join `plan` holds.
        ///
        /// The producer transmits a column as the position of its field in the joined input, and
        /// the consumer rebuilds the join condition - the `on` keys, the `filter` and the
        /// `null_equality` - from the kinds of condition it promotes, so the keys are compared as
        /// the positions they name rather than as the qualified columns of the decoded plan.
        ///
        /// The consumer promotes only the equalities whose sides are both bare columns and leaves
        /// the others in the `filter`, where the optimizer of the region promotes them again as
        /// keys of the same null semantics. Only the bare keys of `plan` are therefore compared,
        /// and `null_equality` only when the decoded join has keys at all: without keys the flag
        /// of the decoded join carries nothing, and the region derives it from the `filter`.
        async fn remote_join_round_trips(plan: &LogicalPlan, ctx: &QueryEngineContext) -> bool {
            use catalog_api::table_source::dummy_catalog::DummyCatalogList;
            use common_query::logical_plan::SubstraitPlanDecoder;
            use datafusion::catalog::CatalogProviderList;
            use datafusion::optimizer::AnalyzerRule;
            use datafusion::optimizer::analyzer::type_coercion::TypeCoercion;

            use crate::dist_plan::MergeScanExec;
            use crate::query_engine::DefaultPlanDecoder;

            let Some(join) = first_join(plan) else {
                return false;
            };
            let Ok(payload) = MergeScanExec::encode_plan(plan) else {
                return false;
            };
            // A region reads the payload's relations through the engine's catalog manager, while
            // the engine's session state names no catalog of its own - DataFusion's default one is
            // not the catalog of the query. Decode through the manager, under the catalog and
            // schema of the query.
            let Some(engine_state) = ctx
                .state()
                .config()
                .get_extension::<crate::query_engine::QueryEngineState>()
            else {
                return false;
            };
            let mut state = SessionStateBuilder::new_from_existing(ctx.state().clone()).build();
            let catalog = &mut state.config_mut().options_mut().catalog;
            catalog.default_catalog = ctx.query_ctx().current_catalog().to_string();
            catalog.default_schema = ctx.query_ctx().current_schema().clone();
            let catalog_list: Arc<dyn CatalogProviderList> =
                Arc::new(DummyCatalogList::new_with_query_ctx(
                    engine_state.catalog_manager().clone(),
                    ctx.query_ctx(),
                ));
            let Ok(decoder) = DefaultPlanDecoder::new(state, &ctx.query_ctx()) else {
                return false;
            };
            let Ok(decoded) = decoder.decode(payload, catalog_list, false).await else {
                return false;
            };
            let Some(decoded_join) = first_join(&decoded) else {
                return false;
            };

            // A key the decoded join promotes on a column that is not part of the side it names
            // fails `type_coercion` on the region, so a decoded key that does not resolve rejects
            // the candidate.
            let Some(decoded_keys) = join_key_fields(decoded_join) else {
                return false;
            };
            if !decoded_keys.is_empty()
                && (bare_join_key_fields(join) != decoded_keys
                    || join.null_equality != decoded_join.null_equality)
            {
                return false;
            }
            // The frontend merges state fields by name, so the decoded aggregate template has to
            // coerce into the schema the frontend expects.
            let Ok(analyzed) = TypeCoercion::new().analyze(decoded, ctx.state().config_options())
            else {
                return false;
            };
            if !matches!(plan, LogicalPlan::Aggregate(_)) {
                return true;
            }
            // Decoding a renamed nested state can insert a CAST in the aggregate list.
            // Its schema matches, but physical planning requires a bare aggregate or alias.
            let LogicalPlan::Aggregate(aggregate) = &analyzed else {
                return false;
            };
            analyzed.schema().as_arrow() == plan.schema().as_arrow()
                && aggregate
                    .aggr_expr
                    .iter()
                    .all(|expr| common_function::aggrs::aggr_wrapper::get_aggr_func(expr).is_some())
        }

        if !ctx
            .query_ctx()
            .configuration_parameter()
            .experimental_dist_join()
        {
            return Ok(optimized_plan);
        }
        let Some(stats) = stats else {
            return Ok(optimized_plan);
        };
        let mut candidates = Vec::new();
        find_materializable_joins(&optimized_plan, &mut candidates);
        if candidates.is_empty() {
            return Ok(optimized_plan);
        }

        /// Absorbs the aggregate directly above the broadcast stage into its remote template:
        /// the regions run the partial state aggregate above the join template and the frontend
        /// merges the states. A shape the split cannot represent keeps the broadcast stage with
        /// the aggregate still above it.
        fn absorb_aggregate_above_broadcast(plan: &LogicalPlan) -> Option<LogicalPlan> {
            use common_function::aggrs::aggr_wrapper::{
                StateMergeHelper, get_aggr_func, is_all_aggr_exprs_steppable,
            };
            use datafusion_expr::expr::NullTreatment;
            use datafusion_expr::{Aggregate, Projection};

            /// Whether `exprs` may run in the regions with the aggregate: no volatile function,
            /// no subquery, no async UDF whose side effect would be hidden from the broadcast fallback.
            fn safe_regional_exprs(exprs: &[datafusion_expr::Expr]) -> bool {
                exprs.iter().all(|expr| {
                    !expr.is_volatile()
                        && !unsafe_regional_expr(expr)
                        && !calls_async_udf_in_expr(expr)
                })
            }

            /// Whether every aggregate expression orders by a plain input column. Substrait drops
            /// aliases and renames computed sort expressions, so a decoded state wrapper would
            /// name its nested ordering state fields differently from what the frontend merges.
            fn orders_by_columns(exprs: &[datafusion_expr::Expr]) -> bool {
                exprs.iter().all(|expr| {
                    get_aggr_func(expr).is_some_and(|func| {
                        func.params
                            .order_by
                            .iter()
                            .all(|sort| matches!(&sort.expr, datafusion_expr::Expr::Column(_)))
                    })
                })
            }

            let LogicalPlan::Aggregate(aggregate) = plan else {
                return None;
            };
            // The state/merge split maps each group expression to one output column, which
            // does not hold for grouping sets; the steppable check rejects DISTINCT and the
            // ordered aggregates whose state wrapper has no ordering; the pinned Substrait
            // codec drops IGNORE NULLS.
            let has_grouping_set = aggregate
                .group_expr
                .iter()
                .any(|expr| matches!(expr, datafusion_expr::Expr::GroupingSet(_)));
            let unsupported_state = aggregate.aggr_expr.iter().any(|expr| {
                get_aggr_func(expr).is_some_and(|func| {
                    // Grouped corr and HLL states differ from the row-wise merger's format.
                    // Percentile's merger consumes only the first state of a batch.
                    func.params.null_treatment == Some(NullTreatment::IgnoreNulls)
                        || (!aggregate.group_expr.is_empty()
                            && matches!(
                                func.func.name(),
                                "corr" | "approx_distinct" | "percentile_cont"
                            ))
                })
            });
            if aggregate.aggr_expr.is_empty()
                || has_grouping_set
                || unsupported_state
                || !is_all_aggr_exprs_steppable(&aggregate.aggr_expr)
                || !orders_by_columns(&aggregate.aggr_expr)
                || !safe_regional_exprs(&aggregate.group_expr)
                || !safe_regional_exprs(&aggregate.aggr_expr)
            {
                return None;
            }

            // The aggregate sits on the broadcast stage directly, or on the deterministic
            // column projection the optimizer puts between the aggregate and the join to
            // narrow what the aggregate reads. The projection moves into the remote template
            // with the lower state aggregate.
            let (projection, extension) = match aggregate.input.as_ref() {
                LogicalPlan::Extension(extension) => (None, extension),
                LogicalPlan::Projection(projection) => {
                    if !safe_regional_exprs(&projection.expr) {
                        return None;
                    }
                    let LogicalPlan::Extension(extension) = projection.input.as_ref() else {
                        return None;
                    };
                    (Some(projection), extension)
                }
                _ => return None,
            };
            let stage = extension
                .node
                .as_any()
                .downcast_ref::<MaterializeBroadcastJoin>()?;
            // Rebuilding the projection over `remote_input` would drop an output schema change
            // the stage carries, such as a hidden occurrence id or global completion.
            if stage.schema() != stage.remote_input().schema() {
                return None;
            }
            let remote_input = match projection {
                Some(projection) => {
                    let remote_projection = Projection::try_new(
                        projection.expr.clone(),
                        Arc::new(stage.remote_input().clone()),
                    )
                    .ok()?;
                    if remote_projection.schema != projection.schema {
                        return None;
                    }
                    LogicalPlan::Projection(remote_projection)
                }
                None => stage.remote_input().clone(),
            };
            let build_input = stage.build_input().clone();
            let probe_routing = stage.probe_routing().clone();

            // The original aggregate expressions belong to the plan the lower state aggregate
            // replaces: rebuild them over the remote template and split the node.
            let aggregate_over_remote = Aggregate::try_new(
                Arc::new(remote_input),
                aggregate.group_expr.clone(),
                aggregate.aggr_expr.clone(),
            )
            .ok()?;
            let split = StateMergeHelper::split_aggr_node(aggregate_over_remote).ok()?;
            let LogicalPlan::Aggregate(upper) = split.upper_merge else {
                return None;
            };
            let stage =
                MaterializeBroadcastJoin::new(split.lower_state, build_input, probe_routing)
                    .into_logical_plan();
            let merged =
                Aggregate::try_new(Arc::new(stage), upper.group_expr, upper.aggr_expr).ok()?;
            let merged = LogicalPlan::Aggregate(merged);
            if *merged.schema() != *plan.schema() {
                return None;
            }
            Some(merged)
        }

        // The candidates are tried in turn, and a candidate that fails a check is skipped
        // instead of keeping the frontend join of the whole plan: a plan may hold a join the
        // broadcast cannot serve above one it can, and the first must not cost the second its
        // rewrite. The cheap checks come first, the template and its encoding last.
        'candidates: for (original_join, left, right) in candidates {
            // The materialized payload is encoded from the remote plan, and Substrait/Arrow IPC
            // can drop the JSON2 extension type that `JsonSchemaConcretizeRule` put on a boundary
            // schema. A JSON2 column on either side therefore keeps this join on the frontend.
            if has_json2_boundary_schema(left.merge_scan.schema())
                || has_json2_boundary_schema(right.merge_scan.schema())
            {
                continue;
            }
            let (Some(left_table), Some(right_table)) = (
                side_base_table_id(left.merge_scan.input()),
                side_base_table_id(right.merge_scan.input()),
            ) else {
                continue;
            };
            // `favors_right_build(probe, build)` = probe_regions * build_bytes < probe_bytes.
            let materialize_right = stats.favors_right_build(left_table, right_table);
            let materialize_left = stats.favors_right_build(right_table, left_table);
            // An outer join keeps the unmatched rows of one side, and only the probe side is
            // region-partitioned: its unmatched rows are null-extended by the single region that
            // holds them, while those of the broadcast copy would be appended by every probe
            // region. An outer join may therefore only materialize the side opposite to the one it
            // keeps, i.e. `LEFT` joins materialize their right input and `RIGHT` joins their left.
            let (materialize_right, materialize_left) = match original_join.join_type {
                JoinType::Left => (materialize_right, false),
                JoinType::Right => (false, materialize_left),
                _ => (materialize_right, materialize_left),
            };
            if materialize_right == materialize_left {
                // Neither orientation favors a broadcast: keep the plan unchanged.
                continue;
            }
            // The build side is materialized in the frontend's memory, so a build table above the
            // planning bound keeps the frontend join.
            let build_table = if materialize_right {
                right_table
            } else {
                left_table
            };
            let Some(build_stats) = stats.build_stats(build_table) else {
                // The heuristic above already requires the build table, but without its statistics
                // there is nothing to bound the broadcast with: keep the plan unchanged.
                continue;
            };
            if build_stats.total_bytes > MAX_BROADCAST_BUILD_BYTES {
                continue;
            }
            // From here on `probe`/`build` name the probe and build sides of the broadcast: the
            // heuristic picks which original join input the materialization reads.
            let (probe, build) = if materialize_left {
                (right, left)
            } else {
                (left, right)
            };
            // The build side is evaluated once, on the frontend: it is the broadcast node's own
            // child, which the planner wraps in the stage that runs it once, and the remote join
            // reads its batches from a data slot that starts empty. The build plan is the whole
            // local side, shell included: the expressions above the merge scan are what computes
            // the values that travel to the regions, and the merge scan at its bottom is the
            // distributed scan only the merge stage can read.
            let build_plan = build.local;
            let broadcast_slot = MaterializedInput::new(build_plan.schema().clone(), Vec::new());
            // The materialized side becomes the join's left input so DataFusion hashes it as
            // the build side. When the materialized side is the original right input, the
            // join keys swap with it; when it is the original left input, they keep their
            // order. Swapping the inputs also swaps the side `LEFT` and `RIGHT` keep, so an outer
            // join runs in the regions as `RIGHT`: the broadcast copy is the build side and the
            // probe fragment, i.e. the region-local side, the preserved one.
            let remote_join_type = match original_join.join_type {
                JoinType::Left | JoinType::Right => JoinType::Right,
                join_type => join_type,
            };
            let swapped_join = Join::try_new(
                Arc::new(broadcast_slot.into_logical_plan()),
                Arc::new(probe.fragment),
                if materialize_right {
                    original_join
                        .on
                        .iter()
                        .map(|(left, right)| (right.clone(), left.clone()))
                        .collect()
                } else {
                    original_join.on.clone()
                },
                original_join.filter.clone(),
                remote_join_type,
                original_join.join_constraint,
                original_join.null_equality,
                original_join.null_aware,
            )?;
            let restored_plan = if materialize_right {
                restore_join_schema(swapped_join, original_join.schema.clone())
            } else {
                // The inputs keep their original order, so the join's natural schema already
                // matches; only a no-op projection (or the join itself) is needed.
                if swapped_join.schema.as_ref() == original_join.schema.as_ref() {
                    Some(LogicalPlan::Join(swapped_join))
                } else {
                    restore_join_schema(swapped_join, original_join.schema.clone())
                }
            };
            let Some(remote_input) = restored_plan else {
                continue;
            };
            // Every expression of the remote template runs once per probe region, so the whole
            // template is checked, not only its join condition: a subquery in a probe projection or
            // filter would run once per region too, and the regions could compute different values
            // for the same row. The build side is evaluated once, on the frontend, and is already
            // the data slot here.
            if remote_input
                .exists(|node| Ok(node.expressions().iter().any(unsafe_regional_expr)))?
            {
                continue;
            }
            // The regions run `remote_input`; its only table scan is the probe fragment, so the
            // merge stage is routed to the probe regions. The broadcast planner wraps the local
            // build child in the stage that runs it once and binds the batches into the data slot
            // of `remote_input`.
            //
            // Routing and pruning use the probe's merge scan input rather than the fragment:
            // the fragment's shell (a filter above a projection, for instance) names the
            // columns of the boundary, and pruning matches bare column names against the
            // physical table. An ordinary `MergeScan` of the same side routes on this plan, so
            // both plans read the same regions.
            //
            // The stage takes no remote dynamic filter producer id: the join output holds
            // columns of both tables, so a region cannot tell which side a pushed filter names
            // when both sides share a column name, and resolving it by name would silently drop
            // valid rows.
            let plain_stage = MaterializeBroadcastJoin::new(
                remote_input.clone(),
                build_plan,
                probe.merge_scan.input().clone(),
            )
            .into_logical_plan();

            struct Replace {
                original: Join,
                replacement: LogicalPlan,
                allow_aggregate: bool,
            }

            impl TreeNodeRewriter for Replace {
                type Node = LogicalPlan;
                fn f_up(
                    &mut self,
                    plan: LogicalPlan,
                ) -> datafusion_common::Result<Transformed<LogicalPlan>> {
                    if let LogicalPlan::Join(join) = &plan
                        && *join == self.original
                    {
                        return Ok(Transformed::yes(self.replacement.clone()));
                    }
                    if self.allow_aggregate
                        && let LogicalPlan::Aggregate(_) = &plan
                        && let Some(absorbed) = absorb_aggregate_above_broadcast(&plan)
                    {
                        return Ok(Transformed::yes(absorbed));
                    }
                    Ok(Transformed::no(plan))
                }
            }

            let rewrite = |allow_aggregate: bool| -> datafusion_common::Result<LogicalPlan> {
                optimized_plan
                    .clone()
                    .rewrite(&mut Replace {
                        original: original_join.clone(),
                        replacement: plain_stage.clone(),
                        allow_aggregate,
                    })
                    .map(|transformed| transformed.data)
            };
            // The regions run the plan the pinned Substrait consumer decodes from the template,
            // including an absorbed aggregate state, so every stage of the candidate must
            // round-trip with the data slot still empty while the frontend join is still possible.
            let candidate = rewrite(true)?;
            {
                let mut stack = vec![&candidate];
                while let Some(plan) = stack.pop() {
                    if let LogicalPlan::Extension(extension) = plan
                        && let Some(stage) = extension
                            .node
                            .as_any()
                            .downcast_ref::<MaterializeBroadcastJoin>()
                    {
                        let template = stage.remote_input();
                        if !remote_join_round_trips(template, ctx).await {
                            if matches!(template, LogicalPlan::Aggregate(_))
                                && remote_join_round_trips(&remote_input, ctx).await
                            {
                                return Ok(rewrite(false)?);
                            }
                            continue 'candidates;
                        }
                    }
                    stack.extend(plan.inputs());
                }
            }
            return Ok(candidate);
        }

        // No candidate serves a broadcast: keep the plan as the optimizer left it.
        Ok(optimized_plan)
    }

    /// Statistics of the candidate tables of the analyzed `logical_plan`, or `None` when the
    /// materialized broadcast join rewrite has to keep the existing plan.
    ///
    /// Gated by the session opt-in and by the distributed rules: without a distributed plan no
    /// broadcast join is built, so the statistics would have no reader.
    ///
    /// The candidate tables are resolved to their physical routes before the statistics of the
    /// query are fetched: the route must still describe the table the plan captured and at least
    /// one candidate pair must have usable routes, otherwise this is `None` without any
    /// `region_stats` call. The region sizes of the resolved tables then come from one
    /// `region_stats` call of the information extension, so the result belongs to this query only
    /// and never reaches the shared engine state. The rewrite is an optimization, so a table
    /// whose statistics are unusable (missing, duplicate, zero-sized or overflowing) is left out
    /// instead of failing the query. A single partition-filtered inner join prices a pruned probe
    /// side from its selected regions when its selected leader reports are complete; the build
    /// side always uses whole-table prices. Other shapes keep whole-table prices for both sides.
    async fn dist_join_stats(
        &self,
        ctx: &QueryEngineContext,
        logical_plan: &LogicalPlan,
    ) -> Option<DistJoinStats> {
        if !self.state.with_dist_planner() {
            return None;
        }

        if !ctx
            .query_ctx()
            .configuration_parameter()
            .experimental_dist_join()
        {
            return None;
        }

        // The fallback of a failed broadcast materialization replans the query with the rewrite
        // switched off, and the rewrite discards these statistics: resolving the routes and
        // fetching the region statistics of a query that cannot use them is wasted work.
        if ctx.query_ctx().disable_broadcast_materialize() {
            return None;
        }

        let candidates = candidate_joins(logical_plan);
        if candidates.is_empty() {
            return None;
        }

        let catalog_manager = self.state.catalog_manager();
        let partition_manager = catalog_manager.partition_rule_manager()?;

        // Resolve the routes before fetching the statistics: a table whose route does not
        // describe the id the plan captured is not priced, and without one candidate pair whose
        // two sides both have usable routes the statistics cannot decide the rewrite.
        let mut routes = BTreeMap::new();
        for table_id in candidates
            .iter()
            .flat_map(|candidate| [candidate.left, candidate.right])
            .collect::<BTreeSet<_>>()
        {
            let Ok((physical_table_id, route)) = partition_manager
                .find_physical_table_route_with_id(table_id)
                .await
            else {
                continue;
            };
            // A logical table resolves to the route of its physical table; pricing its regions
            // under the captured id would describe another table.
            if physical_table_id != table_id || route.region_routes.is_empty() {
                continue;
            }
            routes.insert(table_id, route);
        }
        let has_usable_pair = candidates.iter().any(|candidate| {
            routes.contains_key(&candidate.left) && routes.contains_key(&candidate.right)
        });
        if !has_usable_pair {
            return None;
        }

        let reports = match catalog_manager
            .information_extension()?
            .region_stats()
            .await
        {
            Ok(reports) => reports,
            Err(err) => {
                common_telemetry::debug!(
                    err = %err,
                    "Failed to fetch the region statistics of the materialized broadcast join, keeping the existing plan"
                );
                return None;
            }
        };

        // One pass over the cluster-wide reports: only the reports of the candidate tables are
        // grouped, so a query with several candidate joins does not rescan the cluster for each
        // of them.
        let mut reports_by_table: BTreeMap<TableId, Vec<&RegionStat>> = BTreeMap::new();
        for report in &reports {
            let table_id = report.id.table_id();
            if routes.contains_key(&table_id) {
                reports_by_table.entry(table_id).or_default().push(report);
            }
        }

        let mut stats = DistJoinStats::default();
        for (table_id, route) in &routes {
            let Some(regions) = expected_region_ids(&route.region_routes) else {
                continue;
            };
            let Some(table_reports) = reports_by_table.get(table_id) else {
                continue;
            };
            let Some(table_stats) = aggregate_region_stats(&regions, table_reports) else {
                continue;
            };

            stats.tables.insert(*table_id, table_stats);
        }

        // Price only a pruned probe side from its selected regions; the build side always stays on
        // whole-table statistics (`stats.tables`). A region created by `SPLIT PARTITION` can read
        // shared SSTs owned by another region until compaction rewrites them (even after flushing
        // its own SSTs); whole-table build pricing counts those shared bytes only while their
        // owner still references them (once the owner compacts them away or a merge removes it
        // from the route, no region reports them). An underpriced probe region can lose a
        // broadcast that whole-table pricing plans rather than underprice a materialized build.
        if candidates.len() == 1
            && let Some(planner) = &self.state.dist_planner
            && let Some(selected) = planner.selected_join_regions(logical_plan, &routes).await
        {
            for (id, selection) in selected {
                let Some(reports) = reports_by_table.get(&id) else {
                    continue;
                };
                let Some(probe_stats) = aggregate_region_stats(&selection.regions, reports) else {
                    continue;
                };
                stats.selected_probes.insert(
                    id,
                    SelectedProbeStats {
                        stats: probe_stats,
                        regions: selection.regions,
                        route_layout: selection.route_layout,
                    },
                );
            }
        }

        (!stats.tables.is_empty()).then_some(stats)
    }

    /// Creates the physical plan of `plan` as this query executes it: the planning of the logical
    /// plan, the physical optimization, the plugins and the query-wide bounds of the reads.
    async fn plan_query(
        &self,
        ctx: &mut QueryEngineContext,
        plan: &LogicalPlan,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // `create_physical_plan` will optimize logical plan internally
        let physical_plan = self.create_physical_plan(ctx, plan).await?;
        let physical_plan = self.optimize_physical_plan(ctx, physical_plan)?;
        let physical_plan = if let Some(wrapper) = self.plugins.get::<PhysicalPlanWrapperRef>() {
            wrapper.wrap(physical_plan, ctx.query_ctx())
        } else {
            physical_plan
        };

        // A region read is a remote body that streams until drained, so a query reading several
        // sources would otherwise run one body per source and partition. Bound the reads of the
        // plan shape that can hold the budget: the native raw PromQL topology, whose only
        // multi-input node polls every input at once. A plan with any other multi-input node (a
        // join, or the union a discovered selector builds) keeps its per-scan bounds only rather
        // than take a query-wide budget its topology has not been checked against.
        if crate::promql::planner::native::native_raw_plan_bounds_region_reads(&physical_plan) {
            let target_partitions = ctx.state().config().target_partitions();
            ctx.config_mut()
                .set_extension(Arc::new(RegionReadLimiter::new(target_partitions)));
        }

        Ok(physical_plan)
    }

    /// Executes `plan` as a stream of record batches.
    ///
    /// The query is retried once with the original plan when its broadcast materialization fails
    /// before it yields a batch: a client then reads the frontend join instead of a resource
    /// error. The retry is safe for every statement that reaches this method, `INSERT ... SELECT`
    /// and `DELETE` included: `exec_dml_statement` writes nothing before it reads the first batch,
    /// and the retry only happens before one.
    #[tracing::instrument(skip_all)]
    async fn exec_query_plan(
        &self,
        plan: LogicalPlan,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        let mut ctx = self.engine_context(query_ctx)?;
        let query_ctx = ctx.query_ctx();
        let plan = if let Some(receiver_injector) =
            self.plugins.get::<RemoteDynFilterReceiverInjectorRef>()
        {
            receiver_injector.maybe_inject(plan, query_ctx.clone())
        } else {
            plan
        };

        let physical_plan = self.plan_query(&mut ctx, &plan).await?;
        let stream = self.execute_stream(&ctx, &physical_plan)?;
        let stream: SendableRecordBatchStream =
            if can_replay_without_broadcast(&query_ctx, &physical_plan, &plan)? {
                Box::pin(BroadcastFallbackStream::new(
                    stream,
                    BroadcastFallback {
                        engine: self.clone(),
                        plan,
                        query_ctx,
                        physical_plan: Some(physical_plan.clone()),
                    },
                ))
            } else {
                stream
            };

        Ok(Output::new(
            OutputData::Stream(stream),
            OutputMeta::new_with_plan(physical_plan),
        ))
    }

    #[tracing::instrument(skip_all)]
    async fn exec_dml_statement(
        &self,
        dml: DmlStatement,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        ensure!(
            matches!(dml.op, WriteOp::Insert(_) | WriteOp::Delete),
            UnsupportedExprSnafu {
                name: format!("DML op {}", dml.op),
            }
        );

        let _timer = QUERY_STAGE_ELAPSED
            .with_label_values(&[dml.op.name()])
            .start_timer();

        let default_catalog = &query_ctx.current_catalog().to_owned();
        let default_schema = &query_ctx.current_schema();
        let table_name = dml.table_name.resolve(default_catalog, default_schema);
        let table = self.find_table(&table_name, &query_ctx).await?;

        let Output { data, meta } = self
            .exec_query_plan((*dml.input).clone(), query_ctx.clone())
            .await?;
        let mut stream = match data {
            OutputData::RecordBatches(batches) => batches.as_stream(),
            OutputData::Stream(stream) => stream,
            _ => unreachable!(),
        };

        let mut affected_rows = 0;
        let mut insert_cost = 0;

        match dml.op {
            WriteOp::Insert(_) => {
                while let Some(batch) = stream.next().await {
                    let batch = batch.context(CreateRecordBatchSnafu)?;
                    let column_vectors = batch
                        .column_vectors(&table_name.to_string(), table.schema())
                        .map_err(BoxedError::new)
                        .context(QueryExecutionSnafu)?;
                    // We ignore the insert op.
                    let output = self
                        .insert(&table_name, column_vectors, query_ctx.clone())
                        .await?;
                    let (rows, cost) = output.extract_rows_and_cost();
                    affected_rows += rows;
                    insert_cost += cost;
                }
            }
            WriteOp::Delete => {
                // Read-only system tables may have no time index; reject DELETE before key lookup.
                ensure!(
                    !is_readonly_table(&table_name.schema, &table_name.table),
                    TableReadOnlySnafu {
                        table: table_name.table.to_string(),
                    }
                );
                let table_info = table.table_info();
                let table_schema = table.schema();
                let ts_column = table_schema.timestamp_column().with_context(|| {
                    MissingTimestampColumnSnafu {
                        table_name: table_info.name.clone(),
                    }
                })?;
                let key_indices = stream
                    .schema()
                    .column_schemas()
                    .iter()
                    .enumerate()
                    .filter(|(_, column)| {
                        ts_column.name == column.name
                            || table_info
                                .meta
                                .row_key_column_names()
                                .any(|name| name == &column.name)
                            || table_info
                                .meta
                                .partition_column_names()
                                .any(|name| name == &column.name)
                    })
                    .map(|(index, _)| index)
                    .collect::<Vec<_>>();
                while let Some(batch) = stream.next().await {
                    // The input plan already evaluated WHERE; storage deletes need only keys/time.
                    // Project before vector conversion because JSON2's logical Struct is a placeholder.
                    let batch = batch
                        .context(CreateRecordBatchSnafu)?
                        .try_project(&key_indices)
                        .context(CreateRecordBatchSnafu)?;
                    let column_vectors = batch
                        .column_vectors(&table_name.to_string(), table.schema())
                        .map_err(BoxedError::new)
                        .context(QueryExecutionSnafu)?;
                    affected_rows += self
                        .delete(&table_name, column_vectors, query_ctx.clone())
                        .await?;
                }
            }
            _ => unreachable!("guarded by the 'ensure!' at the beginning"),
        }
        Ok(Output::new(
            OutputData::AffectedRows(affected_rows),
            OutputMeta::new(meta.plan, insert_cost),
        ))
    }

    #[tracing::instrument(skip_all)]
    async fn delete(
        &self,
        table_name: &ResolvedTableReference,
        column_vectors: HashMap<String, VectorRef>,
        query_ctx: QueryContextRef,
    ) -> Result<usize> {
        let catalog_name = table_name.catalog.to_string();
        let schema_name = table_name.schema.to_string();
        let table_name = table_name.table.to_string();

        let request = DeleteRequest {
            catalog_name,
            schema_name,
            table_name,
            key_column_values: column_vectors,
        };

        self.state
            .table_mutation_handler()
            .context(MissingTableMutationHandlerSnafu)?
            .delete(request, query_ctx)
            .await
            .context(TableMutationSnafu)
    }

    #[tracing::instrument(skip_all)]
    async fn insert(
        &self,
        table_name: &ResolvedTableReference,
        column_vectors: HashMap<String, VectorRef>,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        let catalog_name = table_name.catalog.to_string();
        let schema_name = table_name.schema.to_string();
        let table_name = table_name.table.to_string();

        ensure!(
            !is_readonly_table(&schema_name, &table_name),
            TableReadOnlySnafu { table: table_name }
        );

        let request = InsertRequest {
            catalog_name,
            schema_name,
            table_name,
            columns_values: column_vectors,
            skip_wal: query_ctx.skip_wal(),
        };

        self.state
            .table_mutation_handler()
            .context(MissingTableMutationHandlerSnafu)?
            .insert(request, query_ctx)
            .await
            .context(TableMutationSnafu)
    }

    async fn find_table(
        &self,
        table_name: &ResolvedTableReference,
        query_context: &QueryContextRef,
    ) -> Result<TableRef> {
        let catalog_name = table_name.catalog.as_ref();
        let schema_name = table_name.schema.as_ref();
        let table_name = table_name.table.as_ref();

        self.state
            .catalog_manager()
            .table(catalog_name, schema_name, table_name, Some(query_context))
            .await
            .context(CatalogSnafu)?
            .with_context(|| TableNotFoundSnafu { table: table_name })
    }

    #[tracing::instrument(skip_all)]
    async fn create_physical_plan(
        &self,
        ctx: &mut QueryEngineContext,
        logical_plan: &LogicalPlan,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        /// Only print context on panic, to avoid cluttering logs.
        ///
        /// TODO(discord9): remove this once we catch the bug
        #[derive(Debug)]
        struct PanicLogger<'a> {
            input_logical_plan: &'a LogicalPlan,
            after_analyze: Option<LogicalPlan>,
            after_optimize: Option<LogicalPlan>,
            phy_plan: Option<Arc<dyn ExecutionPlan>>,
        }
        impl Drop for PanicLogger<'_> {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    common_telemetry::error!(
                        "Panic while creating physical plan, input logical plan: {:?}, after analyze: {:?}, after optimize: {:?}, final physical plan: {:?}",
                        self.input_logical_plan,
                        self.after_analyze,
                        self.after_optimize,
                        self.phy_plan
                    );
                }
            }
        }

        expr_depth::validate_plan(logical_plan)?;

        let mut logger = PanicLogger {
            input_logical_plan: logical_plan,
            after_analyze: None,
            after_optimize: None,
            phy_plan: None,
        };

        let _timer = metrics::CREATE_PHYSICAL_ELAPSED.start_timer();

        common_telemetry::debug!("Create physical plan, input plan: {logical_plan}");

        // Plain `EXPLAIN` is planned by DataFusion from the logical plan as it is, so it
        // shows the distributed plan without the broadcast materialization.
        if let DfLogicalPlan::Explain(_) = logical_plan {
            let state = ctx.state();
            return state
                .create_physical_plan(logical_plan)
                .await
                .map_err(Into::into);
        }

        // analyze first
        let analyzed_plan = {
            let _timer = metrics::ANALYZE_LOGICAL_ELAPSED.start_timer();
            ctx.state().analyzer().execute_and_check(
                logical_plan.clone(),
                ctx.state().config_options(),
                |_, _| {},
            )?
        };

        // The statistics of the broadcast join rewrite are taken from the analyzed plan:
        // analyzing decorrelates `EXISTS`/`IN` subqueries and moves the condition of a comma join
        // into its join, so the candidate joins of those shapes are visible to the cost
        // heuristic. Plain `EXPLAIN` returned above, so it fetches nothing.
        let dist_join_stats = self.dist_join_stats(ctx, &analyzed_plan).await;

        let state = ctx.state();

        expr_depth::validate_plan(&analyzed_plan)?;
        logger.after_analyze = Some(analyzed_plan.clone());

        common_telemetry::debug!("Create physical plan, analyzed plan: {analyzed_plan}");

        // skip optimize for MergeScan
        let optimized_plan = if let DfLogicalPlan::Extension(ext) = &analyzed_plan
            && ext.node.name() == MergeScanLogicalPlan::name()
        {
            analyzed_plan
        } else {
            let _timer = metrics::OPTIMIZE_LOGICAL_ELAPSED.start_timer();
            state
                .optimizer()
                .optimize(analyzed_plan, state, |_, _| {})?
        };

        // The broadcast rewrite runs on the optimized plan, so the projection pruning of the
        // optimizer has already narrowed both sides of the join to the columns the query reads:
        // the remote join template, the materialized build side and the payload derived from it
        // carry only those columns.
        let physical_plan = self
            .plan_optimized_with_broadcast(
                optimized_plan,
                ctx,
                state,
                dist_join_stats,
                &mut logger.after_optimize,
            )
            .await?;

        logger.phy_plan = Some(physical_plan.clone());
        drop(logger);
        Ok(physical_plan)
    }

    async fn plan_optimized_with_broadcast(
        &self,
        optimized_plan: LogicalPlan,
        ctx: &QueryEngineContext,
        state: &SessionState,
        dist_join_stats: Option<DistJoinStats>,
        after_optimize: &mut Option<LogicalPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let fallback_plan = dist_join_stats
            .as_ref()
            .filter(|stats| !stats.selected_probes.is_empty())
            .map(|_| optimized_plan.clone());
        let optimized_plan = self
            .maybe_materialize_broadcast(optimized_plan, ctx, dist_join_stats.as_ref())
            .await?;

        expr_depth::validate_plan(&optimized_plan)?;
        common_telemetry::debug!("Create physical plan, optimized plan: {optimized_plan}");
        let optimized_plan = after_optimize.insert(optimized_plan);

        let mut physical_plan = {
            let _timer = metrics::BUILD_PHYSICAL_ELAPSED.start_timer();
            state
                .query_planner()
                .create_physical_plan(optimized_plan, state)
                .await?
        };
        if let (Some(selected_probes), Some(fallback_plan)) = (
            dist_join_stats
                .map(|stats| stats.selected_probes)
                .filter(|selected| !selected.is_empty()),
            fallback_plan,
        ) && MaterializeExec::is_in_plan(&physical_plan)
            && !selected_broadcast_matches(&physical_plan, &selected_probes)
        {
            common_telemetry::debug!(
                "Selected-region broadcast routing changed during physical planning, falling back to non-broadcast plan"
            );
            let fallback_plan = after_optimize.insert(fallback_plan);
            let _timer = metrics::BUILD_PHYSICAL_ELAPSED.start_timer();
            physical_plan = state
                .query_planner()
                .create_physical_plan(fallback_plan, state)
                .await?;
        }
        Ok(physical_plan)
    }

    #[tracing::instrument(skip_all)]
    fn optimize_physical_plan(
        &self,
        ctx: &mut QueryEngineContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let _timer = metrics::OPTIMIZE_PHYSICAL_ELAPSED.start_timer();

        // skip optimize AnalyzeExec plan
        let optimized_plan = if let Some(analyze_plan) = plan.downcast_ref::<AnalyzeExec>() {
            let format = if matches!(analyze_plan.format(), ExplainFormat::PostgresJSON)
                || ctx
                    .query_ctx()
                    .explain_format()
                    .is_some_and(|format| format.eq_ignore_ascii_case("json"))
            {
                AnalyzeFormat::JSON
            } else {
                AnalyzeFormat::TEXT
            };
            // Sets the verbose flag of the query context.
            // The MergeScanExec plan uses the verbose flag to determine whether to print the plan in verbose mode.
            ctx.query_ctx().set_explain_verbose(analyze_plan.verbose());

            Arc::new(DistAnalyzeExec::new(
                analyze_plan.input().clone(),
                analyze_plan.verbose(),
                format,
            ))
        } else {
            plan
        };

        Ok(optimized_plan)
    }

    /// Validates the Flow memory budget declared by the extensions of
    /// `query_ctx`, if any, and returns the requested byte count.
    ///
    /// `Ok(None)` means the query declares no budget of its own and runs on the
    /// node-wide pool, exactly as before the option existed.
    ///
    /// # Enterprise gating
    ///
    /// `max_memory` is an enterprise flow option, so a build without the
    /// `enterprise` feature does not support it. Such a build must not silently
    /// run the query on the node-wide pool either: a declared budget is refused
    /// with the `UnsupportedFlowMemoryBudget` query error, so a limit that is not
    /// enforced cannot be mistaken for one that is.
    ///
    /// This is the rule every entry point shares, so it also runs for a context
    /// that already carries a scope: an explicit scope wins over the extension
    /// when choosing the pool, but it does not make a declaration this build
    /// cannot enforce - or cannot parse - acceptable.
    fn flow_memory_budget(query_ctx: &QueryContextRef) -> Result<Option<u64>> {
        #[cfg(not(feature = "enterprise"))]
        {
            if query_ctx.extensions().contains_key(FLOW_MAX_MEMORY_BYTES) {
                return UnsupportedFlowMemoryBudgetSnafu {
                    reason: common_meta::ddl::create_flow::FLOW_MAX_MEMORY_UNSUPPORTED_MSG
                        .to_string(),
                }
                .fail();
            }
            Ok(None)
        }
        #[cfg(feature = "enterprise")]
        {
            let extensions = query_ctx.extensions();
            let Some(raw) = extensions.get(FLOW_MAX_MEMORY_BYTES) else {
                return Ok(None);
            };
            // A declared bound that cannot be parsed is refused, never ignored:
            // the caller asked for a limit, so running unbounded behind a
            // successful response is the one outcome it must not get.
            let bytes = raw.trim().parse::<u64>().ok().filter(|bytes| *bytes > 0);
            bytes.map(Some).ok_or_else(|| {
                InvalidQueryContextExtensionSnafu {
                    reason: format!(
                        "{FLOW_MAX_MEMORY_BYTES} must be a positive decimal byte count, got `{raw}`"
                    ),
                }
                .build()
            })
        }
    }

    /// Builds the process-local memory scope a Flow asked for through the query
    /// extensions of `query_ctx`, or returns `Ok(None)` when the query declares
    /// no budget of its own.
    ///
    /// The declaration is validated by [`Self::flow_memory_budget`], which is
    /// where the `enterprise` gate lives; the derivation below stays compiled in
    /// every build, because gating it would fork the runtime behaviour.
    ///
    /// A Flow declares its budget with [`FLOW_MAX_MEMORY_BYTES`] (a decimal
    /// byte count) and names itself with [`FLOW_ID`]. Turning that declaration
    /// into the pool the query actually runs against is what keeps a single
    /// Flow from taking down the process that executes it: the Flow fails its
    /// own query on exhaustion instead of draining the pool every other query
    /// in the process shares.
    ///
    /// The pool is always nested under the node-wide pool by
    /// [`QueryEngineState::runtime_env_with_memory_pool`], so every byte a Flow
    /// reserves is charged to `query.memory_pool_size` as well. That nesting,
    /// not the declared number, is what bounds the process: a budget wider than
    /// the node pool simply hits the node pool first.
    ///
    /// The allocation policy is the engine's own
    /// `experimental_memory_pool_policy`: a scoped pool must not behave
    /// differently from the pool it is nested in, or the same query would be
    /// rejected or spilled differently depending on whether its Flow declared a
    /// budget.
    ///
    /// With the default `Greedy` policy the sum of all Flow reservations plus
    /// ordinary reservations stays within the node limit: every tracked
    /// reservation is checked against both pools. The experimental `Fair` policy
    /// is *not* a bound on the node's total - it keeps the pre-existing
    /// `FairSpillPool` semantics, where a spillable consumer is checked against
    /// its current fair share rather than against the pool total - and neither
    /// policy enforces the infallible [`MemoryPool::grow`][grow]. The budget
    /// therefore bounds tracked, spill-checkable reservations, not process RSS.
    ///
    /// [grow]: datafusion::execution::memory_pool::MemoryPool::grow
    ///
    /// # Trust boundary
    ///
    /// The extension is supplied by the client. `servers/src/grpc/flight.rs`
    /// reads the Flow hints from the request metadata and builds the query
    /// context with them *before* authentication runs, so the budget must not
    /// be treated as an authorization decision. It is safe only because of the
    /// nesting above: a forged budget can repartition the node pool between
    /// flows - hand one Flow a narrow slice and another a wide one - but for
    /// growths that consult the pool it can never make the process reserve more
    /// than `query.memory_pool_size` (under the default policy; see the caveats
    /// above). For the same reason no internal-channel gate is needed here: a
    /// default distributed deployment has no internal listener at all
    /// (`frontend/src/frontend.rs` leaves `internal_grpc` unset), so there is
    /// no privileged entry point that could be trusted over this one.
    fn flow_memory_scope(&self, query_ctx: &QueryContextRef) -> Result<Option<QueryMemoryScope>> {
        let Some(requested) = Self::flow_memory_budget(query_ctx)? else {
            return Ok(None);
        };
        let extensions = query_ctx.extensions();
        // `-` keeps log lines parseable when the optional id is absent.
        let flow_id = extensions.get(FLOW_ID).map(String::as_str).unwrap_or("-");

        // A budget that does not fit the address space is clamped to `usize::MAX`.
        let effective = usize::try_from(requested).unwrap_or(usize::MAX);

        // Ties the scoped pool - and every exhaustion error it reports - to the
        // Flow that owns it. The extensions name the Flow by id only, so the
        // label is `flow:<id>`; a caller that knows the name labels an explicit
        // scope with it instead.
        let label = match extensions.get(FLOW_ID) {
            Some(id) => format!("flow:{id}"),
            None => "flow".to_string(),
        };

        common_telemetry::debug!(
            "Query runs against a Flow-scoped memory pool: flow_id={}, scope={}, \
             effective_bytes={}, requested_bytes={}",
            flow_id,
            label,
            effective,
            requested
        );

        Ok(Some(QueryMemoryScope::new(
            label,
            bounded_memory_pool(effective, self.state.memory_pool_policy()),
        )))
    }
}

/// Checks that any broadcast probe [`MergeScanExec`] whose table was priced from selected
/// regions still routes to that exact region set and [`RouteLayout`].
///
/// Build-side scans and unrelated scans (such as `ScalarSubqueryExec` in the `SELECT` list) are
/// ignored because the build side is priced from whole-table statistics.
fn selected_broadcast_matches(
    plan: &Arc<dyn ExecutionPlan>,
    selected_probes: &BTreeMap<TableId, SelectedProbeStats>,
) -> bool {
    fn visit(
        plan: &Arc<dyn ExecutionPlan>,
        selected_probes: &BTreeMap<TableId, SelectedProbeStats>,
        found_broadcast: &mut bool,
    ) -> bool {
        if let Some(scan) = plan.downcast_ref::<MergeScanExec>()
            && plan
                .children()
                .iter()
                .any(|child| child.downcast_ref::<MaterializeExec>().is_some())
        {
            *found_broadcast = true;
            let Some(layout) = scan.route_layout() else {
                return false;
            };
            if let Some(expected) = selected_probes.get(&layout.table_id()) {
                if layout != &expected.route_layout {
                    return false;
                }
                let mut regions = scan.regions().to_vec();
                regions.sort_unstable();
                if regions != expected.regions {
                    return false;
                }
            }
        }
        plan.children()
            .iter()
            .all(|child| visit(child, selected_probes, found_broadcast))
    }

    let mut found_broadcast = false;
    visit(plan, selected_probes, &mut found_broadcast) && found_broadcast
}

/// The replanning of a query whose broadcast materialization failed, with the switch that turns
/// the rewrite off: the second plan is the frontend join of the default planner.
struct BroadcastFallback {
    engine: DatafusionQueryEngine,
    plan: LogicalPlan,
    query_ctx: QueryContextRef,
    /// The plan that failed, until the retry starts. Its build side is released before the
    /// original plan is planned, as the output metadata of the query keeps it alive and it charges
    /// the same memory pool. The plan is then dropped instead of being held for the rest of the
    /// retry, so the builds of its other joins are not kept alive next to the ones of the retry.
    physical_plan: Option<Arc<dyn ExecutionPlan>>,
}

impl BroadcastFallback {
    /// Plans and starts `plan` again without the broadcast materialization.
    fn replan(&mut self) -> BoxFuture<'static, Result<SendableRecordBatchStream>> {
        let engine = self.engine.clone();
        let plan = self.plan.clone();
        let mut query_ctx = (*self.query_ctx).clone();
        query_ctx.set_disable_broadcast_materialize();

        let abandoned = self.physical_plan.take();

        async move {
            // The retry runs against the pool the abandoned plan charged: the build sides it
            // materialized are released first - a build side that is still being read is
            // cancelled - so a query that fits is not refused for the memory of the plan it
            // replaces. The plan is dropped right after the release: nothing of a query that is
            // not running may stay alive here.
            if let Some(abandoned) = abandoned {
                MaterializeExec::release_cached_build(&abandoned).await;
                drop(abandoned);
            }

            let mut ctx = engine.engine_context(Arc::new(query_ctx))?;
            let physical_plan = engine.plan_query(&mut ctx, &plan).await?;
            engine.execute_stream(&ctx, &physical_plan)
        }
        .boxed()
    }
}

/// Whether the output stream of a query may be retried with the original plan.
///
/// A client of the statement sees the stream as it is produced, so a retry replays the query from
/// its start: it is only possible while no batch has been yielded, and the original plan is tried
/// at most once.
#[derive(Debug, Default)]
struct BroadcastFallbackPolicy {
    /// Whether the original plan has already been run for this query.
    retried: bool,
    /// Batches of the current stream handed to the client.
    yielded: usize,
}

impl BroadcastFallbackPolicy {
    /// Whether the failure of the current stream falls back to the original plan.
    ///
    /// Only a broadcast materialization that fails before the stream produced anything is
    /// retried: a later failure would make the client read a query twice, and any other failure
    /// concerns the rest of the query, which the original plan would fail on as well.
    fn allows_retry(&self, err: &common_recordbatch::error::Error) -> bool {
        !self.retried && self.yielded == 0 && BroadcastMaterializeError::is_in_chain(err)
    }
}

/// The stream of a query plan, replaced by the original plan when its broadcast materialization
/// fails before the first batch.
struct BroadcastFallbackStream {
    fallback: BroadcastFallback,
    policy: BroadcastFallbackPolicy,
    current: FallbackStream,
    /// The schema of the query, which both plans produce.
    schema: SchemaRef,
}

/// The stream of the current plan, or the original plan being planned and started.
enum FallbackStream {
    Streaming(SendableRecordBatchStream),
    Replanning(BoxFuture<'static, Result<SendableRecordBatchStream>>),
    /// The current stream is drained. It is kept instead of being dropped, so the terminal metrics
    /// of the plan that produced the output stay readable; it is never polled again.
    Finished(SendableRecordBatchStream),
    /// The original plan failed to start; the query has nothing left to yield.
    Failed,
}

impl BroadcastFallbackStream {
    fn new(stream: SendableRecordBatchStream, fallback: BroadcastFallback) -> Self {
        let schema = stream.schema();
        Self {
            fallback,
            policy: BroadcastFallbackPolicy::default(),
            current: FallbackStream::Streaming(stream),
            schema,
        }
    }
}

impl RecordBatchStream for BroadcastFallbackStream {
    fn name(&self) -> &str {
        match &self.current {
            FallbackStream::Streaming(stream) | FallbackStream::Finished(stream) => stream.name(),
            _ => "BroadcastFallbackStream",
        }
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        match &self.current {
            FallbackStream::Streaming(stream) | FallbackStream::Finished(stream) => {
                stream.output_ordering()
            }
            _ => None,
        }
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        match &self.current {
            FallbackStream::Streaming(stream) | FallbackStream::Finished(stream) => {
                stream.metrics()
            }
            _ => None,
        }
    }
}

impl Stream for BroadcastFallbackStream {
    type Item = common_recordbatch::error::Result<common_recordbatch::RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            // The state is moved out so that a poll may replace it with the next one.
            match std::mem::replace(&mut this.current, FallbackStream::Failed) {
                FallbackStream::Streaming(mut stream) => {
                    match Pin::new(&mut stream).poll_next(cx) {
                        Poll::Pending => {
                            this.current = FallbackStream::Streaming(stream);
                            return Poll::Pending;
                        }
                        Poll::Ready(Some(Ok(batch))) => {
                            // A zero-row batch (e.g. from a sibling `UNION ALL` branch) hands
                            // nothing to the client, so it does not close the retry window.
                            if batch.num_rows() > 0 {
                                this.policy.yielded += 1;
                            }
                            this.current = FallbackStream::Streaming(stream);
                            return Poll::Ready(Some(Ok(batch)));
                        }
                        Poll::Ready(Some(Err(err))) => {
                            if !this.policy.allows_retry(&err) {
                                this.current = FallbackStream::Streaming(stream);
                                return Poll::Ready(Some(Err(err)));
                            }
                            this.policy.retried = true;
                            common_telemetry::warn!(
                                %err;
                                "Broadcast materialization failed before the first batch, \
                                 retrying the query with the original plan"
                            );
                            // The build side of the broadcast is evaluated before the query yields
                            // anything, so the client has not seen the failed plan.
                            this.current = FallbackStream::Replanning(this.fallback.replan());
                        }
                        Poll::Ready(None) => {
                            this.current = FallbackStream::Finished(stream);
                            return Poll::Ready(None);
                        }
                    }
                }
                FallbackStream::Replanning(mut replan) => match replan.as_mut().poll(cx) {
                    Poll::Pending => {
                        this.current = FallbackStream::Replanning(replan);
                        return Poll::Pending;
                    }
                    Poll::Ready(Ok(stream)) => {
                        this.schema = stream.schema();
                        this.current = FallbackStream::Streaming(stream);
                        // Poll the original plan in this poll, so the retry costs no wake-up.
                    }
                    Poll::Ready(Err(err)) => {
                        common_telemetry::warn!(
                            err;
                            "Failed to execute the original plan of the broadcast fallback"
                        );
                        return Poll::Ready(Some(Err(common_recordbatch::error::ExternalSnafu
                            .into_error(BoxedError::new(err)))));
                    }
                },
                FallbackStream::Finished(stream) => {
                    this.current = FallbackStream::Finished(stream);
                    return Poll::Ready(None);
                }
                FallbackStream::Failed => return Poll::Ready(None),
            }
        }
    }
}

#[async_trait]
impl QueryEngine for DatafusionQueryEngine {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn planner(&self) -> Arc<dyn LogicalPlanner> {
        Arc::new(DfLogicalPlanner::new(self.state.clone()))
    }

    fn name(&self) -> &str {
        "datafusion"
    }

    async fn describe(
        &self,
        plan: LogicalPlan,
        _query_ctx: QueryContextRef,
    ) -> Result<DescribeResult> {
        Ok(DescribeResult { logical_plan: plan })
    }

    async fn execute(&self, plan: LogicalPlan, query_ctx: QueryContextRef) -> Result<Output> {
        match plan {
            LogicalPlan::Dml(dml) => self.exec_dml_statement(dml, query_ctx).await,
            _ => self.exec_query_plan(plan, query_ctx).await,
        }
    }

    /// Note in SQL queries, aggregate names are looked up using
    /// lowercase unless the query uses quotes. For example,
    ///
    /// `SELECT MY_UDAF(x)...` will look for an aggregate named `"my_udaf"`
    /// `SELECT "my_UDAF"(x)` will look for an aggregate named `"my_UDAF"`
    ///
    /// So it's better to make UDAF name lowercase when creating one.
    fn register_aggregate_function(&self, func: AggregateUDF) {
        self.state.register_aggr_function(func);
    }

    /// Register an scalar function.
    /// Will override if the function with same name is already registered.
    fn register_scalar_function(&self, func: ScalarFunctionFactory) {
        self.state.register_scalar_function(func);
    }

    fn register_table_function(&self, func: Arc<TableFunction>) {
        self.state.register_table_function(func);
    }

    fn register_window_function(&self, func: WindowUDF) {
        self.state.register_window_function(func);
    }

    fn read_table(&self, table: TableRef) -> Result<DataFrame> {
        self.state.read_table(table).map_err(Into::into)
    }

    fn with_flow_memory_scope_fallible(
        &self,
        query_ctx: QueryContextRef,
    ) -> Result<QueryContextRef> {
        // The declaration is validated before the early return below, so an
        // explicit scope cannot hide a budget this build cannot enforce or
        // cannot parse.
        Self::flow_memory_budget(&query_ctx)?;
        // Only the resolution can fail, so an already scoped context is returned
        // as is, without re-deriving (and possibly re-creating) its pool: the
        // explicit scope wins.
        if query_ctx.memory_scope().is_some() {
            return Ok(query_ctx);
        }
        let Some(scope) = self.flow_memory_scope(&query_ctx)? else {
            return Ok(query_ctx);
        };
        // A plain clone rather than `fork`: the scope is per-request state, while
        // the mutable session data (`USE db`, the current user, session
        // variables) has to stay shared with the request that is still running.
        let mut scoped = (*query_ctx).clone();
        scoped.set_memory_scope(scope);
        Ok(Arc::new(scoped))
    }

    fn engine_context(&self, query_ctx: QueryContextRef) -> Result<QueryEngineContext> {
        let mut state = self.state.session_state();
        // A process-local memory scope replaces the engine-wide pool for this
        // unit of work only. Rebuild before applying per-query config so the
        // options/timezone/extensions below land on the final state.
        //
        // The resolved scope is recorded on the query context - on a copy, never
        // in the caller's shared `QueryContext` - and not merely installed on
        // this state, because one logical request re-enters the engine several
        // times with the same context: server-side plan composition calls
        // `execute` again for the sub-plan it built, and the DML path runs its
        // input query through `exec_query_plan`. Every one of those executions
        // calls `engine_context` again, so without a recorded scope each would
        // derive a *fresh* full budget from the extension and a single request
        // could hold several budgets at once. With the scope recorded, all of
        // them resolve to the same pool and share one budget.
        //
        // A context that already carries a scope - an explicit one installed by
        // the process that owns the unit of work, or one recorded at the request
        // entry - is used unchanged: an explicit scope always wins over a budget
        // declared through query extensions, because the extension is only a
        // request from whoever issued the query. Queries with neither run on the
        // engine pool unchanged.
        //
        // Resolution is fallible: a build without the `enterprise` feature does
        // not support the `max_memory` flow option, so a declared budget fails
        // this query here instead of running it unbudgeted. The request entry
        // rejects it first, so this is the backstop for an execution that is
        // entered directly - not the only place the promise is kept.
        let query_ctx = self.with_flow_memory_scope_fallible(query_ctx)?;
        if let Some(pool) = query_ctx.memory_scope().map(QueryMemoryScope::pool) {
            let session_id = state.session_id().to_string();
            let runtime_env = self.state.runtime_env_with_memory_pool(pool);
            state = SessionStateBuilder::new_from_existing(state)
                .with_session_id(session_id)
                .with_runtime_env(runtime_env)
                .build();
        }
        // `apply_query_options` forks again, and its snapshot keeps the scope.
        let query_ctx = self.state.apply_query_options(&mut state, query_ctx)?;
        state.config_mut().set_extension(query_ctx.clone());
        state.config_mut().set_extension(self.state.clone());
        // configure execution options
        state.config_mut().options_mut().execution.time_zone =
            Some(query_ctx.timezone().to_string());

        state
            .config_mut()
            .options_mut()
            .extensions
            .insert(FunctionContext {
                query_ctx: query_ctx.clone(),
                state: self.engine_state().function_state(),
            });

        // The PromQL planner registers the query's annotation collector in the session state it
        // planned with. Execution builds its task context from a fresh state, so the same
        // collector is looked up again by query id here; without it a native kernel's warnings
        // and infos would be recorded into an object nobody reads.
        if let Some(collector) = query_ctx
            .remote_query_id()
            .map(common_query::promql_annotations::promql_annotation_collector)
        {
            state
                .config_mut()
                .options_mut()
                .extensions
                .insert(collector);
        }

        // Carry scheduled Flow time through ConfigOptions.extensions so that
        // the distributed plan analyzer can read it during expression
        // simplification (preventing wall-clock constant-folding of `now()`).
        state
            .config_mut()
            .options_mut()
            .extensions
            .insert(ScheduledTimeExtension {
                scheduled_time: crate::options::scheduled_time_from_ctx(&query_ctx),
            });

        let config_options = state.config_options().clone();
        let _ = state
            .execution_props_mut()
            .config_options
            .insert(config_options);

        // Apply scheduled time from query context if present, so that `now()` /
        // `current_timestamp()` functions evaluate against the logical scheduled time
        // rather than wall-clock.
        match crate::options::parse_scheduled_time_datetime(&query_ctx.extensions()) {
            Ok(Some(scheduled_rt)) => {
                state.execution_props_mut().query_execution_start_time = Some(scheduled_rt);
            }
            Ok(None) => {}
            Err(err) => {
                common_telemetry::warn!(err; "Ignoring invalid scheduled time query extension");
            }
        }

        Ok(QueryEngineContext::new(state, query_ctx))
    }

    fn engine_state(&self) -> &QueryEngineState {
        &self.state
    }
}

impl QueryExecutor for DatafusionQueryEngine {
    #[tracing::instrument(skip_all)]
    fn execute_stream(
        &self,
        ctx: &QueryEngineContext,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<SendableRecordBatchStream> {
        let query_ctx = ctx.query_ctx();
        let explain_verbose = query_ctx.explain_verbose();
        let should_collect_region_watermark =
            should_collect_region_watermark_from_query_ctx(&query_ctx)?;
        let output_partitions = plan.properties().output_partitioning().partition_count();
        if explain_verbose {
            common_telemetry::info!("Executing query plan, output_partitions: {output_partitions}");
        }

        let exec_timer = metrics::EXEC_PLAN_ELAPSED.start_timer();
        let task_ctx = ctx.build_task_ctx();
        let span = Span::current();

        if scan_read_policy(&query_ctx) == ScanReadPolicy::BulkOnce
            && let Some(progress) = TableProgress::of(plan)
        {
            let (df_stream, watermark) = merge_partitions(plan, task_ctx, progress)?;
            let mut stream = RecordBatchStreamAdapter::try_new_with_span(df_stream, span)
                .context(error::ConvertDfRecordBatchStreamSnafu)
                .map_err(BoxedError::new)
                .context(QueryExecutionSnafu)?;
            stream.set_metrics2(plan.clone());
            stream.set_query_load_region_id(query_load_region_id(plan));
            stream.set_query_stat_counters(query_stat_counters(plan));
            stream.set_explain_verbose(explain_verbose);
            let stream = OnDone::new(Box::pin(stream), move || {
                exec_timer.stop_and_record();
            });
            return Ok(Box::pin(TableWatermarkStream::new(
                Box::pin(stream),
                watermark,
            )));
        }

        match plan.properties().output_partitioning().partition_count() {
            0 => {
                let schema = Arc::new(
                    Schema::try_from(plan.schema())
                        .map_err(BoxedError::new)
                        .context(QueryExecutionSnafu)?,
                );
                Ok(Box::pin(EmptyRecordBatchStream::new(schema)))
            }
            1 => {
                let precomputed_estimated_rows = (query_ctx.is_explain_analyze()
                    && plan.downcast_ref::<DistAnalyzeExec>().is_none())
                .then(|| {
                    Arc::from(common_recordbatch::adapter::collect_plan_estimated_rows(
                        plan.as_ref(),
                    ))
                });
                let df_stream = plan.execute(0, task_ctx)?;
                let mut stream = RecordBatchStreamAdapter::try_new_with_span(df_stream, span)
                    .context(error::ConvertDfRecordBatchStreamSnafu)
                    .map_err(BoxedError::new)
                    .context(QueryExecutionSnafu)?;
                stream.set_metrics2(plan.clone());
                stream.set_query_load_region_id(query_load_region_id(plan));
                stream.set_query_stat_counters(query_stat_counters(plan));
                stream.set_estimated_rows(precomputed_estimated_rows);
                stream.set_explain_verbose(explain_verbose);
                let stream = OnDone::new(Box::pin(stream), move || {
                    let exec_cost = exec_timer.stop_and_record();
                    if explain_verbose {
                        common_telemetry::info!(
                            "DatafusionQueryEngine execute 1 stream, cost: {:?}s",
                            exec_cost,
                        );
                    }
                });
                Ok(maybe_attach_region_watermark_metrics(
                    Box::pin(stream),
                    plan.clone(),
                    should_collect_region_watermark,
                ))
            }
            _ => {
                let precomputed_estimated_rows = (query_ctx.is_explain_analyze()
                    && plan.downcast_ref::<DistAnalyzeExec>().is_none())
                .then(|| {
                    Arc::from(common_recordbatch::adapter::collect_plan_estimated_rows(
                        plan.as_ref(),
                    ))
                });
                // merge into a single partition
                let merged_plan = CoalescePartitionsExec::new(plan.clone());
                // CoalescePartitionsExec must produce a single partition
                assert_eq!(
                    1,
                    merged_plan
                        .properties()
                        .output_partitioning()
                        .partition_count()
                );
                let df_stream = merged_plan.execute(0, task_ctx)?;
                let mut stream = RecordBatchStreamAdapter::try_new_with_span(df_stream, span)
                    .context(error::ConvertDfRecordBatchStreamSnafu)
                    .map_err(BoxedError::new)
                    .context(QueryExecutionSnafu)?;
                stream.set_metrics2(plan.clone());
                stream.set_query_load_region_id(query_load_region_id(plan));
                stream.set_query_stat_counters(query_stat_counters(plan));
                stream.set_estimated_rows(precomputed_estimated_rows);
                stream.set_explain_verbose(explain_verbose);
                let stream = OnDone::new(Box::pin(stream), move || {
                    let exec_cost = exec_timer.stop_and_record();
                    if explain_verbose {
                        common_telemetry::info!(
                            "DatafusionQueryEngine execute {output_partitions} stream, cost: {:?}s",
                            exec_cost
                        );
                    }
                });
                Ok(maybe_attach_region_watermark_metrics(
                    Box::pin(stream),
                    plan.clone(),
                    should_collect_region_watermark,
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fmt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use api::v1::SemanticType;
    use arrow::array::{ArrayRef, StringArray, UInt64Array};
    use arrow_schema::{DataType as ArrowDataType, Field};
    use async_trait::async_trait;
    use catalog::RegisterTableRequest;
    use catalog::information_schema::{
        DatanodeInspectRequest, InformationExtension, InformationExtensionRef,
    };
    use catalog::kvbackend::{KvBackendCatalogManager, KvBackendCatalogManagerBuilder};
    use common_base::memory_limit::MemoryLimit;
    use common_base::readable_size::ReadableSize;
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, NUMBERS_TABLE_ID};
    use common_error::ext::BoxedError;
    use common_meta::cache::{
        CacheRegistryBuilder, LayeredCacheRegistryBuilder, new_table_info_cache,
        new_table_name_cache, new_table_route_cache,
    };
    use common_meta::cluster::NodeInfo;
    use common_meta::datanode::{RegionManifestInfo, RegionStat};
    use common_meta::key::flow::flow_state::FlowStat;
    use common_meta::key::table_info::{TableInfoKey, TableInfoValue};
    use common_meta::key::table_name::{TableNameKey, TableNameValue};
    use common_meta::key::table_route::{TableRouteManager, TableRouteValue};
    use common_meta::key::{MetadataKey, MetadataValue};
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::kv_backend::{KvBackend, TxnService};
    use common_meta::rpc::router::{Region, RegionRoute};
    use common_meta::rpc::store::PutRequest;
    use common_procedure::ProcedureInfo;
    use common_recordbatch::{
        EmptyRecordBatchStream, RecordBatch, SendableRecordBatchStream, util,
    };
    use datafusion::datasource::DefaultTableSource;
    use datafusion::execution::TaskContext;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    #[cfg(feature = "enterprise")]
    use datafusion::execution::memory_pool::MemoryPool;
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit as DfMemoryLimit};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_plan::display::{DisplayAs, DisplayFormatType};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, JoinOn, PartitionMode};
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion::physical_plan::test::TestMemoryExec;
    use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
    use datafusion::prelude::{col, lit};
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_common::utils::memory::RecordBatchMemoryCounter;
    use datafusion_common::{DataFusionError, JoinType, NullEquality, ScalarValue};
    use datafusion_expr::LogicalPlanBuilder;
    use datafusion_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
    use datafusion_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
    };
    use datafusion_physical_expr::expressions::Column;
    use datatypes::extension::json::Json2ExtensionType;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, SchemaBuilder, SchemaRef};
    use datatypes::vectors::{Helper, UInt32Vector, VectorRef};
    use partition::cache::new_partition_info_cache;
    use session::context::{QueryContext, QueryContextBuilder, QueryMemoryScope};
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder, RegionMetadataRef};
    use store_api::region_engine::{
        PrepareRequest, QueryScanContext, RawLabelSource, RegionRole, RegionScanner,
        ScannerProperties,
    };
    use store_api::storage::{RegionId, ScanRequest};
    use table::metadata::{TableInfoBuilder, TableMetaBuilder};
    use table::table::adapter::DfTableProviderAdapter;
    use table::table::numbers::{NUMBERS_TABLE_NAME, NumbersTable};
    use table::table::scan::RegionScanExec;
    use table::test_util::EmptyTable;
    use table::test_util::table_info::test_table_info;

    use super::*;
    use crate::dist_plan::{MaterializeBroadcastJoin, MaterializeExec, MaterializedInput};
    use crate::options::{FLOW_ID, QueryMemoryPoolPolicy, QueryOptions};
    use crate::parser::{QueryLanguageParser, QueryStatement};
    use crate::query_engine::{QueryEngineFactory, QueryEngineRef, bounded_memory_pool};

    #[derive(Debug)]
    struct RecordingScanner {
        schema: SchemaRef,
        metadata: RegionMetadataRef,
        properties: ScannerProperties,
        update_calls: Arc<AtomicUsize>,
        last_filter_len: Arc<AtomicUsize>,
    }

    impl RecordingScanner {
        fn new(
            schema: SchemaRef,
            metadata: RegionMetadataRef,
            update_calls: Arc<AtomicUsize>,
            last_filter_len: Arc<AtomicUsize>,
        ) -> Self {
            Self {
                schema,
                metadata,
                properties: ScannerProperties::default(),
                update_calls,
                last_filter_len,
            }
        }
    }

    impl RegionScanner for RecordingScanner {
        fn name(&self) -> &str {
            "RecordingScanner"
        }

        fn properties(&self) -> &ScannerProperties {
            &self.properties
        }

        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn metadata(&self) -> RegionMetadataRef {
            self.metadata.clone()
        }

        fn prepare(&mut self, request: PrepareRequest) -> std::result::Result<(), BoxedError> {
            self.properties.prepare(request);
            Ok(())
        }

        fn scan_partition(
            &self,
            _ctx: &QueryScanContext,
            _metrics_set: &ExecutionPlanMetricsSet,
            _partition: usize,
        ) -> std::result::Result<SendableRecordBatchStream, BoxedError> {
            Ok(Box::pin(EmptyRecordBatchStream::new(self.schema.clone())))
        }

        fn has_predicate_without_region(&self) -> bool {
            true
        }

        fn raw_series_schema(
            &self,
            _label_source: &RawLabelSource,
        ) -> std::result::Result<Option<Arc<datatypes::series::samples::SeriesSchema>>, BoxedError>
        {
            Ok(Some(Arc::new(datatypes::series::samples::SeriesSchema {
                fields: Arc::from([datatypes::series::samples::FieldSpec { name: "ts".into() }]),
                eval_grid: None,
            })))
        }

        fn add_dyn_filter_to_predicate(
            &mut self,
            filter_exprs: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Vec<bool> {
            self.update_calls.fetch_add(1, Ordering::Relaxed);
            self.last_filter_len
                .store(filter_exprs.len(), Ordering::Relaxed);
            vec![true; filter_exprs.len()]
        }

        fn set_logical_region(&mut self, logical_region: bool) {
            self.properties.set_logical_region(logical_region);
        }

        fn set_query_load_region_id(&mut self, region_id: store_api::storage::RegionId) {
            self.properties.set_query_load_region_id(region_id);
        }
    }

    impl DisplayAs for RecordingScanner {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "RecordingScanner")
        }
    }

    fn build_query_load_region_scan(
        query_load_region_id: Option<RegionId>,
    ) -> Arc<dyn ExecutionPlan> {
        build_region_scan(query_load_region_id, None)
    }

    fn build_query_stat_counter_region_scan(
        counters: RegionQueryStatCounters,
    ) -> Arc<dyn ExecutionPlan> {
        build_region_scan(None, Some(counters))
    }

    fn build_region_scan(
        query_load_region_id: Option<RegionId>,
        query_stat_counters: Option<RegionQueryStatCounters>,
    ) -> Arc<dyn ExecutionPlan> {
        build_region_scan_exec(query_load_region_id, query_stat_counters)
    }

    fn build_region_scan_exec(
        query_load_region_id: Option<RegionId>,
        query_stat_counters: Option<RegionQueryStatCounters>,
    ) -> Arc<RegionScanExec> {
        let schema = Arc::new(datatypes::schema::Schema::new(vec![ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )]));

        let mut metadata_builder = RegionMetadataBuilder::new(RegionId::new(1024, 1));
        metadata_builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            })
            .primary_key(vec![]);
        let metadata = Arc::new(metadata_builder.build().unwrap());
        let mut scanner = RecordingScanner::new(
            schema,
            metadata,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        );
        if let Some(region_id) = query_load_region_id {
            scanner.set_query_load_region_id(region_id);
        }
        if let Some(counters) = query_stat_counters {
            scanner.properties.set_query_stat_counters(counters);
        }

        Arc::new(RegionScanExec::new(Box::new(scanner), ScanRequest::default(), None).unwrap())
    }

    fn build_series_scan(
        query_load_region_id: Option<RegionId>,
        query_stat_counters: Option<RegionQueryStatCounters>,
    ) -> Arc<dyn ExecutionPlan> {
        build_region_scan_exec(query_load_region_id, query_stat_counters)
            .try_to_series_scan(RawLabelSource::Explicit)
            .unwrap()
            .expect("RecordingScanner supports a native series scan")
    }

    fn build_mixed_scan_plan(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(CrossJoinExec::new(left, right))
    }

    fn query_stat_counters_for_test() -> RegionQueryStatCounters {
        RegionQueryStatCounters {
            query_cpu_time: Arc::new(AtomicU64::new(0)),
            query_scanned_bytes: Arc::new(AtomicU64::new(0)),
        }
    }

    #[test]
    fn query_load_region_id_reads_native_series_scan() {
        let region_id = RegionId::new(1024, 42);
        let scan = build_series_scan(Some(region_id), None);

        assert_eq!(super::query_load_region_id(&scan), Some(region_id.as_u64()));
    }

    #[test]
    fn query_load_region_id_accepts_mixed_scans_for_same_region() {
        let region_id = RegionId::new(1024, 42);
        let left = build_query_load_region_scan(Some(region_id));
        let right = build_series_scan(Some(region_id), None);
        let plan = build_mixed_scan_plan(left, right);

        assert_eq!(super::query_load_region_id(&plan), Some(region_id.as_u64()));
    }

    #[test]
    fn query_load_region_id_rejects_mixed_region_scans() {
        let left = build_query_load_region_scan(Some(RegionId::new(1024, 42)));
        let right = build_series_scan(Some(RegionId::new(1024, 43)), None);
        let plan = build_mixed_scan_plan(left, right);

        assert!(super::query_load_region_id(&plan).is_none());
    }

    #[test]
    fn query_load_region_id_ignores_scans_without_region_id() {
        let query_load_region_id = RegionId::new(1024, 42);
        let scan_without_region_id = build_query_load_region_scan(None);
        let scan_with_region_id = build_query_load_region_scan(Some(query_load_region_id));
        let on: JoinOn = vec![(
            Arc::new(Column::new("ts", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("ts", 0)) as Arc<dyn PhysicalExpr>,
        )];
        let plan: Arc<dyn ExecutionPlan> = Arc::new(
            HashJoinExec::try_new(
                scan_without_region_id,
                scan_with_region_id,
                on,
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNull,
                false,
            )
            .unwrap(),
        );

        assert_eq!(
            super::query_load_region_id(&plan),
            Some(query_load_region_id.as_u64())
        );
    }

    #[test]
    fn query_stat_counters_reads_native_series_scan() {
        let counters = query_stat_counters_for_test();
        let scan = build_series_scan(None, Some(counters.clone()));

        let actual = super::query_stat_counters(&scan).unwrap();
        assert!(Arc::ptr_eq(
            &actual.query_cpu_time,
            &counters.query_cpu_time
        ));
        assert!(Arc::ptr_eq(
            &actual.query_scanned_bytes,
            &counters.query_scanned_bytes
        ));
    }

    #[test]
    fn query_stat_counters_returns_shared_counter_for_mixed_scan_plan() {
        let counters = query_stat_counters_for_test();
        let left = build_query_stat_counter_region_scan(counters.clone());
        let right = build_series_scan(None, Some(counters.clone()));
        let plan = build_mixed_scan_plan(left, right);

        let actual = super::query_stat_counters(&plan).unwrap();
        assert!(Arc::ptr_eq(
            &actual.query_cpu_time,
            &counters.query_cpu_time
        ));
        assert!(Arc::ptr_eq(
            &actual.query_scanned_bytes,
            &counters.query_scanned_bytes
        ));
    }

    #[test]
    fn query_stat_counters_rejects_mixed_counter_plan_with_series_scan() {
        let left = build_query_stat_counter_region_scan(query_stat_counters_for_test());
        let right = build_series_scan(None, Some(query_stat_counters_for_test()));
        let plan = build_mixed_scan_plan(left, right);

        assert!(super::query_stat_counters(&plan).is_none());
    }

    #[test]
    fn query_stat_counters_returns_shared_counter_for_multi_scan_plan() {
        let counters = query_stat_counters_for_test();
        let left = build_query_stat_counter_region_scan(counters.clone());
        let right = build_query_stat_counter_region_scan(counters.clone());
        let on: JoinOn = vec![(
            Arc::new(Column::new("ts", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("ts", 0)) as Arc<dyn PhysicalExpr>,
        )];
        let plan: Arc<dyn ExecutionPlan> = Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                on,
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNull,
                false,
            )
            .unwrap(),
        );

        let actual = super::query_stat_counters(&plan).unwrap();
        assert!(Arc::ptr_eq(
            &actual.query_cpu_time,
            &counters.query_cpu_time
        ));
        assert!(Arc::ptr_eq(
            &actual.query_scanned_bytes,
            &counters.query_scanned_bytes
        ));
    }

    #[test]
    fn query_stat_counters_ignores_mixed_counter_plan() {
        let left = build_query_stat_counter_region_scan(query_stat_counters_for_test());
        let right = build_query_stat_counter_region_scan(query_stat_counters_for_test());
        let on: JoinOn = vec![(
            Arc::new(Column::new("ts", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("ts", 0)) as Arc<dyn PhysicalExpr>,
        )];
        let plan: Arc<dyn ExecutionPlan> = Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                on,
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNull,
                false,
            )
            .unwrap(),
        );

        assert!(super::query_stat_counters(&plan).is_none());
    }

    async fn create_test_engine() -> QueryEngineRef {
        let catalog_manager = catalog::memory::new_memory_catalog_manager().unwrap();
        let req = RegisterTableRequest {
            catalog: DEFAULT_CATALOG_NAME.to_string(),
            schema: DEFAULT_SCHEMA_NAME.to_string(),
            table_name: NUMBERS_TABLE_NAME.to_string(),
            table_id: NUMBERS_TABLE_ID,
            table: NumbersTable::table(NUMBERS_TABLE_ID),
        };
        catalog_manager.register_table_sync(req).unwrap();

        QueryEngineFactory::new(
            catalog_manager,
            None,
            None,
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine()
    }

    #[tokio::test]
    async fn test_sql_to_plan() {
        let engine = create_test_engine().await;
        let sql = "select sum(number) from numbers limit 20";

        let stmt = QueryLanguageParser::parse_sql(sql, &QueryContext::arc()).unwrap();
        let plan = engine
            .planner()
            .plan(&stmt, QueryContext::arc())
            .await
            .unwrap();

        assert_eq!(
            plan.to_string(),
            r#"Limit: skip=0, fetch=20
  Projection: sum(numbers.number)
    Aggregate: groupBy=[[]], aggr=[[sum(numbers.number)]]
      TableScan: numbers"#
        );
    }

    #[tokio::test]
    async fn test_purge_table_is_not_available_to_select() {
        let engine = create_test_engine().await;
        let stmt =
            QueryLanguageParser::parse_sql("select purge_table('numbers')", &QueryContext::arc())
                .unwrap();

        assert!(
            engine
                .planner()
                .plan(&stmt, QueryContext::arc())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_execute() {
        let engine = create_test_engine().await;
        let sql = "select sum(number) from numbers limit 20";

        let stmt = QueryLanguageParser::parse_sql(sql, &QueryContext::arc()).unwrap();
        let plan = engine
            .planner()
            .plan(&stmt, QueryContext::arc())
            .await
            .unwrap();

        let output = engine.execute(plan, QueryContext::arc()).await.unwrap();

        match output.data {
            OutputData::Stream(recordbatch) => {
                let numbers = util::collect(recordbatch).await.unwrap();
                assert_eq!(1, numbers.len());
                assert_eq!(numbers[0].num_columns(), 1);
                assert_eq!(1, numbers[0].schema.num_columns());
                assert_eq!(
                    "sum(numbers.number)",
                    numbers[0].schema.column_schemas()[0].name
                );

                let batch = &numbers[0];
                assert_eq!(1, batch.num_columns());
                assert_eq!(batch.column(0).len(), 1);

                let expected = Arc::new(UInt64Array::from_iter_values([4950])) as ArrayRef;
                assert_eq!(batch.column(0), &expected);
            }
            _ => unreachable!(),
        }
    }

    #[tokio::test]
    async fn test_read_table() {
        let engine = create_test_engine().await;

        let engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let query_ctx = Arc::new(QueryContextBuilder::default().build());
        let table = engine
            .find_table(
                &ResolvedTableReference {
                    catalog: "greptime".into(),
                    schema: "public".into(),
                    table: "numbers".into(),
                },
                &query_ctx,
            )
            .await
            .unwrap();

        let df = engine.read_table(table).unwrap();
        let df = df
            .select_columns(&["number"])
            .unwrap()
            .filter(col("number").lt(lit(10)))
            .unwrap();
        let batches = df.collect().await.unwrap();
        assert_eq!(1, batches.len());
        let batch = &batches[0];

        assert_eq!(1, batch.num_columns());
        assert_eq!(batch.column(0).len(), 10);

        assert_eq!(
            Helper::try_into_vector(batch.column(0)).unwrap(),
            Arc::new(UInt32Vector::from_slice([0, 1, 2, 3, 4, 5, 6, 7, 8, 9])) as VectorRef
        );
    }

    #[tokio::test]
    async fn test_describe() {
        let engine = create_test_engine().await;
        let sql = "select sum(number) from numbers limit 20";

        let stmt = QueryLanguageParser::parse_sql(sql, &QueryContext::arc()).unwrap();

        let plan = engine
            .planner()
            .plan(&stmt, QueryContext::arc())
            .await
            .unwrap();

        let DescribeResult { logical_plan } =
            engine.describe(plan, QueryContext::arc()).await.unwrap();

        let schema: Schema = logical_plan.schema().clone().try_into().unwrap();

        assert_eq!(
            schema.column_schemas()[0],
            ColumnSchema::new(
                "sum(numbers.number)",
                ConcreteDataType::uint64_datatype(),
                true
            )
        );
        assert_eq!(
            "Limit: skip=0, fetch=20\n  Projection: sum(numbers.number)\n    Aggregate: groupBy=[[]], aggr=[[sum(numbers.number)]]\n      TableScan: numbers",
            format!("{}", logical_plan.display_indent())
        );
    }

    #[tokio::test]
    async fn test_join_dynamic_filter_pushdown_reaches_region_scan() {
        let engine = create_test_engine().await;
        let engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let engine_ctx = engine.engine_context(QueryContext::arc()).unwrap();
        let state = engine_ctx.state();

        assert!(
            state
                .config_options()
                .optimizer
                .enable_join_dynamic_filter_pushdown
        );

        let schema = Arc::new(datatypes::schema::Schema::new(vec![ColumnSchema::new(
            "ts",
            ConcreteDataType::timestamp_millisecond_datatype(),
            false,
        )]));

        let mut left_metadata_builder = RegionMetadataBuilder::new(RegionId::new(2048, 1));
        left_metadata_builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            })
            .primary_key(vec![]);
        let left_metadata = Arc::new(left_metadata_builder.build().unwrap());

        let mut right_metadata_builder = RegionMetadataBuilder::new(RegionId::new(2048, 2));
        right_metadata_builder
            .push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            })
            .primary_key(vec![]);
        let right_metadata = Arc::new(right_metadata_builder.build().unwrap());

        let left_update_calls = Arc::new(AtomicUsize::new(0));
        let left_last_filter_len = Arc::new(AtomicUsize::new(0));
        let right_update_calls = Arc::new(AtomicUsize::new(0));
        let right_last_filter_len = Arc::new(AtomicUsize::new(0));

        let left_scan = Arc::new(
            RegionScanExec::new(
                Box::new(RecordingScanner::new(
                    schema.clone(),
                    left_metadata,
                    left_update_calls.clone(),
                    left_last_filter_len.clone(),
                )),
                ScanRequest::default(),
                None,
            )
            .unwrap(),
        );
        let right_scan = Arc::new(
            RegionScanExec::new(
                Box::new(RecordingScanner::new(
                    schema,
                    right_metadata,
                    right_update_calls.clone(),
                    right_last_filter_len.clone(),
                )),
                ScanRequest::default(),
                None,
            )
            .unwrap(),
        );

        let on: JoinOn = vec![(
            Arc::new(Column::new("ts", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(Column::new("ts", 0)) as Arc<dyn PhysicalExpr>,
        )];

        let mut plan: Arc<dyn ExecutionPlan> = Arc::new(
            HashJoinExec::try_new(
                left_scan,
                right_scan,
                on,
                None,
                &JoinType::Inner,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNull,
                false,
            )
            .unwrap(),
        );

        for optimizer in state.physical_optimizers() {
            plan = optimizer.optimize(plan, state.config_options()).unwrap();
        }

        assert!(left_update_calls.load(Ordering::Relaxed) > 0);
        assert_eq!(0, left_last_filter_len.load(Ordering::Relaxed));
        assert!(right_update_calls.load(Ordering::Relaxed) > 0);
        assert!(right_last_filter_len.load(Ordering::Relaxed) > 0);
    }
    #[derive(Default)]
    struct RecordingMutationHandler {
        inserts: std::sync::Mutex<Vec<table::requests::InsertRequest>>,
    }

    #[async_trait]
    impl common_function::handlers::TableMutationHandler for RecordingMutationHandler {
        async fn insert(
            &self,
            request: table::requests::InsertRequest,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_query::Output> {
            self.inserts.lock().unwrap().push(request);
            Ok(common_query::Output::new_with_affected_rows(1))
        }

        async fn delete(
            &self,
            _request: table::requests::DeleteRequest,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected delete")
        }

        async fn warmup_table(
            &self,
            _table_name: table::table_name::TableName,
            _range: Option<common_time::range::TimestampRange>,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected warmup_table")
        }

        async fn flush(
            &self,
            _request: table::requests::FlushTableRequest,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected flush")
        }

        async fn clear_cache(
            &self,
            _node_id: Option<u64>,
            _target: store_api::cache_inspect::CacheTarget,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected clear_cache")
        }

        async fn compact(
            &self,
            _request: table::requests::CompactTableRequest,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected compact")
        }

        async fn build_index(
            &self,
            _request: table::requests::BuildIndexTableRequest,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected build_index")
        }

        async fn flush_region(
            &self,
            _region_id: store_api::storage::RegionId,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected flush_region")
        }

        async fn compact_region(
            &self,
            _region_id: store_api::storage::RegionId,
            _request: store_api::region_request::RegionCompactRequest,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected compact_region")
        }

        async fn cancel_region_compaction(
            &self,
            _region_id: store_api::storage::RegionId,
            _task_id: String,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected cancel_region_compaction")
        }

        async fn discard_unflushed_data(
            &self,
            _region_id: store_api::storage::RegionId,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected discard_unflushed_data")
        }

        async fn discard_unflushed_data_by_table(
            &self,
            _table_name: table::table_name::TableName,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected discard_unflushed_data_by_table")
        }

        async fn discard_pending_tails(
            &self,
            _region_id: store_api::storage::RegionId,
            _node_id: u64,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected discard_pending_tails")
        }

        async fn discard_pending_tails_by_table(
            &self,
            _table_name: table::table_name::TableName,
            _node_id: u64,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected discard_pending_tails_by_table")
        }
    }

    fn native_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            ColumnSchema::new("dim", ConcreteDataType::date_datatype(), true),
            ColumnSchema::new("amount", ConcreteDataType::decimal128_datatype(30, 2), true),
            ColumnSchema::new(
                "elapsed",
                ConcreteDataType::duration_millisecond_datatype(),
                true,
            ),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new(
                "updated_at",
                ConcreteDataType::timestamp_millisecond_datatype(),
                true,
            ),
            ColumnSchema::new("marker", ConcreteDataType::uint8_datatype(), true),
            ColumnSchema::new("payload", ConcreteDataType::binary_datatype(), true),
            ColumnSchema::new("epoch", ConcreteDataType::uint64_datatype(), true),
        ]))
    }

    fn register_native_tables(catalog: &catalog::memory::MemoryCatalogManager) {
        let schema = native_schema();
        let meta = TableMetaBuilder::empty()
            .schema(schema.clone())
            .primary_key_indices(vec![])
            .value_indices((0..schema.num_columns()).collect())
            .next_column_id(8)
            .build()
            .unwrap();
        let info = TableInfoBuilder::default()
            .name("native_regression")
            .table_id(9001)
            .table_version(0)
            .meta(meta)
            .build()
            .unwrap();
        catalog
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: "native_regression".to_string(),
                table_id: 9001,
                table: table::test_util::EmptyTable::from_table_info(&info),
            })
            .unwrap();

        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("dim", ConcreteDataType::date_datatype(), true),
            ColumnSchema::new("amount", ConcreteDataType::decimal128_datatype(20, 2), true),
            ColumnSchema::new(
                "elapsed",
                ConcreteDataType::duration_millisecond_datatype(),
                true,
            ),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        ]));
        let rows = RecordBatch::new(
            schema,
            vec![
                Arc::new(datatypes::vectors::DateVector::from_slice([0, 2])) as VectorRef,
                Arc::new(
                    datatypes::vectors::Decimal128Vector::from_slice([10000, 20000])
                        .with_precision_and_scale(20, 2)
                        .unwrap(),
                ) as VectorRef,
                Arc::new(datatypes::vectors::DurationMillisecondVector::from_values(
                    [10, 20],
                )) as VectorRef,
                Arc::new(datatypes::vectors::TimestampMillisecondVector::from_slice(
                    [1, 2],
                )) as VectorRef,
            ],
        )
        .unwrap();
        catalog
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: "native_aggregate".to_string(),
                table_id: 9002,
                table: table::test_util::MemTable::table("native_aggregate", rows),
            })
            .unwrap();
    }

    async fn run_sql(engine: &QueryEngineRef, sql: &str) -> Vec<RecordBatch> {
        let stmt = QueryLanguageParser::parse_sql(sql, &QueryContext::arc()).unwrap();
        let plan = engine
            .planner()
            .plan(&stmt, QueryContext::arc())
            .await
            .unwrap();
        match engine
            .execute(plan, QueryContext::arc())
            .await
            .unwrap()
            .data
        {
            OutputData::Stream(stream) => util::collect(stream).await.unwrap(),
            _ => unreachable!(),
        }
    }

    #[tokio::test]
    async fn test_native_executor_null_insert_and_aggregates() {
        let catalog = catalog::memory::new_memory_catalog_manager().unwrap();
        register_native_tables(&catalog);
        let handler = Arc::new(RecordingMutationHandler::default());
        let engine = QueryEngineFactory::new(
            catalog,
            None,
            Some(handler.clone()),
            None,
            None,
            false,
            QueryOptions::default(),
        )
        .query_engine();

        // The CASTs force Insert::can_extract_values false. This records the
        // QueryEngine DML path selected by operator/src/statement/dml.rs.
        let insert_sql = "INSERT INTO native_regression (dim, amount, elapsed, ts, updated_at, marker, payload, epoch) VALUES (NULL, NULL, NULL, CAST(-62135596799999 AS TIMESTAMP(3)), CAST(NULL AS TIMESTAMP(3)), CAST(1 AS UInt8), X'0102', CAST(1 AS UInt64))";
        let stmt = QueryLanguageParser::parse_sql(insert_sql, &QueryContext::arc()).unwrap();
        let QueryStatement::Sql(sql::statements::statement::Statement::Insert(insert)) = &stmt
        else {
            unreachable!()
        };
        assert!(!insert.can_extract_values());
        let plan = engine
            .planner()
            .plan(&stmt, QueryContext::arc())
            .await
            .unwrap();
        assert!(matches!(
            engine
                .execute(plan, QueryContext::arc())
                .await
                .unwrap()
                .data,
            OutputData::AffectedRows(1)
        ));

        let request = handler.inserts.lock().unwrap().pop().unwrap();
        for (name, data_type) in [
            ("dim", ConcreteDataType::date_datatype()),
            ("amount", ConcreteDataType::decimal128_datatype(30, 2)),
            ("elapsed", ConcreteDataType::duration_millisecond_datatype()),
            (
                "updated_at",
                ConcreteDataType::timestamp_millisecond_datatype(),
            ),
        ] {
            let vector = request.columns_values.get(name).unwrap();
            assert_eq!(vector.len(), 1, "{name}");
            assert_eq!(vector.data_type(), data_type, "{name}");
            assert!(vector.is_null(0), "{name}");
        }
        assert!(!request.columns_values["ts"].is_null(0));
        for (name, data_type) in [
            ("marker", ConcreteDataType::uint8_datatype()),
            ("payload", ConcreteDataType::binary_datatype()),
            ("epoch", ConcreteDataType::uint64_datatype()),
        ] {
            assert_eq!(
                request.columns_values[name].data_type(),
                data_type,
                "{name}"
            );
        }

        let batches = run_sql(
            &engine,
            "SELECT MIN(dim), MAX(dim), SUM(amount), SUM(elapsed) FROM native_aggregate",
        )
        .await;
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 1);
        for (index, (data_type, value)) in [
            (
                ConcreteDataType::date_datatype(),
                ScalarValue::Date32(Some(0)),
            ),
            (
                ConcreteDataType::date_datatype(),
                ScalarValue::Date32(Some(2)),
            ),
            (
                ConcreteDataType::decimal128_datatype(30, 2),
                ScalarValue::Decimal128(Some(30000), 30, 2),
            ),
            (
                ConcreteDataType::duration_millisecond_datatype(),
                ScalarValue::DurationMillisecond(Some(30)),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(batch.schema.column_schemas()[index].data_type, data_type);
            assert_eq!(
                ScalarValue::try_from_array(batch.column(index).as_ref(), 0).unwrap(),
                value
            );
        }

        let batches = run_sql(
            &engine,
            "SELECT aggregate.amount_sum + aggregate.amount_sum AS amount_add, \
                    aggregate.elapsed_sum + aggregate.elapsed_sum AS elapsed_add, \
                    CASE WHEN aggregate.min_dim < CAST('1970-01-02' AS DATE) THEN true ELSE false END AS min_before, \
                    CASE WHEN aggregate.max_dim > CAST('1970-01-01' AS DATE) THEN true ELSE false END AS max_after \
             FROM (SELECT MIN(dim) AS min_dim, MAX(dim) AS max_dim, SUM(amount) AS amount_sum, SUM(elapsed) AS elapsed_sum \
                   FROM native_aggregate) AS aggregate",
        )
        .await;
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 1);
        for (index, (data_type, value)) in [
            (
                ConcreteDataType::decimal128_datatype(31, 2),
                ScalarValue::Decimal128(Some(60000), 31, 2),
            ),
            (
                ConcreteDataType::duration_millisecond_datatype(),
                ScalarValue::DurationMillisecond(Some(60)),
            ),
            (
                ConcreteDataType::boolean_datatype(),
                ScalarValue::Boolean(Some(true)),
            ),
            (
                ConcreteDataType::boolean_datatype(),
                ScalarValue::Boolean(Some(true)),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(batch.schema.column_schemas()[index].data_type, data_type);
            assert_eq!(
                ScalarValue::try_from_array(batch.column(index).as_ref(), 0).unwrap(),
                value
            );
        }
    }

    #[test]
    fn engine_context_swaps_memory_pool_only_for_scoped_queries() {
        let engine = QueryEngineFactory::new(
            catalog::memory::new_memory_catalog_manager().unwrap(),
            None,
            None,
            None,
            None,
            false,
            QueryOptions {
                memory_pool_size: MemoryLimit::Size(ReadableSize(1024)),
                ..Default::default()
            },
        )
        .query_engine();

        // Without a scope the engine-configured pool is used unchanged.
        let ctx = engine.engine_context(QueryContext::arc()).unwrap();
        assert!(matches!(
            ctx.state().runtime_env().memory_pool.memory_limit(),
            DfMemoryLimit::Finite(1024)
        ));

        // With a scope this unit of work is bounded by the scope pool.
        let pool = bounded_memory_pool(4096, QueryMemoryPoolPolicy::Greedy);
        let query_ctx = QueryContextBuilder::default()
            .set_extension(
                "datafusion.optimizer.filter_null_join_keys".to_string(),
                "true".to_string(),
            )
            .memory_scope(Some(QueryMemoryScope::new("flow_a", pool.clone())))
            .build();
        let ctx = engine.engine_context(Arc::new(query_ctx)).unwrap();
        let runtime_env = ctx.state().runtime_env();
        assert!(matches!(
            runtime_env.memory_pool.memory_limit(),
            DfMemoryLimit::Finite(4096)
        ));
        // The scope is nested inside the node-wide pool instead of replacing
        // it, so the scoped runtime reports the scope bound and the flow pool's
        // reservation. The previous `Arc::ptr_eq` on the flow pool no longer
        // holds because the installed pool is a `NestedMemoryPool`.
        assert_eq!(0, pool.reserved());

        // Nesting at engine level: a scoped reservation above the engine's 1KB
        // node limit is refused even though the flow budget is 4KB, and both
        // pools always agree on what was actually granted.
        let node_pool = engine
            .engine_state()
            .session_state()
            .runtime_env()
            .memory_pool
            .clone();
        let reservation = MemoryConsumer::new("scoped").register(&runtime_env.memory_pool);
        reservation.try_grow(1025).unwrap_err();
        assert_eq!(0, node_pool.reserved());
        assert_eq!(0, pool.reserved());
        reservation.try_grow(1024).unwrap();
        assert_eq!(1024, node_pool.reserved());
        assert_eq!(1024, pool.reserved());
        // Per-query config still lands on the rebuilt state...
        assert!(
            ctx.state()
                .config()
                .options()
                .optimizer
                .filter_null_join_keys
        );
        assert_eq!(
            Some(ctx.query_ctx().timezone().to_string()),
            ctx.state().config().options().execution.time_zone
        );
        // ...and the engine-wide state is untouched.
        assert!(matches!(
            engine
                .engine_state()
                .session_state()
                .runtime_env()
                .memory_pool
                .memory_limit(),
            DfMemoryLimit::Finite(1024)
        ));
    }

    /// Builds an engine over the `numbers` table whose node-wide memory pool is
    /// `node_bytes` bytes, mirroring how `query.memory_pool_size` reaches
    /// [`QueryEngineState`].
    fn query_engine_with_node_memory_pool(node_bytes: u64) -> QueryEngineRef {
        let catalog_manager = catalog::memory::new_memory_catalog_manager().unwrap();
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: NUMBERS_TABLE_NAME.to_string(),
                table_id: NUMBERS_TABLE_ID,
                table: NumbersTable::table(NUMBERS_TABLE_ID),
            })
            .unwrap();

        QueryEngineFactory::new(
            catalog_manager,
            None,
            None,
            None,
            None,
            false,
            QueryOptions {
                memory_pool_size: MemoryLimit::Size(ReadableSize(node_bytes)),
                ..Default::default()
            },
        )
        .query_engine()
    }

    /// The table ids of the two tables of the join of the automatic tests.
    const PROBE_TABLE_ID: TableId = 1024;
    const BUILD_TABLE_ID: TableId = 1025;

    /// The physical table id a logical candidate table resolves to in the route gating test.
    const LOGICAL_PHYSICAL_TABLE_ID: TableId = 1026;

    /// The table id of the table an aliased self-join joins with itself.
    const SELF_JOIN_TABLE_ID: TableId = 1027;

    /// An information extension with fixed region statistics and a counter of its `region_stats`
    /// calls.
    #[derive(Debug)]
    struct TestInformationExtension {
        reports: Vec<RegionStat>,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl InformationExtension for TestInformationExtension {
        type Error = catalog::error::Error;

        async fn nodes(&self) -> std::result::Result<Vec<NodeInfo>, Self::Error> {
            Ok(vec![])
        }

        async fn procedures(
            &self,
        ) -> std::result::Result<Vec<(String, ProcedureInfo)>, Self::Error> {
            Ok(vec![])
        }

        async fn region_stats(&self) -> std::result::Result<Vec<RegionStat>, Self::Error> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.reports.clone())
        }

        async fn flow_stats(&self) -> std::result::Result<Option<FlowStat>, Self::Error> {
            Ok(None)
        }

        async fn inspect_datanode(
            &self,
            _request: DatanodeInspectRequest,
        ) -> std::result::Result<SendableRecordBatchStream, Self::Error> {
            Ok(common_recordbatch::RecordBatches::empty().as_stream())
        }
    }

    /// A region report with `bytes` approximate disk bytes and `role`.
    fn region_stat(region_id: RegionId, bytes: u64, role: RegionRole) -> RegionStat {
        RegionStat {
            id: region_id,
            rcus: 0,
            wcus: 0,
            approximate_bytes: bytes,
            engine: "mito".to_string(),
            role,
            num_rows: 0,
            memtable_size: 0,
            manifest_size: 0,
            sst_size: 0,
            sst_num: 0,
            index_size: 0,
            region_manifest: RegionManifestInfo::Mito {
                manifest_version: 0,
                flushed_entry_id: 0,
                file_removed_cnt: 0,
            },
            written_bytes: 0,
            ingested_parquet_bytes: 0,
            query_cpu_time: 0,
            query_scanned_bytes: 0,
            data_topic_latest_entry_id: 0,
            metadata_topic_latest_entry_id: 0,
            min_timestamp: None,
            max_timestamp: None,
            has_pending_tails: false,
            compaction_progress: None,
        }
    }

    /// The region statistics of a complete query: the probe table has two regions of 4_000 and
    /// 6_000 bytes, the build table one region of 1_000 bytes.
    fn dist_join_reports() -> Vec<RegionStat> {
        vec![
            region_stat(RegionId::new(PROBE_TABLE_ID, 1), 4_000, RegionRole::Leader),
            region_stat(RegionId::new(PROBE_TABLE_ID, 2), 6_000, RegionRole::Leader),
            region_stat(RegionId::new(BUILD_TABLE_ID, 1), 1_000, RegionRole::Leader),
        ]
    }

    /// Two-column schema (`number`, `host`) of the tables of the join of the tests.
    fn dist_join_test_schema() -> SchemaRef {
        let schema = SchemaBuilder::try_from_columns(vec![
            ColumnSchema::new("number", ConcreteDataType::uint32_datatype(), true),
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
        ])
        .unwrap()
        .build()
        .unwrap();
        Arc::new(schema)
    }

    /// Base table `name` with `table_id`, backed by an empty table provider.
    fn dist_join_test_table(table_id: TableId, name: &str) -> table::TableRef {
        let info = test_table_info(
            table_id,
            name,
            DEFAULT_SCHEMA_NAME,
            DEFAULT_CATALOG_NAME,
            dist_join_test_schema(),
        );
        EmptyTable::from_table_info(&info)
    }

    /// A scan of one of the tables of the join of the tests.
    fn dist_join_test_scan(alias: &str, table_id: TableId, name: &str) -> LogicalPlan {
        let source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(dist_join_test_table(table_id, name)),
        )));
        LogicalPlanBuilder::scan_with_filters(alias, source, None, vec![])
            .unwrap()
            .build()
            .unwrap()
    }

    /// `probe INNER JOIN build ON probe.number = build.number`: the shape `DistPlannerAnalyzer`
    /// wraps in `MergeScan`, which is where the broadcast rewrite nests.
    fn dist_join_test_plan() -> LogicalPlan {
        LogicalPlanBuilder::from(dist_join_test_scan("probe", PROBE_TABLE_ID, "probe"))
            .join_on(
                dist_join_test_scan("build", BUILD_TABLE_ID, "build"),
                JoinType::Inner,
                vec![col("probe.number").eq(col("build.number"))],
            )
            .unwrap()
            .build()
            .unwrap()
    }

    /// The shape of [`dist_join_test_plan`] with the given tables under the aliases `a` and `b`:
    /// an aliased self-join passes the same table id twice.
    fn dist_join_aliased_test_plan(left: (TableId, &str), right: (TableId, &str)) -> LogicalPlan {
        // The scan keeps the name of the table it reads and the alias sits above it, as in a plan
        // the SQL planner builds for `FROM table AS alias`.
        let aliased_scan = |alias: &str, (table_id, name): (TableId, &str)| {
            LogicalPlanBuilder::from(dist_join_test_scan(name, table_id, name))
                .alias(alias)
                .unwrap()
                .build()
                .unwrap()
        };

        LogicalPlanBuilder::from(aliased_scan("a", left))
            .join_on(
                aliased_scan("b", right),
                JoinType::Inner,
                vec![col("a.number").eq(col("b.number"))],
            )
            .unwrap()
            .build()
            .unwrap()
    }

    /// The statistics the engine derives from [`dist_join_reports`] and [`dist_join_test_routes`]:
    /// the probe table with 10_000 bytes in two regions and the build table with 1_000 bytes in
    /// one.
    fn dist_join_test_stats() -> BTreeMap<TableId, crate::dist_plan::DistJoinTableStats> {
        BTreeMap::from([
            (
                PROBE_TABLE_ID,
                crate::dist_plan::DistJoinTableStats {
                    total_bytes: 10_000,
                    region_count: 2,
                },
            ),
            (
                BUILD_TABLE_ID,
                crate::dist_plan::DistJoinTableStats {
                    total_bytes: 1_000,
                    region_count: 1,
                },
            ),
        ])
    }

    /// A query context with or without the session opt-in of the rewrite.
    fn dist_join_query_ctx(opt_in: bool) -> QueryContextRef {
        let query_ctx = QueryContextBuilder::default().build();
        query_ctx
            .configuration_parameter()
            .set_experimental_dist_join(opt_in);
        Arc::new(query_ctx)
    }

    /// The physical route of the table `table_id` with the given region numbers.
    fn dist_join_physical_route(
        table_id: TableId,
        region_numbers: &[u32],
    ) -> (TableId, TableRouteValue) {
        let routes = region_numbers
            .iter()
            .map(|region_number| RegionRoute {
                region: Region {
                    id: RegionId::new(table_id, *region_number),
                    ..Default::default()
                },
                ..Default::default()
            })
            .collect();
        (table_id, TableRouteValue::physical(routes))
    }

    /// The physical routes of the tables of the join of the tests: the probe table has the regions
    /// 1 and 2, the build table the region 1.
    fn dist_join_test_routes() -> Vec<(TableId, TableRouteValue)> {
        vec![
            dist_join_physical_route(PROBE_TABLE_ID, &[1, 2]),
            dist_join_physical_route(BUILD_TABLE_ID, &[1]),
        ]
    }

    /// The hot region alone outweighs the build, but the average region does not.
    async fn skewed_join_engine(
        reports: Vec<RegionStat>,
        calls: Arc<AtomicUsize>,
    ) -> QueryEngineRef {
        use crate::region_query::tests::PlanningOnlyRegionQueryHandler;
        use datatypes::value::Value;
        use partition::expr::col as partition_col;

        let routes = [
            partition_col("host").lt(Value::String("m".into())),
            partition_col("host").gt_eq(Value::String("m".into())),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, expr)| RegionRoute {
            region: Region {
                id: RegionId::new(PROBE_TABLE_ID, i as u32 + 1),
                partition_expr: expr.as_json_str().unwrap(),
                ..Default::default()
            },
            ..Default::default()
        })
        .collect();
        let catalog = dist_join_catalog_manager(
            vec![
                (PROBE_TABLE_ID, TableRouteValue::physical(routes)),
                dist_join_physical_route(BUILD_TABLE_ID, &[1]),
            ],
            reports,
            calls,
        )
        .await;
        QueryEngineFactory::new_with_plugins(
            catalog.clone(),
            Some(catalog.partition_manager()),
            Some(Arc::new(PlanningOnlyRegionQueryHandler)),
            None,
            None,
            None,
            true,
            Plugins::new(),
            QueryOptions::default(),
        )
        .query_engine()
    }

    fn skewed_join_plan(predicate: datafusion_expr::Expr) -> LogicalPlan {
        let mut info = test_table_info(
            PROBE_TABLE_ID,
            "probe",
            DEFAULT_SCHEMA_NAME,
            DEFAULT_CATALOG_NAME,
            dist_join_test_schema(),
        );
        info.meta.partition_key_indices = vec![1];
        let source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(EmptyTable::from_table_info(&info)),
        )));
        LogicalPlanBuilder::scan_with_filters("probe", source, None, vec![predicate])
            .unwrap()
            .join_on(
                dist_join_test_scan("build", BUILD_TABLE_ID, "build"),
                JoinType::Inner,
                vec![col("probe.number").eq(col("build.number"))],
            )
            .unwrap()
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_dist_join_stats_partition_only_prices_selected_heartbeat() {
        use crate::dist_plan::MergeScanExec;

        let calls = Arc::new(AtomicUsize::new(0));
        let mut reports = dist_join_reports();
        reports[2].approximate_bytes = 5_500;
        let engine = skewed_join_engine(reports, calls.clone()).await;
        let df = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let mut ctx = df.engine_context(dist_join_query_ctx(true)).unwrap();
        let hot = col("probe.host").eq(lit("z"));
        let plan = skewed_join_plan(hot.clone());
        let analyzed = ctx
            .state()
            .analyzer()
            .execute_and_check(plan.clone(), ctx.state().config_options(), |_, _| {})
            .unwrap();
        let stats = df.dist_join_stats(&ctx, &analyzed).await.unwrap();
        let probe_price = stats.probe_stats(PROBE_TABLE_ID).unwrap();
        assert_eq!(
            (1, 6_000),
            (probe_price.region_count, probe_price.total_bytes),
            "{}",
            analyzed.display_indent()
        );
        let build_price = stats.build_stats(PROBE_TABLE_ID).unwrap();
        assert_eq!(
            (2, 10_000),
            (build_price.region_count, build_price.total_bytes)
        );
        assert!(stats.selected_probes.contains_key(&PROBE_TABLE_ID));
        assert!(!stats.selected_probes.contains_key(&BUILD_TABLE_ID));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let physical = df.create_physical_plan(&mut ctx, &plan).await.unwrap();
        assert!(MaterializeExec::is_in_plan(&physical));
        let mut scans = Vec::new();
        fn visit(plan: &Arc<dyn ExecutionPlan>, scans: &mut Vec<RegionId>) {
            if let Some(scan) = plan.downcast_ref::<MergeScanExec>() {
                let mut regions = scan.regions().to_vec();
                regions.sort_unstable();
                scans.extend(regions);
            }
            for input in plan.children() {
                visit(input, scans);
            }
        }
        visit(&physical, &mut scans);
        assert_eq!(
            scans,
            [
                RegionId::new(PROBE_TABLE_ID, 2),
                RegionId::new(BUILD_TABLE_ID, 1)
            ]
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // Subsequent queries on the same context must re-evaluate both pricing and
        // physical region pruning from scratch rather than inheriting selected prices.
        for (predicate, expected_scans) in [
            (
                hot.and(col("probe.number").gt(lit(5u32))),
                vec![
                    RegionId::new(PROBE_TABLE_ID, 2),
                    RegionId::new(BUILD_TABLE_ID, 1),
                ],
            ),
            (
                col("probe.host").lt(lit("z")),
                vec![
                    RegionId::new(PROBE_TABLE_ID, 1),
                    RegionId::new(PROBE_TABLE_ID, 2),
                    RegionId::new(BUILD_TABLE_ID, 1),
                ],
            ),
        ] {
            let plan = skewed_join_plan(predicate);
            let physical = df.create_physical_plan(&mut ctx, &plan).await.unwrap();
            assert!(!MaterializeExec::is_in_plan(&physical));
            scans.clear();
            visit(&physical, &mut scans);
            assert_eq!(scans, expected_scans);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn test_dist_join_stats_requires_complete_selected_reports() {
        use crate::dist_plan::DistJoinTableStats;

        let all_reports = dist_join_reports();
        let probe_r1 = all_reports[0].clone(); // Region 1 is not selected.
        let selected = all_reports[1].clone();
        let build_r1 = all_reports[2].clone();
        for (
            reports,
            expected_selected,
            expected_probe,
            expected_probe_build,
            expected_favors_build,
        ) in [
            // An unselected probe region without a report still allows selected-region probe
            // pricing, while leaving the probe table ineligible as a build side.
            (
                vec![selected.clone(), build_r1.clone()],
                true,
                Some(DistJoinTableStats {
                    total_bytes: 6_000,
                    region_count: 1,
                }),
                None,
                true,
            ),
            (vec![build_r1.clone()], false, None, None, false),
            (
                vec![selected.clone(), selected.clone(), build_r1],
                false,
                None,
                None,
                false,
            ),
            // A missing partner build report still records selected-region probe pricing, while
            // `favors_right_build` stays false because the build table has no whole-table price.
            (
                vec![probe_r1, selected],
                true,
                Some(DistJoinTableStats {
                    total_bytes: 6_000,
                    region_count: 1,
                }),
                Some(DistJoinTableStats {
                    total_bytes: 10_000,
                    region_count: 2,
                }),
                false,
            ),
        ] {
            let calls = Arc::new(AtomicUsize::new(0));
            let engine = skewed_join_engine(reports, calls.clone()).await;
            let df = engine
                .as_any()
                .downcast_ref::<DatafusionQueryEngine>()
                .unwrap();
            let ctx = df.engine_context(dist_join_query_ctx(true)).unwrap();
            let plan = skewed_join_plan(col("probe.host").eq(lit("z")));
            let plan = ctx
                .state()
                .analyzer()
                .execute_and_check(plan, ctx.state().config_options(), |_, _| {})
                .unwrap();
            let stats = df.dist_join_stats(&ctx, &plan).await.unwrap();
            assert_eq!(!stats.selected_probes.is_empty(), expected_selected);
            assert_eq!(stats.probe_stats(PROBE_TABLE_ID), expected_probe);
            assert_eq!(stats.build_stats(PROBE_TABLE_ID), expected_probe_build);
            assert_eq!(
                stats.favors_right_build(PROBE_TABLE_ID, BUILD_TABLE_ID),
                expected_favors_build
            );
            assert!(!stats.favors_right_build(BUILD_TABLE_ID, PROBE_TABLE_ID));
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn test_dist_join_stats_staging_route_keeps_whole_table_price() {
        use crate::dist_plan::DistJoinTableStats;
        use crate::region_query::tests::PlanningOnlyRegionQueryHandler;
        use common_meta::rpc::router::LeaderState;
        use datatypes::value::Value;
        use partition::expr::col as partition_col;

        let routes = [
            (
                partition_col("host").lt(Value::String("m".into())),
                Some(LeaderState::Staging),
            ),
            (partition_col("host").gt_eq(Value::String("m".into())), None),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, (expr, leader_state))| RegionRoute {
            region: Region {
                id: RegionId::new(PROBE_TABLE_ID, i as u32 + 1),
                partition_expr: expr.as_json_str().unwrap(),
                ..Default::default()
            },
            leader_state,
            ..Default::default()
        })
        .collect();
        let calls = Arc::new(AtomicUsize::new(0));
        let mut reports = dist_join_reports();
        reports[2].approximate_bytes = 5_500;
        let catalog = dist_join_catalog_manager(
            vec![
                (PROBE_TABLE_ID, TableRouteValue::physical(routes)),
                dist_join_physical_route(BUILD_TABLE_ID, &[1]),
            ],
            reports,
            calls.clone(),
        )
        .await;
        let engine = QueryEngineFactory::new_with_plugins(
            catalog.clone(),
            Some(catalog.partition_manager()),
            Some(Arc::new(PlanningOnlyRegionQueryHandler)),
            None,
            None,
            None,
            true,
            Plugins::new(),
            QueryOptions::default(),
        )
        .query_engine();
        let df = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let mut ctx = df.engine_context(dist_join_query_ctx(true)).unwrap();
        let plan = skewed_join_plan(col("probe.host").eq(lit("z")));
        let analyzed = ctx
            .state()
            .analyzer()
            .execute_and_check(plan.clone(), ctx.state().config_options(), |_, _| {})
            .unwrap();
        let stats = df.dist_join_stats(&ctx, &analyzed).await.unwrap();
        assert!(stats.selected_probes.is_empty());
        assert_eq!(
            stats.probe_stats(PROBE_TABLE_ID),
            Some(DistJoinTableStats {
                total_bytes: 10_000,
                region_count: 2,
            })
        );
        assert_eq!(
            stats.build_stats(PROBE_TABLE_ID),
            Some(DistJoinTableStats {
                total_bytes: 10_000,
                region_count: 2,
            })
        );
        let physical = df.create_physical_plan(&mut ctx, &plan).await.unwrap();
        assert!(!MaterializeExec::is_in_plan(&physical));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_dist_join_stats_partition_filtered_logical_partner_skips_pricing() {
        use crate::region_query::tests::PlanningOnlyRegionQueryHandler;
        use datatypes::value::Value;
        use partition::expr::col as partition_col;

        let probe_routes = [
            partition_col("host").lt(Value::String("m".into())),
            partition_col("host").gt_eq(Value::String("m".into())),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, expr)| RegionRoute {
            region: Region {
                id: RegionId::new(PROBE_TABLE_ID, i as u32 + 1),
                partition_expr: expr.as_json_str().unwrap(),
                ..Default::default()
            },
            ..Default::default()
        })
        .collect();
        let calls = Arc::new(AtomicUsize::new(0));
        let catalog = dist_join_catalog_manager(
            vec![
                (PROBE_TABLE_ID, TableRouteValue::physical(probe_routes)),
                (
                    BUILD_TABLE_ID,
                    TableRouteValue::logical(LOGICAL_PHYSICAL_TABLE_ID),
                ),
                dist_join_physical_route(LOGICAL_PHYSICAL_TABLE_ID, &[1]),
            ],
            vec![
                region_stat(RegionId::new(PROBE_TABLE_ID, 1), 4_000, RegionRole::Leader),
                region_stat(RegionId::new(PROBE_TABLE_ID, 2), 6_000, RegionRole::Leader),
                region_stat(
                    RegionId::new(LOGICAL_PHYSICAL_TABLE_ID, 1),
                    1_000,
                    RegionRole::Leader,
                ),
            ],
            calls.clone(),
        )
        .await;
        let engine = QueryEngineFactory::new_with_plugins(
            catalog.clone(),
            Some(catalog.partition_manager()),
            Some(Arc::new(PlanningOnlyRegionQueryHandler)),
            None,
            None,
            None,
            true,
            Plugins::new(),
            QueryOptions::default(),
        )
        .query_engine();
        let df = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let mut ctx = df.engine_context(dist_join_query_ctx(true)).unwrap();
        let plan = skewed_join_plan(col("probe.host").eq(lit("z")));
        let analyzed = ctx
            .state()
            .analyzer()
            .execute_and_check(plan.clone(), ctx.state().config_options(), |_, _| {})
            .unwrap();
        assert!(df.dist_join_stats(&ctx, &analyzed).await.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let physical = df.create_physical_plan(&mut ctx, &plan).await.unwrap();
        assert!(!MaterializeExec::is_in_plan(&physical));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_whole_table_build_pricing_and_probe_routing_revalidation() {
        use crate::dist_plan::{DistJoinTableStats, MAX_BROADCAST_BUILD_BYTES};
        use crate::region_query::tests::PlanningOnlyRegionQueryHandler;
        use common_meta::instruction::CacheIdent;
        use common_meta::key::table_route::TableRouteKey;
        use datatypes::value::Value;
        use partition::expr::col as partition_col;

        let build_routes = || -> Vec<RegionRoute> {
            [
                partition_col("host").lt(Value::String("m".into())),
                partition_col("host").gt_eq(Value::String("m".into())),
            ]
            .into_iter()
            .enumerate()
            .map(|(i, expr)| RegionRoute {
                region: Region {
                    id: RegionId::new(BUILD_TABLE_ID, i as u32 + 1),
                    partition_expr: expr.as_json_str().unwrap(),
                    ..Default::default()
                },
                ..Default::default()
            })
            .collect()
        };
        let probe_routes = || -> Vec<RegionRoute> {
            [
                partition_col("host").lt(Value::String("m".into())),
                partition_col("host").gt_eq(Value::String("m".into())),
            ]
            .into_iter()
            .enumerate()
            .map(|(i, expr)| RegionRoute {
                region: Region {
                    id: RegionId::new(PROBE_TABLE_ID, i as u32 + 1),
                    partition_expr: expr.as_json_str().unwrap(),
                    ..Default::default()
                },
                ..Default::default()
            })
            .collect()
        };

        let partitioned_scan =
            |name: &str, table_id: TableId, filters: Vec<datafusion_expr::Expr>| {
                let mut info = test_table_info(
                    table_id,
                    name,
                    DEFAULT_SCHEMA_NAME,
                    DEFAULT_CATALOG_NAME,
                    dist_join_test_schema(),
                );
                info.meta.partition_key_indices = vec![1];
                let source = Arc::new(DefaultTableSource::new(Arc::new(
                    DfTableProviderAdapter::new(EmptyTable::from_table_info(&info)),
                )));
                LogicalPlanBuilder::scan_with_filters(name, source, None, filters)
                    .unwrap()
                    .build()
                    .unwrap()
            };
        let collect_scans = |plan: &Arc<dyn ExecutionPlan>| {
            fn visit(plan: &Arc<dyn ExecutionPlan>, scans: &mut Vec<RegionId>) {
                if let Some(scan) = plan.downcast_ref::<MergeScanExec>() {
                    let mut regions = scan.regions().to_vec();
                    regions.sort_unstable();
                    scans.extend(regions);
                }
                for child in plan.children() {
                    visit(child, scans);
                }
            }
            let mut scans = Vec::new();
            visit(plan, &mut scans);
            scans
        };

        // 1. Whole build table is 71 MiB (> 64 MiB MAX_BROADCAST_BUILD_BYTES), while the pruned
        // build region (`host >= 'm'`) is 1 MiB. Even with a partition-only build filter, the
        // build side is priced from the whole table (71 MiB) and is NOT broadcast.
        let mib = 1024 * 1024;
        let large_build_reports = vec![
            region_stat(
                RegionId::new(PROBE_TABLE_ID, 1),
                20 * mib,
                RegionRole::Leader,
            ),
            region_stat(
                RegionId::new(PROBE_TABLE_ID, 2),
                30 * mib,
                RegionRole::Leader,
            ),
            region_stat(
                RegionId::new(BUILD_TABLE_ID, 1),
                70 * mib,
                RegionRole::Leader,
            ),
            region_stat(RegionId::new(BUILD_TABLE_ID, 2), mib, RegionRole::Leader),
        ];
        assert!(71 * mib > MAX_BROADCAST_BUILD_BYTES);

        let catalog = dist_join_catalog_manager(
            vec![
                (PROBE_TABLE_ID, TableRouteValue::physical(probe_routes())),
                (BUILD_TABLE_ID, TableRouteValue::physical(build_routes())),
            ],
            large_build_reports,
            Arc::new(AtomicUsize::new(0)),
        )
        .await;
        let engine = QueryEngineFactory::new_with_plugins(
            catalog.clone(),
            Some(catalog.partition_manager()),
            Some(Arc::new(PlanningOnlyRegionQueryHandler)),
            None,
            None,
            None,
            true,
            Plugins::new(),
            QueryOptions::default(),
        )
        .query_engine();
        let df = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let mut ctx = df.engine_context(dist_join_query_ctx(true)).unwrap();

        let build_filtered =
            LogicalPlanBuilder::from(partitioned_scan("probe", PROBE_TABLE_ID, vec![]))
                .join_on(
                    partitioned_scan(
                        "build",
                        BUILD_TABLE_ID,
                        vec![col("build.host").eq(lit("z"))],
                    ),
                    JoinType::Inner,
                    vec![col("probe.number").eq(col("build.number"))],
                )
                .unwrap()
                .build()
                .unwrap();
        let analyzed_build_filtered = ctx
            .state()
            .analyzer()
            .execute_and_check(
                build_filtered.clone(),
                ctx.state().config_options(),
                |_, _| {},
            )
            .unwrap();
        let build_filtered_stats = df
            .dist_join_stats(&ctx, &analyzed_build_filtered)
            .await
            .unwrap();
        assert_eq!(
            build_filtered_stats.build_stats(BUILD_TABLE_ID),
            Some(DistJoinTableStats {
                total_bytes: 71 * mib,
                region_count: 2,
            })
        );
        assert_eq!(
            build_filtered_stats.probe_stats(PROBE_TABLE_ID),
            Some(DistJoinTableStats {
                total_bytes: 50 * mib,
                region_count: 2,
            })
        );
        let physical = df
            .create_physical_plan(&mut ctx, &build_filtered)
            .await
            .unwrap();
        assert!(!MaterializeExec::is_in_plan(&physical));

        // A mixed filter on the build side keeps whole-table pricing (50 MiB probe, 71 MiB build)
        // with no selected probe entries.
        let build_mixed =
            LogicalPlanBuilder::from(partitioned_scan("probe", PROBE_TABLE_ID, vec![]))
                .join_on(
                    partitioned_scan(
                        "build",
                        BUILD_TABLE_ID,
                        vec![
                            col("build.host").eq(lit("z")),
                            col("build.number").gt(lit(5u32)),
                        ],
                    ),
                    JoinType::Inner,
                    vec![col("probe.number").eq(col("build.number"))],
                )
                .unwrap()
                .build()
                .unwrap();
        let analyzed_mixed = ctx
            .state()
            .analyzer()
            .execute_and_check(build_mixed.clone(), ctx.state().config_options(), |_, _| {})
            .unwrap();
        let mixed_stats = df.dist_join_stats(&ctx, &analyzed_mixed).await.unwrap();
        assert!(mixed_stats.selected_probes.is_empty());
        assert_eq!(
            mixed_stats.tables.get(&PROBE_TABLE_ID).copied(),
            Some(DistJoinTableStats {
                total_bytes: 50 * mib,
                region_count: 2,
            })
        );
        assert_eq!(
            mixed_stats.tables.get(&BUILD_TABLE_ID).copied(),
            Some(DistJoinTableStats {
                total_bytes: 71 * mib,
                region_count: 2,
            })
        );
        let physical = df
            .create_physical_plan(&mut ctx, &build_mixed)
            .await
            .unwrap();
        assert!(!MaterializeExec::is_in_plan(&physical));

        // 2. When the whole build table (25 MiB <= 64 MiB) fits under the selected hot probe
        // region (30 MiB) — while whole-table pricing (`2 * 25 MiB == 50 MiB`) would not
        // broadcast — broadcasting succeeds, build-side cache expansion keeps the broadcast
        // (build was already priced whole-table), and probe-side expansion or staging undoes it.
        let reports = vec![
            region_stat(
                RegionId::new(PROBE_TABLE_ID, 1),
                20 * mib,
                RegionRole::Leader,
            ),
            region_stat(
                RegionId::new(PROBE_TABLE_ID, 2),
                30 * mib,
                RegionRole::Leader,
            ),
            region_stat(
                RegionId::new(BUILD_TABLE_ID, 1),
                24 * mib,
                RegionRole::Leader,
            ),
            region_stat(RegionId::new(BUILD_TABLE_ID, 2), mib, RegionRole::Leader),
        ];
        let calls = Arc::new(AtomicUsize::new(0));
        let (catalog, kv_backend, table_route_cache, partition_info_cache) =
            dist_join_catalog_manager_with_caches(
                vec![
                    (PROBE_TABLE_ID, TableRouteValue::physical(probe_routes())),
                    (BUILD_TABLE_ID, TableRouteValue::physical(build_routes())),
                ],
                reports,
                calls,
            )
            .await;
        let engine = QueryEngineFactory::new_with_plugins(
            catalog.clone(),
            Some(catalog.partition_manager()),
            Some(Arc::new(PlanningOnlyRegionQueryHandler)),
            None,
            None,
            None,
            true,
            Plugins::new(),
            QueryOptions::default(),
        )
        .query_engine();
        let df = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let mut ctx = df.engine_context(dist_join_query_ctx(true)).unwrap();
        let state = ctx.state().clone();

        let both_filtered = LogicalPlanBuilder::from(partitioned_scan(
            "probe",
            PROBE_TABLE_ID,
            vec![col("probe.host").eq(lit("z"))],
        ))
        .join_on(
            partitioned_scan(
                "build",
                BUILD_TABLE_ID,
                vec![col("build.host").eq(lit("z"))],
            ),
            JoinType::Inner,
            vec![col("probe.number").eq(col("build.number"))],
        )
        .unwrap()
        .build()
        .unwrap();
        let physical = df
            .create_physical_plan(&mut ctx, &both_filtered)
            .await
            .unwrap();
        assert!(MaterializeExec::is_in_plan(&physical));
        assert_eq!(
            collect_scans(&physical),
            vec![
                RegionId::new(PROBE_TABLE_ID, 2),
                RegionId::new(BUILD_TABLE_ID, 2),
            ]
        );

        // Build-side cache version mismatch expands the build scan to both build regions, which
        // stays within the whole-table 25 MiB build price, so the broadcast is preserved.
        let analyzed = state
            .analyzer()
            .execute_and_check(both_filtered.clone(), state.config_options(), |_, _| {})
            .unwrap();
        let priced = df.dist_join_stats(&ctx, &analyzed).await.unwrap();
        assert!(priced.selected_probes.contains_key(&PROBE_TABLE_ID));
        let optimized = state
            .optimizer()
            .optimize(analyzed, &state, |_, _| {})
            .unwrap();
        kv_backend
            .put(
                PutRequest::new()
                    .with_key(TableRouteKey::new(BUILD_TABLE_ID).to_bytes())
                    .with_value(
                        TableRouteValue::physical(build_routes())
                            .update(build_routes())
                            .unwrap()
                            .try_as_raw_value()
                            .unwrap(),
                    ),
            )
            .await
            .unwrap();
        table_route_cache
            .invalidate(&[CacheIdent::TableId(BUILD_TABLE_ID)])
            .await
            .unwrap();
        let mut after_optimize = None;
        let physical = df
            .plan_optimized_with_broadcast(
                optimized.clone(),
                &ctx,
                &state,
                Some(priced.clone()),
                &mut after_optimize,
            )
            .await
            .unwrap();
        assert!(MaterializeExec::is_in_plan(&physical));
        assert_eq!(
            collect_scans(&physical),
            vec![
                RegionId::new(PROBE_TABLE_ID, 2),
                RegionId::new(BUILD_TABLE_ID, 1),
                RegionId::new(BUILD_TABLE_ID, 2),
            ]
        );
        partition_info_cache
            .invalidate(&[CacheIdent::TableId(BUILD_TABLE_ID)])
            .await
            .unwrap();

        // 3. Probe expansion (partition-cache version mismatch) and staging transition between
        // pricing and physical planning must both undo broadcast.
        kv_backend
            .put(
                PutRequest::new()
                    .with_key(TableRouteKey::new(PROBE_TABLE_ID).to_bytes())
                    .with_value(
                        TableRouteValue::physical(probe_routes())
                            .update(probe_routes())
                            .unwrap()
                            .try_as_raw_value()
                            .unwrap(),
                    ),
            )
            .await
            .unwrap();
        table_route_cache
            .invalidate(&[CacheIdent::TableId(PROBE_TABLE_ID)])
            .await
            .unwrap();
        let mut after_optimize = None;
        let physical = df
            .plan_optimized_with_broadcast(
                optimized.clone(),
                &ctx,
                &state,
                Some(priced.clone()),
                &mut after_optimize,
            )
            .await
            .unwrap();
        assert!(!MaterializeExec::is_in_plan(&physical));
        assert_eq!(
            collect_scans(&physical),
            vec![
                RegionId::new(PROBE_TABLE_ID, 1),
                RegionId::new(PROBE_TABLE_ID, 2),
                RegionId::new(BUILD_TABLE_ID, 2),
            ]
        );

        let mut staging_probe = probe_routes();
        staging_probe[0].set_leader_staging();
        kv_backend
            .put(
                PutRequest::new()
                    .with_key(TableRouteKey::new(PROBE_TABLE_ID).to_bytes())
                    .with_value(
                        TableRouteValue::physical(staging_probe)
                            .try_as_raw_value()
                            .unwrap(),
                    ),
            )
            .await
            .unwrap();
        table_route_cache
            .invalidate(&[CacheIdent::TableId(PROBE_TABLE_ID)])
            .await
            .unwrap();
        partition_info_cache
            .invalidate(&[CacheIdent::TableId(PROBE_TABLE_ID)])
            .await
            .unwrap();
        let mut after_optimize = None;
        let physical = df
            .plan_optimized_with_broadcast(
                optimized,
                &ctx,
                &state,
                Some(priced),
                &mut after_optimize,
            )
            .await
            .unwrap();
        assert!(!MaterializeExec::is_in_plan(&physical));
        assert_eq!(
            collect_scans(&physical),
            vec![
                RegionId::new(PROBE_TABLE_ID, 2),
                RegionId::new(BUILD_TABLE_ID, 2),
            ]
        );

        // 4. IcebergHash-partitioned probe entering `LeaderState::Staging` between pricing and
        // physical planning disables hash inference, expanding probe from 1 region to all regions
        // and invalidating broadcast.
        use partition::expr::Operand;
        use partition::function::IcebergHash;

        let hash_probe_routes = || -> Vec<RegionRoute> {
            let hash = Operand::IcebergHash(IcebergHash::new("host"));
            [
                hash.clone().gt_eq(Value::Int32(0)),
                hash.lt(Value::Int32(0)),
            ]
            .into_iter()
            .enumerate()
            .map(|(i, expr)| RegionRoute {
                region: Region {
                    id: RegionId::new(PROBE_TABLE_ID, i as u32 + 1),
                    partition_expr: expr.as_json_str().unwrap(),
                    ..Default::default()
                },
                ..Default::default()
            })
            .collect()
        };
        kv_backend
            .put(
                PutRequest::new()
                    .with_key(TableRouteKey::new(PROBE_TABLE_ID).to_bytes())
                    .with_value(
                        TableRouteValue::physical(hash_probe_routes())
                            .try_as_raw_value()
                            .unwrap(),
                    ),
            )
            .await
            .unwrap();
        table_route_cache
            .invalidate(&[CacheIdent::TableId(PROBE_TABLE_ID)])
            .await
            .unwrap();
        partition_info_cache
            .invalidate(&[CacheIdent::TableId(PROBE_TABLE_ID)])
            .await
            .unwrap();

        let hash_filtered = LogicalPlanBuilder::from(partitioned_scan(
            "probe",
            PROBE_TABLE_ID,
            vec![col("probe.host").eq(lit("z"))],
        ))
        .join_on(
            partitioned_scan(
                "build",
                BUILD_TABLE_ID,
                vec![col("build.host").eq(lit("z"))],
            ),
            JoinType::Inner,
            vec![col("probe.number").eq(col("build.number"))],
        )
        .unwrap()
        .build()
        .unwrap();
        let physical = df
            .create_physical_plan(&mut ctx, &hash_filtered)
            .await
            .unwrap();
        assert!(MaterializeExec::is_in_plan(&physical));
        assert_eq!(collect_scans(&physical).len(), 2);

        let analyzed = state
            .analyzer()
            .execute_and_check(hash_filtered, state.config_options(), |_, _| {})
            .unwrap();
        let priced = df.dist_join_stats(&ctx, &analyzed).await.unwrap();
        assert_eq!(
            priced
                .selected_probes
                .get(&PROBE_TABLE_ID)
                .unwrap()
                .regions
                .len(),
            1
        );
        let optimized = state
            .optimizer()
            .optimize(analyzed, &state, |_, _| {})
            .unwrap();
        let mut staging_hash_probe = hash_probe_routes();
        staging_hash_probe[0].set_leader_staging();
        kv_backend
            .put(
                PutRequest::new()
                    .with_key(TableRouteKey::new(PROBE_TABLE_ID).to_bytes())
                    .with_value(
                        TableRouteValue::physical(staging_hash_probe)
                            .try_as_raw_value()
                            .unwrap(),
                    ),
            )
            .await
            .unwrap();
        table_route_cache
            .invalidate(&[CacheIdent::TableId(PROBE_TABLE_ID)])
            .await
            .unwrap();
        partition_info_cache
            .invalidate(&[CacheIdent::TableId(PROBE_TABLE_ID)])
            .await
            .unwrap();
        let mut after_optimize = None;
        let physical = df
            .plan_optimized_with_broadcast(
                optimized,
                &ctx,
                &state,
                Some(priced),
                &mut after_optimize,
            )
            .await
            .unwrap();
        assert!(!MaterializeExec::is_in_plan(&physical));
        assert_eq!(
            collect_scans(&physical),
            vec![
                RegionId::new(PROBE_TABLE_ID, 1),
                RegionId::new(PROBE_TABLE_ID, 2),
                RegionId::new(BUILD_TABLE_ID, 2),
            ]
        );
    }

    #[tokio::test]
    async fn test_dist_join_stats_underpriced_and_right_hand_pruned_probe() {
        use crate::dist_plan::DistJoinTableStats;

        let partitioned_scan = |alias: &str, table_id: TableId, filter: datafusion_expr::Expr| {
            let mut info = test_table_info(
                table_id,
                alias,
                DEFAULT_SCHEMA_NAME,
                DEFAULT_CATALOG_NAME,
                dist_join_test_schema(),
            );
            info.meta.partition_key_indices = vec![1];
            let source = Arc::new(DefaultTableSource::new(Arc::new(
                DfTableProviderAdapter::new(EmptyTable::from_table_info(&info)),
            )));
            LogicalPlanBuilder::scan_with_filters(alias, source, None, vec![filter])
                .unwrap()
                .build()
                .unwrap()
        };

        let mib = 1024 * 1024;
        let split_child_bytes = 4 * 1024;

        // 1. Pruned probe side = underpriced `SPLIT PARTITION` child (4 KiB vs 70 MiB source)
        // joined with a 10 MiB unpruned build: the underpriced probe loses the broadcast (keeps
        // the frontend join) and does not reverse orientation to broadcast the 70+ MiB probe table.
        let reports = vec![
            region_stat(
                RegionId::new(PROBE_TABLE_ID, 1),
                70 * mib,
                RegionRole::Leader,
            ),
            region_stat(
                RegionId::new(PROBE_TABLE_ID, 2),
                split_child_bytes,
                RegionRole::Leader,
            ),
            region_stat(
                RegionId::new(BUILD_TABLE_ID, 1),
                10 * mib,
                RegionRole::Leader,
            ),
        ];
        let engine = skewed_join_engine(reports, Arc::new(AtomicUsize::new(0))).await;
        let df = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let mut ctx = df.engine_context(dist_join_query_ctx(true)).unwrap();
        let plan = skewed_join_plan(col("probe.host").eq(lit("z")));
        let analyzed = ctx
            .state()
            .analyzer()
            .execute_and_check(plan.clone(), ctx.state().config_options(), |_, _| {})
            .unwrap();
        let stats = df.dist_join_stats(&ctx, &analyzed).await.unwrap();
        assert_eq!(
            stats.probe_stats(PROBE_TABLE_ID),
            Some(DistJoinTableStats {
                total_bytes: split_child_bytes,
                region_count: 1,
            })
        );
        assert_eq!(
            stats.build_stats(PROBE_TABLE_ID),
            Some(DistJoinTableStats {
                total_bytes: 70 * mib + split_child_bytes,
                region_count: 2,
            })
        );
        assert!(!stats.favors_right_build(PROBE_TABLE_ID, BUILD_TABLE_ID));
        assert!(!stats.favors_right_build(BUILD_TABLE_ID, PROBE_TABLE_ID));
        let physical = df.create_physical_plan(&mut ctx, &plan).await.unwrap();
        assert!(!MaterializeExec::is_in_plan(&physical));

        // 2. Pruned hot probe on the RIGHT side of the SQL join (`build JOIN probe WHERE
        // probe.host = 'z'`) still broadcasts the unpruned left table to the pruned right probe.
        let mut reversed_reports = dist_join_reports();
        reversed_reports[2].approximate_bytes = 5_500;
        let engine = skewed_join_engine(reversed_reports, Arc::new(AtomicUsize::new(0))).await;
        let df = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let mut ctx = df.engine_context(dist_join_query_ctx(true)).unwrap();
        let reversed_plan =
            LogicalPlanBuilder::from(dist_join_test_scan("build", BUILD_TABLE_ID, "build"))
                .join_on(
                    partitioned_scan("probe", PROBE_TABLE_ID, col("probe.host").eq(lit("z"))),
                    JoinType::Inner,
                    vec![col("build.number").eq(col("probe.number"))],
                )
                .unwrap()
                .build()
                .unwrap();
        let physical = df
            .create_physical_plan(&mut ctx, &reversed_plan)
            .await
            .unwrap();
        assert!(MaterializeExec::is_in_plan(&physical));
    }

    #[tokio::test]
    async fn test_selected_broadcast_preserves_plan_with_select_scalar_subquery() {
        use crate::region_query::tests::PlanningOnlyRegionQueryHandler;
        use datatypes::value::Value;
        use partition::expr::col as partition_col;

        let fact_id: TableId = 1028;
        let dim_id: TableId = 1029;
        let fact_routes = [
            partition_col("shard").lt(Value::Int32(1)),
            partition_col("shard").gt_eq(Value::Int32(1)),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, expr)| RegionRoute {
            region: Region {
                id: RegionId::new(fact_id, i as u32 + 1),
                partition_expr: expr.as_json_str().unwrap(),
                ..Default::default()
            },
            ..Default::default()
        })
        .collect();
        let reports = vec![
            region_stat(RegionId::new(fact_id, 1), 6_000, RegionRole::Leader),
            region_stat(RegionId::new(fact_id, 2), 4_000, RegionRole::Leader),
            region_stat(RegionId::new(dim_id, 1), 1_000, RegionRole::Leader),
        ];

        let fact_schema = Arc::new(
            SchemaBuilder::try_from_columns(vec![
                ColumnSchema::new("shard", ConcreteDataType::int32_datatype(), false),
                ColumnSchema::new("k", ConcreteDataType::int32_datatype(), false),
                ColumnSchema::new("v", ConcreteDataType::int64_datatype(), true),
            ])
            .unwrap()
            .build()
            .unwrap(),
        );
        let dim_schema = Arc::new(
            SchemaBuilder::try_from_columns(vec![
                ColumnSchema::new("k", ConcreteDataType::int32_datatype(), false),
                ColumnSchema::new("w", ConcreteDataType::int64_datatype(), true),
            ])
            .unwrap()
            .build()
            .unwrap(),
        );
        let mut fact_info = test_table_info(
            fact_id,
            "f",
            DEFAULT_SCHEMA_NAME,
            DEFAULT_CATALOG_NAME,
            fact_schema,
        );
        fact_info.meta.partition_key_indices = vec![0];
        let dim_info = test_table_info(
            dim_id,
            "d",
            DEFAULT_SCHEMA_NAME,
            DEFAULT_CATALOG_NAME,
            dim_schema,
        );
        let (catalog, ..) = dist_join_catalog_manager_with_tables(
            vec![
                (fact_id, TableRouteValue::physical(fact_routes)),
                dist_join_physical_route(dim_id, &[1]),
            ],
            vec![fact_info, dim_info],
            reports,
            Arc::new(AtomicUsize::new(0)),
        )
        .await;
        let engine = QueryEngineFactory::new_with_plugins(
            catalog.clone(),
            Some(catalog.partition_manager()),
            Some(Arc::new(PlanningOnlyRegionQueryHandler)),
            None,
            None,
            None,
            true,
            Plugins::new(),
            QueryOptions::default(),
        )
        .query_engine();
        let df = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let query_ctx = dist_join_query_ctx(true);
        let sql =
            "SELECT f.v + (SELECT max(w) FROM d) FROM f JOIN d ON f.k = d.k WHERE f.shard = 0";
        let stmt = QueryLanguageParser::parse_sql(sql, &query_ctx).unwrap();
        let plan = engine
            .planner()
            .plan(&stmt, query_ctx.clone())
            .await
            .unwrap();
        let mut ctx = df.engine_context(query_ctx).unwrap();

        let analyzed = ctx
            .state()
            .analyzer()
            .execute_and_check(plan.clone(), ctx.state().config_options(), |_, _| {})
            .unwrap();
        let stats = df.dist_join_stats(&ctx, &analyzed).await.unwrap();
        assert!(stats.selected_probes.contains_key(&fact_id));

        let physical = df.create_physical_plan(&mut ctx, &plan).await.unwrap();
        fn has_node_named(plan: &Arc<dyn ExecutionPlan>, name: &str) -> bool {
            plan.name() == name
                || plan
                    .children()
                    .iter()
                    .any(|child| has_node_named(child, name))
        }
        assert!(
            has_node_named(&physical, "ScalarSubqueryExec"),
            "expected ScalarSubqueryExec in plan:\n{}",
            datafusion::physical_plan::displayable(physical.as_ref()).indent(true)
        );
        assert!(
            MaterializeExec::is_in_plan(&physical),
            "uncorrelated SELECT scalar subquery must not disable broadcast:\n{}",
            datafusion::physical_plan::displayable(physical.as_ref()).indent(true)
        );

        // Verify the broadcast MergeScanExec routes to the pruned fact region and its build child
        // routes to the dimension region.
        fn broadcast_scans(plan: &Arc<dyn ExecutionPlan>) -> Option<Vec<RegionId>> {
            fn collect_regions(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<RegionId>) {
                if let Some(scan) = plan.downcast_ref::<MergeScanExec>() {
                    let mut regions = scan.regions().to_vec();
                    regions.sort_unstable();
                    out.extend(regions);
                }
                for child in plan.children() {
                    collect_regions(child, out);
                }
            }
            if plan.downcast_ref::<MergeScanExec>().is_some()
                && plan
                    .children()
                    .iter()
                    .any(|child| child.downcast_ref::<MaterializeExec>().is_some())
            {
                let mut out = Vec::new();
                collect_regions(plan, &mut out);
                return Some(out);
            }
            plan.children().into_iter().find_map(broadcast_scans)
        }
        assert_eq!(
            broadcast_scans(&physical),
            Some(vec![RegionId::new(fact_id, 1), RegionId::new(dim_id, 1)])
        );
    }

    /// A catalog manager whose KV backend holds the given table routes. Its region statistics are
    /// the given reports.
    async fn dist_join_catalog_manager(
        routes: Vec<(TableId, TableRouteValue)>,
        reports: Vec<RegionStat>,
        calls: Arc<AtomicUsize>,
    ) -> Arc<KvBackendCatalogManager> {
        dist_join_catalog_manager_with_caches(routes, reports, calls)
            .await
            .0
    }

    async fn dist_join_catalog_manager_with_caches(
        routes: Vec<(TableId, TableRouteValue)>,
        reports: Vec<RegionStat>,
        calls: Arc<AtomicUsize>,
    ) -> (
        Arc<KvBackendCatalogManager>,
        common_meta::kv_backend::KvBackendRef,
        common_meta::cache::TableRouteCacheRef,
        partition::cache::PartitionInfoCacheRef,
    ) {
        let tables = [(PROBE_TABLE_ID, "probe"), (BUILD_TABLE_ID, "build")]
            .into_iter()
            .map(|(table_id, name)| {
                test_table_info(
                    table_id,
                    name,
                    DEFAULT_SCHEMA_NAME,
                    DEFAULT_CATALOG_NAME,
                    dist_join_test_schema(),
                )
            })
            .collect();
        dist_join_catalog_manager_with_tables(routes, tables, reports, calls).await
    }

    async fn dist_join_catalog_manager_with_tables(
        routes: Vec<(TableId, TableRouteValue)>,
        tables: Vec<table::metadata::TableInfo>,
        reports: Vec<RegionStat>,
        calls: Arc<AtomicUsize>,
    ) -> (
        Arc<KvBackendCatalogManager>,
        common_meta::kv_backend::KvBackendRef,
        common_meta::cache::TableRouteCacheRef,
        partition::cache::PartitionInfoCacheRef,
    ) {
        let kv_backend = Arc::new(MemoryKvBackend::default());
        let table_route_manager = TableRouteManager::new(kv_backend.clone());
        for (table_id, table_route) in routes {
            let (txn, _) = table_route_manager
                .table_route_storage()
                .build_create_txn(table_id, &table_route)
                .unwrap();
            assert!(kv_backend.txn(txn).await.unwrap().succeeded);
        }

        // A region decodes the remote plan of a broadcast stage and resolves the probe table it
        // reads by name, and the round trip of the rewrite decodes the template the same way: the
        // tables of the join of the tests have to be in the catalog of the manager.
        for info in tables {
            let table_id = info.ident.table_id;
            let name = info.name.clone();
            let key = TableInfoKey::new(table_id).to_bytes();
            let value = TableInfoValue::new(info).try_as_raw_value().unwrap();
            kv_backend
                .put(PutRequest::new().with_key(key).with_value(value))
                .await
                .unwrap();

            let key =
                TableNameKey::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, &name).to_bytes();
            let value = TableNameValue::new(table_id).try_as_raw_value().unwrap();
            kv_backend
                .put(PutRequest::new().with_key(key).with_value(value))
                .await
                .unwrap();
        }

        let table_route_cache = Arc::new(new_table_route_cache(
            "test_table_route".to_string(),
            moka::future::Cache::new(16),
            kv_backend.clone(),
        ));
        let partition_info_cache = Arc::new(new_partition_info_cache(
            "test_partition_info".to_string(),
            moka::future::Cache::new(16),
            table_route_cache.clone(),
        ));
        let table_info_cache = Arc::new(new_table_info_cache(
            "test_table_info".to_string(),
            moka::future::Cache::new(16),
            kv_backend.clone(),
        ));
        let table_name_cache = Arc::new(new_table_name_cache(
            "test_table_name".to_string(),
            moka::future::Cache::new(16),
            kv_backend.clone(),
        ));
        let table_cache = Arc::new(catalog::kvbackend::new_table_cache(
            "test_table_cache".to_string(),
            moka::future::Cache::new(16),
            table_info_cache.clone(),
            table_name_cache.clone(),
        ));
        let cache_registry = LayeredCacheRegistryBuilder::default()
            .add_cache_registry(
                CacheRegistryBuilder::default()
                    .add_cache(table_route_cache.clone())
                    .add_cache(partition_info_cache.clone())
                    .add_cache(table_info_cache)
                    .add_cache(table_name_cache)
                    .add_cache(table_cache)
                    .build(),
            )
            .build();
        let information_extension: InformationExtensionRef =
            Arc::new(TestInformationExtension { reports, calls });

        let catalog = KvBackendCatalogManagerBuilder::new(
            information_extension,
            kv_backend.clone(),
            Arc::new(cache_registry),
        )
        .build();
        (catalog, kv_backend, table_route_cache, partition_info_cache)
    }

    /// A query engine over the catalog manager of the tests, with the distributed rules when
    /// `with_dist_planner` is set.
    async fn dist_join_engine(
        reports: Vec<RegionStat>,
        calls: Arc<AtomicUsize>,
        with_dist_planner: bool,
    ) -> QueryEngineRef {
        dist_join_engine_with_routes(dist_join_test_routes(), reports, calls, with_dist_planner)
            .await
    }

    /// A query engine over a catalog manager with the given table `routes`.
    async fn dist_join_engine_with_routes(
        routes: Vec<(TableId, TableRouteValue)>,
        reports: Vec<RegionStat>,
        calls: Arc<AtomicUsize>,
        with_dist_planner: bool,
    ) -> QueryEngineRef {
        let catalog_manager = dist_join_catalog_manager(routes, reports, calls).await;
        QueryEngineFactory::try_new_with_plugins(
            catalog_manager.clone(),
            Some(catalog_manager.partition_manager()),
            None,
            None,
            None,
            None,
            with_dist_planner,
            Plugins::new(),
            QueryOptions::default(),
        )
        .unwrap()
        .query_engine()
    }

    /// The process-wide pool every query of the engine is charged to.
    #[cfg(feature = "enterprise")]
    fn node_memory_pool(engine: &QueryEngineRef) -> Arc<dyn MemoryPool> {
        engine
            .engine_state()
            .session_state()
            .runtime_env()
            .memory_pool
            .clone()
    }

    /// `max_memory` is an enterprise flow option, so a default build refuses a
    /// query that declares a budget instead of silently running it on the node
    /// pool: a limit that is not enforced must not look like one that is.
    #[cfg(not(feature = "enterprise"))]
    #[test]
    fn engine_context_rejects_flow_memory_budget_on_default_build() {
        let engine = query_engine_with_node_memory_pool(8192);
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(FLOW_MAX_MEMORY_BYTES.to_string(), "4096".to_string())
                .set_extension(FLOW_ID.to_string(), "42".to_string())
                .build(),
        );

        let err = engine.engine_context(query_ctx.clone()).unwrap_err();
        assert!(
            matches!(
                &err,
                crate::error::Error::UnsupportedFlowMemoryBudget { .. }
            ),
            "unexpected error: {err:?}"
        );
        assert_eq!(
            "flow option `max_memory` requires the enterprise edition",
            err.to_string()
        );

        // The request entry refuses the same declaration, so a statement that
        // never builds an engine context cannot run under it either.
        let entry_err = engine
            .with_flow_memory_scope_fallible(query_ctx.clone())
            .unwrap_err();
        assert!(
            matches!(
                &entry_err,
                crate::error::Error::UnsupportedFlowMemoryBudget { .. }
            ),
            "unexpected error: {entry_err:?}"
        );
        // The caller's shared context is left alone.
        assert!(query_ctx.memory_scope().is_none());

        // The rejected declaration never resizes the node pool.
        assert!(matches!(
            engine
                .engine_state()
                .session_state()
                .runtime_env()
                .memory_pool
                .memory_limit(),
            DfMemoryLimit::Finite(8192)
        ));
    }

    #[cfg(feature = "enterprise")]
    #[test]
    fn engine_context_installs_flow_memory_pool_from_extension() {
        let engine = query_engine_with_node_memory_pool(8192);
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(FLOW_MAX_MEMORY_BYTES.to_string(), "4096".to_string())
                .set_extension(FLOW_ID.to_string(), "42".to_string())
                .build(),
        );

        let ctx = engine.engine_context(query_ctx.clone()).unwrap();
        let runtime_env = ctx.state().runtime_env();
        // The declared budget (4KB, below the 8KB node pool) becomes the bound
        // of this unit of work.
        assert!(matches!(
            runtime_env.memory_pool.memory_limit(),
            DfMemoryLimit::Finite(4096)
        ));

        // The resolved scope is recorded on the context the engine runs under, so
        // a nested execution under it reuses this pool (see
        // `engine_context_shares_one_flow_budget_across_re_entries`)...
        let scoped_ctx = ctx.query_ctx();
        let scope = scoped_ctx.memory_scope().expect("scope is recorded");
        assert_eq!("flow:42", scope.label());
        assert!(matches!(
            scope.pool().memory_limit(),
            DfMemoryLimit::Finite(4096)
        ));
        // ...while the caller's context is left alone: it is shared, so the
        // engine forks it instead of mutating it.
        assert!(query_ctx.memory_scope().is_none());

        // The Flow pool is nested, so every byte it grants is also charged to
        // the node pool: a Flow can only use memory an ordinary query could not
        // have taken anyway.
        let node_pool = node_memory_pool(&engine);
        let reservation = MemoryConsumer::new("flow_42").register(&runtime_env.memory_pool);
        reservation.try_grow(4096).unwrap();
        assert_eq!(4096, node_pool.reserved());
        // The Flow budget binds first, and a refused growth is not charged to
        // the node pool either.
        reservation.try_grow(1).unwrap_err();
        assert_eq!(4096, node_pool.reserved());
        assert_eq!(4096, reservation.size());

        // The engine-wide state still serves ordinary queries with its own pool.
        assert!(matches!(
            node_pool.memory_limit(),
            DfMemoryLimit::Finite(8192)
        ));
    }

    /// One logical request re-enters the engine several times (server-side plan
    /// composition, the DML input query, nested scans). Each re-entry asks for an
    /// `engine_context` again, so the resolved scope must be recorded on the
    /// context they share - otherwise every one of them would derive a fresh,
    /// independent full budget for the same request.
    #[cfg(feature = "enterprise")]
    #[test]
    fn engine_context_shares_one_flow_budget_across_re_entries() {
        let engine = query_engine_with_node_memory_pool(8192);
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(FLOW_MAX_MEMORY_BYTES.to_string(), "4096".to_string())
                .set_extension(FLOW_ID.to_string(), "42".to_string())
                .build(),
        );

        // The request entry resolves the budget once and records the scope on a
        // copy; the incoming context stays pool-free because it is shared.
        let scoped = engine
            .with_flow_memory_scope_fallible(query_ctx.clone())
            .unwrap();
        assert!(query_ctx.memory_scope().is_none());
        assert!(!Arc::ptr_eq(&scoped, &query_ctx));
        let entry_scope = scoped.memory_scope().expect("entry records the scope");
        assert_eq!("flow:42", entry_scope.label());

        let first = engine.engine_context(scoped.clone()).unwrap();
        // A nested execution - `engine.execute(plan, ctx)` - builds its context
        // from the one it was handed.
        let nested = engine.engine_context(first.query_ctx().clone()).unwrap();

        let first_ctx = first.query_ctx();
        let first_scope = first_ctx.memory_scope().expect("scope on first");
        let nested_ctx = nested.query_ctx();
        let nested_scope = nested_ctx.memory_scope().expect("scope on nested");
        // Same pool, same limit: one budget for the request, not two.
        assert!(Arc::ptr_eq(&first_scope.pool(), &nested_scope.pool()));
        assert!(Arc::ptr_eq(&first_scope.pool(), &entry_scope.pool()));
        assert!(matches!(
            nested_scope.pool().memory_limit(),
            DfMemoryLimit::Finite(4096)
        ));

        // Both executions install their own nested wrapper around that one pool,
        // so what the outer execution reserved is already gone from the nested
        // one's budget, and the node pool is charged once rather than per
        // execution.
        let outer_runtime = first.state().runtime_env();
        let outer = MemoryConsumer::new("flow_42_outer").register(&outer_runtime.memory_pool);
        outer.try_grow(4096).unwrap();
        assert_eq!(4096, nested_scope.pool().reserved());
        assert_eq!(4096, node_memory_pool(&engine).reserved());
        let nested_runtime = nested.state().runtime_env();
        let inner = MemoryConsumer::new("flow_42_nested").register(&nested_runtime.memory_pool);
        inner.try_grow(1).unwrap_err();
        assert_eq!(4096, node_memory_pool(&engine).reserved());
    }

    /// A Flow that budgets more than the node has is not clamped: the scope
    /// keeps its declared number, and the node pool nested outside it is what
    /// refuses the excess.
    #[cfg(feature = "enterprise")]
    #[test]
    fn engine_context_flow_pool_wider_than_the_node_pool_is_bound_by_it() {
        let engine = query_engine_with_node_memory_pool(1024);
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(FLOW_MAX_MEMORY_BYTES.to_string(), "4096".to_string())
                .set_extension(FLOW_ID.to_string(), "7".to_string())
                .build(),
        );

        let ctx = engine.engine_context(query_ctx).unwrap();
        let runtime_env = ctx.state().runtime_env();
        // The scope reports the budget the Flow declared...
        assert!(matches!(
            runtime_env.memory_pool.memory_limit(),
            DfMemoryLimit::Finite(4096)
        ));

        let node_pool = node_memory_pool(&engine);
        let reservation = MemoryConsumer::new("flow_7").register(&runtime_env.memory_pool);
        reservation.try_grow(1025).unwrap_err();
        assert_eq!(0, node_pool.reserved());
        assert_eq!(0, reservation.size());
        reservation.try_grow(1024).unwrap();
        assert_eq!(1024, node_pool.reserved());
    }

    #[test]
    fn engine_context_keeps_node_memory_pool_without_flow_budget() {
        let engine = query_engine_with_node_memory_pool(4096);
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(
                    "datafusion.optimizer.filter_null_join_keys".to_string(),
                    "true".to_string(),
                )
                .build(),
        );

        let ctx = engine.engine_context(query_ctx).unwrap();
        let runtime_env = ctx.state().runtime_env();
        // No flow extension: exactly the pool the engine was built with, with
        // no scoping wrapper around it.
        assert!(matches!(
            runtime_env.memory_pool.memory_limit(),
            DfMemoryLimit::Finite(4096)
        ));
        // Nothing was derived, so nothing is recorded either: the query keeps
        // running on the node pool for its whole lifetime.
        assert!(ctx.query_ctx().memory_scope().is_none());
        assert!(
            ctx.state()
                .config()
                .options()
                .optimizer
                .filter_null_join_keys
        );
    }

    #[cfg(feature = "enterprise")]
    #[test]
    fn engine_context_flow_pool_cannot_exceed_the_node_pool() {
        let engine = query_engine_with_node_memory_pool(4096);
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(FLOW_MAX_MEMORY_BYTES.to_string(), "3000".to_string())
                .build(),
        );
        let ctx = engine.engine_context(query_ctx).unwrap();
        let runtime_env = ctx.state().runtime_env();
        assert!(matches!(
            runtime_env.memory_pool.memory_limit(),
            DfMemoryLimit::Finite(3000)
        ));

        let node_pool = node_memory_pool(&engine);
        // An ordinary query already took 3200 of the 4096-byte node pool.
        let ordinary = MemoryConsumer::new("ordinary").register(&node_pool);
        ordinary.try_grow(3200).unwrap();

        // The Flow still has its whole 3000-byte budget, but only 896 bytes are
        // left in the node pool, so the node pool refuses: the aggregate of all
        // flows and ordinary queries stays under `query.memory_pool_size`.
        let flow = MemoryConsumer::new("flow").register(&runtime_env.memory_pool);
        let err = flow.try_grow(1024).unwrap_err();
        let message = format!("{err}");
        assert!(message.contains("896.0 B"), "unexpected error: {message}");
        assert!(!message.contains("2.9 KB"), "unexpected error: {message}");
        assert_eq!(3200, node_pool.reserved());
        assert_eq!(0, flow.size());
    }

    /// An explicit scope wins over a declared budget when choosing the pool, but
    /// it does not make a budget this build cannot enforce acceptable.
    #[cfg(not(feature = "enterprise"))]
    #[test]
    fn explicit_memory_scope_does_not_hide_an_unsupported_flow_budget() {
        let engine = query_engine_with_node_memory_pool(8192);
        let explicit = bounded_memory_pool(2048, QueryMemoryPoolPolicy::Greedy);
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(FLOW_MAX_MEMORY_BYTES.to_string(), "4096".to_string())
                .memory_scope(Some(QueryMemoryScope::new("explicit", explicit.clone())))
                .build(),
        );

        let entry_err = engine
            .with_flow_memory_scope_fallible(query_ctx.clone())
            .unwrap_err();
        assert!(
            matches!(
                &entry_err,
                crate::error::Error::UnsupportedFlowMemoryBudget { .. }
            ),
            "unexpected error: {entry_err:?}"
        );
        let exec_err = engine.engine_context(query_ctx.clone()).unwrap_err();
        assert!(
            matches!(
                &exec_err,
                crate::error::Error::UnsupportedFlowMemoryBudget { .. }
            ),
            "unexpected error: {exec_err:?}"
        );
        // The caller's context still carries only the scope it installed.
        assert!(Arc::ptr_eq(
            &query_ctx.memory_scope().unwrap().pool(),
            &explicit
        ));
    }

    /// The enterprise counterpart: the same context is accepted, and the
    /// explicitly installed scope (2048) - not the extension (4096) - is the pool
    /// the query runs against.
    #[cfg(feature = "enterprise")]
    #[test]
    fn explicit_memory_scope_wins_over_flow_budget() {
        let engine = query_engine_with_node_memory_pool(8192);
        let explicit = bounded_memory_pool(2048, QueryMemoryPoolPolicy::Greedy);
        let query_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(FLOW_MAX_MEMORY_BYTES.to_string(), "4096".to_string())
                .memory_scope(Some(QueryMemoryScope::new("explicit", explicit.clone())))
                .build(),
        );

        // The scope is kept verbatim: the entry neither copies the context nor
        // replaces the scope the caller installed.
        let scoped_ctx = engine
            .with_flow_memory_scope_fallible(query_ctx.clone())
            .unwrap();
        assert!(Arc::ptr_eq(&scoped_ctx, &query_ctx));
        assert!(Arc::ptr_eq(
            &scoped_ctx.memory_scope().unwrap().pool(),
            &explicit
        ));

        let ctx = engine.engine_context(query_ctx).unwrap();
        let runtime_env = ctx.state().runtime_env();
        assert!(matches!(
            runtime_env.memory_pool.memory_limit(),
            DfMemoryLimit::Finite(2048)
        ));
        let scoped_ctx = ctx.query_ctx();
        let scope = scoped_ctx.memory_scope().expect("scope is recorded");
        assert_eq!("explicit", scope.label());
        assert!(Arc::ptr_eq(&scope.pool(), &explicit));

        let reservation = MemoryConsumer::new("scoped").register(&runtime_env.memory_pool);
        reservation.try_grow(2049).unwrap_err();
        reservation.try_grow(2048).unwrap();
        assert_eq!(2048, explicit.reserved());
    }

    /// A declared budget that cannot be enforced is refused, not ignored: the
    /// caller asked for a limit and must not get an unbounded query back.
    #[cfg(feature = "enterprise")]
    #[test]
    fn engine_context_rejects_malformed_flow_memory_budget() {
        let engine = query_engine_with_node_memory_pool(4 * 1024 * 1024);
        for raw in ["nonsense", "0", "", "1.5", "-1"] {
            let query_ctx = Arc::new(
                QueryContextBuilder::default()
                    .set_extension(FLOW_MAX_MEMORY_BYTES.to_string(), raw.to_string())
                    .set_extension(FLOW_ID.to_string(), "9".to_string())
                    .build(),
            );

            let err = engine.engine_context(query_ctx.clone()).unwrap_err();
            assert!(
                matches!(
                    &err,
                    crate::error::Error::InvalidQueryContextExtension { .. }
                ),
                "unexpected error for {raw:?}: {err:?}"
            );
            assert!(err.to_string().contains(FLOW_MAX_MEMORY_BYTES));
            // The request entry refuses it too, before anything is dispatched.
            assert!(
                engine.with_flow_memory_scope_fallible(query_ctx).is_err(),
                "the entry must refuse {raw:?}"
            );
        }
    }

    /// The optimized logical plan of the EXPLAIN output of `plan`, as the query engine produces
    /// it: `DatafusionQueryEngine::create_physical_plan` handles EXPLAIN, whose input plan is
    /// analyzed and optimized (i.e. `DistPlannerAnalyzer` runs on it)
    /// before its stages are printed.
    async fn explain_logical_plan(
        engine: &DatafusionQueryEngine,
        ctx: &mut QueryEngineContext,
        plan: &LogicalPlan,
    ) -> String {
        let explain_plan = LogicalPlanBuilder::from(plan.clone())
            .explain(false, false)
            .unwrap()
            .build()
            .unwrap();
        let physical = engine
            .create_physical_plan(ctx, &explain_plan)
            .await
            .unwrap();
        let batches = datafusion::physical_plan::collect(physical, ctx.build_task_ctx())
            .await
            .unwrap();

        for batch in &batches {
            let plan_types = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let plans = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                if plan_types.value(row) == "logical_plan" {
                    return plans.value(row).to_string();
                }
            }
        }

        panic!("the EXPLAIN output has no logical plan: {batches:?}");
    }

    /// The logical plan of `plan` as the engine plans it for execution: the distributed analyzer
    /// runs first, then the statistics of the broadcast rewrite are fetched from the analyzed
    /// plan, then the optimizer, then the rewrite.
    async fn materialized_logical_plan(
        engine: &DatafusionQueryEngine,
        ctx: &mut QueryEngineContext,
        plan: &LogicalPlan,
    ) -> LogicalPlan {
        let analyzed = ctx
            .state()
            .analyzer()
            .execute_and_check(plan.clone(), ctx.state().config_options(), |_, _| {})
            .unwrap();

        let stats = engine.dist_join_stats(ctx, &analyzed).await;

        let state = ctx.state();
        let optimized = state
            .optimizer()
            .optimize(analyzed, state, |_, _| {})
            .unwrap();
        engine
            .maybe_materialize_broadcast(optimized, ctx, stats.as_ref())
            .await
            .unwrap()
    }

    /// The `MaterializeBroadcastJoin` node of `plan`, if the plan holds one.
    fn find_broadcast_join(plan: &LogicalPlan) -> Option<&MaterializeBroadcastJoin> {
        let mut found = None;
        let _ = plan.apply(|node| {
            if let LogicalPlan::Extension(extension) = node
                && let Some(broadcast) = extension
                    .node
                    .as_any()
                    .downcast_ref::<MaterializeBroadcastJoin>()
            {
                found = Some(broadcast);
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        found
    }

    /// The probe fragment of the remote template of a broadcast stage: the input of its join that
    /// is not the data slot.
    fn probe_fragment(remote_input: &LogicalPlan) -> &LogicalPlan {
        match remote_input {
            LogicalPlan::Join(join) => {
                if matches!(&*join.left, LogicalPlan::Extension(extension)
                    if extension.node.as_any().is::<MaterializedInput>())
                {
                    &join.right
                } else {
                    &join.left
                }
            }
            plan => match plan.inputs().as_slice() {
                [input] => probe_fragment(input),
                _ => panic!(
                    "the remote template has no join over a data slot:\n{}",
                    plan.display_indent()
                ),
            },
        }
    }

    /// Asserts that `plan` holds a materialized broadcast join: the remote join reads the build
    /// side from an empty data slot and the build side itself is the local child.
    fn assert_materialized_broadcast(plan: &LogicalPlan) -> &MaterializeBroadcastJoin {
        let Some(broadcast) = find_broadcast_join(plan) else {
            panic!(
                "the plan holds no materialized broadcast join:\n{}",
                plan.display_indent()
            );
        };
        let inputs = broadcast.inputs();
        let [build_input] = inputs.as_slice() else {
            panic!("the broadcast join has one input, got {}", inputs.len());
        };
        // The build side is planned by the frontend as it is: the data slot exists only in the
        // remote template.
        let mut build_holds_a_slot = false;
        let _ = build_input.apply(|node| {
            if let LogicalPlan::Extension(extension) = node
                && extension.node.as_any().is::<MaterializedInput>()
            {
                build_holds_a_slot = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        assert!(
            !build_holds_a_slot,
            "the local child of the broadcast join is the build side itself, got:\n{}",
            build_input.display_indent()
        );
        // The remote template wraps the join in a projection, and the join reads the build side
        // from a data slot that starts empty.
        let mut slot = None;
        let _ = broadcast.remote_input().apply(|node| {
            if let LogicalPlan::Join(join) = node
                && let LogicalPlan::Extension(slot_node) = &*join.left
                && let Some(found) = slot_node.node.as_any().downcast_ref::<MaterializedInput>()
            {
                slot = Some(found);
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        let slot = slot.unwrap_or_else(|| {
            panic!(
                "the remote join reads the build side from a data slot, got:\n{}",
                broadcast.remote_input().display_indent()
            )
        });
        assert!(
            slot.batches().is_empty(),
            "the remote join reads an empty data slot, got {} batches",
            slot.batches().len()
        );
        broadcast
    }

    /// The automatic path of the statistics of the materialized broadcast join rewrite: the
    /// engine resolves the candidate tables to their physical routes, fetches the region
    /// statistics of the query once, and the plan it executes for the same query then holds the
    /// materialized broadcast join. Plain `EXPLAIN` returns before the statistics are fetched, so
    /// it neither reads them nor shows the rewrite.
    #[tokio::test]
    async fn test_dist_join_stats_from_physical_routes() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls.clone(), true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let mut ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        let plan = dist_join_test_plan();

        let stats = query_engine.dist_join_stats(&ctx, &plan).await.unwrap();
        assert_eq!(dist_join_test_stats(), stats.tables);
        assert!(stats.favors_right_build(PROBE_TABLE_ID, BUILD_TABLE_ID));
        assert_eq!(
            1,
            calls.load(Ordering::SeqCst),
            "the statistics of one query must come from one region stats call"
        );

        // The engine plans the broadcast shape for execution: the remote join reads the
        // build side from a data slot, which the locally planned build stage fills.
        let materialized = materialized_logical_plan(query_engine, &mut ctx, &plan).await;
        assert_materialized_broadcast(&materialized);
        assert_eq!(2, calls.load(Ordering::SeqCst));

        // Plain EXPLAIN stays on the analyzed distributed plan: it must not evaluate the build
        // side, must not show the materialization, and, because it returns before the analyzed
        // plan is priced, it must not fetch any statistics either.
        let explained = explain_logical_plan(query_engine, &mut ctx, &plan).await;
        assert!(!explained.contains("MaterializeBroadcastJoin"));
        assert_eq!(
            2,
            calls.load(Ordering::SeqCst),
            "plain EXPLAIN must not fetch the statistics of the rewrite"
        );
    }

    /// The rewrite runs on the optimized plan, so the projection pruning of the optimizer has
    /// already narrowed both sides of the join: neither the remote join template nor the
    /// materialized build side carries a column the query does not read.
    #[tokio::test]
    async fn test_materialize_broadcast_uses_the_pruned_join_sides() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let mut ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        // Only the join keys are read, so `host` is unused on both sides.
        let plan = LogicalPlanBuilder::from(dist_join_test_plan())
            .project(vec![col("probe.number"), col("build.number")])
            .unwrap()
            .build()
            .unwrap();

        let materialized = materialized_logical_plan(query_engine, &mut ctx, &plan).await;
        let broadcast = assert_materialized_broadcast(&materialized);

        let probe = probe_fragment(broadcast.remote_input());
        assert_eq!(
            vec!["number"],
            probe
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            "the probe fragment carries only the columns the query reads, got:\n{}",
            probe.display_indent()
        );

        let build = broadcast.build_input();
        assert_eq!(
            vec!["number"],
            build
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            "the materialized build side carries only the columns the query reads, got:\n{}",
            build.display_indent()
        );

        // The data slot the regions read has the schema of the build side, so the payload holds
        // exactly those columns.
        let mut slot_schema = None;
        let _ = broadcast.remote_input().apply(|node| {
            if let LogicalPlan::Extension(extension) = node
                && let Some(slot) = extension.node.as_any().downcast_ref::<MaterializedInput>()
            {
                slot_schema = Some(slot.schema().clone());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        assert_eq!(
            Some(build.schema()),
            slot_schema.as_ref(),
            "the data slot expects the columns the build side materializes"
        );
    }

    /// The gating of the automatic path: without the session opt-in, without the distributed
    /// rules or without a candidate join the engine does not fetch any statistics.
    #[tokio::test]
    async fn test_dist_join_stats_gating() {
        common_telemetry::init_default_ut_logging();

        // Without the session opt-in.
        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls.clone(), true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let plan = dist_join_test_plan();
        let ctx = query_engine
            .engine_context(dist_join_query_ctx(false))
            .unwrap();
        assert!(query_engine.dist_join_stats(&ctx, &plan).await.is_none());
        assert_eq!(0, calls.load(Ordering::SeqCst));

        // Without a candidate join.
        let ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        let scan_plan = dist_join_test_scan("probe", PROBE_TABLE_ID, "probe");
        assert!(
            query_engine
                .dist_join_stats(&ctx, &scan_plan)
                .await
                .is_none()
        );
        assert_eq!(0, calls.load(Ordering::SeqCst));

        // Plain `EXPLAIN` returns before the analyzed plan is priced, so it fetches no
        // statistics even with the opt-in.
        let mut ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        explain_logical_plan(query_engine, &mut ctx, &plan).await;
        assert_eq!(0, calls.load(Ordering::SeqCst));

        // The fallback of a failed broadcast materialization replans with the rewrite switched
        // off, so the retry neither resolves the routes nor calls `region_stats` for statistics
        // the rewrite discards.
        let mut retry_ctx = QueryContextBuilder::default().build();
        retry_ctx
            .configuration_parameter()
            .set_experimental_dist_join(true);
        retry_ctx.set_disable_broadcast_materialize();
        let ctx = query_engine.engine_context(Arc::new(retry_ctx)).unwrap();
        assert!(
            query_engine.dist_join_stats(&ctx, &plan).await.is_none(),
            "the statistics have no reader when the rewrite is off"
        );
        assert_eq!(
            0,
            calls.load(Ordering::SeqCst),
            "the retry must not pay for a region stats call"
        );

        // Without the distributed rules the statistics have no reader.
        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls.clone(), false).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        assert!(
            query_engine
                .dist_join_stats(&ctx, &dist_join_test_plan())
                .await
                .is_none()
        );
        assert_eq!(
            0,
            calls.load(Ordering::SeqCst),
            "a local plan must not fetch any statistics"
        );
    }

    /// An incomplete description of a candidate table (here a follower report instead of the
    /// leader of the build table) leaves the table out of the statistics, so the plan the engine
    /// executes for the same query keeps the existing plan.
    #[tokio::test]
    async fn test_dist_join_stats_missing_description_keeps_plan() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let mut reports = dist_join_reports();
        reports[2].role = RegionRole::Follower;
        let engine = dist_join_engine(reports, calls.clone(), true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let mut ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        let plan = dist_join_test_plan();

        let stats = query_engine.dist_join_stats(&ctx, &plan).await.unwrap();
        assert_eq!(1, stats.tables.len());
        assert!(!stats.favors_right_build(PROBE_TABLE_ID, BUILD_TABLE_ID));

        explain_logical_plan(query_engine, &mut ctx, &plan).await;
        assert_eq!(
            1,
            calls.load(Ordering::SeqCst),
            "a plain EXPLAIN must not price the plan again"
        );

        let materialized = materialized_logical_plan(query_engine, &mut ctx, &plan).await;
        assert!(
            find_broadcast_join(&materialized).is_none(),
            "the rewritten logical plan must keep the frontend join, got:\n{}",
            materialized.display_indent()
        );
    }

    /// The broadcast build side is bounded while the plan is built: a build table at the bound is
    /// still broadcast, a build table above it keeps the frontend join even though the cost
    /// heuristic favors the broadcast. The build side is never measured at run time.
    #[tokio::test]
    async fn test_dist_join_stats_build_side_bounded_by_broadcast_limit() {
        use crate::dist_plan::MAX_BROADCAST_BUILD_BYTES;

        common_telemetry::init_default_ut_logging();

        // Two probe regions of 70 MiB each favor the build side as the broadcast build in both
        // cases: `2 * build_bytes < 140 MiB` holds at the bound and one byte above it.
        let probe_bytes = 70 * 1024 * 1024;
        let reports_of = |build_bytes: u64| {
            vec![
                region_stat(
                    RegionId::new(PROBE_TABLE_ID, 1),
                    probe_bytes,
                    RegionRole::Leader,
                ),
                region_stat(
                    RegionId::new(PROBE_TABLE_ID, 2),
                    probe_bytes,
                    RegionRole::Leader,
                ),
                region_stat(
                    RegionId::new(BUILD_TABLE_ID, 1),
                    build_bytes,
                    RegionRole::Leader,
                ),
            ]
        };

        for (build_bytes, broadcast) in [
            (MAX_BROADCAST_BUILD_BYTES, true),
            (MAX_BROADCAST_BUILD_BYTES + 1, false),
        ] {
            let calls = Arc::new(AtomicUsize::new(0));
            let engine = dist_join_engine(reports_of(build_bytes), calls, true).await;
            let query_engine = engine
                .as_any()
                .downcast_ref::<DatafusionQueryEngine>()
                .unwrap();
            let mut ctx = query_engine
                .engine_context(dist_join_query_ctx(true))
                .unwrap();
            let plan = dist_join_test_plan();

            let stats = query_engine.dist_join_stats(&ctx, &plan).await.unwrap();
            assert!(
                stats.favors_right_build(PROBE_TABLE_ID, BUILD_TABLE_ID),
                "{build_bytes} build bytes must favor the broadcast build"
            );

            let materialized = materialized_logical_plan(query_engine, &mut ctx, &plan).await;
            if broadcast {
                assert_materialized_broadcast(&materialized);
            } else {
                assert!(
                    find_broadcast_join(&materialized).is_none(),
                    "{build_bytes} build bytes must drop the broadcast rewrite, got:\n{}",
                    materialized.display_indent()
                );
            }
        }
    }

    /// A candidate table that resolves to another physical table id is not priced under the id the
    /// plan captured: the engine keeps the existing plan without fetching any statistics.
    #[tokio::test]
    async fn test_dist_join_stats_logical_route_keeps_plan() {
        common_telemetry::init_default_ut_logging();

        // The probe table is logical and resolves to the physical table LOGICAL_PHYSICAL_TABLE_ID,
        // whose regions the reports describe; the build table is a usable physical table. Pricing
        // the resolved regions under the captured probe id would make the pair usable, so the
        // engine must reject the resolution and fetch nothing.
        let calls = Arc::new(AtomicUsize::new(0));
        let routes = vec![
            (
                PROBE_TABLE_ID,
                TableRouteValue::logical(LOGICAL_PHYSICAL_TABLE_ID),
            ),
            dist_join_physical_route(LOGICAL_PHYSICAL_TABLE_ID, &[1, 2]),
            dist_join_physical_route(BUILD_TABLE_ID, &[1]),
        ];
        let reports = vec![
            region_stat(
                RegionId::new(LOGICAL_PHYSICAL_TABLE_ID, 1),
                4_000,
                RegionRole::Leader,
            ),
            region_stat(
                RegionId::new(LOGICAL_PHYSICAL_TABLE_ID, 2),
                6_000,
                RegionRole::Leader,
            ),
            region_stat(RegionId::new(BUILD_TABLE_ID, 1), 1_000, RegionRole::Leader),
        ];
        let engine = dist_join_engine_with_routes(routes, reports, calls.clone(), true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        let plan = dist_join_test_plan();

        assert!(query_engine.dist_join_stats(&ctx, &plan).await.is_none());
        assert_eq!(0, calls.load(Ordering::SeqCst));

        // The logical probe is the only candidate table with a route: the pair is still unusable.
        let calls = Arc::new(AtomicUsize::new(0));
        let routes = vec![
            (
                PROBE_TABLE_ID,
                TableRouteValue::logical(LOGICAL_PHYSICAL_TABLE_ID),
            ),
            dist_join_physical_route(LOGICAL_PHYSICAL_TABLE_ID, &[1, 2]),
        ];
        let engine = dist_join_engine_with_routes(
            routes,
            vec![
                region_stat(
                    RegionId::new(LOGICAL_PHYSICAL_TABLE_ID, 1),
                    4_000,
                    RegionRole::Leader,
                ),
                region_stat(
                    RegionId::new(LOGICAL_PHYSICAL_TABLE_ID, 2),
                    6_000,
                    RegionRole::Leader,
                ),
            ],
            calls.clone(),
            true,
        )
        .await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        assert!(query_engine.dist_join_stats(&ctx, &plan).await.is_none());
        assert_eq!(0, calls.load(Ordering::SeqCst));
    }

    /// A candidate pair with a missing or empty build route is left alone: the engine keeps the
    /// existing plan without fetching any statistics.
    #[tokio::test]
    async fn test_dist_join_stats_unusable_route_keeps_plan() {
        common_telemetry::init_default_ut_logging();

        // The build table has no route.
        let calls = Arc::new(AtomicUsize::new(0));
        let routes = vec![dist_join_physical_route(PROBE_TABLE_ID, &[1, 2])];
        let engine =
            dist_join_engine_with_routes(routes, dist_join_reports(), calls.clone(), true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        let plan = dist_join_test_plan();

        assert!(query_engine.dist_join_stats(&ctx, &plan).await.is_none());
        assert_eq!(0, calls.load(Ordering::SeqCst));

        // The build table route has no region.
        let calls = Arc::new(AtomicUsize::new(0));
        let routes = vec![
            dist_join_physical_route(PROBE_TABLE_ID, &[1, 2]),
            dist_join_physical_route(BUILD_TABLE_ID, &[]),
        ];
        let engine =
            dist_join_engine_with_routes(routes, dist_join_reports(), calls.clone(), true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();

        assert!(query_engine.dist_join_stats(&ctx, &plan).await.is_none());
        assert_eq!(0, calls.load(Ordering::SeqCst));
    }

    /// An aliased self-join prices one table against itself, which can never satisfy
    /// `N * B < B`: the engine resolves no route and fetches no statistics for it, and the plan it
    /// executes for the same query keeps the existing plan.
    #[tokio::test]
    async fn test_dist_join_stats_self_join_keeps_plan() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls.clone(), true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        let plan =
            dist_join_aliased_test_plan((PROBE_TABLE_ID, "probe"), (PROBE_TABLE_ID, "probe"));

        assert!(query_engine.dist_join_stats(&ctx, &plan).await.is_none());
        assert_eq!(
            0,
            calls.load(Ordering::SeqCst),
            "a self-join must not fetch any statistics"
        );
    }

    /// The aliases of the two sides do not change the candidate: the same shape over two tables is
    /// priced, the heuristic favors the build side, and the plan the engine executes holds the
    /// materialized broadcast join.
    #[tokio::test]
    async fn test_dist_join_stats_aliased_tables_stay_candidates() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls.clone(), true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let mut ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        let plan =
            dist_join_aliased_test_plan((PROBE_TABLE_ID, "probe"), (BUILD_TABLE_ID, "build"));

        let stats = query_engine.dist_join_stats(&ctx, &plan).await.unwrap();
        assert_eq!(dist_join_test_stats(), stats.tables);
        assert!(stats.favors_right_build(PROBE_TABLE_ID, BUILD_TABLE_ID));
        assert_eq!(1, calls.load(Ordering::SeqCst));

        let materialized = materialized_logical_plan(query_engine, &mut ctx, &plan).await;
        assert_materialized_broadcast(&materialized);
        assert_eq!(2, calls.load(Ordering::SeqCst));
    }

    /// A rejected self-join does not stop the traversal of the plan: the legitimate join next to
    /// it is still priced and still rewritten, the self-join table gets no statistics, and the
    /// query still comes from one `region_stats` call.
    #[tokio::test]
    async fn test_dist_join_stats_self_join_next_to_candidate() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let mut routes = dist_join_test_routes();
        routes.push(dist_join_physical_route(SELF_JOIN_TABLE_ID, &[1]));
        let mut reports = dist_join_reports();
        reports.push(region_stat(
            RegionId::new(SELF_JOIN_TABLE_ID, 1),
            2_000,
            RegionRole::Leader,
        ));
        let engine = dist_join_engine_with_routes(routes, reports, calls.clone(), true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let mut ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        let self_join =
            dist_join_aliased_test_plan((SELF_JOIN_TABLE_ID, "logs"), (SELF_JOIN_TABLE_ID, "logs"));
        let plan = LogicalPlanBuilder::from(self_join)
            .union(dist_join_test_plan())
            .unwrap()
            .build()
            .unwrap();

        let stats = query_engine.dist_join_stats(&ctx, &plan).await.unwrap();
        assert_eq!(
            dist_join_test_stats(),
            stats.tables,
            "the rejected self-join must not be priced"
        );
        assert_eq!(1, calls.load(Ordering::SeqCst));

        // The self-join comes first in plan order and the cost heuristic declines it: the search
        // has to go on to the join of the second branch of the `UNION ALL`.
        let materialized = materialized_logical_plan(query_engine, &mut ctx, &plan).await;
        assert_materialized_broadcast(&materialized);
        let LogicalPlan::Union(union) = &materialized else {
            panic!(
                "the rewrite keeps the union, got:\n{}",
                materialized.display_indent()
            );
        };
        assert!(
            find_broadcast_join(&union.inputs[0]).is_none(),
            "the self-join branch stays on the frontend, got:\n{}",
            union.inputs[0].display_indent()
        );
    }

    /// A query engine over an empty catalog, enough to plan and execute a plan without tables.
    fn broadcast_fallback_engine() -> DatafusionQueryEngine {
        DatafusionQueryEngine::new(
            Arc::new(QueryEngineState::new(
                catalog::memory::new_memory_catalog_manager().unwrap(),
                None,
                None,
                None,
                None,
                None,
                false,
                Plugins::default(),
                QueryOptions::default(),
            )),
            Plugins::default(),
        )
    }

    /// `SELECT 1`, the plan the fallback of the tests runs.
    fn one_row_plan() -> LogicalPlan {
        LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i64).alias("n")])
            .unwrap()
            .build()
            .unwrap()
    }

    /// The error a broadcast materialization reports when the memory pool of the query refuses the
    /// build side.
    fn broadcast_materialize_error() -> DataFusionError {
        let marker = BroadcastMaterializeError::ExceededMemoryPool {
            requested: 8,
            source: DataFusionError::ResourcesExhausted("the pool is full".to_string()),
        };
        DataFusionError::Shared(Arc::new(DataFusionError::External(Box::new(marker))))
    }

    /// The error the engine reports for a failed stream item of `err`.
    fn record_batch_error(err: DataFusionError) -> common_recordbatch::error::Error {
        common_recordbatch::error::Error::from(err)
    }

    /// A batch of `num_rows` rows and no columns, enough for the policy of the fallback.
    fn row_count_batch(num_rows: usize) -> common_recordbatch::RecordBatch {
        common_recordbatch::RecordBatch::new_with_count(
            Arc::new(datatypes::schema::Schema::new(vec![])),
            num_rows,
        )
        .unwrap()
    }

    /// A stream of `items` that reports fixed metrics and counts its polls.
    struct TestStream {
        items:
            std::vec::IntoIter<common_recordbatch::error::Result<common_recordbatch::RecordBatch>>,
        schema: SchemaRef,
        polls: Arc<AtomicUsize>,
        metrics: RecordBatchMetrics,
    }

    impl TestStream {
        fn boxed(
            items: Vec<common_recordbatch::error::Result<common_recordbatch::RecordBatch>>,
            metrics: RecordBatchMetrics,
        ) -> (SendableRecordBatchStream, Arc<AtomicUsize>) {
            let polls = Arc::new(AtomicUsize::new(0));
            let schema = Arc::new(datatypes::schema::Schema::new(vec![]));
            let stream = Self {
                items: items.into_iter(),
                schema,
                polls: polls.clone(),
                metrics,
            };
            (Box::pin(stream), polls)
        }
    }

    impl Stream for TestStream {
        type Item = common_recordbatch::error::Result<common_recordbatch::RecordBatch>;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.polls.fetch_add(1, Ordering::SeqCst);
            Poll::Ready(self.items.next())
        }
    }

    impl RecordBatchStream for TestStream {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn output_ordering(&self) -> Option<&[OrderOption]> {
            None
        }

        fn metrics(&self) -> Option<RecordBatchMetrics> {
            Some(self.metrics.clone())
        }
    }

    /// A physical plan without a broadcast stage.
    fn plain_physical_plan() -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(Arc::new(arrow_schema::Schema::empty())))
    }

    /// The fallback of `SELECT 1`, for the tests whose failure has no plan of its own to release.
    fn broadcast_fallback() -> BroadcastFallback {
        BroadcastFallback {
            engine: broadcast_fallback_engine(),
            plan: one_row_plan(),
            query_ctx: QueryContext::arc(),
            physical_plan: Some(plain_physical_plan()),
        }
    }

    /// The fallback of `stream` over `SELECT 1`.
    fn broadcast_fallback_stream(stream: SendableRecordBatchStream) -> BroadcastFallbackStream {
        BroadcastFallbackStream::new(stream, broadcast_fallback())
    }

    /// The async scalar UDF of the tests, in the shape the `#[admin_fn]` functions are registered
    /// with.
    fn test_async_udf() -> datafusion_expr::ScalarUDF {
        AsyncScalarUDF::new(Arc::new(TestAsyncUdf {
            signature: Signature::exact(vec![arrow_schema::DataType::Int64], Volatility::Immutable),
        }))
        .into_scalar_udf()
    }

    /// The output stream of a query whose first poll fails with `err`, as the record batch adapter
    /// of the engine reports it.
    fn failing_stream(err: DataFusionError) -> SendableRecordBatchStream {
        let arrow_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "n",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let df_stream = datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            arrow_schema,
            futures::stream::iter(vec![Err::<
                common_recordbatch::DfRecordBatch,
                DataFusionError,
            >(err)]),
        );
        let stream =
            common_recordbatch::adapter::RecordBatchStreamAdapter::try_new(Box::pin(df_stream))
                .unwrap();
        Box::pin(stream)
    }

    /// The failure the stream reports on its first poll.
    async fn first_error(stream: SendableRecordBatchStream) -> common_recordbatch::error::Error {
        let mut stream = stream;
        match stream.next().await {
            Some(Err(err)) => err,
            other => panic!("the stream must fail on its first poll, got {other:?}"),
        }
    }

    /// The retry policy of the fallback: only a broadcast materialization that fails before the
    /// stream produced a batch, and only once, replays the query.
    #[tokio::test]
    async fn test_broadcast_fallback_policy() {
        let marker = first_error(failing_stream(broadcast_materialize_error())).await;
        let resource = first_error(failing_stream(DataFusionError::ResourcesExhausted(
            "the pool is full".to_string(),
        )))
        .await;

        assert!(
            BroadcastFallbackPolicy::default().allows_retry(&marker),
            "a broadcast materialization failing before the first batch is retried"
        );
        assert!(
            !BroadcastFallbackPolicy {
                retried: true,
                yielded: 0
            }
            .allows_retry(&marker),
            "the original plan must not replace itself a second time"
        );
        assert!(
            !BroadcastFallbackPolicy {
                retried: false,
                yielded: 1
            }
            .allows_retry(&marker),
            "a query that already produced a batch cannot be replayed"
        );
        assert!(
            !BroadcastFallbackPolicy::default().allows_retry(&resource),
            "a resource failure of the rest of the query keeps its error"
        );
    }

    /// The fallback replans and runs the query without the broadcast materialization, and the
    /// client reads its batches instead of the failure of the materialization.
    #[tokio::test]
    async fn test_broadcast_fallback_runs_the_original_plan() {
        common_telemetry::init_default_ut_logging();

        let mut stream = BroadcastFallbackStream::new(
            failing_stream(broadcast_materialize_error()),
            broadcast_fallback(),
        );

        let batch = stream
            .next()
            .await
            .expect("the original plan must produce the batch")
            .unwrap();
        assert_eq!(1, batch.num_rows());
        assert!(stream.next().await.is_none(), "one batch and then the end");
        assert!(stream.policy.retried, "the query must be replayed once");
        assert_eq!(1, stream.policy.yielded);
    }

    /// A drained stream keeps the metrics of the plan that produced the output, and is never
    /// polled again: its terminal metrics are what a client reads at the end of a query.
    #[tokio::test]
    async fn test_broadcast_fallback_keeps_the_metrics_of_a_drained_stream() {
        let (stream, polls) = TestStream::boxed(
            vec![Ok(row_count_batch(1))],
            RecordBatchMetrics {
                elapsed_compute: 42,
                ..Default::default()
            },
        );
        let mut stream = broadcast_fallback_stream(stream);

        assert_eq!(1, stream.next().await.unwrap().unwrap().num_rows());
        assert_eq!(1, polls.load(Ordering::SeqCst));

        assert!(stream.next().await.is_none(), "one batch and then the end");
        assert_eq!(2, polls.load(Ordering::SeqCst));
        assert_eq!(
            Some(42),
            stream.metrics().map(|metrics| metrics.elapsed_compute),
            "the metrics of the plan that produced the output stay readable after the end"
        );

        assert!(stream.next().await.is_none());
        assert_eq!(
            2,
            polls.load(Ordering::SeqCst),
            "a drained stream is not polled again"
        );
        assert_eq!(
            Some(42),
            stream.metrics().map(|metrics| metrics.elapsed_compute)
        );
    }

    /// A zero-row batch hands nothing to the client, so it does not close the retry window: a
    /// broadcast materialization that fails after one is still replaced by the original plan.
    #[tokio::test]
    async fn test_broadcast_fallback_retries_after_a_zero_row_batch() {
        let (stream, _) = TestStream::boxed(
            vec![
                Ok(row_count_batch(0)),
                Err(record_batch_error(broadcast_materialize_error())),
            ],
            RecordBatchMetrics::default(),
        );
        let mut stream = broadcast_fallback_stream(stream);

        assert_eq!(
            0,
            stream.next().await.unwrap().unwrap().num_rows(),
            "the zero-row batch of the sibling branch reaches the client"
        );
        assert_eq!(0, stream.policy.yielded);

        let batch = stream
            .next()
            .await
            .expect("the failure of the materialization is replaced by the original plan")
            .unwrap();
        assert_eq!(1, batch.num_rows());
        assert!(stream.policy.retried, "the query must be replayed once");
    }

    /// The retry gets the memory of the build side of the abandoned plan back: the plan that
    /// failed stays alive in the output metadata of the query, so its cached build side is
    /// released before the original plan is planned against the same pool.
    #[tokio::test]
    async fn test_broadcast_fallback_releases_the_build_side_of_the_abandoned_plan() {
        let arrow_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "n",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let batch = common_recordbatch::DfRecordBatch::try_new(
            arrow_schema.clone(),
            vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                1i64;
                1024
            ]))],
        )
        .unwrap();
        let held = RecordBatchMemoryCounter::new().count_batch(&batch);

        // A pool that holds exactly one build side.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(held)))
            .build()
            .unwrap();
        let pool = runtime.memory_pool.clone();
        let context = Arc::new(TaskContext::default().with_runtime(Arc::new(runtime)));
        let partitions = vec![vec![batch.clone()]];
        let build = || -> Arc<dyn ExecutionPlan> {
            Arc::new(TestMemoryExec::try_new(&partitions, arrow_schema.clone(), None).unwrap())
        };

        let abandoned = Arc::new(MaterializeExec::new(build()));
        abandoned.materialize(context.clone()).await.unwrap();
        assert_eq!(
            held,
            pool.reserved(),
            "the abandoned plan charges the whole pool"
        );

        let mut fallback = BroadcastFallback {
            engine: broadcast_fallback_engine(),
            plan: one_row_plan(),
            query_ctx: QueryContext::arc(),
            physical_plan: Some(abandoned.clone()),
        };
        assert_eq!(2, Arc::strong_count(&abandoned));
        let retried = fallback.replan().await.unwrap();
        assert_eq!(
            0,
            pool.reserved(),
            "the retry starts from the memory the abandoned plan gives back"
        );
        assert_eq!(
            1,
            Arc::strong_count(&abandoned),
            "the fallback must not keep the plan it abandoned alive"
        );
        drop(retried);

        // The retry fits, and the released stage of the abandoned plan reports that state instead
        // of the batches of a query that is no longer running.
        let retry = MaterializeExec::new(build());
        retry
            .materialize(context.clone())
            .await
            .expect("the pool holds the retried build side");
        let released = abandoned
            .materialize(context)
            .await
            .expect_err("the build side of the abandoned plan is released");
        assert!(
            released.to_string().contains("was released"),
            "unexpected error: {released}"
        );
    }

    /// A query without the session opt-in never reaches the fallback gate: the rewrite cannot run,
    /// so neither the physical check nor the walk of the logical plan is worth a plan traversal.
    #[tokio::test]
    async fn test_a_query_without_the_opt_in_is_not_checked_for_a_fallback() {
        common_telemetry::init_default_ut_logging();

        let checks = || MaterializeExec::plan_checks();
        let walks = || ASYNC_UDF_WALKS.with(|walks| walks.get());
        let engine = broadcast_fallback_engine();
        assert!(
            !QueryContext::arc()
                .configuration_parameter()
                .experimental_dist_join(),
            "the test runs without the session opt-in"
        );

        let (checks_before, walks_before) = (checks(), walks());
        engine
            .exec_query_plan(one_row_plan(), QueryContext::arc())
            .await
            .expect("the query runs");

        assert_eq!(
            checks_before,
            checks(),
            "an opted-out query must not be checked for a broadcast fallback"
        );
        assert_eq!(
            walks_before,
            walks(),
            "an opted-out query must not be walked"
        );

        // The same query with the opt-in does reach the gate.
        let opted_in = QueryContextBuilder::default().build();
        opted_in
            .configuration_parameter()
            .set_experimental_dist_join(true);
        let checks_before = checks();
        engine
            .exec_query_plan(one_row_plan(), Arc::new(opted_in))
            .await
            .expect("the query runs");
        assert!(
            checks() > checks_before,
            "an opted-in query is checked for a broadcast fallback"
        );
    }

    /// A plan without a broadcast stage is never walked for async UDFs: the walk copies the
    /// expression trees, and a log query folds thousands of filters into one predicate that no
    /// SQL or PromQL depth check has bounded.
    #[tokio::test]
    async fn test_query_without_a_broadcast_stage_is_not_walked_for_async_udfs() {
        common_telemetry::init_default_ut_logging();

        // The predicate `build_filters` leaves behind: one left-deep `AND` chain.
        let mut predicate = lit(true);
        for _ in 0..4_000 {
            predicate = datafusion_expr::Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
                Box::new(predicate),
                datafusion_expr::Operator::And,
                Box::new(lit(true)),
            ));
        }
        let plan = LogicalPlan::Filter(
            datafusion_expr::Filter::try_new(
                predicate,
                Arc::new(LogicalPlanBuilder::empty(true).build().unwrap()),
            )
            .unwrap(),
        );

        let walks = || ASYNC_UDF_WALKS.with(|walks| walks.get());
        let before = walks();
        let engine = broadcast_fallback_engine();
        let result = engine.exec_query_plan(plan, QueryContext::arc()).await;

        assert_eq!(
            before,
            walks(),
            "a plan without a broadcast stage must not be walked for async UDFs"
        );
        let err = result.expect_err("the depth limit rejects the chained predicate");
        assert!(
            err.to_string().to_lowercase().contains("depth"),
            "the plan has to be rejected by the depth rule, got: {err}"
        );
    }

    /// Any other failure of the query, and a failure of the original plan itself, reach the client:
    /// the fallback neither swallows an error nor loops.
    #[tokio::test]
    async fn test_broadcast_fallback_keeps_other_failures() {
        let resource = DataFusionError::ResourcesExhausted("the pool is full".to_string());
        let mut stream =
            BroadcastFallbackStream::new(failing_stream(resource), broadcast_fallback());

        assert!(
            stream.next().await.expect("the error is reported").is_err(),
            "a failure of the rest of the query keeps its error"
        );
        assert!(!stream.policy.retried, "nothing is replayed for it");
        assert!(stream.next().await.is_none());
    }

    /// The materialized logical plan of `plan`, as the engine executes it for `query_ctx`.
    async fn materialized_plan(
        engine: &DatafusionQueryEngine,
        query_ctx: QueryContextRef,
        plan: &LogicalPlan,
    ) -> LogicalPlan {
        let ctx = engine.engine_context(query_ctx).unwrap();
        let analyzed = ctx
            .state()
            .analyzer()
            .execute_and_check(plan.clone(), ctx.state().config_options(), |_, _| {})
            .unwrap();
        let stats = engine.dist_join_stats(&ctx, &analyzed).await;

        let state = ctx.state();
        let optimized = state
            .optimizer()
            .optimize(analyzed, state, |_, _| {})
            .unwrap();
        engine
            .maybe_materialize_broadcast(optimized, &ctx, stats.as_ref())
            .await
            .unwrap()
    }

    /// The internal switch of the fallback keeps the frontend join: the second plan of a failed
    /// broadcast materialization does not take the rewrite again, while the same query without the
    /// switch materializes the build side.
    #[tokio::test]
    async fn test_disable_broadcast_materialize_keeps_the_frontend_join() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls.clone(), true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let plan = dist_join_test_plan();

        let materialized = materialized_plan(query_engine, dist_join_query_ctx(true), &plan).await;
        assert_materialized_broadcast(&materialized);

        // With the switch, as the fallback replans, the analyzed plan stays the frontend join.
        let mut retry_ctx = (*dist_join_query_ctx(true)).clone();
        retry_ctx.set_disable_broadcast_materialize();
        let retry_ctx = Arc::new(retry_ctx);
        assert!(
            retry_ctx.disable_broadcast_materialize(),
            "the switch is set on the query context of the retry"
        );
        let fallback = materialized_plan(query_engine, retry_ctx, &plan).await;
        assert!(
            find_broadcast_join(&fallback).is_none(),
            "the switch must keep the frontend join, got:\n{}",
            fallback.display_indent()
        );
    }

    /// The join of `plan`, i.e. the node the broadcast rewrite captures.
    fn find_join(plan: &LogicalPlan) -> Option<&datafusion_expr::Join> {
        let mut found = None;
        let _ = plan.apply(|node| {
            if let LogicalPlan::Join(join) = node {
                found = Some(join);
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        found
    }

    /// The qualifier of the first column of `plan`, i.e. the side it reads.
    fn side_qualifier(plan: &LogicalPlan) -> Option<String> {
        plan.schema()
            .iter()
            .next()
            .and_then(|(qualifier, _)| qualifier.cloned())
            .map(|qualifier| qualifier.to_string())
    }

    /// The analyzed plan of `plan`, and the join the broadcast rewrite captures from it.
    async fn analyzed_join(
        ctx: &QueryEngineContext,
        plan: &LogicalPlan,
    ) -> (LogicalPlan, datafusion_expr::Join) {
        let state = ctx.state();
        let analyzed = state
            .analyzer()
            .execute_and_check(plan.clone(), state.config_options(), |_, _| {})
            .unwrap();
        let join = find_join(&analyzed)
            .unwrap_or_else(|| {
                panic!(
                    "the analyzed plan holds a join:\n{}",
                    analyzed.display_indent()
                )
            })
            .clone();
        (analyzed, join)
    }

    /// An outer join keeps the unmatched rows of one side only. The broadcast copy is replicated
    /// to every probe region, so only the region-partitioned probe side may keep them: `LEFT`
    /// joins materialize their right input and `RIGHT` joins their left one, and both run as
    /// `RIGHT` over (broadcast build, probe fragment) in the regions. The rewritten plan keeps the
    /// columns, their order and their nullability of the join it replaces.
    #[tokio::test]
    async fn test_materialize_broadcast_outer_join_keeps_the_probe_side() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        let cases = [
            // `probe LEFT JOIN build`: the left side is the preserved one, so the build side of
            // the broadcast is the right one and the remote join swaps with it.
            (
                "left outer",
                LogicalPlanBuilder::from(dist_join_test_scan("probe", PROBE_TABLE_ID, "probe"))
                    .join_on(
                        dist_join_test_scan("build", BUILD_TABLE_ID, "build"),
                        JoinType::Left,
                        vec![col("probe.number").eq(col("build.number"))],
                    )
                    .unwrap()
                    .build()
                    .unwrap(),
                // The remote join swaps the two sides, so its columns are restored.
                true,
            ),
            // `build RIGHT JOIN probe`: the right side is the preserved one, i.e. the left side
            // of the join is the build side of the broadcast.
            (
                "right outer",
                LogicalPlanBuilder::from(dist_join_test_scan("build", BUILD_TABLE_ID, "build"))
                    .join_on(
                        dist_join_test_scan("probe", PROBE_TABLE_ID, "probe"),
                        JoinType::Right,
                        vec![col("build.number").eq(col("probe.number"))],
                    )
                    .unwrap()
                    .build()
                    .unwrap(),
                // The inputs keep their order, so the join already produces the final columns.
                false,
            ),
        ];

        for (name, plan, restores_columns) in cases {
            let ctx = query_engine
                .engine_context(dist_join_query_ctx(true))
                .unwrap();
            let (analyzed, original_join) = analyzed_join(&ctx, &plan).await;

            let stats = query_engine.dist_join_stats(&ctx, &plan).await.unwrap();
            assert_eq!(
                dist_join_test_stats(),
                stats.tables,
                "{name}: both tables of an outer join must be priced"
            );

            let materialized = query_engine
                .maybe_materialize_broadcast(analyzed, &ctx, Some(&stats))
                .await
                .unwrap();
            let broadcast = assert_materialized_broadcast(&materialized);
            assert_eq!(
                original_join.schema.as_ref(),
                broadcast.schema().as_ref(),
                "{name}: the rewrite keeps the output columns of the join it replaces"
            );
            assert_eq!(
                restores_columns,
                matches!(broadcast.remote_input(), LogicalPlan::Projection(_)),
                "{name}: only a swapped join needs the column restoration, got:\n{}",
                broadcast.remote_input().display_indent()
            );

            // The regions run `RIGHT(broadcast slot, probe fragment)`: the materialized build
            // side is the physical hash table of the region join, and the preserved rows come
            // from the region-local probe fragment only.
            let Some(remote_join) = find_join(broadcast.remote_input()) else {
                panic!(
                    "{name}: the remote plan is a join, got:\n{}",
                    broadcast.remote_input().display_indent()
                )
            };
            assert_eq!(
                JoinType::Right,
                remote_join.join_type,
                "{name}: the remote join keeps the probe side"
            );
            assert_eq!(
                vec![(col("build.number"), col("probe.number"))],
                remote_join.on,
                "{name}: the broadcast side is the left key of the remote join"
            );
            let LogicalPlan::Extension(slot_node) = &*remote_join.left else {
                panic!(
                    "{name}: the remote join builds from the data slot, got:\n{}",
                    remote_join.left.display_indent()
                )
            };
            let slot = slot_node
                .node
                .as_any()
                .downcast_ref::<MaterializedInput>()
                .unwrap_or_else(|| panic!("{name}: the left input of the remote join is a slot"));
            assert!(
                slot.batches().is_empty(),
                "{name}: the frontend binds the build batches at execution time"
            );
            assert_eq!(
                Some("build".to_string()),
                side_qualifier(&remote_join.left),
                "{name}: the data slot holds the build side"
            );
            assert_eq!(
                Some("probe".to_string()),
                side_qualifier(&remote_join.right),
                "{name}: the region-local side is the probe fragment"
            );
        }
    }

    /// The join shapes the broadcast cannot serve keep the frontend join: `FULL` and the
    /// semi/anti/mark variants, a null-aware join, and an outer join whose preserved side would
    /// be the broadcast copy.
    #[tokio::test]
    async fn test_materialize_broadcast_rejects_unsupported_join_shapes() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        // `probe_alias <join_type> JOIN build_alias` on their `number` columns, with the flags
        // the SQL planner leaves on the variants below.
        let plan_of = |left: &str, right: &str, join_type: JoinType, null_aware: bool| {
            let scan = |alias: &str| match alias {
                "probe" => dist_join_test_scan("probe", PROBE_TABLE_ID, "probe"),
                _ => dist_join_test_scan("build", BUILD_TABLE_ID, "build"),
            };
            LogicalPlan::Join(
                datafusion_expr::Join::try_new(
                    Arc::new(scan(left)),
                    Arc::new(scan(right)),
                    vec![(
                        datafusion_expr::Expr::from(datafusion_common::Column::new(
                            Some(left),
                            "number",
                        )),
                        datafusion_expr::Expr::from(datafusion_common::Column::new(
                            Some(right),
                            "number",
                        )),
                    )],
                    None,
                    join_type,
                    datafusion_expr::JoinConstraint::On,
                    NullEquality::NullEqualsNothing,
                    null_aware,
                )
                .unwrap(),
            )
        };

        let cases = [
            // `FULL` keeps the unmatched rows of both sides, and those of the broadcast copy
            // would be appended by every probe region.
            (
                "full outer",
                plan_of("probe", "build", JoinType::Full, false),
            ),
            // A null-aware join (ANSI `NOT IN`) loses its flag on the way through the Substrait
            // payload, so the regions would run a plain outer join.
            (
                "null-aware",
                plan_of("probe", "build", JoinType::Left, true),
            ),
            // The semi/anti/mark variants do not return both sides of the join.
            (
                "left semi",
                plan_of("probe", "build", JoinType::LeftSemi, false),
            ),
            (
                "left anti",
                plan_of("probe", "build", JoinType::LeftAnti, false),
            ),
            (
                "left mark",
                plan_of("probe", "build", JoinType::LeftMark, false),
            ),
            (
                "right semi",
                plan_of("probe", "build", JoinType::RightSemi, false),
            ),
            // The heuristic favors the small table as the build side in both cases, but that
            // table is the preserved side of the join: broadcasting it would append its
            // unmatched rows once per probe region.
            (
                "right outer over the build side",
                plan_of("probe", "build", JoinType::Right, false),
            ),
            (
                "left outer over the build side",
                plan_of("build", "probe", JoinType::Left, false),
            ),
        ];

        for (name, plan) in cases {
            let (ctx, stats) = broadcast_ctx(query_engine);
            let (analyzed, _) = analyzed_join(&ctx, &plan).await;

            let materialized = query_engine
                .maybe_materialize_broadcast(analyzed.clone(), &ctx, Some(&stats))
                .await
                .unwrap();
            assert!(
                find_broadcast_join(&materialized).is_none(),
                "{name}: the rewrite must keep the frontend join, got:\n{}",
                materialized.display_indent()
            );
            assert_eq!(
                analyzed, materialized,
                "{name}: the rewrite must keep the plan as analyzed"
            );
        }
    }

    /// The regions run the plan the pinned Substrait consumer decodes from the payload, not the
    /// template: the consumer promotes the bare column pairs of a join condition to join keys and
    /// reads the `null_equality` off the kinds it promoted, so a join whose keys or null semantics
    /// the round trip changes would match, or drop, other rows than the frontend join. Such a join
    /// keeps the frontend join, and a join the round trip leaves as it is keeps its broadcast.
    #[tokio::test]
    async fn test_materialize_broadcast_rejects_a_join_the_round_trip_rewrites() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        // `probe <join_type> build ON <key> AND <predicate>`, where the key is the bare
        // `probe.number` or the expression `probe.number + 1`, the shape the planner leaves with
        // `filter_null_join_keys = false`.
        let plan_of = |join_type: JoinType,
                       null_equality: NullEquality,
                       bare_key: bool,
                       predicate: datafusion_expr::Expr| {
            // An outer join keeps the rows of the probe side, so the swapped `RIGHT` form puts the
            // probe table on the right of the join.
            let (left, left_table, right, right_table) = match join_type {
                JoinType::Right => ("build", BUILD_TABLE_ID, "probe", PROBE_TABLE_ID),
                _ => ("probe", PROBE_TABLE_ID, "build", BUILD_TABLE_ID),
            };
            let boundary = |alias: &str, table_id: TableId| {
                MergeScanLogicalPlan::new(dist_join_test_scan(alias, table_id, alias), false)
                    .into_logical_plan()
            };
            let key = if bare_key {
                col(format!("{left}.number"))
            } else {
                col(format!("{left}.number")) + lit(1u32)
            };
            LogicalPlan::Join(
                datafusion_expr::Join::try_new(
                    Arc::new(boundary(left, left_table)),
                    Arc::new(boundary(right, right_table)),
                    vec![(key, col(format!("{right}.number")))],
                    Some(predicate),
                    join_type,
                    datafusion_expr::JoinConstraint::On,
                    null_equality,
                    false,
                )
                .unwrap(),
            )
        };

        // `probe.host <op> build.host`, optionally behind the alias the SQL planner leaves on a
        // function called by an alternate name: `POW(probe.host, 1)` becomes `probe.host AS
        // pow(...)`, and the Substrait producer strips the alias.
        let pair = |op: datafusion_expr::Operator, aliased: bool| {
            let left = col("probe.host");
            let left = if aliased {
                left.alias("pow(probe.host, Int64(1))")
            } else {
                left
            };
            datafusion_expr::Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
                Box::new(left),
                op,
                Box::new(col("build.host")),
            ))
        };

        // `probe.number = probe.number`: a pair both sides of which resolve in the same input, so
        // it stays in `filter` and the regions would read it as a join key of one side only.
        let same_side_pair = || {
            datafusion_expr::Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
                Box::new(col("probe.number")),
                datafusion_expr::Operator::Eq,
                Box::new(col("probe.number")),
            ))
        };

        let null_safe = datafusion_expr::Operator::IsNotDistinctFrom;
        let equality = datafusion_expr::Operator::Eq;
        for (name, plan, rewritten) in [
            // The key of `on` is an expression, so the pair below becomes the key of the regions:
            // a null-safe pair under `NullEqualsNothing` turns the flag around, and a plain
            // equality under `NullEqualsNull` does the same the other way.
            (
                "flipped null equality",
                plan_of(
                    JoinType::Left,
                    NullEquality::NullEqualsNothing,
                    false,
                    pair(null_safe, false),
                ),
                false,
            ),
            (
                "flipped null equality behind an alias",
                plan_of(
                    JoinType::Left,
                    NullEquality::NullEqualsNothing,
                    false,
                    pair(null_safe, true),
                ),
                false,
            ),
            (
                "flipped null-safe keys",
                plan_of(
                    JoinType::Left,
                    NullEquality::NullEqualsNull,
                    false,
                    pair(equality, false),
                ),
                false,
            ),
            // The regions read a top-level `col = col` as a join key, so the same-side pair the
            // plan left in `filter` would become a key that resolves one side only.
            (
                "same-side pair",
                plan_of(
                    JoinType::Inner,
                    NullEquality::NullEqualsNothing,
                    true,
                    same_side_pair(),
                ),
                false,
            ),
            // An expression key leaves nothing to promote in `on`, so the same-side pair below is
            // the only pair left to promote: the regions would key the join on
            // `probe.number = probe.number`, which `type_coercion` fails on.
            (
                "expression key with a same-side pair",
                plan_of(
                    JoinType::Left,
                    NullEquality::NullEqualsNothing,
                    false,
                    same_side_pair(),
                ),
                false,
            ),
            // The control: the bare key of `on` is promoted with the flag of its own kind and the
            // null-safe pair stays in `filter`, so the round trip keeps the join.
            (
                "bare key",
                plan_of(
                    JoinType::Left,
                    NullEquality::NullEqualsNothing,
                    true,
                    pair(null_safe, false),
                ),
                true,
            ),
        ] {
            let (ctx, stats) = broadcast_ctx(query_engine);
            let materialized = query_engine
                .maybe_materialize_broadcast(plan.clone(), &ctx, Some(&stats))
                .await
                .unwrap();

            if rewritten {
                assert_materialized_broadcast(&materialized);
            } else {
                assert!(
                    find_broadcast_join(&materialized).is_none(),
                    "{name}: a join the round trip rewrites must keep the frontend join, got:\n{}",
                    materialized.display_indent()
                );
                assert_eq!(plan, materialized, "{name} must keep the plan unchanged");
            }
        }
    }

    /// The regions recover the equalities the Substrait round trip moves into `filter` as join keys
    /// of their own, so a join keyed by an expression, by a cast or by a mix of a bare and an
    /// expression key keeps its broadcast - including an inner join that was broadcast before the
    /// round trip check existed.
    ///
    /// A join whose keys are all expressions decodes to a join without keys at all, so the round
    /// trip check has no key to compare there: these cases pin that such a join is still rewritten.
    #[tokio::test]
    async fn test_materialize_broadcast_rewrites_expression_join_keys() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        type Keys = Vec<(datafusion_expr::Expr, datafusion_expr::Expr)>;

        // `probe <join_type> build ON <keys>`, where each key names `probe.number` or an
        // expression of it against `build.number`.
        let plan_of = |join_type: JoinType, on: Keys| {
            // An outer join keeps the rows of the probe side, so the swapped `RIGHT` form puts
            // the probe table on the right of the join.
            let (left, left_table, right, right_table) = match join_type {
                JoinType::Right => ("build", BUILD_TABLE_ID, "probe", PROBE_TABLE_ID),
                _ => ("probe", PROBE_TABLE_ID, "build", BUILD_TABLE_ID),
            };
            let boundary = |alias: &str, table_id: TableId| {
                MergeScanLogicalPlan::new(dist_join_test_scan(alias, table_id, alias), false)
                    .into_logical_plan()
            };
            LogicalPlan::Join(
                datafusion_expr::Join::try_new(
                    Arc::new(boundary(left, left_table)),
                    Arc::new(boundary(right, right_table)),
                    on,
                    None,
                    join_type,
                    datafusion_expr::JoinConstraint::On,
                    NullEquality::NullEqualsNothing,
                    false,
                )
                .unwrap(),
            )
        };
        let key = || col("probe.number");
        let cast_key = || {
            datafusion_expr::Expr::Cast(datafusion_expr::Cast::new(
                Box::new(col("probe.number")),
                ArrowDataType::Int64,
            ))
        };
        let expression_key = || col("probe.number") + lit(1u32);
        let build_key = || col("build.number");

        for (name, plan) in [
            // The implicit cast of an `INT` key joined to a `BIGINT` one.
            (
                "cast key",
                plan_of(JoinType::Inner, vec![(cast_key(), build_key())]),
            ),
            // A bare key and an expression key of the same join.
            (
                "bare key with an expression key",
                plan_of(
                    JoinType::Inner,
                    vec![(key(), build_key()), (expression_key(), build_key())],
                ),
            ),
            // No bare key at all, on the outer join whose unmatched rows the regions extend.
            (
                "expression key of a left join",
                plan_of(JoinType::Left, vec![(expression_key(), build_key())]),
            ),
        ] {
            let (ctx, stats) = broadcast_ctx(query_engine);
            let materialized = query_engine
                .maybe_materialize_broadcast(plan, &ctx, Some(&stats))
                .await
                .unwrap();
            assert!(
                find_broadcast_join(&materialized).is_some(),
                "{name}: a join whose keys the round trip keeps must be rewritten, got:\n{}",
                materialized.display_indent()
            );
            assert_materialized_broadcast(&materialized);
        }
    }

    /// A candidate the rewrite cannot serve is skipped, not fatal: the statistics favor the build
    /// side of both joins below, but only the inner one may materialize it, and the plan keeps the
    /// broadcast of the join below the rejected one.
    #[tokio::test]
    async fn test_materialize_broadcast_skips_a_rejected_candidate_for_a_servable_one() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        let plan_of = |join_type: JoinType| {
            let boundary = |alias: &str, table_id: TableId, name: &str| {
                MergeScanLogicalPlan::new(dist_join_test_scan(alias, table_id, name), false)
                    .into_logical_plan()
            };
            LogicalPlan::Join(
                datafusion_expr::Join::try_new(
                    Arc::new(boundary("probe", PROBE_TABLE_ID, "probe")),
                    Arc::new(boundary("build", BUILD_TABLE_ID, "build")),
                    vec![(col("probe.number"), col("build.number"))],
                    None,
                    join_type,
                    datafusion_expr::JoinConstraint::On,
                    NullEquality::NullEqualsNothing,
                    false,
                )
                .unwrap(),
            )
        };

        // `probe RIGHT JOIN build` keeps the rows of the build side, i.e. of the side the
        // statistics favor as the broadcast copy, so the rewrite rejects it.
        let rejected = plan_of(JoinType::Right);
        let servable = plan_of(JoinType::Inner);
        let plan = LogicalPlan::Union(
            datafusion_expr::logical_plan::Union::try_new(vec![
                Arc::new(rejected),
                Arc::new(servable),
            ])
            .unwrap(),
        );

        let (ctx, stats) = broadcast_ctx(query_engine);
        let materialized = query_engine
            .maybe_materialize_broadcast(plan, &ctx, Some(&stats))
            .await
            .unwrap();
        let LogicalPlan::Union(union) = &materialized else {
            panic!(
                "the rewrite replaces a join below the union, got:\n{}",
                materialized.display_indent()
            );
        };
        assert_eq!(
            JoinType::Right,
            find_join(union.inputs[0].as_ref())
                .expect("the rejected candidate keeps its frontend join")
                .join_type,
            "the rejected candidate keeps its frontend join"
        );
        assert!(
            find_broadcast_join(&materialized).is_some(),
            "the join below the rejected candidate must still be rewritten, got:\n{}",
            materialized.display_indent()
        );
        assert!(
            find_broadcast_join(union.inputs[1].as_ref()).is_some(),
            "the servable join carries the broadcast stage, got:\n{}",
            materialized.display_indent()
        );
    }

    /// `schema` with a JSON2 column `j` appended, as `JsonSchemaConcretizeRule` leaves a boundary
    /// schema: the concretized `large` (Binary) type behind the JSON2 extension marker.
    fn json2_boundary_schema(schema: &DFSchemaRef) -> DFSchemaRef {
        let qualifier = schema
            .iter()
            .next()
            .and_then(|(qualifier, _)| qualifier.cloned());
        let json2_column = Field::new("j", ArrowDataType::Binary, true)
            .with_extension_type(Json2ExtensionType::default());
        let mut fields = schema
            .iter()
            .map(|(qualifier, field)| (qualifier.cloned(), field.clone()))
            .collect::<Vec<_>>();
        fields.push((qualifier, Arc::new(json2_column)));

        Arc::new(
            datafusion_common::DFSchema::new_with_metadata(fields, schema.metadata().clone())
                .unwrap(),
        )
    }

    /// The scan of one table of the join of the tests under a `MergeScan` boundary, i.e. one side
    /// of the shape the broadcast rewrite captures.
    fn merge_scan_boundary(alias: &str, table_id: TableId, name: &str) -> LogicalPlan {
        MergeScanLogicalPlan::new(dist_join_test_scan(alias, table_id, name), false)
            .into_logical_plan()
    }

    /// An `INNER ... ON` join of two join sides with `on` as its equijoin keys, as the analyzer
    /// leaves it: the rewrite only captures a join whose `JoinConstraint` is `On` with a non-empty
    /// key list.
    fn merge_scan_test_join(
        left: LogicalPlan,
        right: LogicalPlan,
        on: Vec<(datafusion_expr::Expr, datafusion_expr::Expr)>,
    ) -> LogicalPlan {
        LogicalPlan::Join(
            datafusion_expr::Join::try_new(
                Arc::new(left),
                Arc::new(right),
                on,
                None,
                JoinType::Inner,
                datafusion_expr::JoinConstraint::On,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    /// `probe INNER JOIN build ON probe.number = build.number` with both sides already under a
    /// `MergeScan` boundary, i.e. the shape the broadcast rewrite captures. With `json2_side` set,
    /// that side's boundary schema carries a concretized JSON2 column.
    fn merge_scan_join_plan(json2_side: Option<&str>) -> LogicalPlan {
        let boundary = |alias: &str, table_id: TableId, name: &str| {
            let merge_scan =
                MergeScanLogicalPlan::new(dist_join_test_scan(alias, table_id, name), false);
            let merge_scan = if json2_side == Some(alias) {
                let schema = json2_boundary_schema(merge_scan.schema());
                merge_scan.with_output_schema(schema)
            } else {
                merge_scan
            };
            merge_scan.into_logical_plan()
        };

        merge_scan_test_join(
            boundary("probe", PROBE_TABLE_ID, "probe"),
            boundary("build", BUILD_TABLE_ID, "build"),
            vec![(col("probe.number"), col("build.number"))],
        )
    }

    /// `merge_scan_join_plan(None)` as `join_type` with `filter` as the residual join predicate.
    fn merge_scan_join_plan_of_type(
        join_type: JoinType,
        filter: Option<datafusion_expr::Expr>,
    ) -> LogicalPlan {
        let LogicalPlan::Join(join) = merge_scan_join_plan(None) else {
            panic!("the fixture is a join")
        };
        LogicalPlan::Join(
            datafusion_expr::Join::try_new(
                join.left,
                join.right,
                join.on,
                filter,
                join_type,
                join.join_constraint,
                join.null_equality,
                join.null_aware,
            )
            .unwrap(),
        )
    }

    /// `merge_scan_join_plan(None)` with `filter` as the residual join predicate.
    fn merge_scan_join_plan_with_filter(filter: Option<datafusion_expr::Expr>) -> LogicalPlan {
        merge_scan_join_plan_of_type(JoinType::Inner, filter)
    }

    /// `Aggregate` over [`merge_scan_join_plan`]: group by `build.host`, average `probe.number`.
    /// With `project` the column projection the optimizer puts over the join sits between the
    /// aggregate and the join.
    fn merge_scan_join_aggregate(project: bool) -> LogicalPlan {
        use datafusion::functions_aggregate::expr_fn::avg;

        let join = merge_scan_join_plan(None);
        let input = if project {
            LogicalPlanBuilder::from(join)
                .project(vec![col("probe.number"), col("build.host")])
                .unwrap()
                .build()
                .unwrap()
        } else {
            join
        };
        LogicalPlanBuilder::from(input)
            .aggregate(vec![col("build.host")], vec![avg(col("probe.number"))])
            .unwrap()
            .build()
            .unwrap()
    }

    /// The engine context of the rewrite tests and the statistics that favor the build table, so
    /// only the guard of the test can keep the plan.
    fn broadcast_ctx(query_engine: &DatafusionQueryEngine) -> (QueryEngineContext, DistJoinStats) {
        let ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        (
            ctx,
            DistJoinStats {
                tables: dist_join_test_stats(),
                selected_probes: BTreeMap::new(),
            },
        )
    }

    /// A subquery in the join condition keeps the frontend join: the remote join runs once per
    /// probe region, so the subquery would run once per region and the regions could compare
    /// against different values.
    #[tokio::test]
    async fn test_materialize_broadcast_rejects_subquery_join_condition() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        let scalar_subquery = datafusion_expr::Expr::ScalarSubquery(datafusion_expr::Subquery {
            subquery: Arc::new(
                LogicalPlanBuilder::empty(true)
                    .project(vec![lit(1i64).alias("max_v")])
                    .unwrap()
                    .build()
                    .unwrap(),
            ),
            outer_ref_columns: Vec::new(),
            spans: Default::default(),
        });
        // `probe.number + build.number > (SELECT 1)`, i.e. a subquery in `Join.filter`.
        let filter = (col("probe.number") + col("build.number")).gt(scalar_subquery);
        let plan = merge_scan_join_plan_with_filter(Some(filter));

        let (ctx, stats) = broadcast_ctx(query_engine);
        let materialized = query_engine
            .maybe_materialize_broadcast(plan.clone(), &ctx, Some(&stats))
            .await
            .unwrap();

        assert!(
            find_broadcast_join(&materialized).is_none(),
            "a subquery in the join condition must keep the frontend join, got:\n{}",
            materialized.display_indent()
        );
        assert_eq!(plan, materialized);
    }

    /// An uncorrelated scalar subquery as the value of a probe projection, `(SELECT 1) AS r`.
    fn scalar_subquery_expr() -> datafusion_expr::Expr {
        datafusion_expr::Expr::ScalarSubquery(datafusion_expr::Subquery {
            subquery: Arc::new(
                LogicalPlanBuilder::empty(true)
                    .project(vec![lit(1i64).alias("one")])
                    .unwrap()
                    .build()
                    .unwrap(),
            ),
            outer_ref_columns: Vec::new(),
            spans: Default::default(),
        })
    }

    /// A subquery anywhere in the remote template keeps the frontend join. The probe shell is
    /// part of that template, so its subquery runs once per probe region as well; the build shell
    /// stays local, where evaluating the subquery once is correct.
    #[tokio::test]
    async fn test_materialize_broadcast_rejects_subquery_in_probe_shell() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        let shelled = |alias: &str, table_id: TableId, name: &str| {
            LogicalPlanBuilder::from(merge_scan_boundary(alias, table_id, name))
                .project(vec![col("number"), scalar_subquery_expr().alias("r")])
                .unwrap()
                .build()
                .unwrap()
        };

        for (name, subquery_on_build) in [("probe", false), ("build", true)] {
            let plan = if subquery_on_build {
                merge_scan_test_join(
                    merge_scan_boundary("probe", PROBE_TABLE_ID, "probe"),
                    shelled("build", BUILD_TABLE_ID, "build"),
                    vec![(col("probe.number"), col("build.number"))],
                )
            } else {
                merge_scan_test_join(
                    shelled("probe", PROBE_TABLE_ID, "probe"),
                    merge_scan_boundary("build", BUILD_TABLE_ID, "build"),
                    vec![(col("probe.number"), col("build.number"))],
                )
            };

            let (ctx, stats) = broadcast_ctx(query_engine);
            let materialized = query_engine
                .maybe_materialize_broadcast(plan.clone(), &ctx, Some(&stats))
                .await
                .unwrap();

            if subquery_on_build {
                assert_materialized_broadcast(&materialized);
            } else {
                assert!(
                    find_broadcast_join(&materialized).is_none(),
                    "a subquery in the {name} shell must keep the frontend join, got:\n{}",
                    materialized.display_indent()
                );
                assert_eq!(plan, materialized, "the {name} subquery must keep the plan");
            }
        }
    }

    /// A computed build side survives the rewrite: the projection above the build `MergeScan` is
    /// part of the local plan the frontend materializes, so the rows that travel to the regions
    /// carry the computed value instead of the raw column.
    #[tokio::test]
    async fn test_materialize_broadcast_keeps_build_projection() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        // The derived table of the review: the merge scan projection already renamed the columns
        // of the build table to `kk`/`hh`, so the boundary schema carries those names, and the
        // computed `hh` of the outer projection shadows the renamed one. Neither the `CASE` nor
        // the `SIMILAR TO` predicate is pushed into the boundary.
        let build_side = || {
            let renamed =
                LogicalPlanBuilder::from(merge_scan_boundary("build", BUILD_TABLE_ID, "build"))
                    .project(vec![
                        col("build.number").alias("kk"),
                        col("build.host").alias("hh"),
                    ])
                    .unwrap()
                    .build()
                    .unwrap();
            let boundary = MergeScanLogicalPlan::new(renamed, false).into_logical_plan();
            // The boundary schema is the renamed one, i.e. unqualified `kk`/`hh`.
            LogicalPlanBuilder::from(boundary)
                .project(vec![
                    col("kk"),
                    datafusion_expr::Expr::Case(datafusion_expr::Case {
                        expr: None,
                        when_then_expr: vec![(
                            Box::new(datafusion_expr::Expr::SimilarTo(datafusion_expr::Like {
                                negated: false,
                                expr: Box::new(col("hh")),
                                pattern: Box::new(lit("a(b|c)")),
                                escape_char: None,
                                case_insensitive: false,
                            })),
                            Box::new(lit("X")),
                        )],
                        else_expr: Some(Box::new(col("hh"))),
                    })
                    .alias("hh"),
                ])
                .unwrap()
                .build()
                .unwrap()
        };

        // The statistics price the build table as the small side, so the heuristic favors it as
        // the broadcast build whether the query puts it on the right or on the left.
        for (name, build_on_right) in [("right", true), ("left", false)] {
            let plan = if build_on_right {
                merge_scan_test_join(
                    merge_scan_boundary("probe", PROBE_TABLE_ID, "probe"),
                    build_side(),
                    vec![(col("probe.number"), col("kk"))],
                )
            } else {
                merge_scan_test_join(
                    build_side(),
                    merge_scan_boundary("probe", PROBE_TABLE_ID, "probe"),
                    vec![(col("kk"), col("probe.number"))],
                )
            };

            let (ctx, stats) = broadcast_ctx(query_engine);
            let materialized = query_engine
                .maybe_materialize_broadcast(plan, &ctx, Some(&stats))
                .await
                .unwrap();
            let broadcast = assert_materialized_broadcast(&materialized);

            // The build side never routes the stage: the probe's merge scan input does.
            let routing = broadcast.probe_routing();
            assert!(
                routing
                    .display_indent()
                    .to_string()
                    .contains("TableScan: probe"),
                "the {name} routing plan is the probe side, got:\n{}",
                routing.display_indent()
            );

            // The frontend materializes the build side as it is, projection included.
            let build_local = broadcast.build_input();
            let LogicalPlan::Projection(projection) = build_local else {
                panic!(
                    "the materialized {name} build side keeps its projection, got:\n{}",
                    build_local.display_indent()
                );
            };
            assert!(
                projection.expr.iter().any(|expr| matches!(
                    expr,
                    datafusion_expr::Expr::Alias(alias)
                        if alias.name == "hh"
                            && matches!(alias.expr.as_ref(), datafusion_expr::Expr::Case(case)
                                if case.when_then_expr.iter().any(|(when, _)| matches!(
                                    when.as_ref(),
                                    datafusion_expr::Expr::SimilarTo(_)
                                )))
                )),
                "the materialized {name} build side computes `hh`, got:\n{}",
                build_local.display_indent()
            );
            assert_eq!(
                vec!["kk", "hh"],
                build_local
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                "the {name} build side materializes the projected columns"
            );
            let displayed = build_local.display_indent().to_string();
            assert!(
                displayed.contains("MergeScan ["),
                "the materialized {name} build side reads the distributed scan, got:\n{displayed}"
            );
            assert!(
                !broadcast
                    .remote_input()
                    .display_indent()
                    .to_string()
                    .contains("SIMILAR TO"),
                "the computed build expression must stay on the frontend, got:\n{}",
                broadcast.remote_input().display_indent()
            );
        }
    }

    /// A filter or an alias above either `MergeScan` keeps the rewrite with the shell at its own
    /// boundary: on the probe side the regions run it, on the build side the frontend runs it
    /// before materializing. The routing plan never follows the shell.
    #[tokio::test]
    async fn test_materialize_broadcast_keeps_side_shells() {
        common_telemetry::init_default_ut_logging();

        fn filtered(side: LogicalPlan, table: &str) -> LogicalPlan {
            LogicalPlan::Filter(
                datafusion_expr::Filter::try_new(
                    col(format!("{table}.number")).gt(lit(1u32)),
                    Arc::new(side),
                )
                .unwrap(),
            )
        }

        fn aliased(side: LogicalPlan, alias: &str) -> LogicalPlan {
            LogicalPlan::SubqueryAlias(
                datafusion_expr::SubqueryAlias::try_new(
                    Arc::new(side),
                    datafusion_common::TableReference::bare(alias),
                )
                .unwrap(),
            )
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        // The shell, how it wraps one side, the relation of the join key of that side, and what
        // the shell looks like in an explained plan.
        type Shell = (
            &'static str,
            fn(LogicalPlan, &str) -> LogicalPlan,
            fn(&str) -> &str,
            &'static str,
        );

        let shells: [Shell; 2] = [
            (
                "filter",
                |side, table| filtered(side, table),
                |table| table,
                "Filter: ",
            ),
            (
                "alias",
                |side, side_name| aliased(side, if side_name == "build" { "bd" } else { "pr" }),
                |side_name| {
                    if side_name == "build" { "bd" } else { "pr" }
                },
                "SubqueryAlias: ",
            ),
        ];

        for (shell, wrap, qualifier, needle) in shells {
            for (name, shell_on_build) in [("probe", false), ("build", true)] {
                let boundary = |side_name: &'static str, table_id: TableId| {
                    let side = merge_scan_boundary(side_name, table_id, side_name);
                    if side_name == name {
                        (wrap(side, side_name), qualifier(side_name))
                    } else {
                        (side, side_name)
                    }
                };
                let (probe, probe_key) = boundary("probe", PROBE_TABLE_ID);
                let (build, build_key) = boundary("build", BUILD_TABLE_ID);
                let plan = merge_scan_test_join(
                    probe,
                    build,
                    vec![(
                        col(format!("{probe_key}.number")),
                        col(format!("{build_key}.number")),
                    )],
                );

                let (ctx, stats) = broadcast_ctx(query_engine);
                let materialized = query_engine
                    .maybe_materialize_broadcast(plan, &ctx, Some(&stats))
                    .await
                    .unwrap();
                let broadcast = assert_materialized_broadcast(&materialized);

                let remote = broadcast.remote_input().display_indent().to_string();
                let build = broadcast.build_input().display_indent().to_string();
                let (boundary, other) = if shell_on_build {
                    (build.as_str(), remote.as_str())
                } else {
                    (remote.as_str(), build.as_str())
                };
                assert!(
                    boundary.contains(needle),
                    "the {name} {shell} stays inside its own boundary, got:\n{boundary}"
                );
                assert!(
                    !other.contains(needle),
                    "the {name} {shell} must not cross to the other boundary, got:\n{other}"
                );
                // Routing never follows the shell: the probe keeps the regions an ordinary merge
                // scan of the same side reads, whatever the fragment runs.
                let routing = broadcast.probe_routing().display_indent().to_string();
                assert!(
                    !routing.contains(needle),
                    "the {name} {shell} must not become the routing plan, got:\n{routing}"
                );
            }
        }
    }

    /// An expression the pinned Substrait producer rejects (`SIMILAR TO`) keeps the frontend
    /// join: the remote join is encoded only after the build side is materialized, so the rewrite
    /// checks the encoding of the empty template first instead of failing the query there.
    #[tokio::test]
    async fn test_materialize_broadcast_rejects_unencodable_join_condition() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        let similar_to = datafusion_expr::Expr::SimilarTo(datafusion_expr::Like {
            negated: false,
            expr: Box::new(col("probe.host")),
            pattern: Box::new(lit("p%")),
            escape_char: None,
            case_insensitive: false,
        });
        for (name, filter, rewritten) in [
            ("similar to", similar_to, false),
            (
                "overflowing interval",
                lit(ScalarValue::new_interval_mdn(
                    0,
                    0,
                    (1i64 << 32) * 1_000_000_000,
                ))
                .gt(lit(ScalarValue::new_interval_mdn(0, 0, 0))),
                false,
            ),
            ("plain comparison", col("probe.number").gt(lit(1i64)), true),
        ] {
            let plan = merge_scan_join_plan_with_filter(Some(filter));
            let (ctx, stats) = broadcast_ctx(query_engine);
            let materialized = query_engine
                .maybe_materialize_broadcast(plan.clone(), &ctx, Some(&stats))
                .await
                .unwrap();

            if rewritten {
                assert_materialized_broadcast(&materialized);
            } else {
                assert!(
                    find_broadcast_join(&materialized).is_none(),
                    "an unencodable join condition ({name}) must keep the frontend join, got:\n{}",
                    materialized.display_indent()
                );
                assert_eq!(plan, materialized, "{name} must keep the plan unchanged");
            }
        }
    }

    /// A JSON2 column on either boundary of the candidate join keeps the frontend join: the
    /// materialized payload is encoded through Substrait/Arrow IPC, which can drop the concretized
    /// JSON2 extension type. Without one, the same plan is rewritten.
    #[tokio::test]
    async fn test_materialize_broadcast_keeps_json2_boundary() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        for (json2_side, rewritten_expected) in
            [(Some("build"), false), (Some("probe"), false), (None, true)]
        {
            let plan = merge_scan_join_plan(json2_side);
            // The cost heuristic favors the build table (1 region of 1_000 bytes against 2
            // regions of 4_000 and 6_000 bytes), so only the JSON2 boundary can keep the plan.
            let (ctx, stats) = broadcast_ctx(query_engine);

            let materialized = query_engine
                .maybe_materialize_broadcast(plan.clone(), &ctx, Some(&stats))
                .await
                .unwrap();

            if rewritten_expected {
                assert_materialized_broadcast(&materialized);
            } else {
                assert!(
                    find_broadcast_join(&materialized).is_none(),
                    "the JSON2 side {json2_side:?} must drop the broadcast rewrite, got:\n{}",
                    materialized.display_indent()
                );
                assert_eq!(
                    plan, materialized,
                    "a JSON2 boundary must keep the plan as analyzed"
                );
                assert_eq!(
                    2,
                    materialized
                        .display_indent()
                        .to_string()
                        .matches("MergeScan [")
                        .count(),
                    "the two boundaries must stay, got:\n{}",
                    materialized.display_indent()
                );
            }
        }
    }

    /// The aggregate directly above the stage, or above the column projection the optimizer puts
    /// between them, splits into a partial state aggregate in the remote template and the merge
    /// aggregate on the frontend. The aggregate schema, the build child and the routing plan of
    /// the broadcast stage stay those of the stage without the split.
    #[tokio::test]
    async fn test_materialize_broadcast_absorbs_aggregate_above_the_stage() {
        common_telemetry::init_default_ut_logging();
        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        let (ctx, stats) = broadcast_ctx(query_engine);
        let plain = query_engine
            .maybe_materialize_broadcast(merge_scan_join_plan(None), &ctx, Some(&stats))
            .await
            .unwrap();
        let plain = find_broadcast_join(&plain).unwrap();
        for project in [false, true] {
            let plan = merge_scan_join_aggregate(project);
            let schema = plan.schema().clone();
            let materialized = query_engine
                .maybe_materialize_broadcast(plan, &ctx, Some(&stats))
                .await
                .unwrap();
            assert_eq!(
                &schema,
                materialized.schema(),
                "the split keeps the aggregate output schema"
            );
            let LogicalPlan::Aggregate(upper) = &materialized else {
                panic!(
                    "the frontend keeps the merge aggregate, got:\n{}",
                    materialized.display_indent()
                );
            };
            assert!(
                upper.aggr_expr[0].to_string().contains("__avg_merge("),
                "the frontend runs the merge aggregate, got: {}",
                upper.aggr_expr[0]
            );
            let broadcast = assert_materialized_broadcast(&materialized);
            assert_eq!(
                plain.build_input(),
                broadcast.build_input(),
                "the split keeps the build child of the stage"
            );
            assert_eq!(
                plain.probe_routing(),
                broadcast.probe_routing(),
                "the split keeps the routing plan of the stage"
            );
            let LogicalPlan::Aggregate(remote) = broadcast.remote_input() else {
                panic!(
                    "the remote template holds the partial state aggregate, got:\n{}",
                    broadcast.remote_input().display_indent()
                );
            };
            assert!(
                remote.aggr_expr[0].to_string().contains("__avg_state("),
                "the regions run the state aggregate, got: {}",
                remote.aggr_expr[0]
            );
            assert_eq!(
                if project { 2 } else { 4 },
                remote.input.schema().fields().len(),
                "the projection above the join moves into the regions, got:\n{}",
                remote.input.display_indent()
            );
            let mut scans = Vec::new();
            let _ = broadcast.remote_input().apply(|node| {
                if let LogicalPlan::TableScan(scan) = node {
                    scans.push(scan.table_name.to_string());
                }
                Ok(TreeNodeRecursion::Continue)
            });
            assert_eq!(
                vec!["probe".to_string()],
                scans,
                "only the probe scans in the remote template"
            );
        }
    }

    /// The real analyzer and optimizer path: the optimizer narrows the join output with a column
    /// projection below the aggregate, and the executed plan still carries the partial state
    /// aggregate in the regions and the merge aggregate on the frontend, with the output schema
    /// of the plan without the broadcast rewrite.
    #[tokio::test]
    async fn test_materialized_broadcast_plan_splits_the_aggregate() {
        common_telemetry::init_default_ut_logging();
        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        use datafusion::functions_aggregate::expr_fn::avg;

        let plan = LogicalPlanBuilder::from(dist_join_test_plan())
            .aggregate(vec![col("build.host")], vec![avg(col("probe.number"))])
            .unwrap()
            .build()
            .unwrap();
        let materialized = materialized_plan(query_engine, dist_join_query_ctx(true), &plan).await;
        let frontend = materialized_plan(query_engine, dist_join_query_ctx(false), &plan).await;
        assert_eq!(
            frontend.schema(),
            materialized.schema(),
            "the split keeps the output schema of the frontend aggregate"
        );
        assert!(
            find_broadcast_join(&frontend).is_none(),
            "the switch keeps the frontend join, got:\n{}",
            frontend.display_indent()
        );

        let LogicalPlan::Aggregate(upper) = &materialized else {
            panic!(
                "the frontend keeps the merge aggregate, got:\n{}",
                materialized.display_indent()
            );
        };
        assert!(
            upper.aggr_expr[0].to_string().contains("__avg_merge("),
            "the frontend runs the merge aggregate, got: {}",
            upper.aggr_expr[0]
        );
        let broadcast = assert_materialized_broadcast(&materialized);
        let LogicalPlan::Aggregate(remote) = broadcast.remote_input() else {
            panic!(
                "the remote template holds the partial state aggregate, got:\n{}",
                broadcast.remote_input().display_indent()
            );
        };
        assert!(
            remote.aggr_expr[0].to_string().contains("__avg_state("),
            "the regions run the state aggregate, got: {}",
            remote.aggr_expr[0]
        );
        assert_eq!(
            2,
            remote.input.schema().fields().len(),
            "the optimizer's column projection above the join moves into the regions, got:\n{}",
            remote.input.display_indent()
        );
    }

    /// Aggregate shapes the split cannot represent, expressions that are unsafe in the regions
    /// and a template the pinned Substrait codec cannot round-trip keep the aggregate on the
    /// frontend while the broadcast join is still materialized.
    #[tokio::test]
    async fn test_materialize_broadcast_rejects_unsupported_aggregate_pushdown() {
        common_telemetry::init_default_ut_logging();
        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        use datafusion::functions_aggregate::expr_fn::{
            approx_distinct, avg, corr, count, count_distinct, last_value, min, percentile_cont,
        };
        use datafusion_expr::expr::NullTreatment;
        use datafusion_expr::{Expr, GroupingSet};

        let aggregate = |group: Vec<Expr>, aggr: Vec<Expr>| {
            LogicalPlanBuilder::from(merge_scan_join_plan(None))
                .aggregate(group, aggr)
                .unwrap()
                .build()
                .unwrap()
        };
        let volatile = || {
            datafusion_expr::create_udf(
                "test_volatile_expr",
                vec![],
                ArrowDataType::Float64,
                Volatility::Volatile,
                Arc::new(|_| Ok(ColumnarValue::Scalar(ScalarValue::Float64(Some(0.5))))),
            )
            .call(vec![])
        };
        let mut ignore_nulls = avg(col("probe.number"));
        let Expr::AggregateFunction(func) = &mut ignore_nulls else {
            panic!("avg is an aggregate function");
        };
        func.params.null_treatment = Some(NullTreatment::IgnoreNulls);
        let similar_to = Expr::SimilarTo(datafusion_expr::Like {
            negated: false,
            expr: Box::new(col("probe.host")),
            pattern: Box::new(lit("p%")),
            escape_char: None,
            case_insensitive: false,
        });
        let timezone_timestamp =
            || ArrowDataType::Timestamp(arrow_schema::TimeUnit::Second, Some("+08:00".into()));
        let cast = |expr: Expr, data_type: ArrowDataType| {
            Expr::Cast(datafusion_expr::Cast::new(Box::new(expr), data_type))
        };
        let date_part_hour = |value: Expr| {
            datafusion_functions::datetime::date_part().call(vec![lit("hour"), value])
        };
        let unary_log = |value: Expr| datafusion_functions::math::log().call(vec![value]);
        let interval = ScalarValue::new_interval_mdn(0, 0, (1i64 << 32) * 1_000_000_000);
        let list = |v: ScalarValue| {
            lit(ScalarValue::List(ScalarValue::new_list_nullable(
                std::slice::from_ref(&v),
                &v.data_type(),
            )))
        };
        let grouped = |expr| aggregate(vec![col("build.host")], vec![expr]);
        let cases = [
            (
                "corr",
                grouped(corr(col("probe.number"), col("build.number"))),
            ),
            (
                "approx_distinct",
                grouped(approx_distinct(col("probe.number"))),
            ),
            (
                "percentile_cont",
                grouped(percentile_cont(
                    col("probe.number").sort(true, false),
                    lit(0.5f64),
                )),
            ),
            ("nested interval", grouped(count(list(interval)))),
            (
                "nested timestamp",
                grouped(count(list(ScalarValue::TimestampSecond(
                    Some(1),
                    Some("+08:00".into()),
                )))),
            ),
            (
                "renamed struct state",
                grouped(min(lit(ScalarValue::from(vec![(
                    "v",
                    ScalarValue::Int32(Some(0)),
                )])))),
            ),
            (
                "distinct",
                aggregate(
                    vec![col("build.host")],
                    vec![count_distinct(col("probe.number"))],
                ),
            ),
            (
                "grouping sets",
                aggregate(
                    vec![Expr::GroupingSet(GroupingSet::GroupingSets(vec![
                        vec![col("build.host")],
                        vec![col("probe.number")],
                    ]))],
                    vec![avg(col("probe.number"))],
                ),
            ),
            (
                "ignore nulls",
                aggregate(vec![col("build.host")], vec![ignore_nulls]),
            ),
            (
                "subquery",
                aggregate(vec![col("build.host")], vec![count(scalar_subquery_expr())]),
            ),
            (
                "computed order by",
                aggregate(
                    vec![col("build.host")],
                    vec![last_value(
                        col("probe.number"),
                        vec![(col("probe.number") + col("build.number")).sort(true, true)],
                    )],
                ),
            ),
            (
                "aliased order by",
                aggregate(
                    vec![col("build.host")],
                    vec![last_value(
                        col("probe.number"),
                        vec![col("probe.number").alias("ordered").sort(true, true)],
                    )],
                ),
            ),
            (
                "aliased sort column",
                LogicalPlanBuilder::from(merge_scan_test_join(
                    LogicalPlanBuilder::from(merge_scan_boundary("probe", PROBE_TABLE_ID, "probe"))
                        .project(vec![col("probe.number"), col("probe.host").alias("ord")])
                        .unwrap()
                        .build()
                        .unwrap(),
                    merge_scan_boundary("build", BUILD_TABLE_ID, "build"),
                    vec![(col("probe.number"), col("build.number"))],
                ))
                .aggregate(
                    vec![col("build.host")],
                    vec![last_value(
                        col("probe.number"),
                        vec![col("ord").sort(true, true)],
                    )],
                )
                .unwrap()
                .build()
                .unwrap(),
            ),
            (
                "volatile",
                aggregate(vec![col("build.host")], vec![avg(volatile())]),
            ),
            (
                "async udf",
                aggregate(
                    vec![col("build.host")],
                    vec![avg(test_async_udf().call(vec![lit(1i64)]))],
                ),
            ),
            (
                "unencodable",
                aggregate(vec![col("build.host")], vec![count(similar_to)]),
            ),
            (
                "unary log",
                aggregate(
                    vec![col("build.host")],
                    vec![avg(unary_log(col("probe.number")))],
                ),
            ),
        ];
        for (name, plan) in cases {
            let (ctx, stats) = broadcast_ctx(query_engine);
            let materialized = query_engine
                .maybe_materialize_broadcast(plan, &ctx, Some(&stats))
                .await
                .unwrap();
            let LogicalPlan::Aggregate(aggregate) = &materialized else {
                panic!(
                    "{name}: the aggregate stays above the broadcast stage, got:\n{}",
                    materialized.display_indent()
                );
            };
            let LogicalPlan::Extension(extension) = aggregate.input.as_ref() else {
                panic!(
                    "{name}: the broadcast stage stays under the aggregate, got:\n{}",
                    materialized.display_indent()
                );
            };
            let Some(broadcast) = extension
                .node
                .as_any()
                .downcast_ref::<MaterializeBroadcastJoin>()
            else {
                panic!(
                    "{name}: the join is still materialized, got:\n{}",
                    materialized.display_indent()
                );
            };
            assert!(
                !matches!(broadcast.remote_input(), LogicalPlan::Aggregate(_)),
                "{name}: the aggregate must stay on the frontend, got:\n{}",
                broadcast.remote_input().display_indent()
            );
        }

        // The pinned Substrait codec preserves zoned timestamp casts and literals, and a plain
        // column ordering keeps its nested state field names, so these aggregates still move
        // into the regions.
        for (name, plan, state) in [
            (
                "timezone nested cast",
                aggregate(
                    vec![col("build.host")],
                    vec![avg(date_part_hour(cast(
                        cast(
                            col("probe.number") + col("build.number"),
                            ArrowDataType::Int64,
                        ),
                        timezone_timestamp(),
                    )))],
                ),
                "__avg_state(",
            ),
            (
                "timezone try cast",
                aggregate(
                    vec![col("build.host")],
                    vec![avg(date_part_hour(Expr::TryCast(
                        datafusion_expr::TryCast::new(
                            Box::new(cast(col("probe.number"), ArrowDataType::Int64)),
                            timezone_timestamp(),
                        ),
                    )))],
                ),
                "__avg_state(",
            ),
            (
                "timezone literal",
                aggregate(
                    vec![col("build.host")],
                    vec![avg(date_part_hour(Expr::Literal(
                        ScalarValue::TimestampSecond(Some(8 * 3600), Some("+08:00".into())),
                        None,
                    )))],
                ),
                "__avg_state(",
            ),
            (
                "column order by",
                aggregate(
                    vec![col("build.host")],
                    vec![last_value(
                        col("probe.number"),
                        vec![col("probe.number").sort(true, true)],
                    )],
                ),
                "__last_value_state(",
            ),
        ] {
            let (ctx, stats) = broadcast_ctx(query_engine);
            let materialized = query_engine
                .maybe_materialize_broadcast(plan, &ctx, Some(&stats))
                .await
                .unwrap();
            let broadcast = assert_materialized_broadcast(&materialized);
            let LogicalPlan::Aggregate(remote) = broadcast.remote_input() else {
                panic!(
                    "{name}: the aggregate must move into the regions, got:\n{}",
                    broadcast.remote_input().display_indent()
                );
            };
            assert!(
                remote.aggr_expr[0].to_string().contains(state),
                "{name}: the regions run the state aggregate, got: {}",
                remote.aggr_expr[0]
            );
        }

        // The pinned Substrait producer narrows the seconds of an `IntervalMonthDayNano` literal
        // with `as i32` while the consumer reads them back as `i64`, so only literals whose
        // `nanoseconds / 1_000_000_000` fits `i32` may move into the regions.
        let projected_aggregate = |interval: ScalarValue| {
            let input = LogicalPlanBuilder::from(merge_scan_join_plan(None))
                .project(vec![
                    col("probe.number"),
                    col("build.host"),
                    lit(interval).alias("i"),
                ])
                .unwrap()
                .build()
                .unwrap();
            LogicalPlanBuilder::from(input)
                .aggregate(vec![col("build.host")], vec![avg(col("probe.number"))])
                .unwrap()
                .build()
                .unwrap()
        };
        for (name, seconds, accepted) in [
            ("i32::MAX seconds", i32::MAX as i64, true),
            ("i32::MAX + 1 seconds", i32::MAX as i64 + 1, false),
            ("i32::MIN seconds", i32::MIN as i64, true),
            ("i32::MIN - 1 seconds", i32::MIN as i64 - 1, false),
            ("2^32 seconds", 1i64 << 32, false),
        ] {
            let interval = ScalarValue::new_interval_mdn(0, 0, seconds * 1_000_000_000);
            for (shape, plan) in [
                (
                    "aggregate",
                    aggregate(vec![col("build.host")], vec![count(lit(interval.clone()))]),
                ),
                ("projection", projected_aggregate(interval)),
            ] {
                let (ctx, stats) = broadcast_ctx(query_engine);
                let materialized = query_engine
                    .maybe_materialize_broadcast(plan, &ctx, Some(&stats))
                    .await
                    .unwrap();
                let LogicalPlan::Aggregate(aggregate) = &materialized else {
                    panic!(
                        "{name} ({shape}): the aggregate stays above the broadcast stage, got:\n{}",
                        materialized.display_indent()
                    );
                };
                let extension = if shape == "projection" && !accepted {
                    let LogicalPlan::Projection(projection) = aggregate.input.as_ref() else {
                        panic!(
                            "{name} ({shape}): the rejected projection must stay above the broadcast stage, got:\n{}",
                            materialized.display_indent()
                        );
                    };
                    let LogicalPlan::Extension(extension) = projection.input.as_ref() else {
                        panic!(
                            "{name} ({shape}): the broadcast stage stays under the projection, got:\n{}",
                            materialized.display_indent()
                        );
                    };
                    extension
                } else {
                    let LogicalPlan::Extension(extension) = aggregate.input.as_ref() else {
                        panic!(
                            "{name} ({shape}): the broadcast stage stays under the aggregate, got:\n{}",
                            materialized.display_indent()
                        );
                    };
                    extension
                };
                let Some(broadcast) = extension
                    .node
                    .as_any()
                    .downcast_ref::<MaterializeBroadcastJoin>()
                else {
                    panic!(
                        "{name} ({shape}): the join is still materialized, got:\n{}",
                        materialized.display_indent()
                    );
                };
                if accepted {
                    let LogicalPlan::Aggregate(remote) = broadcast.remote_input() else {
                        panic!(
                            "{name} ({shape}): the interval literal must allow the aggregate pushdown, got:\n{}",
                            broadcast.remote_input().display_indent()
                        );
                    };
                    let (merge, state) = if shape == "aggregate" {
                        ("__count_merge(", "__count_state(")
                    } else {
                        ("__avg_merge(", "__avg_state(")
                    };
                    assert!(
                        aggregate.aggr_expr[0].to_string().contains(merge),
                        "{name} ({shape}): the frontend runs the merge aggregate, got: {}",
                        aggregate.aggr_expr[0]
                    );
                    assert!(
                        remote.aggr_expr[0].to_string().contains(state),
                        "{name} ({shape}): the regions run the state aggregate, got: {}",
                        remote.aggr_expr[0]
                    );
                    if shape == "projection" {
                        assert!(
                            matches!(remote.input.as_ref(), LogicalPlan::Projection(_)),
                            "{name} ({shape}): the projection moves into the regions, got:\n{}",
                            remote.input.display_indent()
                        );
                    }
                } else {
                    assert!(
                        !matches!(broadcast.remote_input(), LogicalPlan::Aggregate(_)),
                        "{name} ({shape}): the aggregate must stay on the frontend, got:\n{}",
                        broadcast.remote_input().display_indent()
                    );
                }
            }
        }

        // The projection the optimizer puts between the aggregate and the join only moves into
        // the regions when it is deterministic.
        let projected_input = LogicalPlanBuilder::from(merge_scan_join_plan(None))
            .project(vec![
                col("probe.number"),
                col("build.host"),
                volatile().alias("v"),
            ])
            .unwrap()
            .build()
            .unwrap();
        let projected = LogicalPlanBuilder::from(projected_input)
            .aggregate(
                vec![col("build.host")],
                vec![avg(col("probe.number")), avg(col("v"))],
            )
            .unwrap()
            .build()
            .unwrap();
        let (ctx, stats) = broadcast_ctx(query_engine);
        let materialized = query_engine
            .maybe_materialize_broadcast(projected, &ctx, Some(&stats))
            .await
            .unwrap();
        let LogicalPlan::Aggregate(aggregate) = &materialized else {
            panic!(
                "the unsafe projection keeps the aggregate on the frontend, got:\n{}",
                materialized.display_indent()
            );
        };
        let LogicalPlan::Projection(projection) = aggregate.input.as_ref() else {
            panic!(
                "the unsafe projection stays above the broadcast stage, got:\n{}",
                materialized.display_indent()
            );
        };
        let LogicalPlan::Extension(extension) = projection.input.as_ref() else {
            panic!(
                "the broadcast stage stays under the projection, got:\n{}",
                materialized.display_indent()
            );
        };
        let Some(broadcast) = extension
            .node
            .as_any()
            .downcast_ref::<MaterializeBroadcastJoin>()
        else {
            panic!(
                "the join is still materialized, got:\n{}",
                materialized.display_indent()
            );
        };
        assert!(
            !matches!(broadcast.remote_input(), LogicalPlan::Aggregate(_)),
            "the unsafe projection must keep the aggregate on the frontend, got:\n{}",
            broadcast.remote_input().display_indent()
        );
    }

    /// Only a plan that materializes a broadcast build side has something to fall back from.
    #[test]
    fn test_only_a_plan_with_the_stage_can_fall_back() {
        let arrow_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "n",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let batches = vec![common_recordbatch::DfRecordBatch::new_empty(
            arrow_schema.clone(),
        )];
        let memory_exec = || -> Arc<dyn ExecutionPlan> {
            Arc::new(
                TestMemoryExec::try_new(std::slice::from_ref(&batches), arrow_schema.clone(), None)
                    .unwrap(),
            )
        };

        let materialized: Arc<dyn ExecutionPlan> = Arc::new(MaterializeExec::new(memory_exec()));
        assert!(MaterializeExec::is_in_plan(&materialized));

        assert!(
            !MaterializeExec::is_in_plan(&memory_exec()),
            "a plan without the stage has nothing to fall back from"
        );
    }

    /// The async UDF a merge stage ships to the regions is invisible to the physical plan, so the
    /// decision to replay the query reads it from the logical plan.
    #[tokio::test]
    async fn test_async_udf_below_a_merge_scan_disables_the_fallback() {
        let project = |exprs: Vec<datafusion_expr::Expr>| {
            MergeScanLogicalPlan::new(
                LogicalPlanBuilder::from(dist_join_test_scan("build", BUILD_TABLE_ID, "build"))
                    .project(exprs)
                    .unwrap()
                    .build()
                    .unwrap(),
                false,
            )
            .into_logical_plan()
        };
        let udf = test_async_udf().call(vec![col("build.number")]);
        let arrow_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "n",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let batches = vec![common_recordbatch::DfRecordBatch::new_empty(
            arrow_schema.clone(),
        )];
        // The physical plan of the stage exposes only the local build side of the merge stage.
        let physical: Arc<dyn ExecutionPlan> = Arc::new(MaterializeExec::new(Arc::new(
            TestMemoryExec::try_new(std::slice::from_ref(&batches), arrow_schema, None).unwrap(),
        )));
        let query_ctx = dist_join_query_ctx(true);

        assert!(
            !can_replay_without_broadcast(
                &query_ctx,
                &physical,
                &project(vec![col("build.number"), udf])
            )
            .unwrap(),
            "the async UDF pushed into the regions of the build side must not be replayed"
        );
        assert!(
            can_replay_without_broadcast(
                &query_ctx,
                &physical,
                &project(vec![col("build.number")])
            )
            .unwrap(),
            "a plan without an async UDF may be replayed"
        );
    }

    /// An async scalar UDF whose call has a side effect, in the shape the `#[admin_fn]` functions
    /// are registered with.
    #[derive(PartialEq, Eq, Hash)]
    struct TestAsyncUdf {
        signature: Signature,
    }

    impl std::fmt::Debug for TestAsyncUdf {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("TestAsyncUdf")
                .field("signature", &self.signature)
                .finish()
        }
    }

    impl ScalarUDFImpl for TestAsyncUdf {
        fn name(&self) -> &str {
            "test_async_udf"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(
            &self,
            _arg_types: &[arrow_schema::DataType],
        ) -> datafusion_common::Result<arrow_schema::DataType> {
            Ok(arrow_schema::DataType::UInt64)
        }

        fn invoke_with_args(
            &self,
            _args: ScalarFunctionArgs,
        ) -> datafusion_common::Result<ColumnarValue> {
            unimplemented!("the test only plans the async UDF")
        }
    }

    #[async_trait]
    impl AsyncScalarUDFImpl for TestAsyncUdf {
        async fn invoke_async_with_args(
            &self,
            _args: ScalarFunctionArgs,
        ) -> datafusion_common::Result<ColumnarValue> {
            unimplemented!("the test only plans the async UDF")
        }
    }

    async fn create_numbers_test_engine() -> QueryEngineRef {
        let catalog_list = catalog::memory::MemoryCatalogManager::with_default_setup();
        catalog_list
            .register_table_sync(RegisterTableRequest {
                catalog: DEFAULT_CATALOG_NAME.to_string(),
                schema: DEFAULT_SCHEMA_NAME.to_string(),
                table_name: NUMBERS_TABLE_NAME.to_string(),
                table_id: NUMBERS_TABLE_ID,
                table: NumbersTable::table(NUMBERS_TABLE_ID),
            })
            .unwrap();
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

    #[tokio::test]
    async fn test_explain_analyze_verbose_format_json_and_invalid_format_rejection() {
        let engine = create_numbers_test_engine().await;
        let query_ctx = QueryContext::arc();

        // 1. EXPLAIN ANALYZE VERBOSE FORMAT JSON succeeds and emits estimated_rows after elapsed_compute
        let stmt = QueryLanguageParser::parse_sql(
            "EXPLAIN ANALYZE VERBOSE FORMAT JSON SELECT number FROM numbers LIMIT 5",
            &query_ctx,
        )
        .unwrap();
        let stmt_ctx = Arc::new(query_ctx.query_option_snapshot().unwrap());
        let plan = engine
            .planner()
            .plan(&stmt, stmt_ctx.clone())
            .await
            .unwrap();
        let output = engine.execute(plan, stmt_ctx).await.unwrap();
        let common_query::OutputData::Stream(stream) = output.data else {
            panic!("expected stream output");
        };
        let batches = util::collect(stream).await.unwrap();
        assert_eq!(batches.len(), 1);
        let plan_col = batches[0]
            .column_by_name("plan")
            .unwrap()
            .as_any()
            .downcast_ref::<datatypes::arrow::array::StringArray>()
            .unwrap();
        let stage_0_json = plan_col.value(0);
        assert!(
            stage_0_json.contains(r#""estimated_rows":{"rows":5,"precision":"exact"}"#)
                || stage_0_json.contains(r#""estimated_rows":{"rows":5,"precision":"inexact"}"#),
            "expected limit estimated_rows in verbose JSON: {stage_0_json}"
        );
        let parsed: serde_json::Value = serde_json::from_str(stage_0_json).unwrap();
        assert!(parsed.get("estimated_rows").is_some());

        // 2. Illegal EXPLAIN ANALYZE format is rejected at planning time
        let bad_analyze = QueryLanguageParser::parse_sql(
            "EXPLAIN ANALYZE FORMAT GRAPHVIZ SELECT number FROM numbers",
            &query_ctx,
        )
        .unwrap();
        let err = engine
            .planner()
            .plan(
                &bad_analyze,
                Arc::new(query_ctx.query_option_snapshot().unwrap()),
            )
            .await
            .unwrap_err();
        assert!(
            common_error::ext::ErrorExt::output_msg(&err).contains("expected TEXT or JSON"),
            "unexpected error: {err:?}"
        );

        // 3. Static EXPLAIN VERBOSE with FORMAT remains rejected
        let bad_static = QueryLanguageParser::parse_sql(
            "EXPLAIN VERBOSE FORMAT JSON SELECT number FROM numbers",
            &query_ctx,
        )
        .unwrap();
        let err = engine
            .planner()
            .plan(
                &bad_static,
                Arc::new(query_ctx.query_option_snapshot().unwrap()),
            )
            .await
            .unwrap_err();
        assert!(
            common_error::ext::ErrorExt::output_msg(&err)
                .contains("EXPLAIN VERBOSE with FORMAT is not supported"),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn test_nested_explain_analyze_rejected_without_clobbering_explain_format() {
        let engine = create_numbers_test_engine().await;
        for sql in [
            "EXPLAIN ANALYZE VERBOSE EXPLAIN ANALYZE FORMAT TEXT SELECT number FROM numbers",
            "EXPLAIN EXPLAIN ANALYZE FORMAT TEXT SELECT number FROM numbers",
            "EXPLAIN ANALYZE EXPLAIN SELECT number FROM numbers",
        ] {
            let query_ctx = QueryContext::arc();
            query_ctx.set_explain_format("JSON".to_string());
            let stmt = QueryLanguageParser::parse_sql(sql, &query_ctx).unwrap();
            let err = engine
                .planner()
                .plan(&stmt, query_ctx.clone())
                .await
                .unwrap_err();
            assert!(
                common_error::ext::ErrorExt::output_msg(&err)
                    .contains("Nested EXPLAINs are not supported"),
                "sql={sql}, unexpected error: {err:?}"
            );
            assert_eq!(
                query_ctx.explain_format().as_deref(),
                Some("JSON"),
                "sql={sql} must not overwrite outer explain_format"
            );
        }
    }

    #[tokio::test]
    async fn test_estimated_rows_snapshot_runs_only_for_explain_analyze() {
        use common_recordbatch::DfRecordBatch;
        use common_recordbatch::adapter::EstimatedRows;
        use datafusion::physical_plan::limit::GlobalLimitExec;

        use crate::test_util::MockInputExec;

        let engine = create_numbers_test_engine().await;
        let df_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let batch = DfRecordBatch::try_from_iter([(
            "number",
            Arc::new(UInt64Array::from_iter_values(0..5)) as ArrayRef,
        )])
        .unwrap();
        let schema = batch.schema();
        let input = Arc::new(MockInputExec::new(vec![vec![batch]], schema));
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(GlobalLimitExec::new(input.clone(), 0, Some(5)));

        let ctx = df_engine.engine_context(QueryContext::arc()).unwrap();
        let stream = df_engine.execute_stream(&ctx, &plan).unwrap();
        let rows = util::collect(stream).await.unwrap();
        assert_eq!(rows[0].num_rows(), 5);
        assert_eq!(input.statistics_calls(), 0);

        for verbose in [false, true] {
            let query_ctx = QueryContextBuilder::default()
                .explain_options(Some(api::v1::ExplainOptions { verbose }))
                .build();
            let ctx = df_engine.engine_context(Arc::new(query_ctx)).unwrap();

            // Stage 0 owns its snapshot. The stream adapter must not take another one.
            let analyze: Arc<dyn ExecutionPlan> = Arc::new(DistAnalyzeExec::new(
                plan.clone(),
                verbose,
                AnalyzeFormat::JSON,
            ));
            let before = input.statistics_calls();
            let stream = df_engine.execute_stream(&ctx, &analyze).unwrap();
            assert_eq!(input.statistics_calls(), before + 1);
            util::collect(stream).await.unwrap();
            assert_eq!(input.statistics_calls(), before + 1);

            // On Stage 1 a consumer can stop immediately after the first batch.
            let before = input.statistics_calls();
            let mut stream = df_engine.execute_stream(&ctx, &plan).unwrap();
            assert_eq!(input.statistics_calls(), before + 1);
            let expected = Some(EstimatedRows::Inexact(5));
            assert_eq!(
                stream.metrics().unwrap().plan_metrics[0].estimated_rows,
                expected
            );
            assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 5);
            let partial = stream.metrics().unwrap();
            assert_eq!(partial.plan_metrics[0].estimated_rows, expected);
            assert_eq!(input.statistics_calls(), before + 1);
            assert!(stream.next().await.is_none());
            let terminal = stream.metrics().unwrap();
            assert_eq!(terminal.plan_metrics[0].estimated_rows, expected);
            assert_eq!(input.statistics_calls(), before + 1);
        }
    }
}
