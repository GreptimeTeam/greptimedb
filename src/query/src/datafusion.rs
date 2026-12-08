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
use catalog::kvbackend::KvBackendCatalogManager;
use common_base::Plugins;
use common_catalog::consts::is_readonly_table;
use common_error::ext::BoxedError;
use common_function::function::FunctionContext;
use common_function::function_factory::ScalarFunctionFactory;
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
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::analyze::AnalyzeExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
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
use table::TableRef;
use table::requests::{DeleteRequest, InsertRequest};
use table::table::scan::{REGION_SCAN_EXEC_NAME, RegionScanExec, SeriesScanExec};
use tracing::Span;

use crate::analyze::DistAnalyzeExec;
pub use crate::datafusion::planner::DfContextProviderAdapter;
use crate::dist_plan::{
    BroadcastMaterializeError, DistJoinStats, MaterializeExec, MergeScanLogicalPlan,
    RemoteDynFilterReceiverInjectorRef, aggregate_region_stats, candidate_joins,
    expected_region_ids,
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
use crate::options::{FLOW_MAX_MEMORY_BYTES, ScheduledTimeExtension};
use crate::physical_wrapper::PhysicalPlanWrapperRef;
use crate::planner::{DfLogicalPlanner, LogicalPlanner};
use crate::query_engine::bounded_memory_pool;
use crate::query_engine::{DescribeResult, QueryEngineContext, QueryEngineState};
use crate::region_query::RegionReadLimiter;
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

/// Whether the output stream of `physical_plan` falls back to the original plan when its broadcast
/// materialization fails.
///
/// The broadcast join rewrite replaces a join of two distributed inputs with a merge stage whose
/// local child reads the build side on the frontend, so only a plan with that stage can fail on the
/// materialization. `allow_broadcast_fallback` is `false` for a statement that consumes the stream
/// itself, as the retry replays the query from its start.
fn needs_broadcast_fallback(
    physical_plan: &Arc<dyn ExecutionPlan>,
    allow_broadcast_fallback: bool,
) -> bool {
    allow_broadcast_fallback && MaterializeExec::is_in_plan(physical_plan)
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

    /// Crate-visible view of the per-query engine context, for tests that
    /// assert configuration propagation through the real query path.
    #[cfg(test)]
    pub(crate) fn engine_context_for_tests(
        &self,
        query_ctx: QueryContextRef,
    ) -> QueryEngineContext {
        self.engine_context(query_ctx).unwrap()
    }

    /// Rewrites a join of two distributed inputs into a materialized broadcast join when the
    /// statistics of the query favor a broadcast build side.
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
    async fn maybe_materialize_volatile_broadcast(
        &self,
        analyzed_plan: &LogicalPlan,
        ctx: &QueryEngineContext,
    ) -> Result<LogicalPlan> {
        use crate::dist_plan::{
            DistJoinStats, MAX_BROADCAST_BUILD_BYTES, MaterializeBroadcastJoin,
            MaterializeLogicalPlan, MaterializedInput, MergeScanLogicalPlan, restore_join_schema,
            side_base_table_id,
        };
        use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRewriter};
        use datafusion_expr::{Join, JoinType, LogicalPlan as DfLogicalPlan};

        // The query level fallback of a failed broadcast materialization replans with the switch
        // set, so its second plan is the frontend join instead of the same broadcast.
        if ctx.query_ctx().disable_broadcast_materialize() {
            return Ok(analyzed_plan.clone());
        }

        /// A join side whose `MergeScan` boundary is only wrapped by shells.
        ///
        /// The same side of the join at the two boundaries of the rewrite: the region fragment
        /// (the shells over the merge scan's remote input, which the remote join template keeps)
        /// and the frontend plan (the shells over the merge scan node itself, which the local
        /// materialization evaluates).
        struct MergeScanSide {
            /// The shells over the remote input, i.e. what the regions run.
            fragment: LogicalPlan,
            /// The shells over the merge scan, i.e. what the frontend evaluates.
            local: LogicalPlan,
            /// The merge scan at the bottom of the chain.
            merge_scan: MergeScanLogicalPlan,
        }

        /// Strips the shells of a join side down to its `MergeScan` boundary.
        ///
        /// It passes through the same unary nodes as [`side_base_table_id`] passes through to
        /// reach the base table: `Projection`, `Filter` and `SubqueryAlias`. `side_base_table_id`
        /// additionally passes the `TableScan` of the base table itself, which is the bottom of
        /// its walk instead of the `MergeScan` of this one. Every node of the chain is replayed
        /// over both boundaries of [`MergeScanSide`], so a shell always stays on the side of the
        /// join it was on: a `Filter` predicate keeps filtering the rows it filtered before.
        fn strip_merge_scan(plan: &LogicalPlan) -> Option<MergeScanSide> {
            let (input, exprs) = match plan {
                DfLogicalPlan::Extension(extension) => {
                    let merge_scan = extension
                        .node
                        .as_any()
                        .downcast_ref::<MergeScanLogicalPlan>()?;
                    return Some(MergeScanSide {
                        fragment: merge_scan.input().clone(),
                        local: plan.clone(),
                        merge_scan: merge_scan.clone(),
                    });
                }
                DfLogicalPlan::Projection(projection) => {
                    (&projection.input, projection.expr.clone())
                }
                DfLogicalPlan::Filter(filter) => (&filter.input, vec![filter.predicate.clone()]),
                DfLogicalPlan::SubqueryAlias(alias) => (&alias.input, vec![]),
                _ => return None,
            };

            let mut inner = strip_merge_scan(input)?;
            inner.fragment = plan
                .with_new_exprs(exprs.clone(), vec![inner.fragment])
                .ok()?;
            inner.local = plan.with_new_exprs(exprs, vec![inner.local]).ok()?;
            Some(inner)
        }

        /// A `LIMIT 0` above the join makes the query empty; the optimized plan never
        /// evaluates the small side, so materializing it eagerly would surface errors
        /// (e.g. a cast) that the baseline never raises.
        fn contains_zero_limit(plan: &LogicalPlan) -> bool {
            if let DfLogicalPlan::Limit(limit) = plan
                && let Some(fetch) = limit.fetch.as_deref()
                && matches!(
                    fetch,
                    datafusion_expr::Expr::Literal(
                        datafusion_common::ScalarValue::Int64(Some(0)),
                        _
                    ) | datafusion_expr::Expr::Literal(
                        datafusion_common::ScalarValue::UInt64(Some(0)),
                        _
                    )
                )
            {
                return true;
            }
            plan.inputs().iter().any(|input| contains_zero_limit(input))
        }

        /// The candidate join and the sides of its two distributed inputs, left first.
        fn find_materializable_small(
            plan: &LogicalPlan,
        ) -> Option<(Join, MergeScanSide, MergeScanSide)> {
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
                && !join.on.is_empty()
                && let Some(left) = strip_merge_scan(&join.left)
                && let Some(right) = strip_merge_scan(&join.right)
                && !left.merge_scan.is_placeholder()
                && !right.merge_scan.is_placeholder()
            {
                return Some((join.clone(), left, right));
            }
            for input in plan.inputs() {
                if let Some(found) = find_materializable_small(input) {
                    return Some(found);
                }
            }
            None
        }

        if !ctx
            .query_ctx()
            .configuration_parameter()
            .experimental_dist_join()
        {
            return Ok(analyzed_plan.clone());
        }
        if contains_zero_limit(analyzed_plan) {
            return Ok(analyzed_plan.clone());
        }
        let Some((original_join, left, right)) = find_materializable_small(analyzed_plan) else {
            return Ok(analyzed_plan.clone());
        };
        // The materialized payload is encoded from the remote plan, and Substrait/Arrow IPC can
        // drop the JSON2 extension type that `JsonSchemaConcretizeRule` put on a boundary schema.
        // A JSON2 column on either side therefore keeps the join on the frontend.
        if has_json2_boundary_schema(left.merge_scan.schema())
            || has_json2_boundary_schema(right.merge_scan.schema())
        {
            return Ok(analyzed_plan.clone());
        }
        // Apply the same cost heuristic as the materialized broadcast rewrite, trying both
        // orientations:
        // the join inputs may be swapped by earlier passes, so the small side is whichever
        // side the heuristic actually favors as the broadcast build.
        let Some(stats) = ctx
            .state()
            .config()
            .options()
            .extensions
            .get::<DistJoinStats>()
        else {
            return Ok(analyzed_plan.clone());
        };
        let (Some(left_table), Some(right_table)) = (
            side_base_table_id(left.merge_scan.input()),
            side_base_table_id(right.merge_scan.input()),
        ) else {
            return Ok(analyzed_plan.clone());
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
            // Neither orientation favors a broadcast, or both do (degenerate equal stats):
            // keep the plan unchanged.
            return Ok(analyzed_plan.clone());
        }
        // The build side is materialized in the frontend's memory, so a build table above the
        // planning bound keeps the frontend join. This is the only size decision of the
        // rewrite: the materialization has no run-time limit, i.e. the amount of data the build
        // side turns out to hold never fails the query.
        let build_table = if materialize_right {
            right_table
        } else {
            left_table
        };
        let Some(build_stats) = stats.tables.get(&build_table) else {
            // The heuristic above already requires the build table, but without its statistics
            // there is nothing to bound the broadcast with: keep the plan unchanged.
            return Ok(analyzed_plan.clone());
        };
        if build_stats.total_bytes > MAX_BROADCAST_BUILD_BYTES {
            return Ok(analyzed_plan.clone());
        }
        // From here on `probe`/`build` mean the sides of the broadcast: swap them when the
        // heuristic favors the original left side as the build.
        let (probe, build) = if materialize_left {
            (right, left)
        } else {
            (left, right)
        };
        // The build side is evaluated once, on the frontend: `Materialize` is the local
        // child of the broadcast merge stage, and the remote join reads its batches from
        // a data slot that starts empty. The physical layer binds the data into the slot.
        // The child is the build side as analyzed, down to its `MergeScan`: the shells above
        // the merge scan belong to the materialized rows, and its own input is a distributed
        // table scan that only the merge stage can read.
        let build_plan = build.local;
        let broadcast_slot = MaterializedInput::new(build_plan.schema().clone(), Vec::new());
        let build_materialize = MaterializeLogicalPlan::new(build_plan).into_logical_plan();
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
            return Ok(analyzed_plan.clone());
        };
        // The regions run `remote_input`; its only table scan is the probe fragment, so the
        // merge stage is routed to the probe regions. The frontend runs
        // `Materialize(build)` and binds the batches into the data slot of `remote_input`.
        let mut outer = MaterializeBroadcastJoin::new(remote_input, build_materialize);
        if let Some(id) = probe.merge_scan.remote_dyn_filter_producer_id() {
            outer = outer.with_remote_dyn_filter_producer_id(id);
        }

        struct Replace {
            original: Join,
            replacement: LogicalPlan,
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
                Ok(Transformed::no(plan))
            }
        }
        Ok(analyzed_plan
            .clone()
            .rewrite(&mut Replace {
                original: original_join,
                replacement: outer.into_logical_plan(),
            })?
            .data)
    }

    /// Statistics of the candidate tables of `logical_plan`, or `None` when the materialized
    /// broadcast join rewrite has to keep the existing plan.
    ///
    /// Gated by the session opt-in and the registered distributed rules.
    ///
    /// The candidate tables are resolved to their physical routes before the statistics of the
    /// query are fetched: the route must still describe the table the plan captured and at least
    /// one candidate pair must have usable routes, otherwise this is `None` without any
    /// `region_stats` call. The region sizes of the resolved tables then come from one
    /// `region_stats` call of the information extension, so the result belongs to this query only
    /// and never reaches the shared engine state. The rewrite is an optimization, so a table
    /// whose statistics are unusable (missing, duplicate, zero-sized or overflowing) is left out
    /// instead of failing the query.
    async fn dist_join_stats(
        &self,
        ctx: &QueryEngineContext,
        logical_plan: &LogicalPlan,
    ) -> Option<DistJoinStats> {
        if !ctx
            .query_ctx()
            .configuration_parameter()
            .experimental_dist_join()
        {
            return None;
        }

        let candidates = candidate_joins(logical_plan);
        if candidates.is_empty() {
            return None;
        }

        let catalog_manager = self
            .state
            .catalog_manager()
            .as_any()
            .downcast_ref::<KvBackendCatalogManager>()?;
        let partition_manager = catalog_manager.partition_manager();

        // Resolve the routes before fetching the statistics: a table whose route does not
        // describe the id the plan captured is not priced, and without one candidate pair whose
        // two sides both have usable routes the statistics cannot decide the rewrite.
        let mut routes = BTreeMap::new();
        for table_id in candidates
            .iter()
            .flat_map(|candidate| [candidate.probe, candidate.build])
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
            if physical_table_id != table_id {
                continue;
            }
            let Some(regions) = expected_region_ids(physical_table_id, &route.region_routes) else {
                continue;
            };

            routes.insert(table_id, regions);
        }
        let has_usable_pair = candidates.iter().any(|candidate| {
            routes.contains_key(&candidate.probe) && routes.contains_key(&candidate.build)
        });
        if !has_usable_pair {
            return None;
        }

        let reports = match catalog_manager.information_extension().region_stats().await {
            Ok(reports) => reports,
            Err(err) => {
                common_telemetry::debug!(
                    err = %err,
                    "Failed to fetch the region statistics of the materialized broadcast join, keeping the existing plan"
                );
                return None;
            }
        };

        let mut stats = DistJoinStats {
            ..Default::default()
        };
        for (table_id, regions) in routes {
            let Some(table_stats) = aggregate_region_stats(&regions, &reports) else {
                continue;
            };

            stats.tables.insert(table_id, table_stats);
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
    /// `allow_broadcast_fallback` retries the query once with the original plan when the broadcast
    /// materialization fails before it yields a batch: a client of a statement that way reads the
    /// frontend join instead of a resource error. A statement that consumes the stream itself
    /// (`INSERT`, `DELETE`: see [`Self::exec_dml_statement`]) must pass `false`, since nothing of it
    /// can be replayed after it reported affected rows.
    #[tracing::instrument(skip_all)]
    async fn exec_query_plan(
        &self,
        plan: LogicalPlan,
        query_ctx: QueryContextRef,
        allow_broadcast_fallback: bool,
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
            if needs_broadcast_fallback(&physical_plan, allow_broadcast_fallback) {
                Box::pin(BroadcastFallbackStream::new(
                    stream,
                    BroadcastFallback {
                        engine: self.clone(),
                        plan,
                        query_ctx,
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
            // The statement consumes the stream itself and reports affected rows afterwards, so a
            // failed broadcast materialization cannot be replayed here: no query level fallback.
            .exec_query_plan((*dml.input).clone(), query_ctx.clone(), false)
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

        // The broadcast join rewrite reads its statistics from a query-local config extension.
        // A plain `EXPLAIN` returns below, before the rewrite, so the statistics only shape the
        // execution path.
        if let Some(stats) = self.dist_join_stats(ctx, logical_plan).await {
            ctx.state_mut()
                .config_mut()
                .options_mut()
                .extensions
                .insert(stats);
        }

        let state = ctx.state();

        // Plain `EXPLAIN` is planned by DataFusion from the logical plan as it is, so it
        // shows the distributed plan without the broadcast materialization.
        if let DfLogicalPlan::Explain(_) = logical_plan {
            return state
                .create_physical_plan(logical_plan)
                .await
                .map_err(Into::into);
        }

        // analyze first
        let analyzed_plan = state.analyzer().execute_and_check(
            logical_plan.clone(),
            state.config_options(),
            |_, _| {},
        )?;
        let analyzed_plan = self
            .maybe_materialize_volatile_broadcast(&analyzed_plan, ctx)
            .await?;

        expr_depth::validate_plan(&analyzed_plan)?;
        logger.after_analyze = Some(analyzed_plan.clone());

        common_telemetry::debug!("Create physical plan, analyzed plan: {analyzed_plan}");

        // skip optimize for MergeScan
        let optimized_plan = if let DfLogicalPlan::Extension(ext) = &analyzed_plan
            && ext.node.name() == MergeScanLogicalPlan::name()
        {
            analyzed_plan.clone()
        } else {
            state
                .optimizer()
                .optimize(analyzed_plan, state, |_, _| {})?
        };

        expr_depth::validate_plan(&optimized_plan)?;
        common_telemetry::debug!("Create physical plan, optimized plan: {optimized_plan}");
        logger.after_optimize = Some(optimized_plan.clone());

        let physical_plan = state
            .query_planner()
            .create_physical_plan(&optimized_plan, state)
            .await?;

        logger.phy_plan = Some(physical_plan.clone());
        drop(logger);
        Ok(physical_plan)
    }

    #[tracing::instrument(skip_all)]
    fn optimize_physical_plan(
        &self,
        ctx: &mut QueryEngineContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let _timer = metrics::OPTIMIZE_PHYSICAL_ELAPSED.start_timer();

        // TODO(ruihang): `self.create_physical_plan()` already optimize the plan, check
        // if we need to optimize it again here.
        // let state = ctx.state();
        // let config = state.config_options();

        // skip optimize AnalyzeExec plan
        let optimized_plan = if let Some(analyze_plan) = plan.downcast_ref::<AnalyzeExec>() {
            let format = if let Some(format) = ctx.query_ctx().explain_format()
                && format.to_lowercase() == "json"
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
            // let mut new_plan = analyze_plan.input().clone();
            // for optimizer in state.physical_optimizers() {
            //     new_plan = optimizer
            //         .optimize(new_plan, config)
            //         .context(DataFusionSnafu)?;
            // }
            // Arc::new(DistAnalyzeExec::new(new_plan))
        } else {
            plan
            // let mut new_plan = plan;
            // for optimizer in state.physical_optimizers() {
            //     new_plan = optimizer
            //         .optimize(new_plan, config)
            //         .context(DataFusionSnafu)?;
            // }
            // new_plan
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

/// The replanning of a query whose broadcast materialization failed, with the switch that turns
/// the rewrite off: the second plan is the frontend join of the default planner.
struct BroadcastFallback {
    engine: DatafusionQueryEngine,
    plan: LogicalPlan,
    query_ctx: QueryContextRef,
}

impl BroadcastFallback {
    /// Plans and starts `plan` again without the broadcast materialization.
    fn replan(&self) -> BoxFuture<'static, Result<SendableRecordBatchStream>> {
        let engine = self.engine.clone();
        let plan = self.plan.clone();
        let mut query_ctx = (*self.query_ctx).clone();
        query_ctx.set_disable_broadcast_materialize();
        async move {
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
            FallbackStream::Streaming(stream) => stream.name(),
            _ => "BroadcastFallbackStream",
        }
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn output_ordering(&self) -> Option<&[OrderOption]> {
        match &self.current {
            FallbackStream::Streaming(stream) => stream.output_ordering(),
            _ => None,
        }
    }

    fn metrics(&self) -> Option<RecordBatchMetrics> {
        match &self.current {
            FallbackStream::Streaming(stream) => stream.metrics(),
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
                            this.policy.yielded += 1;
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
                        Poll::Ready(None) => return Poll::Ready(None),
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
            _ => self.exec_query_plan(plan, query_ctx, true).await,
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
                let df_stream = plan.execute(0, task_ctx)?;
                let mut stream = RecordBatchStreamAdapter::try_new_with_span(df_stream, span)
                    .context(error::ConvertDfRecordBatchStreamSnafu)
                    .map_err(BoxedError::new)
                    .context(QueryExecutionSnafu)?;
                stream.set_metrics2(plan.clone());
                stream.set_query_load_region_id(query_load_region_id(plan));
                stream.set_query_stat_counters(query_stat_counters(plan));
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
    use arrow_schema::SortOptions;
    use arrow_schema::{DataType as ArrowDataType, Field};
    use async_trait::async_trait;
    use catalog::RegisterTableRequest;
    use catalog::information_schema::{
        DatanodeInspectRequest, InformationExtension, InformationExtensionRef,
    };
    use catalog::kvbackend::KvBackendCatalogManagerBuilder;
    use common_base::memory_limit::MemoryLimit;
    use common_base::readable_size::ReadableSize;
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, NUMBERS_TABLE_ID};
    use common_error::ext::BoxedError;
    use common_meta::cache::{
        CacheRegistryBuilder, LayeredCacheRegistryBuilder, new_table_route_cache,
    };
    use common_meta::cluster::NodeInfo;
    use common_meta::datanode::{RegionManifestInfo, RegionStat};
    use common_meta::key::flow::flow_state::FlowStat;
    use common_meta::key::table_route::{TableRouteManager, TableRouteValue};
    use common_meta::kv_backend::TxnService;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::rpc::router::{Region, RegionRoute};
    use common_procedure::ProcedureInfo;
    use common_recordbatch::{
        EmptyRecordBatchStream, RecordBatch, SendableRecordBatchStream, util,
    };
    use datafusion::datasource::DefaultTableSource;
    #[cfg(feature = "enterprise")]
    use datafusion::execution::memory_pool::MemoryPool;
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit as DfMemoryLimit};
    use datafusion::physical_plan::display::{DisplayAs, DisplayFormatType};
    use datafusion::physical_plan::expressions::PhysicalSortExpr;
    use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, JoinOn, PartitionMode};
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion::physical_plan::test::TestMemoryExec;
    use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
    use datafusion::prelude::{col, lit};
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_common::{DataFusionError, JoinType, NullEquality, ScalarValue};
    use datafusion_expr::LogicalPlanBuilder;
    use datafusion_physical_expr::expressions::Column;
    use datatypes::extension::json::Json2ExtensionType;
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, SchemaBuilder, SchemaRef};
    use datatypes::vectors::{Helper, UInt32Vector, VectorRef};
    use partition::cache::new_partition_info_cache;
    use session::context::{QueryContext, QueryContextBuilder, QueryMemoryScope};
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder, RegionMetadataRef};
    use store_api::region_engine::{
        PartitionRange, PrepareRequest, QueryScanContext, RawLabelSource, RegionRole,
        RegionScanner, ScannerProperties,
    };
    use store_api::storage::{RegionId, ScanRequest};
    use table::metadata::{TableId, TableInfoBuilder, TableMetaBuilder};
    use table::table::adapter::DfTableProviderAdapter;
    use table::table::numbers::{NUMBERS_TABLE_NAME, NumbersTable};
    use table::table::scan::RegionScanExec;
    use table::test_util::EmptyTable;
    use table::test_util::table_info::test_table_info;

    use super::*;
    use crate::dist_plan::{
        MaterializeBroadcastJoin, MaterializeExec, MaterializeLogicalPlan, MaterializedInput,
    };
    use crate::options::{FLOW_ID, QueryMemoryPoolPolicy, QueryOptions};
    use crate::parser::{QueryLanguageParser, QueryStatement};
    use crate::part_sort::PartSortExec;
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
    async fn test_topk_dynamic_filter_pushdown_reaches_region_scan() {
        let engine = create_test_engine().await;
        let engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();
        let engine_ctx = engine.engine_context(QueryContext::arc()).unwrap();
        let state = engine_ctx.state();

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

        let update_calls = Arc::new(AtomicUsize::new(0));
        let last_filter_len = Arc::new(AtomicUsize::new(0));
        let scanner = Box::new(RecordingScanner::new(
            schema,
            metadata,
            update_calls.clone(),
            last_filter_len.clone(),
        ));
        let scan = Arc::new(RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap());

        let sort_expr = PhysicalSortExpr {
            expr: Arc::new(Column::new("ts", 0)),
            options: SortOptions {
                descending: true,
                ..Default::default()
            },
        };
        let partition_ranges: Vec<Vec<PartitionRange>> = vec![vec![]];
        let mut plan: Arc<dyn ExecutionPlan> =
            Arc::new(PartSortExec::try_new(sort_expr, Some(3), partition_ranges, scan).unwrap());

        for optimizer in state.physical_optimizers() {
            plan = optimizer.optimize(plan, state.config_options()).unwrap();
        }

        assert!(update_calls.load(Ordering::Relaxed) > 0);
        assert!(last_filter_len.load(Ordering::Relaxed) > 0);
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

        async fn flush(
            &self,
            _request: table::requests::FlushTableRequest,
            _ctx: session::context::QueryContextRef,
        ) -> common_query::error::Result<common_base::AffectedRows> {
            unimplemented!("unexpected flush")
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
                "datafusion.optimizer.max_passes".to_string(),
                "7".to_string(),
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
        assert_eq!(7, ctx.state().config().options().optimizer.max_passes);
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
    /// wraps in `MergeScan` and `DistJoinPlanner` can then nest.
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
        LogicalPlanBuilder::from(dist_join_test_scan("a", left.0, left.1))
            .join_on(
                dist_join_test_scan("b", right.0, right.1),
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

    /// A catalog manager whose KV backend holds the given table routes. Its region statistics are
    /// the given reports.
    async fn dist_join_catalog_manager(
        routes: Vec<(TableId, TableRouteValue)>,
        reports: Vec<RegionStat>,
        calls: Arc<AtomicUsize>,
    ) -> Arc<KvBackendCatalogManager> {
        let kv_backend = Arc::new(MemoryKvBackend::default());
        let table_route_manager = TableRouteManager::new(kv_backend.clone());
        for (table_id, table_route) in routes {
            let (txn, _) = table_route_manager
                .table_route_storage()
                .build_create_txn(table_id, &table_route)
                .unwrap();
            assert!(kv_backend.txn(txn).await.unwrap().succeeded);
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
        let cache_registry = LayeredCacheRegistryBuilder::default()
            .add_cache_registry(
                CacheRegistryBuilder::default()
                    .add_cache(table_route_cache)
                    .add_cache(partition_info_cache)
                    .build(),
            )
            .build();
        let information_extension: InformationExtensionRef =
            Arc::new(TestInformationExtension { reports, calls });

        KvBackendCatalogManagerBuilder::new(
            information_extension,
            kv_backend,
            Arc::new(cache_registry),
        )
        .build()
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
        QueryEngineFactory::new_with_plugins(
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
                    "datafusion.optimizer.max_passes".to_string(),
                    "7".to_string(),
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
        assert_eq!(7, ctx.state().config().options().optimizer.max_passes);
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

    /// The statistics of the candidate tables: the engine resolves them to their physical routes
    /// and fetches the region statistics of the query once.
    /// The optimized logical plan of the EXPLAIN output of `plan`, as the query engine produces
    /// it: `DatafusionQueryEngine::create_physical_plan` handles EXPLAIN, whose input plan is
    /// analyzed and optimized (i.e. the distributed rules including `DistJoinPlanner` run on it)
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

    /// The analyzed and materialized logical plan of `plan`, as the engine plans it for
    /// execution: the distributed analyzer runs first, then the broadcast rewrite.
    async fn materialized_logical_plan(
        engine: &DatafusionQueryEngine,
        ctx: &mut QueryEngineContext,
        plan: &LogicalPlan,
    ) -> LogicalPlan {
        let stats = engine.dist_join_stats(ctx, plan).await.unwrap();
        ctx.state_mut()
            .config_mut()
            .options_mut()
            .extensions
            .insert(stats);

        let state = ctx.state();
        let analyzed = state
            .analyzer()
            .execute_and_check(plan.clone(), state.config_options(), |_, _| {})
            .unwrap();
        engine
            .maybe_materialize_volatile_broadcast(&analyzed, ctx)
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

    /// Asserts that `plan` holds a materialized broadcast join: the remote join reads the build
    /// side from an empty data slot and the local child is the stage that fills it.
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
        let LogicalPlan::Extension(build_input) = *build_input else {
            panic!(
                "the local child of the broadcast join is a stage, got:\n{}",
                build_input.display_indent()
            );
        };
        assert!(
            build_input
                .node
                .as_any()
                .downcast_ref::<MaterializeLogicalPlan>()
                .is_some(),
            "the local child of the broadcast join is a Materialize stage, got {}",
            build_input.node.name()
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
    /// materialized broadcast join. A plain EXPLAIN is planned from the logical plan as it is, so
    /// the rewrite stays in the execution-path plan.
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
        // build side from a data slot, which the local `Materialize` stage fills.
        let materialized = materialized_logical_plan(query_engine, &mut ctx, &plan).await;
        assert_materialized_broadcast(&materialized);
        assert_eq!(2, calls.load(Ordering::SeqCst));

        // Plain EXPLAIN stays on the analyzed distributed plan: it must not evaluate the
        // build side nor show the materialization.
        let explained = explain_logical_plan(query_engine, &mut ctx, &plan).await;
        assert!(!explained.contains("MaterializeBroadcastJoin"));
        assert_eq!(3, calls.load(Ordering::SeqCst));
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

        // The same plan runs through the EXPLAIN path without the opt-in: no statistics are
        // fetched either.
        let mut ctx = query_engine
            .engine_context(dist_join_query_ctx(false))
            .unwrap();
        explain_logical_plan(query_engine, &mut ctx, &plan).await;
        assert_eq!(0, calls.load(Ordering::SeqCst));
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
        assert_eq!(2, calls.load(Ordering::SeqCst));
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
    /// it is still priced, the self-join table gets no statistics, and the query still comes from
    /// one `region_stats` call.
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
        let ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        let self_join =
            dist_join_aliased_test_plan((SELF_JOIN_TABLE_ID, "logs"), (SELF_JOIN_TABLE_ID, "logs"));
        let plan = LogicalPlanBuilder::from(self_join)
            .join_on(
                dist_join_test_plan(),
                JoinType::Inner,
                vec![col("a.number").eq(col("probe.number"))],
            )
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
        let marker = BroadcastMaterializeError::ExceededMemoryPool { requested: 8 };
        DataFusionError::Shared(Arc::new(DataFusionError::External(Box::new(marker))))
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

        let fallback = BroadcastFallback {
            engine: broadcast_fallback_engine(),
            plan: one_row_plan(),
            query_ctx: QueryContext::arc(),
        };
        let mut stream =
            BroadcastFallbackStream::new(failing_stream(broadcast_materialize_error()), fallback);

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

    /// Any other failure of the query, and a failure of the original plan itself, reach the client:
    /// the fallback neither swallows an error nor loops.
    #[tokio::test]
    async fn test_broadcast_fallback_keeps_other_failures() {
        let fallback = BroadcastFallback {
            engine: broadcast_fallback_engine(),
            plan: one_row_plan(),
            query_ctx: QueryContext::arc(),
        };
        let resource = DataFusionError::ResourcesExhausted("the pool is full".to_string());
        let mut stream = BroadcastFallbackStream::new(failing_stream(resource), fallback);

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
        let mut ctx = engine.engine_context(query_ctx).unwrap();
        let stats = engine.dist_join_stats(&ctx, plan).await.unwrap();
        ctx.state_mut()
            .config_mut()
            .options_mut()
            .extensions
            .insert(stats);

        let state = ctx.state();
        let analyzed = state
            .analyzer()
            .execute_and_check(plan.clone(), state.config_options(), |_, _| {})
            .unwrap();
        engine
            .maybe_materialize_volatile_broadcast(&analyzed, &ctx)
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

    /// The analyzed plan of `plan` with the statistics of the tests, and the join the broadcast
    /// rewrite captures from it.
    async fn analyzed_join(
        ctx: &mut QueryEngineContext,
        plan: &LogicalPlan,
    ) -> (LogicalPlan, datafusion_expr::Join) {
        ctx.state_mut()
            .config_mut()
            .options_mut()
            .extensions
            .insert(DistJoinStats {
                tables: dist_join_test_stats(),
            });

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
            let mut ctx = query_engine
                .engine_context(dist_join_query_ctx(true))
                .unwrap();
            let (analyzed, original_join) = analyzed_join(&mut ctx, &plan).await;

            let stats = query_engine.dist_join_stats(&ctx, &plan).await.unwrap();
            assert_eq!(
                dist_join_test_stats(),
                stats.tables,
                "{name}: both tables of an outer join must be priced"
            );

            let materialized = query_engine
                .maybe_materialize_volatile_broadcast(&analyzed, &ctx)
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
            let mut ctx = query_engine
                .engine_context(dist_join_query_ctx(true))
                .unwrap();
            let (analyzed, _) = analyzed_join(&mut ctx, &plan).await;

            let materialized = query_engine
                .maybe_materialize_volatile_broadcast(&analyzed, &ctx)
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

        // The equijoin must already be in `on`: the rewrite only captures a join whose
        // `JoinConstraint` is `On` with a non-empty key list, and the analyzer is what moves the
        // whole `ON` clause there for a SQL-planned join.
        LogicalPlan::Join(
            datafusion_expr::Join::try_new(
                Arc::new(boundary("probe", PROBE_TABLE_ID, "probe")),
                Arc::new(boundary("build", BUILD_TABLE_ID, "build")),
                vec![(col("probe.number"), col("build.number"))],
                None,
                JoinType::Inner,
                datafusion_expr::JoinConstraint::On,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    /// One side of [`merge_scan_join_plan`]: the scan of a table of the tests under its
    /// `MergeScan` boundary.
    fn merge_scan_boundary(alias: &str, table_id: TableId, name: &str) -> LogicalPlan {
        MergeScanLogicalPlan::new(dist_join_test_scan(alias, table_id, name), false)
            .into_logical_plan()
    }

    /// `left INNER JOIN right ON left_key = right_key`, both sides under their `MergeScan`
    /// boundary and the shells a derived table leaves above it.
    fn merge_scan_join_of(left: (LogicalPlan, &str), right: (LogicalPlan, &str)) -> LogicalPlan {
        LogicalPlan::Join(
            datafusion_expr::Join::try_new(
                Arc::new(left.0),
                Arc::new(right.0),
                vec![(col(left.1), col(right.1))],
                None,
                JoinType::Inner,
                datafusion_expr::JoinConstraint::On,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    /// One join side as a derived table over the boundary of `name` leaves it:
    /// `SubqueryAlias(alias, Filter(MergeScan(...)))`, the shape of
    /// `JOIN (SELECT * FROM t WHERE t.host = 'z1') alias` and of
    /// `FROM (SELECT * FROM t WHERE t.host = 'z1') AS alias`.
    fn derived_table_side(alias: &str, table_id: TableId, name: &str) -> LogicalPlan {
        LogicalPlanBuilder::from(merge_scan_boundary(name, table_id, name))
            .filter(col(format!("{name}.host")).eq(lit("z1")))
            .unwrap()
            .alias(alias)
            .unwrap()
            .build()
            .unwrap()
    }

    /// A derived table on the build side keeps its shells, and they follow the rows they filter:
    /// the `Filter` and the `SubqueryAlias` of the side are part of the materialized build input
    /// and stay out of the remote join template.
    #[tokio::test]
    async fn test_materialize_broadcast_passes_through_the_shells_of_the_build_side() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        // The derived table alone, and with a predicate of an outer query pushed onto it, i.e.
        // `SubqueryAlias(Filter(MergeScan))` and `Filter(SubqueryAlias(Filter(MergeScan)))`.
        let derived_with_outer_filter = || {
            LogicalPlanBuilder::from(derived_table_side("d", BUILD_TABLE_ID, "build"))
                .filter(col("d.number").gt(lit(1u32)))
                .unwrap()
                .build()
                .unwrap()
        };

        for (build_side, filters) in [
            (derived_table_side("d", BUILD_TABLE_ID, "build"), 1),
            (derived_with_outer_filter(), 2),
        ] {
            let plan = merge_scan_join_of(
                (
                    merge_scan_boundary("probe", PROBE_TABLE_ID, "probe"),
                    "probe.number",
                ),
                (build_side, "d.number"),
            );
            let mut ctx = query_engine
                .engine_context(dist_join_query_ctx(true))
                .unwrap();
            ctx.state_mut()
                .config_mut()
                .options_mut()
                .extensions
                .insert(DistJoinStats {
                    tables: dist_join_test_stats(),
                });

            let materialized = query_engine
                .maybe_materialize_volatile_broadcast(&plan, &ctx)
                .await
                .unwrap();
            let broadcast = assert_materialized_broadcast(&materialized);

            // A build predicate filters the materialized rows, so it stays in the build input.
            let build_input = broadcast.build_input().display_indent().to_string();
            assert_eq!(
                filters,
                build_input.matches("Filter:").count(),
                "the build input keeps every shell of the build side, got:\n{build_input}"
            );
            assert!(build_input.contains("SubqueryAlias: d"), "{build_input}");
            // The probe fragment neither filters nor renames with a shell of the build side.
            let remote = broadcast.remote_input().display_indent().to_string();
            assert!(!remote.contains("Filter:"), "{remote}");
            assert!(!remote.contains("SubqueryAlias: d"), "{remote}");
        }
    }

    /// A derived table on the probe side keeps its shells in the remote join template, where the
    /// regions filter and rename the probe rows the frontend used to; the materialized build input
    /// stays free of them.
    #[tokio::test]
    async fn test_materialize_broadcast_passes_through_the_shells_of_the_probe_side() {
        common_telemetry::init_default_ut_logging();

        let calls = Arc::new(AtomicUsize::new(0));
        let engine = dist_join_engine(dist_join_reports(), calls, true).await;
        let query_engine = engine
            .as_any()
            .downcast_ref::<DatafusionQueryEngine>()
            .unwrap();

        let plan = merge_scan_join_of(
            (derived_table_side("p", PROBE_TABLE_ID, "probe"), "p.number"),
            (
                merge_scan_boundary("build", BUILD_TABLE_ID, "build"),
                "build.number",
            ),
        );
        let mut ctx = query_engine
            .engine_context(dist_join_query_ctx(true))
            .unwrap();
        ctx.state_mut()
            .config_mut()
            .options_mut()
            .extensions
            .insert(DistJoinStats {
                tables: dist_join_test_stats(),
            });

        let materialized = query_engine
            .maybe_materialize_volatile_broadcast(&plan, &ctx)
            .await
            .unwrap();
        let broadcast = assert_materialized_broadcast(&materialized);

        let remote = broadcast.remote_input().display_indent().to_string();
        assert_eq!(
            1,
            remote.matches("Filter:").count(),
            "the probe fragment keeps the filter of the probe side, got:\n{remote}"
        );
        assert!(remote.contains("SubqueryAlias: p"), "{remote}");
        let build_input = broadcast.build_input().display_indent().to_string();
        assert!(!build_input.contains("Filter:"), "{build_input}");
        assert!(!build_input.contains("SubqueryAlias: p"), "{build_input}");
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
            let mut ctx = query_engine
                .engine_context(dist_join_query_ctx(true))
                .unwrap();
            // The cost heuristic favors the build table (1 region of 1_000 bytes against 2
            // regions of 4_000 and 6_000 bytes), so only the JSON2 boundary can keep the plan.
            ctx.state_mut()
                .config_mut()
                .options_mut()
                .extensions
                .insert(DistJoinStats {
                    tables: dist_join_test_stats(),
                });

            let materialized = query_engine
                .maybe_materialize_volatile_broadcast(&plan, &ctx)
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

    /// The fallback wraps the output stream of a plan that materializes a broadcast build side
    /// only, and never for a statement that consumes the stream itself.
    #[test]
    fn test_needs_broadcast_fallback() {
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
        assert!(needs_broadcast_fallback(&materialized, true));
        assert!(
            !needs_broadcast_fallback(&materialized, false),
            "a statement that consumes the stream itself must not replay it"
        );

        assert!(
            !needs_broadcast_fallback(&memory_exec(), true),
            "a plan without the stage has nothing to fall back from"
        );
    }
}
