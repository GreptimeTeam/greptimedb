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

//! [ExtensionPlanner] implementation for distributed planner

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use ahash::HashMap;
use arrow_schema::SortOptions;
use async_trait::async_trait;
use catalog_api::CatalogManagerRef;
use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
use common_meta::key::table_route::PhysicalTableRouteValue;
use common_meta::rpc::router::RegionRoute;
use common_telemetry::debug;
use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::datasource::DefaultTableSource;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::context::SessionState;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion, TreeNodeVisitor};
use datafusion_common::{DataFusionError, TableReference};
use datafusion_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNode};
use datafusion_physical_expr::{LexOrdering, PhysicalSortExpr};
use datatypes::prelude::ConcreteDataType;
use datatypes::series::frame::SeriesIdentityEncoding;
use datatypes::value::Value;
use partition::expr::{Operand, PartitionExpr, RestrictedOp};
use partition::function::IcebergHash;
use partition::manager::{PartitionInfo, PartitionRuleManagerRef};
use session::context::QueryContext;
use snafu::{OptionExt, ResultExt};
use store_api::metric_engine_consts::{DATA_SCHEMA_TABLE_ID_COLUMN_NAME, METRIC_ENGINE_NAME};
use store_api::storage::{RegionId, TableId};
use table::TableRef;
use table::metadata::{TableInfo, TableInfoRef, TableType};
use table::table::adapter::DfTableProviderAdapter;
use table::table_name::TableName;

use crate::dist_plan::PredicateExtractor;
use crate::dist_plan::dist_join_planner::{PricedJoinRegions, partition_join_scans};
use crate::dist_plan::materialize_broadcast_join::MaterializeBroadcastJoin;
use crate::dist_plan::materialize_exec::MaterializeExec;
use crate::dist_plan::merge_scan::{
    ColocatedScan, MergeScanBroadcast, MergeScanExec, RouteLayout, routes_changed_error,
};
use crate::dist_plan::merge_sort::{MergeSortExec, MergeSortLogicalPlan};
use crate::dist_plan::region_pruner::{ConstraintPruner, partition_comparison_matches};
use crate::dist_plan::scan_bounds::{
    JoinScanBoundsQueryScope, occurrence_key_for_node, resolve_occurrence_scan_bounds,
};
use crate::dist_plan::{MaterializedInput, MergeScanLogicalPlan};
use crate::error::{CatalogSnafu, PartitionRuleManagerSnafu, TableNotFoundSnafu};
use crate::optimizer::expr_depth;
use crate::region_query::RegionQueryHandlerRef;

/// Planner for converting merge sort logical plan to physical plan.
///
/// `MergeSortExec` always represents the distributed merge stage. It declares
/// the required input ordering to DataFusion, so `EnforceSorting` inserts a
/// `SortExec` below it when the input `MergeScanExec` cannot preserve per-region
/// ordering, for example when one output partition may merge multiple region
/// streams.
pub struct MergeSortExtensionPlanner {}

impl MergeSortExtensionPlanner {
    fn ordering(
        planner: &dyn PhysicalPlanner,
        session: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
        merge_sort: &MergeSortLogicalPlan,
    ) -> Result<LexOrdering> {
        let ordering = merge_sort
            .expr
            .iter()
            .map(|sort_expr| {
                let physical_expr = planner.create_physical_expr(
                    &sort_expr.expr,
                    merge_sort.input.schema(),
                    session,
                    planning_ctx,
                )?;
                Ok(PhysicalSortExpr::new(
                    physical_expr,
                    SortOptions {
                        descending: !sort_expr.asc,
                        nulls_first: sort_expr.nulls_first,
                    },
                ))
            })
            .collect::<Result<Vec<_>>>()?;

        LexOrdering::new(ordering).ok_or_else(|| {
            DataFusionError::Internal(
                "Expect MergeSort to have non-empty sort expressions".to_string(),
            )
        })
    }
}

#[async_trait]
impl ExtensionPlanner for MergeSortExtensionPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(merge_sort) = node.as_any().downcast_ref::<MergeSortLogicalPlan>() {
            if let LogicalPlan::Extension(ext) = &merge_sort.input.as_ref()
                && ext
                    .node
                    .as_any()
                    .downcast_ref::<MergeScanLogicalPlan>()
                    .is_some()
            {
                let input = physical_inputs.first().cloned().ok_or_else(|| {
                    DataFusionError::Internal(
                        "Expect MergeSort to have one physical input".to_string(),
                    )
                })?;
                if input.downcast_ref::<MergeScanExec>().is_none() {
                    return Err(DataFusionError::Internal(format!(
                        "Expect MergeSort's input is a MergeScanExec, found {:?}",
                        physical_inputs
                    )));
                }

                let ordering = Self::ordering(planner, session, planning_ctx, merge_sort)?;
                Ok(Some(Arc::new(MergeSortExec::new(
                    ordering,
                    input,
                    merge_sort.fetch,
                ))))
            } else {
                Ok(None)
            }
        } else {
            Ok(None)
        }
    }
}

pub struct DistExtensionPlanner {
    catalog_manager: CatalogManagerRef,
    partition_rule_manager: PartitionRuleManagerRef,
    region_query_handler: RegionQueryHandlerRef,
    enable_per_region_metrics: bool,
}

struct RegionReadPlan {
    regions: Vec<RegionId>,
    series_disjoint: bool,
    route_layout: RouteLayout,
    raw_identity: Option<SeriesIdentityEncoding>,
    table_info: Arc<TableInfo>,
    physical_table_id: TableId,
    physical_table_route: Arc<PhysicalTableRouteValue>,
}

/// The partition layout captured by a scan's table metadata, including physical
/// partition columns hidden from a logical metric table's schema.
struct CapturedScanLayout {
    columns: BTreeSet<String>,
}

impl CapturedScanLayout {
    fn capture(table: &TableRef, table_info: &TableInfo) -> Self {
        let mut columns = table_info
            .meta
            .partition_column_names()
            .cloned()
            .collect::<BTreeSet<_>>();
        if let Some(rules) = table.partition_rules() {
            columns.extend(rules.extra_phy_cols_not_in_logical_table.iter().cloned());
        }
        Self { columns }
    }

    fn matches_route(&self, routes: &[RegionRoute]) -> bool {
        routes_match_partition_layout(&self.columns, routes)
    }
}

/// Whether the physical routes still describe the partition layout a scan captured.
///
/// A route that partitions on a column the captured scan does not know about has
/// changed layout: a series the scan may hold in one region can now be split.
/// Routes without partition expressions describe an unpartitioned layout, and a
/// single region covers every layout, so it matches any captured layout. Missing
/// entries may sit alongside partition expressions when every present expression
/// uses captured columns; region pruning then falls back to all regions and
/// disjointness remains unproven. A route with a nonempty legacy `Value`/`MaxValue`
/// bound parses as no expression, but a route set where every region carries one
/// still matches; legacy bounds mixed with missing entries or expressions do not.
/// Duplicate region numbers or malformed route expressions do not match. Route
/// leader placement is irrelevant here.
fn routes_match_partition_layout(columns: &BTreeSet<String>, routes: &[RegionRoute]) -> bool {
    if routes.is_empty() {
        return false;
    }
    let mut partitioned = 0usize;
    let mut legacy_bounds = 0usize;
    let mut route_columns = BTreeSet::new();
    let mut region_numbers = std::collections::HashSet::with_capacity(routes.len());
    for route in routes {
        if !region_numbers.insert(route.region.id.region_number()) {
            return false;
        }
        let partition_expr = route.region.partition_expr();
        match PartitionExpr::from_json_str(&partition_expr) {
            Ok(Some(expr)) => {
                partitioned += 1;
                let mut names = std::collections::HashSet::new();
                expr.collect_column_names(&mut names);
                if names.is_empty() {
                    return false;
                }
                route_columns.extend(names);
            }
            Ok(None) if !partition_expr.is_empty() => legacy_bounds += 1,
            Ok(None) => {}
            Err(_) => return false,
        }
    }
    if partitioned == 0 {
        if legacy_bounds == routes.len() {
            return true;
        }
        if legacy_bounds > 0 {
            return false;
        }
        return columns.is_empty() || routes.len() == 1;
    }
    if legacy_bounds > 0 || columns.is_empty() {
        return false;
    }
    route_columns.iter().all(|name| columns.contains(name))
}

fn routes_mix_missing_and_present_partition_expressions(routes: &[RegionRoute]) -> bool {
    let mut missing = false;
    let mut present = false;
    for route in routes {
        if route.region.partition_expr().is_empty() {
            missing = true;
        } else {
            present = true;
        }
    }
    missing && present
}

fn is_routes_changed_error(error: &DataFusionError) -> bool {
    matches!(
        error,
        DataFusionError::External(source)
            if source
                .downcast_ref::<crate::error::Error>()
                .is_some_and(|error| matches!(
                    error,
                    crate::error::Error::RoutesChangedDuringPlanning { .. }
                ))
    )
}

struct RegionalPairScanExtractor {
    scans: Option<Vec<LogicalPlan>>,
}

impl TreeNodeVisitor<'_> for RegionalPairScanExtractor {
    type Node = LogicalPlan;

    fn f_down(&mut self, node: &Self::Node) -> Result<TreeNodeRecursion> {
        if let LogicalPlan::Extension(extension) = node
            && let Some(fused) = extension
                .node
                .as_any()
                .downcast_ref::<promql::extension_plan::FusedSeries>()
            && crate::promql::planner::native::regional_binary_pair(fused).is_some()
        {
            self.scans = Some(fused.children().to_vec());
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    }
}

fn regional_pair_scans(plan: &LogicalPlan) -> Option<Vec<LogicalPlan>> {
    let mut extractor = RegionalPairScanExtractor { scans: None };
    let _ = plan.visit(&mut extractor);
    extractor.scans
}

impl DistExtensionPlanner {
    pub fn new(
        catalog_manager: CatalogManagerRef,
        partition_rule_manager: PartitionRuleManagerRef,
        region_query_handler: RegionQueryHandlerRef,
        enable_per_region_metrics: bool,
    ) -> Self {
        Self {
            catalog_manager,
            partition_rule_manager,
            region_query_handler,
            enable_per_region_metrics,
        }
    }
}

#[async_trait]
impl ExtensionPlanner for DistExtensionPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(join) = node.as_any().downcast_ref::<super::ColocatedJoin>() {
            let state = session
                .as_any()
                .downcast_ref::<SessionState>()
                .ok_or_else(|| {
                    DataFusionError::Internal("ColocatedJoin requires a SessionState".into())
                })?;
            let ctx = state
                .config()
                .get_extension()
                .unwrap_or_else(QueryContext::arc);
            let exec = MergeScanExec::new(
                state,
                join.table.clone(),
                join.scan.pairs.keys().copied().collect(),
                join.remote.clone(),
                join.remote.schema().as_arrow(),
                self.region_query_handler.clone(),
                ctx,
                session.config().target_partitions(),
                None,
                self.enable_per_region_metrics,
            )?
            .with_route_layout(join.layout.clone())
            .with_colocated(join.scan.clone());
            return Ok(Some(Arc::new(exec)));
        }
        if let Some(materialized) = node.as_any().downcast_ref::<MaterializedInput>() {
            let schema = materialized
                .batches()
                .first()
                .map(|batch| batch.schema())
                .unwrap_or_else(|| materialized.arrow_schema());
            return Ok(Some(MemorySourceConfig::try_new_exec(
                &[materialized.batches().to_vec()],
                schema,
                None,
            )?));
        }
        // A broadcast merge stage is a `MergeScanExec` over the unmodified `remote_input`
        // template: the merge stage itself binds the materialized batches into the data
        // slot at execution time, encodes the bound join once and ships it to the regions.
        if let Some(broadcast_join) = node.as_any().downcast_ref::<MaterializeBroadcastJoin>() {
            let remote_input = broadcast_join.remote_input();
            // Route on the same input as the probe's ordinary `MergeScan`. The join template
            // has two inputs, and the probe fragment may carry extra filters above the scan.
            let routing_plan = broadcast_join.probe_routing();
            let Some(table_name) = Self::extract_full_table_name(routing_plan)? else {
                return Err(DataFusionError::Plan(
                    "a materialized broadcast join has no region route table".to_string(),
                ));
            };
            let regional_route =
                crate::promql::planner::native::regional_route_on_plan(routing_plan)?;
            let route_plan = self
                .get_region_plan(&table_name, routing_plan, &regional_route)
                .await?;
            let regions = route_plan.regions;
            let series_disjoint = route_plan.series_disjoint;

            let session_state =
                session
                    .as_any()
                    .downcast_ref::<SessionState>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "MergeScan requires a SessionState for physical planning".to_string(),
                        )
                    })?;
            let query_ctx = session_state
                .config()
                .get_extension()
                .unwrap_or_else(QueryContext::arc);

            // The build side is the only child of the stage, and this node is the only one that
            // evaluates it: the stage runs the planned build side exactly once.
            let build = physical_inputs.first().cloned().ok_or_else(|| {
                DataFusionError::Internal(
                    "MaterializeBroadcastJoin expects one physical input".to_string(),
                )
            })?;
            let materialize = Arc::new(MaterializeExec::new(build));

            let merge_scan_plan = MergeScanExec::new(
                session_state,
                table_name,
                regions,
                remote_input.clone(),
                remote_input.schema().as_arrow(),
                self.region_query_handler.clone(),
                query_ctx,
                session.config().target_partitions(),
                // The stage publishes no remote dynamic filters: its output spans both joined
                // tables, so a filter cannot be remapped by unqualified column name.
                None,
                self.enable_per_region_metrics,
            )?
            .with_raw_series_disjoint(series_disjoint)?
            .with_route_layout(route_plan.route_layout)
            .with_broadcast(MergeScanBroadcast::new(materialize));
            return Ok(Some(Arc::new(merge_scan_plan) as _));
        }

        let Some(merge_scan) = node.as_any().downcast_ref::<MergeScanLogicalPlan>() else {
            return Ok(None);
        };

        let input_plan = merge_scan.input();
        let fallback = |logical_plan| async move {
            let optimized_plan = self.optimize_input_logical_plan(session, logical_plan)?;
            planner
                .create_physical_plan(&optimized_plan, session)
                .await
                .map(Some)
        };

        // A raw source or a plan that requires whole-series routes only answers correctly on the
        // regions, so a routing failure is returned rather than replaced by a local plan.
        let regional_route = crate::promql::planner::native::regional_route_on_plan(input_plan)?;
        let requires_regions = matches!(input_plan, LogicalPlan::Extension(extension)
            if extension.node.as_any().is::<promql::extension_plan::RawSeriesSource>())
            || regional_route.requires_whole_series_routes();

        if merge_scan.is_placeholder() || Self::requires_frontend_scan(input_plan)? {
            // Region plans resolve table names again and would lose a visibility-checked provider.
            if regional_route.pair().is_some() || regional_route.requires_single_region() {
                return Err(DataFusionError::Plan(
                    "a region-local PromQL plan cannot execute on the frontend".into(),
                ));
            }
            return fallback(input_plan).await;
        }

        let optimized_plan = input_plan;
        let Some(table_name) = Self::extract_full_table_name(input_plan)? else {
            if requires_regions {
                return Err(DataFusionError::Plan(
                    "a region-local series plan has no region route table".into(),
                ));
            }
            // no relation found in input plan, going to execute them locally
            return fallback(optimized_plan).await;
        };

        let route_plan = match self
            .get_region_plan(&table_name, input_plan, &regional_route)
            .await
        {
            Ok(route_plan) => route_plan,
            Err(error) if requires_regions || is_routes_changed_error(&error) => {
                return Err(error);
            }
            Err(_) => {
                // Existing non-raw plans may still execute locally when no peers are found.
                return fallback(optimized_plan).await;
            }
        };
        let regions = route_plan.regions;
        let series_disjoint = route_plan.series_disjoint;

        // TODO(ruihang): generate different execution plans for different variant merge operation
        let schema = merge_scan.schema().as_arrow();
        let raw_schema = route_plan
            .raw_identity
            .map(|identity| identity.declare(Arc::new(schema.clone())));
        let schema = raw_schema.as_deref().unwrap_or(schema);
        let session_state = session
            .as_any()
            .downcast_ref::<SessionState>()
            .ok_or_else(|| {
                DataFusionError::Internal(
                    "MergeScan requires a SessionState for physical planning".to_string(),
                )
            })?;
        let query_ctx = session_state
            .config()
            .get_extension()
            .unwrap_or_else(QueryContext::arc);
        let resolved_scan_bounds = if let Some(scope) = session_state
            .config()
            .get_extension::<JoinScanBoundsQueryScope>()
        {
            let occurrence_key = occurrence_key_for_node(node, merge_scan);
            resolve_occurrence_scan_bounds(
                &scope,
                occurrence_key,
                input_plan,
                route_plan.table_info.as_ref(),
                route_plan.physical_table_id,
                route_plan.physical_table_route.as_ref(),
                &regions,
                &query_ctx,
                &self.region_query_handler,
            )
            .await
        } else {
            None
        };
        // A source that merges label sets or restores query-side metric names does so above this
        // merge scan, where every region's answer arrives; a region running that merge too would
        // buffer its whole answer and resolve a shared timestamp from its own share of the keys.
        let raw_source = match input_plan {
            LogicalPlan::Extension(extension) => extension
                .node
                .as_any()
                .downcast_ref::<promql::extension_plan::RawSeriesSource>(
            ),
            _ => None,
        };
        let label_set_source = raw_source.filter(|source| source.merges_label_sets());
        let region_plan = match raw_source {
            Some(source) => LogicalPlan::Extension(Extension {
                node: Arc::new(source.for_regions()),
            }),
            None => input_plan.clone(),
        };
        let merge_scan_plan = MergeScanExec::new(
            session_state,
            table_name,
            regions,
            region_plan,
            schema,
            self.region_query_handler.clone(),
            query_ctx,
            session.config().target_partitions(),
            merge_scan.remote_dyn_filter_producer_id(),
            self.enable_per_region_metrics,
        )?
        .with_raw_series_disjoint(series_disjoint)?
        .with_route_layout(route_plan.route_layout)
        .with_resolved_scan_bounds(resolved_scan_bounds);
        let mut merge_scan_plan = Arc::new(merge_scan_plan) as Arc<dyn ExecutionPlan>;
        if let Some(source) = raw_source
            && source.restores_bound_names()
        {
            merge_scan_plan = source.to_restored_execution_plan(merge_scan_plan)?;
        }
        match label_set_source {
            Some(source) => source.merged_by_label_set(merge_scan_plan).map(Some),
            None => Ok(Some(merge_scan_plan)),
        }
    }
}

impl DistExtensionPlanner {
    fn requires_frontend_scan(plan: &LogicalPlan) -> Result<bool> {
        let mut frontend_only = false;
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node
                && let Some(source) = scan.source.downcast_ref::<DefaultTableSource>()
                && let Some(provider) = source
                    .table_provider
                    .downcast_ref::<DfTableProviderAdapter>()
                && provider.table().requires_frontend_scan()
            {
                frontend_only = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(frontend_only)
    }

    /// Extract fully resolved table name from logical plan
    fn extract_full_table_name(plan: &LogicalPlan) -> Result<Option<TableName>> {
        let mut extractor = TableScanExtractor::default();
        let _ = plan.visit(&mut extractor)?;
        Ok(extractor.table_name)
    }

    #[cfg(test)]
    async fn get_regions(
        &self,
        table_name: &TableName,
        logical_plan: &LogicalPlan,
    ) -> Result<(Vec<RegionId>, bool)> {
        let regional_route = crate::promql::planner::native::regional_route_on_plan(logical_plan)?;
        self.get_region_plan(table_name, logical_plan, &regional_route)
            .await
            .map(|plan| (plan.regions, plan.series_disjoint))
    }

    /// Resolve both scans independently, then intersect their static selections only after
    /// proving the full routes match. Keep both layouts for execution-time validation.
    pub(crate) async fn colocated_join(
        &self,
        remote: &LogicalPlan,
    ) -> Option<super::ColocatedJoin> {
        let LogicalPlan::Join(join) = remote else {
            return None;
        };
        let [(Expr::Column(left), Expr::Column(right))] = join.on.as_slice() else {
            return None;
        };
        let (left_name, left_key, l) = self.colocated_side(&join.left, left).await?;
        let (right_name, right_key, r) = self.colocated_side(&join.right, right).await?;
        if left_name.table_name == right_name.table_name
            || l.physical_table_id == r.physical_table_id
        {
            return None;
        }
        let left_type = &l
            .table_info
            .meta
            .schema
            .column_schema_by_name(&left_key)?
            .data_type;
        if left_type
            != &r
                .table_info
                .meta
                .schema
                .column_schema_by_name(&right_key)?
                .data_type
        {
            return None;
        }
        let mut pairs = super::colocated_routes::pair_leaders(
            &l.physical_table_route.region_routes,
            &r.physical_table_route.region_routes,
            &left_key,
            &right_key,
            left_type,
        )?;
        let ls = l.regions.into_iter().collect::<BTreeSet<_>>();
        let rs = r.regions.into_iter().collect::<BTreeSet<_>>();
        pairs.retain(|left, right| ls.contains(left) && rs.contains(right));
        let scan = ColocatedScan {
            pairs,
            right_layout: r.route_layout,
            left_name: left_name.table_name.clone(),
            right_name: right_name.table_name.clone(),
            right_table: right_name,
        };
        Some(super::ColocatedJoin {
            remote: remote.clone(),
            table: left_name,
            layout: l.route_layout,
            scan,
        })
    }

    async fn colocated_side(
        &self,
        plan: &LogicalPlan,
        key: &datafusion_common::Column,
    ) -> Option<(TableName, String, RegionReadPlan)> {
        // Track the join field by ordinal through aliases. Expressions and a row limit
        // would break the partition proof or change the result of per-region execution.
        let mut node = plan;
        let mut index = node.schema().index_of_column(key).ok()?;
        let mut filters = Vec::new();
        let scan = loop {
            node = match node {
                LogicalPlan::Projection(p) => {
                    let Expr::Column(column) = p.expr.get(index)? else {
                        return None;
                    };
                    if !p.expr.iter().all(|e| matches!(e, Expr::Column(_))) {
                        return None;
                    }
                    index = p.input.schema().index_of_column(column).ok()?;
                    &p.input
                }
                LogicalPlan::Filter(f) if !f.predicate.is_volatile() => {
                    filters.push(&f.predicate);
                    &f.input
                }
                LogicalPlan::SubqueryAlias(a)
                    if a.schema.field(index).name() == a.input.schema().field(index).name() =>
                {
                    &a.input
                }
                LogicalPlan::TableScan(scan)
                    if scan.fetch.is_none() && !scan.filters.iter().any(Expr::is_volatile) =>
                {
                    break scan;
                }
                _ => return None,
            };
        };
        let name = Self::extract_full_table_name(plan).ok()??;
        if scan.table_name.table() != name.table_name {
            return None;
        }
        let column = scan.projected_schema.field(index).name().clone();
        // Only bare, name-preserving projections and relation aliases are allowed above.
        // Group all scan conjuncts for routing. An injected `key IS NOT NULL` would
        // otherwise prevent integer normalization of the other bounds. The actual
        // remote plan retains every predicate, including the null guard.
        let mut routing = scan.clone();
        routing.filters = filters.into_iter().chain(&scan.filters)
            .flat_map(datafusion_expr::utils::split_conjunction)
            .filter(|expr| !matches!(expr, Expr::IsNotNull(inner) if matches!(inner.as_ref(), Expr::Column(c) if c.name == column)))
            .cloned().collect();
        let routing = LogicalPlan::TableScan(routing);
        let regional = crate::promql::planner::native::regional_route_on_plan(&routing).ok()?;
        let read = self
            .get_region_plan(&name, &routing, &regional)
            .await
            .ok()?;
        let info = &read.table_info;
        if info.table_id() != read.physical_table_id
            || info.meta.engine != "mito"
            || read
                .physical_table_route
                .region_routes
                .iter()
                .any(|r| r.region.id.table_id() != info.table_id())
            || (read.physical_table_route.region_routes.len() > 1
                && (!info.meta.partition_column_names().eq([&column])
                    || info
                        .meta
                        .schema
                        .column_schema_by_name(&column)?
                        .default_constraint()
                        .is_some()))
        {
            return None;
        }
        Some((name, column, read))
    }

    /// Resolves the pruned region IDs and route layouts for a single partition-filtered inner
    /// join using ordinary pruning. Only sides that actually prune at least one region are
    /// returned, since selected-region costing applies only to the probe side. An unavailable or
    /// changed layout leaves pricing to the whole-table path.
    pub(crate) async fn selected_join_regions(
        &self,
        plan: &LogicalPlan,
        routes: &BTreeMap<TableId, Arc<PhysicalTableRouteValue>>,
    ) -> Option<BTreeMap<TableId, PricedJoinRegions>> {
        let mut selected = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for input in partition_join_scans(plan)? {
            let name = Self::extract_full_table_name(input).ok()??;
            let regional_route =
                crate::promql::planner::native::regional_route_on_plan(input).ok()?;
            let read = self
                .get_region_plan(&name, input, &regional_route)
                .await
                .ok()?;
            let id = read.route_layout.table_id();
            if !seen.insert(id) {
                return None;
            }
            let route = routes.get(&id)?;
            if read.regions.is_empty()
                || route
                    .region_routes
                    .iter()
                    .any(|route| route.is_leader_staging())
                || !read.route_layout.matches(id, &route.region_routes)
            {
                return None;
            }
            if read.regions.len() < route.region_routes.len() {
                let mut regions = read.regions;
                regions.sort_unstable();
                selected.insert(
                    id,
                    PricedJoinRegions {
                        regions,
                        route_layout: read.route_layout,
                    },
                );
            }
        }
        (!selected.is_empty() && seen.len() == 2).then_some(selected)
    }

    /// Selects the regions of the ordinary distributed plan and the route layout
    /// they were selected from.
    async fn get_region_plan(
        &self,
        table_name: &TableName,
        logical_plan: &LogicalPlan,
        regional_route: &crate::promql::planner::native::RegionalRoute,
    ) -> Result<RegionReadPlan> {
        let regional_pair = regional_route.pair();
        let mut extractor = TableScanExtractor::default();
        let _ = logical_plan.visit(&mut extractor)?;
        // Resolving by name again could bind an authorized scan to a replacement table.
        let captured_table = extractor.captured_table;
        let table = match &captured_table {
            Some(table) => table.clone(),
            None => self
                .catalog_manager
                .table(
                    &table_name.catalog_name,
                    &table_name.schema_name,
                    &table_name.table_name,
                    None,
                )
                .await
                .context(CatalogSnafu)?
                .with_context(|| TableNotFoundSnafu {
                    table: table_name.to_string(),
                })?,
        };

        if table.requires_frontend_scan() {
            return Err(DataFusionError::Plan(
                "Scan must execute on the frontend".into(),
            ));
        }
        let table_info = table.table_info();
        let (physical_table_id, physical_table_route) = self
            .partition_rule_manager
            .find_physical_table_route_with_id(table_info.table_id())
            .await
            .context(PartitionRuleManagerSnafu)?;
        let single_region =
            physical_route_single_region(physical_table_id, &physical_table_route.region_routes);
        if let Some(pair) = regional_pair {
            let routes = &physical_table_route.region_routes;
            let same_table = physical_table_id == table_info.table_id();
            // A complete single-region route owns every row; several regions rely on every
            // physical partition key being determined by the match and routed by the full route.
            let routed_by_keys = !single_region
                && same_table
                && crate::promql::planner::native::regional_binary_pair_table_matches(
                    table_info.as_ref(),
                    pair,
                )
                .is_some()
                && physical_route_routed_by_keys(table_info.as_ref(), physical_table_id, routes);
            if !same_table || (!single_region && !routed_by_keys) {
                return Err(routes_changed_error(table_name));
            }
        }
        if regional_route.requires_single_region() && !single_region {
            return Err(routes_changed_error(table_name));
        }
        let all_regions = physical_table_route
            .region_routes
            .iter()
            .map(|r| RegionId::new(table_info.table_id(), r.region.id.region_number()))
            .collect::<Vec<_>>();
        let logical_partition_columns = partition_column_types(&table_info);
        let partition_columns = logical_partition_columns
            .iter()
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>();
        debug!(
            "DistExtensionPlanner: loaded table partition metadata, table: {}, table_id: {}, partition_key_indices: {:?}, partition_columns: {:?}, all_regions: {:?}",
            table_name,
            table_info.table_id(),
            table_info.meta.partition_key_indices,
            partition_columns,
            all_regions,
        );
        let route_layout = RouteLayout::new(
            table_info.table_id(),
            physical_table_id,
            &physical_table_route.region_routes,
        );
        let captured_layout = CapturedScanLayout::capture(&table, &table_info);
        if !captured_layout.matches_route(&physical_table_route.region_routes) {
            debug!(
                "DistExtensionPlanner: route layout no longer matches the captured scan for table {}: captured partition columns {:?}, route regions {:?}",
                table_name,
                captured_layout.columns,
                physical_table_route
                    .region_routes
                    .iter()
                    .map(|route| route.region.id.region_number())
                    .collect::<Vec<_>>(),
            );
            return Err(routes_changed_error(table_name));
        }
        let missing_partition_expr_mixed = routes_mix_missing_and_present_partition_expressions(
            &physical_table_route.region_routes,
        );
        let partitioned_by_table_id = physical_table_id != table_info.table_id()
            && table_info.meta.engine == METRIC_ENGINE_NAME
            && table.partition_rules().is_some_and(|rules| {
                rules
                    .extra_phy_cols_not_in_logical_table
                    .iter()
                    .any(|name| name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME)
            });
        let regions = 'pruning: {
            // Repartition publishes bounds before staging regions serve them. Write routing
            // skips IgnoreAllWrites routes, so unmatched writes can fall back to region 0.
            // Skip hash inference for the whole table in either case. Region requests carry no
            // partition version; MergeScanExec rechecks the route layout at execution.
            let skip_hash_inference = physical_table_route
                .region_routes
                .iter()
                .any(|route| route.is_leader_staging() || route.is_ignore_all_writes());
            let extract_scan_predicates = |scan: &LogicalPlan,
                                           partition_columns: &[String]|
             -> (Vec<PartitionExpr>, Vec<PartitionExpr>) {
                let expressions = PredicateExtractor::extract_partition_expressions(
                    scan,
                    partition_columns,
                )
                .unwrap_or_else(|err| {
                    debug!("Failed to extract partition predicates for table {table_name}: {err}");
                    Vec::new()
                });
                let equalities = if expressions.is_empty() || skip_hash_inference {
                    Vec::new()
                } else {
                    PredicateExtractor::extract_scan_equalities(scan, partition_columns)
                };
                (expressions, equalities)
            };
            let scan_predicates = if partition_columns.is_empty() {
                vec![(Vec::new(), Vec::new())]
            } else if regional_pair.is_some() {
                match regional_pair_scans(logical_plan) {
                    Some(scans) => scans
                        .iter()
                        .map(|scan| extract_scan_predicates(scan, &partition_columns))
                        .collect::<Vec<_>>(),
                    None => {
                        debug!(
                            "Failed to locate the paired scans for table {table_name}, using all regions"
                        );
                        break 'pruning all_regions;
                    }
                }
            } else {
                vec![extract_scan_predicates(logical_plan, &partition_columns)]
            };

            if missing_partition_expr_mixed
                || (scan_predicates
                    .iter()
                    .all(|(expressions, _)| expressions.is_empty())
                    && (!partitioned_by_table_id || all_regions.len() == 1))
                || (regional_pair.is_some()
                    && (single_region
                        || scan_predicates
                            .iter()
                            .any(|(expressions, _)| expressions.is_empty())))
            {
                break 'pruning all_regions;
            }

            // Reuse the partition info cache. Region pruning reads already-parsed
            // expressions from it instead of re-parsing every route on each plan.
            let partition_info = match self
                .partition_rule_manager
                .find_physical_partition_info(table_info.table_id())
                .await
            {
                Ok(info) => info,
                Err(err) => {
                    debug!("Failed to load partitions for table {table_name}: {err}");
                    break 'pruning all_regions;
                }
            };

            let Some(partitions) = partition_info.read_partitions.as_deref() else {
                debug!(
                    "Read partition expressions for table {table_name} are unavailable, using all regions"
                );
                break 'pruning all_regions;
            };

            // The route snapshot used above and the partition cache are loaded
            // independently. If they describe different route versions, pruning
            // could drop regions that exist in `all_regions`, so fall back.
            if partition_info.route_version != physical_table_route.version() {
                debug!(
                    "Cached partition info version {} does not match route version {} for table {table_name}, using all regions",
                    partition_info.route_version,
                    physical_table_route.version()
                );
                break 'pruning all_regions;
            }

            let mut simplified_regions = Vec::new();
            let mut residual_partitions = None;
            if partitioned_by_table_id {
                let Some((regions, residual)) =
                    simplify_metric_partitions(table_info.table_id(), partitions)
                else {
                    debug!("Could not simplify partition rules for table {table_name}");
                    break 'pruning all_regions;
                };
                simplified_regions = regions;
                residual_partitions = Some(residual);
            }

            // Rules that simplify to true impose no constraints on the SQL predicates.
            // Send only the residual rules to the constraint pruner.
            let partitions = residual_partitions.as_deref().unwrap_or(partitions);

            let is_physical_metric_table =
                table_info.meta.engine == METRIC_ENGINE_NAME && table_info.is_physical_table();
            let all_predicates = scan_predicates
                .iter()
                .flat_map(|(expressions, equalities)| expressions.iter().chain(equalities.iter()))
                .collect::<Vec<_>>();
            let column_types = if !partitions.is_empty() && !all_predicates.is_empty() {
                self.partition_column_types_for_pruning(
                    table_name,
                    table_info.as_ref(),
                    physical_table_id,
                    all_predicates.into_iter(),
                )
                .await
            } else {
                None
            };

            // Each scan of a paired plan reads rows selected by its own predicate, so the
            // regions eligible for the pair are the union of the scans' regions. A scan with no
            // constraint keeps every partition.
            let mut regions = simplified_regions;
            for (expressions, equalities) in &scan_predicates {
                if !partitions.is_empty()
                    && !expressions.is_empty()
                    && let Some(column_types) = column_types.as_ref()
                {
                    match ConstraintPruner::prune_regions_with_scan_equalities(
                        expressions,
                        partitions,
                        column_types.clone(),
                        equalities,
                        is_physical_metric_table.then_some(DATA_SCHEMA_TABLE_ID_COLUMN_NAME),
                    ) {
                        Ok(pruned) => regions.extend(pruned),
                        Err(err) => {
                            debug!("Failed to prune partitions for table {table_name}: {err}");
                            regions.extend(partitions.iter().map(|partition| partition.id));
                        }
                    }
                } else {
                    regions.extend(partitions.iter().map(|partition| partition.id));
                }
            }
            regions.sort_unstable();
            regions.dedup();

            debug!(
                "Region pruning for table {table_name}: {} -> {} regions",
                all_regions.len(),
                regions.len()
            );
            regions
        };

        // Cached partitions carry physical region ids. Map them back to the
        // logical table while preserving the RegionNumber. This is idempotent
        // for `all_regions`, which is already built with the logical table id.
        let regions = regions
            .into_iter()
            .map(|region| RegionId::new(table_info.table_id(), region.region_number()))
            .collect::<Vec<_>>();

        // For several regions the proof must use the captured scan.
        let series_disjoint =
            if missing_partition_expr_mixed || (captured_table.is_none() && regions.len() > 1) {
                false
            } else if regional_pair.is_some() {
                // The pair proof covers the full route.
                true
            } else {
                regions_series_disjoint(
                    &self.catalog_manager,
                    &table_info,
                    physical_table_id,
                    &physical_table_route.region_routes,
                    &regions,
                )
                .await
            };
        // Logical metric tables inherit the identity layout of their physical data region.
        let raw_identity = if matches!(logical_plan, LogicalPlan::Extension(extension)
            if extension.node.as_any().is::<promql::extension_plan::RawSeriesSource>())
        {
            let physical = if physical_table_id == table_info.table_id() {
                table_info.clone()
            } else {
                self.catalog_manager
                    .table_info_by_id(physical_table_id)
                    .await
                    .context(CatalogSnafu)?
                    .with_context(|| TableNotFoundSnafu {
                        table: physical_table_id.to_string(),
                    })?
            };
            Some(
                if physical
                    .meta
                    .options
                    .extra_options
                    .get(store_api::mito_engine_options::SST_FORMAT_KEY)
                    .is_some_and(|format| format == "narthex")
                {
                    SeriesIdentityEncoding::MetricId
                } else {
                    SeriesIdentityEncoding::PrimaryKey
                },
            )
        } else {
            None
        };
        Ok(RegionReadPlan {
            raw_identity,
            regions,
            series_disjoint,
            route_layout,
            table_info,
            physical_table_id,
            physical_table_route,
        })
    }

    /// Resolves the partition-column types that are safe to use for region pruning.
    ///
    /// A logical metric table may not contain every physical partition column, either for backward
    /// compatibility or because its physical table was repartitioned after the logical table was
    /// created. Predicate extraction must remain bounded by the logical schema, while pruning
    /// needs the physical datatypes to evaluate route expressions. Any lookup failure or
    /// logical/physical datatype mismatch returns `None`, preserving the current candidate regions.
    async fn partition_column_types_for_pruning<'a>(
        &self,
        table_name: &TableName,
        logical_table_info: &TableInfo,
        physical_table_id: u32,
        partition_expressions: impl Iterator<Item = &'a PartitionExpr>,
    ) -> Option<HashMap<String, ConcreteDataType>> {
        let physical_partition_columns = if physical_table_id == logical_table_info.table_id() {
            partition_column_types(logical_table_info)
        } else {
            match self
                .catalog_manager
                .table_info_by_id(physical_table_id)
                .await
            {
                Ok(Some(physical_table_info)) => {
                    partition_column_types(physical_table_info.as_ref())
                }
                Ok(None) => {
                    debug!(
                        "DistExtensionPlanner: physical table info not found for table {} (id: {})",
                        table_name, physical_table_id
                    );
                    return None;
                }
                Err(err) => {
                    debug!(
                        "DistExtensionPlanner: failed to load physical table info for table {} (id: {}): {}",
                        table_name, physical_table_id, err
                    );
                    return None;
                }
            }
        };
        let physical_column_types = physical_partition_columns
            .into_iter()
            .collect::<HashMap<_, _>>();
        let logical_column_types = partition_column_types(logical_table_info)
            .into_iter()
            .collect::<HashMap<_, _>>();
        let mut predicate_column_names = std::collections::HashSet::new();
        for expression in partition_expressions {
            expression.collect_column_names(&mut predicate_column_names);
        }
        if predicate_column_names
            .iter()
            .any(|name| logical_column_types.get(name) != physical_column_types.get(name))
        {
            debug!(
                "DistExtensionPlanner: logical and physical partition metadata mismatch for table {} (physical id: {})",
                table_name, physical_table_id
            );
            return None;
        }

        Some(physical_column_types)
    }

    /// Input logical plan is analyzed. Thus only call logical optimizer to optimize it.
    fn optimize_input_logical_plan(
        &self,
        session: &dyn Session,
        plan: &LogicalPlan,
    ) -> Result<LogicalPlan> {
        expr_depth::validate_plan(plan)?;
        let session_state = session
            .as_any()
            .downcast_ref::<SessionState>()
            .ok_or_else(|| {
                DataFusionError::Internal(
                    "MergeScan requires a SessionState for logical optimization".to_string(),
                )
            })?;

        session_state
            .optimizer()
            .optimize(plan.clone(), session_state, |_, _| {})
    }
}

#[cfg(any(test, feature = "testing"))]
impl DistExtensionPlanner {
    /// Benchmark-only entry point for measuring distributed region planning.
    ///
    /// This is hidden from the public documentation and only compiled with the
    /// internal `testing` feature.
    #[doc(hidden)]
    pub async fn get_regions_for_benchmark(
        &self,
        table_name: &TableName,
        logical_plan: &LogicalPlan,
    ) -> Result<(Vec<RegionId>, bool)> {
        let regional_route = crate::promql::planner::native::regional_route_on_plan(logical_plan)?;
        self.get_region_plan(table_name, logical_plan, &regional_route)
            .await
            .map(|plan| (plan.regions, plan.series_disjoint))
    }
}

enum SimplifiedPartitionExpr {
    Constant(bool),
    Residual(PartitionExpr),
}

/// Returns unconditional regions and regions with residual partition rules.
/// Incomplete or inconsistent routing rules leave the original route in use.
fn simplify_metric_partitions(
    table_id: TableId,
    partitions: &[PartitionInfo],
) -> Option<(Vec<RegionId>, Vec<PartitionInfo>)> {
    let table_id = Value::UInt32(table_id);
    let hash = IcebergHash::evaluate_value(&table_id).ok()?;
    let mut unconditional = Vec::new();
    let mut residual = Vec::new();
    for partition in partitions {
        let partition_expr = partition.partition_expr.as_deref().cloned()?;
        match simplify_metric_partition_expr(partition_expr, &table_id, &hash)? {
            SimplifiedPartitionExpr::Constant(false) => {}
            SimplifiedPartitionExpr::Constant(true) => unconditional.push(partition.id),
            SimplifiedPartitionExpr::Residual(expr) => residual.push(PartitionInfo {
                id: partition.id,
                partition_expr: Some(Arc::new(expr)),
            }),
        }
    }
    // A complete set of physical rules covers every logical table ID.
    if unconditional.is_empty() && residual.is_empty() {
        return None;
    }
    Some((unconditional, residual))
}

fn simplify_metric_partition_expr(
    expr: PartitionExpr,
    table_id: &Value,
    hash: &Value,
) -> Option<SimplifiedPartitionExpr> {
    use SimplifiedPartitionExpr::{Constant, Residual};

    // Route deserialization canonicalizes comparisons to dimension op literal.
    match (expr.op, *expr.lhs, *expr.rhs) {
        (op @ (RestrictedOp::And | RestrictedOp::Or), Operand::Expr(lhs), Operand::Expr(rhs)) => {
            let lhs = simplify_metric_partition_expr(lhs, table_id, hash)?;
            let rhs = simplify_metric_partition_expr(rhs, table_id, hash)?;
            let absorbing = op == RestrictedOp::Or;
            match (lhs, rhs) {
                (Constant(lhs), Constant(rhs)) => {
                    Some(Constant(if absorbing { lhs || rhs } else { lhs && rhs }))
                }
                (Constant(value), residual) | (residual, Constant(value)) => {
                    Some(if value == absorbing {
                        Constant(value)
                    } else {
                        residual
                    })
                }
                (Residual(lhs), Residual(rhs)) => Some(Residual(PartitionExpr {
                    lhs: Box::new(Operand::Expr(lhs)),
                    op,
                    rhs: Box::new(Operand::Expr(rhs)),
                })),
            }
        }
        (RestrictedOp::And | RestrictedOp::Or, _, _) => None,
        (op, dimension @ (Operand::Column(_) | Operand::IcebergHash(_)), Operand::Value(bound)) => {
            let known = match &dimension {
                Operand::Column(name) if name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME => table_id,
                Operand::IcebergHash(function)
                    if function.column() == DATA_SCHEMA_TABLE_ID_COLUMN_NAME =>
                {
                    hash
                }
                _ => return Some(Residual(PartitionExpr::new(dimension, op, bound.into()))),
            };

            // DDL types the bound to the dimension. Partition routing orders NULL
            // before non-NULL values. A mismatched bound cannot safely be folded.
            if !matches!(bound, Value::Null) && known.data_type() != bound.data_type() {
                return None;
            }
            let matches = partition_comparison_matches(&op, known.cmp(&bound))?;
            Some(Constant(matches))
        }
        _ => None,
    }
}

/// Checks all regions of the table, so the proof holds for any regions physical planning selects
/// unless the table is repartitioned in between; physical planning and execution separately
/// recheck that the route layout still matches the captured scan.
///
/// Returns the physical table id and route snapshot the proof used, so callers can take their
/// routing evidence from the same snapshot.
pub(crate) async fn table_series_disjoint(
    catalog_manager: &CatalogManagerRef,
    partition_rule_manager: &PartitionRuleManagerRef,
    table_info: &TableInfoRef,
) -> Option<(TableId, Arc<PhysicalTableRouteValue>)> {
    let Ok((physical_table_id, route)) = partition_rule_manager
        .find_physical_table_route_with_id(table_info.table_id())
        .await
    else {
        return None;
    };
    let regions = route
        .region_routes
        .iter()
        .map(|route| RegionId::new(table_info.table_id(), route.region.id.region_number()))
        .collect::<Vec<_>>();
    let disjoint = regions_series_disjoint(
        catalog_manager,
        table_info,
        physical_table_id,
        &route.region_routes,
        &regions,
    )
    .await;
    disjoint.then_some((physical_table_id, route))
}

/// The proof uses the physical table's metadata, not a logical metric table's possibly incomplete
/// partition columns.
async fn regions_series_disjoint(
    catalog_manager: &CatalogManagerRef,
    table_info: &TableInfoRef,
    physical_table_id: TableId,
    routes: &[common_meta::rpc::router::RegionRoute],
    regions: &[RegionId],
) -> bool {
    if regions.len() <= 1 {
        return true;
    }
    let physical_info = if physical_table_id == table_info.table_id() {
        Some(table_info.clone())
    } else {
        catalog_manager
            .table_info_by_id(physical_table_id)
            .await
            .ok()
            .flatten()
    };
    physical_info.is_some_and(|info| physical_regions_disjoint(&info, routes, regions))
}

/// Prove that every physical routing column belongs to the complete raw primary key.
/// Unknown indices, missing route expressions, or route columns not represented in physical
/// partition metadata cannot establish disjointness. Reserved-looking names have no special status.
/// Nor can a staging route: repartition publishes the target rule on it while the region may still
/// serve rows laid out by the previous rule.
fn physical_regions_disjoint(
    table_info: &TableInfo,
    routes: &[common_meta::rpc::router::RegionRoute],
    regions: &[RegionId],
) -> bool {
    let columns = table_info.meta.schema.column_schemas();
    let partition_keys = &table_info.meta.partition_key_indices;
    // Routing by any nonempty subset of the complete key keeps equal complete keys together.
    // The reverse inclusion is not required: (host, rack) partitioned by host is disjoint.
    if partition_keys.is_empty()
        || table_info.meta.primary_key_indices.is_empty()
        || partition_keys.iter().any(|index| {
            columns.get(*index).is_none_or(|column| {
                column.is_time_index() || !table_info.meta.primary_key_indices.contains(index)
            })
        })
        || table_info
            .meta
            .primary_key_indices
            .iter()
            .any(|index| columns.get(*index).is_none())
    {
        return false;
    }
    let partition_names = partition_keys
        .iter()
        .map(|index| columns[*index].name.as_str())
        .collect::<std::collections::HashSet<_>>();
    // `None` marks a region number with more than one route.
    let mut routes_by_number = std::collections::HashMap::with_capacity(routes.len());
    for route in routes {
        routes_by_number
            .entry(route.region.id.region_number())
            .and_modify(|slot| *slot = None)
            .or_insert(Some(route));
    }
    for region in regions {
        let Some(Some(route)) = routes_by_number.get(&region.region_number()) else {
            return false;
        };
        if route.is_leader_staging() {
            return false;
        }
        let Ok(Some(expression)) = PartitionExpr::from_json_str(&route.region.partition_expr())
        else {
            return false;
        };
        let mut names = std::collections::HashSet::new();
        expression.collect_column_names(&mut names);
        if names.is_empty()
            || names
                .iter()
                .any(|name| !partition_names.contains(name.as_str()))
        {
            return false;
        }
    }
    true
}

/// Whether the complete physical route has exactly one region, which owns every row.
pub(crate) fn physical_route_single_region(
    physical_table_id: TableId,
    routes: &[RegionRoute],
) -> bool {
    let [route] = routes else {
        return false;
    };
    route.region.id.table_id() == physical_table_id
}

/// Whether the complete physical route routes every row by the table's partition keys alone.
///
/// Every route of the full route list must belong to the physical table, be unique, non-staging,
/// parseable and reference only the partition keys. Selected or pruned regions do not narrow the
/// check.
fn physical_route_routed_by_keys(
    table_info: &TableInfo,
    physical_table_id: TableId,
    routes: &[RegionRoute],
) -> bool {
    if routes.is_empty() {
        return false;
    }
    let mut regions = Vec::with_capacity(routes.len());
    for route in routes {
        if route.region.id.table_id() != physical_table_id {
            return false;
        }
        regions.push(route.region.id);
    }
    physical_regions_disjoint(table_info, routes, &regions)
}

fn partition_column_types(table_info: &TableInfo) -> Vec<(String, ConcreteDataType)> {
    table_info
        .meta
        .partition_columns()
        .map(|column| (column.name.clone(), column.data_type.clone()))
        .collect()
}

/// Extract the scan name and captured table identity from a logical plan.
#[derive(Default)]
struct TableScanExtractor {
    pub table_name: Option<TableName>,
    captured_table: Option<TableRef>,
}

impl TreeNodeVisitor<'_> for TableScanExtractor {
    type Node = LogicalPlan;

    fn f_down(&mut self, node: &Self::Node) -> Result<TreeNodeRecursion> {
        match node {
            LogicalPlan::TableScan(scan) => {
                if let Some(source) = scan.source.downcast_ref::<DefaultTableSource>()
                    && let Some(provider) = source
                        .table_provider
                        .downcast_ref::<DfTableProviderAdapter>()
                {
                    if provider.table().table_type() == TableType::Base {
                        self.captured_table = Some(provider.table());
                        let info = provider.table().table_info();
                        self.table_name = Some(TableName::new(
                            info.catalog_name.clone(),
                            info.schema_name.clone(),
                            info.name.clone(),
                        ));
                    }
                    return Ok(TreeNodeRecursion::Stop);
                }
                match &scan.table_name {
                    TableReference::Full {
                        catalog,
                        schema,
                        table,
                    } => {
                        self.table_name = Some(TableName::new(
                            catalog.to_string(),
                            schema.to_string(),
                            table.to_string(),
                        ));
                        Ok(TreeNodeRecursion::Stop)
                    }
                    // TODO(ruihang): Maybe the following two cases should not be valid
                    TableReference::Partial { schema, table } => {
                        self.table_name = Some(TableName::new(
                            DEFAULT_CATALOG_NAME.to_string(),
                            schema.to_string(),
                            table.to_string(),
                        ));
                        Ok(TreeNodeRecursion::Stop)
                    }
                    TableReference::Bare { table } => {
                        self.table_name = Some(TableName::new(
                            DEFAULT_CATALOG_NAME.to_string(),
                            DEFAULT_SCHEMA_NAME.to_string(),
                            table.to_string(),
                        ));
                        Ok(TreeNodeRecursion::Stop)
                    }
                }
            }
            _ => Ok(TreeNodeRecursion::Continue),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::{Duration, UNIX_EPOCH};

    use api::v1::region::{RemoteDynFilterUnregister, RemoteDynFilterUpdate};
    use async_trait::async_trait;
    use catalog::memory::MemoryCatalogManager;
    use catalog::{CatalogManagerRef, RegisterTableRequest};
    use common_catalog::consts::{DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME};
    use common_error::ext::ErrorExt;
    use common_error::status_code::StatusCode;
    use common_meta::cache::new_table_route_cache;
    use common_meta::key::TableMetadataManager;
    use common_meta::key::table_route::TableRouteValue;
    use common_meta::kv_backend::memory::MemoryKvBackend;
    use common_meta::rpc::router::{Region, RegionRoute};
    use common_query::request::QueryRequest;
    use common_recordbatch::SendableRecordBatchStream;
    use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field};
    use datafusion::common::{DFSchema, DFSchemaRef};
    use datafusion::datasource::DefaultTableSource;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
    use datafusion_expr::{Extension, LogicalPlan, LogicalPlanBuilder, col as df_col, lit};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use datatypes::series::SeriesOrdering;
    use datatypes::series::samples::{FieldSpec, SeriesSchema};
    use datatypes::value::Value;
    use moka::future::CacheBuilder;
    use partition::cache::{CachedPartitionInfo, PhysicalPartitionInfo, new_partition_info_cache};
    use partition::expr::{Operand, PartitionExpr, RestrictedOp, col as partition_col};
    use partition::function::IcebergHash;
    use partition::manager::{PartitionInfo, PartitionRuleManager};
    use promql::extension_plan::{FieldKind, FusedSeries, FusedSeriesBinding};
    use promql_parser::parser;
    use session::ReadPreference;
    use store_api::metric_engine_consts::{
        DATA_SCHEMA_TABLE_ID_COLUMN_NAME, DATA_SCHEMA_TSID_COLUMN_NAME, METRIC_ENGINE_NAME,
        PHYSICAL_TABLE_METADATA_KEY,
    };
    use store_api::storage::RegionId;
    use table::dist_table::DistTable;
    use table::metadata::{TableInfo, TableInfoBuilder, TableMeta, TableType};
    use table::table::PartitionRules;
    use table::table::adapter::DfTableProviderAdapter;
    use table::table_name::TableName;
    use table::test_util::EmptyTable;

    use datafusion_expr::JoinType;

    use super::{
        DistExtensionPlanner, physical_regions_disjoint, physical_route_routed_by_keys,
        routes_match_partition_layout,
    };
    use crate::dist_plan::predicate_extractor::MAX_IN_LIST_VALUES;
    use crate::dist_plan::{MaterializeBroadcastJoin, MaterializedInput, MergeScanExec};
    use crate::promql::native_compile::{compile_selectors, statement_grid};
    use crate::region_query::{RegionQueryHandler, RegionQueryTarget};

    const LOGICAL_TABLE_ID: u32 = 1024;
    const PHYSICAL_TABLE_ID: u32 = 2048;

    struct PlannerTestFixture {
        planner: DistExtensionPlanner,
        logical_source: Arc<DefaultTableSource>,
        physical_source: Arc<DefaultTableSource>,
        table_name: TableName,
    }

    struct UnusedRegionQueryHandler;

    #[async_trait]
    impl RegionQueryHandler for UnusedRegionQueryHandler {
        async fn select_target(
            &self,
            _read_preference: ReadPreference,
            _region_id: RegionId,
        ) -> crate::error::Result<RegionQueryTarget> {
            unreachable!("get_regions does not select region query targets")
        }

        async fn do_get(
            &self,
            _target: &RegionQueryTarget,
            _request: QueryRequest,
        ) -> crate::error::Result<SendableRecordBatchStream> {
            unreachable!("get_regions does not query regions")
        }

        async fn handle_remote_dyn_filter_update(
            &self,
            _target: &RegionQueryTarget,
            _query_id: String,
            _update: RemoteDynFilterUpdate,
        ) -> crate::error::Result<()> {
            unreachable!("get_regions does not update dynamic filters")
        }

        async fn handle_remote_dyn_filter_unregister(
            &self,
            _target: &RegionQueryTarget,
            _query_id: String,
            _unregister: RemoteDynFilterUnregister,
        ) -> crate::error::Result<()> {
            unreachable!("get_regions does not unregister dynamic filters")
        }
    }

    fn table_info(
        table_id: u32,
        name: &str,
        columns: &[&str],
        partition_keys: Vec<usize>,
    ) -> TableInfo {
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|name| {
                    if *name == DATA_SCHEMA_TABLE_ID_COLUMN_NAME {
                        ColumnSchema::new(*name, ConcreteDataType::uint32_datatype(), false)
                    } else if *name == DATA_SCHEMA_TSID_COLUMN_NAME {
                        ColumnSchema::new(*name, ConcreteDataType::uint64_datatype(), false)
                    } else {
                        ColumnSchema::new(*name, ConcreteDataType::string_datatype(), true)
                    }
                })
                .collect(),
        ));
        let meta = TableMeta {
            schema,
            primary_key_indices: vec![],
            value_indices: vec![],
            engine: METRIC_ENGINE_NAME.to_string(),
            next_column_id: columns.len() as u32,
            options: Default::default(),
            created_on: Default::default(),
            updated_on: Default::default(),
            partition_key_indices: partition_keys,
            column_ids: (0..columns.len() as u32).collect(),
        };
        TableInfoBuilder::default()
            .table_id(table_id)
            .table_version(0)
            .name(name.to_string())
            .catalog_name(DEFAULT_CATALOG_NAME.to_string())
            .schema_name(DEFAULT_SCHEMA_NAME.to_string())
            .desc(None)
            .table_type(TableType::Base)
            .meta(meta)
            .build()
            .unwrap()
    }

    fn region_route(region_number: u32, expression: Option<PartitionExpr>) -> RegionRoute {
        RegionRoute {
            region: Region {
                id: RegionId::new(PHYSICAL_TABLE_ID, region_number),
                partition_expr: expression
                    .map(|expression| expression.as_json_str().unwrap())
                    .unwrap_or_default(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    async fn planner_and_plan(
        physical_partition_keys: Vec<usize>,
        expressions: Vec<Option<PartitionExpr>>,
    ) -> (DistExtensionPlanner, LogicalPlan, TableName) {
        let (planner, table_source, table_name) =
            planner_and_source(&["host"], physical_partition_keys, expressions).await;
        (planner, filtered_probe_plan(table_source), table_name)
    }

    async fn planner_and_plan_for_routes(
        physical_partition_keys: Vec<usize>,
        routes: Vec<RegionRoute>,
    ) -> (DistExtensionPlanner, LogicalPlan, TableName) {
        let (planner, table_source, table_name) =
            planner_and_source_for_routes(&["host"], physical_partition_keys, routes).await;
        (planner, filtered_probe_plan(table_source), table_name)
    }

    async fn planner_and_plan_for_routes_with_partition_cache(
        physical_partition_keys: Vec<usize>,
        table_route: TableRouteValue,
        stale_partition_cache: Option<PhysicalPartitionInfo>,
    ) -> (DistExtensionPlanner, LogicalPlan, TableName) {
        let PlannerTestFixture {
            planner,
            logical_source: table_source,
            table_name,
            ..
        } = planner_and_source_for_routes_with_partition_cache(
            &["host"],
            physical_partition_keys,
            table_route,
            stale_partition_cache,
            None,
        )
        .await;
        (planner, filtered_probe_plan(table_source), table_name)
    }

    /// The probe plan of the fixture: a filter on the logical partition column.
    fn filtered_probe_plan(table_source: Arc<DefaultTableSource>) -> LogicalPlan {
        LogicalPlanBuilder::scan_with_filters("logical", table_source, None, vec![])
            .unwrap()
            .filter(df_col("host").eq(lit("a")))
            .unwrap()
            .build()
            .unwrap()
    }

    async fn planner_and_source(
        logical_columns: &[&str],
        physical_partition_keys: Vec<usize>,
        expressions: Vec<Option<PartitionExpr>>,
    ) -> (DistExtensionPlanner, Arc<DefaultTableSource>, TableName) {
        let routes = expressions
            .into_iter()
            .enumerate()
            .map(|(index, expression)| region_route(index as u32 + 1, expression))
            .collect();
        planner_and_source_for_routes(logical_columns, physical_partition_keys, routes).await
    }

    async fn planner_and_source_for_routes(
        logical_columns: &[&str],
        physical_partition_keys: Vec<usize>,
        routes: Vec<RegionRoute>,
    ) -> (DistExtensionPlanner, Arc<DefaultTableSource>, TableName) {
        let PlannerTestFixture {
            planner,
            logical_source: source,
            table_name,
            ..
        } = planner_and_source_for_routes_with_partition_cache(
            logical_columns,
            physical_partition_keys,
            TableRouteValue::physical(routes),
            None,
            None,
        )
        .await;
        (planner, source, table_name)
    }

    async fn planner_and_source_for_routes_with_partition_cache(
        logical_columns: &[&str],
        physical_partition_keys: Vec<usize>,
        table_route: TableRouteValue,
        stale_partition_cache: Option<PhysicalPartitionInfo>,
        format: Option<&str>,
    ) -> PlannerTestFixture {
        let mut physical_info = table_info(
            PHYSICAL_TABLE_ID,
            "physical",
            &[
                "host",
                "rack",
                DATA_SCHEMA_TABLE_ID_COLUMN_NAME,
                DATA_SCHEMA_TSID_COLUMN_NAME,
            ],
            physical_partition_keys,
        );
        physical_info
            .meta
            .options
            .extra_options
            .insert(PHYSICAL_TABLE_METADATA_KEY.to_string(), String::new());
        if let Some(format) = format {
            physical_info
                .meta
                .options
                .extra_options
                .insert("sst_format".into(), format.into());
        }
        let logical_partition_keys = physical_info
            .meta
            .partition_column_names()
            .filter_map(|name| {
                logical_columns
                    .iter()
                    .position(|column| *column == name.as_str())
            })
            .collect();
        let logical_info = table_info(
            LOGICAL_TABLE_ID,
            "logical",
            logical_columns,
            logical_partition_keys,
        );
        let hidden_columns: Vec<_> = physical_info
            .meta
            .partition_column_names()
            .filter(|name| {
                logical_info
                    .meta
                    .schema
                    .column_index_by_name(name)
                    .is_none()
            })
            .cloned()
            .collect();
        let partition_rules = (!hidden_columns.is_empty()).then_some(PartitionRules {
            extra_phy_cols_not_in_logical_table: hidden_columns,
        });
        let logical_table =
            DistTable::table_partitioned(Arc::new(logical_info.clone()), partition_rules);
        let physical_table = EmptyTable::from_table_info(&physical_info);
        let catalog_manager = MemoryCatalogManager::with_default_setup();
        for table in [&logical_table, &physical_table] {
            let info = table.table_info();
            catalog_manager
                .register_table_sync(RegisterTableRequest {
                    catalog: info.catalog_name.clone(),
                    schema: info.schema_name.clone(),
                    table_name: info.name.clone(),
                    table_id: info.table_id(),
                    table: table.clone(),
                })
                .unwrap();
        }

        let backend = Arc::new(MemoryKvBackend::default());
        let metadata_manager = TableMetadataManager::new(backend.clone());
        metadata_manager
            .create_table_metadata(physical_info, table_route, HashMap::new())
            .await
            .unwrap();
        metadata_manager
            .create_table_metadata(
                logical_info,
                TableRouteValue::logical(PHYSICAL_TABLE_ID),
                HashMap::new(),
            )
            .await
            .unwrap();

        let table_route_cache = Arc::new(new_table_route_cache(
            "planner-test-routes".to_string(),
            CacheBuilder::new(16).build(),
            backend.clone(),
        ));
        let raw_partition_info_cache = CacheBuilder::new(16).build();
        let partition_info_cache = Arc::new(new_partition_info_cache(
            "planner-test-partitions".to_string(),
            raw_partition_info_cache.clone(),
            table_route_cache.clone(),
        ));
        let partition_rule_manager = Arc::new(PartitionRuleManager::new(
            backend,
            table_route_cache,
            partition_info_cache,
        ));
        let (resolved_physical_id, physical_route) = partition_rule_manager
            .find_physical_table_route_with_id(PHYSICAL_TABLE_ID)
            .await
            .unwrap();
        assert_eq!(PHYSICAL_TABLE_ID, resolved_physical_id);
        let (resolved_logical_id, logical_route) = partition_rule_manager
            .find_physical_table_route_with_id(LOGICAL_TABLE_ID)
            .await
            .unwrap();
        assert_eq!(PHYSICAL_TABLE_ID, resolved_logical_id);
        assert_eq!(physical_route.region_routes, logical_route.region_routes);

        if let Some(stale) = stale_partition_cache {
            // The test container has epoch 0 and has not been invalidated.
            raw_partition_info_cache
                .insert(
                    (0, PHYSICAL_TABLE_ID),
                    CachedPartitionInfo::Physical(Arc::new(stale), Default::default()),
                )
                .await;
        }

        let catalog_manager: CatalogManagerRef = catalog_manager;
        let planner = DistExtensionPlanner::new(
            catalog_manager,
            partition_rule_manager,
            Arc::new(UnusedRegionQueryHandler),
            false,
        );
        let table_source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(logical_table),
        )));
        let physical_source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(physical_table),
        )));
        PlannerTestFixture {
            planner,
            logical_source: table_source,
            physical_source,
            table_name: TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "logical"),
        }
    }

    async fn pair_planner_and_source(
        routes: Vec<RegionRoute>,
    ) -> (DistExtensionPlanner, Arc<DefaultTableSource>, TableName) {
        let mut info = table_info(PHYSICAL_TABLE_ID, "pair", &["host", "rack"], vec![0, 1]);
        info.meta.schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new("rack", ConcreteDataType::string_datatype(), false),
        ]));
        info.meta.primary_key_indices = vec![0, 1];
        let table = EmptyTable::from_table_info(&info);
        let catalog_manager = MemoryCatalogManager::with_default_setup();
        let registered = table.table_info();
        catalog_manager
            .register_table_sync(RegisterTableRequest {
                catalog: registered.catalog_name.clone(),
                schema: registered.schema_name.clone(),
                table_name: registered.name.clone(),
                table_id: registered.table_id(),
                table: table.clone(),
            })
            .unwrap();
        let backend = Arc::new(MemoryKvBackend::default());
        let metadata_manager = TableMetadataManager::new(backend.clone());
        metadata_manager
            .create_table_metadata(info, TableRouteValue::physical(routes), HashMap::new())
            .await
            .unwrap();
        let table_route_cache = Arc::new(new_table_route_cache(
            "planner-pair-test-routes".to_string(),
            CacheBuilder::new(16).build(),
            backend.clone(),
        ));
        let raw_partition_info_cache = CacheBuilder::new(16).build();
        let partition_info_cache = Arc::new(new_partition_info_cache(
            "planner-pair-test-partitions".to_string(),
            raw_partition_info_cache,
            table_route_cache.clone(),
        ));
        let partition_rule_manager = Arc::new(PartitionRuleManager::new(
            backend,
            table_route_cache,
            partition_info_cache,
        ));
        let planner = DistExtensionPlanner::new(
            catalog_manager,
            partition_rule_manager,
            Arc::new(UnusedRegionQueryHandler),
            false,
        );
        let source = Arc::new(DefaultTableSource::new(Arc::new(
            DfTableProviderAdapter::new(table),
        )));
        (
            planner,
            source,
            TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "pair"),
        )
    }

    fn pair_scan(
        source: Arc<DefaultTableSource>,
        filters: Vec<datafusion_expr::Expr>,
    ) -> LogicalPlan {
        LogicalPlanBuilder::scan_with_filters("pair", source, None, filters)
            .unwrap()
            .build()
            .unwrap()
    }

    fn fused_pair_plan(left: LogicalPlan, right: LogicalPlan) -> LogicalPlan {
        let statement = promql_parser::parser::EvalStmt {
            expr: parser::parse(r#"pair{host="a"} + pair{host="a"}"#).unwrap(),
            start: UNIX_EPOCH,
            end: UNIX_EPOCH
                .checked_add(Duration::from_secs(100_000))
                .unwrap(),
            interval: Duration::from_secs(5),
            lookback_delta: Duration::from_secs(1),
        };
        let series_schema = Arc::new(SeriesSchema {
            fields: Arc::from([FieldSpec { name: "v0".into() }]),
            eval_grid: None,
        });
        let tree = compile_selectors(
            &statement,
            &|_| Ok(Arc::clone(&series_schema)),
            SeriesOrdering::Contiguous,
            Some(FieldKind::Float),
        )
        .unwrap()
        .tree;
        let binding = FusedSeriesBinding {
            grid: statement_grid(&statement).unwrap(),
            time_index: "ts".to_string(),
            tags: vec!["host".to_string(), "rack".to_string()],
            metric_name: Some(Arc::from("pair")),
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
                    Arc::from(r#"pair{host="a"} + pair{host="a"}"#),
                    tree,
                    binding,
                    vec![left, right],
                    output_schema,
                )
                .unwrap(),
            ),
        })
    }

    fn physical_partition_expressions() -> Vec<Option<PartitionExpr>> {
        vec![
            Some(partition_col("host").lt(Value::String("m".into()))),
            Some(
                partition_col("host")
                    .gt_eq(Value::String("m".into()))
                    .and(partition_col("rack").lt(Value::String("n".into()))),
            ),
            Some(
                partition_col("host")
                    .gt_eq(Value::String("m".into()))
                    .and(partition_col("rack").gt_eq(Value::String("n".into()))),
            ),
        ]
    }

    #[tokio::test]
    async fn raw_identity_uses_physical_table_format() {
        use datatypes::series::frame::SeriesIdentityEncoding;
        use promql::extension_plan::RawSeriesSource;
        for (format, expected) in [
            (None, SeriesIdentityEncoding::PrimaryKey),
            (Some("narthex"), SeriesIdentityEncoding::MetricId),
        ] {
            let PlannerTestFixture {
                planner,
                logical_source: source,
                table_name: name,
                ..
            } = planner_and_source_for_routes_with_partition_cache(
                &["host"],
                vec![0],
                TableRouteValue::physical(vec![region_route(1, None)]),
                None,
                format,
            )
            .await;
            let raw = RawSeriesSource::try_new(
                Arc::from("logical"),
                vec!["host".into()],
                vec!["value".into()],
                filtered_probe_plan(source),
            )
            .unwrap();
            let plan = LogicalPlan::Extension(datafusion_expr::Extension {
                node: Arc::new(raw),
            });
            let regional_route =
                crate::promql::planner::native::regional_route_on_plan(&plan).unwrap();
            let route = planner
                .get_region_plan(&name, &plan, &regional_route)
                .await
                .unwrap();
            assert_eq!(route.raw_identity, Some(expected));
        }
    }

    #[tokio::test]
    async fn range_pruning_ignores_filters_above_projection_or_limit() {
        let (planner, source, table_name) = planner_and_source(
            &["host", "rack"],
            vec![0, 1],
            physical_partition_expressions(),
        )
        .await;
        let scan = LogicalPlanBuilder::scan("logical", source, None).unwrap();
        let renamed = scan
            .clone()
            .project(vec![df_col("rack").alias("host")])
            .unwrap();
        let limited = scan.limit(0, Some(1)).unwrap();

        for input in [renamed, limited] {
            let plan = input
                .filter(df_col("host").eq(lit("zzz")))
                .unwrap()
                .build()
                .unwrap();
            let (regions, _) = planner.get_regions(&table_name, &plan).await.unwrap();
            assert_all_logical_regions(regions);
        }
    }

    #[tokio::test]
    async fn range_pruning_keeps_inner_filter_below_projection_and_limit() {
        let (planner, source, table_name) = planner_and_source(
            &["host", "rack"],
            vec![0, 1],
            physical_partition_expressions(),
        )
        .await;
        // Only the inner host = 'a' constrains the partition key. The outer host is rack.
        let plan = LogicalPlanBuilder::from(filtered_probe_plan(source))
            .project(vec![df_col("rack").alias("host")])
            .unwrap()
            .limit(0, Some(1))
            .unwrap()
            .filter(df_col("host").eq(lit("zzz")))
            .unwrap()
            .build()
            .unwrap();

        let (regions, _) = planner.get_regions(&table_name, &plan).await.unwrap();
        assert_eq!(regions, vec![RegionId::new(LOGICAL_TABLE_ID, 1)]);
    }

    #[tokio::test]
    async fn range_pruning_keeps_scan_filters_below_fetch() {
        let (planner, source, table_name) =
            planner_and_source(&["host"], vec![0, 1], physical_partition_expressions()).await;
        let plan = LogicalPlanBuilder::scan_with_filters_fetch(
            "logical",
            source,
            None,
            vec![df_col("host").eq(lit("a"))],
            Some(1),
        )
        .unwrap()
        .filter(df_col("host").eq(lit("zzz")))
        .unwrap()
        .build()
        .unwrap();

        let (regions, _) = planner.get_regions(&table_name, &plan).await.unwrap();
        assert_eq!(regions, vec![RegionId::new(LOGICAL_TABLE_ID, 1)]);
    }

    #[tokio::test]
    async fn region_routing_uses_captured_table() {
        let (mut planner, plan, table_name) = planner_and_plan(vec![0], vec![None]).await;
        planner.catalog_manager = MemoryCatalogManager::with_default_setup();
        let (regions, _) = planner.get_regions(&table_name, &plan).await.unwrap();
        assert_eq!(vec![RegionId::new(LOGICAL_TABLE_ID, 1)], regions);
    }

    #[tokio::test]
    async fn logical_table_pruning_uses_physical_partition_datatypes() {
        let (planner, plan, table_name) =
            planner_and_plan(vec![0, 1], physical_partition_expressions()).await;

        let (regions, _) = planner.get_regions(&table_name, &plan).await.unwrap();
        assert_eq!(vec![RegionId::new(LOGICAL_TABLE_ID, 1)], regions);
    }

    fn hash_partition_routes() -> Vec<RegionRoute> {
        let hash = Operand::IcebergHash(IcebergHash::new("host"));
        vec![
            region_route(1, Some(hash.clone().lt(Value::Int32(0)))),
            region_route(
                2,
                Some(
                    hash.clone()
                        .gt_eq(Value::Int32(0))
                        .and(hash.clone().lt(Value::Int32(1_073_741_824))),
                ),
            ),
            region_route(3, Some(hash.gt_eq(Value::Int32(1_073_741_824)))),
        ]
    }

    #[tokio::test]
    async fn hash_pruning_requires_a_scan_local_equality() {
        let (planner, plan, table_name) =
            planner_and_plan_for_routes(vec![0], hash_partition_routes()).await;
        let (mut regions, _) = planner.get_regions(&table_name, &plan).await.unwrap();
        regions.sort();
        assert_eq!(
            regions,
            vec![
                RegionId::new(LOGICAL_TABLE_ID, 1),
                RegionId::new(LOGICAL_TABLE_ID, 2)
            ]
        );

        let scan = plan.inputs()[0];
        let host_eq = df_col("host").eq(lit("a"));
        let with_or = LogicalPlanBuilder::from(scan.clone())
            .filter(host_eq.clone().or(df_col("host").lt(lit("z"))))
            .unwrap()
            .build()
            .unwrap();
        let after_limit = LogicalPlanBuilder::from(scan.clone())
            .limit(0, Some(1))
            .unwrap()
            .filter(host_eq)
            .unwrap()
            .build()
            .unwrap();
        for plan in [with_or, after_limit] {
            let (regions, _) = planner.get_regions(&table_name, &plan).await.unwrap();
            assert_all_logical_regions(regions);
        }
    }

    #[tokio::test]
    async fn hash_pruning_keeps_regions_while_new_bounds_are_staging() {
        let mut routes = hash_partition_routes();
        routes[2].set_leader_staging();
        let (planner, plan, table_name) = planner_and_plan_for_routes(vec![0], routes).await;
        let (regions, _) = planner.get_regions(&table_name, &plan).await.unwrap();
        assert_all_logical_regions(regions);
    }

    #[tokio::test]
    async fn hash_pruning_keeps_default_when_matching_route_ignores_writes() {
        let mut routes = hash_partition_routes();
        routes[2].region.id = RegionId::new(PHYSICAL_TABLE_ID, 0);
        routes[1].set_ignore_all_writes();
        let (planner, plan, table_name) = planner_and_plan_for_routes(vec![0], routes).await;
        let (mut regions, _) = planner.get_regions(&table_name, &plan).await.unwrap();
        regions.sort_unstable();
        assert_eq!(
            vec![
                RegionId::new(LOGICAL_TABLE_ID, 0),
                RegionId::new(LOGICAL_TABLE_ID, 1),
                RegionId::new(LOGICAL_TABLE_ID, 2),
            ],
            regions
        );
    }

    #[tokio::test]
    async fn missing_physical_partition_datatype_falls_back_to_all_logical_regions() {
        let (mut planner, plan, table_name) =
            planner_and_plan(vec![0, 1], physical_partition_expressions()).await;
        // The captured layout still matches the route, but the physical table
        // metadata needed for pruning is gone.
        planner.catalog_manager = MemoryCatalogManager::with_default_setup();

        let (regions, _) = planner.get_regions(&table_name, &plan).await.unwrap();
        assert_all_logical_regions(regions);
    }

    #[tokio::test]
    async fn missing_route_partition_expression_falls_back_to_all_logical_regions() {
        let mut expressions = physical_partition_expressions();
        expressions[1] = None;
        let (planner, plan, table_name) = planner_and_plan(vec![0, 1], expressions).await;

        let (regions, disjoint) = planner.get_regions(&table_name, &plan).await.unwrap();
        assert_all_logical_regions(regions);
        assert!(!disjoint);
    }

    #[tokio::test]
    async fn stale_cached_partition_info_ahead_falls_back_to_all_logical_regions() {
        let routes = physical_partition_expressions()
            .into_iter()
            .enumerate()
            .map(|(index, expression)| region_route(index as u32 + 1, expression))
            .collect();
        let stale = PhysicalPartitionInfo {
            partitions: Vec::new(),
            read_partitions: Some(vec![PartitionInfo {
                id: RegionId::new(PHYSICAL_TABLE_ID, 1),
                partition_expr: Some(Arc::new(
                    partition_col("host").lt(Value::String("m".into())),
                )),
            }]),
            // The fresh route has version 0, so the cache describes the future.
            route_version: 1,
        };
        let (planner, plan, table_name) = planner_and_plan_for_routes_with_partition_cache(
            vec![0, 1],
            TableRouteValue::physical(routes),
            Some(stale),
        )
        .await;

        // The stale entry would prune to region 1 if its version were trusted.
        let (regions, _) = planner.get_regions(&table_name, &plan).await.unwrap();
        assert_all_logical_regions(regions);
    }

    #[tokio::test]
    async fn stale_cached_partition_info_behind_keeps_new_region() {
        let old_routes = vec![region_route(
            1,
            Some(partition_col("host").lt(Value::String("a".into()))),
        )];
        let new_routes = vec![
            region_route(1, Some(partition_col("host").lt(Value::String("a".into())))),
            region_route(
                2,
                Some(partition_col("host").gt_eq(Value::String("a".into()))),
            ),
        ];
        let stale = PhysicalPartitionInfo {
            partitions: Vec::new(),
            read_partitions: Some(vec![PartitionInfo {
                id: RegionId::new(PHYSICAL_TABLE_ID, 1),
                partition_expr: Some(Arc::new(
                    partition_col("host").lt(Value::String("a".into())),
                )),
            }]),
            route_version: 0,
        };
        // Advancing the live route to version 1 adds the second region, while
        // the cached view still describes the old one-region route.
        let table_route = TableRouteValue::physical(old_routes)
            .update(new_routes)
            .unwrap();
        let (planner, plan, table_name) =
            planner_and_plan_for_routes_with_partition_cache(vec![0], table_route, Some(stale))
                .await;

        // `host = "a"` only matches the newly added region. The version guard
        // must scan it instead of trusting the stale cache.
        let (mut regions, _) = planner.get_regions(&table_name, &plan).await.unwrap();
        regions.sort_unstable();
        assert_eq!(
            regions,
            vec![
                RegionId::new(LOGICAL_TABLE_ID, 1),
                RegionId::new(LOGICAL_TABLE_ID, 2)
            ]
        );
    }

    #[tokio::test]
    async fn route_using_a_column_outside_the_captured_layout_is_request_outdated() {
        // The captured table describes tag partitioning while the newer route
        // contains rules for __table_id.
        let id = partition_col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
        let bound = Value::UInt32(LOGICAL_TABLE_ID);
        for tag_keys in [vec![0], vec![0, 1]] {
            let rules = vec![
                Some(id.clone().lt(bound.clone())),
                Some(id.clone().gt_eq(bound.clone())),
            ];
            let (planner, plan, table) = planner_and_plan(tag_keys, rules).await;
            let error = planner
                .get_regions(&table, plan.inputs()[0])
                .await
                .unwrap_err();
            assert_eq!(
                crate::error::Error::from(error).status_code(),
                StatusCode::RequestOutdated
            );
        }
    }

    #[tokio::test]
    async fn prunes_raw_and_hashed_table_id_without_sql_predicates() {
        let id = Value::UInt32(LOGICAL_TABLE_ID);
        let hash = IcebergHash::evaluate_value(&id).unwrap();
        for (dimension, bound) in [
            (partition_col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME), id),
            (
                Operand::IcebergHash(IcebergHash::new(DATA_SCHEMA_TABLE_ID_COLUMN_NAME)),
                hash,
            ),
        ] {
            let rules = vec![
                Some(dimension.clone().lt(bound.clone())),
                Some(dimension.gt_eq(bound)),
            ];
            let (planner, plan, table) = planner_and_plan(vec![2], rules).await;
            let (regions, _) = planner.get_regions(&table, plan.inputs()[0]).await.unwrap();
            assert_eq!(regions, vec![RegionId::new(LOGICAL_TABLE_ID, 2)]);
        }
    }

    #[tokio::test]
    async fn metric_physical_table_scan_prunes_table_id_hash_equalities() {
        let id_hashing_to = |range: std::ops::RangeInclusive<i32>| {
            (1025u32..)
                .find(|id| {
                    let hash = IcebergHash::evaluate_value(&Value::UInt32(*id)).unwrap();
                    matches!(hash, Value::Int32(hash) if range.contains(&hash))
                })
                .unwrap()
        };
        let in_13 = id_hashing_to(i32::MIN..=-1);
        let in_12 = id_hashing_to(0..=1_073_741_823);
        let in_0 = id_hashing_to(1_073_741_824..=i32::MAX);
        let hash_dim = Operand::IcebergHash(IcebergHash::new(DATA_SCHEMA_TABLE_ID_COLUMN_NAME));
        let routes = vec![
            region_route(13, Some(hash_dim.clone().lt(Value::Int32(0)))),
            region_route(
                12,
                Some(
                    hash_dim
                        .clone()
                        .gt_eq(Value::Int32(0))
                        .and(hash_dim.clone().lt(Value::Int32(1_073_741_824))),
                ),
            ),
            region_route(0, Some(hash_dim.gt_eq(Value::Int32(1_073_741_824)))),
        ];
        let fresh_route = TableRouteValue::physical(routes);
        let PlannerTestFixture {
            planner,
            physical_source: physical,
            ..
        } = planner_and_source_for_routes_with_partition_cache(
            &["host"],
            vec![2, 3],
            fresh_route,
            None,
            None,
        )
        .await;
        let id = || df_col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
        let id_in = |ids: Vec<u32>| id().in_list(ids.into_iter().map(lit).collect(), false);
        for (predicate, expected) in [
            (id().eq(lit(in_12)), vec![12]),
            (id_in(vec![in_12, in_13]), vec![12, 13]),
            // The optimizer turns a short IN list into this form.
            (id().eq(lit(in_12)).or(id().eq(lit(in_13))), vec![12, 13]),
            (id_in(vec![in_0, in_12]), vec![0, 12]),
            (id_in(vec![in_12; MAX_IN_LIST_VALUES]), vec![12]),
            (id_in(vec![in_12; MAX_IN_LIST_VALUES + 1]), vec![0, 12, 13]),
        ] {
            let plan =
                LogicalPlanBuilder::scan_with_filters("physical", physical.clone(), None, vec![])
                    .unwrap()
                    .filter(predicate)
                    .unwrap()
                    .build()
                    .unwrap();
            let (mut regions, _) = planner
                .get_regions_for_benchmark(
                    &TableName::new(DEFAULT_CATALOG_NAME, DEFAULT_SCHEMA_NAME, "physical"),
                    &plan,
                )
                .await
                .unwrap();
            regions.sort_unstable();
            let expected = expected
                .into_iter()
                .map(|number| RegionId::new(PHYSICAL_TABLE_ID, number))
                .collect::<Vec<_>>();
            assert_eq!(regions, expected);
        }
    }

    #[tokio::test]
    async fn prunes_mixed_table_id_and_host_rules() {
        let id = partition_col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
        let host = partition_col("host");
        let boundary = Value::UInt32(LOGICAL_TABLE_ID);
        let rules = vec![
            Some(id.clone().lt(boundary.clone())),
            Some(
                id.clone()
                    .gt_eq(boundary.clone())
                    .and(host.clone().lt(Value::String("m".into()))),
            ),
            Some(
                id.gt_eq(boundary)
                    .and(host.gt_eq(Value::String("m".into()))),
            ),
        ];
        let (mut planner, plan, table) = planner_and_plan(vec![0, 2], rules).await;
        let candidates = vec![
            RegionId::new(LOGICAL_TABLE_ID, 2),
            RegionId::new(LOGICAL_TABLE_ID, 3),
        ];
        let (regions, _) = planner.get_regions(&table, plan.inputs()[0]).await.unwrap();
        assert_eq!(regions, candidates);
        let (regions, _) = planner.get_regions(&table, &plan).await.unwrap();
        assert_eq!(regions, vec![RegionId::new(LOGICAL_TABLE_ID, 2)]);

        planner.catalog_manager = MemoryCatalogManager::with_default_setup();
        let (regions, _) = planner.get_regions(&table, &plan).await.unwrap();
        assert_eq!(regions, candidates);
    }

    #[tokio::test]
    async fn folds_or_in_table_id_partition_rule() {
        let id = partition_col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
        let host = partition_col("host");
        for (boundary, expected) in [(LOGICAL_TABLE_ID, 2), (LOGICAL_TABLE_ID + 1, 1)] {
            let boundary = Value::UInt32(boundary);
            let rules = vec![
                Some(PartitionExpr::new(
                    Operand::Expr(id.clone().lt(boundary.clone())),
                    RestrictedOp::Or,
                    Operand::Expr(host.clone().gt_eq(Value::String("m".into()))),
                )),
                Some(
                    id.clone()
                        .gt_eq(boundary)
                        .and(host.clone().lt(Value::String("m".into()))),
                ),
            ];
            let (planner, plan, table) = planner_and_plan(vec![0, 2], rules).await;
            let (regions, _) = planner.get_regions(&table, &plan).await.unwrap();
            assert_eq!(regions, vec![RegionId::new(LOGICAL_TABLE_ID, expected)]);
        }
    }

    #[tokio::test]
    async fn incomplete_table_id_rules_keep_the_full_route() {
        let id = partition_col(DATA_SCHEMA_TABLE_ID_COLUMN_NAME);
        for rule in [
            None,
            Some(id.clone().lt(Value::UInt32(0))),
            Some(id.clone().gt_eq(Value::Int64(0))),
        ] {
            let rules = vec![Some(id.clone().lt(Value::UInt32(LOGICAL_TABLE_ID))), rule];
            let (planner, plan, table) = planner_and_plan(vec![2], rules).await;
            let (regions, _) = planner.get_regions(&table, plan.inputs()[0]).await.unwrap();
            assert_eq!(
                regions,
                vec![
                    RegionId::new(LOGICAL_TABLE_ID, 1),
                    RegionId::new(LOGICAL_TABLE_ID, 2)
                ]
            );
        }
    }

    #[test]
    fn route_layout_matches_the_captured_partition_columns() {
        let columns = ["host", "rack"]
            .into_iter()
            .map(str::to_string)
            .collect::<std::collections::BTreeSet<_>>();
        let routes = physical_partition_expressions()
            .into_iter()
            .enumerate()
            .map(|(index, expression)| region_route(index as u32 + 1, expression))
            .collect::<Vec<_>>();
        assert!(routes_match_partition_layout(&columns, &routes));

        let time_routes = vec![
            region_route(
                1,
                Some(partition_col("timestamp").lt(Value::Int64(150_000))),
            ),
            region_route(
                2,
                Some(partition_col("timestamp").gt_eq(Value::Int64(150_000))),
            ),
        ];
        assert!(!routes_match_partition_layout(&columns, &time_routes));
        assert!(!routes_match_partition_layout(
            &std::collections::BTreeSet::new(),
            &time_routes
        ));
        assert!(routes_match_partition_layout(
            &std::collections::BTreeSet::new(),
            &[region_route(1, None)]
        ));
        assert!(routes_match_partition_layout(
            &columns,
            &[region_route(1, None)]
        ));
        assert!(!routes_match_partition_layout(
            &columns,
            &[region_route(1, None), region_route(2, None)]
        ));
        let mut expressions = physical_partition_expressions();
        expressions[1] = None;
        let incomplete = expressions
            .clone()
            .into_iter()
            .enumerate()
            .map(|(index, expression)| region_route(index as u32 + 1, expression))
            .collect::<Vec<_>>();
        assert!(routes_match_partition_layout(&columns, &incomplete));

        let mut incomplete_unknown = expressions;
        incomplete_unknown[2] = Some(partition_col("timestamp").lt(Value::Int64(0)));
        let incomplete_unknown = incomplete_unknown
            .into_iter()
            .enumerate()
            .map(|(index, expression)| region_route(index as u32 + 1, expression))
            .collect::<Vec<_>>();
        assert!(!routes_match_partition_layout(
            &columns,
            &incomplete_unknown
        ));

        let mut legacy = vec![region_route(1, None), region_route(2, None)];
        legacy[0].region.partition_expr = r#"{"Value":{"UInt32":10}}"#.to_string();
        legacy[1].region.partition_expr = r#""MaxValue""#.to_string();
        assert!(routes_match_partition_layout(&columns, &legacy));

        let mut mixed_legacy_missing = legacy.clone();
        mixed_legacy_missing[1].region.partition_expr.clear();
        assert!(!routes_match_partition_layout(
            &columns,
            &mixed_legacy_missing
        ));

        let mut mixed_legacy_expr = legacy.clone();
        mixed_legacy_expr[1] = region_route(
            2,
            Some(partition_col("host").gt_eq(Value::String("m".into()))),
        );
        assert!(!routes_match_partition_layout(&columns, &mixed_legacy_expr));

        let mut malformed_legacy = legacy.clone();
        malformed_legacy[1].region.partition_expr = "{invalid".to_string();
        assert!(!routes_match_partition_layout(&columns, &malformed_legacy));

        let mut duplicate_legacy = legacy.clone();
        duplicate_legacy.push(legacy[0].clone());
        assert!(!routes_match_partition_layout(&columns, &duplicate_legacy));
    }

    #[tokio::test]
    async fn legacy_multi_region_bounds_fall_back_to_all_regions_without_disjoint_proof() {
        let mut routes = vec![region_route(1, None), region_route(2, None)];
        routes[0].region.partition_expr = r#"{"Value":{"UInt32":10}}"#.to_string();
        routes[1].region.partition_expr = r#""MaxValue""#.to_string();
        let (planner, plan, table_name) = planner_and_plan_for_routes(vec![0], routes).await;

        let (mut regions, disjoint) = planner.get_regions(&table_name, &plan).await.unwrap();
        regions.sort_unstable();
        assert_eq!(
            regions,
            vec![
                RegionId::new(LOGICAL_TABLE_ID, 1),
                RegionId::new(LOGICAL_TABLE_ID, 2)
            ]
        );
        assert!(!disjoint);
    }

    #[tokio::test]
    async fn route_layout_change_after_capture_is_request_outdated() {
        // The captured table is partitioned by host while its route partitions
        // by rack, a column the captured layout never described.
        let rack_routes = vec![
            Some(partition_col("rack").lt(Value::String("m".into()))),
            Some(partition_col("rack").gt_eq(Value::String("m".into()))),
        ];
        let (planner, plan, table_name) = planner_and_plan(vec![0], rack_routes).await;
        let error = planner.get_regions(&table_name, &plan).await.unwrap_err();
        assert_eq!(
            crate::error::Error::from(error).status_code(),
            StatusCode::RequestOutdated
        );
    }

    #[test]
    fn disjoint_requires_raw_key_routing_and_valid_unique_routes() {
        let regions = vec![
            RegionId::new(LOGICAL_TABLE_ID, 1),
            RegionId::new(LOGICAL_TABLE_ID, 2),
        ];
        let routes = vec![
            region_route(1, Some(partition_col("host").lt(Value::String("m".into())))),
            region_route(
                2,
                Some(partition_col("host").gt_eq(Value::String("m".into()))),
            ),
        ];
        let mut info = table_info(PHYSICAL_TABLE_ID, "physical", &["host", "rack"], vec![0]);
        info.meta.primary_key_indices = vec![0];
        assert!(physical_regions_disjoint(&info, &routes, &regions));
        info.meta.primary_key_indices = vec![0, 1];
        assert!(physical_regions_disjoint(&info, &routes, &regions));
        info.meta.partition_key_indices = vec![0, 1];
        assert!(physical_regions_disjoint(&info, &routes, &regions));
        info.meta.partition_key_indices = vec![0, 2];
        assert!(!physical_regions_disjoint(&info, &routes, &regions));
        info.meta.partition_key_indices = vec![0];
        info.meta.primary_key_indices = vec![0];
        let mut duplicate = routes.clone();
        duplicate.push(routes[0].clone());
        assert!(!physical_regions_disjoint(&info, &duplicate, &regions));
        let mut staging = routes.clone();
        staging[1].set_leader_staging();
        assert!(!physical_regions_disjoint(&info, &staging, &regions));
        let mut missing = routes.clone();
        missing[1] = region_route(2, None);
        assert!(!physical_regions_disjoint(&info, &missing, &regions));
        let mut unknown = routes.clone();
        unknown[1] = region_route(2, Some(partition_col("rack").lt(Value::String("m".into()))));
        assert!(!physical_regions_disjoint(&info, &unknown, &regions));
        let mut malformed = routes.clone();
        malformed[1].region.partition_expr = "{invalid".into();
        assert!(!physical_regions_disjoint(&info, &malformed, &regions));
        assert!(!physical_regions_disjoint(&info, &routes[..1], &regions));

        info.meta.schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), false),
            ColumnSchema::new(
                "timestamp",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        ]));
        info.meta.partition_key_indices = vec![0, 1];
        info.meta.primary_key_indices = vec![0, 1];
        assert!(!physical_regions_disjoint(&info, &routes, &regions));
    }

    #[test]
    fn regional_pair_route_proof_requires_full_route_by_partition_keys() {
        let host_lt = || partition_col("host").lt(Value::String("m".into()));
        let host_ge = || partition_col("host").gt_eq(Value::String("m".into()));
        let routes = vec![
            region_route(1, Some(host_lt())),
            region_route(2, Some(host_ge())),
        ];
        let mut info = table_info(PHYSICAL_TABLE_ID, "physical", &["host", "zone"], vec![0]);
        info.meta.primary_key_indices = vec![0, 1];
        assert!(physical_route_routed_by_keys(
            &info,
            PHYSICAL_TABLE_ID,
            &routes
        ));

        let mut no_partition = info.clone();
        no_partition.meta.partition_key_indices = vec![];
        assert!(!physical_route_routed_by_keys(
            &no_partition,
            PHYSICAL_TABLE_ID,
            &routes
        ));
        let mut two_partition = info.clone();
        two_partition.meta.partition_key_indices = vec![0, 1];
        assert!(physical_route_routed_by_keys(
            &two_partition,
            PHYSICAL_TABLE_ID,
            &routes
        ));
        let mut duplicate = routes.clone();
        duplicate.push(routes[0].clone());
        assert!(!physical_route_routed_by_keys(
            &info,
            PHYSICAL_TABLE_ID,
            &duplicate
        ));
        let mut staging = routes.clone();
        staging[1].set_leader_staging();
        assert!(!physical_route_routed_by_keys(
            &info,
            PHYSICAL_TABLE_ID,
            &staging
        ));
        let mut missing = routes.clone();
        missing[1] = region_route(2, None);
        assert!(!physical_route_routed_by_keys(
            &info,
            PHYSICAL_TABLE_ID,
            &missing
        ));
        let mut unknown = routes.clone();
        unknown[1] = region_route(2, Some(partition_col("zone").lt(Value::String("m".into()))));
        assert!(!physical_route_routed_by_keys(
            &info,
            PHYSICAL_TABLE_ID,
            &unknown
        ));
        let mut malformed = routes.clone();
        malformed[1].region.partition_expr = "{invalid".into();
        assert!(!physical_route_routed_by_keys(
            &info,
            PHYSICAL_TABLE_ID,
            &malformed
        ));
        let mut wrong_table = routes.clone();
        wrong_table[1].region.id = RegionId::new(LOGICAL_TABLE_ID, 2);
        assert!(!physical_route_routed_by_keys(
            &info,
            PHYSICAL_TABLE_ID,
            &wrong_table
        ));
        let one_route = vec![region_route(1, Some(host_lt()))];
        let mut time_partition = info.clone();
        time_partition.meta.partition_key_indices = vec![2];
        assert!(!physical_route_routed_by_keys(
            &time_partition,
            PHYSICAL_TABLE_ID,
            &one_route
        ));
        assert!(!physical_route_routed_by_keys(
            &info,
            PHYSICAL_TABLE_ID,
            &[]
        ));
    }

    #[tokio::test]
    async fn disjoint_proof_uses_physical_not_logical_metadata() {
        let (planner, plan, table_name) =
            planner_and_plan(vec![0, 1], physical_partition_expressions()).await;
        // The host predicate is selective; one selected region is always disjoint.
        let (regions, disjoint) = planner.get_regions(&table_name, &plan).await.unwrap();
        assert_eq!(regions.len(), 1);
        assert!(disjoint);
        // With no pruning the fixture's physical metadata has no PK, so it cannot prove
        // disjointness even though the logical partition keys name host.
        let LogicalPlan::Filter(filter) = plan else {
            panic!("expected filter")
        };
        let (regions, disjoint) = planner
            .get_regions(&table_name, &filter.input)
            .await
            .unwrap();
        assert_eq!(regions.len(), 3);
        assert!(!disjoint);
    }

    fn pair_routes() -> Vec<RegionRoute> {
        physical_partition_expressions()
            .into_iter()
            .enumerate()
            .map(|(index, expression)| region_route(index as u32 + 1, expression))
            .collect()
    }

    #[tokio::test]
    async fn paired_scans_prune_by_same_host_predicate() {
        let (planner, source, table_name) = pair_planner_and_source(pair_routes()).await;
        let plan = fused_pair_plan(
            pair_scan(source.clone(), vec![df_col("host").eq(lit("a"))]),
            pair_scan(source, vec![df_col("host").eq(lit("a"))]),
        );

        let (regions, disjoint) = planner.get_regions(&table_name, &plan).await.unwrap();
        assert_eq!(vec![RegionId::new(PHYSICAL_TABLE_ID, 1)], regions);
        assert!(disjoint);
    }

    #[tokio::test]
    async fn paired_scans_union_disjoint_filter_regions() {
        let (planner, source, table_name) = pair_planner_and_source(pair_routes()).await;
        let plan = fused_pair_plan(
            pair_scan(source.clone(), vec![df_col("host").eq(lit("a"))]),
            pair_scan(source, vec![df_col("rack").eq(lit("q"))]),
        );

        let (regions, disjoint) = planner.get_regions(&table_name, &plan).await.unwrap();
        assert_eq!(
            regions,
            vec![
                RegionId::new(PHYSICAL_TABLE_ID, 1),
                RegionId::new(PHYSICAL_TABLE_ID, 3)
            ]
        );
        assert!(disjoint);
    }

    #[tokio::test]
    async fn paired_scans_keep_all_regions_when_one_scan_is_unconstrained() {
        let (planner, source, table_name) = pair_planner_and_source(pair_routes()).await;
        let plan = fused_pair_plan(
            pair_scan(source.clone(), vec![df_col("host").eq(lit("a"))]),
            pair_scan(source, vec![]),
        );

        let (regions, _) = planner.get_regions(&table_name, &plan).await.unwrap();
        assert_eq!(
            regions,
            vec![
                RegionId::new(PHYSICAL_TABLE_ID, 1),
                RegionId::new(PHYSICAL_TABLE_ID, 2),
                RegionId::new(PHYSICAL_TABLE_ID, 3)
            ]
        );
    }

    /// Region pruning of a materialized broadcast join reads the probe fragment: the extracted
    /// predicates of a plan with two inputs are cleared, so routing on the join template would
    /// read every region of the probe table.
    #[tokio::test]
    async fn broadcast_region_pruning_uses_the_probe_fragment() {
        let (planner, probe, table_name) =
            planner_and_plan(vec![0, 1], physical_partition_expressions()).await;
        // The probe filter alone selects the first region.
        let (probe_regions, _) = planner.get_regions(&table_name, &probe).await.unwrap();
        assert_eq!(vec![RegionId::new(LOGICAL_TABLE_ID, 1)], probe_regions);

        // The data slot carries the build side, which is unrelated to the probe's columns.
        let build = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i64).alias("build_key")])
            .unwrap()
            .build()
            .unwrap();
        let slot = MaterializedInput::new(build.schema().clone(), Vec::new()).into_logical_plan();
        let template = LogicalPlanBuilder::from(slot)
            .join_on(
                probe.clone(),
                JoinType::Inner,
                vec![df_col("build_key").eq(df_col("logical.host"))],
            )
            .unwrap()
            .build()
            .unwrap();
        let node = MaterializeBroadcastJoin::new(template, build, probe.clone());

        let (template_regions, _) = planner
            .get_regions(&table_name, node.remote_input())
            .await
            .unwrap();
        assert_all_logical_regions(template_regions);

        let session = SessionStateBuilder::new()
            .with_default_features()
            .with_physical_optimizer_rules(vec![])
            .build();
        let physical = DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(planner)])
            .create_physical_plan(&node.into_logical_plan(), &session)
            .await
            .unwrap();
        let merge_scan = physical
            .downcast_ref::<MergeScanExec>()
            .expect("the broadcast stage plans to a MergeScanExec");
        assert_eq!(
            vec![RegionId::new(LOGICAL_TABLE_ID, 1)],
            merge_scan.regions().to_vec()
        );
    }

    /// The broadcast stage must route on the probe's original merge scan input even when
    /// the fragment sent to the regions carries an additional selective filter.
    #[tokio::test]
    async fn broadcast_region_pruning_ignores_the_probe_shell() {
        let (planner, table_source, table_name) = planner_and_source(
            &["host", "rack"],
            vec![0, 1],
            physical_partition_expressions(),
        )
        .await;
        // The plan an ordinary `MergeScan` of the probe side routes on: its own scan.
        let routing_plan =
            LogicalPlanBuilder::scan_with_filters("logical", table_source, None, vec![])
                .unwrap()
                .build()
                .unwrap();
        // Filter on the original column so the fragment alone still prunes a region.
        let probe = LogicalPlanBuilder::from(routing_plan.clone())
            .filter(df_col("host").eq(lit("zzz")))
            .unwrap()
            .project(vec![df_col("rack").alias("host")])
            .unwrap()
            .build()
            .unwrap();

        // Routing on the fragment keeps the two regions whose rules accept `host = 'zzz'`.
        let (mut fragment_regions, _) = planner.get_regions(&table_name, &probe).await.unwrap();
        fragment_regions.sort_unstable();
        assert_eq!(
            vec![
                RegionId::new(LOGICAL_TABLE_ID, 2),
                RegionId::new(LOGICAL_TABLE_ID, 3)
            ],
            fragment_regions
        );

        let build = LogicalPlanBuilder::empty(true)
            .project(vec![lit(1i64).alias("build_key")])
            .unwrap()
            .build()
            .unwrap();
        let slot = MaterializedInput::new(build.schema().clone(), Vec::new()).into_logical_plan();
        let template = LogicalPlanBuilder::from(slot)
            .join_on(
                probe.clone(),
                JoinType::Inner,
                vec![df_col("build_key").eq(df_col("host"))],
            )
            .unwrap()
            .build()
            .unwrap();
        let node = MaterializeBroadcastJoin::new(template, build, routing_plan);

        // The stage keeps the whole route: planning it on the fragment would drop the rows of the
        // regions the shell's predicate excludes.
        let session = SessionStateBuilder::new()
            .with_default_features()
            .with_physical_optimizer_rules(vec![])
            .build();
        let physical_planner =
            DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(planner)]);
        let physical = physical_planner
            .create_physical_plan(&node.into_logical_plan(), &session)
            .await
            .unwrap();
        let merge_scan = physical
            .downcast_ref::<MergeScanExec>()
            .expect("the broadcast stage plans to a MergeScanExec");
        assert_all_logical_regions(merge_scan.regions().to_vec());
    }

    fn assert_all_logical_regions(mut regions: Vec<RegionId>) {
        regions.sort_unstable();
        assert_eq!(
            vec![
                RegionId::new(LOGICAL_TABLE_ID, 1),
                RegionId::new(LOGICAL_TABLE_ID, 2),
                RegionId::new(LOGICAL_TABLE_ID, 3),
            ],
            regions
        );
    }
}
