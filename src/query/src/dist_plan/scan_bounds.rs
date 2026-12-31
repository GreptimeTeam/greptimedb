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

//! Frontend planning-time scan upper-bound admission, read-fence guard, side-local predicate
//! extraction, single-route peer batching, and shared query work-unit budgeting.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use api::v1::SemanticType;
use api::v1::region::RegionRequestHeader;
use common_catalog::consts::{MITO_ENGINE, MITO2_ENGINE};
use common_meta::key::table_route::PhysicalTableRouteValue;
use common_meta::peer::Peer;
use common_query::request::BatchScanBoundsRequest;
use common_telemetry::tracing_context::TracingContext;
use datafusion::config::{ConfigExtension, ExtensionOptions};
use datafusion::datasource::DefaultTableSource;
use datafusion::execution::context::SessionState;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, JoinType, Result as DfResult, ScalarValue};
use datafusion_expr::expr::{Cast, Exists, InSubquery, SetComparison};
use datafusion_expr::utils::split_conjunction;
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, FetchType, LogicalPlan, Operator, SkipType, TableScan,
    UserDefinedLogicalNode,
};
use datatypes::arrow::datatypes::DataType as ArrowDataType;
use datatypes::data_type::DataType;
use futures::future::join_all;
use session::ReadPreference;
use session::context::QueryContext;
use store_api::region_engine::{ExpectedScanColumn, RegionScanBounds, ScanColumnBinding};
use store_api::storage::{RegionId, TableId};
use table::metadata::{TableInfo, TableType};
use table::table::adapter::DfTableProviderAdapter;
use tokio::sync::Semaphore;

use crate::dist_plan::{MergeScanLogicalPlan, RemoteDynFilterProducerId};
use crate::options::FlowQueryExtensions;
use crate::region_query::{RegionQueryHandlerRef, RegionQueryTarget};

/// Default per-query planning timeout for fetching region scan upper bounds.
pub const DEFAULT_JOIN_SCAN_BOUNDS_TIMEOUT: Duration = Duration::from_millis(150);
/// Default shared metadata work-unit budget across all `(peer, scan)` batches of one query.
pub const DEFAULT_JOIN_SCAN_BOUNDS_MAX_WORK_UNITS: usize = 16_384;
/// Default maximum concurrent datanode peer `GetFlightInfo` RPCs per query.
pub const DEFAULT_JOIN_SCAN_BOUNDS_MAX_CONCURRENT_PEERS: usize = 16;

const MAX_EXTRACTED_SCAN_CONJUNCTS: usize = 256;
const MAX_EXTRACTED_OPERAND_BYTES: usize = 4 * 1024;
const EMPTY_SCAN_BOUNDS: RegionScanBounds = RegionScanBounds {
    max_rows: 0,
    scan_cost_bytes: 0,
};

/// Per-query configuration options controlling Frontend join scan-bound inspection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinScanBoundsOptions {
    /// Whether Frontend join scan-bound inspection is enabled.
    pub enabled: bool,
    /// Shared planning deadline budget across all batches in one query.
    pub timeout: Duration,
    /// Shared soft metadata work allowance across all `(peer, scan)` batches in one query.
    pub max_work_units: usize,
    /// Maximum concurrent peer RPCs in flight for one query.
    pub max_concurrent_peers: usize,
}

impl Default for JoinScanBoundsOptions {
    fn default() -> Self {
        Self {
            // Planning pays for the RPCs even when the join keeps its original build side.
            enabled: false,
            timeout: DEFAULT_JOIN_SCAN_BOUNDS_TIMEOUT,
            max_work_units: DEFAULT_JOIN_SCAN_BOUNDS_MAX_WORK_UNITS,
            max_concurrent_peers: DEFAULT_JOIN_SCAN_BOUNDS_MAX_CONCURRENT_PEERS,
        }
    }
}

impl ConfigExtension for JoinScanBoundsOptions {
    const PREFIX: &'static str = "join_scan_bounds";
}

impl ExtensionOptions for JoinScanBoundsOptions {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }

    fn set(&mut self, key: &str, value: &str) -> DfResult<()> {
        match key {
            "enabled" => {
                self.enabled = value.parse().map_err(|e| {
                    datafusion_common::DataFusionError::Configuration(format!(
                        "Invalid JoinScanBoundsOptions.enabled '{value}': {e}"
                    ))
                })?;
                Ok(())
            }
            _ => Err(datafusion_common::DataFusionError::Configuration(format!(
                "Unknown JoinScanBoundsOptions key: {key}"
            ))),
        }
    }

    fn entries(&self) -> Vec<datafusion::config::ConfigEntry> {
        vec![datafusion::config::ConfigEntry {
            key: "join_scan_bounds.enabled".to_string(),
            value: Some(self.enabled.to_string()),
            description: "Enable memory-only region scan upper bounds for join planning",
        }]
    }
}

/// Unique identity of one [`MergeScanLogicalPlan`] occurrence within an optimized query plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum MergeScanOccurrenceKey {
    /// Assigned per-occurrence by `DistPlannerAnalyzer` (unique even across self-joins).
    ProducerId(RemoteDynFilterProducerId),
    /// Fallback data-pointer identity when `remote_dyn_filter_producer_id` is unset.
    NodePtr(usize),
}

/// Computes the occurrence identity of a [`MergeScanLogicalPlan`] extension node.
pub(crate) fn occurrence_key_for_node(
    node: &dyn UserDefinedLogicalNode,
    merge_scan: &MergeScanLogicalPlan,
) -> MergeScanOccurrenceKey {
    match merge_scan.remote_dyn_filter_producer_id() {
        Some(id) => MergeScanOccurrenceKey::ProducerId(id),
        None => MergeScanOccurrenceKey::NodePtr(
            node as *const dyn UserDefinedLogicalNode as *const () as usize,
        ),
    }
}

/// Extracted base-table column bindings and static pruning conjuncts for one `MergeScan` site.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtractedScanBoundsPlan {
    /// Referenced base-table columns (projected columns plus filter columns) in deterministic order.
    pub expected_columns: Arc<[ExpectedScanColumn]>,
    /// Unqualified base-table top-level `AND` conjuncts valid before any `Limit`.
    pub filters: Arc<[Expr]>,
}

/// Query-scoped budget and occurrence whitelist attached to a cloned `SessionState`
/// inside `DfQueryPlanner::create_physical_plan`.
#[derive(Debug)]
pub(crate) struct JoinScanBoundsQueryScope {
    pub(crate) deadline: Instant,
    budget: Mutex<ScanBudget>,
    pub(crate) peer_semaphore: Arc<Semaphore>,
    eligible_occurrences: HashSet<MergeScanOccurrenceKey>,
}

#[derive(Debug)]
struct ScanBudget {
    /// Work left after charging completed scans, including any outstanding reservations.
    unspent: usize,
    reserved: usize,
    unstarted_scans: usize,
}

impl ScanBudget {
    fn available(&self) -> usize {
        self.unspent.saturating_sub(self.reserved)
    }
}

impl JoinScanBoundsQueryScope {
    fn new(
        deadline: Instant,
        max_work_units: usize,
        max_concurrent_peers: usize,
        eligible_occurrences: HashSet<MergeScanOccurrenceKey>,
    ) -> Self {
        Self {
            deadline,
            budget: Mutex::new(ScanBudget {
                unspent: max_work_units,
                reserved: 0,
                unstarted_scans: eligible_occurrences.len(),
            }),
            peer_semaphore: Arc::new(Semaphore::new(max_concurrent_peers.max(1))),
            eligible_occurrences,
        }
    }

    fn budget(&self) -> MutexGuard<'_, ScanBudget> {
        self.budget
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Returns whether `key` belongs to an admitted candidate Join in this query.
    pub(crate) fn contains(&self, key: MergeScanOccurrenceKey) -> bool {
        self.eligible_occurrences.contains(&key)
    }

    /// Returns the currently remaining shared work units in this query scope.
    #[cfg(test)]
    fn remaining_work_units(&self) -> usize {
        self.budget().available()
    }

    /// Atomically reserves a fair slice of the remaining work-unit budget for one `MergeScan`.
    ///
    /// Returns `0` when the shared budget is exhausted.
    fn reserve_scan_budget(&self, min_needed: usize) -> usize {
        if min_needed == 0 {
            return 0;
        }
        let mut budget = self.budget();
        let scans_left = budget.unstarted_scans.max(1);
        budget.unstarted_scans = budget.unstarted_scans.saturating_sub(1);
        let available = budget.available();
        if available < min_needed {
            return 0;
        }
        let allocated = available.div_ceil(scans_left).max(min_needed);
        budget.reserved += allocated;
        allocated
    }

    /// Accounts for reported work, including ranges counted after reading memtable stats.
    fn settle_scan_budget(&self, reserved: usize, consumed: usize) {
        // A scan can exceed its reservation. Keeping outstanding reservations separate
        // ensures a later refund cannot erase that overage.
        let mut budget = self.budget();
        budget.reserved -= reserved;
        budget.unspent = budget.unspent.saturating_sub(consumed);
    }
}

/// Returns `true` when `query_ctx` carries any sequence snapshot fences, `sst_min_sequences`
/// bounds, or Flow incremental/watermark extensions (`FlowQueryExtensions`), or when Flow
/// extension parsing fails.
///
/// Purely read-only: never mutates `QueryContext` snapshot maps or extensions.
pub fn query_context_has_read_fences(query_ctx: &QueryContext) -> bool {
    if !query_ctx.snapshots().is_empty() || !query_ctx.sst_min_sequences().is_empty() {
        return true;
    }
    !matches!(
        FlowQueryExtensions::parse_flow_extensions(&query_ctx.extensions()),
        Ok(None)
    )
}

/// Returns `true` when `plan` is a unary chain of row-non-increasing operators over a single
/// base `TableScan`, so summing physical region upper bounds remains a valid upper bound on
/// `MergeScanExec` output rows.
///
/// Explicitly excludes ungrouped/grouped `Aggregate` (e.g. scalar `COUNT(*)` emits 1 row on
/// empty input; `GroupingSet` multiplies rows), `Join`, `CrossJoin`, `Union`, `Unnest`, `Window`,
/// and any `Projection` containing `Expr::Unnest`.
pub fn remote_plan_preserves_scan_upper_bound(mut plan: &LogicalPlan) -> bool {
    loop {
        match plan {
            LogicalPlan::TableScan(scan) => {
                if let Some(default_src) = (scan.source.as_ref() as &dyn std::any::Any)
                    .downcast_ref::<DefaultTableSource>()
                    && let Some(adapter) = (default_src.table_provider.as_ref()
                        as &dyn std::any::Any)
                        .downcast_ref::<DfTableProviderAdapter>()
                {
                    return adapter.table().table_type() == TableType::Base;
                }
                return true;
            }
            LogicalPlan::Projection(proj) => {
                if proj.expr.iter().any(expr_contains_unnest) {
                    return false;
                }
                plan = &proj.input;
            }
            LogicalPlan::Filter(filter) => plan = &filter.input,
            LogicalPlan::Sort(sort) => plan = &sort.input,
            LogicalPlan::Limit(limit)
                if matches!(limit.get_skip_type(), Ok(SkipType::Literal(0))) =>
            {
                plan = &limit.input;
            }
            LogicalPlan::SubqueryAlias(alias) => plan = &alias.input,
            LogicalPlan::Distinct(distinct) => match distinct {
                datafusion_expr::logical_plan::Distinct::All(input) => plan = input,
                datafusion_expr::logical_plan::Distinct::On(on) => plan = &on.input,
            },
            LogicalPlan::Repartition(repartition) => plan = &repartition.input,
            _ => return false,
        }
    }
}

fn expr_contains_unnest(expr: &Expr) -> bool {
    let mut found = false;
    let _ = expr.apply(|node| {
        if matches!(node, Expr::Unnest(_)) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

/// Inspects the post-Analyzer, post-Optimizer logical plan and builds a
/// [`JoinScanBoundsQueryScope`] iff join scan-bounds is enabled, no read fences are active,
/// and at least one candidate equijoin has bilateral scan-upper-bound-preserving `MergeScan` sides.
pub(crate) fn build_join_scan_bounds_query_scope(
    plan: &LogicalPlan,
    session_state: &SessionState,
) -> Option<Arc<JoinScanBoundsQueryScope>> {
    let config = session_state.config_options();
    let options = config.extensions.get::<JoinScanBoundsOptions>()?;
    if !options.enabled || options.timeout.is_zero() || options.max_work_units == 0 {
        return None;
    }

    let target_partitions = session_state.config().target_partitions();
    let can_repartition = target_partitions > 1 && config.optimizer.repartition_joins;
    // Only a repartitioned hash join can use the row bounds. Avoid planning
    // RPCs when join selection cannot produce one or reordering is disabled.
    if !can_repartition || !config.optimizer.prefer_hash_join || !config.optimizer.join_reordering {
        return None;
    }

    if let Some(query_ctx) = session_state.config().get_extension::<QueryContext>()
        && query_context_has_read_fences(&query_ctx)
    {
        return None;
    }

    let deadline = Instant::now().checked_add(options.timeout)?;
    let collect_left_thresholds = CollectLeftThresholds::from_config(config);
    let eligible_occurrences =
        collect_eligible_join_occurrences(plan, collect_left_thresholds, deadline)?;
    Some(Arc::new(JoinScanBoundsQueryScope::new(
        deadline,
        options.max_work_units,
        options.max_concurrent_peers,
        eligible_occurrences,
    )))
}

#[derive(Debug, Clone, Copy)]
struct CollectLeftThresholds {
    max_bytes: usize,
    max_rows: usize,
}

impl CollectLeftThresholds {
    fn from_config(config: &datafusion_common::config::ConfigOptions) -> Self {
        Self {
            max_bytes: config.optimizer.hash_join_single_partition_threshold,
            max_rows: config.optimizer.hash_join_single_partition_threshold_rows,
        }
    }

    /// Returns `true` when a join side's local structural cap guarantees DataFusion's
    /// `JoinSelection::supports_collect_by_thresholds` will choose `PartitionMode::CollectLeft`.
    ///
    /// `MergeScanExec` publishes `total_byte_size = Absent`, so only an all-primitive local
    /// `Projection` above `MergeScan` can populate `total_byte_size` via
    /// `Statistics::calculate_total_byte_size`. When any such projection sits on the side,
    /// require both row and byte bounds to stay strictly below their thresholds so we never
    /// suppress scan-bound RPCs for a join that stays `PartitionMode::Partitioned`.
    fn guarantees_collect_left(self, cap: SideStructuralCap) -> bool {
        let Some(rows) = cap.row_cap else {
            return false;
        };
        if rows >= self.max_rows {
            return false;
        }
        match cap.max_primitive_row_bytes {
            Some(row_bytes) => rows
                .checked_mul(row_bytes)
                .is_some_and(|bytes| bytes < self.max_bytes),
            None => true,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct SideStructuralCap {
    row_cap: Option<usize>,
    max_primitive_row_bytes: Option<usize>,
}

impl SideStructuralCap {
    fn tighten_rows(&mut self, fetch: usize) {
        self.row_cap = Some(self.row_cap.map_or(fetch, |cap| cap.min(fetch)));
    }

    fn record_projection_schema(&mut self, schema: &DFSchema) {
        let mut row_bytes = 0usize;
        for field in schema.fields() {
            let Some(width) = field.data_type().primitive_width() else {
                return;
            };
            let Some(sum) = row_bytes.checked_add(width) else {
                self.max_primitive_row_bytes = Some(usize::MAX);
                return;
            };
            row_bytes = sum;
        }
        self.max_primitive_row_bytes = Some(
            self.max_primitive_row_bytes
                .map_or(row_bytes, |prev| prev.max(row_bytes)),
        );
    }
}

fn collect_eligible_join_occurrences(
    plan: &LogicalPlan,
    collect_left_thresholds: CollectLeftThresholds,
    deadline: Instant,
) -> Option<HashSet<MergeScanOccurrenceKey>> {
    let mut eligible = HashSet::new();
    let visited = visit_logical_plan_with_subqueries(plan, deadline, &mut |node| {
        if let LogicalPlan::Join(join) = node
            && is_candidate_hash_join(join.join_type, !join.on.is_empty(), join.null_aware)
            && let (
                Some((left_key, left_remote, left_cap)),
                Some((right_key, right_remote, right_cap)),
            ) = (
                find_side_merge_scan(&join.left, deadline),
                find_side_merge_scan(&join.right, deadline),
            )
            && !collect_left_thresholds.guarantees_collect_left(left_cap)
            && !collect_left_thresholds.guarantees_collect_left(right_cap)
            && remote_plan_preserves_scan_upper_bound(left_remote)
            && remote_plan_preserves_scan_upper_bound(right_remote)
        {
            eligible.insert(left_key);
            eligible.insert(right_key);
        }
    })
    .ok()?;

    if !matches!(visited, TreeNodeRecursion::Continue)
        || eligible.is_empty()
        || Instant::now() >= deadline
    {
        return None;
    }
    Some(eligible)
}

fn visit_logical_plan_with_subqueries(
    plan: &LogicalPlan,
    deadline: Instant,
    visit: &mut impl FnMut(&LogicalPlan),
) -> DfResult<TreeNodeRecursion> {
    plan.apply(|node| {
        if Instant::now() >= deadline {
            return Ok(TreeNodeRecursion::Stop);
        }
        visit(node);
        if Instant::now() >= deadline {
            return Ok(TreeNodeRecursion::Stop);
        }
        node.apply_expressions(|expr| {
            expr.apply(|sub| {
                if Instant::now() >= deadline {
                    return Ok(TreeNodeRecursion::Stop);
                }
                match sub {
                    Expr::ScalarSubquery(subquery)
                    | Expr::InSubquery(InSubquery { subquery, .. })
                    | Expr::Exists(Exists { subquery, .. })
                    | Expr::SetComparison(SetComparison { subquery, .. }) => {
                        visit_logical_plan_with_subqueries(&subquery.subquery, deadline, visit)
                    }
                    _ => Ok(TreeNodeRecursion::Continue),
                }
            })
        })
    })
}

fn is_candidate_hash_join(join_type: JoinType, has_equijoin_keys: bool, null_aware: bool) -> bool {
    has_equijoin_keys && !null_aware && join_type.supports_swap()
}

/// Locates a single [`MergeScanLogicalPlan`] occurrence under local Frontend unary wrappers
/// (`Projection`, `SubqueryAlias`, `Sort`, `Limit`, `Repartition`, `MergeSort`), tracking any
/// global structural row cap and primitive projection width along the chain.
fn find_side_merge_scan(
    mut plan: &LogicalPlan,
    deadline: Instant,
) -> Option<(MergeScanOccurrenceKey, &LogicalPlan, SideStructuralCap)> {
    let mut cap = SideStructuralCap::default();
    loop {
        if Instant::now() >= deadline {
            return None;
        }
        match plan {
            LogicalPlan::Projection(proj) if !proj.expr.iter().any(expr_contains_unnest) => {
                cap.record_projection_schema(&proj.schema);
                plan = &proj.input;
            }
            LogicalPlan::SubqueryAlias(alias) => plan = &alias.input,
            LogicalPlan::Sort(sort) => {
                if let Some(fetch) = sort.fetch {
                    cap.tighten_rows(fetch);
                }
                plan = &sort.input;
            }
            LogicalPlan::Limit(limit)
                if matches!(limit.get_skip_type(), Ok(SkipType::Literal(0))) =>
            {
                if let Ok(FetchType::Literal(Some(fetch))) = limit.get_fetch_type() {
                    cap.tighten_rows(fetch);
                }
                plan = &limit.input;
            }
            LogicalPlan::Repartition(rep) => plan = &rep.input,
            LogicalPlan::Extension(ext) => {
                if let Some(merge_sort) =
                    ext.node
                        .as_any()
                        .downcast_ref::<crate::dist_plan::merge_sort::MergeSortLogicalPlan>()
                {
                    if let Some(fetch) = merge_sort.fetch {
                        cap.tighten_rows(fetch);
                    }
                    plan = &merge_sort.input;
                    continue;
                }
                let merge_scan = ext.node.as_any().downcast_ref::<MergeScanLogicalPlan>()?;
                return (!merge_scan.is_placeholder()).then(|| {
                    (
                        occurrence_key_for_node(ext.node.as_ref(), merge_scan),
                        merge_scan.input(),
                        cap,
                    )
                });
            }
            _ => return None,
        }
    }
}

/// Extracts base-table column bindings and side-local pass-through predicates beneath any `Limit`
/// from `remote_plan` against `table_info`.
///
/// Enforces:
/// - `table_info.table_type == TableType::Base` on Mito (`mito` / `mito2`) with complete, unique `ColumnId`s;
/// - `remote_plan_preserves_scan_upper_bound(remote_plan)`;
/// - only filters beneath `Limit` / `Sort(fetch)` / `TableScan(fetch)` are considered, and every
///   filter column is traced bottom-up through pure column/alias pass-throughs (`Expr::Column` or
///   `Expr::Alias(Box<Expr::Column>, _)`) to its base-table column;
/// - unrecognized top-level `AND` conjuncts or outer filters over computed projections / `Limit`s
///   are dropped safely by conjunction monotonicity rather than failing extraction.
pub fn extract_scan_bounds_subplan(
    remote_plan: &LogicalPlan,
    table_info: &TableInfo,
    deadline: Instant,
) -> Option<ExtractedScanBoundsPlan> {
    if Instant::now() >= deadline
        || table_info.table_type != TableType::Base
        || !matches!(table_info.meta.engine.as_str(), MITO_ENGINE | MITO2_ENGINE)
        || !remote_plan_preserves_scan_upper_bound(remote_plan)
    {
        return None;
    }

    let base_columns_by_index = build_table_expected_columns(table_info, deadline)?;
    let base_columns_by_name: HashMap<&str, &ExpectedScanColumn> = base_columns_by_index
        .iter()
        .map(|col| (col.name.as_str(), col))
        .collect();

    // Collect unary chain from root down to TableScan, then walk bottom-up from TableScan.
    let mut chain: Vec<&LogicalPlan> = Vec::new();
    let mut cursor = remote_plan;
    let table_scan: &TableScan = loop {
        if Instant::now() >= deadline {
            return None;
        }
        match cursor {
            LogicalPlan::TableScan(scan) => break scan,
            other => {
                chain.push(other);
                let [input] = other.inputs()[..] else {
                    return None;
                };
                cursor = input;
            }
        }
    };

    // Track referenced base-table column indices in deterministic table-schema order.
    let mut referenced_base_names: BTreeSet<String> = BTreeSet::new();
    match &table_scan.projection {
        Some(indices) => {
            for &idx in indices {
                let col = base_columns_by_index.get(idx)?;
                referenced_base_names.insert(col.name.clone());
            }
        }
        None => {
            for col in &base_columns_by_index {
                referenced_base_names.insert(col.name.clone());
            }
        }
    }

    // Initialize bottom-up pass-through map `{ exposed_unqualified_name -> base_column_name }`.
    let mut passthrough: HashMap<String, String> = referenced_base_names
        .iter()
        .map(|name| (name.clone(), name.clone()))
        .collect();

    let mut collected_filters: Vec<Expr> = Vec::new();
    let mut seen_filters: HashSet<Expr> = HashSet::new();

    // Base TableScan.filters always execute before TableScan.fetch.
    let identity_map: HashMap<String, String> = base_columns_by_index
        .iter()
        .map(|c| (c.name.clone(), c.name.clone()))
        .collect();
    for filter_expr in &table_scan.filters {
        if !collect_rewritten_conjuncts(
            filter_expr,
            &identity_map,
            &base_columns_by_name,
            &mut referenced_base_names,
            &mut seen_filters,
            &mut collected_filters,
            deadline,
        ) {
            return None;
        }
    }

    let mut can_collect_filters = table_scan.fetch.is_none();

    for node in chain.into_iter().rev() {
        if Instant::now() >= deadline {
            return None;
        }
        match node {
            LogicalPlan::Filter(filter) => {
                if can_collect_filters
                    && !collect_rewritten_conjuncts(
                        &filter.predicate,
                        &passthrough,
                        &base_columns_by_name,
                        &mut referenced_base_names,
                        &mut seen_filters,
                        &mut collected_filters,
                        deadline,
                    )
                {
                    return None;
                }
            }
            LogicalPlan::Projection(proj) => {
                let mut next_map: HashMap<String, Option<String>> =
                    HashMap::with_capacity(proj.expr.len());
                for expr in &proj.expr {
                    let mapping = match expr {
                        Expr::Column(col) => passthrough
                            .get(&col.name)
                            .cloned()
                            .map(|base| (col.name.clone(), base)),
                        Expr::Alias(alias) => match alias.expr.as_ref() {
                            Expr::Column(col) => passthrough
                                .get(&col.name)
                                .cloned()
                                .map(|base| (alias.name.clone(), base)),
                            _ => None,
                        },
                        _ => None,
                    };
                    if let Some((out_name, base_name)) = mapping {
                        match next_map.entry(out_name) {
                            std::collections::hash_map::Entry::Vacant(v) => {
                                v.insert(Some(base_name));
                            }
                            std::collections::hash_map::Entry::Occupied(mut o) => {
                                // Ambiguous unqualified output name: disable pass-through binding.
                                if o.get().as_deref() != Some(base_name.as_str()) {
                                    o.insert(None);
                                }
                            }
                        }
                    } else if let Ok((out_qualifier, out_field)) =
                        expr.to_field(proj.input.schema())
                    {
                        let _ = out_qualifier;
                        // Computed expression shadows any identically named input column.
                        next_map.insert(out_field.name().clone(), None);
                    }
                }
                passthrough = next_map
                    .into_iter()
                    .filter_map(|(k, v)| v.map(|base| (k, base)))
                    .collect();
            }
            LogicalPlan::SubqueryAlias(_) | LogicalPlan::Repartition(_) => {}
            LogicalPlan::Sort(sort) => {
                if sort.fetch.is_some() {
                    can_collect_filters = false;
                }
            }
            LogicalPlan::Limit(_) | LogicalPlan::Distinct(_) => {
                can_collect_filters = false;
            }
            _ => return None,
        }
    }

    let expected_columns: Vec<ExpectedScanColumn> = base_columns_by_index
        .into_iter()
        .filter(|col| referenced_base_names.contains(&col.name))
        .collect();

    (Instant::now() < deadline).then(|| ExtractedScanBoundsPlan {
        expected_columns: Arc::from(expected_columns),
        filters: Arc::from(collected_filters),
    })
}

fn build_table_expected_columns(
    table_info: &TableInfo,
    deadline: Instant,
) -> Option<Vec<ExpectedScanColumn>> {
    let meta = &table_info.meta;
    let columns = meta.schema.column_schemas();
    if Instant::now() >= deadline || meta.column_ids.len() != columns.len() {
        return None;
    }

    let mut seen_ids = HashSet::with_capacity(columns.len());
    let mut bindings = Vec::with_capacity(columns.len());
    for (col, &column_id) in columns.iter().zip(&meta.column_ids) {
        if Instant::now() >= deadline || !seen_ids.insert(column_id) {
            return None;
        }
        bindings.push(ScanColumnBinding {
            column_id,
            semantic_type: if col.is_time_index() {
                SemanticType::Timestamp
            } else {
                SemanticType::Field
            },
        });
    }
    for &pk_idx in &meta.primary_key_indices {
        let binding = bindings.get_mut(pk_idx)?;
        if binding.semantic_type == SemanticType::Field {
            binding.semantic_type = SemanticType::Tag;
        }
    }

    Some(
        columns
            .iter()
            .zip(bindings)
            .map(|(col, binding)| ExpectedScanColumn {
                name: col.name.clone(),
                binding,
                data_type: col.data_type.as_arrow_type(),
                is_nullable: col.is_nullable(),
            })
            .collect(),
    )
}

/// Splits `predicate` into top-level `AND` conjuncts, rewrites pure pass-through columns to
/// unqualified base-table column names, and appends supported pruning-candidate conjuncts.
///
/// Returns `false` only if `deadline` expires. Unsupported or non-passthrough conjuncts are
/// skipped (widening the upper-bound filter soundly).
fn collect_rewritten_conjuncts(
    predicate: &Expr,
    passthrough: &HashMap<String, String>,
    base_columns: &HashMap<&str, &ExpectedScanColumn>,
    referenced_base_names: &mut BTreeSet<String>,
    seen_filters: &mut HashSet<Expr>,
    out_filters: &mut Vec<Expr>,
    deadline: Instant,
) -> bool {
    for conjunct in split_conjunction(predicate) {
        if Instant::now() >= deadline {
            return false;
        }
        if out_filters.len() >= MAX_EXTRACTED_SCAN_CONJUNCTS {
            break;
        }
        if let Some((rewritten, base_col)) =
            rewrite_pruning_conjunct(conjunct, passthrough, base_columns)
        {
            if let Some(col_name) = base_col {
                referenced_base_names.insert(col_name);
            }
            if seen_filters.insert(rewritten.clone()) {
                out_filters.push(rewritten);
            }
        }
    }
    true
}

fn rewrite_pruning_conjunct(
    expr: &Expr,
    passthrough: &HashMap<String, String>,
    base_columns: &HashMap<&str, &ExpectedScanColumn>,
) -> Option<(Expr, Option<String>)> {
    let resolve_col = |col_expr: &Expr| -> Option<String> {
        let Expr::Column(col) = col_expr else {
            return None;
        };
        if col.name.len() > MAX_EXTRACTED_OPERAND_BYTES {
            return None;
        }
        let base_name = passthrough.get(&col.name)?;
        base_columns
            .contains_key(base_name.as_str())
            .then(|| base_name.clone())
    };

    match expr {
        Expr::Literal(val @ ScalarValue::Boolean(_), _) => {
            Some((Expr::Literal(val.clone(), None), None))
        }
        Expr::IsNull(inner) => {
            let base = resolve_col(inner)?;
            Some((
                Expr::IsNull(Box::new(Expr::Column(Column::new_unqualified(
                    base.as_str(),
                )))),
                Some(base),
            ))
        }
        Expr::IsNotNull(inner) => {
            let base = resolve_col(inner)?;
            Some((
                Expr::IsNotNull(Box::new(Expr::Column(Column::new_unqualified(
                    base.as_str(),
                )))),
                Some(base),
            ))
        }
        Expr::BinaryExpr(binary)
            if matches!(
                binary.op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
            ) =>
        {
            let (col_side, scalar, literal_first) =
                match (binary.left.as_ref(), binary.right.as_ref()) {
                    (col_side, Expr::Literal(scalar, _)) => (col_side, scalar, false),
                    (Expr::Literal(scalar, _), col_side) => (col_side, scalar, true),
                    _ => return None,
                };
            if !literal_is_bounded(scalar) {
                return None;
            }
            let (rewritten_col, base_name) = match col_side {
                Expr::Cast(cast) if cast.field.data_type() == &ArrowDataType::Utf8 => {
                    let base = resolve_col(&cast.expr)?;
                    (
                        Expr::Cast(Cast::new(
                            Box::new(Expr::Column(Column::new_unqualified(base.as_str()))),
                            ArrowDataType::Utf8,
                        )),
                        base,
                    )
                }
                Expr::TryCast(cast) if cast.field.data_type() == &ArrowDataType::Utf8 => {
                    let base = resolve_col(&cast.expr)?;
                    (
                        Expr::TryCast(datafusion_expr::expr::TryCast::new(
                            Box::new(Expr::Column(Column::new_unqualified(base.as_str()))),
                            ArrowDataType::Utf8,
                        )),
                        base,
                    )
                }
                other => {
                    let base = resolve_col(other)?;
                    (Expr::Column(Column::new_unqualified(base.as_str())), base)
                }
            };
            let lit_expr = Expr::Literal(scalar.clone(), None);
            let (lhs, rhs) = if literal_first {
                (lit_expr, rewritten_col)
            } else {
                (rewritten_col, lit_expr)
            };
            Some((
                Expr::BinaryExpr(BinaryExpr::new(Box::new(lhs), binary.op, Box::new(rhs))),
                Some(base_name),
            ))
        }
        _ => None,
    }
}

fn literal_is_bounded(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::FixedSizeList(_)
        | ScalarValue::List(_)
        | ScalarValue::LargeList(_)
        | ScalarValue::ListView(_)
        | ScalarValue::LargeListView(_)
        | ScalarValue::Struct(_)
        | ScalarValue::Map(_)
        | ScalarValue::Union(..)
        | ScalarValue::RunEndEncoded(..) => return false,
        ScalarValue::Dictionary(key, val)
            if key.as_ref() != &ArrowDataType::UInt32
                || !matches!(val.as_ref(), ScalarValue::Utf8(_)) =>
        {
            return false;
        }
        _ => {}
    }
    value.size() <= MAX_EXTRACTED_OPERAND_BYTES
}

/// Groups `selected_regions` into one batch per target peer in a single $O(R)$ pass over
/// `physical_table_route.region_routes`. Only `ReadPreference::Leader` is grouped here;
/// other preferences return `None` so the caller takes the generic per-region path.
///
/// Returns `None` if `read_preference` is not `ReadPreference::Leader`, `selected_regions`
/// contains duplicates, any selected region is missing from `physical_table_route` or lacks a
/// leader peer, or `deadline` expires.
pub fn group_regions_by_peer_single_route(
    physical_table_route: &PhysicalTableRouteValue,
    selected_regions: &[RegionId],
    read_preference: ReadPreference,
    deadline: Instant,
) -> Option<BTreeMap<u64, (Peer, Vec<RegionId>)>> {
    if selected_regions.is_empty() {
        return Some(BTreeMap::new());
    }

    let mut remaining_by_number: HashMap<u32, RegionId> =
        HashMap::with_capacity(selected_regions.len());
    for &region_id in selected_regions {
        if Instant::now() >= deadline
            || remaining_by_number
                .insert(region_id.region_number(), region_id)
                .is_some()
        {
            return None;
        }
    }

    let mut peer_batches: BTreeMap<u64, (Peer, Vec<RegionId>)> = BTreeMap::new();
    for route in &physical_table_route.region_routes {
        if Instant::now() >= deadline {
            return None;
        }
        let Some(selected_id) = remaining_by_number.remove(&route.region.id.region_number()) else {
            continue;
        };
        if route.is_leader_staging() {
            return None;
        }
        // Only leader reads are resolved on this batched fast path. Any other
        // read preference (for example follower reads) falls back to the generic
        // per-region path, which routes it through `RegionQueryHandler`.
        if !matches!(read_preference, ReadPreference::Leader) {
            return None;
        }
        let peer = route.leader_peer.as_ref()?;
        peer_batches
            .entry(peer.id)
            .or_insert_with(|| (peer.clone(), Vec::new()))
            .1
            .push(selected_id);
        if remaining_by_number.is_empty() {
            break;
        }
    }

    remaining_by_number.is_empty().then_some(peer_batches)
}

/// Strictly merges per-region [`RegionScanBounds`] across `selected_regions` with all-or-nothing
/// semantics: rejects duplicates, unrequested `RegionId`s, missing regions, any `None` region
/// bound, and `u64` overflows.
pub fn merge_all_or_nothing_region_bounds(
    selected_regions: &[RegionId],
    entries: impl IntoIterator<Item = (RegionId, Option<RegionScanBounds>)>,
) -> Option<RegionScanBounds> {
    let mut remaining: HashSet<_> = selected_regions.iter().copied().collect();
    if remaining.len() != selected_regions.len() {
        return None;
    }

    let mut total = EMPTY_SCAN_BOUNDS;
    for (region_id, bounds) in entries {
        if !remaining.remove(&region_id) {
            return None;
        }
        total = checked_add_bounds(total, bounds?)?;
    }
    remaining.is_empty().then_some(total)
}

fn checked_add_bounds(a: RegionScanBounds, b: RegionScanBounds) -> Option<RegionScanBounds> {
    Some(RegionScanBounds {
        max_rows: a.max_rows.checked_add(b.max_rows)?,
        scan_cost_bytes: a.scan_cost_bytes.checked_add(b.scan_cost_bytes)?,
    })
}

/// Slices `total_budget` across `batch_region_counts` proportionally to each batch's region count.
/// Returns `None` if any non-empty batch would receive `0` work units.
pub(crate) fn slice_work_units_proportionally(
    total_budget: usize,
    batch_region_counts: &[usize],
) -> Option<Vec<usize>> {
    let total_regions: usize = batch_region_counts.iter().sum();
    if total_regions == 0 {
        return Some(vec![0; batch_region_counts.len()]);
    }
    if total_budget < batch_region_counts.len() || total_budget < total_regions {
        return None;
    }

    let mut allocations = Vec::with_capacity(batch_region_counts.len());
    let mut rem_budget = total_budget;
    let mut rem_regions = total_regions;
    for (idx, &count) in batch_region_counts.iter().enumerate() {
        if count == 0 {
            allocations.push(0);
            continue;
        }
        let alloc = if idx + 1 == batch_region_counts.len() || rem_regions == count {
            rem_budget
        } else {
            let raw = (u128::try_from(rem_budget).ok()? * u128::try_from(count).ok()?)
                / u128::try_from(rem_regions).ok()?;
            let remaining_batches = batch_region_counts[idx + 1..]
                .iter()
                .filter(|&&c| c > 0)
                .count();
            usize::try_from(raw)
                .ok()?
                .max(count)
                .min(rem_budget.saturating_sub(remaining_batches))
        };
        if alloc == 0 {
            return None;
        }
        allocations.push(alloc);
        rem_budget = rem_budget.saturating_sub(alloc);
        rem_regions = rem_regions.saturating_sub(count);
    }
    Some(allocations)
}

/// Resolves summed [`RegionScanBounds`] for one `MergeScan` occurrence by extracting its
/// base-table predicates, grouping selected regions in $O(R)$ from `physical_table_route`,
/// slicing shared work units from `scope`, fanning out one batch RPC per peer, reclaiming
/// unused work units, and merging all-or-nothing across `selected_regions`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_occurrence_scan_bounds(
    scope: &JoinScanBoundsQueryScope,
    occurrence_key: MergeScanOccurrenceKey,
    remote_plan: &LogicalPlan,
    table_info: &TableInfo,
    physical_table_id: TableId,
    physical_table_route: &PhysicalTableRouteValue,
    selected_regions: &[RegionId],
    query_ctx: &Arc<QueryContext>,
    region_query_handler: &RegionQueryHandlerRef,
) -> Option<RegionScanBounds> {
    if !scope.contains(occurrence_key)
        || Instant::now() >= scope.deadline
        || physical_table_id != table_info.table_id()
        || query_context_has_read_fences(query_ctx)
    {
        return None;
    }

    let extracted = extract_scan_bounds_subplan(remote_plan, table_info, scope.deadline)?;
    if selected_regions.is_empty() {
        return Some(EMPTY_SCAN_BOUNDS);
    }

    let peer_batches = group_regions_by_peer_single_route(
        physical_table_route,
        selected_regions,
        query_ctx.read_preference(),
        scope.deadline,
    )?;

    let scan_budget = scope.reserve_scan_budget(selected_regions.len());
    if scan_budget == 0 {
        return None;
    }

    let batch_counts: Vec<usize> = peer_batches.values().map(|(_, ids)| ids.len()).collect();
    let Some(batch_allocs) = slice_work_units_proportionally(scan_budget, &batch_counts) else {
        scope.settle_scan_budget(scan_budget, 0);
        return None;
    };

    let header = Some(RegionRequestHeader {
        tracing_context: TracingContext::from_current_span().to_w3c(),
        dbname: query_ctx.get_db_string(),
        query_context: Some(query_ctx.as_ref().clone().into()),
    });
    let table_id = table_info.table_id();
    let deadline = scope.deadline;

    let futures = peer_batches
        .into_values()
        .zip(batch_allocs.iter().copied())
        .map(|((peer, region_ids), alloc)| {
            let handler = region_query_handler.clone();
            let semaphore = scope.peer_semaphore.clone();
            let header = header.clone();
            let expected_columns = extracted.expected_columns.clone();
            let filters = extracted.filters.clone();
            async move {
                let _permit = tokio::time::timeout_at(deadline.into(), semaphore.acquire())
                    .await
                    .ok()?
                    .ok()?;
                if Instant::now() >= deadline {
                    return None;
                }
                let req = BatchScanBoundsRequest {
                    header,
                    table_id,
                    region_ids: region_ids.clone(),
                    expected_columns,
                    filters,
                    deadline,
                    max_work_units: Some(alloc),
                };
                let target = RegionQueryTarget::new(peer);
                let response = tokio::time::timeout_at(
                    deadline.into(),
                    handler.do_get_scan_bounds(&target, req),
                )
                .await
                .ok()??;
                Some((region_ids, response))
            }
        });

    let responses = join_all(futures).await;
    let mut total_consumed = 0usize;
    let mut exceeded = false;
    for (resp, alloc) in responses.iter().zip(batch_allocs) {
        let used = match resp {
            // The Flight client also converts transport failures into an
            // all-unknown reply. No work was reported in either case.
            None => alloc,
            Some((_, r))
                if r.consumed_work_units == 0 && r.regions.iter().all(|e| e.bounds.is_none()) =>
            {
                alloc
            }
            Some((_, r)) => {
                exceeded |= r.consumed_work_units > alloc;
                r.consumed_work_units
            }
        };
        total_consumed = total_consumed.saturating_add(used);
    }
    scope.settle_scan_budget(scan_budget, total_consumed);

    if exceeded || Instant::now() >= deadline {
        return None;
    }

    // The route partitions selected regions into disjoint batches. Check each batch
    // against its own request so one peer cannot supply another peer's missing region.
    let mut total = EMPTY_SCAN_BOUNDS;
    for response in responses {
        let (region_ids, response) = response?;
        let entries = response
            .regions
            .into_iter()
            .map(|entry| (entry.region_id, entry.bounds));
        let batch = merge_all_or_nothing_region_bounds(&region_ids, entries)?;
        total = checked_add_bounds(total, batch)?;
    }
    Some(total)
}

#[cfg(test)]
mod tests {
    use std::sync::RwLock;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use api::v1::region::{RemoteDynFilterUnregister, RemoteDynFilterUpdate};
    use async_trait::async_trait;
    use common_meta::rpc::router::{Region, RegionRoute};
    use common_query::request::{BatchScanBoundsResponse, QueryRequest, RegionScanBoundsEntry};
    use common_recordbatch::SendableRecordBatchStream;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::execution::config::SessionConfig;
    use datafusion::functions::string::concat;
    use datafusion::functions_aggregate::count::count;
    use datafusion_expr::{LogicalPlanBuilder, LogicalTableSource, col, lit};
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use session::context::QueryContextBuilder;
    use table::metadata::{TableIdent, TableInfoBuilder, TableMetaBuilder};
    use table::requests::TableOptions;

    use super::*;
    use crate::options::FLOW_RETURN_REGION_SEQ;
    use crate::region_query::RegionQueryHandler;

    fn test_mito_table_info(table_id: TableId, name: &str) -> TableInfo {
        let schema = Arc::new(Schema::new(vec![
            ColumnSchema::new("host", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("other_tag", ConcreteDataType::string_datatype(), true),
            ColumnSchema::new("status", ConcreteDataType::int32_datatype(), true),
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
        ]));
        let meta = TableMetaBuilder::empty()
            .schema(schema)
            .primary_key_indices(vec![0, 1])
            .value_indices(vec![2])
            .engine(MITO_ENGINE)
            .next_column_id(10)
            .column_ids(vec![1, 2, 3, 4])
            .options(TableOptions::default())
            .build()
            .unwrap();
        TableInfoBuilder::new(name, meta)
            .ident(TableIdent {
                table_id,
                version: 1,
            })
            .table_type(TableType::Base)
            .build()
            .unwrap()
    }

    fn test_logical_source(info: &TableInfo) -> Arc<LogicalTableSource> {
        Arc::new(LogicalTableSource::new(
            info.meta.schema.arrow_schema().clone(),
        ))
    }

    fn ts_ms(v: i64) -> Expr {
        Expr::Literal(ScalarValue::TimestampMillisecond(Some(v), None), None)
    }

    fn test_route(leaders: &[(RegionId, &Peer)]) -> PhysicalTableRouteValue {
        PhysicalTableRouteValue::new(
            leaders
                .iter()
                .map(|&(id, peer)| RegionRoute {
                    region: Region {
                        id,
                        ..Default::default()
                    },
                    leader_peer: Some(peer.clone()),
                    ..Default::default()
                })
                .collect(),
        )
    }

    #[derive(Default)]
    struct CountingBoundsHandler {
        calls: AtomicUsize,
        requests: Mutex<Vec<(Peer, BatchScanBoundsRequest)>>,
        unimplemented: bool,
        consumed_per_region: usize,
        bounds_by_region: HashMap<RegionId, Option<RegionScanBounds>>,
        response_ids_by_peer: HashMap<u64, Vec<RegionId>>,
    }

    #[async_trait]
    impl RegionQueryHandler for CountingBoundsHandler {
        async fn select_target(
            &self,
            _read_preference: ReadPreference,
            _region_id: RegionId,
        ) -> crate::error::Result<RegionQueryTarget> {
            panic!("scan_bounds must use single-route O(R) peer grouping, never select_target")
        }

        async fn do_get(
            &self,
            _target: &RegionQueryTarget,
            _request: QueryRequest,
        ) -> crate::error::Result<SendableRecordBatchStream> {
            unimplemented!()
        }

        async fn handle_remote_dyn_filter_update(
            &self,
            _target: &RegionQueryTarget,
            _query_id: String,
            _update: RemoteDynFilterUpdate,
        ) -> crate::error::Result<()> {
            unimplemented!()
        }

        async fn handle_remote_dyn_filter_unregister(
            &self,
            _target: &RegionQueryTarget,
            _query_id: String,
            _unregister: RemoteDynFilterUnregister,
        ) -> crate::error::Result<()> {
            unimplemented!()
        }

        async fn do_get_scan_bounds(
            &self,
            target: &RegionQueryTarget,
            request: BatchScanBoundsRequest,
        ) -> Option<BatchScanBoundsResponse> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.requests
                .lock()
                .unwrap()
                .push((target.peer().clone(), request.clone()));
            if self.unimplemented {
                return Some(BatchScanBoundsResponse::unknown_for_regions(
                    &request.region_ids,
                ));
            }
            let regions = self
                .response_ids_by_peer
                .get(&target.peer().id)
                .unwrap_or(&request.region_ids)
                .iter()
                .map(|&id| RegionScanBoundsEntry {
                    region_id: id,
                    bounds: self.bounds_by_region.get(&id).copied().flatten(),
                })
                .collect();
            let consumed = self.consumed_per_region * request.region_ids.len();
            Some(BatchScanBoundsResponse {
                regions,
                consumed_work_units: consumed,
            })
        }
    }

    #[test]
    fn test_scan_bounds_read_fences_no_join_and_disabled_gate_zero_rpcs() {
        let info = test_mito_table_info(100, "events");
        let src = test_logical_source(&info);

        // 1. Plain SELECT / Aggregate / TopK without Join -> None (0 RPCs).
        let plain_select = MergeScanLogicalPlan::new(
            LogicalPlanBuilder::scan("events", src.clone(), None)
                .unwrap()
                .filter(col("ts").gt_eq(ts_ms(10)))
                .unwrap()
                .limit(0, Some(10))
                .unwrap()
                .build()
                .unwrap(),
            false,
        )
        .with_remote_dyn_filter_producer_id(RemoteDynFilterProducerId::new(1))
        .into_logical_plan();

        let mut cfg = SessionConfig::new().with_target_partitions(4);
        let mut enabled = cfg.clone();
        enabled
            .options_mut()
            .extensions
            .insert(JoinScanBoundsOptions {
                enabled: true,
                ..Default::default()
            });
        let state = SessionStateBuilder::new()
            .with_config(enabled.clone())
            .build();
        assert!(build_join_scan_bounds_query_scope(&plain_select, &state).is_none());

        // Build a valid 2-occurrence Self-Join plan.
        let left_scan = MergeScanLogicalPlan::new(
            LogicalPlanBuilder::scan("events", src.clone(), None)
                .unwrap()
                .filter(col("ts").lt(ts_ms(10_000)))
                .unwrap()
                .build()
                .unwrap(),
            false,
        )
        .with_remote_dyn_filter_producer_id(RemoteDynFilterProducerId::new(1))
        .into_logical_plan();
        let right_scan = MergeScanLogicalPlan::new(
            LogicalPlanBuilder::scan("events", src.clone(), None)
                .unwrap()
                .filter(col("ts").lt(ts_ms(10)))
                .unwrap()
                .build()
                .unwrap(),
            false,
        )
        .with_remote_dyn_filter_producer_id(RemoteDynFilterProducerId::new(2))
        .into_logical_plan();
        let self_join = LogicalPlanBuilder::from(left_scan.clone())
            .alias("e1")
            .unwrap()
            .join(
                LogicalPlanBuilder::from(right_scan.clone())
                    .alias("e2")
                    .unwrap()
                    .build()
                    .unwrap(),
                JoinType::Inner,
                (vec!["e1.host"], vec!["e2.host"]),
                None,
            )
            .unwrap()
            .build()
            .unwrap();

        // A local Filter above a MergeScan becomes FilterExec, which blocks ReorderPartitionedJoin,
        // so scan bounds must skip collection instead of issuing unused RPCs.
        let locally_filtered_join = LogicalPlanBuilder::from(left_scan)
            .filter(col("host").is_not_null())
            .unwrap()
            .alias("e1")
            .unwrap()
            .join(
                LogicalPlanBuilder::from(right_scan)
                    .alias("e2")
                    .unwrap()
                    .build()
                    .unwrap(),
                JoinType::Inner,
                (vec!["e1.host"], vec!["e2.host"]),
                None,
            )
            .unwrap()
            .build()
            .unwrap();
        assert!(build_join_scan_bounds_query_scope(&locally_filtered_join, &state).is_none());

        // Both an absent extension and the default options must skip planning RPCs.
        let unset = SessionStateBuilder::new().with_config(cfg.clone()).build();
        assert!(build_join_scan_bounds_query_scope(&self_join, &unset).is_none());
        cfg.options_mut()
            .extensions
            .insert(JoinScanBoundsOptions::default());
        let disabled = SessionStateBuilder::new().with_config(cfg).build();
        assert!(build_join_scan_bounds_query_scope(&self_join, &disabled).is_none());

        // Explicit opt-in admits both self-join occurrences.
        let scope = build_join_scan_bounds_query_scope(&self_join, &state)
            .expect("self-join should be admitted");
        assert!(scope.contains(MergeScanOccurrenceKey::ProducerId(
            RemoteDynFilterProducerId::new(1)
        )));
        assert!(scope.contains(MergeScanOccurrenceKey::ProducerId(
            RemoteDynFilterProducerId::new(2)
        )));

        for (parallelism, reorder, repartition) in
            [(1, true, true), (4, false, true), (4, true, false)]
        {
            let mut cfg = enabled.clone().with_target_partitions(parallelism);
            cfg.options_mut().optimizer.join_reordering = reorder;
            cfg.options_mut().optimizer.repartition_joins = repartition;
            let state = SessionStateBuilder::new().with_config(cfg).build();
            assert!(build_join_scan_bounds_query_scope(&self_join, &state).is_none());
        }

        // 2. CTE Aggregate + LIMIT 5 join (`cte_join_build_side`) -> None (0 RPCs).
        let cte_agg = MergeScanLogicalPlan::new(
            LogicalPlanBuilder::scan("events", src.clone(), None)
                .unwrap()
                .aggregate(vec![col("host")], vec![count(col("ts"))])
                .unwrap()
                .limit(0, Some(5))
                .unwrap()
                .build()
                .unwrap(),
            false,
        )
        .with_remote_dyn_filter_producer_id(RemoteDynFilterProducerId::new(4))
        .into_logical_plan();
        let base_scan = MergeScanLogicalPlan::new(
            LogicalPlanBuilder::scan("events", src, None)
                .unwrap()
                .build()
                .unwrap(),
            false,
        )
        .with_remote_dyn_filter_producer_id(RemoteDynFilterProducerId::new(3))
        .into_logical_plan();
        let cte_join = LogicalPlanBuilder::from(base_scan)
            .alias("t")
            .unwrap()
            .join(
                LogicalPlanBuilder::from(cte_agg)
                    .alias("td")
                    .unwrap()
                    .build()
                    .unwrap(),
                JoinType::LeftSemi,
                (vec!["t.host"], vec!["td.host"]),
                None,
            )
            .unwrap()
            .build()
            .unwrap();
        assert!(build_join_scan_bounds_query_scope(&cte_join, &state).is_none());

        // 3. Read fences must skip collection even when the option is enabled.
        let snap_ctx = QueryContext::arc();
        snap_ctx.set_snapshot(RegionId::new(100, 0).as_u64(), 99);
        assert!(query_context_has_read_fences(&snap_ctx));
        let mut snap_state = state.clone();
        snap_state.config_mut().set_extension(snap_ctx.clone());
        assert!(build_join_scan_bounds_query_scope(&self_join, &snap_state).is_none());
        assert_eq!(snap_ctx.snapshots().len(), 1);

        let sst_min_ctx = Arc::new(
            QueryContextBuilder::default()
                .sst_min_sequences(Arc::new(RwLock::new(HashMap::from([(
                    RegionId::new(100, 0).as_u64(),
                    5_u64,
                )]))))
                .build(),
        );
        let mut sst_min_state = state.clone();
        sst_min_state.config_mut().set_extension(sst_min_ctx);
        assert!(build_join_scan_bounds_query_scope(&self_join, &sst_min_state).is_none());

        let flow_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(FLOW_RETURN_REGION_SEQ.to_string(), "true".to_string())
                .build(),
        );
        let mut flow_state = state.clone();
        flow_state.config_mut().set_extension(flow_ctx);
        assert!(build_join_scan_bounds_query_scope(&self_join, &flow_state).is_none());

        let bad_flow_ctx = Arc::new(
            QueryContextBuilder::default()
                .set_extension(FLOW_RETURN_REGION_SEQ.to_string(), "not_a_bool".to_string())
                .build(),
        );
        let mut bad_flow_state = state.clone();
        bad_flow_state.config_mut().set_extension(bad_flow_ctx);
        assert!(build_join_scan_bounds_query_scope(&self_join, &bad_flow_state).is_none());

        // 4. Local structural caps guaranteed to trigger `CollectLeft` must skip bounds RPCs,
        //    while caps at/above the row or primitive byte thresholds remain eligible.
        let sort_exprs = vec![col("ts").sort(true, false)];
        let make_merge_sort_join = |fetch: Option<usize>, project_primitive_only: bool| {
            let left_side = MergeScanLogicalPlan::new(
                LogicalPlanBuilder::scan("events", test_logical_source(&info), None)
                    .unwrap()
                    .build()
                    .unwrap(),
                false,
            )
            .with_remote_dyn_filter_producer_id(RemoteDynFilterProducerId::new(10))
            .into_logical_plan();
            let right_base = MergeScanLogicalPlan::new(
                LogicalPlanBuilder::scan("events", test_logical_source(&info), None)
                    .unwrap()
                    .build()
                    .unwrap(),
                false,
            )
            .with_remote_dyn_filter_producer_id(RemoteDynFilterProducerId::new(11))
            .into_logical_plan();
            let right_sorted = crate::dist_plan::MergeSortLogicalPlan::new(
                Arc::new(right_base),
                sort_exprs.clone(),
                fetch,
            )
            .into_logical_plan();
            let right_side = if project_primitive_only {
                LogicalPlanBuilder::from(right_sorted)
                    .project(vec![col("ts"), col("status")])
                    .unwrap()
                    .build()
                    .unwrap()
            } else {
                right_sorted
            };
            let join_key = if project_primitive_only { "ts" } else { "host" };
            LogicalPlanBuilder::from(left_side)
                .alias("l")
                .unwrap()
                .join(
                    LogicalPlanBuilder::from(right_side)
                        .alias("r")
                        .unwrap()
                        .build()
                        .unwrap(),
                    JoinType::Inner,
                    (vec![format!("l.{join_key}")], vec![format!("r.{join_key}")]),
                    None,
                )
                .unwrap()
                .build()
                .unwrap()
        };

        // Small MergeSort fetch (1 < 131_072) guarantees CollectLeft -> skip RPCs.
        assert!(
            build_join_scan_bounds_query_scope(&make_merge_sort_join(Some(1), false), &state)
                .is_none()
        );
        // Larger MergeSort fetch (200_000 >= 131_072) stays Partitioned -> admit both sides.
        assert!(
            build_join_scan_bounds_query_scope(&make_merge_sort_join(Some(200_000), false), &state)
                .is_some()
        );
        // Unbounded MergeSort stays Partitioned -> admit both sides.
        assert!(
            build_join_scan_bounds_query_scope(&make_merge_sort_join(None, false), &state)
                .is_some()
        );
        // All-primitive projection (`ts`: 8 B + `status`: 4 B = 12 B/row):
        // - 100 rows => 1_200 B < 1 MiB and 100 < 131_072 => CollectLeft -> skip RPCs.
        // - 100_000 rows => 1_200_000 B >= 1 MiB (even though < 131_072 rows) => Partitioned -> admit.
        assert!(
            build_join_scan_bounds_query_scope(&make_merge_sort_join(Some(100), true), &state)
                .is_none()
        );
        assert!(
            build_join_scan_bounds_query_scope(&make_merge_sort_join(Some(100_000), true), &state)
                .is_some()
        );
        // Threshold = 0 disables CollectLeft by row count -> even LIMIT 1 remains eligible.
        let mut no_collect_cfg = enabled;
        no_collect_cfg
            .options_mut()
            .optimizer
            .hash_join_single_partition_threshold_rows = 0;
        let no_collect_state = SessionStateBuilder::new()
            .with_config(no_collect_cfg)
            .build();
        assert!(
            build_join_scan_bounds_query_scope(
                &make_merge_sort_join(Some(1), false),
                &no_collect_state
            )
            .is_some()
        );
    }

    #[test]
    fn test_scan_bounds_side_local_extraction_alias_and_limit_safety() {
        let info = test_mito_table_info(100, "events");
        let src = test_logical_source(&info);
        let deadline = Instant::now() + Duration::from_secs(2);

        // 1. Pure alias pass-through: Filter(h = 'a') -> Projection(host AS h) -> TableScan
        //    maps `h` back to base `host` (column_id = 1).
        let alias_plan = LogicalPlanBuilder::scan("events", src.clone(), None)
            .unwrap()
            .project(vec![col("host").alias("h"), col("ts")])
            .unwrap()
            .filter(col("h").eq(lit("a")))
            .unwrap()
            .build()
            .unwrap();
        let extracted = extract_scan_bounds_subplan(&alias_plan, &info, deadline).unwrap();
        assert_eq!(extracted.filters.as_ref(), &[col("host").eq(lit("a"))]);
        assert!(
            extracted
                .expected_columns
                .iter()
                .any(|c| c.name == "host" && c.binding.column_id == 1)
        );

        // 2. Filter(host = 'b') -> Limit(10) -> Projection(other_tag AS host) -> TableScan:
        //    MUST NOT bind `host = 'b'` across Limit(10) to base `host` (or `other_tag`)!
        let limit_alias_plan = LogicalPlanBuilder::scan("events", src.clone(), None)
            .unwrap()
            .project(vec![col("other_tag").alias("host"), col("ts")])
            .unwrap()
            .limit(0, Some(10))
            .unwrap()
            .filter(col("host").eq(lit("b")))
            .unwrap()
            .build()
            .unwrap();
        let extracted_limit =
            extract_scan_bounds_subplan(&limit_alias_plan, &info, deadline).unwrap();
        assert!(
            extracted_limit.filters.is_empty(),
            "outer filter above Limit must not be pushed into RegionScanBoundsRequest: {:?}",
            extracted_limit.filters
        );

        let offset = LogicalPlanBuilder::from(alias_plan.clone())
            .limit(1, Some(10))
            .unwrap()
            .build()
            .unwrap();
        assert!(extract_scan_bounds_subplan(&offset, &info, deadline).is_none());

        // 3. Filter(host = 'ab') -> Projection(concat(host, 'b') AS host) -> TableScan:
        //    computed redefining projection drops outer filter safely without binding to base `host`.
        let computed_alias_plan = LogicalPlanBuilder::scan("events", src.clone(), None)
            .unwrap()
            .project(vec![
                concat().call(vec![col("host"), lit("b")]).alias("host"),
            ])
            .unwrap()
            .filter(col("host").eq(lit("ab")))
            .unwrap()
            .build()
            .unwrap();
        let extracted_computed =
            extract_scan_bounds_subplan(&computed_alias_plan, &info, deadline).unwrap();
        assert!(extracted_computed.filters.is_empty());

        // 4. ASOF-style precursor join: `l LEFT JOIN r ON l.host = r.host AND r.ts <= l.ts WHERE l.ts >= 1000`
        //    `l` gets `ts >= 1000`, while `r` is extracted in isolation and has NO `ts >= 1000` bound!
        let left_remote = LogicalPlanBuilder::scan("events", src.clone(), None)
            .unwrap()
            .filter(col("ts").gt_eq(ts_ms(1000)))
            .unwrap()
            .build()
            .unwrap();
        let right_remote = LogicalPlanBuilder::scan("events", src.clone(), None)
            .unwrap()
            .build()
            .unwrap();
        let left_ext = extract_scan_bounds_subplan(&left_remote, &info, deadline).unwrap();
        let right_ext = extract_scan_bounds_subplan(&right_remote, &info, deadline).unwrap();
        assert_eq!(left_ext.filters.as_ref(), &[col("ts").gt_eq(ts_ms(1000))]);
        assert!(right_ext.filters.is_empty());

        // 5. Missing or duplicate ColumnIds in TableInfo -> returns None immediately.
        let mut bad_info = info.clone();
        bad_info.meta.column_ids = vec![1, 1, 3, 4];
        assert!(extract_scan_bounds_subplan(&left_remote, &bad_info, deadline).is_none());
        bad_info.meta.column_ids.clear();
        assert!(extract_scan_bounds_subplan(&left_remote, &bad_info, deadline).is_none());
    }

    #[test]
    fn test_scan_bounds_budget_settlement_order() {
        let keys = [1, 2, 3, 4].map(MergeScanOccurrenceKey::NodePtr);
        for (first, second, expected) in [(35, 6, 0), (6, 35, 0), (35, 1, 4), (1, 35, 4)] {
            let scope = JoinScanBoundsQueryScope::new(
                Instant::now() + Duration::from_secs(2),
                40,
                2,
                keys.into(),
            );
            let a = scope.reserve_scan_budget(1);
            let b = scope.reserve_scan_budget(1);
            assert_eq!((a, b), (10, 10));
            scope.settle_scan_budget(a, first);
            scope.settle_scan_budget(b, second);
            assert_eq!(scope.remaining_work_units(), expected);
            assert_eq!(scope.reserve_scan_budget(1), expected / 2);
        }
    }

    #[tokio::test]
    async fn test_scan_bounds_reject_misrouted_or_overflowing_peer_responses() {
        let info = test_mito_table_info(200, "events");
        let scan = LogicalPlanBuilder::scan("events", test_logical_source(&info), None)
            .unwrap()
            .build()
            .unwrap();
        let key = MergeScanOccurrenceKey::NodePtr(1);
        let a = RegionId::new(200, 0);
        let b = RegionId::new(200, 1);
        let p1 = Peer::new(1, "127.0.0.1:4001");
        let p2 = Peer::new(2, "127.0.0.1:4002");
        let route = test_route(&[(a, &p1), (b, &p2)]);
        let bound = RegionScanBounds {
            max_rows: 10,
            scan_cost_bytes: 100,
        };

        for (left, right, b_cost) in [
            // Both replies together cover [a, b] exactly once, but the wrong peer answered.
            (vec![a, b], vec![], 100),
            (vec![b], vec![a], 100),
            // Each batch is valid, but their combined byte count overflows.
            (vec![a], vec![b], u64::MAX),
        ] {
            let scope = JoinScanBoundsQueryScope::new(
                Instant::now() + Duration::from_secs(2),
                20,
                2,
                [key].into(),
            );
            let b_bound = RegionScanBounds {
                scan_cost_bytes: b_cost,
                ..bound
            };
            let handler = Arc::new(CountingBoundsHandler {
                consumed_per_region: 2,
                bounds_by_region: HashMap::from([(a, Some(bound)), (b, Some(b_bound))]),
                response_ids_by_peer: HashMap::from([(p1.id, left), (p2.id, right)]),
                ..Default::default()
            });
            let handler_ref: RegionQueryHandlerRef = handler.clone();
            let bounds = resolve_occurrence_scan_bounds(
                &scope,
                key,
                &scan,
                &info,
                200,
                &route,
                &[a, b],
                &QueryContext::arc(),
                &handler_ref,
            )
            .await;
            assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
            assert_eq!(bounds, None);
            assert_eq!(scope.remaining_work_units(), 16);
        }
    }

    #[tokio::test]
    async fn test_scan_bounds_single_route_batching_budget_reclamation_and_unimplemented_fallback()
    {
        let info = test_mito_table_info(200, "events");
        let src = test_logical_source(&info);
        let r0 = RegionId::new(200, 0);
        let r1 = RegionId::new(200, 1);
        let r2 = RegionId::new(200, 2);
        let p1 = Peer::new(1, "127.0.0.1:4001");
        let p2 = Peer::new(2, "127.0.0.1:4002");

        let route = test_route(&[(r0, &p1), (r1, &p1), (r2, &p2)]);

        let scan_a = LogicalPlanBuilder::scan("events", src.clone(), None)
            .unwrap()
            .filter(col("ts").lt(ts_ms(10_000)))
            .unwrap()
            .build()
            .unwrap();
        let scan_b = LogicalPlanBuilder::scan("events", src, None)
            .unwrap()
            .filter(col("ts").lt(ts_ms(10)))
            .unwrap()
            .build()
            .unwrap();

        let key_a = MergeScanOccurrenceKey::ProducerId(RemoteDynFilterProducerId::new(1));
        let key_b = MergeScanOccurrenceKey::ProducerId(RemoteDynFilterProducerId::new(2));
        let scope = JoinScanBoundsQueryScope::new(
            Instant::now() + Duration::from_secs(2),
            60,
            4,
            [key_a, key_b].into(),
        );

        let handler = Arc::new(CountingBoundsHandler {
            consumed_per_region: 2,
            bounds_by_region: HashMap::from([
                (
                    r0,
                    Some(RegionScanBounds {
                        max_rows: 100,
                        scan_cost_bytes: 1_000,
                    }),
                ),
                (
                    r1,
                    Some(RegionScanBounds {
                        max_rows: 200,
                        scan_cost_bytes: 2_000,
                    }),
                ),
                (
                    r2,
                    Some(RegionScanBounds {
                        max_rows: 50,
                        scan_cost_bytes: 500,
                    }),
                ),
            ]),
            ..Default::default()
        });
        let handler_ref: RegionQueryHandlerRef = handler.clone();
        let query_ctx = QueryContext::arc();

        // Occurrence A across 3 regions on 2 peers -> sends exactly 2 batched RPCs (Peer 1: [r0, r1], Peer 2: [r2]),
        // never calling `select_target`, consumes 3 * 2 = 6 units out of 30 reserved, and refunds 24 units -> 54 left!
        let bounds_a = resolve_occurrence_scan_bounds(
            &scope,
            key_a,
            &scan_a,
            &info,
            200,
            &route,
            &[r0, r1, r2],
            &query_ctx,
            &handler_ref,
        )
        .await
        .unwrap();
        assert_eq!(
            bounds_a,
            RegionScanBounds {
                max_rows: 350,
                scan_cost_bytes: 3_500,
            }
        );
        assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
        assert_eq!(scope.remaining_work_units(), 54);

        // Occurrence B (Self-Join second occurrence) runs with its own predicate `ts < 10` over `[r0]`!
        let bounds_b = resolve_occurrence_scan_bounds(
            &scope,
            key_b,
            &scan_b,
            &info,
            200,
            &route,
            &[r0],
            &query_ctx,
            &handler_ref,
        )
        .await
        .unwrap();
        assert_eq!(
            bounds_b,
            RegionScanBounds {
                max_rows: 100,
                scan_cost_bytes: 1_000,
            }
        );
        assert_eq!(handler.calls.load(Ordering::SeqCst), 3);
        assert_eq!(scope.remaining_work_units(), 52);

        {
            let recorded = handler.requests.lock().unwrap();
            assert_eq!(recorded[0].0, p1);
            assert_eq!(recorded[0].1.region_ids, vec![r0, r1]);
            assert_eq!(
                recorded[0].1.filters.as_ref(),
                &[col("ts").lt(ts_ms(10_000))]
            );
            assert_eq!(recorded[1].0, p2);
            assert_eq!(recorded[1].1.region_ids, vec![r2]);
            assert_eq!(recorded[2].1.filters.as_ref(), &[col("ts").lt(ts_ms(10))]);
        }

        // A single range inspection can cross its reservation. Debit the
        // overage against later scans and never return partial bounds.
        let small = JoinScanBoundsQueryScope::new(
            Instant::now() + Duration::from_secs(2),
            2,
            1,
            [key_a, key_b].into(),
        );
        assert!(
            resolve_occurrence_scan_bounds(
                &small,
                key_a,
                &scan_a,
                &info,
                200,
                &route,
                &[r0],
                &query_ctx,
                &handler_ref,
            )
            .await
            .is_none()
        );
        assert_eq!(small.remaining_work_units(), 0);

        // Pre-upgrade datanode returning `Status::unimplemented` (mapped to unknown_for_regions) degrades cleanly to None.
        let unimpl_handler: RegionQueryHandlerRef = Arc::new(CountingBoundsHandler {
            unimplemented: true,
            ..Default::default()
        });
        let scope2 = JoinScanBoundsQueryScope::new(
            Instant::now() + Duration::from_secs(2),
            60,
            4,
            [key_a].into(),
        );
        assert_eq!(
            resolve_occurrence_scan_bounds(
                &scope2,
                key_a,
                &scan_a,
                &info,
                200,
                &route,
                &[r0, r1, r2],
                &query_ctx,
                &unimpl_handler,
            )
            .await,
            None
        );
        assert_eq!(scope2.remaining_work_units(), 0);
    }

    #[test]
    fn test_scan_bounds_reject_incomplete_or_ambiguous_region_sets() {
        let a = RegionId::new(200, 0);
        let b = RegionId::new(200, 1);
        let c = RegionId::new(200, 2);
        let bound = Some(RegionScanBounds {
            max_rows: 10,
            scan_cost_bytes: 100,
        });
        let overflow = Some(RegionScanBounds {
            max_rows: u64::MAX,
            scan_cost_bytes: 1,
        });
        assert_eq!(
            merge_all_or_nothing_region_bounds(&[], Vec::new()),
            Some(RegionScanBounds {
                max_rows: 0,
                scan_cost_bytes: 0,
            })
        );
        assert_eq!(
            merge_all_or_nothing_region_bounds(&[], vec![(a, bound)]),
            None
        );
        for entries in [
            vec![(a, bound)],
            vec![(a, bound), (b, None)],
            vec![(a, bound), (a, bound)],
            vec![(a, bound), (b, bound), (a, bound)],
            vec![(a, bound), (c, bound)],
            vec![(a, bound), (b, bound), (c, bound)],
            vec![(a, bound), (b, overflow)],
        ] {
            assert_eq!(merge_all_or_nothing_region_bounds(&[a, b], entries), None);
        }
    }
}
