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
//! extraction, single-route peer batching, shared query work-unit budgeting, and bucket-source
//! first-key hinting.

use std::cmp::Ordering;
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
use datafusion_common::{Column, JoinType, Result as DfResult, ScalarValue};
use datafusion_expr::expr::{Cast, Exists, InSubquery, SetComparison};
use datafusion_expr::logical_plan::Aggregate;
use datafusion_expr::utils::split_conjunction;
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, SkipType, TableScan,
    UserDefinedLogicalNode,
};
use datatypes::arrow::datatypes::DataType as ArrowDataType;
use datatypes::data_type::DataType;
use futures::future::join_all;
use session::ReadPreference;
use session::context::QueryContext;
use store_api::region_engine::{
    ExpectedScanColumn, FirstKeyRange, RegionScanBounds, ScanColumnBinding,
};
use store_api::storage::{ColumnId, RegionId, TableId};
use table::metadata::{TableInfo, TableType};
use table::table::adapter::DfTableProviderAdapter;
use tokio::sync::Semaphore;

use crate::dist_plan::merge_scan::MergeScanBucketPlanInput;
use crate::dist_plan::{MergeScanLogicalPlan, RemoteDynFilterProducerId};
use crate::optimizer::time_range_chunk::flow_watermark_guard;
use crate::options::{FlowQueryExtensions, TimeRangeChunkOptions};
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
    bucket_occurrences: HashSet<MergeScanOccurrenceKey>,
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
        bucket_occurrences: HashSet<MergeScanOccurrenceKey>,
    ) -> Self {
        let unstarted_scans = eligible_occurrences.union(&bucket_occurrences).count();
        Self {
            deadline,
            budget: Mutex::new(ScanBudget {
                unspent: max_work_units,
                reserved: 0,
                unstarted_scans,
            }),
            peer_semaphore: Arc::new(Semaphore::new(max_concurrent_peers.max(1))),
            eligible_occurrences,
            bucket_occurrences,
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

    /// Returns whether `key` may resolve bucket-source planning inputs in this query.
    fn is_bucket_candidate(&self, key: MergeScanOccurrenceKey) -> bool {
        self.bucket_occurrences.contains(&key)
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

/// How far a query's read fences admit Frontend planning-time scan inputs.
///
/// Bucket inputs use this enum, while `query_context_has_read_fences` remains stricter
/// for join row bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScanBoundsFence {
    /// No read fence: join row bounds and bucket inputs are both admitted.
    Clear,
    /// Explicit snapshots or Flow terminal watermarks admit only bucket inputs.
    BucketOnly,
    /// `sst_min_sequences` bounds, incremental or sink Flow reads, or malformed Flow extensions.
    Blocked,
}

fn scan_bounds_fence(query_ctx: &QueryContext) -> ScanBoundsFence {
    if !query_ctx.sst_min_sequences().is_empty() {
        return ScanBoundsFence::Blocked;
    }
    match flow_watermark_guard(query_ctx) {
        Some(false) if query_ctx.snapshots().is_empty() => ScanBoundsFence::Clear,
        Some(_) => ScanBoundsFence::BucketOnly,
        None => ScanBoundsFence::Blocked,
    }
}

/// Returns `true` when `query_ctx` carries any sequence snapshot fences, `sst_min_sequences`
/// bounds, or Flow extensions (`FlowQueryExtensions`), including a terminal region-watermark
/// request, or when Flow extension parsing fails.
///
/// Deliberately stricter than `ScanBoundsFence`: explicit snapshots and Flow's terminal
/// watermark admit bucket inputs only, not join row bounds.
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

/// Returns `true` when a bucket-source planning request may ask a datanode for region scan
/// bounds under `query_ctx`. Explicit snapshots and Flow's terminal watermark admit bucket
/// hints; `sst_min_sequences`, incremental or sink Flow reads, and malformed Flow extensions
/// block them.
pub fn bucket_scan_bounds_allowed(query_ctx: &QueryContext) -> bool {
    scan_bounds_fence(query_ctx) != ScanBoundsFence::Blocked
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
    expr_contains(expr, |node| matches!(node, Expr::Unnest(_)))
}

fn expr_contains(expr: &Expr, predicate: impl Fn(&Expr) -> bool) -> bool {
    let mut found = false;
    let _ = expr.apply(|node| {
        if predicate(node) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

/// Inspects the post-Analyzer, post-Optimizer logical plan and builds a
/// [`JoinScanBoundsQueryScope`] iff join scan-bounds or bucket-source planning inputs are enabled,
/// the read fence permits them, and at least one candidate occurrence was admitted.
///
/// Explicit snapshots and a Flow terminal watermark admit only bucket-source inputs.
pub(crate) fn build_join_scan_bounds_query_scope(
    plan: &LogicalPlan,
    session_state: &SessionState,
) -> Option<Arc<JoinScanBoundsQueryScope>> {
    let config = session_state.config_options();
    let options = config
        .extensions
        .get::<JoinScanBoundsOptions>()
        .cloned()
        .unwrap_or_default();
    if options.timeout.is_zero() || options.max_work_units == 0 {
        return None;
    }

    let target_partitions = session_state.config().target_partitions();
    let can_repartition = target_partitions > 1 && config.optimizer.repartition_joins;
    // Only a repartitioned hash join can use the row bounds.
    let partitioned_hash_join = can_repartition && config.optimizer.prefer_hash_join;
    let join_switch = options.enabled && partitioned_hash_join && config.optimizer.join_reordering;
    let bucket_switch = (target_partitions == 1 || can_repartition)
        && config.optimizer.prefer_hash_join
        && config
            .extensions
            .get::<TimeRangeChunkOptions>()
            .is_some_and(TimeRangeChunkOptions::bucket_plan_admitted);
    // Both switches off: no query parses Flow extensions for nothing.
    if !join_switch && !bucket_switch {
        return None;
    }
    let fence = match session_state.config().get_extension::<QueryContext>() {
        Some(query_ctx) => scan_bounds_fence(&query_ctx),
        None => ScanBoundsFence::Clear,
    };
    if fence == ScanBoundsFence::Blocked {
        return None;
    }
    let join_admitted = join_switch && fence == ScanBoundsFence::Clear;
    let bucket_admitted = bucket_switch;

    let deadline = Instant::now().checked_add(options.timeout)?;
    let eligible_occurrences = if join_admitted {
        collect_eligible_join_occurrences(plan, deadline)?
    } else {
        HashSet::new()
    };
    let bucket_occurrences = if bucket_admitted {
        collect_bucket_occurrences(plan, deadline)?
    } else {
        HashSet::new()
    };
    if eligible_occurrences.is_empty() && bucket_occurrences.is_empty() {
        return None;
    }
    Some(Arc::new(JoinScanBoundsQueryScope::new(
        deadline,
        options.max_work_units,
        options.max_concurrent_peers,
        eligible_occurrences,
        bucket_occurrences,
    )))
}

fn collect_eligible_join_occurrences(
    plan: &LogicalPlan,
    deadline: Instant,
) -> Option<HashSet<MergeScanOccurrenceKey>> {
    let mut eligible = HashSet::new();
    let visited = visit_logical_plan_with_subqueries(plan, deadline, &mut |node| {
        if let LogicalPlan::Join(join) = node
            && is_candidate_hash_join(join.join_type, !join.on.is_empty(), join.null_aware)
            && let (Some((left_key, left_remote)), Some((right_key, right_remote))) = (
                find_side_merge_scan(&join.left, deadline),
                find_side_merge_scan(&join.right, deadline),
            )
            && remote_plan_preserves_scan_upper_bound(left_remote)
            && remote_plan_preserves_scan_upper_bound(right_remote)
        {
            eligible.insert(left_key);
            eligible.insert(right_key);
        }
    })
    .ok()?;

    if !matches!(visited, TreeNodeRecursion::Continue) || Instant::now() >= deadline {
        return None;
    }
    Some(eligible)
}

/// Collects `MergeScan` occurrences of an equijoin grouped by a plain non-empty aggregation.
///
/// The physical rule that consumes these inputs proves the join equality and the grouping
/// lineage itself; this only screens the shapes worth asking the datanodes about.
fn collect_bucket_occurrences(
    plan: &LogicalPlan,
    deadline: Instant,
) -> Option<HashSet<MergeScanOccurrenceKey>> {
    let mut candidates = HashSet::new();
    let visited = visit_logical_plan_with_subqueries(plan, deadline, &mut |node| {
        let LogicalPlan::Aggregate(aggregate) = node else {
            return;
        };
        if !is_plain_grouped_aggregate(aggregate) {
            return;
        }
        let Some((left, right)) = grouped_inner_join_sides(aggregate.input.as_ref(), deadline)
        else {
            return;
        };
        let (Some((left_key, left_remote)), Some((right_key, right_remote))) = (
            find_side_merge_scan(left, deadline),
            find_side_merge_scan(right, deadline),
        ) else {
            return;
        };
        // Both sides must carry bucket inputs: one side alone cannot pair buckets.
        if supports_bucket_scan_source(left_remote, deadline)
            && supports_bucket_scan_source(right_remote, deadline)
        {
            candidates.insert(left_key);
            candidates.insert(right_key);
        }
    })
    .ok()?;

    if !matches!(visited, TreeNodeRecursion::Continue) || Instant::now() >= deadline {
        return None;
    }
    Some(candidates)
}

/// Returns the physical column id of the table's leftmost primary key, if it has one.
///
/// A hint only describes a region's leftmost primary key, so asking for any other column would
/// make every datanode drop it.
fn first_primary_key_column_id(table_info: &TableInfo) -> Option<ColumnId> {
    let meta = &table_info.meta;
    meta.column_ids
        .get(*meta.primary_key_indices.first()?)
        .copied()
}

fn is_plain_grouped_aggregate(aggregate: &Aggregate) -> bool {
    !aggregate.group_expr.is_empty()
        && !aggregate
            .group_expr
            .iter()
            .any(|expr| expr_contains(expr, |node| matches!(node, Expr::GroupingSet(_))))
}

fn supports_bucket_scan_source(remote_plan: &LogicalPlan, deadline: Instant) -> bool {
    bucket_scan_source(remote_plan, deadline).is_some_and(remote_plan_preserves_scan_upper_bound)
}

/// Walks down from the input of one grouping through wrappers that keep its grouped rows, and
/// returns the sides of the equijoin they group.
fn grouped_inner_join_sides(
    mut plan: &LogicalPlan,
    deadline: Instant,
) -> Option<(&LogicalPlan, &LogicalPlan)> {
    loop {
        if Instant::now() >= deadline {
            return None;
        }
        match plan {
            LogicalPlan::Join(join)
                if join.join_type == JoinType::Inner && !join.on.is_empty() && !join.null_aware =>
            {
                return Some((&join.left, &join.right));
            }
            LogicalPlan::Projection(projection)
                if !projection.expr.iter().any(expr_contains_unnest) =>
            {
                plan = &projection.input;
            }
            LogicalPlan::Filter(filter) => plan = &filter.input,
            LogicalPlan::SubqueryAlias(alias) => plan = &alias.input,
            LogicalPlan::Repartition(repartition) => plan = &repartition.input,
            _ => return None,
        }
    }
}

/// Returns the plan whose table rows bound `remote_plan`, skipping one plain grouped aggregation
/// and everything above it: a filter over the aggregation's output is not a scan predicate.
fn bucket_scan_source(plan: &LogicalPlan, deadline: Instant) -> Option<&LogicalPlan> {
    let mut cursor = plan;
    loop {
        if Instant::now() >= deadline {
            return None;
        }
        match cursor {
            LogicalPlan::Aggregate(aggregate) => {
                return is_plain_grouped_aggregate(aggregate).then_some(aggregate.input.as_ref());
            }
            LogicalPlan::Projection(projection)
                if !projection.expr.iter().any(expr_contains_unnest) =>
            {
                cursor = &projection.input;
            }
            LogicalPlan::Filter(filter) => cursor = &filter.input,
            LogicalPlan::SubqueryAlias(alias) => cursor = &alias.input,
            LogicalPlan::Repartition(repartition) => cursor = &repartition.input,
            _ => return Some(plan),
        }
    }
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
/// (`Projection`, `Filter`, `SubqueryAlias`, `Sort`, `Limit`, `Repartition`).
///
/// An aggregation above the `MergeScan` is not such a wrapper: bucketing would then describe the
/// rows of the scan while the side consumes merged states from the regions.
fn find_side_merge_scan(
    mut plan: &LogicalPlan,
    deadline: Instant,
) -> Option<(MergeScanOccurrenceKey, &LogicalPlan)> {
    loop {
        if Instant::now() >= deadline {
            return None;
        }
        match plan {
            LogicalPlan::Projection(proj) if !proj.expr.iter().any(expr_contains_unnest) => {
                plan = &proj.input;
            }
            LogicalPlan::Filter(filter) => plan = &filter.input,
            LogicalPlan::SubqueryAlias(alias) => plan = &alias.input,
            LogicalPlan::Sort(sort) => plan = &sort.input,
            LogicalPlan::Limit(limit)
                if matches!(limit.get_skip_type(), Ok(SkipType::Literal(0))) =>
            {
                plan = &limit.input;
            }
            LogicalPlan::Repartition(rep) => plan = &rep.input,
            LogicalPlan::Extension(ext) => {
                let merge_scan = ext.node.as_any().downcast_ref::<MergeScanLogicalPlan>()?;
                return (!merge_scan.is_placeholder()).then(|| {
                    (
                        occurrence_key_for_node(ext.node.as_ref(), merge_scan),
                        merge_scan.input(),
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
    extract_scan_bounds_subplan_with_columns(remote_plan, table_info, &[], deadline)
}

/// [`extract_scan_bounds_subplan`] that also binds `pinned_column_ids`, so a request declares
/// columns it only needs a hint on even when no predicate references them.
fn extract_scan_bounds_subplan_with_columns(
    remote_plan: &LogicalPlan,
    table_info: &TableInfo,
    pinned_column_ids: &[ColumnId],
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
    for &column_id in pinned_column_ids {
        let col = base_columns_by_index
            .iter()
            .find(|col| col.binding.column_id == column_id)?;
        referenced_base_names.insert(col.name.clone());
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
    merge_all_or_nothing_region_scan(
        selected_regions,
        entries
            .into_iter()
            .map(|(region_id, bounds)| (region_id, bounds, None)),
        // Row bounds alone never report hints, so nothing is folded.
        &mut None::<FirstKeyEnvelope>,
    )
}

/// Strictly merges per-region scan inputs across `selected_regions`: the row bounds keep the
/// all-or-nothing rule of [`merge_all_or_nothing_region_bounds`], while each reported first-key
/// hint is folded into the occurrence-wide `hints` envelope, which the caller only holds for an
/// occurrence that asked for one. A missing hint never invalidates the bounds.
fn merge_all_or_nothing_region_scan(
    selected_regions: &[RegionId],
    entries: impl IntoIterator<Item = (RegionId, Option<RegionScanBounds>, Option<FirstKeyRange>)>,
    hints: &mut Option<FirstKeyEnvelope>,
) -> Option<RegionScanBounds> {
    let mut remaining: HashSet<_> = selected_regions.iter().copied().collect();
    if remaining.len() != selected_regions.len() {
        return None;
    }

    let mut total = EMPTY_SCAN_BOUNDS;
    for (region_id, bounds, hint) in entries {
        if !remaining.remove(&region_id) {
            return None;
        }
        total = checked_add_bounds(total, bounds?)?;
        if let Some(hints) = hints.as_mut() {
            hints.record(hint);
        }
    }
    remaining.is_empty().then_some(total)
}

/// Occurrence-wide first-key hint, folded one region at a time.
///
/// A region without a hint, or with one whose ends do not share the envelope's type, is final: the
/// envelope stays empty, so a later region can never narrow the promise back to a shorter range.
#[derive(Debug, Default, PartialEq, Eq)]
enum FirstKeyEnvelope {
    #[default]
    Unreported,
    Range(FirstKeyRange),
    Lost,
}

impl FirstKeyEnvelope {
    fn record(&mut self, hint: Option<FirstKeyRange>) {
        *self = match (std::mem::take(self), hint) {
            (FirstKeyEnvelope::Lost, _) | (_, None) => FirstKeyEnvelope::Lost,
            (FirstKeyEnvelope::Range(envelope), Some(hint)) => widen_first_key(envelope, hint)
                .map_or(FirstKeyEnvelope::Lost, FirstKeyEnvelope::Range),
            (FirstKeyEnvelope::Unreported, Some(hint)) => FirstKeyEnvelope::Range(hint),
        };
    }

    fn finish(self) -> Option<FirstKeyRange> {
        match self {
            FirstKeyEnvelope::Range(envelope) => Some(envelope),
            FirstKeyEnvelope::Unreported | FirstKeyEnvelope::Lost => None,
        }
    }
}

/// Returns the smallest range enclosing both hints, or `None` when their ends do not share one
/// hinted type. Takes both by value so endpoints move instead of being copied.
fn widen_first_key(envelope: FirstKeyRange, hint: FirstKeyRange) -> Option<FirstKeyRange> {
    let FirstKeyRange {
        min: envelope_min,
        max: envelope_max,
    } = envelope;
    let FirstKeyRange {
        min: hint_min,
        max: hint_max,
    } = hint;
    let min = if envelope_min.partial_cmp(&hint_min)? == Ordering::Greater {
        hint_min
    } else {
        envelope_min
    };
    let max = if envelope_max.partial_cmp(&hint_max)? == Ordering::Less {
        hint_max
    } else {
        envelope_max
    };
    FirstKeyRange::new(min, max)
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

/// Planning-time scan inputs one `MergeScan` occurrence resolved from its datanode peers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedOccurrenceScan {
    /// Row bound and scan cost of this occurrence as a candidate join side.
    pub(crate) bounds: Option<RegionScanBounds>,
    /// Bucket planning input, absent unless this occurrence is a bucket candidate.
    pub(crate) bucket: Option<MergeScanBucketPlanInput>,
}

/// Resolves the planning-time scan inputs of one `MergeScan` occurrence by extracting its
/// base-table predicates, grouping selected regions in $O(R)$ from `physical_table_route`,
/// slicing shared work units from `scope`, fanning out one batch RPC per peer, reclaiming
/// unused work units, and merging all-or-nothing across `selected_regions`.
///
/// One call issues at most one batch per peer, so an occurrence admitted both as a join side and
/// as a bucket candidate is inspected once.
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
) -> Option<ResolvedOccurrenceScan> {
    let fence = scan_bounds_fence(query_ctx);
    if fence == ScanBoundsFence::Blocked {
        return None;
    }
    // Snapshot and Flow fences must not fill join row bounds, even if the scope was built
    // before the fence appeared. They can supply only bucket inputs.
    let join_candidate = fence == ScanBoundsFence::Clear && scope.contains(occurrence_key);
    // Bucket inputs name the table's leftmost primary key. Without one nothing can be bucketed,
    // so a bucket-only occurrence must not cost a request of its own.
    let bucket_column_id = if scope.is_bucket_candidate(occurrence_key) {
        first_primary_key_column_id(table_info)
    } else {
        None
    };
    if !join_candidate && bucket_column_id.is_none()
        || Instant::now() >= scope.deadline
        || physical_table_id != table_info.table_id()
    {
        return None;
    }

    // A join side must keep its whole remote plan scan-upper-bound preserving. A bucket candidate
    // may also read one plain grouped aggregation, whose own output no longer bounds the scan.
    let scan_source = if bucket_column_id.is_some() {
        bucket_scan_source(remote_plan, scope.deadline)?
    } else {
        remote_plan
    };
    let extracted = extract_scan_bounds_subplan_with_columns(
        scan_source,
        table_info,
        bucket_column_id.as_slice(),
        scope.deadline,
    )?;
    let resolved = |bounds: RegionScanBounds, first_key_range| ResolvedOccurrenceScan {
        bounds: join_candidate.then_some(bounds),
        bucket: bucket_column_id.map(|first_key_column_id| MergeScanBucketPlanInput {
            scan_bounds: bounds,
            first_key_column_id,
            first_key_range,
        }),
    };
    if selected_regions.is_empty() {
        return Some(resolved(EMPTY_SCAN_BOUNDS, None));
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
                    first_key_column_id: bucket_column_id,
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
    // against its own request so one peer cannot supply another peer's missing region. Hints
    // stream into one envelope, and only an occurrence that asked for one holds it at all.
    let mut hints = bucket_column_id.map(|_| FirstKeyEnvelope::default());
    let mut total = EMPTY_SCAN_BOUNDS;
    for response in responses {
        let (region_ids, response) = response?;
        let entries = response
            .regions
            .into_iter()
            .map(|entry| (entry.region_id, entry.bounds, entry.first_key_range));
        let batch = merge_all_or_nothing_region_scan(&region_ids, entries, &mut hints)?;
        total = checked_add_bounds(total, batch)?;
    }
    Some(resolved(total, hints.and_then(FirstKeyEnvelope::finish)))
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
    use datafusion_expr::{
        LogicalPlanBuilder, LogicalTableSource, Partitioning, Repartition, col, lit,
    };
    use datatypes::prelude::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, Schema};
    use session::context::QueryContextBuilder;
    use table::metadata::{TableIdent, TableInfoBuilder, TableMetaBuilder};
    use table::requests::TableOptions;

    use super::*;
    use crate::options::{
        FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY,
        FLOW_RETURN_REGION_SEQ, FLOW_SINK_TABLE_ID, TimeRangeChunkOptions,
    };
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
        hints_by_region: HashMap<RegionId, Option<FirstKeyRange>>,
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
                    first_key_range: self.hints_by_region.get(&id).cloned().flatten(),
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
        let self_join = LogicalPlanBuilder::from(left_scan)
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
        let mut bad_flow_state = state;
        bad_flow_state.config_mut().set_extension(bad_flow_ctx);
        assert!(build_join_scan_bounds_query_scope(&self_join, &bad_flow_state).is_none());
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
                HashSet::new(),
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
                HashSet::new(),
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
            HashSet::new(),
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
            bounds_a.bounds,
            Some(RegionScanBounds {
                max_rows: 350,
                scan_cost_bytes: 3_500,
            })
        );
        assert!(bounds_a.bucket.is_none());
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
            bounds_b.bounds,
            Some(RegionScanBounds {
                max_rows: 100,
                scan_cost_bytes: 1_000,
            })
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
            HashSet::new(),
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
            HashSet::new(),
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

    fn utf8(value: &str) -> ScalarValue {
        ScalarValue::Utf8(Some(value.to_string()))
    }

    fn first_key_hint(min: &str, max: &str) -> Option<FirstKeyRange> {
        Some(FirstKeyRange::new(utf8(min), utf8(max)).unwrap())
    }

    /// The session options a finite bucket-planning budget carries; `join` stays off so only the
    /// bucket switch is under test.
    fn bucket_plan_options(group_key_bucket: bool) -> TimeRangeChunkOptions {
        TimeRangeChunkOptions {
            join: false,
            group_key_bucket,
            bucket_budget_bytes: Some(1024),
        }
    }

    fn bucket_scope(
        keys: impl IntoIterator<Item = MergeScanOccurrenceKey>,
    ) -> JoinScanBoundsQueryScope {
        JoinScanBoundsQueryScope::new(
            Instant::now() + Duration::from_secs(2),
            DEFAULT_JOIN_SCAN_BOUNDS_MAX_WORK_UNITS,
            DEFAULT_JOIN_SCAN_BOUNDS_MAX_CONCURRENT_PEERS,
            HashSet::new(),
            keys.into_iter().collect(),
        )
    }

    /// Inner equijoin of two `MergeScan` sides, aliased `e1` and `e2`.
    fn equijoin_plan(src: &Arc<LogicalTableSource>, first_id: u64, second_id: u64) -> LogicalPlan {
        let side = |id: u64| {
            MergeScanLogicalPlan::new(
                LogicalPlanBuilder::scan("events", src.clone(), None)
                    .unwrap()
                    .build()
                    .unwrap(),
                false,
            )
            .with_remote_dyn_filter_producer_id(RemoteDynFilterProducerId::new(id))
            .into_logical_plan()
        };
        let left = LogicalPlanBuilder::from(side(first_id))
            .alias("e1")
            .unwrap()
            .build()
            .unwrap();
        let right = LogicalPlanBuilder::from(side(second_id))
            .alias("e2")
            .unwrap()
            .build()
            .unwrap();
        LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (vec!["e1.host"], vec!["e2.host"]),
                None,
            )
            .unwrap()
            .build()
            .unwrap()
    }

    #[test]
    fn test_scan_bounds_bucket_plan_switch_admits_only_grouped_equijoin() {
        let info = test_mito_table_info(100, "events");
        let src = test_logical_source(&info);
        let join = equijoin_plan(&src, 11, 12);
        let keys = [11, 12]
            .map(|id| MergeScanOccurrenceKey::ProducerId(RemoteDynFilterProducerId::new(id)));
        // A grouped aggregation keeps its bucket candidates when a predicate over the grouping
        // output follows it, and that predicate stays out of every scan request.
        let grouped = LogicalPlanBuilder::from(join.clone())
            .aggregate(vec![col("e1.host")], vec![count(col("e1.ts"))])
            .unwrap()
            .filter(col("e1.host").eq(lit("a")))
            .unwrap()
            .build()
            .unwrap();
        let base = SessionConfig::new().with_target_partitions(4);
        let state =
            |cfg: &SessionConfig| SessionStateBuilder::new().with_config(cfg.clone()).build();

        // Neither an absent switch nor a disabled one plans any request.
        assert!(build_join_scan_bounds_query_scope(&grouped, &state(&base)).is_none());
        let mut disabled = base.clone();
        disabled
            .options_mut()
            .extensions
            .insert(bucket_plan_options(false));
        assert!(build_join_scan_bounds_query_scope(&grouped, &state(&disabled)).is_none());
        let mut no_budget = base.clone();
        no_budget
            .options_mut()
            .extensions
            .insert(TimeRangeChunkOptions {
                join: false,
                group_key_bucket: true,
                bucket_budget_bytes: None,
            });
        assert!(build_join_scan_bounds_query_scope(&grouped, &state(&no_budget)).is_none());
        no_budget = no_budget.with_target_partitions(1);
        assert!(build_join_scan_bounds_query_scope(&grouped, &state(&no_budget)).is_none());

        // The switch alone admits both sides and never widens the join-reorder whitelist.
        let mut marked = base.clone();
        marked
            .options_mut()
            .extensions
            .insert(bucket_plan_options(true));
        let marked_state = state(&marked);
        let scope = build_join_scan_bounds_query_scope(&grouped, &marked_state)
            .expect("grouped equijoin is a bucket candidate");
        for key in keys {
            assert!(scope.is_bucket_candidate(key));
            assert!(!scope.contains(key));
        }

        let mut single = marked.clone().with_target_partitions(1);
        single.options_mut().optimizer.prefer_hash_join = true;
        single.options_mut().optimizer.join_reordering = true;
        single
            .options_mut()
            .extensions
            .insert(JoinScanBoundsOptions {
                enabled: true,
                ..Default::default()
            });
        for repartition_joins in [true, false] {
            single.options_mut().optimizer.repartition_joins = repartition_joins;
            let scope = build_join_scan_bounds_query_scope(&grouped, &state(&single))
                .expect("single-partition grouped equijoin is a bucket candidate");
            for key in keys {
                assert!(scope.is_bucket_candidate(key));
                assert!(!scope.contains(key));
            }
            assert!(build_join_scan_bounds_query_scope(&join, &state(&single)).is_none());
        }
        let mut single_no_reorder = single.clone();
        single_no_reorder.options_mut().optimizer.join_reordering = false;
        assert!(build_join_scan_bounds_query_scope(&grouped, &state(&single_no_reorder)).is_some());
        let mut no_bucket = single.clone();
        no_bucket
            .options_mut()
            .extensions
            .insert(bucket_plan_options(false));
        assert!(build_join_scan_bounds_query_scope(&grouped, &state(&no_bucket)).is_none());

        for (parallelism, repartition_joins, prefer_hash_join) in [
            (1, true, false),
            (1, false, false),
            (4, false, true),
            (4, true, false),
        ] {
            let mut cfg = single.clone().with_target_partitions(parallelism);
            cfg.options_mut().optimizer.repartition_joins = repartition_joins;
            cfg.options_mut().optimizer.prefer_hash_join = prefer_hash_join;
            assert!(build_join_scan_bounds_query_scope(&grouped, &state(&cfg)).is_none());
        }

        // Join reordering stays independent of the bucket path.
        let mut no_reorder = marked.clone();
        no_reorder.options_mut().optimizer.join_reordering = false;
        assert!(build_join_scan_bounds_query_scope(&grouped, &state(&no_reorder)).is_some());

        // A snapshot admits bucket occurrences but never the join whitelist.
        let fenced = QueryContext::arc();
        fenced.set_snapshot(RegionId::new(100, 0).as_u64(), 99);
        let mut fenced_cfg = marked.clone();
        fenced_cfg.set_extension(fenced);
        let fenced_scope = build_join_scan_bounds_query_scope(&grouped, &state(&fenced_cfg))
            .expect("snapshots admit bucket inputs");
        for key in keys {
            assert!(fenced_scope.is_bucket_candidate(key));
            assert!(!fenced_scope.contains(key));
        }

        // A plain equijoin has no grouping above it, so it is not a bucket candidate.
        assert!(build_join_scan_bounds_query_scope(&join, &marked_state).is_none());

        // Global aggregation and grouping sets are outside the bucket path.
        let global = LogicalPlanBuilder::from(join.clone())
            .aggregate(Vec::<Expr>::new(), vec![count(col("e1.ts"))])
            .unwrap()
            .build()
            .unwrap();
        assert!(build_join_scan_bounds_query_scope(&global, &marked_state).is_none());
        let grouping_sets = LogicalPlanBuilder::from(join)
            .aggregate(
                vec![Expr::GroupingSet(
                    datafusion_expr::expr::GroupingSet::Rollup(vec![col("e1.host")]),
                )],
                vec![count(col("e1.ts"))],
            )
            .unwrap()
            .build()
            .unwrap();
        assert!(build_join_scan_bounds_query_scope(&grouping_sets, &marked_state).is_none());

        // The join path keeps its own gate: its options alone admit the same plan's sides with
        // no bucket candidate at all.
        let mut join_only = base;
        join_only
            .options_mut()
            .extensions
            .insert(JoinScanBoundsOptions {
                enabled: true,
                ..Default::default()
            });
        let scope =
            build_join_scan_bounds_query_scope(&equijoin_plan(&src, 11, 12), &state(&join_only))
                .expect("a plain equijoin keeps its join-reorder admission");
        let join_keys = [11, 12]
            .map(|id| MergeScanOccurrenceKey::ProducerId(RemoteDynFilterProducerId::new(id)));
        for key in join_keys {
            assert!(scope.contains(key));
            assert!(!scope.is_bucket_candidate(key));
        }
        for options in [
            JoinScanBoundsOptions {
                enabled: true,
                timeout: Duration::ZERO,
                ..Default::default()
            },
            JoinScanBoundsOptions {
                enabled: true,
                max_work_units: 0,
                ..Default::default()
            },
        ] {
            let mut cfg = single.clone();
            cfg.options_mut().extensions.insert(options);
            assert!(build_join_scan_bounds_query_scope(&grouped, &state(&cfg)).is_none());
        }
    }

    /// Inner equijoin of two `MergeScan` sides that each read a plain grouped aggregation, under
    /// one grouping of the join.
    fn aggregated_sides_equijoin_plan(left: LogicalPlan, right: LogicalPlan) -> LogicalPlan {
        let side = |id: u64, remote: LogicalPlan| {
            MergeScanLogicalPlan::new(remote, false)
                .with_remote_dyn_filter_producer_id(RemoteDynFilterProducerId::new(id))
                .into_logical_plan()
        };
        let left = LogicalPlanBuilder::from(side(31, left))
            .alias("l")
            .unwrap()
            .build()
            .unwrap();
        let right = LogicalPlanBuilder::from(side(32, right))
            .alias("r")
            .unwrap()
            .build()
            .unwrap();
        LogicalPlanBuilder::from(left)
            .join(
                right,
                JoinType::Inner,
                (vec!["l.host"], vec!["r.host"]),
                None,
            )
            .unwrap()
            .aggregate(vec![col("l.host")], vec![count(col("l.c"))])
            .unwrap()
            .build()
            .unwrap()
    }

    #[test]
    fn test_scan_bounds_bucket_plan_keeps_bucket_whitelist_beside_join_reorder() {
        let info = test_mito_table_info(400, "events");
        let src = test_logical_source(&info);
        let grouped_remote = || {
            LogicalPlanBuilder::scan("events", src.clone(), None)
                .unwrap()
                .aggregate(vec![col("host")], vec![count(col("ts")).alias("c")])
                .unwrap()
                .build()
                .unwrap()
        };
        let keys = [31, 32]
            .map(|id| MergeScanOccurrenceKey::ProducerId(RemoteDynFilterProducerId::new(id)));
        let state =
            |cfg: &SessionConfig| SessionStateBuilder::new().with_config(cfg.clone()).build();
        let mut both_switches = SessionConfig::new().with_target_partitions(4);
        both_switches
            .options_mut()
            .extensions
            .insert(bucket_plan_options(true));
        both_switches
            .options_mut()
            .extensions
            .insert(JoinScanBoundsOptions {
                enabled: true,
                ..Default::default()
            });
        let both_state = state(&both_switches);

        // Neither side is a join-reorder candidate, which must not drop the bucket whitelist.
        let scope = build_join_scan_bounds_query_scope(
            &aggregated_sides_equijoin_plan(grouped_remote(), grouped_remote()),
            &both_state,
        )
        .expect("remote aggregations must not drop the bucket whitelist");
        for key in keys {
            assert!(scope.is_bucket_candidate(key));
            assert!(!scope.contains(key));
        }

        // An empty join whitelist on its own still builds no scope.
        let mut join_only = SessionConfig::new().with_target_partitions(4);
        join_only
            .options_mut()
            .extensions
            .insert(JoinScanBoundsOptions {
                enabled: true,
                ..Default::default()
            });
        assert!(
            build_join_scan_bounds_query_scope(
                &aggregated_sides_equijoin_plan(grouped_remote(), grouped_remote()),
                &state(&join_only),
            )
            .is_none()
        );

        // One side that cannot supply a bucket source keeps both sides out.
        let unsupported = LogicalPlanBuilder::from(grouped_remote())
            .limit(0, Some(5))
            .unwrap()
            .build()
            .unwrap();
        assert!(
            build_join_scan_bounds_query_scope(
                &aggregated_sides_equijoin_plan(grouped_remote(), unsupported),
                &both_state,
            )
            .is_none()
        );
    }

    /// Flow always sends `flow.return_region_seq=true`, a terminal watermark request rather
    /// than a read fence, so its full-snapshot rounds can still bucket.
    #[tokio::test]
    async fn test_scan_bounds_flow_terminal_watermark_buckets_without_join_bounds() {
        let info = test_mito_table_info(600, "events");
        let src = test_logical_source(&info);
        let grouped = LogicalPlanBuilder::from(equijoin_plan(&src, 71, 72))
            .aggregate(vec![col("e1.host")], vec![count(col("e1.ts"))])
            .unwrap()
            .build()
            .unwrap();
        let keys = [71, 72]
            .map(|id| MergeScanOccurrenceKey::ProducerId(RemoteDynFilterProducerId::new(id)));
        let state =
            |cfg: &SessionConfig| SessionStateBuilder::new().with_config(cfg.clone()).build();
        let context = |extensions: &[(&str, &str)]| {
            let mut query_ctx = QueryContext::arc().as_ref().clone();
            for &(key, value) in extensions {
                query_ctx.set_extension(key, value);
            }
            Arc::new(query_ctx)
        };

        // Both switches on: the joins of this plan are admitted for reordering and bucketing.
        let mut dual = SessionConfig::new().with_target_partitions(4);
        dual.options_mut()
            .extensions
            .insert(bucket_plan_options(true));
        // A generous deadline keeps both resolutions off the default 150ms planning budget.
        dual.options_mut().extensions.insert(JoinScanBoundsOptions {
            enabled: true,
            timeout: Duration::from_secs(30),
            ..Default::default()
        });
        let plain_scope = build_join_scan_bounds_query_scope(&grouped, &state(&dual)).unwrap();
        for key in keys {
            assert!(plain_scope.contains(key) && plain_scope.is_bucket_candidate(key));
        }

        // Flow's terminal watermark keeps the bucket whitelist and drops the join one.
        let watermark = context(&[(FLOW_RETURN_REGION_SEQ, "true")]);
        let mut flow = dual.clone();
        flow.set_extension(watermark.clone());
        let flow_scope = build_join_scan_bounds_query_scope(&grouped, &state(&flow))
            .expect("a terminal watermark request still admits bucket inputs");
        let mut single = dual.clone().with_target_partitions(1);
        single.options_mut().optimizer.repartition_joins = false;
        let single_scope = build_join_scan_bounds_query_scope(&grouped, &state(&single))
            .expect("a single-partition grouped equijoin admits bucket inputs");
        let mut single_flow = single.clone();
        single_flow.set_extension(watermark.clone());
        let single_flow_scope = build_join_scan_bounds_query_scope(&grouped, &state(&single_flow))
            .expect("a single-partition terminal watermark request admits bucket inputs");
        for scope in [&flow_scope, &single_scope, &single_flow_scope] {
            for key in keys {
                assert!(scope.is_bucket_candidate(key));
                assert!(!scope.contains(key));
            }
        }
        // The public helper stays strict for its downstream callers: every Flow context fences.
        assert!(query_context_has_read_fences(&watermark));
        assert!(bucket_scan_bounds_allowed(&watermark));

        // The bucket side spends real peer requests and gets real hints, never row bounds.
        let remote = LogicalPlanBuilder::scan("events", src.clone(), None)
            .unwrap()
            .build()
            .unwrap();
        let r0 = RegionId::new(600, 0);
        let r1 = RegionId::new(600, 1);
        let p1 = Peer::new(1, "127.0.0.1:4001");
        let p2 = Peer::new(2, "127.0.0.1:4002");
        let route = test_route(&[(r0, &p1), (r1, &p2)]);
        let total = RegionScanBounds {
            max_rows: 30,
            scan_cost_bytes: 300,
        };
        let handler = Arc::new(CountingBoundsHandler {
            consumed_per_region: 2,
            bounds_by_region: HashMap::from([
                (
                    r0,
                    Some(RegionScanBounds {
                        max_rows: 10,
                        scan_cost_bytes: 100,
                    }),
                ),
                (
                    r1,
                    Some(RegionScanBounds {
                        max_rows: 20,
                        scan_cost_bytes: 200,
                    }),
                ),
            ]),
            hints_by_region: HashMap::from([
                (r0, first_key_hint("m", "z")),
                (r1, first_key_hint("a", "c")),
            ]),
            ..Default::default()
        });
        let handler_ref: RegionQueryHandlerRef = handler.clone();
        let clear = QueryContext::arc();
        for (scope, query_ctx) in [
            (&flow_scope, &watermark),
            (&single_scope, &clear),
            (&single_flow_scope, &watermark),
        ] {
            let resolved = resolve_occurrence_scan_bounds(
                scope,
                keys[0],
                &remote,
                &info,
                600,
                &route,
                &[r0, r1],
                query_ctx,
                &handler_ref,
            )
            .await
            .unwrap();
            assert!(resolved.bounds.is_none());
            let bucket = resolved.bucket.expect("bucket input");
            assert_eq!(bucket.scan_bounds, total);
            assert_eq!(bucket.first_key_column_id, 1);
            assert_eq!(bucket.first_key_range, first_key_hint("a", "z"));
        }
        assert_eq!(handler.calls.load(Ordering::SeqCst), 6);
        assert!(
            handler
                .requests
                .lock()
                .unwrap()
                .iter()
                .all(|(_, request)| request.first_key_column_id == Some(1))
        );

        // A scope that also carries the join whitelist still re-admits itself under Flow: the
        // join side stays unused, while the same complete bucket inputs come back.
        let resolved = resolve_occurrence_scan_bounds(
            &plain_scope,
            keys[0],
            &remote,
            &info,
            600,
            &route,
            &[r0, r1],
            &watermark,
            &handler_ref,
        )
        .await
        .expect("a Flow occurrence still resolves its bucket inputs");
        assert!(
            resolved.bounds.is_none(),
            "Flow must not fill join row bounds"
        );
        assert_eq!(
            resolved.bucket,
            Some(MergeScanBucketPlanInput {
                scan_bounds: total,
                first_key_column_id: 1,
                first_key_range: first_key_hint("a", "z"),
            })
        );
        assert_eq!(handler.calls.load(Ordering::SeqCst), 8);
        // The mock answers from one canned map, so an identical bucket here means the second
        // resolution issued its own two peer requests instead of reusing the first response.
        assert_eq!(handler.requests.lock().unwrap().len(), 8);

        // Every other Flow fence keeps both paths off and spends no new request.
        let calls_before_fences = handler.calls.load(Ordering::SeqCst);
        for extensions in [
            vec![
                (FLOW_RETURN_REGION_SEQ, "true"),
                (FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY),
                (FLOW_INCREMENTAL_AFTER_SEQS, r#"{"600":7}"#),
            ],
            vec![(FLOW_RETURN_REGION_SEQ, "true"), (FLOW_SINK_TABLE_ID, "42")],
            vec![(FLOW_RETURN_REGION_SEQ, "false")],
            vec![(FLOW_RETURN_REGION_SEQ, "not_a_bool")],
        ] {
            let query_ctx = context(&extensions);
            assert!(query_context_has_read_fences(&query_ctx), "{extensions:?}");
            assert!(!bucket_scan_bounds_allowed(&query_ctx), "{extensions:?}");
            for config in [&dual, &single] {
                let mut cfg = config.clone();
                cfg.set_extension(query_ctx.clone());
                assert!(
                    build_join_scan_bounds_query_scope(&grouped, &state(&cfg)).is_none(),
                    "{extensions:?}"
                );
            }
            assert!(
                resolve_occurrence_scan_bounds(
                    &flow_scope,
                    keys[1],
                    &remote,
                    &info,
                    600,
                    &route,
                    &[r0, r1],
                    &query_ctx,
                    &handler_ref,
                )
                .await
                .is_none(),
                "{extensions:?}"
            );
        }

        // SST sequence windows still fence the downstream extraction.
        let sst_min = Arc::new(
            QueryContextBuilder::default()
                .sst_min_sequences(Arc::new(RwLock::new(HashMap::from([(r0.as_u64(), 5_u64)]))))
                .build(),
        );
        assert!(query_context_has_read_fences(&sst_min));
        assert!(!bucket_scan_bounds_allowed(&sst_min));
        for config in [&dual, &single] {
            let mut cfg = config.clone();
            cfg.set_extension(sst_min.clone());
            assert!(build_join_scan_bounds_query_scope(&grouped, &state(&cfg)).is_none());
        }
        assert!(
            resolve_occurrence_scan_bounds(
                &flow_scope,
                keys[1],
                &remote,
                &info,
                600,
                &route,
                &[r0, r1],
                &sst_min,
                &handler_ref,
            )
            .await
            .is_none()
        );
        assert_eq!(handler.calls.load(Ordering::SeqCst), calls_before_fences);
    }

    #[tokio::test]
    async fn test_scan_bounds_snapshot_only_admits_bucket_hints() {
        let info = test_mito_table_info(600, "events");
        let src = test_logical_source(&info);
        let grouped = LogicalPlanBuilder::from(equijoin_plan(&src, 71, 72))
            .aggregate(vec![col("e1.host")], vec![count(col("e1.ts"))])
            .unwrap()
            .build()
            .unwrap();
        let remote = LogicalPlanBuilder::scan("events", src, None)
            .unwrap()
            .build()
            .unwrap();
        let keys = [71, 72]
            .map(|id| MergeScanOccurrenceKey::ProducerId(RemoteDynFilterProducerId::new(id)));
        let state =
            |cfg: &SessionConfig| SessionStateBuilder::new().with_config(cfg.clone()).build();
        let mut dual = SessionConfig::new().with_target_partitions(4);
        dual.options_mut()
            .extensions
            .insert(bucket_plan_options(true));
        dual.options_mut().extensions.insert(JoinScanBoundsOptions {
            enabled: true,
            timeout: Duration::from_secs(30),
            ..Default::default()
        });
        let clear_scope = build_join_scan_bounds_query_scope(&grouped, &state(&dual)).unwrap();
        for key in keys {
            assert!(clear_scope.contains(key));
            assert!(clear_scope.is_bucket_candidate(key));
        }
        let mut join_only = SessionConfig::new().with_target_partitions(4);
        join_only
            .options_mut()
            .extensions
            .insert(JoinScanBoundsOptions {
                enabled: true,
                ..Default::default()
            });
        let join_only_scope = build_join_scan_bounds_query_scope(&grouped, &state(&join_only))
            .expect("the clear query admits join bounds");

        let r0 = RegionId::new(600, 0);
        let r1 = RegionId::new(600, 1);
        let unrelated = RegionId::new(601, 0);
        let expected = HashMap::from([(r0.as_u64(), 9), (unrelated.as_u64(), 17)]);
        let p1 = Peer::new(1, "127.0.0.1:4001");
        let p2 = Peer::new(2, "127.0.0.1:4002");
        let route = test_route(&[(r0, &p1), (r1, &p2)]);
        let total = RegionScanBounds {
            max_rows: 30,
            scan_cost_bytes: 300,
        };
        let handler = Arc::new(CountingBoundsHandler {
            consumed_per_region: 2,
            bounds_by_region: HashMap::from([
                (
                    r0,
                    Some(RegionScanBounds {
                        max_rows: 10,
                        scan_cost_bytes: 100,
                    }),
                ),
                (
                    r1,
                    Some(RegionScanBounds {
                        max_rows: 20,
                        scan_cost_bytes: 200,
                    }),
                ),
            ]),
            hints_by_region: HashMap::from([
                (r0, first_key_hint("m", "z")),
                (r1, first_key_hint("a", "c")),
            ]),
            ..Default::default()
        });
        let handler_ref: RegionQueryHandlerRef = handler.clone();

        for watermark in [false, true] {
            let mut ctx = QueryContext::arc().as_ref().clone();
            for (&region, &sequence) in &expected {
                ctx.set_snapshot(region, sequence);
            }
            if watermark {
                ctx.set_extension(FLOW_RETURN_REGION_SEQ, "true");
            }
            let ctx = Arc::new(ctx);
            assert!(query_context_has_read_fences(&ctx));
            assert!(bucket_scan_bounds_allowed(&ctx));
            let mut cfg = dual.clone();
            cfg.set_extension(ctx.clone());
            let scope = build_join_scan_bounds_query_scope(&grouped, &state(&cfg))
                .expect("explicit snapshots still admit bucket hints");
            for key in keys {
                assert!(scope.is_bucket_candidate(key));
                assert!(!scope.contains(key));
            }
            let mut cfg = join_only.clone();
            cfg.set_extension(ctx.clone());
            assert!(build_join_scan_bounds_query_scope(&grouped, &state(&cfg)).is_none());

            // Revalidation also suppresses join bounds when a previously clear scope is reused.
            for scope in [&scope, &clear_scope] {
                let resolved = resolve_occurrence_scan_bounds(
                    scope,
                    keys[0],
                    &remote,
                    &info,
                    600,
                    &route,
                    &[r0, r1],
                    &ctx,
                    &handler_ref,
                )
                .await
                .expect("the bucket hint resolves");
                assert_eq!(resolved.bounds, None);
                assert_eq!(
                    resolved.bucket,
                    Some(MergeScanBucketPlanInput {
                        scan_bounds: total,
                        first_key_column_id: 1,
                        first_key_range: first_key_hint("a", "z"),
                    })
                );
            }
            let before = handler.calls.load(Ordering::SeqCst);
            assert!(
                resolve_occurrence_scan_bounds(
                    &join_only_scope,
                    keys[0],
                    &remote,
                    &info,
                    600,
                    &route,
                    &[r0, r1],
                    &ctx,
                    &handler_ref,
                )
                .await
                .is_none()
            );
            assert_eq!(handler.calls.load(Ordering::SeqCst), before);
            assert_eq!(ctx.snapshots(), expected);
        }
        assert_eq!(handler.calls.load(Ordering::SeqCst), 8);
        for (_, request) in handler.requests.lock().unwrap().iter() {
            assert_eq!(request.first_key_column_id, Some(1));
            let sequences = request
                .header
                .as_ref()
                .unwrap()
                .query_context
                .as_ref()
                .unwrap()
                .snapshot_seqs
                .as_ref()
                .unwrap();
            assert_eq!(sequences.snapshot_seqs, expected);
            assert!(sequences.sst_min_sequences.is_empty());
        }

        // A snapshot must not mask any independent fence, even on a pre-existing scope.
        let mut blocked = Vec::new();
        for extensions in [
            vec![
                (FLOW_RETURN_REGION_SEQ, "true"),
                (FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY),
                (FLOW_INCREMENTAL_AFTER_SEQS, r#"{"600":7}"#),
            ],
            vec![
                (FLOW_RETURN_REGION_SEQ, "true"),
                (FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY),
            ],
            vec![
                (FLOW_RETURN_REGION_SEQ, "true"),
                (FLOW_INCREMENTAL_AFTER_SEQS, r#"{"600":7}"#),
            ],
            vec![
                (FLOW_RETURN_REGION_SEQ, "true"),
                (FLOW_SINK_TABLE_ID, "600"),
            ],
            vec![(FLOW_RETURN_REGION_SEQ, "false")],
            vec![(FLOW_RETURN_REGION_SEQ, "not_a_bool")],
        ] {
            let mut ctx = QueryContext::arc().as_ref().clone();
            ctx.set_snapshot(r0.as_u64(), 9);
            for (key, value) in extensions {
                ctx.set_extension(key, value);
            }
            blocked.push(Arc::new(ctx));
        }
        let sst_min = Arc::new(
            QueryContextBuilder::default()
                .sst_min_sequences(Arc::new(RwLock::new(HashMap::from([(r1.as_u64(), 5)]))))
                .build(),
        );
        sst_min.set_snapshot(r0.as_u64(), 9);
        blocked.push(sst_min);
        for ctx in blocked {
            assert!(query_context_has_read_fences(&ctx));
            assert!(!bucket_scan_bounds_allowed(&ctx));
            let mut cfg = dual.clone();
            cfg.set_extension(ctx.clone());
            assert!(build_join_scan_bounds_query_scope(&grouped, &state(&cfg)).is_none());
            assert!(
                resolve_occurrence_scan_bounds(
                    &clear_scope,
                    keys[0],
                    &remote,
                    &info,
                    600,
                    &route,
                    &[r0, r1],
                    &ctx,
                    &handler_ref,
                )
                .await
                .is_none()
            );
        }
        assert_eq!(handler.calls.load(Ordering::SeqCst), 8);
    }

    /// Issue #881: only an aggregation that is pushed all the way down can be bucketed on the raw
    /// table scan below it.
    ///
    /// The Analyzer's staged pre-aggregation (`analyzer/test.rs::expand_step_aggr_proj`) instead
    /// leaves `Projection → Aggregate(__*_merge) → MergeScan(remote __*_state)` on the frontend:
    /// the join consumes *merged per-region states*, not table rows. Bucketing that occurrence on
    /// its scan's row bounds and first key would describe rows the join never sees, so it must not
    /// qualify and must not buy a `GetFlightInfo`. This is why the hint rule cannot be loosened to
    /// skip the merge aggregation: the time-chunked hash join template only supports
    /// `Repartition → MergeScan`.
    #[test]
    fn test_scan_bounds_bucket_plan_requires_fully_pushed_down_aggregation() {
        let info = test_mito_table_info(500, "events");
        let src = test_logical_source(&info);
        // One join side of that template: `Repartition → MergeScan(remote grouped aggregation)`,
        // with `merged` adding the frontend merge the Analyzer keeps above the `MergeScan`.
        let side = |alias: &str, id: u64, merged: bool| {
            let remote = LogicalPlanBuilder::scan("events", src.clone(), None)
                .unwrap()
                .aggregate(vec![col("host")], vec![count(col("ts")).alias("c")])
                .unwrap()
                .build()
                .unwrap();
            let side = LogicalPlan::Repartition(Repartition {
                input: Arc::new(
                    MergeScanLogicalPlan::new(remote, false)
                        .with_remote_dyn_filter_producer_id(RemoteDynFilterProducerId::new(id))
                        .into_logical_plan(),
                ),
                partitioning_scheme: Partitioning::Hash(vec![col("host")], 4),
            });
            let side = if merged {
                LogicalPlanBuilder::from(side)
                    .aggregate(
                        vec![col("host")],
                        vec![count(col("c")).alias("merged_count")],
                    )
                    .unwrap()
                    .project(vec![col("host"), col("merged_count")])
                    .unwrap()
                    .build()
                    .unwrap()
            } else {
                side
            };
            LogicalPlanBuilder::from(side)
                .alias(alias)
                .unwrap()
                .build()
                .unwrap()
        };
        let grouped = |left: LogicalPlan, right: LogicalPlan, aggr: Expr| {
            LogicalPlanBuilder::from(left)
                .join(
                    right,
                    JoinType::Inner,
                    (vec!["l.host"], vec!["r.host"]),
                    None,
                )
                .unwrap()
                .aggregate(vec![col("l.host")], vec![aggr])
                .unwrap()
                .build()
                .unwrap()
        };
        let mut cfg = SessionConfig::new().with_target_partitions(4);
        cfg.options_mut()
            .extensions
            .insert(bucket_plan_options(true));
        let state = SessionStateBuilder::new().with_config(cfg).build();
        let keys = [61, 62]
            .map(|id| MergeScanOccurrenceKey::ProducerId(RemoteDynFilterProducerId::new(id)));

        // Both partition keys are in the group and both aggregations are fully pushed down.
        let pushed = grouped(
            side("l", 61, false),
            side("r", 62, false),
            count(col("l.c")),
        );
        let scope = build_join_scan_bounds_query_scope(&pushed, &state)
            .expect("fully pushed-down aggregations can be bucketed");
        for key in keys {
            assert!(scope.is_bucket_candidate(key));
        }

        // The frontend merge above each `MergeScan` keeps the same plan out of the hint path;
        // without a scope no peer is asked at all.
        let staged = grouped(
            side("l", 61, true),
            side("r", 62, true),
            count(col("l.merged_count")),
        );
        assert!(build_join_scan_bounds_query_scope(&staged, &state).is_none());
    }

    #[test]
    fn test_scan_bounds_bucket_plan_source_skips_filters_above_remote_aggregate() {
        let info = test_mito_table_info(200, "events");
        let src = test_logical_source(&info);
        let deadline = Instant::now() + Duration::from_secs(2);

        // Remote plain grouped aggregation over a time-filtered scan, with a predicate over the
        // grouping output above it: only the scan predicate may become a scan filter.
        let grouped = LogicalPlanBuilder::scan("events", src.clone(), Some(vec![1, 2, 3]))
            .unwrap()
            .filter(col("ts").gt_eq(ts_ms(10)))
            .unwrap()
            .aggregate(vec![col("other_tag")], vec![count(col("status"))])
            .unwrap()
            .filter(col("other_tag").eq(lit("a")))
            .unwrap()
            .build()
            .unwrap();
        assert!(extract_scan_bounds_subplan(&grouped, &info, deadline).is_none());

        let scan_source = bucket_scan_source(&grouped, deadline).unwrap();
        let unpinned = extract_scan_bounds_subplan(scan_source, &info, deadline).unwrap();
        assert!(
            unpinned
                .expected_columns
                .iter()
                .all(|column| column.binding.column_id != 1)
        );

        let extracted =
            extract_scan_bounds_subplan_with_columns(scan_source, &info, &[1], deadline).unwrap();
        assert_eq!(extracted.filters.as_ref(), &[col("ts").gt_eq(ts_ms(10))]);
        let bound: Vec<(u32, &str)> = extracted
            .expected_columns
            .iter()
            .map(|column| (column.binding.column_id, column.name.as_str()))
            .collect();
        assert_eq!(
            bound,
            vec![(1, "host"), (2, "other_tag"), (3, "status"), (4, "ts")]
        );

        // A global aggregation and grouping sets have no plain grouped rows to bucket.
        let global = LogicalPlanBuilder::scan("events", src.clone(), None)
            .unwrap()
            .aggregate(Vec::<Expr>::new(), vec![count(col("ts"))])
            .unwrap()
            .build()
            .unwrap();
        assert!(bucket_scan_source(&global, deadline).is_none());

        let grouping_sets = LogicalPlanBuilder::scan("events", src, None)
            .unwrap()
            .aggregate(
                vec![Expr::GroupingSet(
                    datafusion_expr::expr::GroupingSet::Rollup(vec![col("host")]),
                )],
                vec![count(col("ts"))],
            )
            .unwrap()
            .build()
            .unwrap();
        assert!(bucket_scan_source(&grouping_sets, deadline).is_none());
    }

    /// Folds per-region bounds and hints the way one occurrence does across peer batches.
    fn merge_region_scans(
        selected: &[RegionId],
        entries: Vec<(RegionId, Option<RegionScanBounds>, Option<FirstKeyRange>)>,
    ) -> Option<(RegionScanBounds, Option<FirstKeyRange>)> {
        let mut hints = Some(FirstKeyEnvelope::default());
        let bounds = merge_all_or_nothing_region_scan(selected, entries, &mut hints)?;
        Some((bounds, hints.and_then(FirstKeyEnvelope::finish)))
    }

    #[test]
    fn test_scan_bounds_bucket_hint_envelope_keeps_bounds() {
        let a = RegionId::new(200, 0);
        let b = RegionId::new(200, 1);
        let c = RegionId::new(200, 2);
        let bound = |rows: u64| {
            Some(RegionScanBounds {
                max_rows: rows,
                scan_cost_bytes: rows * 10,
            })
        };
        let expected = |rows: u64, hint: Option<FirstKeyRange>| {
            Some((
                RegionScanBounds {
                    max_rows: rows,
                    scan_cost_bytes: rows * 10,
                },
                hint,
            ))
        };

        // Widest endpoints of both hints become the envelope.
        assert_eq!(
            merge_region_scans(
                &[a, b],
                vec![
                    (a, bound(10), first_key_hint("m", "z")),
                    (b, bound(20), first_key_hint("a", "c")),
                ]
            ),
            expected(30, first_key_hint("a", "z"))
        );
        // A region without a hint keeps the bounds and leaves no hint at all, even when the next
        // region reports one: a lost hint never comes back.
        assert_eq!(
            merge_region_scans(
                &[a, b],
                vec![
                    (a, bound(10), first_key_hint("m", "z")),
                    (b, bound(20), None)
                ]
            ),
            expected(30, None)
        );
        assert_eq!(
            merge_region_scans(
                &[a, b, c],
                vec![
                    (a, bound(10), None),
                    (b, bound(20), first_key_hint("a", "c")),
                    (c, bound(30), first_key_hint("m", "z")),
                ]
            ),
            expected(60, None)
        );
        // Hints of different types are never coerced into one range, and a later matching hint
        // does not recover the envelope either.
        let ints = Some(
            FirstKeyRange::new(ScalarValue::Int64(Some(1)), ScalarValue::Int64(Some(9))).unwrap(),
        );
        assert_eq!(
            merge_region_scans(
                &[a, b, c],
                vec![
                    (a, bound(10), first_key_hint("m", "z")),
                    (b, bound(20), ints),
                    (c, bound(30), first_key_hint("a", "c")),
                ]
            ),
            expected(60, None)
        );
        // A missing bound rejects the batch even when both hints are present, and a hint never
        // fills in for another region.
        assert_eq!(
            merge_region_scans(
                &[a, b],
                vec![
                    (a, bound(10), first_key_hint("m", "z")),
                    (b, None, first_key_hint("a", "c")),
                ]
            ),
            None
        );
    }

    #[tokio::test]
    async fn test_scan_bounds_bucket_plan_resolve_widens_hints_and_keeps_bounds() {
        let info = test_mito_table_info(300, "events");
        let remote =
            LogicalPlanBuilder::scan("events", test_logical_source(&info), Some(vec![1, 2, 3]))
                .unwrap()
                .filter(col("ts").gt_eq(ts_ms(10)))
                .unwrap()
                .aggregate(vec![col("other_tag")], vec![count(col("status"))])
                .unwrap()
                .build()
                .unwrap();
        let r0 = RegionId::new(300, 0);
        let r1 = RegionId::new(300, 1);
        let p1 = Peer::new(1, "127.0.0.1:4001");
        let p2 = Peer::new(2, "127.0.0.1:4002");
        let route = test_route(&[(r0, &p1), (r1, &p2)]);
        let bounds = HashMap::from([
            (
                r0,
                Some(RegionScanBounds {
                    max_rows: 10,
                    scan_cost_bytes: 100,
                }),
            ),
            (
                r1,
                Some(RegionScanBounds {
                    max_rows: 20,
                    scan_cost_bytes: 200,
                }),
            ),
        ]);
        let total = RegionScanBounds {
            max_rows: 30,
            scan_cost_bytes: 300,
        };
        let query_ctx = QueryContext::arc();

        // Two peer batches widen their hints into one envelope over the first primary key.
        let key = MergeScanOccurrenceKey::ProducerId(RemoteDynFilterProducerId::new(21));
        let scope = bucket_scope([key]);
        let handler = Arc::new(CountingBoundsHandler {
            consumed_per_region: 2,
            bounds_by_region: bounds.clone(),
            hints_by_region: HashMap::from([
                (r0, first_key_hint("m", "z")),
                (r1, first_key_hint("a", "c")),
            ]),
            ..Default::default()
        });
        let handler_ref: RegionQueryHandlerRef = handler.clone();
        let resolved = resolve_occurrence_scan_bounds(
            &scope,
            key,
            &remote,
            &info,
            300,
            &route,
            &[r0, r1],
            &query_ctx,
            &handler_ref,
        )
        .await
        .unwrap();
        assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
        assert!(resolved.bounds.is_none());
        let bucket = resolved.bucket.unwrap();
        assert_eq!(bucket.scan_bounds, total);
        assert_eq!(bucket.first_key_column_id, 1);
        assert_eq!(bucket.first_key_range, first_key_hint("a", "z"));
        {
            let recorded = handler.requests.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            assert_eq!(recorded[0].1.region_ids, vec![r0]);
            assert_eq!(recorded[1].1.region_ids, vec![r1]);
            for (_, request) in recorded.iter() {
                assert_eq!(request.first_key_column_id, Some(1));
                assert_eq!(request.filters.as_ref(), &[col("ts").gt_eq(ts_ms(10))]);
                assert!(
                    request
                        .expected_columns
                        .iter()
                        .any(|column| column.binding.column_id == 1)
                );
            }
        }

        // A region without a hint keeps the bounds and reports no hint.
        let key = MergeScanOccurrenceKey::ProducerId(RemoteDynFilterProducerId::new(22));
        let scope = bucket_scope([key]);
        let partial: RegionQueryHandlerRef = Arc::new(CountingBoundsHandler {
            consumed_per_region: 2,
            bounds_by_region: bounds.clone(),
            hints_by_region: HashMap::from([(r0, first_key_hint("m", "z"))]),
            ..Default::default()
        });
        let resolved = resolve_occurrence_scan_bounds(
            &scope,
            key,
            &remote,
            &info,
            300,
            &route,
            &[r0, r1],
            &query_ctx,
            &partial,
        )
        .await
        .unwrap();
        let bucket = resolved.bucket.unwrap();
        assert_eq!(bucket.first_key_range, None);
        assert_eq!(bucket.scan_bounds, total);

        // A join-only occurrence never turns responses into bucket inputs.
        let key = MergeScanOccurrenceKey::ProducerId(RemoteDynFilterProducerId::new(23));
        let plain = LogicalPlanBuilder::scan("events", test_logical_source(&info), None)
            .unwrap()
            .build()
            .unwrap();
        let scope = JoinScanBoundsQueryScope::new(
            Instant::now() + Duration::from_secs(2),
            DEFAULT_JOIN_SCAN_BOUNDS_MAX_WORK_UNITS,
            DEFAULT_JOIN_SCAN_BOUNDS_MAX_CONCURRENT_PEERS,
            [key].into(),
            HashSet::new(),
        );
        let resolved = resolve_occurrence_scan_bounds(
            &scope,
            key,
            &plain,
            &info,
            300,
            &route,
            &[r0, r1],
            &query_ctx,
            &handler_ref,
        )
        .await
        .unwrap();
        assert_eq!(resolved.bounds, Some(total));
        assert!(resolved.bucket.is_none());

        // A table without a primary key has nothing to bucket: no bucket input, no own request.
        let mut no_pk = info.clone();
        no_pk.meta.primary_key_indices.clear();
        let key = MergeScanOccurrenceKey::ProducerId(RemoteDynFilterProducerId::new(25));
        let bucket_only = bucket_scope([key]);
        let counter = Arc::new(CountingBoundsHandler {
            consumed_per_region: 2,
            bounds_by_region: bounds.clone(),
            hints_by_region: HashMap::from([(r0, first_key_hint("m", "z"))]),
            ..Default::default()
        });
        let counter_ref: RegionQueryHandlerRef = counter.clone();
        assert!(
            resolve_occurrence_scan_bounds(
                &bucket_only,
                key,
                &remote,
                &no_pk,
                300,
                &route,
                &[r0, r1],
                &query_ctx,
                &counter_ref,
            )
            .await
            .is_none()
        );
        assert_eq!(counter.calls.load(Ordering::SeqCst), 0);

        // The join path is unaffected by the missing primary key.
        let resolved = resolve_occurrence_scan_bounds(
            &JoinScanBoundsQueryScope::new(
                Instant::now() + Duration::from_secs(2),
                DEFAULT_JOIN_SCAN_BOUNDS_MAX_WORK_UNITS,
                DEFAULT_JOIN_SCAN_BOUNDS_MAX_CONCURRENT_PEERS,
                [key].into(),
                HashSet::new(),
            ),
            key,
            &plain,
            &no_pk,
            300,
            &route,
            &[r0, r1],
            &query_ctx,
            &counter_ref,
        )
        .await
        .unwrap();
        assert_eq!(resolved.bounds, Some(total));
        assert!(resolved.bucket.is_none());
        assert_eq!(counter.calls.load(Ordering::SeqCst), 2);

        // An occurrence admitted for both outputs is inspected once.
        let key = MergeScanOccurrenceKey::ProducerId(RemoteDynFilterProducerId::new(24));
        let scope = JoinScanBoundsQueryScope::new(
            Instant::now() + Duration::from_secs(2),
            DEFAULT_JOIN_SCAN_BOUNDS_MAX_WORK_UNITS,
            DEFAULT_JOIN_SCAN_BOUNDS_MAX_CONCURRENT_PEERS,
            [key].into(),
            [key].into(),
        );
        let shared: RegionQueryHandlerRef = Arc::new(CountingBoundsHandler {
            consumed_per_region: 2,
            bounds_by_region: bounds,
            hints_by_region: HashMap::from([
                (r0, first_key_hint("m", "z")),
                (r1, first_key_hint("a", "c")),
            ]),
            ..Default::default()
        });
        let resolved = resolve_occurrence_scan_bounds(
            &scope,
            key,
            &plain,
            &info,
            300,
            &route,
            &[r0, r1],
            &query_ctx,
            &shared,
        )
        .await
        .unwrap();
        assert_eq!(resolved.bounds, Some(total));
        assert_eq!(
            resolved.bucket.expect("bucket input").first_key_range,
            first_key_hint("a", "z")
        );
    }
}
