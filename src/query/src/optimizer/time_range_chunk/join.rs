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

//! Experimental fixed-window chunking of a complete FE join subtree.
//!
//! The rule matches a partitioned hash join over repartitioned merge scans or a
//! single-partition collect-left join over cooperative merge scans. Both inputs must be linear plans
//! with one time-indexed `TableScan`, join on the raw time index, and declare
//! the same explicit half-open time range. A window replaces only each
//! `MergeScanExec` remote input: an ordinary logical filter `[lo, hi)` is
//! added on the original `TableScan` and the existing `PushDownFilter` pass
//! runs on that leaf. Every window rebuilds the join with fresh dynamic-filter
//! state, coalesces its output into one partition, and native `UnionExec` plus
//! `ThrottleExec` run the windows one at a time.
//!
//! The rule is enabled by `query.experimental_time_range_join_chunk`
//! (default off). Flow queries with incremental bounds or a sink scan keep the
//! original plan. Those that only request terminal region watermarks are
//! chunked: every window keeps both of its `MergeScanExec` stages in the plan,
//! so terminal watermark reporting still requires every window side to prove
//! all its regions. Any unsupported shape keeps the original plan.

pub(super) mod key_bucket;

use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef};
use common_catalog::consts::{MITO_ENGINE, MITO2_ENGINE};
use common_time::timestamp::TimeUnit;
use datafusion::config::ConfigOptions;
use datafusion::datasource::DefaultTableSource;
use datafusion::physical_expr::expressions::{Column as PhysicalColumn, UnKnownColumn};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::sanity_checker::SanityCheckPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::joins::{HashJoinExec, HashJoinExecBuilder, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    ReplaceChildrenOptions,
};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result as DfResult, internal_err};
use datafusion_expr::{Expr, JoinType, LogicalPlan, TableScan, Volatility};
use session::context::QueryContext;
use store_api::storage::ScanReadPolicy;
use table::table::adapter::DfTableProviderAdapter;

use crate::dist_plan::MergeScanExec;
use crate::optimizer::time_range_chunk::JOIN_EXEC_NAME;
use crate::optimizer::time_range_chunk::throttle::ThrottleExec;
use crate::options::{FlowQueryExtensions, scan_read_policy};

/// Fixed FE join window.
const FE_JOIN_CHUNK_HOURS: i64 = 6;

macro_rules! reject {
    ($step:expr) => {
        return super::reject_none("fe", $step, line!())
    };
}

macro_rules! reject_false {
    ($step:expr) => {{
        super::log_reject("fe", $step, line!());
        return Ok(false);
    }};
}

/// Returns `Some(true)` when the query asks for terminal region watermarks,
/// `Some(false)` for an ordinary query, and `None` when Flow bounds or sink
/// reads require the original plan.
///
/// Shared with the Frontend planning-time scan-bound admission, which admits
/// `Some(true)` for bucket inputs only.
pub(crate) fn flow_watermark_guard(query_ctx: &QueryContext) -> Option<bool> {
    match FlowQueryExtensions::parse_flow_extensions(&query_ctx.extensions()) {
        Err(_) => None,
        Ok(None) => Some(false),
        Ok(Some(extensions)) => {
            if extensions.incremental_after_seqs.is_some()
                || extensions.incremental_mode.is_some()
                || extensions.sink_table_id.is_some()
                || !extensions.return_region_seq
            {
                None
            } else {
                Some(true)
            }
        }
    }
}

pub(crate) fn try_wrap_join(
    physical_plan: &Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(candidate) = find_join_candidate(physical_plan)? else {
        return Ok(None);
    };
    let Some(join) = candidate.downcast_ref::<HashJoinExec>() else {
        reject!("candidate_not_hash_join");
    };
    let Some((left_merge, right_merge)) = join_merge_scans(&candidate) else {
        reject!("join_merge_scans");
    };
    let Some(left_merge_ref) = left_merge.downcast_ref::<MergeScanExec>() else {
        reject!("left_not_merge_scan");
    };
    let Some(right_merge_ref) = right_merge.downcast_ref::<MergeScanExec>() else {
        reject!("right_not_merge_scan");
    };

    if !left_merge_ref.children().is_empty()
        || !right_merge_ref.children().is_empty()
        || left_merge_ref.table_progress().is_some()
        || right_merge_ref.table_progress().is_some()
    {
        reject!("merge_children_or_progress");
    }
    if left_merge_ref.is_flow_sink_scan() || right_merge_ref.is_flow_sink_scan() {
        reject!("flow_sink_scan");
    }
    let left_ctx = left_merge_ref.query_context();
    let right_ctx = right_merge_ref.query_context();
    if !Arc::ptr_eq(left_ctx, right_ctx) {
        reject!("query_context_mismatch");
    }
    let query_ctx = left_ctx;
    if scan_read_policy(query_ctx) != ScanReadPolicy::Default {
        reject!("scan_read_policy");
    }
    // Flow queries with incremental bounds or sink reads keep the original
    // plan. Terminal watermark queries are chunked: every window keeps both
    // merge scans visible to terminal watermark collection.
    if flow_watermark_guard(query_ctx).is_none() {
        reject!("flow_query_extensions");
    }
    if left_merge_ref.regions().is_empty() || right_merge_ref.regions().is_empty() {
        reject!("empty_regions");
    }

    let left_logical = left_merge_ref.remote_input().clone();
    let right_logical = right_merge_ref.remote_input().clone();
    let Some(left) = analyze_remote_side(&left_logical)? else {
        return Ok(None);
    };
    let Some(right) = analyze_remote_side(&right_logical)? else {
        return Ok(None);
    };
    if left.ts_unit != right.ts_unit {
        reject!("side_ts_unit_mismatch");
    }
    if left.ts_data_type != right.ts_data_type {
        reject!("side_ts_type_mismatch");
    }
    if left.range != right.range {
        reject!("side_range_mismatch");
    }
    if !join_on_raw_time_index(join, &left, &right)? {
        return Ok(None);
    }

    let Some(segments) = join_segments(left.range.0, left.range.1, left.ts_unit) else {
        reject!("join_segments");
    };
    if segments.len() < 2 {
        reject!("segments_too_few");
    }

    let schema = candidate.schema();
    let mut windows = Vec::with_capacity(segments.len());
    for (lo, hi) in segments {
        let Some(left_plan) = segment_remote_plan(&left_logical, &left, lo, hi)? else {
            return Ok(None);
        };
        let Some(right_plan) = segment_remote_plan(&right_logical, &right, lo, hi)? else {
            return Ok(None);
        };
        if MergeScanExec::encode_plan(&left_plan).is_err()
            || MergeScanExec::encode_plan(&right_plan).is_err()
        {
            reject!("encode_plan");
        }
        let rebuilt = rebuild_join_window(
            &candidate,
            join,
            &left_merge,
            &right_merge,
            left_plan,
            right_plan,
        )?;
        // Each window coalesces its join partitions so the partitioned join and
        // repartition channels drain concurrently. The throttle below runs one
        // window at a time and drops each window's streams, including its join
        // build side, before the next window starts.
        let window: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(rebuilt));
        if window.schema() != schema
            || window.pipeline_behavior() != candidate.pipeline_behavior()
            || window.boundedness() != candidate.boundedness()
        {
            reject!("window_properties");
        }
        windows.push(window);
    }
    let union = UnionExec::try_new(windows)?;
    if union.schema() != schema
        || union.pipeline_behavior() != candidate.pipeline_behavior()
        || union.boundedness() != candidate.boundedness()
    {
        reject!("union_properties");
    }
    let wrapped: Arc<dyn ExecutionPlan> = Arc::new(ThrottleExec::new(union, 1));

    let candidate_ptr = candidate.clone();
    let transformed = physical_plan
        .clone()
        .transform_up(|node| {
            if Arc::ptr_eq(&node, &candidate_ptr) {
                Ok(Transformed::yes(Arc::clone(&wrapped)))
            } else {
                Ok(Transformed::no(node))
            }
        })?
        .data;
    if transformed.schema() != physical_plan.schema() {
        reject!("transformed_schema");
    }
    if transformed.output_ordering() != physical_plan.output_ordering() {
        reject!("transformed_ordering");
    }
    match SanityCheckPlan::new().optimize(transformed.clone(), config) {
        Ok(checked) => Ok(Some(checked)),
        Err(_) => reject!("sanity_check_plan"),
    }
}

#[derive(PartialEq)]
struct RemoteSide {
    remote_plan: LogicalPlan,
    ts_name: String,
    ts_unit: TimeUnit,
    ts_data_type: DataType,
    ts_index: usize,
    scan: TableScan,
    range: (i64, i64),
    /// The first primary key the scan's table declares, named as in the table's schema.
    first_primary_key: Option<String>,
}

fn rebuild_join_window(
    candidate: &Arc<dyn ExecutionPlan>,
    join: &HashJoinExec,
    left_leaf: &Arc<dyn ExecutionPlan>,
    right_leaf: &Arc<dyn ExecutionPlan>,
    left_plan: LogicalPlan,
    right_plan: LogicalPlan,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    let Some(left_merge) = left_leaf.downcast_ref::<MergeScanExec>() else {
        return internal_err!("{JOIN_EXEC_NAME} left leaf is not a merge scan");
    };
    let Some(right_merge) = right_leaf.downcast_ref::<MergeScanExec>() else {
        return internal_err!("{JOIN_EXEC_NAME} right leaf is not a merge scan");
    };
    let left: Arc<dyn ExecutionPlan> = Arc::new(left_merge.with_remote_input(left_plan)?);
    let right: Arc<dyn ExecutionPlan> = Arc::new(right_merge.with_remote_input(right_plan)?);
    let left = rebuild_join_child(join.left(), left)?;
    let right = rebuild_join_child(join.right(), right)?;
    let rebuilt = HashJoinExecBuilder::new(left, right, join.on().to_vec(), *join.join_type())
        .with_projection_ref(join.projection.clone())
        // With one partition on each side no exchange is needed. Avoid retaining
        // a collect-left build future on each window after its stream drains.
        .with_partition_mode(PartitionMode::Partitioned)
        .with_null_equality(join.null_equality())
        .with_null_aware(join.null_aware)
        .with_fetch(join.fetch())
        .build_exec()?;
    if rebuilt.schema() != candidate.schema()
        || !same_join_output_partitioning(
            rebuilt.output_partitioning(),
            candidate.output_partitioning(),
        )
        || rebuilt.output_ordering() != candidate.output_ordering()
        || rebuilt.pipeline_behavior() != candidate.pipeline_behavior()
        || rebuilt.boundedness() != candidate.boundedness()
    {
        return internal_err!("{JOIN_EXEC_NAME} rebuilt join properties changed");
    }
    Ok(rebuilt)
}

fn rebuild_join_child(
    child: &Arc<dyn ExecutionPlan>,
    leaf: Arc<dyn ExecutionPlan>,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    let rebuilt = child.clone().replace_children(
        vec![leaf],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    if rebuilt.schema() != child.schema()
        || !super::same_partitioning(rebuilt.output_partitioning(), child.output_partitioning())
        || rebuilt.output_ordering() != child.output_ordering()
        || rebuilt.pipeline_behavior() != child.pipeline_behavior()
        || rebuilt.boundedness() != child.boundedness()
    {
        return internal_err!("{JOIN_EXEC_NAME} rebuilt join child properties changed");
    }
    Ok(rebuilt)
}

// Structural validation of a rebuilt join output only, never distribution equivalence.
// `UnKnownColumn::eq` is intentionally false even for itself when a projection drops a hash key.
fn same_join_output_partitioning(left: &Partitioning, right: &Partitioning) -> bool {
    if super::same_partitioning(left, right) {
        return true;
    }
    let (Partitioning::Hash(left_exprs, left_count), Partitioning::Hash(right_exprs, right_count)) =
        (left, right)
    else {
        return false;
    };
    left_count == right_count
        && left_exprs.len() == right_exprs.len()
        && left_exprs.iter().zip(right_exprs).all(|(left, right)| {
            left.as_ref() == right.as_ref()
                || matches!(
                    (
                        left.downcast_ref::<UnKnownColumn>(),
                        right.downcast_ref::<UnKnownColumn>(),
                    ),
                    (Some(left), Some(right)) if left.name() == right.name()
                )
        })
}

fn find_join_candidate(plan: &Arc<dyn ExecutionPlan>) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    find_join_candidate_with_mode(plan, true)
}

fn find_join_candidate_with_mode(
    plan: &Arc<dyn ExecutionPlan>,
    allow_collect_left: bool,
) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    let mut candidate = None;
    let mut join_count = 0usize;
    let mut merge_scan_count = 0usize;
    let mut invalid_step = "join_shape";
    plan.apply(|node| {
        if node.is::<HashJoinExec>() {
            join_count += 1;
            if join_count > 1 {
                invalid_step = "join_multiple_hash_join";
                return Ok(TreeNodeRecursion::Stop);
            }
            candidate = Some(Arc::clone(node));
        }
        if node.is::<MergeScanExec>() {
            merge_scan_count += 1;
            if merge_scan_count > 2 {
                invalid_step = "join_too_many_merge_scan";
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if invalid_step != "join_shape" {
        reject!(invalid_step);
    }
    if join_count != 1 {
        reject!("join_hash_join_count");
    }
    if merge_scan_count != 2 {
        reject!("join_merge_scan_count");
    }
    let Some(candidate) = candidate else {
        reject!("join_candidate_missing");
    };
    if candidate.children().len() != 2 {
        reject!("join_children");
    }
    let Some(join) = candidate.downcast_ref::<HashJoinExec>() else {
        reject!("join_not_hash_join");
    };
    if *join.join_type() != JoinType::Inner {
        reject!("join_not_inner");
    }
    let collect_left = allow_collect_left && *join.partition_mode() == PartitionMode::CollectLeft;
    if *join.partition_mode() != PartitionMode::Partitioned && !collect_left {
        reject!("join_not_partitioned");
    }
    if collect_left && candidate.output_partitioning().partition_count() != 1 {
        reject!("join_collect_left_partitions");
    }
    if collect_left
        && (join.null_aware
            || join.on().iter().any(|(left, right)| {
                resolve_plain_column(left, &join.left().schema()).is_none()
                    || resolve_plain_column(right, &join.right().schema()).is_none()
            }))
    {
        reject!("join_collect_left_on");
    }
    if join.filter().is_some() {
        reject!("join_filter");
    }
    if join.fetch().is_some() {
        reject!("join_fetch");
    }
    if candidate
        .output_ordering()
        .is_some_and(|ordering| !ordering.is_empty())
    {
        reject!("join_output_ordering");
    }
    for child in candidate.children() {
        if collect_left {
            if !child.is::<CooperativeExec>() || child.output_partitioning().partition_count() != 1
            {
                reject!("join_child_not_single_cooperative");
            }
        } else if !child.is::<RepartitionExec>() {
            reject!("join_child_not_repartition");
        }
        let children = child.children();
        if children.len() != 1 {
            reject!("join_repartition_children");
        }
        if !children[0].is::<MergeScanExec>() {
            reject!("join_child_not_merge_scan");
        }
        if collect_left && children[0].output_partitioning().partition_count() != 1 {
            reject!("join_merge_scan_partitions");
        }
    }
    Ok(Some(candidate))
}

fn join_merge_scans(
    join: &Arc<dyn ExecutionPlan>,
) -> Option<(Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>)> {
    let children = join.children();
    if children.len() != 2 {
        return None;
    }
    let left = children[0]
        .children()
        .first()
        .map(|child| Arc::clone(child))?;
    let right = children[1]
        .children()
        .first()
        .map(|child| Arc::clone(child))?;
    Some((left, right))
}

fn analyze_remote_side(remote: &LogicalPlan) -> DfResult<Option<RemoteSide>> {
    let mut scan = None;
    let mut scan_count = 0usize;
    let mut invalid_step = "remote_plan_shape";
    remote.apply(|node| {
        if node.inputs().len() > 1 {
            invalid_step = "remote_multi_input";
            return Ok(TreeNodeRecursion::Stop);
        }
        match node {
            LogicalPlan::TableScan(table_scan) => {
                scan_count += 1;
                if scan_count > 1 {
                    invalid_step = "remote_multiple_scan";
                    return Ok(TreeNodeRecursion::Stop);
                }
                scan = Some(table_scan.clone());
            }
            LogicalPlan::Filter(_) | LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) => {
            }
            LogicalPlan::Aggregate(aggregate) => {
                if aggregate
                    .group_expr
                    .iter()
                    .any(|expr| matches!(expr, Expr::GroupingSet(_)))
                {
                    invalid_step = "remote_grouping_set";
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
            _ => {
                invalid_step = "remote_unsupported_node";
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        for expr in node.expressions() {
            if !logical_expr_is_immutable(&expr) {
                invalid_step = "remote_non_immutable_expr";
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if invalid_step != "remote_plan_shape" {
        reject!(invalid_step);
    }
    if scan_count != 1 {
        reject!("remote_scan_count");
    }
    let Some(scan) = scan else {
        reject!("remote_scan_missing");
    };
    if scan.fetch.is_some() {
        reject!("remote_scan_fetch");
    }
    if scan
        .filters
        .iter()
        .any(|filter| !logical_expr_is_immutable(filter))
    {
        reject!("remote_scan_filter");
    }
    let Some(source) = scan.source.downcast_ref::<DefaultTableSource>() else {
        reject!("remote_source");
    };
    let Some(adapter) = source
        .table_provider
        .downcast_ref::<DfTableProviderAdapter>()
    else {
        reject!("remote_adapter");
    };
    let table = adapter.table();
    let info = table.table_info();
    if info.is_physical_table() {
        reject!("remote_physical_table");
    }
    if !matches!(info.meta.engine.as_str(), MITO_ENGINE | MITO2_ENGINE) {
        reject!("remote_engine");
    }
    let table_schema = table.schema();
    let Some(ts_column) = table_schema.timestamp_column() else {
        reject!("remote_ts_column");
    };
    let first_primary_key = info
        .meta
        .primary_key_indices
        .first()
        .and_then(|index| info.meta.schema.column_schemas().get(*index))
        .map(|column| column.name.clone());
    let ts_name = ts_column.name.clone();
    let Some(ts_unit) = ts_column.data_type.as_timestamp().map(|value| value.unit()) else {
        reject!("remote_ts_unit");
    };
    let Ok(ts_index) = scan.projected_schema.as_arrow().index_of(&ts_name) else {
        reject!("remote_ts_index");
    };
    let ts_data_type = scan
        .projected_schema
        .as_arrow()
        .field(ts_index)
        .data_type()
        .clone();
    if !matches!(ts_data_type, DataType::Timestamp(_, _)) {
        reject!("remote_ts_type");
    }
    let Some((start, end, _)) =
        crate::optimizer::slice_agg_cache::slicing_range(&scan.filters, &ts_name, ts_unit)
    else {
        reject!("remote_slicing_range");
    };
    Ok(Some(RemoteSide {
        remote_plan: remote.clone(),
        ts_name,
        ts_unit,
        ts_data_type,
        ts_index,
        scan,
        range: (start, end),
        first_primary_key,
    }))
}

fn logical_expr_is_immutable(expr: &Expr) -> bool {
    let mut ok = true;
    let _ = expr.apply(|node| {
        match node {
            Expr::ScalarFunction(func)
                if func.func.signature().volatility != Volatility::Immutable =>
            {
                ok = false;
            }
            Expr::ScalarSubquery(_) | Expr::InSubquery(_) | Expr::Exists(_) => {
                ok = false;
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    });
    ok
}

fn join_on_raw_time_index(
    join: &HashJoinExec,
    left: &RemoteSide,
    right: &RemoteSide,
) -> DfResult<bool> {
    let left_fields = left.remote_plan.schema().as_arrow().fields();
    let right_fields = right.remote_plan.schema().as_arrow().fields();
    let mut matched = false;
    for (left_expr, right_expr) in join.on() {
        let Some(left_col) = left_expr.downcast_ref::<PhysicalColumn>() else {
            reject_false!("join_on_left_column");
        };
        let Some(right_col) = right_expr.downcast_ref::<PhysicalColumn>() else {
            reject_false!("join_on_right_column");
        };
        if left_col.index() >= left_fields.len() || right_col.index() >= right_fields.len() {
            reject_false!("join_on_column_index");
        }
        if left_col.name() != left_fields[left_col.index()].name() {
            reject_false!("join_on_left_name");
        }
        if right_col.name() != right_fields[right_col.index()].name() {
            reject_false!("join_on_right_name");
        }
        let left_ts = output_column_is_raw_ts(
            &left.remote_plan,
            left_col.index(),
            &left.ts_name,
            left.ts_index,
        );
        let right_ts = output_column_is_raw_ts(
            &right.remote_plan,
            right_col.index(),
            &right.ts_name,
            right.ts_index,
        );
        if left_ts != right_ts {
            reject_false!("join_on_raw_ts_mismatch");
        }
        if left_ts {
            if matched {
                reject_false!("join_on_multiple_raw_ts");
            }
            matched = true;
        }
    }
    if !matched {
        reject_false!("join_on_missing_raw_ts");
    }
    Ok(true)
}

/// Where a column of a remote plan comes from in that plan's table scan.
struct ScanColumn {
    /// Index of the column in the scan's projected schema.
    index: usize,
    /// Name of the column in the scan's projected schema.
    name: String,
}

/// Follows output column `index` of a remote plan through its filters, aliases, projections, and
/// aggregate group keys to the column of the one table scan that reads it.
fn output_column_scan_column(plan: &LogicalPlan, mut index: usize) -> Option<ScanColumn> {
    let mut current = plan;
    loop {
        match current {
            LogicalPlan::TableScan(scan) => {
                let field = scan.projected_schema.as_arrow().fields().get(index)?;
                return Some(ScanColumn {
                    index,
                    name: field.name().clone(),
                });
            }
            LogicalPlan::Filter(filter) => current = filter.input.as_ref(),
            LogicalPlan::SubqueryAlias(alias) => current = alias.input.as_ref(),
            LogicalPlan::Projection(projection) => {
                let column = raw_column(projection.expr.get(index)?)?;
                index = resolve_column(projection.input.schema(), column)?;
                current = projection.input.as_ref();
            }
            LogicalPlan::Aggregate(aggregate) => {
                let column = raw_column(aggregate.group_expr.get(index)?)?;
                index = resolve_column(aggregate.input.schema(), column)?;
                current = aggregate.input.as_ref();
            }
            _ => return None,
        }
    }
}

fn output_column_is_raw_ts(
    plan: &LogicalPlan,
    index: usize,
    ts_name: &str,
    ts_index: usize,
) -> bool {
    output_column_scan_column(plan, index)
        .is_some_and(|column| column.index == ts_index && column.name == ts_name)
}

fn raw_column(expr: &Expr) -> Option<&Column> {
    match expr {
        Expr::Column(column) => Some(column),
        Expr::Alias(alias) => raw_column(&alias.expr),
        _ => None,
    }
}

fn resolve_column(schema: &DFSchema, column: &Column) -> Option<usize> {
    schema
        .index_of_column(column)
        .ok()
        .or_else(|| schema.index_of_column_by_name(None, &column.name))
}

/// The first primary key both sides of a join match on and the final aggregation groups by.
///
/// Every row of a group that groups by that key has one value of it on both sides, because the join
/// only emits rows whose two sides are equal on it. Filtering both remote sides by that value
/// therefore keeps the group whole. The group may group by more than that key, but every key it is
/// followed through must be a plain column or a deterministic expression: a group that follows the
/// key only partly, or through anything that changes between rows, could end up split over buckets.
struct JoinGroupKey {
    /// The key column of the left join input.
    left: RemoteKeyColumn,
    /// The key column of the right join input.
    right: RemoteKeyColumn,
}

/// A key column of one remote join side, followed from the side's join input to its table scan.
struct RemoteKeyColumn {
    /// Index of the column in the remote plan output, which is the side's join input.
    output_index: usize,
    /// Index of the column in the scan's projected schema.
    scan_index: usize,
    /// Type of the key's values in the scan's projected schema.
    data_type: DataType,
    /// The one table scan the column is read from.
    #[cfg(test)]
    scan: TableScan,
}

#[cfg(test)]
impl RemoteKeyColumn {
    /// Name of the key column in the scan's projected schema, for the tests that name the key.
    fn scan_column(&self) -> &str {
        self.scan
            .projected_schema
            .as_arrow()
            .field(self.scan_index)
            .name()
            .as_str()
    }
}

/// Proves that the final aggregation of `plan` groups by the first primary key both join sides
/// match on, and returns the column of each remote side that carries that key.
///
/// The grouping keys are followed from the final or single-stage [`AggregateExec`] through any
/// hash repartition and partial aggregation, the optional [`ProjectionExec`], the join output, and
/// each remote plan's projections and aggregate group keys down to the one table scan it reads. One
/// key proven to be the join's first primary key is enough; the other group keys may also be
/// deterministic expressions, which cannot bucket the group but do not split it either. A plan
/// outside that shape, or whose keys cannot be followed as plain columns, returns `None` so the
/// caller keeps the original plan.
fn find_join_group_key(plan: &Arc<dyn ExecutionPlan>) -> DfResult<Option<JoinGroupKey>> {
    let Some(final_agg) = plan.downcast_ref::<AggregateExec>() else {
        reject!("group_key_final_aggregate");
    };
    let single = *final_agg.mode() == AggregateMode::Single;
    if (!single && *final_agg.mode() != AggregateMode::FinalPartitioned)
        || final_agg.group_expr().is_empty()
        || final_agg.limit_options().is_some()
        || final_agg.filter_expr().iter().any(Option::is_some)
        || (single
            && (plan.output_partitioning().partition_count() != 1
                || final_agg.input().output_partitioning().partition_count() != 1))
    {
        reject!("group_key_final_aggregate_shape");
    }
    if has_grouping_set(final_agg.group_expr()) {
        reject!("group_key_final_grouping_set");
    }
    let partial_plan = if single {
        Arc::clone(plan)
    } else {
        let repartition = Arc::clone(final_agg.input());
        let Some(repartition_exec) = repartition.downcast_ref::<RepartitionExec>() else {
            reject!("group_key_repartition");
        };
        if !matches!(repartition_exec.partitioning(), Partitioning::Hash(_, _)) {
            reject!("group_key_repartition_hash");
        }
        Arc::clone(repartition_exec.input())
    };
    let Some(partial_agg) = partial_plan.downcast_ref::<AggregateExec>() else {
        reject!("group_key_partial_aggregate");
    };
    if (!single && *partial_agg.mode() != AggregateMode::Partial)
        || partial_agg.group_expr().is_empty()
        || partial_agg.limit_options().is_some()
        || partial_agg.filter_expr().iter().any(Option::is_some)
    {
        reject!("group_key_partial_aggregate_shape");
    }
    if has_grouping_set(partial_agg.group_expr()) {
        reject!("group_key_partial_grouping_set");
    }
    let join_plan = Arc::clone(partial_agg.input());
    let join_plan = match join_plan.downcast_ref::<ProjectionExec>() {
        Some(projection) => Arc::clone(projection.input()),
        None => Arc::clone(&join_plan),
    };

    let Some(candidate) = find_join_candidate_with_mode(plan, single)? else {
        return Ok(None);
    };
    if !Arc::ptr_eq(&candidate, &join_plan) {
        reject!("group_key_join_candidate");
    }
    let Some(join) = join_plan.downcast_ref::<HashJoinExec>() else {
        reject!("group_key_join");
    };
    if single && *join.partition_mode() != PartitionMode::CollectLeft {
        reject!("group_key_single_join_mode");
    }
    let Some((left_leaf, right_leaf)) = join_merge_scans(&candidate) else {
        reject!("group_key_join_leaves");
    };
    let Some(left_merge) = left_leaf.downcast_ref::<MergeScanExec>() else {
        reject!("group_key_left_leaf");
    };
    let Some(right_merge) = right_leaf.downcast_ref::<MergeScanExec>() else {
        reject!("group_key_right_leaf");
    };
    let Some(left_side) = analyze_remote_side(left_merge.remote_input())? else {
        return Ok(None);
    };
    let Some(right_side) = analyze_remote_side(right_merge.remote_input())? else {
        return Ok(None);
    };
    if join.left().schema().fields() != left_side.remote_plan.schema().as_arrow().fields()
        || join.right().schema().fields() != right_side.remote_plan.schema().as_arrow().fields()
    {
        reject!("group_key_side_schema");
    }

    let partial_input = Arc::clone(partial_agg.input());
    let projection = partial_input.downcast_ref::<ProjectionExec>();
    let mut group_columns = Vec::with_capacity(final_agg.group_expr().expr().len());
    for (final_expr, _alias) in final_agg.group_expr().expr() {
        let partial_expr = if single {
            final_expr
        } else {
            if !is_plain_column(final_expr) {
                if !physical_expr_is_deterministic(final_expr) {
                    reject!("group_key_final_expression");
                }
                continue;
            }
            let Some(partial_index) = resolve_plain_column(final_expr, &partial_plan.schema())
            else {
                reject!("group_key_final_column");
            };
            let Some((partial_expr, _alias)) = partial_agg.group_expr().expr().get(partial_index)
            else {
                reject!("group_key_final_group_key");
            };
            partial_expr
        };
        if !is_plain_column(partial_expr) {
            if !physical_expr_is_deterministic(partial_expr) {
                reject!("group_key_partial_expression");
            }
            continue;
        }
        let Some(input_index) = resolve_plain_column(partial_expr, &partial_input.schema()) else {
            reject!("group_key_partial_column");
        };
        let join_index = match projection {
            Some(projection) => {
                let Some(projected) = projection.expr().get(input_index) else {
                    reject!("group_key_projection_columns");
                };
                if !is_plain_column(&projected.expr) {
                    if !physical_expr_is_deterministic(&projected.expr) {
                        reject!("group_key_projection_expression");
                    }
                    continue;
                }
                let Some(join_index) = resolve_plain_column(&projected.expr, &join_plan.schema())
                else {
                    reject!("group_key_projection_column");
                };
                join_index
            }
            None => input_index,
        };
        let Some(column) = join_output_column(join, join_index) else {
            reject!("group_key_join_column");
        };
        group_columns.push(column);
    }

    let left_len = join.left().schema().fields().len();
    let mut key_columns: Option<(RemoteKeyColumn, RemoteKeyColumn)> = None;
    for (left_expr, right_expr) in join.on() {
        let (Some(left_index), Some(right_index)) = (
            resolve_plain_column(left_expr, &join.left().schema()),
            resolve_plain_column(right_expr, &join.right().schema()),
        ) else {
            continue;
        };
        let (Some(left), Some(right)) = (
            first_primary_key_column(&left_side, left_index),
            first_primary_key_column(&right_side, right_index),
        ) else {
            continue;
        };
        let known = key_columns.as_ref().map(|(known_left, known_right)| {
            known_left.output_index == left.output_index
                && known_right.output_index == right.output_index
        });
        match known {
            Some(true) => {}
            Some(false) => reject!("group_key_primary_key_ambiguous"),
            None => key_columns = Some((left, right)),
        }
    }
    let Some((left, right)) = key_columns else {
        reject!("group_key_primary_key");
    };
    if left.data_type != right.data_type {
        reject!("group_key_type_mismatch");
    }
    if !group_columns.contains(&left.output_index)
        && !group_columns.contains(&(left_len + right.output_index))
    {
        reject!("group_key_not_grouped");
    }
    Ok(Some(JoinGroupKey { left, right }))
}

/// The column of the join's `left ++ right` input that output column `index` refers to.
fn join_output_column(join: &HashJoinExec, index: usize) -> Option<usize> {
    match &join.projection {
        Some(projection) => projection.get(index).copied(),
        None => (index < join.schema().fields().len()).then_some(index),
    }
}

/// The remote column that carries the side's first primary key, if `output_index` of the side is
/// that key.
fn first_primary_key_column(side: &RemoteSide, output_index: usize) -> Option<RemoteKeyColumn> {
    let first_primary_key = side.first_primary_key.as_deref()?;
    let column = output_column_scan_column(&side.remote_plan, output_index)?;
    let scan_schema = side.scan.projected_schema.as_arrow();
    if scan_schema.index_of(first_primary_key).ok()? != column.index {
        return None;
    }
    let data_type = key_data_type(scan_schema.fields().get(column.index)?.data_type())?;
    Some(RemoteKeyColumn {
        output_index,
        scan_index: column.index,
        data_type,
        #[cfg(test)]
        scan: side.scan.clone(),
    })
}

/// The key type a bucket filter can compare a value of, if `data_type` is one both sides can hold.
///
/// Scans expose primary-key strings dictionary encoded, and a bucket filter compares the values
/// inside the dictionary, so a string dictionary is taken at its value type. No other dictionary
/// carries a first primary key, and a dictionary of a dictionary is not a key.
fn key_data_type(data_type: &DataType) -> Option<DataType> {
    match data_type {
        DataType::Dictionary(_, value) if **value == DataType::Utf8 => Some(DataType::Utf8),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Utf8 => Some(data_type.clone()),
        _ => None,
    }
}

/// Whether the grouping uses grouping sets, rollup, or cube.
fn has_grouping_set(group_by: &PhysicalGroupBy) -> bool {
    group_by.has_grouping_set() || !group_by.null_expr().is_empty() || group_by.groups().len() > 1
}

/// Whether the expression is a plain column rather than a computation.
fn is_plain_column(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<PhysicalColumn>().is_some()
}

/// The index `expr` names in `schema`, if it is a plain column that schema holds at that index.
fn resolve_plain_column(expr: &Arc<dyn PhysicalExpr>, schema: &SchemaRef) -> Option<usize> {
    let column = expr.downcast_ref::<PhysicalColumn>()?;
    let field = schema.fields().get(column.index())?;
    (field.name().as_str() == column.name()).then_some(column.index())
}

/// Whether every function in `expr` gives the same value for the same row wherever it runs.
fn physical_expr_is_deterministic(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let mut deterministic = true;
    let mut pending = vec![expr];
    while let Some(current) = pending.pop() {
        if let Some(function) = current.downcast_ref::<ScalarFunctionExpr>()
            && function.fun().signature().volatility == Volatility::Volatile
        {
            deterministic = false;
        }
        pending.extend(current.children());
    }
    deterministic
}

fn join_segments(start: i64, end: i64, unit: TimeUnit) -> Option<Vec<(i64, i64)>> {
    if start >= end {
        return None;
    }
    let hour: i64 = match unit {
        TimeUnit::Second => 3_600,
        TimeUnit::Millisecond => 3_600_000,
        TimeUnit::Microsecond => 3_600_000_000,
        TimeUnit::Nanosecond => 3_600_000_000_000,
    };
    let step = hour.checked_mul(FE_JOIN_CHUNK_HOURS)?;
    let mut segments = Vec::new();
    let mut lo = start;
    while lo < end {
        if segments.len() >= super::MAX_SEGMENTS {
            return None;
        }
        let hi = lo
            .checked_add(step)
            .map(|next| next.min(end))
            .unwrap_or(end);
        if hi <= lo {
            return None;
        }
        segments.push((lo, hi));
        lo = hi;
    }
    Some(segments)
}

fn segment_remote_plan(
    remote: &LogicalPlan,
    side: &RemoteSide,
    lo: i64,
    hi: i64,
) -> DfResult<Option<LogicalPlan>> {
    let leaf = match super::segment_logical_plan(
        &side.scan,
        side.ts_unit,
        &side.ts_data_type,
        side.ts_index,
        lo,
        hi,
    ) {
        Ok(leaf) => leaf,
        Err(_) => reject!("segment_logical_plan"),
    };
    let Ok(optimized) = super::optimize_segment_leaf(leaf) else {
        reject!("optimize_segment_leaf");
    };
    let Some(scan) = validate_leaf_plan(&optimized, side) else {
        return Ok(None);
    };
    if crate::optimizer::slice_agg_cache::slicing_range(&scan.filters, &side.ts_name, side.ts_unit)
        .map(|(start, end, _)| (start, end))
        != Some((lo, hi))
    {
        reject!("segment_slicing_range");
    }
    let mut replaced = 0usize;
    let transformed = remote
        .clone()
        .transform_up(|node| {
            if let LogicalPlan::TableScan(candidate) = &node
                && *candidate == side.scan
            {
                replaced += 1;
                return Ok(Transformed::yes(optimized.clone()));
            }
            Ok(Transformed::no(node))
        })?
        .data;
    if replaced != 1 {
        reject!("segment_replace_count");
    }
    if transformed.schema() != remote.schema() {
        reject!("segment_schema");
    }
    if analyze_remote_side(&transformed)?.is_none() {
        return Ok(None);
    }
    Ok(Some(transformed))
}

fn validate_leaf_plan<'a>(leaf: &'a LogicalPlan, side: &RemoteSide) -> Option<&'a TableScan> {
    if leaf.schema() != &side.scan.projected_schema {
        super::log_reject("fe", "leaf_plan_schema", line!());
        return None;
    }
    let mut scan = None;
    let mut invalid_step = "leaf_plan_shape";
    let applied = leaf.apply(|node| {
        match node {
            LogicalPlan::TableScan(table_scan) => {
                if scan.is_some() {
                    invalid_step = "leaf_plan_multiple_scan";
                    return Ok(TreeNodeRecursion::Stop);
                }
                scan = Some(table_scan);
            }
            LogicalPlan::Filter(_) => {}
            _ => {
                invalid_step = "leaf_plan_unsupported_node";
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    if applied.is_err() {
        super::log_reject("fe", "leaf_plan_apply", line!());
        return None;
    }
    if invalid_step != "leaf_plan_shape" {
        super::log_reject("fe", invalid_step, line!());
        return None;
    }
    let Some(scan) = scan else {
        super::log_reject("fe", "leaf_plan_scan_missing", line!());
        return None;
    };
    if scan.table_name != side.scan.table_name {
        super::log_reject("fe", "leaf_plan_table_name", line!());
        return None;
    }
    if scan.projection != side.scan.projection {
        super::log_reject("fe", "leaf_plan_projection", line!());
        return None;
    }
    if scan.fetch != side.scan.fetch {
        super::log_reject("fe", "leaf_plan_fetch", line!());
        return None;
    }
    if scan.projected_schema != side.scan.projected_schema {
        super::log_reject("fe", "leaf_plan_projected_schema", line!());
        return None;
    }
    if !scan.filters.starts_with(&side.scan.filters) {
        super::log_reject("fe", "leaf_plan_filters_prefix", line!());
        return None;
    }
    if scan
        .filters
        .iter()
        .any(|filter| !logical_expr_is_immutable(filter))
    {
        super::log_reject("fe", "leaf_plan_filter_immutability", line!());
        return None;
    }
    Some(scan)
}

#[cfg(test)]
mod tests {
    mod key_execution;

    use std::sync::Arc;

    use arrow::array::{Array, ArrayRef, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use common_catalog::consts::MITO2_ENGINE;
    use common_error::ext::BoxedError;
    use common_time::timestamp::TimeUnit;
    use datafusion::catalog::TableProvider;
    use datafusion::config::ConfigOptions;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::provider_as_source;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::execution::TaskContext;
    use datafusion::functions_aggregate::expr_fn::sum;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::Column as PhysicalColumn;
    use datafusion::physical_expr::expressions::{BinaryExpr, lit};
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::displayable;
    use datafusion::physical_plan::execution_plan::reset_plan_states;
    use datafusion::physical_plan::joins::{HashJoinExecBuilder, PartitionMode};
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::union::UnionExec;
    use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, Partitioning};
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_common::{Column, ScalarValue, TableReference};
    use datafusion_expr::{
        Expr, JoinType, LogicalPlan, LogicalPlanBuilder, Operator, ScalarUDF, binary_expr,
    };
    use datafusion_functions::datetime::date_bin::DateBinFunc;
    use datafusion_functions::math::random;
    use datatypes::arrow::datatypes::{
        DataType as ArrowDataType, Field as ArrowField, IntervalMonthDayNano,
        Schema as ArrowSchema, TimeUnit as ArrowTimeUnit,
    };
    use datatypes::arrow::record_batch::RecordBatch as ArrowRecordBatch;
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, SchemaBuilder};
    use session::context::{QueryContext, QueryContextRef};
    use store_api::data_source::DataSource;
    use store_api::storage::{RegionId, ScanRequest};
    use table::metadata::{FilterPushDownType, TableInfoBuilder, TableMeta, TableType};
    use table::table::adapter::DfTableProviderAdapter;
    use table::table_name::TableName;
    use table::{Table, TableRef};

    use super::*;
    use crate::dist_plan::MergeScanExec;
    use crate::optimizer::time_range_chunk::throttle::ThrottleExec;
    use crate::options::{
        FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY,
        FLOW_RETURN_REGION_SEQ, FLOW_SINK_TABLE_ID,
    };
    use crate::region_query::tests::PlanningOnlyRegionQueryHandler;

    const FULL_SPAN_MS: i64 = 12 * 3_600_000;
    const SEGMENT_SPAN_MS: i64 = FULL_SPAN_MS / 2;

    struct PlanningOnlySource;

    impl DataSource for PlanningOnlySource {
        fn get_stream(
            &self,
            _request: ScanRequest,
        ) -> std::result::Result<common_recordbatch::SendableRecordBatchStream, BoxedError>
        {
            unreachable!("test fixture never scans the table")
        }
    }

    fn test_table_provider() -> Arc<DfTableProviderAdapter> {
        let column_schemas = vec![
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("v", ConcreteDataType::int64_datatype(), true),
        ];
        let schema = SchemaBuilder::try_from_columns(column_schemas)
            .unwrap()
            .build()
            .unwrap();
        let meta = TableMeta {
            schema: Arc::new(schema),
            primary_key_indices: vec![],
            value_indices: vec![1],
            engine: MITO2_ENGINE.to_string(),
            next_column_id: 2,
            options: Default::default(),
            created_on: Default::default(),
            updated_on: Default::default(),
            partition_key_indices: vec![],
            column_ids: vec![0, 1],
        };
        let info = TableInfoBuilder::new("t", meta)
            .table_id(1024)
            .table_version(0)
            .catalog_name("greptime")
            .schema_name("public")
            .table_type(TableType::Base)
            .build()
            .unwrap();
        let table: TableRef = Arc::new(Table::new(
            Arc::new(info),
            FilterPushDownType::Inexact,
            Arc::new(PlanningOnlySource),
        ));
        Arc::new(DfTableProviderAdapter::new(table))
    }

    fn remote_plan(
        provider: &Arc<DfTableProviderAdapter>,
        alias: &str,
        lo: i64,
        hi: i64,
    ) -> LogicalPlan {
        let source = provider_as_source(Arc::clone(provider) as Arc<dyn TableProvider>);
        let ts = Expr::Column(Column::from_name("ts"));
        let filters = vec![
            binary_expr(
                ts.clone(),
                Operator::GtEq,
                Expr::Literal(ScalarValue::TimestampMillisecond(Some(lo), None), None),
            ),
            binary_expr(
                ts,
                Operator::Lt,
                Expr::Literal(ScalarValue::TimestampMillisecond(Some(hi), None), None),
            ),
        ];
        LogicalPlanBuilder::scan_with_filters(alias, source, Some(vec![0, 1]), filters)
            .unwrap()
            .build()
            .unwrap()
    }

    fn merge_scan(plan: LogicalPlan, query_ctx: &QueryContextRef) -> Arc<dyn ExecutionPlan> {
        let schema = plan.schema().as_arrow().clone();
        Arc::new(
            MergeScanExec::new(
                &SessionStateBuilder::new().build(),
                TableName::new("greptime", "public", "t"),
                vec![RegionId::new(1024, 0)],
                plan,
                &schema,
                Arc::new(PlanningOnlyRegionQueryHandler),
                Arc::clone(query_ctx),
                1,
                None,
                false,
            )
            .unwrap(),
        )
    }

    fn ts_join_on() -> Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> {
        vec![(
            Arc::new(PhysicalColumn::new("ts", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(PhysicalColumn::new("ts", 0)) as Arc<dyn PhysicalExpr>,
        )]
    }

    fn join_template_with_mode(
        left_leaf: Arc<dyn ExecutionPlan>,
        right_leaf: Arc<dyn ExecutionPlan>,
        on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)>,
        join_type: JoinType,
        partition_mode: PartitionMode,
    ) -> Arc<dyn ExecutionPlan> {
        let left = Arc::new(
            RepartitionExec::try_new(left_leaf, Partitioning::RoundRobinBatch(1)).unwrap(),
        ) as Arc<dyn ExecutionPlan>;
        let right = Arc::new(
            RepartitionExec::try_new(right_leaf, Partitioning::RoundRobinBatch(1)).unwrap(),
        ) as Arc<dyn ExecutionPlan>;
        HashJoinExecBuilder::new(left, right, on, join_type)
            .with_partition_mode(partition_mode)
            .build_exec()
            .unwrap()
    }

    fn join_template(
        left_leaf: Arc<dyn ExecutionPlan>,
        right_leaf: Arc<dyn ExecutionPlan>,
        on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)>,
        join_type: JoinType,
    ) -> Arc<dyn ExecutionPlan> {
        join_template_with_mode(
            left_leaf,
            right_leaf,
            on,
            join_type,
            PartitionMode::Partitioned,
        )
    }

    fn template_with(
        provider: &Arc<DfTableProviderAdapter>,
        query_ctx: &QueryContextRef,
        left_range: (i64, i64),
        right_range: (i64, i64),
        on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)>,
        join_type: JoinType,
    ) -> Arc<dyn ExecutionPlan> {
        let left_leaf = merge_scan(
            remote_plan(provider, "l", left_range.0, left_range.1),
            query_ctx,
        );
        let right_leaf = merge_scan(
            remote_plan(provider, "r", right_range.0, right_range.1),
            query_ctx,
        );
        join_template(left_leaf, right_leaf, on, join_type)
    }

    fn hash_repartition(
        input: Arc<dyn ExecutionPlan>,
        key: &str,
        partitions: usize,
    ) -> Arc<dyn ExecutionPlan> {
        let index = input.schema().index_of(key).unwrap();
        let partitioning = Partitioning::Hash(
            vec![Arc::new(PhysicalColumn::new(key, index)) as Arc<dyn PhysicalExpr>],
            partitions,
        );
        Arc::new(RepartitionExec::try_new(input, partitioning).unwrap())
    }

    fn hash_partitioned_template(
        provider: &Arc<DfTableProviderAdapter>,
        query_ctx: &QueryContextRef,
        left_key: &str,
        right_key: &str,
        partitions: usize,
    ) -> Arc<dyn ExecutionPlan> {
        let left_leaf = merge_scan(remote_plan(provider, "l", 0, FULL_SPAN_MS), query_ctx);
        let right_leaf = merge_scan(remote_plan(provider, "r", 0, FULL_SPAN_MS), query_ctx);
        let left = hash_repartition(left_leaf, left_key, partitions);
        let right = hash_repartition(right_leaf, right_key, partitions);
        HashJoinExecBuilder::new(left, right, ts_join_on(), JoinType::Inner)
            .with_partition_mode(PartitionMode::Partitioned)
            .build_exec()
            .unwrap()
    }

    fn query_context_with(extensions: &[(&str, &str)]) -> QueryContextRef {
        let mut context = QueryContext::arc().as_ref().clone();
        for (key, value) in extensions {
            context.set_extension(*key, *value);
        }
        Arc::new(context)
    }

    #[test]
    fn flow_watermark_guard_selects_only_terminal_watermark_queries() {
        assert_eq!(flow_watermark_guard(&QueryContext::arc()), Some(false));
        assert_eq!(
            flow_watermark_guard(&query_context_with(&[(FLOW_RETURN_REGION_SEQ, "true")])),
            Some(true)
        );
        for extensions in [
            vec![(FLOW_RETURN_REGION_SEQ, "false")],
            vec![(FLOW_RETURN_REGION_SEQ, "not_a_bool")],
            vec![
                (FLOW_RETURN_REGION_SEQ, "true"),
                (FLOW_SINK_TABLE_ID, "1024"),
            ],
            vec![
                (FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY),
                (FLOW_INCREMENTAL_AFTER_SEQS, r#"{"1024":7}"#),
            ],
        ] {
            assert_eq!(
                flow_watermark_guard(&query_context_with(&extensions)),
                None,
                "{extensions:?}"
            );
        }
    }

    #[test]
    fn join_segments_split_range_into_fixed_six_hour_windows() {
        let hour: i64 = 3_600_000;
        assert_eq!(
            join_segments(0, 12 * hour, TimeUnit::Millisecond),
            Some(vec![(0, 6 * hour), (6 * hour, 12 * hour)])
        );
        assert_eq!(
            join_segments(0, 24 * hour, TimeUnit::Millisecond)
                .unwrap()
                .len(),
            4
        );
        assert_eq!(
            join_segments(0, 2 * hour, TimeUnit::Millisecond),
            Some(vec![(0, 2 * hour)])
        );
        assert_eq!(join_segments(1, 1, TimeUnit::Millisecond), None);
        assert_eq!(join_segments(2, 1, TimeUnit::Millisecond), None);
        assert!(join_segments(0, 257 * 6 * hour, TimeUnit::Millisecond).is_none());
    }

    #[test]
    fn wraps_join_into_throttled_union_of_coalesced_windows() {
        let provider = test_table_provider();
        let query_ctx = QueryContext::arc();
        let candidate = hash_partitioned_template(&provider, &query_ctx, "ts", "ts", 2);
        let schema = candidate.schema();
        let (original_left, original_right) = join_merge_scans(&candidate).unwrap();

        let wrapped = try_wrap_join(&candidate, &ConfigOptions::default())
            .unwrap()
            .expect("join should be chunked");
        assert_eq!(wrapped.schema(), schema);
        let throttle = wrapped.downcast_ref::<ThrottleExec>().unwrap();
        assert!(
            displayable(throttle)
                .one_line()
                .to_string()
                .contains("ThrottleExec: limit=1")
        );
        let union = throttle.input().downcast_ref::<UnionExec>().unwrap();
        assert_eq!(union.inputs().len(), 2);

        let mut leaves: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        let expected = [(0, SEGMENT_SPAN_MS), (SEGMENT_SPAN_MS, FULL_SPAN_MS)];
        for (index, (lo, hi)) in expected.into_iter().enumerate() {
            let window = &union.inputs()[index];
            let coalesced = window.downcast_ref::<CoalescePartitionsExec>().unwrap();
            let join = coalesced.input().downcast_ref::<HashJoinExec>().unwrap();
            assert_eq!(*join.join_type(), JoinType::Inner);
            assert_eq!(*join.partition_mode(), PartitionMode::Partitioned);
            assert_eq!(join.properties().output_partitioning().partition_count(), 2);
            let children = join.children();
            assert_eq!(children.len(), 2);
            for (side, child) in children.into_iter().enumerate() {
                assert!(child.is::<RepartitionExec>());
                let leaf = child.children().into_iter().next().unwrap();
                let merge = leaf.downcast_ref::<MergeScanExec>().unwrap();
                let remote = analyze_remote_side(merge.remote_input())
                    .unwrap()
                    .expect("window remote side stays supported");
                assert_eq!(remote.range, (lo, hi), "window {index} side {side}");
                assert!(!Arc::ptr_eq(leaf, &original_left));
                assert!(!Arc::ptr_eq(leaf, &original_right));
                assert!(leaves.iter().all(|seen| !Arc::ptr_eq(seen, leaf)));
                leaves.push(Arc::clone(leaf));
            }
        }
        assert_eq!(leaves.len(), 4);
    }

    #[test]
    fn single_collect_left_windows_use_partition_local_builds() {
        let provider = test_table_provider();
        let ctx = query_context_with(&[(FLOW_RETURN_REGION_SEQ, "true")]);
        let input = |alias| {
            Arc::new(super::CooperativeExec::new(merge_scan(
                remote_plan(&provider, alias, 0, FULL_SPAN_MS),
                &ctx,
            ))) as Arc<dyn ExecutionPlan>
        };
        let plan = HashJoinExecBuilder::new(input("l"), input("r"), ts_join_on(), JoinType::Inner)
            .with_partition_mode(PartitionMode::CollectLeft)
            .build_exec()
            .unwrap();
        let wrapped = try_wrap_join(&plan, &ConfigOptions::default())
            .unwrap()
            .unwrap();
        let throttle = wrapped.downcast_ref::<ThrottleExec>().unwrap();
        let union = throttle.input().downcast_ref::<UnionExec>().unwrap();
        assert_eq!(union.inputs().len(), 2);
        for window in union.inputs() {
            let coalesce = window.downcast_ref::<CoalescePartitionsExec>().unwrap();
            let join = coalesce.input().downcast_ref::<HashJoinExec>().unwrap();
            assert_eq!(*join.partition_mode(), PartitionMode::Partitioned);
            assert_eq!(join.properties().output_partitioning().partition_count(), 1);
        }
    }

    #[test]
    fn keeps_native_window_plan_across_reset_plan_states() {
        let provider = test_table_provider();
        let query_ctx = QueryContext::arc();
        let candidate = hash_partitioned_template(&provider, &query_ctx, "ts", "ts", 2);
        let wrapped = try_wrap_join(&candidate, &ConfigOptions::default())
            .unwrap()
            .expect("join should be chunked");

        let reset = reset_plan_states(Arc::clone(&wrapped)).unwrap();
        assert_eq!(reset.schema(), wrapped.schema());
        let throttle = reset.downcast_ref::<ThrottleExec>().unwrap();
        assert!(
            displayable(throttle)
                .one_line()
                .to_string()
                .contains("ThrottleExec: limit=1")
        );
        let union = throttle.input().downcast_ref::<UnionExec>().unwrap();
        assert_eq!(union.inputs().len(), 2);
        for window in union.inputs() {
            let coalesced = window.downcast_ref::<CoalescePartitionsExec>().unwrap();
            assert!(coalesced.input().is::<HashJoinExec>());
        }
    }

    #[test]
    fn flow_terminal_reset_requires_fresh_proof_from_every_window_side() {
        use common_recordbatch::adapter::{RecordBatchMetrics, RegionWatermarkEntry};

        use crate::metrics::terminal_recordbatch_metrics_from_plan;

        let provider = test_table_provider();
        let terminal_ctx = query_context_with(&[(FLOW_RETURN_REGION_SEQ, "true")]);
        let candidate = hash_partitioned_template(&provider, &terminal_ctx, "ts", "ts", 2);
        let wrapped = try_wrap_join(&candidate, &ConfigOptions::default())
            .unwrap()
            .expect("terminal watermark query should be chunked");
        let region = RegionId::new(1024, 0);
        let prove = |plan: &Arc<dyn ExecutionPlan>, sides: usize| {
            let mut seen = 0;
            plan.apply(|node| {
                if let Some(scan) = node.downcast_ref::<MergeScanExec>() {
                    if seen < sides {
                        scan.insert_sub_stage_metrics_for_test(
                            region,
                            RecordBatchMetrics {
                                region_watermarks: vec![RegionWatermarkEntry {
                                    region_id: region.as_u64(),
                                    watermark: Some(7),
                                }],
                                ..Default::default()
                            },
                        );
                    }
                    seen += 1;
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            assert_eq!(seen, 4);
        };
        let watermark = |plan: &Arc<dyn ExecutionPlan>| {
            let metrics = terminal_recordbatch_metrics_from_plan(Arc::clone(plan)).unwrap();
            assert_eq!(metrics.region_watermarks.len(), 1);
            metrics.region_watermarks[0].watermark
        };
        prove(&wrapped, 4);
        assert_eq!(watermark(&wrapped), Some(7));
        let reset = reset_plan_states(Arc::clone(&wrapped)).unwrap();
        // The last probe never runs in this execution. Its old proof must not count.
        prove(&reset, 3);
        assert_eq!(watermark(&reset), None);
        assert_eq!(watermark(&wrapped), Some(7));
    }

    #[test]
    fn keeps_original_plan_for_flow_bounds_or_sink_reads() {
        let provider = test_table_provider();
        for extensions in [
            vec![
                (FLOW_INCREMENTAL_MODE, FLOW_INCREMENTAL_MODE_MEMTABLE_ONLY),
                (FLOW_INCREMENTAL_AFTER_SEQS, r#"{"1024":7}"#),
            ],
            vec![
                (FLOW_RETURN_REGION_SEQ, "true"),
                (FLOW_SINK_TABLE_ID, "1024"),
            ],
            vec![
                (FLOW_RETURN_REGION_SEQ, "true"),
                (FLOW_SINK_TABLE_ID, "9999"),
            ],
            vec![(FLOW_RETURN_REGION_SEQ, "not_a_bool")],
        ] {
            let query_ctx = query_context_with(&extensions);
            let candidate = hash_partitioned_template(&provider, &query_ctx, "ts", "ts", 2);
            assert!(
                try_wrap_join(&candidate, &ConfigOptions::default())
                    .unwrap()
                    .is_none(),
                "{extensions:?}"
            );
        }
    }

    #[test]
    fn keeps_original_plan_for_unsupported_join_shapes() {
        let provider = test_table_provider();
        let query_ctx = QueryContext::arc();
        let ts_on = ts_join_on();
        let changed_keys = vec![(
            Arc::new(PhysicalColumn::new("v", 1)) as Arc<dyn PhysicalExpr>,
            Arc::new(PhysicalColumn::new("v", 1)) as Arc<dyn PhysicalExpr>,
        )];
        let left_leaf = merge_scan(remote_plan(&provider, "l", 0, FULL_SPAN_MS), &query_ctx);
        let right_leaf = merge_scan(remote_plan(&provider, "r", 0, FULL_SPAN_MS), &query_ctx);
        let bare_join = HashJoinExecBuilder::new(
            Arc::clone(&left_leaf),
            Arc::clone(&right_leaf),
            ts_on.clone(),
            JoinType::Inner,
        )
        .with_partition_mode(PartitionMode::Partitioned)
        .build_exec()
        .unwrap();
        let wrong_partition_key = hash_partitioned_template(&provider, &query_ctx, "v", "ts", 2);

        let cases: Vec<(&str, Arc<dyn ExecutionPlan>)> = vec![
            (
                "non_inner_join",
                join_template_with_mode(
                    left_leaf,
                    right_leaf,
                    ts_on.clone(),
                    JoinType::Left,
                    PartitionMode::Partitioned,
                ),
            ),
            (
                "non_partitioned_join",
                join_template_with_mode(
                    merge_scan(remote_plan(&provider, "l", 0, FULL_SPAN_MS), &query_ctx),
                    merge_scan(remote_plan(&provider, "r", 0, FULL_SPAN_MS), &query_ctx),
                    ts_on.clone(),
                    JoinType::Inner,
                    PartitionMode::Auto,
                ),
            ),
            (
                "join_not_on_raw_time_index",
                template_with(
                    &provider,
                    &query_ctx,
                    (0, FULL_SPAN_MS),
                    (0, FULL_SPAN_MS),
                    changed_keys,
                    JoinType::Inner,
                ),
            ),
            (
                "side_range_mismatch",
                template_with(
                    &provider,
                    &query_ctx,
                    (0, FULL_SPAN_MS),
                    (0, SEGMENT_SPAN_MS),
                    ts_on.clone(),
                    JoinType::Inner,
                ),
            ),
            (
                "single_window",
                template_with(
                    &provider,
                    &query_ctx,
                    (0, SEGMENT_SPAN_MS),
                    (0, SEGMENT_SPAN_MS),
                    ts_on.clone(),
                    JoinType::Inner,
                ),
            ),
            ("join_without_repartition", bare_join),
            ("wrong_partition_key", wrong_partition_key),
        ];
        for (name, plan) in cases {
            assert!(
                try_wrap_join(&plan, &ConfigOptions::default())
                    .unwrap()
                    .is_none(),
                "{name} must keep the original plan"
            );
        }
    }

    /// Regression: a window whose build side has one key puts rows in only one
    /// hash partition. Inner-join partitions with an empty build side finish
    /// without polling their probe `RepartitionExec` streams, so retaining the
    /// plan must not keep those unpolled probe receive queues reserved across
    /// multiple throttled union windows.
    #[tokio::test]
    async fn sparse_build_releases_unpolled_probe_queues_across_union_windows() {
        const WINDOW_COUNT: i64 = 3;
        const PROBE_KEY_COUNT: i64 = 128;

        let build_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("build_v", DataType::Int64, false),
        ]));
        let probe_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("probe_v", DataType::Int64, false),
        ]));
        let probe_keys: Vec<i64> = (0..PROBE_KEY_COUNT).collect();
        let probe_values: Vec<i64> = probe_keys.iter().map(|key| key * 10 + 1).collect();
        let probe_batch = RecordBatch::try_new(
            Arc::clone(&probe_schema),
            vec![
                Arc::new(Int64Array::from(probe_keys)) as ArrayRef,
                Arc::new(Int64Array::from(probe_values)) as ArrayRef,
            ],
        )
        .unwrap();
        let on = vec![(
            Arc::new(PhysicalColumn::new("k", 0)) as Arc<dyn PhysicalExpr>,
            Arc::new(PhysicalColumn::new("k", 0)) as Arc<dyn PhysicalExpr>,
        )];

        let mut windows: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        for window_key in 0..WINDOW_COUNT {
            let build_batch = RecordBatch::try_new(
                Arc::clone(&build_schema),
                vec![
                    Arc::new(Int64Array::from(vec![window_key])) as ArrayRef,
                    Arc::new(Int64Array::from(vec![100 + window_key])) as ArrayRef,
                ],
            )
            .unwrap();
            let build_plan: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(
                &[vec![build_batch]],
                Arc::clone(&build_schema),
                None,
            )
            .unwrap();
            let probe_plan: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(
                &[vec![probe_batch.clone()]],
                Arc::clone(&probe_schema),
                None,
            )
            .unwrap();
            let build = hash_repartition(build_plan, "k", 4);
            let probe = hash_repartition(probe_plan, "k", 4);
            let join = HashJoinExecBuilder::new(build, probe, on.clone(), JoinType::Inner)
                .with_partition_mode(PartitionMode::Partitioned)
                .build_exec()
                .unwrap();
            assert_eq!(4, join.output_partitioning().partition_count());
            let window_plan: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(join));
            assert_eq!(1, window_plan.output_partitioning().partition_count());
            windows.push(window_plan);
        }

        let union = UnionExec::try_new(windows).unwrap();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(ThrottleExec::new(union, 1));
        let task_ctx = Arc::new(TaskContext::default());
        let batches = collect(Arc::clone(&plan), Arc::clone(&task_ctx))
            .await
            .unwrap();

        // Keep `plan` alive across the assertion: completing every window must
        // release its probe partition queues even while the plan remains
        // reachable.
        assert_eq!(0, task_ctx.memory_pool().reserved());

        let mut rows = Vec::new();
        for batch in batches {
            assert_eq!(4, batch.num_columns());
            let left_keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let build_values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let right_keys = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let probe_values = batch
                .column(3)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                assert_eq!(left_keys.value(row), right_keys.value(row));
                rows.push((
                    left_keys.value(row),
                    build_values.value(row),
                    probe_values.value(row),
                ));
            }
        }
        rows.sort_unstable();
        let expected = (0..WINDOW_COUNT)
            .map(|key| (key, 100 + key, key * 10 + 1))
            .collect::<Vec<_>>();
        assert_eq!(expected, rows);

        drop(plan);
    }

    const GROUP_KEY_HOST_INDEX: usize = 1;

    fn plain_column(name: &str, index: usize) -> Arc<dyn PhysicalExpr> {
        Arc::new(PhysicalColumn::new(name, index))
    }

    fn group_key_table_provider() -> Arc<DfTableProviderAdapter> {
        group_key_table_provider_with(ConcreteDataType::int64_datatype())
    }

    fn group_key_table_provider_with(host_type: ConcreteDataType) -> Arc<DfTableProviderAdapter> {
        let column_schemas = vec![
            ColumnSchema::new(
                "ts",
                ConcreteDataType::timestamp_millisecond_datatype(),
                false,
            )
            .with_time_index(true),
            ColumnSchema::new("host", host_type, false),
            ColumnSchema::new("v", ConcreteDataType::int64_datatype(), true),
        ];
        let schema = SchemaBuilder::try_from_columns(column_schemas)
            .unwrap()
            .build()
            .unwrap();
        let meta = TableMeta {
            schema: Arc::new(schema),
            primary_key_indices: vec![GROUP_KEY_HOST_INDEX],
            value_indices: vec![2],
            engine: MITO2_ENGINE.to_string(),
            next_column_id: 3,
            options: Default::default(),
            created_on: Default::default(),
            updated_on: Default::default(),
            partition_key_indices: vec![],
            column_ids: vec![0, 1, 2],
        };
        let info = TableInfoBuilder::new("t", meta)
            .table_id(1024)
            .table_version(0)
            .catalog_name("greptime")
            .schema_name("public")
            .table_type(TableType::Base)
            .build()
            .unwrap();
        let table: TableRef = Arc::new(Table::new(
            Arc::new(info),
            FilterPushDownType::Inexact,
            Arc::new(PlanningOnlySource),
        ));
        Arc::new(DfTableProviderAdapter::new(table))
    }

    fn group_key_remote_plan(provider: &Arc<DfTableProviderAdapter>, alias: &str) -> LogicalPlan {
        let source = provider_as_source(Arc::clone(provider) as Arc<dyn TableProvider>);
        let ts = Expr::Column(Column::from_name("ts"));
        let filters = vec![
            binary_expr(
                ts.clone(),
                Operator::GtEq,
                Expr::Literal(ScalarValue::TimestampMillisecond(Some(0), None), None),
            ),
            binary_expr(
                ts,
                Operator::Lt,
                Expr::Literal(
                    ScalarValue::TimestampMillisecond(Some(FULL_SPAN_MS), None),
                    None,
                ),
            ),
        ];
        LogicalPlanBuilder::scan_with_filters(alias, source, Some(vec![0, 1, 2]), filters)
            .unwrap()
            .build()
            .unwrap()
    }

    fn group_key_join_on() -> Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)> {
        vec![
            (plain_column("ts", 0), plain_column("ts", 0)),
            (
                plain_column("host", GROUP_KEY_HOST_INDEX),
                plain_column("host", GROUP_KEY_HOST_INDEX),
            ),
        ]
    }

    /// `date_bin(300s, ts)`, a computed key that no bucket can split.
    fn binned_ts(column_index: usize) -> Arc<dyn PhysicalExpr> {
        let stride = ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(
            0,
            0,
            300 * 1_000_000_000,
        )));
        let return_field = Arc::new(ArrowField::new(
            "binned",
            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            false,
        ));
        Arc::new(ScalarFunctionExpr::new(
            "date_bin",
            Arc::new(ScalarUDF::new_from_impl(DateBinFunc::new())),
            vec![
                lit(stride),
                plain_column("ts", column_index),
                lit(ScalarValue::TimestampMillisecond(Some(0), None)),
            ],
            return_field,
            Arc::new(ConfigOptions::default()),
        ))
    }

    fn group_key_plan(
        provider: &Arc<DfTableProviderAdapter>,
        query_ctx: &QueryContextRef,
        on: Vec<(Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>)>,
        join_projection: Option<Vec<usize>>,
        projection: Option<Vec<(Arc<dyn PhysicalExpr>, String)>>,
        group_by: PhysicalGroupBy,
    ) -> Arc<dyn ExecutionPlan> {
        let left_leaf = merge_scan(group_key_remote_plan(provider, "l"), query_ctx);
        let right_leaf = merge_scan(group_key_remote_plan(provider, "r"), query_ctx);
        let left = hash_repartition(left_leaf, "host", 2);
        let right = hash_repartition(right_leaf, "host", 2);
        let join = HashJoinExecBuilder::new(left, right, on, JoinType::Inner)
            .with_partition_mode(PartitionMode::Partitioned)
            .with_projection(join_projection)
            .build_exec()
            .unwrap();
        let aggregate_input: Arc<dyn ExecutionPlan> = match projection {
            Some(exprs) => Arc::new(ProjectionExec::try_new(exprs, join).unwrap()),
            None => join,
        };
        let partial = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Partial,
                group_by,
                vec![],
                vec![],
                Arc::clone(&aggregate_input),
                aggregate_input.schema(),
            )
            .unwrap(),
        );
        let partial_plan: Arc<dyn ExecutionPlan> = Arc::clone(&partial) as Arc<dyn ExecutionPlan>;
        let group_name = partial.schema().field(0).name().clone();
        let repartition: Arc<dyn ExecutionPlan> = Arc::new(
            RepartitionExec::try_new(
                Arc::clone(&partial_plan),
                Partitioning::Hash(vec![plain_column(&group_name, 0)], 2),
            )
            .unwrap(),
        );
        let final_group_by = PhysicalGroupBy::new_single(
            partial
                .group_expr()
                .expr()
                .iter()
                .enumerate()
                .map(|(index, (_expr, alias))| (plain_column(alias, index), alias.clone()))
                .collect::<Vec<_>>(),
        );
        Arc::new(
            AggregateExec::try_new(
                AggregateMode::FinalPartitioned,
                final_group_by,
                vec![],
                vec![],
                Arc::clone(&repartition),
                repartition.schema(),
            )
            .unwrap(),
        ) as Arc<dyn ExecutionPlan>
    }

    fn find_group_key(plan: &Arc<dyn ExecutionPlan>) -> Option<JoinGroupKey> {
        find_join_group_key(plan).unwrap()
    }

    #[test]
    fn finds_the_first_primary_key_both_sides_join_and_group_on() {
        let provider = group_key_table_provider();
        let query_ctx = QueryContext::arc();
        let plan = group_key_plan(
            &provider,
            &query_ctx,
            group_key_join_on(),
            None,
            None,
            PhysicalGroupBy::new_single(vec![(
                plain_column("host", GROUP_KEY_HOST_INDEX),
                "host".to_string(),
            )]),
        );

        let key = find_group_key(&plan).expect("the grouping follows the join key");

        assert_eq!(key.left.output_index, GROUP_KEY_HOST_INDEX);
        assert_eq!(key.left.scan_index, GROUP_KEY_HOST_INDEX);
        assert_eq!(key.left.scan_column(), "host");
        assert_eq!(key.left.data_type, ArrowDataType::Int64);
        assert_eq!(key.left.scan.table_name, TableReference::bare("l"));
        assert_eq!(key.right.output_index, GROUP_KEY_HOST_INDEX);
        assert_eq!(key.right.scan_index, GROUP_KEY_HOST_INDEX);
        assert_eq!(key.right.scan_column(), "host");
        assert_eq!(key.right.scan.table_name, TableReference::bare("r"));
    }

    #[test]
    fn follows_the_key_through_a_renaming_projection() {
        let provider = group_key_table_provider();
        let query_ctx = QueryContext::arc();
        let plan = group_key_plan(
            &provider,
            &query_ctx,
            group_key_join_on(),
            None,
            Some(vec![(
                plain_column("host", GROUP_KEY_HOST_INDEX),
                "host_l".to_string(),
            )]),
            PhysicalGroupBy::new_single(vec![(plain_column("host_l", 0), "host".to_string())]),
        );

        let key = find_group_key(&plan).expect("the renamed column still carries the key");

        assert_eq!(key.left.scan_column(), "host");
        assert_eq!(key.left.scan_index, GROUP_KEY_HOST_INDEX);
        assert_eq!(key.right.scan_column(), "host");
    }

    #[test]
    fn follows_the_key_through_a_reordered_projection() {
        let provider = group_key_table_provider();
        let query_ctx = QueryContext::arc();
        let plan = group_key_plan(
            &provider,
            &query_ctx,
            group_key_join_on(),
            None,
            Some(vec![
                (plain_column("v", 2), "v".to_string()),
                (
                    plain_column("host", GROUP_KEY_HOST_INDEX),
                    "host".to_string(),
                ),
            ]),
            PhysicalGroupBy::new_single(vec![
                (plain_column("host", 1), "host".to_string()),
                (plain_column("v", 0), "v".to_string()),
            ]),
        );

        let key = find_group_key(&plan).expect("the reordered projection still carries the key");

        assert_eq!(key.left.scan_column(), "host");
        assert_eq!(key.left.scan_index, GROUP_KEY_HOST_INDEX);
        assert_eq!(key.right.scan_index, GROUP_KEY_HOST_INDEX);
    }

    #[test]
    fn takes_a_join_projection_key_from_the_side_it_names() {
        let provider = group_key_table_provider();
        let query_ctx = QueryContext::arc();
        let plan = group_key_plan(
            &provider,
            &query_ctx,
            group_key_join_on(),
            Some(vec![4, 1]),
            None,
            PhysicalGroupBy::new_single(vec![(plain_column("host", 0), "host".to_string())]),
        );

        let key = find_group_key(&plan).expect("the right side column is the key");

        assert_eq!(key.left.output_index, GROUP_KEY_HOST_INDEX);
        assert_eq!(key.left.scan.table_name, TableReference::bare("l"));
        assert_eq!(key.right.output_index, GROUP_KEY_HOST_INDEX);
        assert_eq!(key.right.scan.table_name, TableReference::bare("r"));
    }

    #[test]
    fn groups_by_a_computed_key_next_to_the_primary_key() {
        let provider = group_key_table_provider();
        let query_ctx = QueryContext::arc();
        let plan = group_key_plan(
            &provider,
            &query_ctx,
            group_key_join_on(),
            None,
            None,
            PhysicalGroupBy::new_single(vec![
                (binned_ts(0), "binned".to_string()),
                (
                    plain_column("host", GROUP_KEY_HOST_INDEX),
                    "host".to_string(),
                ),
            ]),
        );

        let key = find_group_key(&plan).expect("the binned key does not stop the bucket key");

        assert_eq!(key.left.scan_column(), "host");
        assert_eq!(key.left.scan_index, GROUP_KEY_HOST_INDEX);
        assert_eq!(key.right.scan_index, GROUP_KEY_HOST_INDEX);
    }

    #[test]
    fn rejects_a_grouping_that_only_computes_its_keys() {
        let provider = group_key_table_provider();
        let query_ctx = QueryContext::arc();
        let plan = group_key_plan(
            &provider,
            &query_ctx,
            group_key_join_on(),
            None,
            None,
            PhysicalGroupBy::new_single(vec![(binned_ts(0), "binned".to_string())]),
        );

        assert!(find_group_key(&plan).is_none());
    }

    #[test]
    fn finds_a_utf8_first_primary_key() {
        let provider = group_key_table_provider_with(ConcreteDataType::string_datatype());
        let query_ctx = QueryContext::arc();
        let plan = group_key_plan(
            &provider,
            &query_ctx,
            group_key_join_on(),
            None,
            None,
            PhysicalGroupBy::new_single(vec![(
                plain_column("host", GROUP_KEY_HOST_INDEX),
                "host".to_string(),
            )]),
        );

        let key = find_group_key(&plan).expect("a Utf8 key buckets too");

        assert_eq!(key.left.data_type, ArrowDataType::Utf8);
        assert_eq!(key.left.scan_column(), "host");
        assert_eq!(key.right.data_type, ArrowDataType::Utf8);
        assert_eq!(key.right.scan.table_name, TableReference::bare("r"));
    }

    #[test]
    fn accepts_only_key_types_a_bucket_can_compare() {
        for supported in [
            ArrowDataType::Int8,
            ArrowDataType::Int16,
            ArrowDataType::Int32,
            ArrowDataType::Int64,
            ArrowDataType::UInt8,
            ArrowDataType::UInt16,
            ArrowDataType::UInt32,
            ArrowDataType::UInt64,
            ArrowDataType::Utf8,
        ] {
            assert_eq!(
                key_data_type(&supported),
                Some(supported.clone()),
                "{supported}"
            );
        }
        for refused in [
            ArrowDataType::Float64,
            ArrowDataType::Boolean,
            ArrowDataType::LargeUtf8,
            ArrowDataType::Timestamp(ArrowTimeUnit::Millisecond, None),
        ] {
            assert_eq!(key_data_type(&refused), None, "{refused}");
        }
    }

    #[test]
    fn accepts_only_a_utf8_dictionary_encoded_key() {
        let dictionary = |value: ArrowDataType| {
            ArrowDataType::Dictionary(Box::new(ArrowDataType::UInt32), Box::new(value))
        };

        assert_eq!(
            key_data_type(&dictionary(ArrowDataType::Utf8)),
            Some(ArrowDataType::Utf8)
        );
        for refused in [
            dictionary(ArrowDataType::LargeUtf8),
            dictionary(ArrowDataType::Utf8View),
            dictionary(ArrowDataType::Int64),
            dictionary(ArrowDataType::Boolean),
            dictionary(dictionary(ArrowDataType::Utf8)),
        ] {
            assert_eq!(key_data_type(&refused), None, "{refused}");
        }
    }

    #[test]
    fn follows_the_key_through_a_remote_pre_aggregation() {
        let provider = group_key_table_provider();
        let aggregate = LogicalPlanBuilder::from(group_key_remote_plan(&provider, "l"))
            .aggregate(
                vec![
                    Expr::Column(Column::from_name("host")),
                    Expr::Column(Column::from_name("ts")),
                ],
                vec![sum(Expr::Column(Column::from_name("v")))],
            )
            .unwrap();
        let total = aggregate.schema().field(2).name().clone();
        let remote = aggregate
            .project(vec![
                Expr::Column(Column::from_name("ts")),
                Expr::Column(Column::from_name("host")).alias("host_key"),
                Expr::Column(Column::from_name(total)),
            ])
            .unwrap()
            .build()
            .unwrap();
        let side = analyze_remote_side(&remote)
            .unwrap()
            .expect("a pre-aggregated remote plan stays linear");

        let ts = output_column_scan_column(&remote, 0).expect("ts is read from the scan");
        assert_eq!((ts.index, ts.name.as_str()), (0, "ts"));
        let host = output_column_scan_column(&remote, 1).expect("host is grouped from the scan");
        assert_eq!(
            (host.index, host.name.as_str()),
            (GROUP_KEY_HOST_INDEX, "host")
        );
        assert!(output_column_scan_column(&remote, 2).is_none());

        assert!(first_primary_key_column(&side, 0).is_none());
        let key = first_primary_key_column(&side, 1).expect("the grouped host is the first key");
        assert_eq!(key.scan_index, GROUP_KEY_HOST_INDEX);
        assert_eq!(key.scan_column(), "host");
        assert_eq!(key.output_index, 1);
        assert_eq!(key.data_type, ArrowDataType::Int64);
        assert_eq!(key.scan.table_name, TableReference::bare("l"));
        assert!(first_primary_key_column(&side, 2).is_none());
    }

    #[test]
    fn rejects_a_grouping_keyed_by_a_column_that_is_not_the_primary_key() {
        let provider = group_key_table_provider();
        let query_ctx = QueryContext::arc();
        let plan = group_key_plan(
            &provider,
            &query_ctx,
            group_key_join_on(),
            None,
            None,
            PhysicalGroupBy::new_single(vec![(plain_column("v", 2), "v".to_string())]),
        );

        assert!(find_group_key(&plan).is_none());
    }

    #[test]
    fn rejects_a_grouping_that_leaves_the_primary_key_out() {
        let provider = group_key_table_provider();
        let query_ctx = QueryContext::arc();
        let plan = group_key_plan(
            &provider,
            &query_ctx,
            group_key_join_on(),
            None,
            None,
            PhysicalGroupBy::new_single(vec![(plain_column("ts", 0), "ts".to_string())]),
        );

        assert!(find_group_key(&plan).is_none());
    }

    #[test]
    fn rejects_a_join_that_does_not_match_the_primary_key() {
        let provider = group_key_table_provider();
        let query_ctx = QueryContext::arc();
        let plan = group_key_plan(
            &provider,
            &query_ctx,
            vec![(plain_column("ts", 0), plain_column("ts", 0))],
            None,
            None,
            PhysicalGroupBy::new_single(vec![(
                plain_column("host", GROUP_KEY_HOST_INDEX),
                "host".to_string(),
            )]),
        );

        assert!(find_group_key(&plan).is_none());
    }

    #[test]
    fn rejects_a_partial_grouping_that_uses_grouping_sets() {
        let provider = group_key_table_provider();
        let query_ctx = QueryContext::arc();
        let group_by = PhysicalGroupBy::new(
            vec![
                (
                    plain_column("host", GROUP_KEY_HOST_INDEX),
                    "host".to_string(),
                ),
                (plain_column("v", 2), "v".to_string()),
            ],
            vec![
                (lit(ScalarValue::Int64(None)), "host".to_string()),
                (lit(ScalarValue::Int64(None)), "v".to_string()),
            ],
            vec![vec![false, true], vec![true, false], vec![false, false]],
            true,
        );
        let plan = group_key_plan(
            &provider,
            &query_ctx,
            group_key_join_on(),
            None,
            None,
            group_by,
        );

        assert!(find_group_key(&plan).is_none());
    }

    #[test]
    fn resolves_only_plain_columns_that_name_their_own_index() {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("ts", ArrowDataType::Int64, false),
            ArrowField::new("host", ArrowDataType::Int64, false),
        ]));

        assert_eq!(
            resolve_plain_column(&plain_column("host", 1), &schema),
            Some(1)
        );
        assert_eq!(
            resolve_plain_column(&plain_column("host", 0), &schema),
            None
        );
        assert_eq!(resolve_plain_column(&plain_column("v", 1), &schema), None);
        assert_eq!(
            resolve_plain_column(&plain_column("host", 2), &schema),
            None
        );
        let expression = Arc::new(BinaryExpr::new(
            plain_column("host", 1),
            Operator::Plus,
            lit(ScalarValue::Int64(Some(1))),
        )) as Arc<dyn PhysicalExpr>;
        assert_eq!(resolve_plain_column(&expression, &schema), None);
    }

    #[test]
    fn refuses_only_grouping_expressions_that_vary_between_rows() {
        assert!(physical_expr_is_deterministic(&binned_ts(0)));
        let offset = Arc::new(BinaryExpr::new(
            plain_column("v", 2),
            Operator::Plus,
            lit(ScalarValue::Int64(Some(1))),
        )) as Arc<dyn PhysicalExpr>;
        assert!(physical_expr_is_deterministic(&offset));
        let volatile = Arc::new(ScalarFunctionExpr::new(
            "random",
            random(),
            vec![],
            Arc::new(ArrowField::new("random", ArrowDataType::Float64, false)),
            Arc::new(ConfigOptions::default()),
        )) as Arc<dyn PhysicalExpr>;
        assert!(!physical_expr_is_deterministic(&volatile));
    }

    #[test]
    fn refuses_group_bys_that_use_grouping_sets() {
        let exprs = vec![(
            plain_column("host", GROUP_KEY_HOST_INDEX),
            "host".to_string(),
        )];

        assert!(!has_grouping_set(&PhysicalGroupBy::new_single(
            exprs.clone()
        )));
        assert!(has_grouping_set(&PhysicalGroupBy::new(
            exprs.clone(),
            vec![(lit(ScalarValue::Int64(None)), "host".to_string())],
            vec![vec![false]],
            true,
        )));
        assert!(has_grouping_set(&PhysicalGroupBy::new(
            exprs.clone(),
            vec![],
            vec![vec![false], vec![false]],
            false,
        )));
        assert!(has_grouping_set(&PhysicalGroupBy::new(
            exprs,
            vec![(lit(ScalarValue::Int64(None)), "host".to_string())],
            vec![vec![false]],
            false,
        )));
    }
}
