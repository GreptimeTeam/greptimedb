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
//! The rule matches one `HashJoinExec` whose two children are `RepartitionExec`
//! stages over `MergeScanExec` leaves. Both remote inputs must be linear plans
//! with one time-indexed `TableScan`, join on the raw time index, and declare
//! the same explicit half-open time range. A segment replaces only each
//! `MergeScanExec` remote input: an ordinary logical filter `[lo, hi)` is
//! added on the original `TableScan` and the existing `PushDownFilter` pass
//! runs on that leaf. The join and repartition template is rebuilt for each
//! segment with fresh dynamic-filter state.
//!
//! Execution is sequential per segment. The FE side is enabled only by
//! `GREPTIME_LAB_STATIC_FE` and assumes the scanned data is static for the
//! duration of the query. Flow queries stay on the original plan; any existing
//! sequence/snapshot bound is passed through unchanged. Any unsupported shape
//! keeps the original plan.

use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef};
use common_catalog::consts::{MITO_ENGINE, MITO2_ENGINE};
use common_telemetry::info;
use common_time::timestamp::TimeUnit;
use datafusion::catalog::Session;
use datafusion::datasource::DefaultTableSource;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column as PhysicalColumn;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::sanity_checker::SanityCheckPlan;
use datafusion::physical_plan::joins::{HashJoinExec, HashJoinExecBuilder, PartitionMode};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream,
    execute_stream,
};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, DataFusionError, Result as DfResult, internal_err};
use datafusion_expr::{Expr, JoinType, LogicalPlan, TableScan, Volatility};
use futures::StreamExt;
use store_api::storage::ScanReadPolicy;
use table::table::adapter::DfTableProviderAdapter;

use crate::dist_plan::MergeScanExec;
use crate::options::{FlowQueryExtensions, scan_read_policy};

/// Fixed FE join window. The DN chunker independently splits the received
/// range into fixed one-hour segments.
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

pub(super) async fn try_wrap_join(
    physical_plan: &Arc<dyn ExecutionPlan>,
    session: &dyn Session,
) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    if !super::lab_static_fe_enabled() {
        return Ok(None);
    }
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

    if left_merge_ref.children().len() != 0
        || right_merge_ref.children().len() != 0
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
    match FlowQueryExtensions::parse_flow_extensions(&query_ctx.extensions()) {
        Ok(None) => {}
        Ok(Some(_)) | Err(_) => reject!("flow_query_extensions"),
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

    let mut segment_inputs = Vec::with_capacity(segments.len());
    for &(lo, hi) in &segments {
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
        segment_inputs.push(JoinSegment {
            lo,
            hi,
            left_plan,
            right_plan,
        });
    }

    let schema = candidate.schema();
    let candidate_properties = candidate.properties();
    let properties = Arc::new(
        PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            candidate.pipeline_behavior(),
            candidate.boundedness(),
        )
        .with_scheduling_type(candidate_properties.scheduling_type)
        .with_evaluation_type(candidate_properties.evaluation_type),
    );
    let wrapper: Arc<dyn ExecutionPlan> = Arc::new(TimeRangeJoinChunkExec {
        template: Arc::clone(&candidate),
        left_leaf: Arc::clone(&left_merge),
        right_leaf: Arc::clone(&right_merge),
        segments: segment_inputs,
        schema,
        properties,
        metrics: ExecutionPlanMetricsSet::new(),
    });
    for segment in 0..segments.len() {
        validate_segment_plan(&wrapper, segment)?;
    }

    let candidate_ptr = candidate.clone();
    let wrapped = wrapper;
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
    match SanityCheckPlan::new().optimize(transformed.clone(), session.config_options()) {
        Ok(checked) => Ok(Some(checked)),
        Err(_) => reject!("sanity_check_plan"),
    }
}

struct RemoteSide {
    remote_plan: LogicalPlan,
    ts_name: String,
    ts_unit: TimeUnit,
    ts_data_type: DataType,
    ts_index: usize,
    scan: TableScan,
    range: (i64, i64),
}

fn find_join_candidate(plan: &Arc<dyn ExecutionPlan>) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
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
    if *join.partition_mode() != PartitionMode::Partitioned {
        reject!("join_not_partitioned");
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
        if !child.is::<RepartitionExec>() {
            reject!("join_child_not_repartition");
        }
        let repartition_children = child.children();
        if repartition_children.len() != 1 {
            reject!("join_repartition_children");
        }
        if !repartition_children[0].is::<MergeScanExec>() {
            reject!("join_child_not_merge_scan");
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

fn output_column_is_raw_ts(
    plan: &LogicalPlan,
    mut index: usize,
    ts_name: &str,
    ts_index: usize,
) -> bool {
    let mut current = plan;
    loop {
        match current {
            LogicalPlan::TableScan(scan) => {
                return index == ts_index
                    && scan.projected_schema.as_arrow().field(index).name() == ts_name;
            }
            LogicalPlan::Filter(filter) => current = filter.input.as_ref(),
            LogicalPlan::SubqueryAlias(alias) => current = alias.input.as_ref(),
            LogicalPlan::Projection(projection) => {
                let Some(expr) = projection.expr.get(index) else {
                    return false;
                };
                let Some(column) = raw_column(expr) else {
                    return false;
                };
                let Some(input_index) = resolve_column(projection.input.schema(), column) else {
                    return false;
                };
                index = input_index;
                current = projection.input.as_ref();
            }
            LogicalPlan::Aggregate(aggregate) => {
                let Some(expr) = aggregate.group_expr.get(index) else {
                    return false;
                };
                let Some(column) = raw_column(expr) else {
                    return false;
                };
                let Some(input_index) = resolve_column(aggregate.input.schema(), column) else {
                    return false;
                };
                index = input_index;
                current = aggregate.input.as_ref();
            }
            _ => return false,
        }
    }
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

#[derive(Clone)]
struct JoinSegment {
    lo: i64,
    hi: i64,
    left_plan: LogicalPlan,
    right_plan: LogicalPlan,
}

struct TimeRangeJoinChunkExec {
    template: Arc<dyn ExecutionPlan>,
    left_leaf: Arc<dyn ExecutionPlan>,
    right_leaf: Arc<dyn ExecutionPlan>,
    segments: Vec<JoinSegment>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for TimeRangeJoinChunkExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimeRangeJoinChunkExec")
            .field("segments", &self.segments.len())
            .finish()
    }
}

impl DisplayAs for TimeRangeJoinChunkExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "TimeRangeChunkExec: join_segments={}, spans=[{}]",
            self.segments.len(),
            self.segments
                .iter()
                .map(|segment| format!("[{}, {})", segment.lo, segment.hi))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

fn validate_segment_plan(exec: &Arc<dyn ExecutionPlan>, segment: usize) -> DfResult<()> {
    let wrapper = exec
        .downcast_ref::<TimeRangeJoinChunkExec>()
        .ok_or_else(|| DataFusionError::Internal("expected join chunk wrapper".to_string()))?;
    let (plan, _) = instantiate_join_template(
        &wrapper.template,
        &wrapper.left_leaf,
        &wrapper.right_leaf,
        &wrapper.segments[segment],
    )?;
    if plan.schema() != wrapper.schema
        || plan.output_partitioning() != wrapper.template.output_partitioning()
        || plan.output_ordering() != wrapper.template.output_ordering()
        || plan.pipeline_behavior() != wrapper.template.pipeline_behavior()
        || plan.boundedness() != wrapper.template.boundedness()
    {
        super::log_reject("fe", "segment_plan_properties", line!());
        return internal_err!("TimeRangeChunkExec segment plan changed join properties");
    }
    Ok(())
}

fn instantiate_join_template(
    template: &Arc<dyn ExecutionPlan>,
    left_leaf: &Arc<dyn ExecutionPlan>,
    right_leaf: &Arc<dyn ExecutionPlan>,
    segment: &JoinSegment,
) -> DfResult<(
    Arc<dyn ExecutionPlan>,
    Vec<(Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>)>,
)> {
    let mut leaves = Vec::with_capacity(2);
    let plan = instantiate_node(template, left_leaf, right_leaf, segment, &mut leaves)?;
    Ok((plan, leaves))
}

fn instantiate_node(
    node: &Arc<dyn ExecutionPlan>,
    left_leaf: &Arc<dyn ExecutionPlan>,
    right_leaf: &Arc<dyn ExecutionPlan>,
    segment: &JoinSegment,
    leaves: &mut Vec<(Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>)>,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    if Arc::ptr_eq(node, left_leaf) || Arc::ptr_eq(node, right_leaf) {
        let merge = node.downcast_ref::<MergeScanExec>().ok_or_else(|| {
            DataFusionError::Internal("join leaf is not a merge scan".to_string())
        })?;
        let plan = if Arc::ptr_eq(node, left_leaf) {
            &segment.left_plan
        } else {
            &segment.right_plan
        };
        let rebuilt = Arc::new(merge.with_remote_input(plan.clone())?) as Arc<dyn ExecutionPlan>;
        leaves.push((Arc::clone(node), Arc::clone(&rebuilt)));
        return Ok(rebuilt);
    }
    if let Some(join) = node.downcast_ref::<HashJoinExec>() {
        let children = node.children();
        if children.len() != 2 {
            return internal_err!("TimeRangeChunkExec join template expects two children");
        }
        let mut rebuilt_children = Vec::with_capacity(2);
        for child in children {
            rebuilt_children.push(instantiate_node(
                child, left_leaf, right_leaf, segment, leaves,
            )?);
        }
        let rebuilt = HashJoinExecBuilder::new(
            rebuilt_children[0].clone(),
            rebuilt_children[1].clone(),
            join.on().to_vec(),
            *join.join_type(),
        )
        .with_projection_ref(join.projection.clone())
        .with_partition_mode(*join.partition_mode())
        .with_null_equality(join.null_equality())
        .with_null_aware(join.null_aware)
        .with_fetch(node.fetch())
        .build_exec()?;
        if rebuilt.schema() != node.schema()
            || rebuilt.output_partitioning() != node.output_partitioning()
            || rebuilt.output_ordering() != node.output_ordering()
            || rebuilt.pipeline_behavior() != node.pipeline_behavior()
            || rebuilt.boundedness() != node.boundedness()
        {
            return internal_err!("TimeRangeChunkExec rebuilt join properties changed");
        }
        return Ok(rebuilt);
    }
    let children = node.children();
    if children.is_empty() {
        return internal_err!(
            "TimeRangeChunkExec join template node {} has no children",
            node.name()
        );
    }
    let mut rebuilt_children = Vec::with_capacity(children.len());
    for child in children {
        rebuilt_children.push(instantiate_node(
            child, left_leaf, right_leaf, segment, leaves,
        )?);
    }
    let rebuilt = node.clone().replace_children(
        rebuilt_children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    if rebuilt.schema() != node.schema()
        || rebuilt.output_partitioning() != node.output_partitioning()
        || rebuilt.output_ordering() != node.output_ordering()
        || rebuilt.pipeline_behavior() != node.pipeline_behavior()
        || rebuilt.boundedness() != node.boundedness()
    {
        return internal_err!("TimeRangeChunkExec rebuilt template node properties changed");
    }
    Ok(rebuilt)
}

impl ExecutionPlan for TimeRangeJoinChunkExec {
    fn name(&self) -> &str {
        "TimeRangeChunkExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.template]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 || !Arc::ptr_eq(&children[0], &self.template) {
            return internal_err!("TimeRangeChunkExec cannot replace its join template");
        }
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(TimeRangeJoinChunkExec {
            template: Arc::clone(&self.template),
            left_leaf: Arc::clone(&self.left_leaf),
            right_leaf: Arc::clone(&self.right_leaf),
            segments: self.segments.clone(),
            schema: self.schema.clone(),
            properties: Arc::clone(&self.properties),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("TimeRangeChunkExec only has one output partition");
        }
        let template = Arc::clone(&self.template);
        let left_leaf = Arc::clone(&self.left_leaf);
        let right_leaf = Arc::clone(&self.right_leaf);
        let segments = self.segments.clone();
        let segment_count = segments.len();
        let elapsed_compute = MetricBuilder::new(&self.metrics).elapsed_compute(0);
        let segments_total = MetricBuilder::new(&self.metrics).global_counter("chunk_segments");
        let segments_released =
            MetricBuilder::new(&self.metrics).global_counter("chunk_segments_released");
        let output_rows_total =
            MetricBuilder::new(&self.metrics).global_counter("chunk_output_rows");
        let schema = self.schema.clone();

        let stream = async_stream::try_stream! {
            for (segment, segment_spec) in segments.into_iter().enumerate() {
                let memory_pool_before = context.memory_pool().reserved();
                segments_total.add(1);
                info!(
                    "TimeRangeChunkExec join segment {}/{} span=[{}, {}) start memory_pool_reserved={}",
                    segment + 1,
                    segment_count,
                    segment_spec.lo,
                    segment_spec.hi,
                    memory_pool_before
                );

                let segment_output_rows = {
                    let (segment_plan, leaves) = instantiate_join_template(
                        &template,
                        &left_leaf,
                        &right_leaf,
                        &segment_spec,
                    )?;
                    let mut stream = execute_stream(segment_plan.clone(), context.clone())?;
                    let mut rows_total = 0usize;
                    while let Some(batch) = stream.next().await {
                        let batch = batch?;
                        let rows = batch.num_rows();
                        rows_total += rows;
                        output_rows_total.add(rows);
                        yield batch;
                    }
                    drop(stream);
                    for (template_leaf, segment_leaf) in &leaves {
                        if let (Some(template_scan), Some(segment_scan)) = (
                            template_leaf.downcast_ref::<MergeScanExec>(),
                            segment_leaf.downcast_ref::<MergeScanExec>(),
                        ) {
                            template_scan.absorb_sub_stage_metrics(segment_scan);
                        }
                    }
                    drop(leaves);
                    drop(segment_plan);
                    rows_total
                };
                let memory_pool_after = context.memory_pool().reserved();
                segments_released.add(1);
                info!(
                    "TimeRangeChunkExec join segment {}/{} span=[{}, {}) released streams_dropped=1 memory_pool_reserved={} output_rows={} elapsed_compute={}",
                    segment + 1,
                    segment_count,
                    segment_spec.lo,
                    segment_spec.hi,
                    memory_pool_after,
                    segment_output_rows,
                    elapsed_compute.value()
                );
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}
