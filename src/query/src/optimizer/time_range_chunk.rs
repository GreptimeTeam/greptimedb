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

//! Experimental time-range chunking over a single region scan.
//!
//! The query planner hook matches a complete `FinalPartitioned -> Repartition
//! -> Partial -> RegionScanExec` aggregate subtree with a raw time-index group
//! key, keeps the original logical `TableScan` (projection and filters
//! included), and plans one logical leaf per one-hour segment by appending an
//! ordinary logical filter `[lo, hi)` and running the existing DataFusion
//! `PushDownFilter` and physical planner on that leaf only.
//!
//! Before returning a rewritten plan, every segment leaf's scan request and
//! schema/distribution/order properties are checked against the original scan,
//! and the original and derived scanners must report equal
//! [`TimeRangeRows`] fingerprints for the same half-open segment. Any
//! `Unknown`, mismatch, or unsupported shape keeps the original plan. The
//! rewritten [`TimeRangeChunkExec`] runs the original aggregate template one
//! segment at a time, rebuilding the aggregate/repartition nodes per segment,
//! releasing the segment streams before the next segment, and logging the
//! segment scan output rows.
//!
//! The DN rule is enabled by `GREPTIME_EXPERIMENTAL_TIME_RANGE_CHUNK`; the FE
//! join rule in [`join`] is enabled independently by `GREPTIME_LAB_STATIC_FE`.
//! Both default off.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use arrow::datatypes::{DataType, SchemaRef};
use common_telemetry::info;
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use datafusion::catalog::Session;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::{Column as PhysicalColumn, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::sanity_checker::SanityCheckPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::metrics::{
    ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, Time,
};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    InputOrderMode, Partitioning, PlanProperties, ReplaceChildrenOptions,
    SendableRecordBatchStream, execute_stream,
};
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result as DfResult, ScalarValue, internal_err};
use datafusion_expr::{Expr, Filter, LogicalPlan, Operator, TableScan, Volatility, binary_expr};
use datafusion_optimizer::optimizer::{Optimizer, OptimizerContext};
use datafusion_optimizer::push_down_filter::PushDownFilter;
use futures::StreamExt;
use store_api::region_engine::TimeRangeRows;
use store_api::storage::{ScanReadPolicy, ScanRequest};
use table::table::scan::RegionScanExec;

pub(crate) const TIME_RANGE_CHUNK_ENV: &str = "GREPTIME_EXPERIMENTAL_TIME_RANGE_CHUNK";
pub(crate) const LAB_STATIC_FE_ENV: &str = "GREPTIME_LAB_STATIC_FE";

mod join;

/// Upper bound on pre-planned segment leaves to keep huge ranges from exhausting memory.
const MAX_SEGMENTS: usize = 256;

fn log_reject(site: &str, step: &str, line: u32) {
    info!(
        "TimeRangeChunkExec reject site={} step={} line={}",
        site, step, line
    );
}

fn reject_none<T>(site: &str, step: &str, line: u32) -> DfResult<Option<T>> {
    log_reject(site, step, line);
    Ok(None)
}

macro_rules! reject {
    ($step:expr) => {
        return reject_none("dn", $step, line!())
    };
}

macro_rules! reject_false {
    ($step:expr) => {{
        log_reject("dn", $step, line!());
        return false;
    }};
}

fn env_enabled(name: &str) -> bool {
    std::env::var(name)
        .is_ok_and(|value| value.eq_ignore_ascii_case("1") || value.eq_ignore_ascii_case("true"))
}

pub(crate) fn time_range_chunk_enabled() -> bool {
    env_enabled(TIME_RANGE_CHUNK_ENV)
}

pub(crate) fn lab_static_fe_enabled() -> bool {
    env_enabled(LAB_STATIC_FE_ENV)
}

/// Wraps `physical_plan` when the experimental time-range chunk shape and scan
/// safety checks succeed; otherwise returns the original plan unchanged.
pub(crate) async fn maybe_wrap_physical_plan(
    logical_plan: &LogicalPlan,
    physical_plan: Arc<dyn ExecutionPlan>,
    session: &dyn Session,
    planner: &DefaultPhysicalPlanner,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    if time_range_chunk_enabled() {
        match try_wrap(logical_plan, &physical_plan, session, planner).await {
            Ok(Some(wrapped)) => return Ok(wrapped),
            Ok(None) => {}
            Err(_) => log_reject("dn", "try_wrap_error", line!()),
        }
    }
    if lab_static_fe_enabled() {
        match join::try_wrap_join(&physical_plan, session).await {
            Ok(Some(wrapped)) => return Ok(wrapped),
            Ok(None) => {}
            Err(_) => log_reject("fe", "try_wrap_join_error", line!()),
        }
    }
    Ok(physical_plan)
}

async fn try_wrap(
    logical_plan: &LogicalPlan,
    physical_plan: &Arc<dyn ExecutionPlan>,
    session: &dyn Session,
    planner: &DefaultPhysicalPlanner,
) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(table_scan) = unique_logical_table_scan(logical_plan)? else {
        return Ok(None);
    };
    let Some(candidate) = find_chunk_candidate(physical_plan)? else {
        return Ok(None);
    };
    let Some(final_agg) = candidate.downcast_ref::<AggregateExec>() else {
        reject!("candidate_not_aggregate");
    };
    let children = candidate.children();
    let repartition = Arc::clone(children[0]);
    let repartition_children = repartition.children();
    let partial_plan = Arc::clone(repartition_children[0]);
    let Some(partial_agg) = partial_plan.downcast_ref::<AggregateExec>() else {
        reject!("partial_not_aggregate");
    };
    let Some(original_scan_leaf) = chunk_scan_leaf(partial_agg.input()) else {
        reject!("chunk_scan_leaf");
    };
    let Some(scan_ref) = original_scan_leaf.downcast_ref::<RegionScanExec>() else {
        reject!("scan_not_region_scan");
    };

    if !scan_request_eligible(scan_ref) {
        return Ok(None);
    }
    if scan_ref.scanner_type() != "SeqScan" {
        reject!("scanner_type");
    }
    if has_non_immutable_agg(final_agg) || has_non_immutable_agg(partial_agg) {
        reject!("non_immutable_agg");
    }
    if *final_agg.input_order_mode() != InputOrderMode::Linear
        || *partial_agg.input_order_mode() != InputOrderMode::Linear
        || final_agg.limit_options().is_some()
        || partial_agg.limit_options().is_some()
    {
        reject!("aggregate_order_or_limit");
    }

    let metadata = scan_ref.scanner_metadata();
    let ts_column = metadata.time_index_column();
    let ts_name = ts_column.column_schema.name.clone();
    let Some(ts_unit) = ts_column
        .column_schema
        .data_type
        .as_timestamp()
        .map(|timestamp| timestamp.unit())
    else {
        reject!("ts_unit");
    };
    let scan_schema = scan_ref.schema();
    let Ok(ts_index) = scan_schema.index_of(&ts_name) else {
        reject!("ts_index");
    };
    let ts_data_type = scan_schema.field(ts_index).data_type().clone();
    if !matches!(ts_data_type, DataType::Timestamp(_, _)) {
        reject!("ts_data_type");
    }
    let partial_has_ts = partial_agg.group_expr().expr().iter().any(|(expr, _)| {
        expr.downcast_ref::<PhysicalColumn>()
            .is_some_and(|column| column.index() == ts_index)
    });
    let final_has_ts = final_agg.group_expr().expr().iter().any(|(expr, _)| {
        expr.downcast_ref::<PhysicalColumn>()
            .is_some_and(|column| column.name() == ts_name)
    });
    if !partial_has_ts || !final_has_ts {
        reject!("agg_missing_ts");
    }

    let Ok(logical_ts_index) = table_scan.projected_schema.as_arrow().index_of(&ts_name) else {
        reject!("logical_ts_index");
    };
    if logical_ts_index != ts_index {
        reject!("logical_ts_index_mismatch");
    }
    if !logical_schema_matches_scan(&table_scan.projected_schema, &scan_schema) {
        reject!("logical_schema_mismatch");
    }

    let original_request = scan_ref.request().clone();
    let Some((start, end, _)) = crate::optimizer::slice_agg_cache::slicing_range(
        &original_request.filters,
        &ts_name,
        ts_unit,
    ) else {
        reject!("original_slicing_range");
    };
    let Some(segments) = hour_segments(start, end, ts_unit) else {
        reject!("hour_segments");
    };
    if segments.len() < 2 {
        reject!("segments_too_few");
    }

    let bounds: Vec<(Timestamp, Timestamp)> = segments
        .iter()
        .map(|&(lo, hi)| (Timestamp::new(lo, ts_unit), Timestamp::new(hi, ts_unit)))
        .collect();
    let original_fingerprints = scan_ref.time_range_fingerprints(&bounds);
    if original_fingerprints.len() != segments.len()
        || original_fingerprints
            .iter()
            .any(|rows| matches!(rows, TimeRangeRows::Unknown))
    {
        reject!("original_fingerprints_unknown");
    }

    let mut chunk_segments = Vec::with_capacity(segments.len());
    for (index, (lo, hi)) in segments.into_iter().enumerate() {
        let Ok(leaf_logical) =
            segment_logical_plan(&table_scan, ts_unit, &ts_data_type, ts_index, lo, hi)
        else {
            reject!("segment_logical_plan");
        };
        let Ok(optimized_leaf) = optimize_segment_leaf(leaf_logical) else {
            reject!("optimize_segment_leaf");
        };
        let Ok(leaf_plan) = planner.create_physical_plan(&optimized_leaf, session).await else {
            reject!("create_physical_plan");
        };
        if !validate_segment_leaf(
            &leaf_plan,
            &original_scan_leaf,
            &original_request,
            &ts_name,
            ts_unit,
            (lo, hi),
            &bounds[index],
            &original_fingerprints[index],
        ) {
            return Ok(None);
        }
        chunk_segments.push((lo, hi, leaf_plan));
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
    let wrapped: Arc<dyn ExecutionPlan> = Arc::new(TimeRangeChunkExec {
        template: candidate.clone(),
        segments: chunk_segments,
        schema,
        properties,
        metrics: ExecutionPlanMetricsSet::new(),
    });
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
    match SanityCheckPlan::new().optimize(transformed.clone(), session.config_options()) {
        Ok(checked) => Ok(Some(checked)),
        Err(_) => reject!("sanity_check_plan"),
    }
}

fn unique_logical_table_scan(plan: &LogicalPlan) -> DfResult<Option<TableScan>> {
    let mut scan = None;
    let mut invalid_step = "unique_scan_shape";
    plan.apply(|node| {
        if node.inputs().len() > 1 {
            invalid_step = "unique_scan_multi_input";
            return Ok(TreeNodeRecursion::Stop);
        }
        if let LogicalPlan::TableScan(table_scan) = node {
            if scan.is_some() {
                invalid_step = "unique_scan_multiple";
                return Ok(TreeNodeRecursion::Stop);
            }
            scan = Some(table_scan.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let Some(scan) = scan else {
        reject!(invalid_step);
    };
    if invalid_step != "unique_scan_shape" {
        reject!(invalid_step);
    }
    Ok(Some(scan))
}

fn find_chunk_candidate(plan: &Arc<dyn ExecutionPlan>) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    let mut candidate = None;
    let mut invalid_step = "chunk_candidate_shape";
    let mut scan_count = 0usize;
    plan.apply(|node| {
        if node.children().len() > 1 {
            invalid_step = "chunk_candidate_branch";
            return Ok(TreeNodeRecursion::Stop);
        }
        if node.is::<RegionScanExec>() {
            scan_count += 1;
            if scan_count > 1 {
                invalid_step = "chunk_candidate_scan_count";
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        if is_candidate_shape(node) {
            if candidate.is_some() {
                invalid_step = "chunk_candidate_multiple";
                return Ok(TreeNodeRecursion::Stop);
            }
            candidate = Some(Arc::clone(node));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if invalid_step != "chunk_candidate_shape" {
        reject!(invalid_step);
    }
    if scan_count != 1 {
        reject!("chunk_candidate_scan_count");
    }
    let Some(candidate) = candidate else {
        reject!("chunk_candidate_missing");
    };
    Ok(Some(candidate))
}

fn is_candidate_shape(node: &Arc<dyn ExecutionPlan>) -> bool {
    let Some(final_agg) = node.downcast_ref::<AggregateExec>() else {
        return false;
    };
    if *final_agg.mode() != AggregateMode::FinalPartitioned
        || final_agg.group_expr().has_grouping_set()
    {
        return false;
    }
    let children = node.children();
    if children.len() != 1 || !children[0].is::<RepartitionExec>() {
        return false;
    }
    let repartition_children = children[0].children();
    if repartition_children.len() != 1 {
        return false;
    }
    let Some(partial_agg) = repartition_children[0].downcast_ref::<AggregateExec>() else {
        return false;
    };
    *partial_agg.mode() == AggregateMode::Partial
        && !partial_agg.group_expr().has_grouping_set()
        && chunk_scan_leaf(partial_agg.input()).is_some()
}

/// Returns the region scan below a chain of residual filters that can be kept
/// unchanged while the scan is replaced by one segment leaf.
fn chunk_scan_leaf(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if plan.is::<RegionScanExec>() {
        return Some(Arc::clone(plan));
    }
    let filter = plan.downcast_ref::<FilterExec>()?;
    if filter.fetch().is_some() || filter.projection().is_some() {
        return None;
    }
    let immutable = !filter
        .predicate()
        .exists(|expr| {
            Ok(expr.is::<DynamicFilterPhysicalExpr>()
                || expr
                    .downcast_ref::<ScalarFunctionExpr>()
                    .is_some_and(|func| func.fun().signature().volatility != Volatility::Immutable))
        })
        .unwrap_or(true);
    if !immutable {
        return None;
    }
    chunk_scan_leaf(filter.input())
}

fn scan_request_eligible(scan: &RegionScanExec) -> bool {
    if scan.has_pushed_dyn_filters() {
        reject_false!("scan_dyn_filter");
    }
    if scan.reads_metric_region() {
        reject_false!("scan_metric_region");
    }
    let request = scan.request();
    if request.limit.is_some() {
        reject_false!("scan_limit");
    }
    if request.series_row_selector.is_some() {
        reject_false!("scan_row_selector");
    }
    if request.metadata_aggr_hint.is_some() {
        reject_false!("scan_metadata_aggr_hint");
    }
    if request.read_policy != ScanReadPolicy::Default {
        reject_false!("scan_read_policy");
    }
    if request.filters.iter().any(|filter| filter.is_volatile()) {
        reject_false!("scan_volatile_filter");
    }
    true
}

fn has_non_immutable_agg(agg: &AggregateExec) -> bool {
    if agg
        .aggr_expr()
        .iter()
        .any(|aggr| aggr.fun().signature().volatility != Volatility::Immutable)
    {
        return true;
    }
    let mut exprs: Vec<Arc<dyn PhysicalExpr>> = agg
        .group_expr()
        .expr()
        .iter()
        .map(|(expr, _)| expr.clone())
        .collect();
    for aggr in agg.aggr_expr() {
        exprs.extend(aggr.expressions());
        exprs.extend(aggr.order_bys().iter().map(|sort| sort.expr.clone()));
    }
    exprs.extend(agg.filter_expr().iter().flatten().cloned());
    exprs.iter().any(|expr| {
        expr.exists(|expr| {
            Ok(expr.is::<DynamicFilterPhysicalExpr>()
                || expr
                    .downcast_ref::<ScalarFunctionExpr>()
                    .is_some_and(|func| func.fun().signature().volatility != Volatility::Immutable))
        })
        .unwrap_or(true)
    })
}

fn logical_schema_matches_scan(
    logical_schema: &datafusion_common::DFSchema,
    scan_schema: &SchemaRef,
) -> bool {
    let logical_fields = logical_schema.as_arrow().fields();
    let scan_fields = scan_schema.fields();
    logical_fields.len() == scan_fields.len()
        && logical_fields
            .iter()
            .zip(scan_fields.iter())
            .all(|(logical, scan)| {
                logical.name() == scan.name() && logical.data_type() == scan.data_type()
            })
}

fn segment_logical_plan(
    scan: &TableScan,
    ts_unit: TimeUnit,
    ts_data_type: &DataType,
    ts_index: usize,
    lo: i64,
    hi: i64,
) -> DfResult<LogicalPlan> {
    let (qualifier, field) = scan.projected_schema.qualified_field(ts_index);
    let column = Expr::Column(match qualifier {
        Some(qualifier) => Column::new(Some(qualifier.clone()), field.name().as_str()),
        None => Column::new_unqualified(field.name().as_str()),
    });
    let lower = timestamp_literal_expr(lo, ts_unit, ts_data_type);
    let upper = timestamp_literal_expr(hi, ts_unit, ts_data_type);
    let predicate = binary_expr(
        binary_expr(column.clone(), Operator::GtEq, lower),
        Operator::And,
        binary_expr(column, Operator::Lt, upper),
    );
    let filter = Filter::try_new(predicate, Arc::new(LogicalPlan::TableScan(scan.clone())))?;
    Ok(LogicalPlan::Filter(filter))
}

fn optimize_segment_leaf(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    Optimizer::with_rules(vec![Arc::new(PushDownFilter::new())]).optimize(
        plan,
        &OptimizerContext::new(),
        |_, _| {},
    )
}

fn timestamp_literal_expr(value: i64, unit: TimeUnit, data_type: &DataType) -> Expr {
    let tz = match data_type {
        DataType::Timestamp(_, tz) => tz.clone(),
        _ => None,
    };
    let value = Some(value);
    let scalar = match unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(value, tz),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(value, tz),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(value, tz),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(value, tz),
    };
    Expr::Literal(scalar, None)
}

fn same_partitioning(left: &Partitioning, right: &Partitioning) -> bool {
    match (left, right) {
        (Partitioning::UnknownPartitioning(a), Partitioning::UnknownPartitioning(b)) => a == b,
        _ => left == right,
    }
}

fn leaf_scan(leaf: &Arc<dyn ExecutionPlan>) -> Option<&RegionScanExec> {
    if let Some(scan) = leaf.downcast_ref::<RegionScanExec>() {
        return Some(scan);
    }
    leaf.downcast_ref::<CooperativeExec>()?
        .input()
        .downcast_ref::<RegionScanExec>()
}

fn validate_segment_leaf(
    leaf: &Arc<dyn ExecutionPlan>,
    original_scan_leaf: &Arc<dyn ExecutionPlan>,
    original_request: &ScanRequest,
    ts_name: &str,
    ts_unit: TimeUnit,
    expected: (i64, i64),
    bound: &(Timestamp, Timestamp),
    original_fingerprint: &TimeRangeRows,
) -> bool {
    let Some(scan) = leaf_scan(leaf) else {
        reject_false!("leaf_scan_missing");
    };
    if leaf.schema() != original_scan_leaf.schema() {
        reject_false!("leaf_schema");
    }
    if !same_partitioning(
        leaf.output_partitioning(),
        original_scan_leaf.output_partitioning(),
    ) {
        reject_false!("leaf_partitioning");
    }
    if leaf.output_ordering() != original_scan_leaf.output_ordering() {
        reject_false!("leaf_ordering");
    }
    if leaf.pipeline_behavior() != original_scan_leaf.pipeline_behavior() {
        reject_false!("leaf_pipeline");
    }
    if leaf.boundedness() != original_scan_leaf.boundedness() {
        reject_false!("leaf_boundedness");
    }
    if !scan_request_eligible(scan) {
        return false;
    }
    if scan.scanner_type() != "SeqScan" {
        reject_false!("leaf_scanner_type");
    }
    let derived = scan.request();
    let mut derived_rest = derived.clone();
    derived_rest.filters.clear();
    let mut original_rest = original_request.clone();
    original_rest.filters.clear();
    if derived_rest != original_rest {
        reject_false!("leaf_request_changed");
    }
    if !derived.filters.starts_with(&original_request.filters) {
        reject_false!("leaf_filters_prefix");
    }
    let Some((start, end, _)) =
        crate::optimizer::slice_agg_cache::slicing_range(&derived.filters, ts_name, ts_unit)
    else {
        reject_false!("leaf_slicing_range");
    };
    if start != expected.0 || end != expected.1 {
        reject_false!("leaf_segment_mismatch");
    }
    let fingerprints = scan.time_range_fingerprints(std::slice::from_ref(bound));
    if fingerprints.len() != 1 {
        reject_false!("leaf_fingerprint_count");
    }
    if matches!(fingerprints[0], TimeRangeRows::Unknown) {
        reject_false!("leaf_fingerprint_unknown");
    }
    if fingerprints[0] != *original_fingerprint {
        reject_false!("leaf_fingerprint_mismatch");
    }
    true
}

fn hour_segments(start: i64, end: i64, unit: TimeUnit) -> Option<Vec<(i64, i64)>> {
    if start >= end {
        return None;
    }
    let hour = match unit {
        TimeUnit::Second => 3_600,
        TimeUnit::Millisecond => 3_600_000,
        TimeUnit::Microsecond => 3_600_000_000,
        TimeUnit::Nanosecond => 3_600_000_000_000,
    };
    let mut segments = Vec::new();
    let mut lo = start;
    while lo < end {
        if segments.len() >= MAX_SEGMENTS {
            return None;
        }
        let hi = lo
            .checked_add(hour)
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

fn scan_output_rows(leaf: &Arc<dyn ExecutionPlan>) -> usize {
    leaf_scan(leaf)
        .and_then(|scan| scan.metrics())
        .and_then(|metrics| metrics.output_rows())
        .unwrap_or(0)
}

struct SegmentElapsedGuard {
    plan: Arc<dyn ExecutionPlan>,
    elapsed_compute: Time,
}

impl Drop for SegmentElapsedGuard {
    fn drop(&mut self) {
        accumulate_internal_elapsed_compute(&self.plan, &self.elapsed_compute);
    }
}

fn accumulate_internal_elapsed_compute(plan: &Arc<dyn ExecutionPlan>, elapsed_compute: &Time) {
    // Segment leaves are exposed as wrapper children, so their scan metrics are not internal.
    if leaf_scan(plan).is_some() {
        return;
    }
    if plan.is::<AggregateExec>() || plan.is::<RepartitionExec>() {
        if let Some(elapsed) = plan
            .metrics()
            .and_then(|metrics| metrics.elapsed_compute())
            .filter(|elapsed| *elapsed > 0)
        {
            elapsed_compute.add_duration(Duration::from_nanos(elapsed as u64));
        }
    }
    for child in plan.children() {
        accumulate_internal_elapsed_compute(child, elapsed_compute);
    }
}

struct TimeRangeChunkExec {
    template: Arc<dyn ExecutionPlan>,
    segments: Vec<(i64, i64, Arc<dyn ExecutionPlan>)>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for TimeRangeChunkExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimeRangeChunkExec")
            .field("segments", &self.segments.len())
            .finish()
    }
}

impl DisplayAs for TimeRangeChunkExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "TimeRangeChunkExec: segments={}, spans=[{}]",
            self.segments.len(),
            self.segments
                .iter()
                .map(|(lo, hi, _)| format!("[{lo}, {hi})"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

impl ExecutionPlan for TimeRangeChunkExec {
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
        self.segments.iter().map(|(_, _, leaf)| leaf).collect()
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
        if children.len() != self.segments.len() {
            return internal_err!("TimeRangeChunkExec expects one child per segment");
        }
        for ((_, _, old_leaf), new_leaf) in self.segments.iter().zip(&children) {
            let Some(old_scan) = leaf_scan(old_leaf) else {
                return internal_err!("TimeRangeChunkExec lost its segment scan");
            };
            let Some(new_scan) = leaf_scan(new_leaf) else {
                return internal_err!("TimeRangeChunkExec child is not a segment scan");
            };
            if !std::ptr::eq(old_scan, new_scan) {
                return internal_err!("TimeRangeChunkExec cannot replace its segment scan");
            }
        }
        let segments = self
            .segments
            .iter()
            .zip(children)
            .map(|((lo, hi, _), leaf)| (*lo, *hi, leaf))
            .collect();
        Ok(Arc::new(TimeRangeChunkExec {
            template: Arc::clone(&self.template),
            segments,
            schema: self.schema.clone(),
            properties: Arc::clone(&self.properties),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }

    fn reset_state(self: Arc<Self>) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(TimeRangeChunkExec {
            template: Arc::clone(&self.template),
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
        let template = self.template.clone();
        let segments = self.segments.clone();
        let segment_count = segments.len();
        // Early-stop metric snapshots are taken before this stream is dropped, so
        // the active segment's elapsed compute is only visible after it finishes.
        let elapsed_compute = MetricBuilder::new(&self.metrics).elapsed_compute(0);
        let segments_total = MetricBuilder::new(&self.metrics).global_counter("chunk_segments");
        let segments_released =
            MetricBuilder::new(&self.metrics).global_counter("chunk_segments_released");
        let scan_rows_total =
            MetricBuilder::new(&self.metrics).global_counter("chunk_scan_output_rows");
        let output_rows_total =
            MetricBuilder::new(&self.metrics).global_counter("chunk_output_rows");
        let schema = self.schema.clone();

        let stream = async_stream::try_stream! {
            for (segment, (lo, hi, leaf)) in segments.into_iter().enumerate() {
                let memory_pool_before = context.memory_pool().reserved();
                segments_total.add(1);
                info!(
                    "TimeRangeChunkExec segment {}/{} span=[{}, {}) start memory_pool_reserved={}",
                    segment + 1,
                    segment_count,
                    lo,
                    hi,
                    memory_pool_before
                );

                let (scan_rows, segment_output_rows) = {
                    let segment_plan = instantiate_template(&template, &leaf)?;
                    let _elapsed_guard = SegmentElapsedGuard {
                        plan: segment_plan.clone(),
                        elapsed_compute: elapsed_compute.clone(),
                    };
                    let mut stream = execute_stream(segment_plan.clone(), context.clone())?;
                    let mut segment_output_rows = 0usize;
                    while let Some(batch) = stream.next().await {
                        let batch = batch?;
                        let rows = batch.num_rows();
                        segment_output_rows += rows;
                        output_rows_total.add(rows);
                        yield batch;
                    }
                    drop(stream);
                    let scan_rows = scan_output_rows(&leaf);
                    (scan_rows, segment_output_rows)
                };
                let memory_pool_after = context.memory_pool().reserved();
                drop(leaf);
                scan_rows_total.add(scan_rows);
                segments_released.add(1);
                info!(
                    "TimeRangeChunkExec segment {}/{} span=[{}, {}) released streams_dropped=1 memory_pool_reserved={} scan_output_rows={} output_rows={}",
                    segment + 1,
                    segment_count,
                    lo,
                    hi,
                    memory_pool_after,
                    scan_rows,
                    segment_output_rows
                );
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

fn instantiate_template(
    template: &Arc<dyn ExecutionPlan>,
    leaf: &Arc<dyn ExecutionPlan>,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    if template.is::<RegionScanExec>() {
        if template.schema() != leaf.schema() {
            return internal_err!("TimeRangeChunkExec segment leaf schema changed");
        }
        return Ok(leaf.clone());
    }
    let children = template.children();
    if children.is_empty() {
        return internal_err!("TimeRangeChunkExec template has no scan leaf");
    }
    let mut new_children = Vec::with_capacity(children.len());
    for child in children {
        new_children.push(instantiate_template(child, leaf)?);
    }
    template.clone().replace_children(
        new_children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion_common::{Column, ScalarValue};
    use datafusion_expr::{
        Expr, LogicalPlan, LogicalPlanBuilder, LogicalTableSource, Operator, binary_expr,
    };
    use datatypes::arrow::datatypes::{DataType, Field, Schema, TimeUnit as ArrowTimeUnit};

    use super::{hour_segments, optimize_segment_leaf, segment_logical_plan};
    use common_time::timestamp::TimeUnit;

    #[test]
    fn test_hour_segments_caps_large_ranges() {
        assert_eq!(
            hour_segments(0, 3 * 3_600_000, TimeUnit::Millisecond),
            Some(vec![
                (0, 3_600_000),
                (3_600_000, 7_200_000),
                (7_200_000, 10_800_000)
            ])
        );
        assert_eq!(
            hour_segments(0, 10_000 * 3_600_000, TimeUnit::Millisecond),
            None
        );
        assert_eq!(hour_segments(10, 10, TimeUnit::Millisecond), None);
    }

    #[test]
    fn test_segment_filter_keeps_scan_and_pushes_time_range() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new(
                "ts",
                DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                false,
            ),
        ]));
        let original_filter = binary_expr(
            Expr::Column(Column::from_name("ts")),
            Operator::GtEq,
            Expr::Literal(ScalarValue::TimestampMillisecond(Some(1000), None), None),
        );
        let source = Arc::new(LogicalTableSource::new(schema.clone()));
        let plan = LogicalPlanBuilder::scan_with_filters(
            "t",
            source,
            Some(vec![1, 0]),
            vec![original_filter.clone()],
        )
        .unwrap()
        .build()
        .unwrap();
        let LogicalPlan::TableScan(scan) = plan else {
            panic!("expected a table scan");
        };
        assert_eq!(scan.projection, Some(vec![1, 0]));

        let logical = segment_logical_plan(
            &scan,
            TimeUnit::Millisecond,
            &DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
            0,
            2000,
            3000,
        )
        .unwrap();
        let optimized = optimize_segment_leaf(logical).unwrap();
        let LogicalPlan::TableScan(optimized) = optimized else {
            panic!("exact filter pushdown should leave only the table scan");
        };
        assert_eq!(optimized.projection, Some(vec![1, 0]));
        assert_eq!(optimized.filters.len(), 3);
        assert_eq!(optimized.filters[0], original_filter);
        let filters = optimized
            .filters
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        assert!(
            filters.contains("TimestampMillisecond(2000, None)"),
            "{filters}"
        );
        assert!(
            filters.contains("TimestampMillisecond(3000, None)"),
            "{filters}"
        );
    }
}
