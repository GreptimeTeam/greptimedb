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
//! [`TimeRangeRows`] fingerprints for the same half-open segment. A plain full
//! Flow snapshot (`flow.return_region_seq` without incremental or sink fields)
//! is the one exception: its original request has no fingerprint, so the
//! provider's automatic `snapshot_on_scan` to `memtable_max_sequence` binding
//! is accepted without fingerprints while every other check stays. Any
//! `Unknown`, mismatch, or unsupported shape keeps the original plan. Outside
//! Flow, a window that overlaps a memtable range has no fingerprint, so one such
//! window rejects the rewrite for the whole query. The rewritten
//! [`TimeRangeChunkSourceExec`] exposes one partition per segment;
//! a shared throttle drains those partitions sequentially while each segment
//! rebuilds and drains the aggregate template.
//!
//! The rewrite runs after physical planning, so [`maybe_explain_wrapped_plan`]
//! rebuilds the physical rows of an `EXPLAIN` report from the rewritten plan:
//! the report then describes the plan the query runs.
//!
//! The rule is enabled by the `query.experimental_time_range_aggregate_chunk`
//! session option; it defaults off.

mod throttle;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use arrow::datatypes::{DataType, SchemaRef};
use common_function::function::FunctionContext;
use common_telemetry::debug;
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
use datafusion::physical_plan::explain::ExplainExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::metrics::{
    ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, Time,
};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    InputOrderMode, Partitioning, PlanProperties, ReplaceChildrenOptions,
    SendableRecordBatchStream, displayable, execute_stream,
};
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result as DfResult, ScalarValue, internal_err};
use datafusion_expr::{
    Explain, ExplainFormat, Expr, Filter, LogicalPlan, Operator, PlanType, StringifiedPlan,
    TableScan, Volatility, binary_expr,
};
use datafusion_optimizer::optimizer::{Optimizer, OptimizerContext};
use datafusion_optimizer::push_down_filter::PushDownFilter;
use futures::StreamExt;
use store_api::region_engine::TimeRangeRows;
use store_api::storage::{ScanReadPolicy, ScanRequest};
use table::table::scan::RegionScanExec;

use crate::options::{FlowQueryExtensions, TimeRangeChunkOptions};

/// Upper bound on pre-planned segment leaves to keep huge ranges from exhausting memory.
const MAX_SEGMENTS: usize = 256;
const AGGREGATE_EXEC_NAME: &str = "TimeRangeChunkSourceExec";

fn log_reject(step: &str, line: u32) {
    debug!("{AGGREGATE_EXEC_NAME} reject step={} line={}", step, line);
}

fn reject_none<T>(step: &str, line: u32) -> DfResult<Option<T>> {
    log_reject(step, line);
    Ok(None)
}

macro_rules! reject {
    ($step:expr) => {
        return reject_none($step, line!())
    };
}

macro_rules! reject_false {
    ($step:expr) => {{
        log_reject($step, line!());
        return false;
    }};
}

fn chunking_enabled(session: &dyn Session) -> bool {
    session
        .config_options()
        .extensions
        .get::<TimeRangeChunkOptions>()
        .is_some_and(|options| options.aggregate)
}

/// Wraps `physical_plan` when the experimental time-range chunk shape and scan
/// safety checks succeed; otherwise returns the original plan unchanged.
pub(crate) async fn maybe_wrap_physical_plan(
    logical_plan: &LogicalPlan,
    physical_plan: Arc<dyn ExecutionPlan>,
    session: &dyn Session,
    planner: &DefaultPhysicalPlanner,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    if chunking_enabled(session) {
        match try_wrap(logical_plan, &physical_plan, session, planner).await {
            Ok(Some(wrapped)) => return Ok(wrapped),
            Ok(None) => {}
            Err(_) => log_reject("try_wrap_error", line!()),
        }
    }
    Ok(physical_plan)
}

/// Reports the rewritten plan in `EXPLAIN` output.
///
/// `EXPLAIN` renders its physical plan while planning it, before
/// [`maybe_wrap_physical_plan`] runs, so the report would describe the unchunked
/// plan while the query runs chunked. When the rewrite applies, the physical
/// rows of the report are rebuilt from the rewritten plan; every other row
/// (logical plans, the initial physical plan and the per-rule plans) stays as
/// planning rendered it. Returns `None` when the rewrite does not apply, so the
/// report DataFusion produced is kept unchanged.
///
/// Planning cost: the plan is only planned for the rewrite when the option is on
/// and the logical shape can hold it, so the default setting pays nothing. Once
/// that check passes the plan may be planned twice, both when the rewrite applies
/// and when it does not: the outcome of the scan safety checks is only known
/// after planning, and `ExplainExec` keeps the rendered strings of the plan
/// DataFusion planned, so its rows cannot be reused for a rewritten plan.
pub(crate) async fn maybe_explain_wrapped_plan(
    explain: &Explain,
    session: &dyn Session,
    planner: &DefaultPhysicalPlanner,
) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    let config = session.config_options();
    if !chunking_enabled(session) || !explain.logical_optimization_succeeded {
        return Ok(None);
    }
    // DataFusion renders a physical tree even when logical_plan_only is set.
    match explain.explain_format {
        ExplainFormat::Tree => {}
        ExplainFormat::Indent if !config.explain.logical_plan_only => {}
        _ => return Ok(None),
    }
    if !explain
        .plan
        .exists(|node| Ok(matches!(node, LogicalPlan::Aggregate(_))))?
        || !matches!(unique_logical_table_scan(&explain.plan), Ok(Some(_)))
    {
        return Ok(None);
    }

    // A planning error is reported by DataFusion itself, as an error row.
    let Ok(physical_plan) = planner.create_physical_plan(&explain.plan, session).await else {
        return Ok(None);
    };
    let wrapped =
        maybe_wrap_physical_plan(&explain.plan, Arc::clone(&physical_plan), session, planner)
            .await?;
    if Arc::ptr_eq(&wrapped, &physical_plan) {
        return Ok(None);
    }

    let Ok(explained) = planner
        .create_physical_plan(&LogicalPlan::Explain(explain.clone()), session)
        .await
    else {
        return Ok(None);
    };
    let Some(explained) = explained.downcast_ref::<ExplainExec>() else {
        return Ok(None);
    };

    let show_statistics = explain
        .show_statistics
        .unwrap_or(config.explain.show_statistics);
    let rows: Vec<StringifiedPlan> = explained
        .stringified_plans()
        .iter()
        .map(|row| match &row.plan_type {
            PlanType::FinalPhysicalPlan => StringifiedPlan::new(
                PlanType::FinalPhysicalPlan,
                match &explain.explain_format {
                    ExplainFormat::Tree => displayable(wrapped.as_ref())
                        .set_tree_maximum_render_width(config.explain.tree_maximum_render_width)
                        .tree_render()
                        .to_string(),
                    _ => displayable(wrapped.as_ref())
                        .set_show_statistics(show_statistics)
                        .set_show_schema(config.explain.show_schema)
                        .indent(explain.verbose)
                        .to_string(),
                },
            ),
            PlanType::FinalPhysicalPlanWithStats => StringifiedPlan::new(
                PlanType::FinalPhysicalPlanWithStats,
                displayable(wrapped.as_ref())
                    .set_show_statistics(true)
                    .indent(explain.verbose)
                    .to_string(),
            ),
            PlanType::FinalPhysicalPlanWithSchema => StringifiedPlan::new(
                PlanType::FinalPhysicalPlanWithSchema,
                displayable(wrapped.as_ref())
                    .set_show_schema(true)
                    .indent(explain.verbose)
                    .to_string(),
            ),
            _ => row.clone(),
        })
        .collect();

    Ok(Some(Arc::new(ExplainExec::new(
        Arc::clone(explain.schema.inner()),
        rows,
        explained.verbose(),
    ))))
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
    let flow_snapshot_binding =
        full_flow_snapshot_binding(&original_request) && full_flow_query_context(session);
    let original_fingerprints = if flow_snapshot_binding {
        None
    } else {
        let fingerprints = scan_ref.time_range_fingerprints(&bounds);
        if fingerprints.len() != segments.len()
            || fingerprints
                .iter()
                .any(|rows| matches!(rows, TimeRangeRows::Unknown))
        {
            reject!("original_fingerprints_unknown");
        }
        Some(fingerprints)
    };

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
        let validation = SegmentValidation {
            original_scan_leaf: &original_scan_leaf,
            original_request: &original_request,
            ts_name: &ts_name,
            ts_unit,
            expected: (lo, hi),
            bound: &bounds[index],
            original_fingerprint: original_fingerprints
                .as_ref()
                .map(|fingerprints| &fingerprints[index]),
            flow_snapshot_binding,
        };
        if !validate_segment_leaf(&leaf_plan, &validation) {
            return Ok(None);
        }
        chunk_segments.push(AggregateSegment {
            lo,
            hi,
            leaf: leaf_plan,
        });
    }

    let schema = candidate.schema();
    let source = Arc::new(TimeRangeChunkSourceExec::aggregate(
        Arc::clone(&candidate),
        chunk_segments,
        schema,
    ));
    let wrapped: Arc<dyn ExecutionPlan> = Arc::new(throttle::ThrottleExec::new(
        Arc::clone(&source) as Arc<dyn ExecutionPlan>,
        1,
    ));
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

/// Returns the region scan below a chain of residual filters and plain
/// non-order-preserving round-robin repartitions that can be kept unchanged
/// while the scan is replaced by one segment leaf.
fn chunk_scan_leaf(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if plan.is::<RegionScanExec>() {
        return Some(Arc::clone(plan));
    }
    if let Some(repartition) = plan.downcast_ref::<RepartitionExec>()
        && matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_))
        && !repartition.preserve_order()
    {
        return chunk_scan_leaf(repartition.input());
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
    if let Some(step) = scan_sequence_ineligible(request) {
        reject_false!(step);
    }
    if request.filters.iter().any(|filter| filter.is_volatile()) {
        reject_false!("scan_volatile_filter");
    }
    true
}

fn scan_sequence_ineligible(request: &ScanRequest) -> Option<&'static str> {
    if request.memtable_min_sequence.is_some() {
        return Some("scan_memtable_min_sequence");
    }
    if request.sst_min_sequence.is_some() {
        return Some("scan_sst_min_sequence");
    }
    if request.skip_sst_files {
        return Some("scan_skip_sst_files");
    }
    if request.exact_sequence_range {
        return Some("scan_exact_sequence_range");
    }
    None
}

fn full_flow_snapshot_binding(request: &ScanRequest) -> bool {
    request.snapshot_on_scan
        && request.memtable_max_sequence.is_none()
        && scan_sequence_ineligible(request).is_none()
}

fn full_flow_query_context(session: &dyn Session) -> bool {
    let Some(function) = session.config_options().extensions.get::<FunctionContext>() else {
        return false;
    };
    let Ok(Some(extensions)) =
        FlowQueryExtensions::parse_flow_extensions(&function.query_ctx.extensions())
    else {
        return false;
    };
    extensions.return_region_seq
        && extensions.incremental_after_seqs.is_none()
        && extensions.incremental_mode.is_none()
        && extensions.sink_table_id.is_none()
}

fn full_flow_auto_bound_pair(original: &ScanRequest, derived: &ScanRequest) -> bool {
    full_flow_snapshot_binding(original)
        && !derived.snapshot_on_scan
        && derived.memtable_max_sequence.is_some()
        && scan_sequence_ineligible(derived).is_none()
}

fn segment_requests_match(
    original: &ScanRequest,
    derived: &ScanRequest,
    flow_snapshot_binding: bool,
) -> bool {
    let mut derived_rest = derived.clone();
    derived_rest.filters.clear();
    let mut original_rest = original.clone();
    original_rest.filters.clear();
    if !flow_snapshot_binding {
        return derived_rest == original_rest;
    }
    if !full_flow_auto_bound_pair(original, derived) {
        return false;
    }
    derived_rest.snapshot_on_scan = false;
    derived_rest.memtable_max_sequence = None;
    original_rest.snapshot_on_scan = false;
    original_rest.memtable_max_sequence = None;
    derived_rest == original_rest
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

#[derive(Clone, Copy)]
struct SegmentValidation<'a> {
    original_scan_leaf: &'a Arc<dyn ExecutionPlan>,
    original_request: &'a ScanRequest,
    ts_name: &'a str,
    ts_unit: TimeUnit,
    expected: (i64, i64),
    bound: &'a (Timestamp, Timestamp),
    original_fingerprint: Option<&'a TimeRangeRows>,
    flow_snapshot_binding: bool,
}

fn validate_segment_leaf(
    leaf: &Arc<dyn ExecutionPlan>,
    validation: &SegmentValidation<'_>,
) -> bool {
    let SegmentValidation {
        original_scan_leaf,
        original_request,
        ts_name,
        ts_unit,
        expected,
        bound,
        original_fingerprint,
        flow_snapshot_binding,
    } = *validation;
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
    if !segment_requests_match(original_request, derived, flow_snapshot_binding) {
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
    if !flow_snapshot_binding {
        let Some(original_fingerprint) = original_fingerprint else {
            reject_false!("leaf_fingerprint_missing");
        };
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
    if (plan.is::<AggregateExec>() || plan.is::<RepartitionExec>() || plan.is::<FilterExec>())
        && let Some(elapsed) = plan
            .metrics()
            .and_then(|metrics| metrics.elapsed_compute())
            .filter(|elapsed| *elapsed > 0)
    {
        elapsed_compute.add_duration(Duration::from_nanos(elapsed as u64));
    }
    for child in plan.children() {
        accumulate_internal_elapsed_compute(child, elapsed_compute);
    }
}

#[derive(Clone)]
struct AggregateSegment {
    lo: i64,
    hi: i64,
    leaf: Arc<dyn ExecutionPlan>,
}

struct AggregateChunks {
    template: Arc<dyn ExecutionPlan>,
    segments: Vec<AggregateSegment>,
}

struct TimeRangeChunkSourceExec {
    chunks: AggregateChunks,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

fn chunk_source_properties(
    template: &Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    partitions: usize,
) -> Arc<PlanProperties> {
    let template_properties = template.properties();
    Arc::new(
        PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(partitions),
            template.pipeline_behavior(),
            template.boundedness(),
        )
        .with_scheduling_type(template_properties.scheduling_type)
        .with_evaluation_type(template_properties.evaluation_type),
    )
}

impl TimeRangeChunkSourceExec {
    fn aggregate(
        template: Arc<dyn ExecutionPlan>,
        segments: Vec<AggregateSegment>,
        schema: SchemaRef,
    ) -> Self {
        let properties = chunk_source_properties(&template, schema.clone(), segments.len());
        Self {
            chunks: AggregateChunks { template, segments },
            schema,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    fn segment_count(&self) -> usize {
        self.chunks.segments.len()
    }
}

impl fmt::Debug for TimeRangeChunkSourceExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(self.name())
            .field("segments", &self.segment_count())
            .finish()
    }
}

impl DisplayAs for TimeRangeChunkSourceExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{}: segments={}, spans=[{}]",
            self.name(),
            self.chunks.segments.len(),
            self.chunks
                .segments
                .iter()
                .map(|segment| format!("[{}, {})", segment.lo, segment.hi))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

impl ExecutionPlan for TimeRangeChunkSourceExec {
    fn name(&self) -> &str {
        AGGREGATE_EXEC_NAME
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.chunks
            .segments
            .iter()
            .map(|segment| &segment.leaf)
            .collect()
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
        let chunks = &self.chunks;
        if children.len() != chunks.segments.len() {
            return internal_err!("TimeRangeChunkSourceExec expects one child per segment");
        }
        for (segment, new_leaf) in chunks.segments.iter().zip(&children) {
            let Some(old_scan) = leaf_scan(&segment.leaf) else {
                return internal_err!("TimeRangeChunkSourceExec lost its segment scan");
            };
            let Some(new_scan) = leaf_scan(new_leaf) else {
                return internal_err!("TimeRangeChunkSourceExec child is not a segment scan");
            };
            if !std::ptr::eq(old_scan, new_scan) {
                return internal_err!("TimeRangeChunkSourceExec cannot replace its segment scan");
            }
        }
        let segments = chunks
            .segments
            .iter()
            .zip(children)
            .map(|(segment, leaf)| AggregateSegment {
                lo: segment.lo,
                hi: segment.hi,
                leaf,
            })
            .collect();
        Ok(Arc::new(TimeRangeChunkSourceExec {
            chunks: AggregateChunks {
                template: Arc::clone(&chunks.template),
                segments,
            },
            schema: self.schema.clone(),
            properties: Arc::clone(&self.properties),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }

    fn reset_state(self: Arc<Self>) -> DfResult<Arc<dyn ExecutionPlan>> {
        let chunks = &self.chunks;
        Ok(Arc::new(TimeRangeChunkSourceExec {
            chunks: AggregateChunks {
                template: Arc::clone(&chunks.template),
                segments: chunks.segments.clone(),
            },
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
        if partition >= self.segment_count() {
            return internal_err!("{} invalid partition {partition}", self.name());
        }
        self.chunks
            .execute_bucket(partition, context, &self.metrics, &self.schema)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

impl AggregateChunks {
    fn execute_bucket(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
        metrics: &ExecutionPlanMetricsSet,
        schema: &SchemaRef,
    ) -> DfResult<SendableRecordBatchStream> {
        let template = Arc::clone(&self.template);
        let AggregateSegment { lo, hi, leaf } = self.segments[partition].clone();
        let segment_count = self.segments.len();
        // Early-stop metric snapshots are taken before this stream is dropped, so
        // the active segment's elapsed compute is only visible after it finishes.
        let elapsed_compute = MetricBuilder::new(metrics).elapsed_compute(partition);
        let segments_total = MetricBuilder::new(metrics).global_counter("chunk_segments");
        let segments_released =
            MetricBuilder::new(metrics).global_counter("chunk_segments_released");
        let scan_rows_total = MetricBuilder::new(metrics).global_counter("chunk_scan_output_rows");
        let output_rows_total = MetricBuilder::new(metrics).global_counter("chunk_output_rows");
        let schema = Arc::clone(schema);

        let stream = async_stream::try_stream! {
            let memory_pool_before = context.memory_pool().reserved();
            segments_total.add(1);
            debug!(
                "TimeRangeChunkSourceExec segment {}/{} span=[{}, {}) start memory_pool_reserved={}",
                partition + 1,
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
            debug!(
                "TimeRangeChunkSourceExec segment {}/{} span=[{}, {}) released streams_dropped=1 memory_pool_reserved={} scan_output_rows={} output_rows={}",
                partition + 1,
                segment_count,
                lo,
                hi,
                memory_pool_after,
                scan_rows,
                segment_output_rows
            );
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

fn instantiate_template(
    template: &Arc<dyn ExecutionPlan>,
    leaf: &Arc<dyn ExecutionPlan>,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    if template.is::<RegionScanExec>() {
        if template.schema() != leaf.schema() {
            return internal_err!("TimeRangeChunkSourceExec segment leaf schema changed");
        }
        return Ok(leaf.clone());
    }
    let children = template.children();
    if children.is_empty() {
        return internal_err!("TimeRangeChunkSourceExec template has no scan leaf");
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
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use api::v1::SemanticType;
    use async_trait::async_trait;
    use common_error::ext::BoxedError;
    use common_function::function::FunctionContext;
    use common_recordbatch::{RecordBatch, RecordBatches, SendableRecordBatchStream};
    use common_time::Timestamp;
    use datafusion::catalog::Session;
    use datafusion::datasource::{DefaultTableSource, TableProvider};
    use datafusion::execution::context::SessionConfig;
    use datafusion::execution::{SessionState, SessionStateBuilder};
    use datafusion::functions_aggregate::expr_fn::count;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column as PhysicalColumn, Literal};
    use datafusion::physical_plan::displayable;
    use datafusion::physical_plan::explain::ExplainExec;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, Time};
    use datafusion::physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
        execute_stream,
    };
    use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
    use datafusion_common::{Column, Result as DfResult, ScalarValue};
    use datafusion_expr::{
        Explain, Expr, LogicalPlan, LogicalPlanBuilder, LogicalTableSource, Operator,
        TableProviderFilterPushDown, TableType, binary_expr, lit,
    };
    use datatypes::arrow::datatypes::{
        DataType, Field, Schema, SchemaRef as ArrowSchemaRef, TimeUnit as ArrowTimeUnit,
    };
    use datatypes::data_type::ConcreteDataType;
    use datatypes::schema::{ColumnSchema, SchemaRef as RegionSchemaRef};
    use datatypes::vectors::{TimestampMillisecondVector, VectorRef};
    use futures::StreamExt;
    use store_api::metadata::{ColumnMetadata, RegionMetadataBuilder, RegionMetadataRef};
    use store_api::region_engine::{
        PrepareRequest, QueryScanContext, RegionScanner, ScannerProperties, TimeRangeFingerprint,
        TimeRangeRows,
    };
    use store_api::storage::{RegionId, ScanRequest};
    use table::table::scan::RegionScanExec;

    use crate::options::{
        FLOW_INCREMENTAL_AFTER_SEQS, FLOW_INCREMENTAL_MODE, FLOW_RETURN_REGION_SEQ,
        FLOW_SINK_TABLE_ID, TimeRangeChunkOptions,
    };

    use super::throttle::ThrottleExec;
    use super::{
        TimeRangeChunkSourceExec, accumulate_internal_elapsed_compute, full_flow_auto_bound_pair,
        full_flow_query_context, full_flow_snapshot_binding, hour_segments,
        maybe_explain_wrapped_plan, maybe_wrap_physical_plan, optimize_segment_leaf,
        scan_sequence_ineligible, segment_logical_plan, segment_requests_match,
        timestamp_literal_expr,
    };
    use common_time::timestamp::TimeUnit;

    #[derive(Debug)]
    struct TestScanner {
        metadata: RegionMetadataRef,
        source_rows: Arc<Vec<i64>>,
        rows: Vec<i64>,
        properties: ScannerProperties,
        calls: Arc<AtomicUsize>,
        snapshot_unknown: bool,
    }

    impl DisplayAs for TestScanner {
        fn fmt_as(
            &self,
            _format: DisplayFormatType,
            f: &mut std::fmt::Formatter<'_>,
        ) -> std::fmt::Result {
            write!(f, "TestScanner")
        }
    }

    impl RegionScanner for TestScanner {
        fn name(&self) -> &str {
            "SeqScan"
        }

        fn properties(&self) -> &ScannerProperties {
            &self.properties
        }

        fn schema(&self) -> RegionSchemaRef {
            Arc::clone(&self.metadata.schema)
        }

        fn metadata(&self) -> RegionMetadataRef {
            Arc::clone(&self.metadata)
        }

        fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError> {
            self.properties.prepare(request);
            Ok(())
        }

        fn scan_partition(
            &self,
            _ctx: &QueryScanContext,
            _metrics: &ExecutionPlanMetricsSet,
            partition: usize,
        ) -> Result<SendableRecordBatchStream, BoxedError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let schema = Arc::clone(&self.metadata.schema);
            let rows: &[i64] = if partition == 0 {
                self.rows.as_slice()
            } else {
                &[]
            };
            let vectors: Vec<VectorRef> =
                vec![Arc::new(TimestampMillisecondVector::from_slice(rows))];
            let batch = RecordBatch::new(schema.clone(), vectors).unwrap();
            Ok(RecordBatches::try_new(schema, vec![batch])
                .unwrap()
                .as_stream())
        }

        fn has_predicate_without_region(&self) -> bool {
            false
        }

        fn add_dyn_filter_to_predicate(
            &mut self,
            filter_exprs: Vec<Arc<dyn PhysicalExpr>>,
        ) -> Vec<bool> {
            vec![false; filter_exprs.len()]
        }

        fn set_logical_region(&mut self, logical_region: bool) {
            self.properties.set_logical_region(logical_region);
        }

        fn set_query_load_region_id(&mut self, region_id: RegionId) {
            self.properties.set_query_load_region_id(region_id);
        }

        fn time_range_fingerprints(&self, ranges: &[(Timestamp, Timestamp)]) -> Vec<TimeRangeRows> {
            if self.snapshot_unknown {
                return vec![TimeRangeRows::Unknown; ranges.len()];
            }
            ranges
                .iter()
                .map(|(start, end)| {
                    let mut bytes = Vec::new();
                    for ts in self.source_rows.iter().copied() {
                        if ts >= start.value() && ts < end.value() {
                            bytes.extend_from_slice(&ts.to_le_bytes());
                        }
                    }
                    if bytes.is_empty() {
                        TimeRangeRows::Empty
                    } else {
                        TimeRangeRows::Fingerprint(TimeRangeFingerprint::new(bytes))
                    }
                })
                .collect()
        }
    }

    type ScanCounters = HashMap<(i64, i64), Arc<AtomicUsize>>;

    #[derive(Debug)]
    struct TestTableProvider {
        metadata: RegionMetadataRef,
        rows: Arc<Vec<i64>>,
        scans: Arc<Mutex<ScanCounters>>,
        flow_snapshot: Option<Arc<Mutex<Option<u64>>>>,
        request_template: ScanRequest,
        scan_partitions: usize,
    }

    impl TestTableProvider {
        fn new(rows: Vec<i64>, flow_snapshot: bool, request_template: ScanRequest) -> Self {
            let mut builder = RegionMetadataBuilder::new(RegionId::new(1024, 1));
            builder.push_column_metadata(ColumnMetadata {
                column_schema: ColumnSchema::new(
                    "ts",
                    ConcreteDataType::timestamp_millisecond_datatype(),
                    false,
                )
                .with_time_index(true),
                semantic_type: SemanticType::Timestamp,
                column_id: 1,
            });
            Self {
                metadata: Arc::new(builder.build().unwrap()),
                rows: Arc::new(rows),
                scans: Arc::new(Mutex::new(HashMap::new())),
                flow_snapshot: flow_snapshot.then(|| Arc::new(Mutex::new(None))),
                request_template,
                scan_partitions: 2,
            }
        }

        fn with_scan_partitions(mut self, scan_partitions: usize) -> Self {
            self.scan_partitions = scan_partitions;
            self
        }
    }

    #[async_trait]
    impl TableProvider for TestTableProvider {
        fn schema(&self) -> ArrowSchemaRef {
            self.metadata.schema.arrow_schema().clone()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> DfResult<Vec<TableProviderFilterPushDown>> {
            Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
        }

        async fn scan(
            &self,
            _state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> DfResult<Arc<dyn ExecutionPlan>> {
            let mut request = self.request_template.clone();
            request.projection = projection.cloned();
            request.filters = filters.to_vec();
            request.limit = limit;
            if let Some(snapshot) = &self.flow_snapshot {
                let mut snapshot = snapshot.lock().unwrap();
                if let Some(sequence) = *snapshot {
                    request.snapshot_on_scan = false;
                    request.memtable_max_sequence = Some(sequence);
                } else {
                    request.snapshot_on_scan = true;
                    *snapshot = Some(42);
                }
            }
            let range = crate::optimizer::slice_agg_cache::slicing_range(
                &request.filters,
                "ts",
                TimeUnit::Millisecond,
            )
            .map(|(start, end, _)| (start, end))
            .unwrap_or((i64::MIN, i64::MAX));
            let rows = self
                .rows
                .iter()
                .copied()
                .filter(|ts| *ts >= range.0 && *ts < range.1)
                .collect();
            let calls = Arc::new(AtomicUsize::new(0));
            self.scans.lock().unwrap().insert(range, Arc::clone(&calls));
            let scanner = TestScanner {
                metadata: Arc::clone(&self.metadata),
                source_rows: Arc::clone(&self.rows),
                rows,
                properties: ScannerProperties::new(
                    vec![Vec::new(); self.scan_partitions],
                    false,
                    0,
                ),
                calls,
                snapshot_unknown: request.snapshot_on_scan,
            };
            let scan: Arc<dyn ExecutionPlan> =
                Arc::new(RegionScanExec::new(Box::new(scanner), request, None)?);
            Ok(scan)
        }
    }

    fn test_session(options: Option<TimeRangeChunkOptions>) -> SessionState {
        let mut config = SessionConfig::new().with_target_partitions(2);
        if let Some(options) = options {
            config.options_mut().extensions.insert(options);
        }
        SessionStateBuilder::new()
            .with_default_features()
            .with_config(config)
            .build()
    }

    async fn build_plan(
        session: &SessionState,
        provider: Arc<TestTableProvider>,
        range: (i64, i64),
    ) -> (LogicalPlan, Arc<dyn ExecutionPlan>) {
        let data_type = DataType::Timestamp(ArrowTimeUnit::Millisecond, None);
        let ts = Expr::Column(Column::from_name("ts"));
        let filters = vec![
            binary_expr(
                ts.clone(),
                Operator::GtEq,
                timestamp_literal_expr(range.0, TimeUnit::Millisecond, &data_type),
            ),
            binary_expr(
                ts,
                Operator::Lt,
                timestamp_literal_expr(range.1, TimeUnit::Millisecond, &data_type),
            ),
        ];
        let provider: Arc<dyn TableProvider> = provider;
        let source = Arc::new(DefaultTableSource::new(provider));
        let logical = LogicalPlanBuilder::scan_with_filters("t", source, Some(vec![0]), filters)
            .unwrap()
            .aggregate(
                vec![Expr::Column(Column::from_name("ts"))],
                vec![count(lit(1_i64))],
            )
            .unwrap()
            .build()
            .unwrap();
        let physical = DefaultPhysicalPlanner::default()
            .create_physical_plan(&logical, session)
            .await
            .unwrap();
        (logical, physical)
    }

    const TEST_ROWS: [i64; 4] = [0, 1_000, 3_600_000, 3_601_000];

    struct TestFixture {
        logical: LogicalPlan,
        physical: Arc<dyn ExecutionPlan>,
        provider: Arc<TestTableProvider>,
        session: SessionState,
    }

    impl TestFixture {
        async fn wrapped(
            &self,
            session: &dyn Session,
            planner: &DefaultPhysicalPlanner,
        ) -> Arc<dyn ExecutionPlan> {
            maybe_wrap_physical_plan(&self.logical, Arc::clone(&self.physical), session, planner)
                .await
                .unwrap()
        }
    }

    fn flow_function_context(extensions: &[(&str, &str)]) -> FunctionContext {
        let mut function = FunctionContext::default();
        let mut query_ctx = function.query_ctx.as_ref().clone();
        for (key, value) in extensions {
            query_ctx.set_extension(*key, *value);
        }
        function.query_ctx = Arc::new(query_ctx);
        function
    }

    async fn wrap_fixture(
        flow_snapshot: bool,
        request_template: ScanRequest,
        range: (i64, i64),
        scan_partitions: usize,
    ) -> TestFixture {
        let mut session = test_session(Some(TimeRangeChunkOptions { aggregate: true }));
        if flow_snapshot {
            session
                .config_mut()
                .options_mut()
                .extensions
                .insert(flow_function_context(&[(FLOW_RETURN_REGION_SEQ, "true")]));
        }
        let provider = Arc::new(
            TestTableProvider::new(TEST_ROWS.to_vec(), flow_snapshot, request_template)
                .with_scan_partitions(scan_partitions),
        );
        let (logical, physical) = build_plan(&session, Arc::clone(&provider), range).await;
        TestFixture {
            logical,
            physical,
            provider,
            session,
        }
    }

    fn metric_usize(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
        let metrics = plan.metrics().unwrap().aggregate_by_name();
        metrics.sum_by_name(name).unwrap().as_usize()
    }

    fn chunk_source(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let throttle = plan
            .downcast_ref::<ThrottleExec>()
            .expect("throttle wrapper");
        let source = Arc::clone(throttle.input());
        assert!(source.downcast_ref::<TimeRangeChunkSourceExec>().is_some());
        source
    }

    fn flow_snapshot_request() -> ScanRequest {
        ScanRequest {
            snapshot_on_scan: true,
            projection: Some(vec![0]),
            ..Default::default()
        }
    }

    fn flow_bound_request(bound: u64) -> ScanRequest {
        ScanRequest {
            snapshot_on_scan: false,
            memtable_max_sequence: Some(bound),
            projection: Some(vec![0]),
            ..Default::default()
        }
    }

    #[test]
    fn test_full_flow_snapshot_binding_accepts_only_auto_bound_pair() {
        let original = flow_snapshot_request();
        let derived = flow_bound_request(42);
        assert!(full_flow_snapshot_binding(&original));
        assert!(full_flow_auto_bound_pair(&original, &derived));
        assert!(segment_requests_match(&original, &derived, true));
        assert_eq!(scan_sequence_ineligible(&original), None);
        assert_eq!(scan_sequence_ineligible(&derived), None);

        let unconverted = flow_snapshot_request();
        assert!(!full_flow_auto_bound_pair(&original, &unconverted));
        assert!(!segment_requests_match(&original, &unconverted, true));

        let mut missing_bound = flow_bound_request(42);
        missing_bound.memtable_max_sequence = None;
        assert!(!full_flow_auto_bound_pair(&original, &missing_bound));
        assert!(!segment_requests_match(&original, &missing_bound, true));

        let mut changed_projection = flow_bound_request(42);
        changed_projection.projection = Some(vec![1]);
        assert!(full_flow_auto_bound_pair(&original, &changed_projection));
        assert!(!segment_requests_match(
            &original,
            &changed_projection,
            true
        ));
    }

    type RequestMutation = fn(&mut ScanRequest);

    #[test]
    fn test_full_flow_snapshot_binding_rejects_incremental_and_special_reads() {
        let cases: [(&str, RequestMutation); 4] = [
            ("lower", |request| request.memtable_min_sequence = Some(5)),
            ("sst_lower", |request| request.sst_min_sequence = Some(5)),
            ("skip_sst", |request| request.skip_sst_files = true),
            ("exact", |request| request.exact_sequence_range = true),
        ];
        for (name, mutate) in cases {
            let mut original = flow_snapshot_request();
            mutate(&mut original);
            assert!(!full_flow_snapshot_binding(&original), "{name}");
            assert!(scan_sequence_ineligible(&original).is_some(), "{name}");
            let derived = flow_bound_request(42);
            assert!(!full_flow_auto_bound_pair(&original, &derived), "{name}");
            assert!(!segment_requests_match(&original, &derived, true), "{name}");

            let original = flow_snapshot_request();
            let mut derived = flow_bound_request(42);
            mutate(&mut derived);
            assert!(!full_flow_auto_bound_pair(&original, &derived), "{name}");
            assert!(!segment_requests_match(&original, &derived, true), "{name}");
        }
    }

    #[test]
    fn test_full_flow_query_context_requires_plain_return_region_seq() {
        let session = test_session(None);
        assert!(!full_flow_query_context(&session));

        let mut session = test_session(None);
        session
            .config_mut()
            .options_mut()
            .extensions
            .insert(flow_function_context(&[(FLOW_RETURN_REGION_SEQ, "true")]));
        assert!(full_flow_query_context(&session));

        let extra_extensions: [&[(&str, &str)]; 4] = [
            &[],
            &[
                (FLOW_RETURN_REGION_SEQ, "true"),
                (FLOW_INCREMENTAL_AFTER_SEQS, r#"{"1":10}"#),
            ],
            &[(FLOW_RETURN_REGION_SEQ, "true"), (FLOW_SINK_TABLE_ID, "7")],
            &[(FLOW_INCREMENTAL_MODE, "memtable_only")],
        ];
        for extensions in extra_extensions {
            let mut session = test_session(None);
            session
                .config_mut()
                .options_mut()
                .extensions
                .insert(flow_function_context(extensions));
            assert!(!full_flow_query_context(&session), "{extensions:?}");
        }
    }

    #[test]
    fn test_explicit_sequence_requests_compare_exactly() {
        let explicit = ScanRequest {
            memtable_max_sequence: Some(42),
            ..Default::default()
        };
        assert!(!full_flow_snapshot_binding(&explicit));
        assert!(segment_requests_match(&explicit, &explicit.clone(), false));

        let mut rebound = explicit.clone();
        rebound.memtable_max_sequence = Some(43);
        assert!(!segment_requests_match(&explicit, &rebound, false));

        let mut converted = explicit.clone();
        converted.snapshot_on_scan = true;
        converted.memtable_max_sequence = None;
        assert!(!segment_requests_match(&explicit, &converted, false));

        assert!(!segment_requests_match(
            &explicit,
            &flow_bound_request(42),
            true
        ));
    }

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

    #[tokio::test]
    async fn test_internal_elapsed_compute_includes_residual_filter() {
        let provider = Arc::new(TestTableProvider::new(
            TEST_ROWS.to_vec(),
            false,
            ScanRequest::default(),
        ));
        let session = test_session(None);
        let scan = provider
            .scan(&session, Some(&vec![0]), &[], None)
            .await
            .unwrap();
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(PhysicalColumn::new("ts", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::TimestampMillisecond(
                Some(TEST_ROWS[0]),
                None,
            ))),
        ));
        let filter: Arc<dyn ExecutionPlan> =
            Arc::new(FilterExec::try_new(predicate, scan).unwrap());

        let mut stream = execute_stream(Arc::clone(&filter), session.task_ctx()).unwrap();
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
        }
        assert_eq!(rows, TEST_ROWS.len() - 1);

        let elapsed = Time::new();
        accumulate_internal_elapsed_compute(&filter, &elapsed);
        assert_eq!(
            filter.metrics().unwrap().elapsed_compute(),
            Some(elapsed.value())
        );
        assert!(elapsed.value() > 0);
    }

    #[tokio::test]
    async fn test_maybe_wrap_requires_aggregate_option_and_honors_flow_binding() {
        let fixture = wrap_fixture(false, ScanRequest::default(), (0, 7_200_000), 2).await;
        let planner = DefaultPhysicalPlanner::default();

        for options in [None, Some(TimeRangeChunkOptions { aggregate: false })] {
            let disabled = test_session(options);
            let wrapped = fixture.wrapped(&disabled, &planner).await;
            assert!(Arc::ptr_eq(&wrapped, &fixture.physical));
        }

        let wrapped = fixture.wrapped(&fixture.session, &planner).await;
        assert!(!Arc::ptr_eq(&wrapped, &fixture.physical));
        chunk_source(&wrapped);

        let flow_fixture = wrap_fixture(true, ScanRequest::default(), (0, 7_200_000), 2).await;
        let flow_wrapped = flow_fixture.wrapped(&flow_fixture.session, &planner).await;
        assert!(!Arc::ptr_eq(&flow_wrapped, &flow_fixture.physical));
        chunk_source(&flow_wrapped);
    }

    #[tokio::test]
    async fn test_maybe_wrap_rejects_ineligible_plans() {
        let planner = DefaultPhysicalPlanner::default();
        let fixture = wrap_fixture(false, ScanRequest::default(), (0, 3_600_000), 2).await;
        let wrapped = fixture.wrapped(&fixture.session, &planner).await;
        assert!(Arc::ptr_eq(&wrapped, &fixture.physical));

        let session = test_session(Some(TimeRangeChunkOptions { aggregate: true }));
        let provider = Arc::new(TestTableProvider::new(
            TEST_ROWS.to_vec(),
            true,
            ScanRequest {
                skip_sst_files: true,
                ..Default::default()
            },
        ));
        let (logical, physical) = build_plan(&session, provider, (0, 7_200_000)).await;
        let wrapped = maybe_wrap_physical_plan(&logical, Arc::clone(&physical), &session, &planner)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&wrapped, &physical));
    }

    /// The explain of an already optimized plan, as the planner passes it on.
    fn explain_plan(inner: &LogicalPlan) -> Explain {
        let LogicalPlan::Explain(mut explain) = LogicalPlanBuilder::from(inner.clone())
            .explain(false, false)
            .unwrap()
            .build()
            .unwrap()
        else {
            panic!("expected an explain plan");
        };
        explain.logical_optimization_succeeded = true;
        explain
    }

    /// The rows an `EXPLAIN` reports, i.e. those its verbosity displays.
    fn explain_rows(plan: &Arc<dyn ExecutionPlan>) -> Vec<(String, String)> {
        let explain = plan.downcast_ref::<ExplainExec>().expect("explain exec");
        explain
            .stringified_plans()
            .iter()
            .filter(|row| row.should_display(explain.verbose()))
            .map(|row| (row.plan_type.to_string(), row.plan.as_str().to_string()))
            .collect()
    }

    #[tokio::test]
    async fn test_explain_reports_the_wrapped_plan() {
        let planner = DefaultPhysicalPlanner::default();
        let fixture = wrap_fixture(false, ScanRequest::default(), (0, 7_200_000), 1).await;
        let explain = explain_plan(&fixture.logical);

        let explained = maybe_explain_wrapped_plan(&explain, &fixture.session, &planner)
            .await
            .unwrap()
            .expect("explain of a chunked plan");
        let rows = explain_rows(&explained);
        assert_eq!(
            rows.iter()
                .map(|(plan_type, _)| plan_type.as_str())
                .collect::<Vec<_>>(),
            vec!["logical_plan", "physical_plan"]
        );
        assert_eq!(rows[0].1, explain.plan.display_indent().to_string());

        // The reported plan is the one the query runs, segment for segment.
        let wrapped = fixture.wrapped(&fixture.session, &planner).await;
        assert_eq!(
            rows[1].1,
            displayable(wrapped.as_ref()).indent(false).to_string()
        );
        assert!(
            rows[1].1.contains(
                "TimeRangeChunkSourceExec: segments=2, spans=[[0, 3600000), [3600000, 7200000)]"
            ),
            "{}",
            rows[1].1
        );
        assert!(rows[1].1.contains("ThrottleExec: limit=1"), "{}", rows[1].1);

        // A verbose report replaces every physical row that carries the final plan.
        let mut verbose = explain_plan(&fixture.logical);
        verbose.verbose = true;
        let verbose_rows = explain_rows(
            &maybe_explain_wrapped_plan(&verbose, &fixture.session, &planner)
                .await
                .unwrap()
                .expect("verbose explain of a chunked plan"),
        );
        let row = |plan_type: &str| {
            verbose_rows
                .iter()
                .find(|(name, _)| name == plan_type)
                .unwrap_or_else(|| panic!("missing {plan_type} row: {verbose_rows:?}"))
                .1
                .clone()
        };
        assert_eq!(
            row("physical_plan"),
            displayable(wrapped.as_ref()).indent(true).to_string()
        );
        assert_eq!(
            row("physical_plan_with_schema"),
            displayable(wrapped.as_ref())
                .set_show_schema(true)
                .indent(true)
                .to_string()
        );
        assert_eq!(
            row("physical_plan_with_stats"),
            displayable(wrapped.as_ref())
                .set_show_statistics(true)
                .indent(true)
                .to_string()
        );
    }

    #[tokio::test]
    async fn test_explain_is_left_to_planning_without_a_rewrite() {
        let planner = DefaultPhysicalPlanner::default();

        // With the option off the shape is not even looked at: planning the explain
        // for the rewrite would double the only planning pass `EXPLAIN` makes.
        let fixture = wrap_fixture(false, ScanRequest::default(), (0, 7_200_000), 2).await;
        fixture.provider.scans.lock().unwrap().clear();
        for options in [None, Some(TimeRangeChunkOptions { aggregate: false })] {
            let disabled = test_session(options);
            assert!(
                maybe_explain_wrapped_plan(&explain_plan(&fixture.logical), &disabled, &planner)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert!(
            fixture.provider.scans.lock().unwrap().is_empty(),
            "an option that is off must not plan the explain"
        );

        // A plan without an aggregate cannot hold the chunk shape either, so it is
        // not planned for the rewrite: the provider is never scanned.
        let enabled = test_session(Some(TimeRangeChunkOptions { aggregate: true }));
        let provider = Arc::new(TestTableProvider::new(
            TEST_ROWS.to_vec(),
            false,
            ScanRequest::default(),
        ));
        let scans = Arc::clone(&provider.scans);
        let provider: Arc<dyn TableProvider> = provider;
        let source = Arc::new(DefaultTableSource::new(provider));
        let logical = LogicalPlanBuilder::scan_with_filters("t", source, Some(vec![0]), vec![])
            .unwrap()
            .build()
            .unwrap();
        assert!(
            maybe_explain_wrapped_plan(&explain_plan(&logical), &enabled, &planner)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            scans.lock().unwrap().is_empty(),
            "a plan without an aggregate must not be planned"
        );

        // A single window has the candidate shape but is not chunked, so the report
        // DataFusion built is kept.
        let fixture = wrap_fixture(false, ScanRequest::default(), (0, 3_600_000), 2).await;
        assert!(
            maybe_explain_wrapped_plan(&explain_plan(&fixture.logical), &fixture.session, &planner)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_wrapped_plan_executes_segments_and_stops_early() {
        let planner = DefaultPhysicalPlanner::default();
        let fixture = wrap_fixture(false, ScanRequest::default(), (0, 7_200_000), 1).await;
        let wrapped = fixture.wrapped(&fixture.session, &planner).await;
        let source = chunk_source(&wrapped);
        assert!(matches!(
            source.output_partitioning(),
            Partitioning::UnknownPartitioning(2)
        ));
        assert_eq!(wrapped.output_partitioning().partition_count(), 1);

        let context = fixture.session.task_ctx();
        let mut stream = wrapped.execute(0, Arc::clone(&context)).unwrap();
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
        }
        assert_eq!(rows, TEST_ROWS.len());
        assert_eq!(metric_usize(&source, "chunk_segments"), 2);
        assert_eq!(metric_usize(&source, "chunk_segments_released"), 2);
        assert_eq!(metric_usize(&source, "chunk_output_rows"), TEST_ROWS.len());
        assert_eq!(
            metric_usize(&source, "chunk_scan_output_rows"),
            TEST_ROWS.len()
        );
        {
            let scans = fixture.provider.scans.lock().unwrap();
            assert!(scans.get(&(0, 3_600_000)).unwrap().load(Ordering::Relaxed) > 0);
            assert!(
                scans
                    .get(&(3_600_000, 7_200_000))
                    .unwrap()
                    .load(Ordering::Relaxed)
                    > 0
            );
            assert_eq!(
                scans.get(&(0, 7_200_000)).unwrap().load(Ordering::Relaxed),
                0
            );
        }

        let fixture = wrap_fixture(false, ScanRequest::default(), (0, 7_200_000), 2).await;
        let wrapped = fixture.wrapped(&fixture.session, &planner).await;
        let source = chunk_source(&wrapped);
        let context = fixture.session.task_ctx();
        let mut stream = wrapped.execute(0, context).unwrap();
        let first = stream.next().await.unwrap().unwrap();
        assert!(first.num_rows() > 0);
        drop(stream);
        assert_eq!(metric_usize(&source, "chunk_segments"), 1);
        assert_eq!(metric_usize(&source, "chunk_segments_released"), 0);
        assert_eq!(metric_usize(&source, "chunk_output_rows"), first.num_rows());
        let scans = fixture.provider.scans.lock().unwrap();
        assert!(scans.get(&(0, 3_600_000)).unwrap().load(Ordering::Relaxed) > 0);
        assert_eq!(
            scans
                .get(&(3_600_000, 7_200_000))
                .unwrap()
                .load(Ordering::Relaxed),
            0
        );
    }
}
