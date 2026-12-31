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

//! Partition-wise native aggregation over a single prepared region scan.
//!
//! The rule matches a complete `FinalPartitioned -> Repartition
//! -> Partial -> RegionScanExec` aggregate subtree whose raw time-index column
//! is a plain grouping key without grouping sets, over an ordinary unordered
//! `SeqScan` with no dynamic filters and no special read request.
//!
//! The rewrite reads the original scan's uncollapsed [`PartitionRange`]
//! partitions without preparing or replacing the scanner. Every original
//! partition is opaque and unsplittable, so each partition becomes one chunk
//! that spans the envelope `[min start, max end)` of the partition's ranges. The
//! chunks are ordered by time while carrying the number of the original
//! partition they read. The rewrite is rejected unless there are at least two
//! partitions, every range is a valid non-saturated half-open timestamp range,
//! the partition count matches the scan's output partition count, and the
//! partition envelopes are pairwise disjoint (an empty partition or interleaved
//! envelopes reject the rewrite).
//!
//! Because the chunk envelopes are strictly disjoint and the raw time index is
//! a group key, group keys emitted by different chunks cannot collide. A single
//! `RangePartitionRemapExec` exposes the original scan partitions as a
//! `Range(ts)` partitioning ordered by time, preserving the real scan as its
//! visible child. That satisfies `KeyPartitioned` for the partial aggregate's
//! grouping keys, so DataFusion's `CombinePartialFinalAggregate` folds
//! `Partial -> FinalPartitioned` into one `SinglePartitioned` aggregate. The
//! resulting partitions are drained through `ThrottleExec` with the configured
//! active-stream limit, which is independent of the partition count.
//!
//! The rule runs at the last physical optimizer stage under
//! [`PartitionWiseOptions`]; a zero or missing `max_active` disables it. Every
//! failed proof, unchanged scan request check, replacement check, or
//! `SanityCheckPlan` check falls back to the original plan.

mod native;
mod options;
mod throttle;

#[cfg(test)]
mod tests;

pub(crate) use options::PartitionWiseOptions;

use std::sync::Arc;

use arrow::datatypes::DataType;
use common_telemetry::debug;
use common_time::Timestamp;
use common_time::timestamp::TimeUnit;
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::{Column as PhysicalColumn, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::sanity_checker::SanityCheckPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, InputOrderMode, Partitioning,
};
use datafusion_common::Result as DfResult;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_expr::Volatility;
use store_api::region_engine::PartitionRange;
use store_api::storage::{ScanReadPolicy, ScanRequest};
use table::table::scan::RegionScanExec;

/// Upper bound on physical chunks (one per original scan partition) to keep huge
/// range sets from exhausting memory.
const MAX_CHUNKS: usize = 256;
const RULE_NAME: &str = "partition_wise_aggregate";

fn log_reject(step: &str, line: u32) {
    debug!("{RULE_NAME} reject step={} line={}", step, line);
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

/// Last-stage physical optimizer rule that rewrites eligible region scans into
/// partition-wise native aggregates.
#[derive(Debug, Default)]
pub(crate) struct PartitionWiseAggregate;

impl PhysicalOptimizerRule for PartitionWiseAggregate {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let Some(max_active) = config
            .extensions
            .get::<PartitionWiseOptions>()
            .map(|options| options.max_active)
            .filter(|max_active| *max_active > 0)
        else {
            return Ok(plan);
        };
        match try_rewrite(&plan, config, max_active) {
            Ok(Some(rewritten)) => Ok(rewritten),
            Ok(None) => Ok(plan),
            Err(error) => {
                debug!("{RULE_NAME} rewrite failed, keeping original plan: {error}");
                Ok(plan)
            }
        }
    }

    fn name(&self) -> &str {
        RULE_NAME
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn try_rewrite(
    physical_plan: &Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
    max_active: usize,
) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    let Ok(Some(candidate)) = find_chunk_candidate(physical_plan) else {
        reject!("chunk_candidate");
    };
    let Some(final_agg) = candidate.downcast_ref::<AggregateExec>() else {
        reject!("candidate_not_aggregate");
    };
    let children = candidate.children();
    if children.len() != 1 {
        reject!("candidate_children");
    }
    let repartition = Arc::clone(children[0]);
    let repartition_children = repartition.children();
    if repartition_children.len() != 1 {
        reject!("repartition_children");
    }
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
    if plan_holds_scan_ranges(physical_plan) {
        reject!("scan_range_snapshot");
    }

    if final_agg.group_expr().has_grouping_set() || partial_agg.group_expr().has_grouping_set() {
        reject!("grouping_sets");
    }
    if !scan_request_eligible(scan_ref) {
        return Ok(None);
    }
    if scan_ref.scanner_type() != "SeqScan" {
        reject!("scanner_type");
    }
    if has_non_immutable_agg(final_agg) || has_non_immutable_agg(partial_agg) {
        reject!("non_immutable_agg");
    }
    if !final_agg.dynamic_expressions_produced().is_empty()
        || !partial_agg.dynamic_expressions_produced().is_empty()
    {
        reject!("aggregate_dynamic_filter");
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
    if !group_key_contains_ts(partial_agg, ts_index, &ts_name) {
        reject!("partial_ts_group_key");
    }
    let Ok(final_input_ts_index) = repartition.schema().index_of(&ts_name) else {
        reject!("final_ts_index");
    };
    if !group_key_contains_ts(final_agg, final_input_ts_index, &ts_name) {
        reject!("final_ts_group_key");
    }

    let partitions = scan_ref.get_uncollapsed_partition_ranges();
    if partitions.len()
        != scan_ref
            .properties()
            .output_partitioning()
            .partition_count()
    {
        reject!("partition_count");
    }
    let Some(chunks) = physical_chunks(&partitions, ts_unit) else {
        reject!("physical_chunks");
    };

    if repartition
        .downcast_ref::<RepartitionExec>()
        .is_none_or(|r| r.preserve_order() || !matches!(r.partitioning(), Partitioning::Hash(_, _)))
    {
        reject!("native_repartition");
    }

    let Some(combined) = native::try_native_wrap(
        &candidate,
        &partial_plan,
        &original_scan_leaf,
        ts_index,
        partitions,
        &chunks,
        config,
    )?
    else {
        return Ok(None);
    };
    let wrapped: Arc<dyn ExecutionPlan> =
        Arc::new(throttle::ThrottleExec::new(combined, max_active));

    // The shared scanner is untouched, so every failed check can fall back to
    // the original plan instead of failing an executable query.
    let Ok(transformed) = replace_candidate(physical_plan, &candidate, wrapped) else {
        reject!("transformed_replace");
    };
    if transformed.schema() != physical_plan.schema()
        || transformed.output_ordering() != physical_plan.output_ordering()
    {
        reject!("transformed_properties");
    }
    if SanityCheckPlan::new()
        .optimize(Arc::clone(&transformed), config)
        .is_err()
    {
        reject!("sanity_check_plan");
    }
    Ok(Some(transformed))
}

fn replace_candidate(
    physical_plan: &Arc<dyn ExecutionPlan>,
    candidate: &Arc<dyn ExecutionPlan>,
    wrapped: Arc<dyn ExecutionPlan>,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    let candidate = Arc::clone(candidate);
    let transformed = physical_plan
        .clone()
        .transform_up(|node| {
            if Arc::ptr_eq(&node, &candidate) {
                Ok(Transformed::yes(Arc::clone(&wrapped)))
            } else {
                Ok(Transformed::no(node))
            }
        })?
        .data;
    Ok(transformed)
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
/// while the scan sits below the partition remap node.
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
    if scan.properties().output_ordering().is_some() {
        reject_false!("scan_output_ordering");
    }
    let request = scan.request();
    if request.output_ordering.is_some() {
        reject_false!("scan_request_ordering");
    }
    if request.distribution.is_some() {
        reject_false!("scan_distribution");
    }
    if request.limit.is_some() {
        reject_false!("scan_limit");
    }
    if request.series_row_selector.is_some() {
        reject_false!("scan_row_selector");
    }
    if request.metadata_aggr_hint.is_some() {
        reject_false!("scan_metadata_aggr_hint");
    }
    if request.metadata_tag_scan.is_some() {
        reject_false!("scan_metadata_tag_scan");
    }
    if request.select_term_rows {
        reject_false!("scan_select_term_rows");
    }
    if request.time_topk.is_some() {
        reject_false!("scan_time_topk");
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

fn group_key_contains_ts(agg: &AggregateExec, ts_index: usize, ts_name: &str) -> bool {
    if agg.group_expr().has_grouping_set() {
        return false;
    }
    agg.group_expr().expr().iter().any(|(expr, _)| {
        expr.downcast_ref::<PhysicalColumn>()
            .is_some_and(|column| column.index() == ts_index && column.name() == ts_name)
    })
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

/// Returns true when the plan contains a node that captured a snapshot of the
/// scan's partition bindings during planning.
fn plan_holds_scan_ranges(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut holds_ranges = false;
    let checked = plan.apply(|node| {
        if node.is::<crate::part_sort::PartSortExec>()
            || node.is::<crate::window_sort::WindowedSortExec>()
        {
            holds_ranges = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    checked.is_err() || holds_ranges
}

/// Returns the scan of the single aggregate candidate in a physical plan
/// before `EnsureRequirements`, using the same guards as the rewrite that can
/// be checked at that stage.
///
/// `ParallelizeScan` runs before `EnsureRequirements` inserts the hash
/// `RepartitionExec` between the final and partial aggregate, so this accepts
/// a direct partial input as well as an existing repartition. It only reads
/// scanner metadata and never prepares or mutates the scanner.
pub(crate) fn aggregate_chunk_candidate_scan(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(*const RegionScanExec, TimeUnit)> {
    if plan_holds_scan_ranges(plan) {
        return None;
    }
    let mut candidate = None;
    let mut scan_count = 0usize;
    let mut invalid = false;
    let checked = plan.apply(|node| {
        if node.children().len() > 1 {
            invalid = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        if node.is::<RegionScanExec>() {
            scan_count += 1;
            if scan_count > 1 {
                invalid = true;
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        if let Some(scan) = aggregate_chunk_candidate_scan_at(node) {
            if candidate.is_some() {
                invalid = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            candidate = Some(scan);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    if checked.is_err() || invalid || scan_count != 1 {
        return None;
    }
    candidate
}

fn aggregate_chunk_candidate_scan_at(
    node: &Arc<dyn ExecutionPlan>,
) -> Option<(*const RegionScanExec, TimeUnit)> {
    let final_agg = node.downcast_ref::<AggregateExec>()?;
    if *final_agg.mode() != AggregateMode::FinalPartitioned
        || final_agg.group_expr().has_grouping_set()
    {
        return None;
    }
    let input = final_agg.input();
    let partial_plan = if let Some(repartition) = input.downcast_ref::<RepartitionExec>() {
        repartition.input()
    } else {
        input
    };
    let partial_agg = partial_plan.downcast_ref::<AggregateExec>()?;
    if *partial_agg.mode() != AggregateMode::Partial || partial_agg.group_expr().has_grouping_set()
    {
        return None;
    }
    let scan_leaf = chunk_scan_leaf(partial_agg.input())?;
    let scan_ref = scan_leaf.downcast_ref::<RegionScanExec>()?;
    if !scan_request_eligible(scan_ref) || scan_ref.scanner_type() != "SeqScan" {
        return None;
    }
    if has_non_immutable_agg(final_agg) || has_non_immutable_agg(partial_agg) {
        return None;
    }
    if !final_agg.dynamic_expressions_produced().is_empty()
        || !partial_agg.dynamic_expressions_produced().is_empty()
    {
        return None;
    }
    if *final_agg.input_order_mode() != InputOrderMode::Linear
        || *partial_agg.input_order_mode() != InputOrderMode::Linear
        || final_agg.limit_options().is_some()
        || partial_agg.limit_options().is_some()
    {
        return None;
    }
    let metadata = scan_ref.scanner_metadata();
    let ts_column = metadata.time_index_column();
    let ts_name = ts_column.column_schema.name.clone();
    let ts_unit = ts_column
        .column_schema
        .data_type
        .as_timestamp()
        .map(|timestamp| timestamp.unit())?;
    let scan_schema = scan_ref.schema();
    let ts_index = scan_schema.index_of(&ts_name).ok()?;
    if !matches!(
        scan_schema.field(ts_index).data_type(),
        DataType::Timestamp(_, _)
    ) {
        return None;
    }
    if !group_key_contains_ts(partial_agg, ts_index, &ts_name) {
        return None;
    }
    let final_ts_index = partial_plan.schema().index_of(&ts_name).ok()?;
    if !group_key_contains_ts(final_agg, final_ts_index, &ts_name) {
        return None;
    }
    let partitions = scan_ref.get_uncollapsed_partition_ranges();
    if partitions.len()
        != scan_ref
            .properties()
            .output_partitioning()
            .partition_count()
    {
        return None;
    }
    Some((scan_ref as *const RegionScanExec, ts_unit))
}

#[derive(Clone, Debug)]
struct PhysicalChunk {
    /// Number of the original scan partition this chunk reads.
    scan_partition: usize,
    /// Time envelope of the partition's ranges.
    lo: Timestamp,
    hi: Timestamp,
}

/// Returns one chunk per original scan partition, ordered by time.
///
/// An original partition is opaque and cannot be split, so a chunk is exactly
/// one partition and spans the envelope `[earliest start, latest end)` of the
/// partition's ranges. Chunks carry the original partition number and are
/// sorted by time, so the chunk order differs from the scan partition order
/// when the partitions are not bound in time order. Envelopes cover the gaps
/// between the ranges of one partition, so an interleaved partition rejects the
/// rewrite even when its exact ranges would be disjoint: the rewrite stays sound
/// and falls back. Returns `None` when there are fewer than two or more than
/// [`MAX_CHUNKS`] partitions, when a partition is empty, when a range is invalid
/// or has a saturated end, or when two partition envelopes overlap (including
/// interleaved ranges).
fn physical_chunks(
    partitions: &[Vec<PartitionRange>],
    unit: TimeUnit,
) -> Option<Vec<PhysicalChunk>> {
    if partitions.len() < 2 || partitions.len() > MAX_CHUNKS {
        return None;
    }
    let mut chunks = Vec::with_capacity(partitions.len());
    for (scan_partition, ranges) in partitions.iter().enumerate() {
        let mut ranges = ranges.iter();
        let first = ranges.next()?;
        if !valid_partition_range(first, unit) {
            return None;
        }
        let mut lo = first.start;
        let mut hi = first.end;
        for range in ranges {
            if !valid_partition_range(range, unit) {
                return None;
            }
            if range.start.value() < lo.value() {
                lo = range.start;
            }
            if range.end.value() > hi.value() {
                hi = range.end;
            }
        }
        chunks.push(PhysicalChunk {
            scan_partition,
            lo,
            hi,
        });
    }

    chunks.sort_by_key(|chunk| (chunk.lo.value(), chunk.hi.value()));
    // Adjacent envelopes that only share an endpoint are disjoint half-open
    // spans; any overlap means two chunks could emit the same group key.
    if chunks
        .windows(2)
        .any(|pair| pair[0].hi.value() > pair[1].lo.value())
    {
        return None;
    }
    Some(chunks)
}

/// Validates a partition assignment with [`physical_chunks`] so first-allocation
/// time grouping accepts exactly what the aggregate chunk rewrite accepts.
pub(crate) fn physical_partitions_are_chunkable(
    partitions: &[Vec<PartitionRange>],
    unit: TimeUnit,
) -> bool {
    physical_chunks(partitions, unit).is_some()
}

fn valid_partition_range(range: &PartitionRange, unit: TimeUnit) -> bool {
    range.start.unit() == unit
        && range.end.unit() == unit
        && range.start.value() < range.end.value()
        // An inclusive i64::MAX max timestamp converts to the same exclusive
        // end timestamp, so the half-open span is not trustworthy.
        && range.end.value() != i64::MAX
}
