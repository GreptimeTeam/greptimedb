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

//! Caches partial aggregation states of a region scan per time slice.
//!
//! The rule rewrites a partial aggregation over a region scan bounded in time so that it
//! also groups by the time slice of each row; its output then splits into per-slice states.
//! A slice is served from the cache when the scanner reports the same
//! [TimeRangeFingerprint](store_api::region_engine::TimeRangeFingerprint) for it as the cached entry, and is pruned from the scan. The
//! other slices are computed by the same scan and cached once every partition has
//! finished, except those the scanner reports to have no rows. All states therefore come from the data the scanner was built on. The final
//! aggregation merges states regardless of how rows were split, so the result does not
//! change.

mod exec;
mod identity;
mod store;

use std::fmt;
use std::sync::{Arc, Mutex};

use common_time::range::TimestampRange;
use common_time::timestamp::TimeUnit;
use datafusion::arrow::datatypes::DataType;
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, InputOrderMode, Partitioning, PlanProperties,
    replace_children_if_necessary,
};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::Expr;
use datafusion_functions::datetime::date_bin::DateBinFunc;
use datafusion_physical_expr::PhysicalExpr;
use table::predicate::implied_time_range_from_exprs;
use table::table::scan::RegionScanExec;

use crate::metrics::SLICE_AGG_CACHE_SKIPPED_TOTAL;
use crate::options::{QueryOptions, SliceAggCacheExtension};

use self::exec::{SliceAggExec, SliceColumn, SliceStartExpr};
use self::identity::{has_non_immutable_expr, plan_exprs, plan_identity};
use self::store::SliceCacheStore;

const NANOS_PER_MINUTE: i64 = 60_000_000_000;
const NANOS_PER_HOUR: i64 = 60 * NANOS_PER_MINUTE;
const NANOS_PER_DAY: i64 = 24 * NANOS_PER_HOUR;
/// Slice widths by the shortest window span they apply to. On sliding dashboard windows
/// with an unflushed head, these widths were the fastest of 1m to 6h for windows of 1h,
/// 6h, 24h and 7d. Shorter windows gained nothing, as most of their rows are unflushed.
const WIDTH_TIERS: [(i64, i64); 3] = [
    (72 * NANOS_PER_HOUR, 30 * NANOS_PER_MINUTE),
    (6 * NANOS_PER_HOUR, 15 * NANOS_PER_MINUTE),
    (NANOS_PER_HOUR, 5 * NANOS_PER_MINUTE),
];
/// Slice widths in nanoseconds wider than the tiers, tried in order when a window holds
/// more than `MAX_SLICES` tier slices, or when the tier width is not a multiple of any
/// bucket stride.
const WIDER_WIDTHS: [i64; 7] = [
    15 * NANOS_PER_MINUTE,
    30 * NANOS_PER_MINUTE,
    NANOS_PER_HOUR,
    2 * NANOS_PER_HOUR,
    6 * NANOS_PER_HOUR,
    12 * NANOS_PER_HOUR,
    24 * NANOS_PER_HOUR,
];
const MAX_SLICES: i64 = 10_000;
const SLICE_COLUMN: &str = "__slice_start";
const SLICE_TS_COLUMN: &str = "__slice_ts";

pub struct SliceAggCache {
    store: Arc<SliceCacheStore>,
}

impl SliceAggCache {
    pub fn new(options: &QueryOptions) -> Self {
        Self {
            store: Arc::new(SliceCacheStore::new(options)),
        }
    }
}

impl fmt::Debug for SliceAggCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SliceAggCache")
            .field("store", &self.store)
            .finish()
    }
}

impl PhysicalOptimizerRule for SliceAggCache {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !slice_agg_cache_enabled(config) {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            let Some(agg) = node.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(node));
            };
            match rewrite(&self.store, agg, &node, config)? {
                Some(exec) => Ok(Transformed::yes(exec)),
                None => Ok(Transformed::no(node)),
            }
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "SliceAggCache"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

pub(crate) fn slice_agg_cache_enabled(config: &ConfigOptions) -> bool {
    config
        .extensions
        .get::<SliceAggCacheExtension>()
        .is_some_and(|ext| ext.enabled)
}

/// Returns the time range to slice and the indexes of the request filters it replaces.
///
/// Only filters whose implied range is exact are used: every row in the returned range
/// satisfies them, so they can be left out of the cache key. Other filters on the time
/// index stay in the key.
pub(crate) fn slicing_range(
    filters: &[Expr],
    ts_column: &str,
    unit: TimeUnit,
) -> Option<(i64, i64, Vec<usize>)> {
    let mut range = TimestampRange::min_to_max();
    let mut implied = Vec::new();
    for (i, filter) in filters.iter().enumerate() {
        if let Some(r) = implied_time_range_from_exprs(ts_column, unit, &[filter]) {
            range = range.and(&r);
            implied.push(i);
        }
    }
    if implied.is_empty() || range.is_empty() {
        return None;
    }
    let (Some(start), Some(end)) = (range.start(), range.end()) else {
        return None;
    };
    Some((
        start.convert_to(unit)?.value(),
        end.convert_to(unit)?.value(),
        implied,
    ))
}

/// Returns true if `plan` is a round-robin batch repartition, which only redistributes
/// rows across partitions without changing their content.
pub(super) fn is_round_robin_repartition(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.downcast_ref::<RepartitionExec>()
        .is_some_and(|r| matches!(r.partitioning(), Partitioning::RoundRobinBatch(_)))
}

/// Returns the region scan below a chain of row-wise operators, if any.
fn find_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<&RegionScanExec> {
    if let Some(scan) = plan.downcast_ref::<RegionScanExec>() {
        return Some(scan);
    }
    // A filter with a fetch keeps only some rows, and pruning cached slices would change
    // which ones.
    let row_wise = plan
        .downcast_ref::<FilterExec>()
        .is_some_and(|f| f.fetch().is_none())
        || plan.is::<ProjectionExec>()
        || plan.is::<CooperativeExec>()
        || is_round_robin_repartition(plan);
    if row_wise {
        return find_scan(plan.children().first()?);
    }
    None
}

/// Rebuilds the chain above the scan so that it also outputs the scan column
/// `scan_column`, appending it where a projection drops it. Existing output columns keep
/// their positions. Returns the new chain and the position of the column in its output.
fn carry_scan_column(
    plan: &Arc<dyn ExecutionPlan>,
    scan_column: usize,
) -> Result<Option<(Arc<dyn ExecutionPlan>, usize)>> {
    if plan.is::<RegionScanExec>() {
        return Ok(Some((plan.clone(), scan_column)));
    }
    let Some(child) = plan.children().first().map(|c| (*c).clone()) else {
        return Ok(None);
    };
    let Some((new_child, index)) = carry_scan_column(&child, scan_column)? else {
        return Ok(None);
    };
    let unchanged = Arc::ptr_eq(&new_child, &child);

    if plan.is::<CooperativeExec>() || is_round_robin_repartition(plan) {
        let plan = replace_children_if_necessary(plan.clone(), vec![new_child])?;
        return Ok(Some((plan, index)));
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let Some(projection) = filter.projection() else {
            let plan = replace_children_if_necessary(plan.clone(), vec![new_child])?;
            return Ok(Some((plan, index)));
        };
        let existing = projection.iter().position(|&i| i == index);
        if unchanged && let Some(pos) = existing {
            return Ok(Some((plan.clone(), pos)));
        }
        let mut projection = projection.to_vec();
        let pos = existing.unwrap_or_else(|| {
            projection.push(index);
            projection.len() - 1
        });
        let filter = FilterExecBuilder::new(filter.predicate().clone(), new_child)
            .with_default_selectivity(filter.default_selectivity())
            .with_batch_size(filter.batch_size())
            .with_fetch(filter.fetch())
            .apply_projection(Some(projection))?
            .build()?;
        return Ok(Some((Arc::new(filter), pos)));
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let existing = projection.expr().iter().position(|p| {
            p.expr
                .downcast_ref::<Column>()
                .is_some_and(|c| c.index() == index)
        });
        if unchanged && let Some(pos) = existing {
            return Ok(Some((plan.clone(), pos)));
        }
        let mut exprs = projection.expr().to_vec();
        let pos = match existing {
            Some(pos) => pos,
            None => {
                let name = new_child.schema().field(index).name().clone();
                exprs.push(ProjectionExpr {
                    expr: Arc::new(Column::new(&name, index)),
                    alias: SLICE_TS_COLUMN.to_string(),
                });
                exprs.len() - 1
            }
        };
        return Ok(Some((
            Arc::new(ProjectionExec::try_new(exprs, new_child)?),
            pos,
        )));
    }
    Ok(None)
}

fn rewrite(
    store: &Arc<SliceCacheStore>,
    agg: &AggregateExec,
    node: &Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(scan) = find_scan(agg.input()) else {
        return Ok(None);
    };
    let exprs = plan_exprs(agg);
    if let Some(reason) = ineligible(agg, scan, &exprs) {
        return skip(reason);
    }
    let request = scan.request();

    let metadata = scan.scanner_metadata();
    let ts = metadata.time_index_column();
    let ts_name = ts.column_schema.name.clone();
    let Some(ts_unit) = ts.column_schema.data_type.as_timestamp().map(|t| t.unit()) else {
        return skip("no_time_range");
    };
    let Some((start, end, implied)) = slicing_range(&request.filters, &ts_name, ts_unit) else {
        return skip("no_time_range");
    };
    let Ok(scan_ts) = scan.schema().index_of(&ts_name) else {
        return skip("unsupported_plan");
    };
    let Some((input, input_ts)) = carry_scan_column(agg.input(), scan_ts)? else {
        return skip("unsupported_plan");
    };
    // A group key that falls in one slice per group gives the slice of each group, so the
    // aggregation stays as planned. An extra key column doubles the cost of grouping
    // even when it adds no groups.
    let mut buckets = Vec::new();
    for (index, (expr, _)) in agg.group_expr().expr().iter().enumerate() {
        if let Some((scale, stride)) =
            bucket_below(expr, agg.input(), scan_ts, ts_unit, (start, end))?
        {
            buckets.push((index, scale, stride));
        }
    }
    let factor = ts_unit.factor() as i64;
    let Some(span) = end
        .checked_sub(start)
        .and_then(|span| span.checked_mul(factor))
    else {
        return skip("too_many_slices");
    };
    let strides: Vec<_> = buckets.iter().map(|(_, _, stride)| *stride).collect();
    let Some((width, bucket)) = slice_width(span, &strides, store.fixed_width) else {
        return skip(if span < NANOS_PER_HOUR {
            "short_window"
        } else {
            "too_many_slices"
        });
    };
    let bucket = bucket.map(|i| buckets[i]);
    // Only a fixed width can be finer than the time index unit.
    if width % factor != 0 {
        return skip("width_not_aligned");
    }
    let width = width / factor;
    let slices = match split_slices(start, end, width) {
        Ok(slices) => slices,
        Err(reason) => return skip(reason),
    };

    let Some(identity) = plan_identity(agg, &exprs, scan, &implied, &ts_name, width, config)?
    else {
        return skip("unsupported_literal");
    };
    if store.oversized.contains_key(&identity) {
        return skip("oversized");
    }
    let (partial, slice_column) = match bucket {
        Some((index, scale, _)) => (
            node.clone(),
            SliceColumn {
                index,
                added: false,
                scale,
                width,
            },
        ),
        None => {
            if store.seen.get(&identity).is_none() {
                store.seen.insert(identity, ());
                return skip("first_run");
            }
            let mut group_exprs = agg.group_expr().expr().to_vec();
            let index = group_exprs.len();
            group_exprs.push((
                Arc::new(SliceStartExpr {
                    name: ts_name.clone(),
                    index: input_ts,
                    width,
                }),
                SLICE_COLUMN.to_string(),
            ));
            let partial = AggregateExec::try_new(
                AggregateMode::Partial,
                PhysicalGroupBy::new_single(group_exprs),
                agg.aggr_expr().to_vec(),
                agg.filter_expr().to_vec(),
                input.clone(),
                input.schema(),
            )?;
            (
                Arc::new(partial) as Arc<dyn ExecutionPlan>,
                SliceColumn {
                    index,
                    added: true,
                    scale: 1,
                    width,
                },
            )
        }
    };

    Ok(Some(Arc::new(SliceAggExec {
        input: partial,
        schema: node.schema(),
        // Cached states all come out of partition 0 ahead of computed ones, so the output
        // is neither partitioned nor ordered by any key.
        properties: Arc::new(PlanProperties::new(
            EquivalenceProperties::new(node.schema()),
            Partitioning::UnknownPartitioning(node.output_partitioning().partition_count()),
            node.pipeline_behavior(),
            node.boundedness(),
        )),
        slice_column,
        ts_name,
        ts_unit,
        width,
        slices,
        identity,
        store: store.clone(),
        state: Mutex::new(None),
        metrics: ExecutionPlanMetricsSet::new(),
    })))
}

/// Returns why the aggregation over `scan` cannot be cached, if it cannot.
fn ineligible(
    agg: &AggregateExec,
    scan: &RegionScanExec,
    exprs: &[Arc<dyn PhysicalExpr>],
) -> Option<&'static str> {
    if *agg.mode() != AggregateMode::Partial {
        return Some("no_partial_stage");
    }
    if agg.group_expr().has_grouping_set()
        || agg.limit_options().is_some()
        || *agg.input_order_mode() != InputOrderMode::Linear
    {
        return Some("aggregate_shape");
    }
    // DataFusion starts grouped float MIN and MAX from the finite extremes instead of the
    // infinities, so the added slice key would turn an all-infinite result finite.
    if agg.group_expr().is_empty()
        && agg.aggr_expr().iter().any(|aggr| {
            matches!(aggr.fun().name(), "min" | "max") && aggr.field().data_type().is_floating()
        })
    {
        return Some("float_min_max");
    }
    let request = scan.request();
    // Dynamic filters change while the query runs. Requests bound to a sequence or a
    // snapshot read a different view than the one the scanner fingerprints. Metric engine
    // tables share a physical region, so any write to it would invalidate all of them.
    if scan.has_pushed_dyn_filters() {
        return Some("dynamic_filter");
    }
    if scan.reads_metric_region() {
        return Some("metric_engine");
    }
    if request.limit.is_some()
        || request.series_row_selector.is_some()
        || request.memtable_max_sequence.is_some()
        || request.memtable_min_sequence.is_some()
        || request.sst_min_sequence.is_some()
        || request.snapshot_on_scan
        || request.skip_sst_files
        || request.exact_sequence_range
        || request.sample.is_some()
        || request.pk_sample.is_some()
    {
        return Some("scan_request");
    }
    if has_non_immutable_expr(agg, exprs) {
        return Some("not_immutable");
    }
    None
}

/// Splits `[start, end)` at the multiples of `width`, or returns why the range is not
/// worth slicing.
fn split_slices(
    start: i64,
    end: i64,
    width: i64,
) -> std::result::Result<Vec<(i64, i64)>, &'static str> {
    // Rounding the earliest timestamps down to the slice width can underflow.
    if end
        .checked_sub(start)
        .is_none_or(|span| span / width > MAX_SLICES)
        || start.div_euclid(width).checked_mul(width).is_none()
    {
        return Err("too_many_slices");
    }
    let mut slices = Vec::new();
    let mut lo = start;
    while lo < end {
        let Some(next) = (lo.div_euclid(width) + 1).checked_mul(width) else {
            return Err("too_many_slices");
        };
        let hi = next.min(end);
        slices.push((lo, hi));
        lo = hi;
    }
    if slices.len() < 2 {
        return Err("single_slice");
    }
    if !slices.iter().any(|(lo, hi)| hi - lo == width) {
        return Err("no_full_slice");
    }
    Ok(slices)
}

/// If `expr` buckets the time index, returns how many units of `expr` make one unit of
/// the time index and the bucket stride in nanoseconds; every group then lies within one
/// slice whose width is a multiple of the stride. That holds for the time index itself and
/// for `date_bin` from the epoch whose stride is a whole number of time units. An interval
/// given as a string makes `date_bin` cast the time index to nanoseconds; with an origin,
/// `date_bin` is not accepted.
fn bucket_within_slice(
    expr: &Arc<dyn PhysicalExpr>,
    ts_index: usize,
    ts_unit: TimeUnit,
    (start, end): (i64, i64),
) -> Option<(i64, i64)> {
    let is_ts = |e: &Arc<dyn PhysicalExpr>| {
        e.downcast_ref::<Column>()
            .is_some_and(|c| c.index() == ts_index)
    };
    let factor = ts_unit.factor() as i64;
    if is_ts(expr) {
        return Some((1, factor));
    }
    let func = expr.downcast_ref::<ScalarFunctionExpr>()?;
    let args = func.args();
    if !func.fun().inner().is::<DateBinFunc>() || args.len() != 2 {
        return None;
    }
    let scale = if is_ts(&args[1]) {
        1
    } else {
        let cast = args[1].downcast_ref::<CastExpr>()?;
        // The time index has no time zone, and a cast to one shifts the epoch value.
        if !is_ts(cast.expr())
            || !matches!(
                cast.cast_type(),
                DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Nanosecond, None)
            )
        {
            return None;
        }
        ts_unit.factor() as i64
    };
    let stride = match args[0].downcast_ref::<Literal>().map(|l| l.value()) {
        Some(ScalarValue::IntervalMonthDayNano(Some(v))) if v.months == 0 => (v.days as i64)
            .checked_mul(NANOS_PER_DAY)
            .and_then(|d| d.checked_add(v.nanoseconds)),
        Some(ScalarValue::IntervalDayTime(Some(v))) => (v.days as i64)
            .checked_mul(NANOS_PER_DAY)
            .and_then(|d| d.checked_add(v.milliseconds as i64 * 1_000_000)),
        _ => None,
    };
    // `date_bin` bins in nanoseconds and returns null for a timestamp whose nanoseconds or
    // bin overflow i64, so every row in `[start, end)` must convert and round down.
    let in_range = start
        .checked_mul(factor)
        .zip(stride)
        .and_then(|(start, stride)| start.checked_sub(stride))
        .is_some()
        && (end - 1).checked_mul(factor).is_some();
    let stride = stride.filter(|stride| in_range && *stride > 0 && stride % factor == 0)?;
    Some((scale, stride))
}

/// Chooses the slice width in nanoseconds for a window of `span` nanoseconds, and the
/// first of `strides`, the strides of the buckets the aggregation groups by, that divides
/// it. Returns `None` for windows too short to gain from caching or too long for any width.
fn slice_width(span: i64, strides: &[i64], fixed: Option<i64>) -> Option<(i64, Option<usize>)> {
    let fit = |width: i64| strides.iter().position(|stride| width % stride == 0);
    if let Some(width) = fixed {
        return Some((width, fit(width)));
    }
    let tier = WIDTH_TIERS
        .iter()
        .find(|(min_span, _)| span >= *min_span)
        .map(|(_, width)| *width)?;
    // Windows too long for `MAX_SLICES` tier slices take the first wider width that fits.
    let width = std::iter::once(tier)
        .chain(WIDER_WIDTHS.into_iter().filter(|wider| *wider > tier))
        .find(|width| span / width <= MAX_SLICES)?;
    if let Some(bucket) = fit(width) {
        return Some((width, Some(bucket)));
    }
    // A wider slice still keeps a bucket path while the window holds a few of them.
    Some(
        WIDER_WIDTHS
            .into_iter()
            .filter(|wider| *wider > width && *wider <= span / 4)
            .find_map(|wider| fit(wider).map(|bucket| (wider, Some(bucket))))
            .unwrap_or((width, None)),
    )
}

/// Applies [bucket_within_slice] to `expr` over the output of `plan`, following a column
/// down the row-wise operators above the scan to the expression that computes it, as for
/// a bucket defined in a subquery.
fn bucket_below(
    expr: &Arc<dyn PhysicalExpr>,
    plan: &Arc<dyn ExecutionPlan>,
    scan_ts: usize,
    ts_unit: TimeUnit,
    range: (i64, i64),
) -> Result<Option<(i64, i64)>> {
    if let Some((carried, ts_index)) = carry_scan_column(plan, scan_ts)?
        && Arc::ptr_eq(&carried, plan)
        && let Some(bucket) = bucket_within_slice(expr, ts_index, ts_unit, range)
    {
        return Ok(Some(bucket));
    }
    let Some(column) = expr.downcast_ref::<Column>() else {
        return Ok(None);
    };
    let (expr, input): (Arc<dyn PhysicalExpr>, _) =
        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            (
                projection.expr()[column.index()].expr.clone(),
                projection.input().clone(),
            )
        } else if let Some(filter) = plan.downcast_ref::<FilterExec>() {
            let index = filter
                .projection()
                .as_ref()
                .map_or(column.index(), |projection| projection[column.index()]);
            (
                Arc::new(Column::new(column.name(), index)),
                filter.input().clone(),
            )
        } else if plan.is::<CooperativeExec>() || is_round_robin_repartition(plan) {
            (expr.clone(), plan.children()[0].clone())
        } else {
            return Ok(None);
        };
    bucket_below(&expr, &input, scan_ts, ts_unit, range)
}

fn skip(reason: &str) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    SLICE_AGG_CACHE_SKIPPED_TOTAL
        .with_label_values(&[reason])
        .inc();
    Ok(None)
}

#[cfg(test)]
mod tests {
    use common_recordbatch::RecordBatches;
    use common_time::Timestamp;
    use datafusion::arrow::datatypes::{Field, IntervalMonthDayNano};
    use datafusion::functions_aggregate::count::count_udaf;
    use datafusion::physical_expr::expressions::lit as physical_lit;
    use datafusion::physical_plan::coop::CooperativeExec;
    use datafusion::physical_plan::projection::ProjectionExpr;
    use datafusion_expr::{ScalarUDF, col, lit};
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;
    use store_api::region_engine::{PartitionRange, SinglePartitionScanner};
    use store_api::storage::{PkSample, ScanRequest, SeriesSample};

    use super::*;
    use crate::optimizer::test_util::log_region_metadata;

    fn bounded_request() -> ScanRequest {
        ScanRequest {
            filters: vec![
                col("ts").gt_eq(lit(ScalarValue::TimestampMillisecond(Some(0), None))),
                col("ts").lt(lit(ScalarValue::TimestampMillisecond(
                    Some(2 * (NANOS_PER_HOUR / 1_000_000)),
                    None,
                ))),
            ],
            ..Default::default()
        }
    }

    fn make_bounded_scan(partitions: usize) -> Arc<dyn ExecutionPlan> {
        make_bounded_scan_with_request(partitions, bounded_request())
    }

    fn make_bounded_scan_with_request(
        partitions: usize,
        request: ScanRequest,
    ) -> Arc<dyn ExecutionPlan> {
        let metadata = log_region_metadata();
        let stream = RecordBatches::try_new(metadata.schema.clone(), vec![])
            .unwrap()
            .as_stream();
        let scanner = Box::new(SinglePartitionScanner::new(stream, false, metadata, None));
        let scan = RegionScanExec::new(scanner, request, None).unwrap();
        let ranges: Vec<Vec<PartitionRange>> = (0..partitions)
            .map(|id| {
                vec![PartitionRange {
                    start: Timestamp::new_millisecond(id as i64 * 1_000),
                    end: Timestamp::new_millisecond((id as i64 + 1) * 1_000),
                    num_rows: 10,
                    identifier: id,
                    num_rows_unknown: false,
                }]
            })
            .collect();
        Arc::new(scan.with_new_partitions(ranges, partitions).unwrap())
    }

    fn count_partial_agg(
        input: Arc<dyn ExecutionPlan>,
        group_by: PhysicalGroupBy,
    ) -> Arc<dyn ExecutionPlan> {
        let schema = input.schema();
        let aggr = AggregateExprBuilder::new(count_udaf(), vec![physical_lit(1_i64)])
            .schema(schema.clone())
            .alias("count(Int64(1))")
            .build()
            .unwrap();
        Arc::new(
            AggregateExec::try_new(
                AggregateMode::Partial,
                group_by,
                vec![Arc::new(aggr)],
                vec![None],
                input,
                schema,
            )
            .unwrap(),
        )
    }

    #[test]
    fn test_round_robin_repartition_preserves_slice_agg_cache_and_identity() {
        let mut config = ConfigOptions::default();
        config
            .extensions
            .insert(SliceAggCacheExtension { enabled: true });
        let rule = SliceAggCache::new(&QueryOptions::default());

        // Plan A: RoundRobinBatch(8) replaces the cooperative wrapper for the adaptive scan.
        // A projection below the repartition drops `ts`.
        let build_repartitioned = || -> Arc<dyn ExecutionPlan> {
            let scan = make_bounded_scan(1);
            let proj = Arc::new(
                ProjectionExec::try_new(
                    vec![ProjectionExpr {
                        expr: Arc::new(Column::new("body", 0)),
                        alias: "body".to_string(),
                    }],
                    scan,
                )
                .unwrap(),
            ) as Arc<dyn ExecutionPlan>;
            let repart =
                Arc::new(RepartitionExec::try_new(proj, Partitioning::RoundRobinBatch(8)).unwrap())
                    as Arc<dyn ExecutionPlan>;
            count_partial_agg(repart, PhysicalGroupBy::new_single(vec![]))
        };

        // Plan B: P=8 scan without RoundRobinBatch(8).
        let build_direct = || -> Arc<dyn ExecutionPlan> {
            let scan =
                Arc::new(CooperativeExec::new(make_bounded_scan(8))) as Arc<dyn ExecutionPlan>;
            let proj = Arc::new(
                ProjectionExec::try_new(
                    vec![ProjectionExpr {
                        expr: Arc::new(Column::new("body", 0)),
                        alias: "body".to_string(),
                    }],
                    scan,
                )
                .unwrap(),
            ) as Arc<dyn ExecutionPlan>;
            count_partial_agg(proj, PhysicalGroupBy::new_single(vec![]))
        };

        // First run records `seen` (first_run skip) for the unbucketed query.
        let first = rule.optimize(build_repartitioned(), &config).unwrap();
        assert!(first.is::<AggregateExec>());

        // Second run rewrites to SliceAggExec and carries `__slice_ts` through RepartitionExec.
        let second = rule.optimize(build_repartitioned(), &config).unwrap();
        let slice_exec_repart = second
            .downcast_ref::<SliceAggExec>()
            .expect("RoundRobinBatch above P=1 scan must rewrite to SliceAggExec");
        assert!(slice_exec_repart.slice_column.added);
        let inner_agg = slice_exec_repart
            .input
            .downcast_ref::<AggregateExec>()
            .unwrap();
        let inner_repart = inner_agg.input().downcast_ref::<RepartitionExec>().unwrap();
        assert_eq!(inner_repart.schema().fields().len(), 2);
        assert_eq!(inner_repart.schema().field(1).name(), SLICE_TS_COLUMN);

        // Direct P=8 plan shares the exact same PlanDigest and rewrites immediately without first_run.
        let direct = rule.optimize(build_direct(), &config).unwrap();
        let slice_exec_direct = direct
            .downcast_ref::<SliceAggExec>()
            .expect("direct P=8 plan must share seen entry and rewrite immediately");
        assert_eq!(slice_exec_repart.identity, slice_exec_direct.identity);

        // Hash repartition is NOT accepted by SliceAggCache.
        let hash_repart = Arc::new(
            RepartitionExec::try_new(
                make_bounded_scan(1),
                Partitioning::Hash(vec![Arc::new(Column::new("body", 0))], 8),
            )
            .unwrap(),
        ) as Arc<dyn ExecutionPlan>;
        assert!(find_scan(&hash_repart).is_none());
    }

    #[test]
    fn test_bucket_below_through_round_robin_repartition() {
        let mut config = ConfigOptions::default();
        config
            .extensions
            .insert(SliceAggCacheExtension { enabled: true });
        let rule = SliceAggCache::new(&QueryOptions::default());

        let scan = Arc::new(CooperativeExec::new(make_bounded_scan(1))) as Arc<dyn ExecutionPlan>;
        let date_bin_udf = Arc::new(ScalarUDF::new_from_impl(DateBinFunc::new()));
        let stride = ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(
            0,
            0,
            300 * 1_000_000_000,
        )));
        let return_field = Arc::new(Field::new(
            "bucket",
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, None),
            false,
        ));
        let date_bin_expr = Arc::new(ScalarFunctionExpr::new(
            "date_bin",
            date_bin_udf,
            vec![
                Arc::new(Literal::new(stride)),
                Arc::new(Column::new("ts", 1)),
            ],
            return_field,
            Arc::new(config.clone()),
        )) as Arc<dyn PhysicalExpr>;

        let proj = Arc::new(
            ProjectionExec::try_new(
                vec![
                    ProjectionExpr {
                        expr: date_bin_expr,
                        alias: "bucket".to_string(),
                    },
                    ProjectionExpr {
                        expr: Arc::new(Column::new("body", 0)),
                        alias: "body".to_string(),
                    },
                ],
                scan,
            )
            .unwrap(),
        ) as Arc<dyn ExecutionPlan>;
        let repart =
            Arc::new(RepartitionExec::try_new(proj, Partitioning::RoundRobinBatch(8)).unwrap())
                as Arc<dyn ExecutionPlan>;
        let group_by = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new("bucket", 0)) as Arc<dyn PhysicalExpr>,
            "bucket".to_string(),
        )]);
        let agg = count_partial_agg(repart, group_by);

        // Bucketed aggregates rewrite on the very first run with `added == false`.
        let optimized = rule.optimize(agg, &config).unwrap();
        let slice_exec = optimized
            .downcast_ref::<SliceAggExec>()
            .expect("bucket_below must look through RoundRobinBatch and rewrite immediately");
        assert!(!slice_exec.slice_column.added);
        assert_eq!(slice_exec.slice_column.index, 0);
    }

    #[test]
    fn test_sampled_requests_are_not_cached() {
        let mut config = ConfigOptions::default();
        config
            .extensions
            .insert(SliceAggCacheExtension { enabled: true });

        // Runs the rule twice with a fresh store so `seen` holds only this request's entry.
        // A cacheable request skips the first run and rewrites on the second.
        let optimize_twice = |request: ScanRequest| {
            let rule = SliceAggCache::new(&QueryOptions::default());
            let build = || {
                count_partial_agg(
                    make_bounded_scan_with_request(1, request.clone()),
                    PhysicalGroupBy::new_single(vec![]),
                )
            };
            let first = rule.optimize(build(), &config).unwrap();
            assert!(first.is::<AggregateExec>());
            rule.optimize(build(), &config).unwrap()
        };

        let sampled = [
            ScanRequest {
                sample: Some(SeriesSample { num: 1, den: 2 }),
                ..bounded_request()
            },
            ScanRequest {
                pk_sample: Some(PkSample { num: 1, den: 2 }),
                ..bounded_request()
            },
        ];
        for request in sampled {
            let optimized = optimize_twice(request);
            assert!(
                optimized.is::<AggregateExec>(),
                "a sampled scan must not reuse cached slice states"
            );
        }

        assert!(optimize_twice(bounded_request()).is::<SliceAggExec>());
    }

    #[test]
    fn test_slice_width() {
        const M: i64 = NANOS_PER_MINUTE;
        const H: i64 = NANOS_PER_HOUR;
        type Case = (
            i64,
            &'static [i64],
            Option<i64>,
            Option<(i64, Option<usize>)>,
        );
        let cases: [Case; 15] = [
            // Too short to gain, unless the width is fixed.
            (30 * M, &[], None, None),
            (30 * M, &[M], Some(5 * M), Some((5 * M, Some(0)))),
            // Tiers by span, keeping the bucket path for strides that divide them.
            (H, &[15_000_000_000], None, Some((5 * M, Some(0)))),
            (6 * H, &[20_000_000_000], None, Some((15 * M, Some(0)))),
            (24 * H, &[], None, Some((15 * M, None))),
            (7 * 24 * H, &[10 * M], None, Some((30 * M, Some(0)))),
            // A window too long for 10,000 slices of its tier gets wider slices.
            (365 * 24 * H, &[], None, Some((H, None))),
            (365 * 24 * H, &[24 * H], None, Some((24 * H, Some(0)))),
            // A stride that does not divide the tier widens the slice while the window holds
            // at least four of them.
            (24 * H, &[10 * M], None, Some((30 * M, Some(0)))),
            (24 * H, &[20 * M], None, Some((H, Some(0)))),
            (2 * H, &[20 * M], None, Some((5 * M, None))),
            (24 * H, &[25 * M], None, Some((15 * M, None))),
            // Any bucket that divides the tier keeps it, whatever the key order.
            (6 * H, &[25 * M, 5 * M], None, Some((15 * M, Some(1)))),
            // A fixed width is used as given.
            (24 * H, &[25 * M, 10 * M], Some(H), Some((H, Some(1)))),
            (24 * H, &[25 * M], Some(H), Some((H, None))),
        ];
        for (span, strides, fixed, expected) in cases {
            assert_eq!(
                expected,
                slice_width(span, strides, fixed),
                "span={span} strides={strides:?} fixed={fixed:?}"
            );
        }
    }
}
