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

use std::any::Any;
use std::sync::Arc;

use common_telemetry::debug;
use common_time::timestamp::TimeUnit;
use datafusion::config::{ConfigEntry, ConfigExtension, ConfigOptions, ExtensionOptions};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, Result};
use store_api::region_engine::PartitionRange;
use store_api::storage::ScanReadPolicy;
pub use table::table::scan::assign_partition_ranges;
use table::table::scan::{
    AdaptiveScanParallelism, DEFAULT_MIN_ROWS_PER_SCAN_PARTITION, RegionScanExec,
    assign_partition_ranges_with_min_rows, effective_partition_range_weight,
    series_scan_partitions, unknown_partition_range_weight,
};

use crate::optimizer::global_topk::filtered_scan_below_topk;
use crate::optimizer::scan_partition_aggregate::{
    ScanPartitionAggregateOptions, aggregate_candidate_scan, scan_partitions_are_time_disjoint,
};

/// Optional per-plan configuration override for [`ParallelizeScan`].
#[derive(Debug, Clone)]
pub struct ParallelizeScanOptions {
    /// Minimum known row count required before opening an extra scan partition.
    pub min_rows_per_scan_partition: usize,
}

impl Default for ParallelizeScanOptions {
    fn default() -> Self {
        Self {
            min_rows_per_scan_partition: DEFAULT_MIN_ROWS_PER_SCAN_PARTITION,
        }
    }
}

impl ConfigExtension for ParallelizeScanOptions {
    const PREFIX: &'static str = "parallelize_scan";
}

impl ExtensionOptions for ParallelizeScanOptions {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }

    fn set(&mut self, key: &str, value: &str) -> Result<()> {
        match key {
            "min_rows_per_scan_partition" => {
                self.min_rows_per_scan_partition = value.parse::<usize>().map_err(|err| {
                    DataFusionError::Configuration(format!(
                        "Invalid min_rows_per_scan_partition `{value}`: {err}"
                    ))
                })?;
                Ok(())
            }
            _ => Err(DataFusionError::NotImplemented(format!(
                "ParallelizeScanOptions does not support key `{key}`"
            ))),
        }
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        vec![ConfigEntry {
            key: "min_rows_per_scan_partition".to_string(),
            value: Some(self.min_rows_per_scan_partition.to_string()),
            description: "Minimum known rows per scan output partition",
        }]
    }
}

/// Target DataFusion output partition count (`output_partitions`) and internal
/// scanner concurrency budget (`scanner_target_partitions`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanParallelismPlan {
    /// Number of DataFusion output partitions (`P`).
    pub output_partitions: usize,
    /// Concurrency budget passed to [`store_api::region_engine::PrepareRequest::with_target_partitions`] (`C`).
    pub scanner_target_partitions: usize,
}

pub(crate) fn adaptive_scan_row_budget_target(
    ranges: &[PartitionRange],
    min_rows_per_partition: usize,
    original: usize,
    leaf_partitions: usize,
) -> usize {
    if ranges.iter().any(PartitionRange::has_unknown_rows) {
        return original.max(1);
    }
    let total_rows = ranges
        .iter()
        .map(|range| range.num_rows)
        .fold(0usize, usize::saturating_add);
    total_rows
        .div_ceil(min_rows_per_partition.max(1))
        .max(leaf_partitions)
        .min(original.max(1))
}

fn plan_region_scan_parallelism(
    region_scan_exec: &RegionScanExec,
    target_partitions: usize,
    min_rows_per_partition: usize,
    adaptive_scan_parallelism: bool,
) -> Option<(Vec<PartitionRange>, ScanParallelismPlan)> {
    let scanner_type = region_scan_exec.scanner_type();
    if region_scan_exec.is_partition_set() || scanner_type.as_str() == "SinglePartition" {
        return None;
    }

    let t = target_partitions.max(1);
    let ranges = region_scan_exec.get_partition_ranges();
    let is_series_scan = scanner_type.as_str() == "SeriesScan";
    if is_series_scan
        || matches!(
            region_scan_exec.properties().output_partitioning(),
            Partitioning::Hash(_, _)
        )
    {
        let partitions = if !adaptive_scan_parallelism || !is_series_scan {
            t
        } else if region_scan_exec.distribution()
            == Some(store_api::storage::TimeSeriesDistribution::PerSeries)
        {
            series_scan_partitions(&ranges, region_scan_exec.num_sst_files(), t)
        } else {
            adaptive_scan_row_budget_target(&ranges, min_rows_per_partition, t, 1)
        };
        return Some((
            ranges,
            ScanParallelismPlan {
                output_partitions: partitions,
                scanner_target_partitions: partitions,
            },
        ));
    }

    if t <= 1 || ranges.is_empty() || region_scan_exec.is_proven_empty() {
        return Some((
            ranges,
            ScanParallelismPlan {
                output_partitions: 1,
                scanner_target_partitions: 1,
            },
        ));
    }

    let r = ranges.len();
    if ranges.iter().any(PartitionRange::has_unknown_rows) {
        return Some((
            ranges,
            ScanParallelismPlan {
                output_partitions: r.min(t).max(1),
                scanner_target_partitions: t,
            },
        ));
    }

    let m = min_rows_per_partition.max(1);
    let total_rows = ranges
        .iter()
        .map(|range| range.num_rows)
        .fold(0usize, usize::saturating_add);
    let num_sst_files = region_scan_exec.num_sst_files();
    let c = total_rows.div_ceil(m).max(num_sst_files).clamp(1, t);
    let p = r.min(c).max(1);
    Some((
        ranges,
        ScanParallelismPlan {
            output_partitions: p,
            scanner_target_partitions: c,
        },
    ))
}

pub(crate) fn single_input_region_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<&RegionScanExec> {
    let mut node = plan;
    loop {
        if let Some(scan) = node.downcast_ref::<RegionScanExec>() {
            return Some(scan);
        }
        let is_grouped_aggregate = node
            .downcast_ref::<AggregateExec>()
            .is_some_and(|aggregate| {
                !aggregate.group_expr().is_empty() && !aggregate.group_expr().has_grouping_set()
            });
        if !node.is::<FilterExec>()
            && !node.is::<ProjectionExec>()
            && !is_grouped_aggregate
            && !node.is::<SortExec>()
            && !node.is::<SortPreservingMergeExec>()
            && !node.is::<CoalescePartitionsExec>()
            && !node.is::<LocalLimitExec>()
            && !node.is::<GlobalLimitExec>()
            && !node.is::<OutputRequirementExec>()
        {
            return None;
        }
        let children = node.children();
        if children.len() != 1 {
            return None;
        }
        node = children[0];
    }
}

#[derive(Debug)]
pub struct ParallelizeScan;

impl PhysicalOptimizerRule for ParallelizeScan {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Self::do_optimize(plan, config)
    }

    fn name(&self) -> &str {
        "parallelize_scan"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

impl ParallelizeScan {
    fn do_optimize(
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let min_rows_per_partition = config
            .extensions
            .get::<ParallelizeScanOptions>()
            .map_or(DEFAULT_MIN_ROWS_PER_SCAN_PARTITION, |opts| {
                opts.min_rows_per_scan_partition
            });
        let target_partitions = config.execution.target_partitions;
        let adaptive_scan_parallelism = config
            .extensions
            .get::<AdaptiveScanParallelism>()
            .is_some_and(|options| options.enabled);
        let single_input_chain =
            adaptive_scan_parallelism && single_input_region_scan(&plan).is_some();
        let aggregate_scan = if config
            .extensions
            .get::<ScanPartitionAggregateOptions>()
            .is_some_and(|o| o.max_active > 0)
        {
            aggregate_candidate_scan(&plan)
        } else {
            None
        };

        let mut first_order_expr = None;
        // Scans read by a TopK that keeps one heap, with whether the TopK is descending
        // and whether to force `P = target_partitions` so no `RoundRobinBatch` shuffle
        // blocks `GlobalTopKOverFilteredScan`. Auto mode leaves a single-input chain at
        // its budget because the requirement wrapper bounds the target itself.
        let mut global_topk_scans = Vec::new();
        plan.apply(|node| {
            if let Some(sort) = node.downcast_ref::<SortExec>() {
                let effective_partitions = single_input_region_scan(sort.input())
                    .and_then(|scan| {
                        plan_region_scan_parallelism(
                            scan,
                            target_partitions,
                            min_rows_per_partition,
                            single_input_chain,
                        )
                    })
                    .map(|(_, parallelism)| parallelism.output_partitions)
                    .unwrap_or(target_partitions);
                let preserve_full_partitions = target_partitions > 1
                    && !single_input_chain
                    && filtered_scan_below_topk(sort, target_partitions)?.is_some();
                if let Some(scan) = filtered_scan_below_topk(sort, effective_partitions)? {
                    global_topk_scans.push((
                        scan as *const RegionScanExec,
                        sort.expr().first().options.descending,
                        preserve_full_partitions,
                    ));
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;

        let result = plan
            .transform_down(|plan| {
                if let Some(sort_exec) = plan.downcast_ref::<SortExec>() {
                    // save the first order expr
                    first_order_expr = Some(sort_exec.expr().first()).cloned();
                } else if let Some(region_scan_exec) = plan.downcast_ref::<RegionScanExec>() {
                    let Some((ranges, mut parallelism)) = plan_region_scan_parallelism(
                        region_scan_exec,
                        target_partitions,
                        min_rows_per_partition,
                        single_input_chain,
                    ) else {
                        return Ok(Transformed::no(plan));
                    };
                    let global_topk_entry = global_topk_scans
                        .iter()
                        .find(|(scan, _, _)| std::ptr::eq(*scan, region_scan_exec))
                        .map(|(_, descending, preserve_full)| (*descending, *preserve_full));
                    if let Some((_, true)) = global_topk_entry
                        && !region_scan_exec.is_proven_empty()
                    {
                        let p = target_partitions.max(1);
                        parallelism = ScanParallelismPlan {
                            output_partitions: p,
                            scanner_target_partitions: p,
                        };
                    }
                    let total_range_num = ranges.len();
                    let expected_partition_num = parallelism.output_partitions;
                    let by_key = region_scan_exec.request().read_policy == ScanReadPolicy::BulkOnce
                        && region_scan_exec.table_progress().is_some();
                    let aggregate_time_unit = aggregate_scan
                        .filter(|(scan, _)| {
                            std::ptr::eq(*scan, region_scan_exec as *const RegionScanExec)
                        })
                        .map(|(_, unit)| unit);

                    // assign ranges to each partition
                    let global_topk_descending =
                        global_topk_entry.map(|(descending, _)| descending);
                    let mut partition_ranges = match global_topk_descending {
                        // The scan skips a range once the TopK threshold excludes the
                        // range's time span. Dealing ranges in time order makes the first
                        // range of every partition one of the newest (or oldest), so the
                        // threshold forms before older ranges are read.
                        Some(descending) => assign_partition_ranges_by_time_with_min_rows(
                            ranges,
                            expected_partition_num,
                            descending,
                            min_rows_per_partition,
                        ),
                        None if by_key => assign_partition_ranges_by_key_with_min_rows(
                            ranges,
                            expected_partition_num,
                            min_rows_per_partition,
                        ),
                        // A bulk-once scan, such as an export, reads every range. Dealing
                        // ranges oldest first moves its partitions through time together.
                        None if region_scan_exec.request().read_policy
                            == ScanReadPolicy::BulkOnce =>
                        {
                            assign_partition_ranges_by_time_with_min_rows(
                                ranges,
                                expected_partition_num,
                                false,
                                min_rows_per_partition,
                            )
                        }
                        None => {
                            let grouped = aggregate_time_unit.and_then(|unit| {
                                let partitions = assign_partition_ranges_by_time_groups(
                                    &ranges,
                                    expected_partition_num,
                                    min_rows_per_partition,
                                    unit,
                                )?;
                                // Validate scanner limits before `prepare` consumes
                                // scanner state. A rejected grouped assignment falls
                                // back to the ordinary assignment so the scanner is
                                // still prepared only once.
                                if let Err(err) = region_scan_exec.preflight_adaptive_partitions(
                                    &partitions,
                                    parallelism.scanner_target_partitions,
                                ) {
                                    debug!(
                                        "Time-grouped partition ranges rejected by scanner preflight; using ordinary assignment: {err}"
                                    );
                                    return None;
                                }
                                Some(partitions)
                            });
                            match grouped {
                                Some(partitions) => partitions,
                                None => assign_partition_ranges_with_min_rows(
                                    ranges,
                                    expected_partition_num,
                                    min_rows_per_partition,
                                ),
                            }
                        }
                    };
                    debug!(
                        "Assign {total_range_num} ranges to {} output partitions (expected={expected_partition_num}, scanner_target_partitions={})",
                        partition_ranges.len(),
                        parallelism.scanner_target_partitions
                    );

                    // Sort the ranges in each partition based on the order expr
                    //
                    // This optimistically assumes that the first order expr is on the time index column
                    // to skip the validation of the order expr. As it's not harmful if this condition
                    // is not met.
                    if by_key {
                        // The exporter relies on the key order within each partition.
                    } else if let Some(order_expr) = &first_order_expr
                        && order_expr.options.descending
                    {
                        for ranges in partition_ranges.iter_mut() {
                            // Primary: end descending (larger end first)
                            // Secondary: start descending (shorter range first when ends are equal)
                            ranges.sort_by(|a, b| {
                                b.end.cmp(&a.end).then_with(|| b.start.cmp(&a.start))
                            });
                        }
                    } else {
                        for ranges in partition_ranges.iter_mut() {
                            // Primary: start ascending (smaller start first)
                            // Secondary: end ascending (shorter range first when starts are equal)
                            ranges.sort_by(|a, b| {
                                a.start.cmp(&b.start).then_with(|| a.end.cmp(&b.end))
                            });
                        }
                    }

                    // update the partition ranges with decoupled (P, C)
                    let new_exec = region_scan_exec
                        .with_adaptive_partitions(
                            partition_ranges,
                            parallelism.scanner_target_partitions,
                        )
                        .map_err(|e| DataFusionError::External(e.into_inner()))?;
                    return Ok(Transformed::yes(Arc::new(new_exec)));
                }

                // The plan might be modified, but it's modified in-place so we always return
                // Transformed::no(plan) to indicate there is no "new child"
                Ok(Transformed::no(plan))
            })?
            .data;

        Ok(result)
    }
}

/// Assigns ranges in time order, newest first when `descending`, each to the partition
/// with the fewest rows so far, then the fewest ranges. Every partition starts with one
/// of the newest ranges, and the rows stay balanced when range sizes vary. Ranges of
/// old files may report 0 rows, meaning unknown; the range count spreads those.
#[cfg(test)]
fn assign_partition_ranges_by_time(
    ranges: Vec<PartitionRange>,
    expected_partition_num: usize,
    descending: bool,
) -> Vec<Vec<PartitionRange>> {
    assign_partition_ranges_by_time_with_min_rows(
        ranges,
        expected_partition_num,
        descending,
        DEFAULT_MIN_ROWS_PER_SCAN_PARTITION,
    )
}

fn assign_partition_ranges_by_time_with_min_rows(
    mut ranges: Vec<PartitionRange>,
    expected_partition_num: usize,
    descending: bool,
    min_rows_per_partition: usize,
) -> Vec<Vec<PartitionRange>> {
    let expected_partition_num = expected_partition_num.max(1);
    if descending {
        ranges.sort_by(|a, b| b.end.cmp(&a.end).then_with(|| b.start.cmp(&a.start)));
    } else {
        ranges.sort_by(|a, b| a.start.cmp(&b.start).then_with(|| a.end.cmp(&b.end)));
    }
    assign_ranges_to_partitions_with_min_rows(
        ranges,
        expected_partition_num,
        min_rows_per_partition,
    )
}

/// Assigns ranges in key order, so that all partitions move through the keys together
/// and a table is read in one go from all files.
fn assign_partition_ranges_by_key_with_min_rows(
    mut ranges: Vec<PartitionRange>,
    expected_partition_num: usize,
    min_rows_per_partition: usize,
) -> Vec<Vec<PartitionRange>> {
    ranges.sort_by_key(|range| range.identifier);
    assign_ranges_to_partitions_with_min_rows(
        ranges,
        expected_partition_num,
        min_rows_per_partition,
    )
}

/// Deals ranges in order, each to the partition with the fewest effective rows so far,
/// then the fewest ranges.
fn assign_ranges_to_partitions_with_min_rows(
    ranges: Vec<PartitionRange>,
    expected_partition_num: usize,
    min_rows_per_partition: usize,
) -> Vec<Vec<PartitionRange>> {
    let expected_partition_num = expected_partition_num.max(1);
    let unknown_weight = unknown_partition_range_weight(&ranges, min_rows_per_partition);
    let mut partition_ranges = vec![vec![]; expected_partition_num];
    let mut partition_rows = vec![0usize; expected_partition_num];
    for range in ranges {
        let target = (0..expected_partition_num)
            .min_by_key(|&i| (partition_rows[i], partition_ranges[i].len(), i))
            .unwrap();
        let weight = effective_partition_range_weight(&range, unknown_weight);
        partition_rows[target] = partition_rows[target].saturating_add(weight);
        partition_ranges[target].push(range);
    }
    partition_ranges
}

/// One indivisible block of overlapping time ranges.
struct TimeGroup {
    /// Exclusive upper bound of the group's time envelope.
    end: i64,
    weight: usize,
    ranges: Vec<PartitionRange>,
}

/// Re-partitions the raw ranges for a time-range aggregate candidate.
///
/// Ranges whose half-open time envelopes overlap form one indivisible group, so
/// overlapping row groups are never split across scan partitions. Groups are
/// dealt in time order into at most `expected_partition_num` contiguous,
/// non-empty partitions while minimizing the largest partition's effective row
/// weight. The result must pass [`scan_partitions_are_time_disjoint`]; `None`
/// falls back to the ordinary row-balanced assignment.
fn assign_partition_ranges_by_time_groups(
    ranges: &[PartitionRange],
    expected_partition_num: usize,
    min_rows_per_partition: usize,
    unit: TimeUnit,
) -> Option<Vec<Vec<PartitionRange>>> {
    if expected_partition_num < 2 || ranges.is_empty() {
        return None;
    }
    let unknown_weight = unknown_partition_range_weight(ranges, min_rows_per_partition);
    let mut sorted = ranges.to_vec();
    sorted.sort_by(|a, b| {
        a.start
            .value()
            .cmp(&b.start.value())
            .then_with(|| a.end.value().cmp(&b.end.value()))
            .then_with(|| a.identifier.cmp(&b.identifier))
    });
    let mut groups: Vec<TimeGroup> = Vec::new();
    let mut current: Option<TimeGroup> = None;
    for range in sorted {
        let weight = effective_partition_range_weight(&range, unknown_weight);
        if let Some(group) = current.as_mut()
            && range.start.value() < group.end
        {
            group.end = group.end.max(range.end.value());
            group.weight = group.weight.saturating_add(weight);
            group.ranges.push(range);
        } else {
            if let Some(group) = current.take() {
                groups.push(group);
            }
            current = Some(TimeGroup {
                end: range.end.value(),
                weight,
                ranges: vec![range],
            });
        }
    }
    if let Some(group) = current {
        groups.push(group);
    }
    let partition_count = expected_partition_num.min(groups.len());
    if partition_count < 2 {
        return None;
    }
    let weights: Vec<usize> = groups.iter().map(|group| group.weight).collect();
    let blocks = split_time_groups_by_rows(&weights, partition_count)?;
    let partitions: Vec<Vec<PartitionRange>> = blocks
        .into_iter()
        .map(|(start, end)| {
            let mut partition = Vec::new();
            for group in &groups[start..end] {
                partition.extend_from_slice(&group.ranges);
            }
            partition
        })
        .collect();
    if !scan_partitions_are_time_disjoint(&partitions, unit) {
        return None;
    }
    Some(partitions)
}

/// Splits `weights` into `partition_count` contiguous non-empty blocks,
/// minimizing the largest block sum. Returns the half-open block index ranges.
fn split_time_groups_by_rows(
    weights: &[usize],
    partition_count: usize,
) -> Option<Vec<(usize, usize)>> {
    let unit_count = weights.len();
    if partition_count == 0 || partition_count > unit_count {
        return None;
    }
    if partition_count == 1 {
        return Some(vec![(0, unit_count)]);
    }
    let total = weights
        .iter()
        .fold(0usize, |sum, &weight| sum.saturating_add(weight));
    if total == 0 {
        return Some(split_time_groups_by_count(unit_count, partition_count));
    }
    let mut low = weights.iter().copied().max().unwrap_or(0);
    let mut high = total;
    while low < high {
        let mid = low + (high - low) / 2;
        if can_split_time_groups(weights, partition_count, mid) {
            high = mid;
        } else {
            low = mid + 1;
        }
    }
    let mut blocks = Vec::with_capacity(partition_count);
    let mut start = 0usize;
    let mut remaining = partition_count;
    while remaining > 1 {
        let max_end = unit_count - (remaining - 1);
        let mut end = start;
        let mut sum = 0usize;
        while end < max_end && sum.saturating_add(weights[end]) <= low {
            sum = sum.saturating_add(weights[end]);
            end += 1;
        }
        if end == start {
            return None;
        }
        blocks.push((start, end));
        start = end;
        remaining -= 1;
    }
    blocks.push((start, unit_count));
    Some(blocks)
}

fn can_split_time_groups(weights: &[usize], partition_count: usize, max_weight: usize) -> bool {
    let mut chunks = 1usize;
    let mut sum = 0usize;
    for &weight in weights {
        if weight > max_weight {
            return false;
        }
        if sum.saturating_add(weight) > max_weight {
            chunks += 1;
            if chunks > partition_count {
                return false;
            }
            sum = weight;
        } else {
            sum = sum.saturating_add(weight);
        }
    }
    true
}

fn split_time_groups_by_count(unit_count: usize, partition_count: usize) -> Vec<(usize, usize)> {
    let base = unit_count / partition_count;
    let extra = unit_count % partition_count;
    let mut blocks = Vec::with_capacity(partition_count);
    let mut start = 0usize;
    for partition in 0..partition_count {
        let len = if partition < extra { base + 1 } else { base };
        blocks.push((start, start + len));
        start += len;
    }
    blocks
}

#[cfg(test)]
mod test {
    use common_time::Timestamp;
    use common_time::timestamp::TimeUnit;
    use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::union::UnionExec;
    use datafusion_physical_expr::expressions::Column;
    use store_api::region_engine::PartitionRange;

    use super::*;
    use crate::optimizer::test_util::{
        body_is_not_null, sort_by, unassigned_log_region_scan, unassigned_seq_region_scan,
    };

    /// Consecutive ten-millisecond ranges with the given row counts, oldest first.
    fn time_ranges(rows: &[usize]) -> Vec<PartitionRange> {
        rows.iter()
            .enumerate()
            .map(|(i, &num_rows)| PartitionRange {
                start: Timestamp::new(i as i64 * 10, TimeUnit::Millisecond),
                end: Timestamp::new(i as i64 * 10 + 10, TimeUnit::Millisecond),
                num_rows,
                identifier: i,
                num_rows_unknown: false,
            })
            .collect()
    }

    /// Older ranges are larger, as compacted files usually are, so assigning by rows
    /// alone starts a partition with an old range.
    const SHRINKING: [usize; 8] = [800, 700, 600, 500, 400, 300, 200, 100];

    #[test]
    fn test_assign_by_time() {
        let firsts = |partitions: Vec<Vec<PartitionRange>>| {
            let mut ids: Vec<_> = partitions.iter().map(|p| p[0].identifier).collect();
            ids.sort();
            ids
        };
        let assign = |rows: &[usize], partitions, descending| {
            assign_partition_ranges_by_time(time_ranges(rows), partitions, descending)
        };
        // Every partition starts with one of the newest (or oldest) ranges.
        assert_eq!(vec![5, 6, 7], firsts(assign(&SHRINKING, 3, true)));
        assert_eq!(vec![0, 1, 2], firsts(assign(&SHRINKING, 3, false)));
        // Rows stay balanced: when fewer than `fetch` rows match, every range is read.
        let rows: Vec<usize> = assign(&[1000, 1, 1000, 1], 2, false)
            .iter()
            .map(|p| p.iter().map(|r| r.num_rows).sum())
            .collect();
        assert_eq!(vec![1001, 1001], rows);
        // Ranges of old files report 0 rows, meaning unknown, and are spread by count.
        let counts: Vec<_> = assign(&[0, 0, 0, 0], 2, true)
            .iter()
            .map(Vec::len)
            .collect();
        assert_eq!(vec![2, 2], counts);

        // Mixed ranges (large known subtotal + unknown legacy SST) keep their known row subtotal
        // as weight floor, so two 1M-row mixed ranges are separated across partitions even when
        // interleaved with 8,192-row known ranges in time order.
        let mixed_ranges = vec![
            PartitionRange {
                start: Timestamp::new(0, TimeUnit::Second),
                end: Timestamp::new(10, TimeUnit::Second),
                num_rows: 1_000_000,
                identifier: 0,
                num_rows_unknown: true,
            },
            PartitionRange {
                start: Timestamp::new(10, TimeUnit::Second),
                end: Timestamp::new(20, TimeUnit::Second),
                num_rows: 8_192,
                identifier: 1,
                num_rows_unknown: false,
            },
            PartitionRange {
                start: Timestamp::new(20, TimeUnit::Second),
                end: Timestamp::new(30, TimeUnit::Second),
                num_rows: 8_192,
                identifier: 2,
                num_rows_unknown: false,
            },
            PartitionRange {
                start: Timestamp::new(30, TimeUnit::Second),
                end: Timestamp::new(40, TimeUnit::Second),
                num_rows: 1_000_000,
                identifier: 3,
                num_rows_unknown: true,
            },
        ];
        let assigned = assign_partition_ranges_by_time(mixed_ranges, 2, false);
        let big_per_partition: Vec<usize> = assigned
            .iter()
            .map(|p| p.iter().filter(|r| r.num_rows == 1_000_000).count())
            .collect();
        assert_eq!(big_per_partition, vec![1, 1]);
    }

    #[test]
    fn single_input_region_scan_allows_filtered_ordinary_grouped_aggregate() {
        let filter = body_is_not_null(unassigned_log_region_scan(
            time_ranges(&[1]),
            ScanReadPolicy::Default,
        ));
        let aggregate = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                PhysicalGroupBy::new_single(vec![(
                    Arc::new(Column::new("ts", 1)) as _,
                    "ts".to_string(),
                )]),
                vec![],
                vec![],
                filter,
                unassigned_log_region_scan(time_ranges(&[1]), ScanReadPolicy::Default).schema(),
            )
            .unwrap(),
        ) as Arc<dyn ExecutionPlan>;

        assert!(single_input_region_scan(&aggregate).is_some());
    }

    #[test]
    fn single_input_region_scan_rejects_global_and_grouping_set_aggregates() {
        let make_aggregate = |group_by| {
            let input = unassigned_log_region_scan(time_ranges(&[1]), ScanReadPolicy::Default);
            Arc::new(
                AggregateExec::try_new(
                    AggregateMode::Single,
                    group_by,
                    vec![],
                    vec![],
                    input.clone(),
                    input.schema(),
                )
                .unwrap(),
            ) as Arc<dyn ExecutionPlan>
        };
        let global = make_aggregate(PhysicalGroupBy::new_single(vec![]));
        let grouping_set = make_aggregate(PhysicalGroupBy::new(
            vec![(Arc::new(Column::new("ts", 1)) as _, "ts".to_string())],
            vec![],
            vec![vec![false]],
            true,
        ));

        assert!(single_input_region_scan(&global).is_none());
        assert!(single_input_region_scan(&grouping_set).is_none());
    }

    #[test]
    fn single_input_region_scan_rejects_row_expanding_operators() {
        use datafusion::logical_expr::{EmptyRelation, LogicalPlan};
        use datafusion_common::DFSchema;
        use promql::extension_plan::InstantManipulate;

        let scan = unassigned_log_region_scan(time_ranges(&[1]), ScanReadPolicy::Default);
        let input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from(scan.schema()).unwrap()),
        });
        // A single sample can cover every step within the lookback window.
        let instant = InstantManipulate::new(
            0,
            60_000,
            300_000,
            1_000,
            0,
            "ts".into(),
            vec![],
            None,
            input,
        )
        .to_execution_plan(Arc::clone(&scan));
        assert!(single_input_region_scan(&instant).is_none());

        let local_limit = Arc::new(LocalLimitExec::new(scan, 10)) as Arc<dyn ExecutionPlan>;
        assert!(single_input_region_scan(&local_limit).is_some());
    }

    #[test]
    fn test_only_filtered_time_topk_scans_get_time_ordered_ranges() {
        let filter = body_is_not_null(unassigned_log_region_scan(
            time_ranges(&SHRINKING),
            ScanReadPolicy::Default,
        ));
        let topk = Arc::new(sort_by(filter, Column::new("ts", 1), true).with_fetch(Some(100)));
        // A sibling scan that no TopK reads must keep the row-balanced assignment.
        let plan = UnionExec::try_new(vec![
            topk,
            unassigned_log_region_scan(time_ranges(&SHRINKING), ScanReadPolicy::Default),
        ])
        .unwrap();

        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 3;
        config.extensions.insert(ParallelizeScanOptions {
            min_rows_per_scan_partition: 1,
        });
        let plan = ParallelizeScan.optimize(plan, &config).unwrap();

        let mut assignments = vec![];
        plan.apply(|node| {
            if let Some(scan) = node.downcast_ref::<RegionScanExec>() {
                assignments.push(members(&scan.get_uncollapsed_partition_ranges()));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert_eq!(
            vec![
                members(&assign_partition_ranges_by_time(
                    time_ranges(&SHRINKING),
                    3,
                    true
                )),
                members(&assign_partition_ranges(time_ranges(&SHRINKING), 3)),
            ],
            assignments
        );
    }

    #[test]
    fn test_bulk_once_scans_get_ascending_time_ordered_ranges() {
        // Newer ranges are larger, so the row-balanced assignment differs.
        const GROWING: [usize; 8] = [100, 200, 300, 400, 500, 600, 700, 800];
        // A sibling default scan must keep the row-balanced assignment.
        let plan = UnionExec::try_new(vec![
            unassigned_log_region_scan(time_ranges(&GROWING), ScanReadPolicy::BulkOnce),
            unassigned_log_region_scan(time_ranges(&GROWING), ScanReadPolicy::Default),
        ])
        .unwrap();

        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 3;
        config.extensions.insert(ParallelizeScanOptions {
            min_rows_per_scan_partition: 1,
        });
        let plan = ParallelizeScan.optimize(plan, &config).unwrap();

        let mut assignments = vec![];
        plan.apply(|node| {
            if let Some(scan) = node.downcast_ref::<RegionScanExec>() {
                assignments.push(scan.get_uncollapsed_partition_ranges());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        let by_time = assign_partition_ranges_by_time(time_ranges(&GROWING), 3, false);
        let by_rows = assign_partition_ranges(time_ranges(&GROWING), 3);
        assert_ne!(members(&by_time), members(&by_rows));
        assert_eq!(
            vec![members(&by_time), members(&by_rows)],
            assignments.iter().map(|p| members(p)).collect::<Vec<_>>()
        );
        // Every partition of the bulk-once scan starts with one of the oldest ranges.
        let mut firsts: Vec<_> = assignments[0].iter().map(|p| p[0].identifier).collect();
        firsts.sort();
        assert_eq!(vec![0, 1, 2], firsts);
    }

    /// The range identifiers of each partition, ignoring order within and across
    /// partitions.
    fn members(partitions: &[Vec<PartitionRange>]) -> Vec<Vec<usize>> {
        let mut members: Vec<Vec<usize>> = partitions
            .iter()
            .map(|p| {
                let mut ids: Vec<_> = p.iter().map(|r| r.identifier).collect();
                ids.sort();
                ids
            })
            .collect();
        members.sort();
        members
    }

    /// Builds a config whose scan partition options use `max_active`.
    /// Zero disables the scan partition assignment; a positive value bounds
    /// active execution streams without changing the physical partition count.
    fn scan_partition_config(max_active: usize) -> ConfigOptions {
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 4;
        config.extensions.insert(ParallelizeScanOptions {
            min_rows_per_scan_partition: 1,
        });
        config
            .extensions
            .insert(ScanPartitionAggregateOptions { max_active });
        config
    }

    fn grouped_aggregate_plan(
        scan: Arc<dyn ExecutionPlan>,
        group_column: (&str, usize),
    ) -> Arc<dyn ExecutionPlan> {
        let (name, index) = group_column;
        let partial = AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![(
                Arc::new(Column::new(name, index)) as _,
                name.to_string(),
            )]),
            vec![],
            vec![],
            scan.clone(),
            scan.schema(),
        )
        .unwrap();
        let final_group = partial.group_expr().as_final();
        let partial: Arc<dyn ExecutionPlan> = Arc::new(partial);
        Arc::new(
            AggregateExec::try_new(
                AggregateMode::FinalPartitioned,
                final_group,
                vec![],
                vec![],
                Arc::clone(&partial),
                scan.schema(),
            )
            .unwrap(),
        )
    }

    fn optimized_region_scan(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let mut found = None;
        plan.apply(|node| {
            if node.is::<RegionScanExec>() {
                found = Some(Arc::clone(node));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        found.expect("region scan")
    }

    /// Twelve non-overlapping SSTs, each holding eleven row groups with the same
    /// half-open time span.
    fn same_time_sst_ranges(sst_count: usize, ranges_per_sst: usize) -> Vec<PartitionRange> {
        let mut ranges = Vec::with_capacity(sst_count * ranges_per_sst);
        for sst in 0..sst_count {
            let start = sst as i64 * 10;
            for rg in 0..ranges_per_sst {
                ranges.push(PartitionRange {
                    start: Timestamp::new(start, TimeUnit::Millisecond),
                    end: Timestamp::new(start + 10, TimeUnit::Millisecond),
                    num_rows: 1,
                    identifier: sst * ranges_per_sst + rg,
                    num_rows_unknown: false,
                });
            }
        }
        ranges
    }

    #[test]
    fn test_time_group_assignment_keeps_overlap_together_and_balances_rows() {
        let ranges = vec![
            PartitionRange {
                start: Timestamp::new(0, TimeUnit::Millisecond),
                end: Timestamp::new(10, TimeUnit::Millisecond),
                num_rows: 8,
                identifier: 0,
                num_rows_unknown: false,
            },
            PartitionRange {
                start: Timestamp::new(5, TimeUnit::Millisecond),
                end: Timestamp::new(15, TimeUnit::Millisecond),
                num_rows: 8,
                identifier: 1,
                num_rows_unknown: false,
            },
            PartitionRange {
                start: Timestamp::new(20, TimeUnit::Millisecond),
                end: Timestamp::new(30, TimeUnit::Millisecond),
                num_rows: 8,
                identifier: 2,
                num_rows_unknown: false,
            },
            PartitionRange {
                start: Timestamp::new(30, TimeUnit::Millisecond),
                end: Timestamp::new(40, TimeUnit::Millisecond),
                num_rows: 8,
                identifier: 3,
                num_rows_unknown: false,
            },
        ];
        let partitions =
            assign_partition_ranges_by_time_groups(&ranges, 2, 1, TimeUnit::Millisecond)
                .expect("grouped partitions");
        let identifiers: Vec<Vec<usize>> = partitions
            .iter()
            .map(|partition| partition.iter().map(|range| range.identifier).collect())
            .collect();
        // The overlapping pair is one weight-16 group; the only contiguous
        // two-partition split minimizing the largest weight is [0,1] | [2,3].
        assert_eq!(identifiers, vec![vec![0, 1], vec![2, 3]]);

        // Fewer indivisible groups than the original partition count emits fewer
        // non-empty partitions.
        let capped = assign_partition_ranges_by_time_groups(&ranges, 4, 1, TimeUnit::Millisecond)
            .expect("capped partitions");
        assert_eq!(capped.len(), 3);
        assert!(capped.iter().all(|partition| !partition.is_empty()));

        // A range that the existing partition time validation rejects makes the
        // grouped allocation fall back instead of returning invalid partitions.
        let invalid = vec![
            ranges[0],
            PartitionRange {
                start: Timestamp::new(10, TimeUnit::Millisecond),
                end: Timestamp::new(10, TimeUnit::Millisecond),
                ..ranges[1]
            },
        ];
        assert!(
            assign_partition_ranges_by_time_groups(&invalid, 2, 1, TimeUnit::Millisecond).is_none()
        );
        assert_eq!(
            split_time_groups_by_rows(&[0, 0, 0, 0, 0], 2),
            Some(vec![(0, 3), (3, 5)])
        );
    }

    #[test]
    fn test_parallelize_scan_groups_overlapping_ranges_only_for_aggregate_candidate() {
        let ranges = same_time_sst_ranges(12, 11);
        let expected = members(&assign_partition_ranges_with_min_rows(ranges.clone(), 4, 1));

        // `max_active = 0` keeps the ordinary row-balanced assignment.
        let scan = unassigned_seq_region_scan(ranges.clone(), ScanReadPolicy::Default);
        let plan = ParallelizeScan
            .optimize(
                grouped_aggregate_plan(scan, ("ts", 1)),
                &scan_partition_config(0),
            )
            .unwrap();
        let scan = optimized_region_scan(&plan);
        let disabled = scan
            .downcast_ref::<RegionScanExec>()
            .unwrap()
            .get_uncollapsed_partition_ranges();
        assert_eq!(members(&disabled), expected);
        assert!(!scan_partitions_are_time_disjoint(
            &disabled,
            TimeUnit::Millisecond
        ));

        // Enabled scan partition assignment on a timestamp-grouped SeqScan candidate
        // splits the twelve disjoint SST groups into four contiguous, row-balanced
        // partitions. `max_active = 2` bounds active streams, not physical partitions.
        let scan = unassigned_seq_region_scan(ranges.clone(), ScanReadPolicy::Default);
        let plan = ParallelizeScan
            .optimize(
                grouped_aggregate_plan(scan, ("ts", 1)),
                &scan_partition_config(2),
            )
            .unwrap();
        let scan = optimized_region_scan(&plan);
        let grouped = scan
            .downcast_ref::<RegionScanExec>()
            .unwrap()
            .get_uncollapsed_partition_ranges();
        assert_eq!(grouped.len(), 4);
        assert_eq!(
            grouped.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![33, 33, 33, 33]
        );
        for (partition_idx, partition) in grouped.iter().enumerate() {
            let start = partition_idx as i64 * 30;
            assert!(
                partition
                    .iter()
                    .all(|range| range.start.value() >= start && range.end.value() <= start + 30),
                "partition {partition_idx} is not time-contiguous: {partition:?}"
            );
        }
        assert!(scan_partitions_are_time_disjoint(
            &grouped,
            TimeUnit::Millisecond
        ));
        assert_ne!(members(&grouped), expected);

        // A bare scan with the scan partition option enabled still uses the ordinary assignment.
        let scan = unassigned_seq_region_scan(ranges.clone(), ScanReadPolicy::Default);
        let plan = ParallelizeScan
            .optimize(scan, &scan_partition_config(2))
            .unwrap();
        let bare = optimized_region_scan(&plan);
        let bare = bare
            .downcast_ref::<RegionScanExec>()
            .unwrap()
            .get_uncollapsed_partition_ranges();
        assert_eq!(members(&bare), expected);

        // Grouping by anything other than the raw time column is not a candidate.
        let scan = unassigned_seq_region_scan(ranges, ScanReadPolicy::Default);
        let plan = ParallelizeScan
            .optimize(
                grouped_aggregate_plan(scan, ("body", 0)),
                &scan_partition_config(2),
            )
            .unwrap();
        let scan = optimized_region_scan(&plan);
        let other_group = scan
            .downcast_ref::<RegionScanExec>()
            .unwrap()
            .get_uncollapsed_partition_ranges();
        assert_eq!(members(&other_group), expected);
    }

    #[test]
    fn test_parallelize_scan_falls_back_when_time_groups_cannot_split() {
        let ranges: Vec<PartitionRange> = (0..6)
            .map(|identifier| PartitionRange {
                start: Timestamp::new(0, TimeUnit::Millisecond),
                end: Timestamp::new(10, TimeUnit::Millisecond),
                num_rows: 1,
                identifier,
                num_rows_unknown: false,
            })
            .collect();
        let scan = unassigned_seq_region_scan(ranges.clone(), ScanReadPolicy::Default);
        let plan = ParallelizeScan
            .optimize(
                grouped_aggregate_plan(scan, ("ts", 1)),
                &scan_partition_config(2),
            )
            .unwrap();
        let scan = optimized_region_scan(&plan);
        let actual = scan
            .downcast_ref::<RegionScanExec>()
            .unwrap()
            .get_uncollapsed_partition_ranges();
        let expected = members(&assign_partition_ranges_with_min_rows(ranges, 4, 1));
        assert_eq!(members(&actual), expected);
    }

    /// Three disjoint ranges with rows `[2, 10, 2]` and source counts
    /// `[2, 1, 2]`. At `target = 2`, `scan_memory_limit = 0` and
    /// `max_concurrent_scan_files = 3`, the ordinary row-balanced assignment
    /// needs `max(2, 2) + 1 = 3` concurrent files while the contiguous
    /// time-grouped assignment needs `max(2, 1) + 2 = 4`. The grouped
    /// assignment must fail its non-consuming preflight and fall back without a
    /// second prepare.
    #[test]
    fn test_time_grouped_assignment_falls_back_when_scan_file_limit_rejects_it() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use common_error::ext::{BoxedError, PlainError};
        use common_error::status_code::StatusCode;
        use common_recordbatch::{EmptyRecordBatchStream, SendableRecordBatchStream};
        use datafusion::physical_plan::display::{DisplayAs, DisplayFormatType};
        use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
        use datatypes::schema::SchemaRef;
        use store_api::metadata::RegionMetadataRef;
        use store_api::region_engine::{
            PrepareRequest, QueryScanContext, RegionScanner, ScannerProperties,
        };
        use store_api::storage::{RegionId, ScanRequest};

        use crate::optimizer::test_util::log_region_metadata;

        #[derive(Debug)]
        struct LimitedSeqScan {
            metadata: RegionMetadataRef,
            properties: ScannerProperties,
            sources_per_range: Vec<usize>,
            max_concurrent_scan_files: usize,
            scan_memory_limit: usize,
            preflight_calls: Arc<AtomicUsize>,
            prepare_calls: Arc<AtomicUsize>,
        }

        impl LimitedSeqScan {
            /// Mirrors Mito `SeqScan::check_scan_limit`: partitions scan in
            /// parallel, so their per-partition maximum file counts sum.
            fn exceeds_file_limit(&self, partitions: &[Vec<PartitionRange>]) -> bool {
                if self.scan_memory_limit > 0 {
                    return false;
                }
                let total_max_files: usize = partitions
                    .iter()
                    .map(|partition| {
                        partition
                            .iter()
                            .map(|range| self.sources_per_range[range.identifier])
                            .max()
                            .unwrap_or(0)
                    })
                    .sum();
                total_max_files > self.max_concurrent_scan_files
            }

            fn too_many_files() -> BoxedError {
                BoxedError::new(PlainError::new(
                    "Too many files to read concurrently".to_string(),
                    StatusCode::RateLimited,
                ))
            }
        }

        impl DisplayAs for LimitedSeqScan {
            fn fmt_as(
                &self,
                _t: DisplayFormatType,
                f: &mut std::fmt::Formatter<'_>,
            ) -> std::fmt::Result {
                f.write_str("SeqScan")
            }
        }

        impl RegionScanner for LimitedSeqScan {
            fn name(&self) -> &str {
                "SeqScan"
            }

            fn properties(&self) -> &ScannerProperties {
                &self.properties
            }

            fn schema(&self) -> SchemaRef {
                self.metadata.schema.clone()
            }

            fn metadata(&self) -> RegionMetadataRef {
                self.metadata.clone()
            }

            fn preflight_prepare(
                &self,
                partitions: &[Vec<PartitionRange>],
                _target_partitions: usize,
            ) -> Result<(), BoxedError> {
                self.preflight_calls.fetch_add(1, Ordering::Relaxed);
                if self.exceeds_file_limit(partitions) {
                    return Err(Self::too_many_files());
                }
                Ok(())
            }

            fn prepare(&mut self, request: PrepareRequest) -> Result<(), BoxedError> {
                self.prepare_calls.fetch_add(1, Ordering::Relaxed);
                if request
                    .ranges
                    .as_deref()
                    .is_some_and(|partitions| self.exceeds_file_limit(partitions))
                {
                    return Err(Self::too_many_files());
                }
                self.properties.prepare(request);
                Ok(())
            }

            fn scan_partition(
                &self,
                _ctx: &QueryScanContext,
                _metrics_set: &ExecutionPlanMetricsSet,
                _partition: usize,
            ) -> Result<SendableRecordBatchStream, BoxedError> {
                Ok(Box::pin(EmptyRecordBatchStream::new(self.schema())))
            }

            fn has_predicate_without_region(&self) -> bool {
                false
            }

            fn add_dyn_filter_to_predicate(
                &mut self,
                filter_exprs: Vec<Arc<dyn datafusion_physical_expr::PhysicalExpr>>,
            ) -> Vec<bool> {
                vec![false; filter_exprs.len()]
            }

            fn set_logical_region(&mut self, _logical_region: bool) {}

            fn set_query_load_region_id(&mut self, _region_id: RegionId) {}
        }

        let ranges = vec![
            PartitionRange {
                start: Timestamp::new(0, TimeUnit::Millisecond),
                end: Timestamp::new(10, TimeUnit::Millisecond),
                num_rows: 2,
                identifier: 0,
                num_rows_unknown: false,
            },
            PartitionRange {
                start: Timestamp::new(10, TimeUnit::Millisecond),
                end: Timestamp::new(20, TimeUnit::Millisecond),
                num_rows: 10,
                identifier: 1,
                num_rows_unknown: false,
            },
            PartitionRange {
                start: Timestamp::new(20, TimeUnit::Millisecond),
                end: Timestamp::new(30, TimeUnit::Millisecond),
                num_rows: 2,
                identifier: 2,
                num_rows_unknown: false,
            },
        ];
        let sources_per_range = [2usize, 1, 2];
        let max_files = |partitions: &[Vec<PartitionRange>]| -> usize {
            partitions
                .iter()
                .map(|partition| {
                    partition
                        .iter()
                        .map(|range| sources_per_range[range.identifier])
                        .max()
                        .unwrap_or(0)
                })
                .sum()
        };

        // The contiguous split is 2 + 2 files and would fail; the ordinary
        // row-balanced split is 2 + 1 files and succeeds.
        let grouped =
            assign_partition_ranges_by_time_groups(&ranges, 2, 1, TimeUnit::Millisecond).unwrap();
        assert_eq!(members(&grouped), vec![vec![0, 1], vec![2]]);
        assert_eq!(max_files(&grouped), 4);
        let ordinary = assign_partition_ranges_with_min_rows(ranges.clone(), 2, 1);
        assert_eq!(members(&ordinary), vec![vec![0, 2], vec![1]]);
        assert_eq!(max_files(&ordinary), 3);

        let preflight_calls = Arc::new(AtomicUsize::new(0));
        let prepare_calls = Arc::new(AtomicUsize::new(0));
        let scanner = Box::new(LimitedSeqScan {
            metadata: log_region_metadata(),
            properties: ScannerProperties::new(vec![ranges.clone()], false, 0),
            sources_per_range: sources_per_range.to_vec(),
            max_concurrent_scan_files: 3,
            scan_memory_limit: 0,
            preflight_calls: Arc::clone(&preflight_calls),
            prepare_calls: Arc::clone(&prepare_calls),
        });
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(RegionScanExec::new(scanner, ScanRequest::default(), None).unwrap());
        let mut config = scan_partition_config(2);
        config.execution.target_partitions = 2;

        let plan = ParallelizeScan
            .optimize(grouped_aggregate_plan(scan, ("ts", 1)), &config)
            .unwrap();
        let optimized = optimized_region_scan(&plan);
        let actual = optimized
            .downcast_ref::<RegionScanExec>()
            .unwrap()
            .get_uncollapsed_partition_ranges();
        assert_eq!(members(&actual), members(&ordinary));
        assert_eq!(preflight_calls.load(Ordering::Relaxed), 1);
        assert_eq!(prepare_calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_assign_unbalance_partition_range() {
        let ranges = vec![
            PartitionRange {
                start: Timestamp::new(0, TimeUnit::Second),
                end: Timestamp::new(10, TimeUnit::Second),
                num_rows: 100,
                identifier: 1,
                num_rows_unknown: false,
            },
            PartitionRange {
                start: Timestamp::new(10, TimeUnit::Second),
                end: Timestamp::new(20, TimeUnit::Second),
                num_rows: 200,
                identifier: 2,
                num_rows_unknown: false,
            },
            PartitionRange {
                start: Timestamp::new(20, TimeUnit::Second),
                end: Timestamp::new(30, TimeUnit::Second),
                num_rows: 150,
                identifier: 3,
                num_rows_unknown: false,
            },
            PartitionRange {
                start: Timestamp::new(30, TimeUnit::Second),
                end: Timestamp::new(40, TimeUnit::Second),
                num_rows: 2500,
                identifier: 4,
                num_rows_unknown: false,
            },
        ];

        // assign to 2 partitions
        let expected_partition_num = 2;
        let result = assign_partition_ranges(ranges.clone(), expected_partition_num);
        let expected = vec![
            vec![PartitionRange {
                start: Timestamp::new(30, TimeUnit::Second),
                end: Timestamp::new(40, TimeUnit::Second),
                num_rows: 2500,
                identifier: 4,
                num_rows_unknown: false,
            }],
            vec![
                PartitionRange {
                    start: Timestamp::new(10, TimeUnit::Second),
                    end: Timestamp::new(20, TimeUnit::Second),
                    num_rows: 200,
                    identifier: 2,
                    num_rows_unknown: false,
                },
                PartitionRange {
                    start: Timestamp::new(20, TimeUnit::Second),
                    end: Timestamp::new(30, TimeUnit::Second),
                    num_rows: 150,
                    identifier: 3,
                    num_rows_unknown: false,
                },
                PartitionRange {
                    start: Timestamp::new(0, TimeUnit::Second),
                    end: Timestamp::new(10, TimeUnit::Second),
                    num_rows: 100,
                    identifier: 1,
                    num_rows_unknown: false,
                },
            ],
        ];
        assert_eq!(result, expected);
    }

    #[tokio::test]
    async fn test_adaptive_parallelism_decouples_output_partitions_and_scanner_budget() {
        use common_error::ext::BoxedError;
        use common_recordbatch::{EmptyRecordBatchStream, SendableRecordBatchStream};
        use datafusion::execution::TaskContext;
        use datafusion::physical_plan::display::{DisplayAs, DisplayFormatType};
        use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
        use datafusion::physical_plan::{StatisticsArgs, StatisticsContext};
        use datafusion_common::stats::Precision;
        use datatypes::schema::SchemaRef;
        use store_api::metadata::RegionMetadataRef;
        use store_api::region_engine::{
            PrepareRequest, QueryScanContext, RegionScanner, ScannerProperties,
        };
        use store_api::storage::ScanRequest;

        use crate::optimizer::test_util::log_region_metadata;

        #[derive(Debug)]
        struct StrictPartitionScanner {
            name: &'static str,
            metadata: RegionMetadataRef,
            properties: ScannerProperties,
        }

        impl DisplayAs for StrictPartitionScanner {
            fn fmt_as(
                &self,
                _t: DisplayFormatType,
                f: &mut std::fmt::Formatter<'_>,
            ) -> std::fmt::Result {
                write!(f, "{}", self.name)
            }
        }

        impl RegionScanner for StrictPartitionScanner {
            fn name(&self) -> &str {
                self.name
            }

            fn properties(&self) -> &ScannerProperties {
                &self.properties
            }

            fn schema(&self) -> SchemaRef {
                self.metadata.schema.clone()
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
                partition: usize,
            ) -> std::result::Result<SendableRecordBatchStream, BoxedError> {
                assert!(
                    partition < self.properties.num_partitions(),
                    "partition {partition} out of range {}",
                    self.properties.num_partitions()
                );
                Ok(Box::pin(EmptyRecordBatchStream::new(self.schema())))
            }

            fn has_predicate_without_region(&self) -> bool {
                false
            }

            fn add_dyn_filter_to_predicate(
                &mut self,
                filter_exprs: Vec<Arc<dyn datafusion_physical_expr::PhysicalExpr>>,
            ) -> Vec<bool> {
                vec![false; filter_exprs.len()]
            }

            fn set_logical_region(&mut self, _logical_region: bool) {}

            fn set_query_load_region_id(&mut self, _region_id: store_api::storage::RegionId) {}
        }

        let make_scan = |name: &'static str,
                         ranges: Vec<PartitionRange>,
                         append_mode: bool,
                         exact_rows: Option<usize>,
                         total_rows_exact: bool,
                         num_sst_files: usize| {
            let total_rows = ranges.iter().map(|r| r.num_rows).sum();
            let metadata = log_region_metadata();
            let properties = ScannerProperties::new(vec![ranges], append_mode, total_rows)
                .with_exact_num_rows(exact_rows)
                .with_total_rows_is_exact(total_rows_exact)
                .with_num_sst_files(num_sst_files);
            let scanner = Box::new(StrictPartitionScanner {
                name: if name == "SeriesScanNoDistribution" {
                    "SeriesScan"
                } else {
                    name
                },
                metadata,
                properties,
            });
            let mut request = ScanRequest::default();
            if name == "SeriesScan" {
                request.distribution = Some(store_api::storage::TimeSeriesDistribution::PerSeries);
            }
            Arc::new(RegionScanExec::new(scanner, request, None).unwrap())
        };

        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 8;
        let mut auto_config = config.clone();
        let mut adaptive = AdaptiveScanParallelism::default();
        adaptive.enabled = true;
        auto_config.extensions.insert(adaptive);
        let mut explicit_config = config.clone();
        explicit_config
            .extensions
            .insert(AdaptiveScanParallelism::default());
        let task_ctx = Arc::new(TaskContext::default());

        // Case 1: 4 known large ranges (4 x 20,000 = 80,000 rows, M = 8,192, T = 8)
        // -> C = 8, P = 4; execute(0..4) all succeed.
        let plan_4_large = ParallelizeScan
            .optimize(
                make_scan("SeqScan", time_ranges(&[20_000; 4]), false, None, false, 4),
                &config,
            )
            .unwrap();
        let scan_4_large = plan_4_large.downcast_ref::<RegionScanExec>().unwrap();
        assert_eq!(
            scan_4_large
                .properties()
                .output_partitioning()
                .partition_count(),
            4
        );
        assert_eq!(scan_4_large.scanner_target_partitions(), 8);
        for p in 0..4 {
            let _ = scan_4_large.execute(p, task_ctx.clone()).unwrap();
        }

        // Case 2: 3 unknown-row ranges (R = 3, T = 8) -> C = 8, P = 3, range counts [1, 1, 1].
        let unknown_3: Vec<PartitionRange> = (0..3)
            .map(|i| PartitionRange {
                start: Timestamp::new_millisecond(i as i64 * 10),
                end: Timestamp::new_millisecond(i as i64 * 10 + 10),
                num_rows: 0,
                identifier: i,
                num_rows_unknown: true,
            })
            .collect();
        let plan_3_unknown = ParallelizeScan
            .optimize(
                make_scan("SeqScan", unknown_3, false, None, false, 3),
                &config,
            )
            .unwrap();
        let scan_3_unknown = plan_3_unknown.downcast_ref::<RegionScanExec>().unwrap();
        assert_eq!(
            scan_3_unknown
                .properties()
                .output_partitioning()
                .partition_count(),
            3
        );
        assert_eq!(scan_3_unknown.scanner_target_partitions(), 8);
        assert_eq!(
            scan_3_unknown
                .get_uncollapsed_partition_ranges()
                .iter()
                .map(Vec::len)
                .collect::<Vec<_>>(),
            vec![1, 1, 1]
        );

        // Case 3: 1 merged range carrying unknown + known 100 rows (R = 1, T = 8) -> P = 1, C = 8.
        let merged_unknown = vec![PartitionRange {
            start: Timestamp::new_millisecond(0),
            end: Timestamp::new_millisecond(100),
            num_rows: 100,
            identifier: 0,
            num_rows_unknown: true,
        }];
        let plan_1_merged = ParallelizeScan
            .optimize(
                make_scan("SeqScan", merged_unknown, false, None, false, 2),
                &config,
            )
            .unwrap();
        let scan_1_merged = plan_1_merged.downcast_ref::<RegionScanExec>().unwrap();
        assert_eq!(
            scan_1_merged
                .properties()
                .output_partitioning()
                .partition_count(),
            1
        );
        assert_eq!(scan_1_merged.scanner_target_partitions(), 8);
        let _ = scan_1_merged.execute(0, task_ctx.clone()).unwrap();

        // Case 4: Cold/hot UnorderedScan 8,192 rows across 4 RowGroups in 1 SST
        // (4 x 2,048, num_sst_files = 1, M = 8,192, T = 8) -> P = 1, C = 1, Exact(8,192) preserved!
        let four_rg = time_ranges(&[2_048; 4]);
        let plan_small_sst = ParallelizeScan
            .optimize(
                make_scan("UnorderedScan", four_rg.clone(), true, None, true, 1),
                &config,
            )
            .unwrap();
        let scan_small_sst = plan_small_sst.downcast_ref::<RegionScanExec>().unwrap();
        assert_eq!(
            scan_small_sst
                .properties()
                .output_partitioning()
                .partition_count(),
            1
        );
        assert_eq!(scan_small_sst.scanner_target_partitions(), 1);
        assert_eq!(
            scan_small_sst.get_uncollapsed_partition_ranges(),
            vec![four_rg.clone()]
        );
        assert_eq!(
            StatisticsContext::new()
                .compute(scan_small_sst, &StatisticsArgs::new())
                .unwrap()
                .num_rows,
            Precision::Exact(8_192)
        );

        // Case 4b: Non-divisible 8,192-row single SST across 3 row groups:
        // warm ([3_000, 3_000, 2_192]) and cold ([2_731, 2_731, 2_730]) both sum to 8,192
        // and both choose P = 1, C = 1 at M = 8,192, T = 8.
        for rg_rows in [&[3_000, 3_000, 2_192][..], &[2_731, 2_731, 2_730][..]] {
            let plan = ParallelizeScan
                .optimize(
                    make_scan("UnorderedScan", time_ranges(rg_rows), true, None, true, 1),
                    &config,
                )
                .unwrap();
            let scan = plan.downcast_ref::<RegionScanExec>().unwrap();
            assert_eq!(scan.properties().output_partitioning().partition_count(), 1);
            assert_eq!(scan.scanner_target_partitions(), 1);
        }

        // Case 4c: Many small SSTs (64 x 100 = 6,400 rows, M = 8,192, T = 8) must NOT serialize
        // remote object-store reads: UnorderedScan (R=64) keeps P=8, C=8; merged SeqScan (R=1)
        // keeps P=1, C=8.
        let plan_many_ssts_unordered = ParallelizeScan
            .optimize(
                make_scan(
                    "UnorderedScan",
                    time_ranges(&[100; 64]),
                    true,
                    None,
                    true,
                    64,
                ),
                &config,
            )
            .unwrap();
        let scan_many_ssts_unordered = plan_many_ssts_unordered
            .downcast_ref::<RegionScanExec>()
            .unwrap();
        assert_eq!(
            scan_many_ssts_unordered
                .properties()
                .output_partitioning()
                .partition_count(),
            8
        );
        assert_eq!(scan_many_ssts_unordered.scanner_target_partitions(), 8);

        let plan_many_ssts_merged = ParallelizeScan
            .optimize(
                make_scan("SeqScan", time_ranges(&[6_400]), false, None, false, 64),
                &config,
            )
            .unwrap();
        let scan_many_ssts_merged = plan_many_ssts_merged
            .downcast_ref::<RegionScanExec>()
            .unwrap();
        assert_eq!(
            scan_many_ssts_merged
                .properties()
                .output_partitioning()
                .partition_count(),
            1
        );
        assert_eq!(scan_many_ssts_merged.scanner_target_partitions(), 8);

        // Case 5: Non-empty ranges with proven `Exact(0)` -> shrinks to P = 1, C = 1 while
        // preserving `vec![ranges]` (not `vec![vec![]]`) so `Exact(0)` is never cleared!
        let nonempty_zero = time_ranges(&[100, 200]);
        let plan_exact_zero = ParallelizeScan
            .optimize(
                make_scan("SeqScan", nonempty_zero.clone(), false, Some(0), false, 2),
                &config,
            )
            .unwrap();
        let scan_exact_zero = plan_exact_zero.downcast_ref::<RegionScanExec>().unwrap();
        assert_eq!(
            scan_exact_zero
                .properties()
                .output_partitioning()
                .partition_count(),
            1
        );
        assert_eq!(scan_exact_zero.scanner_target_partitions(), 1);
        assert_eq!(
            scan_exact_zero.get_uncollapsed_partition_ranges(),
            vec![nonempty_zero]
        );
        assert_eq!(
            StatisticsContext::new()
                .compute(scan_exact_zero, &StatisticsArgs::new())
                .unwrap()
                .num_rows,
            Precision::Exact(0)
        );

        // Case 6: Auto SeriesScan shares one P = C budget from its rows, sst files and target:
        // 100 rows -> ceil(sqrt(ceil(100 / 8))) = 4 partitions, keeping every range.
        let series_ranges = time_ranges(&[100]);
        let plan_series = ParallelizeScan
            .optimize(
                make_scan("SeriesScan", series_ranges.clone(), false, None, false, 1),
                &auto_config,
            )
            .unwrap();
        let scan_series = plan_series.downcast_ref::<RegionScanExec>().unwrap();
        assert_eq!(
            scan_series
                .properties()
                .output_partitioning()
                .partition_count(),
            4
        );
        assert_eq!(scan_series.scanner_target_partitions(), 4);
        assert_eq!(scan_series.get_partition_ranges(), series_ranges);

        // Case 6b: Explicitly disabled SeriesScan keeps P = T, C = T and its ranges.
        let plan_series = ParallelizeScan
            .optimize(
                make_scan("SeriesScan", series_ranges.clone(), false, None, false, 1),
                &explicit_config,
            )
            .unwrap();
        let scan_series = plan_series.downcast_ref::<RegionScanExec>().unwrap();
        assert_eq!(
            scan_series
                .properties()
                .output_partitioning()
                .partition_count(),
            8
        );
        assert_eq!(scan_series.scanner_target_partitions(), 8);
        assert_eq!(scan_series.get_partition_ranges(), series_ranges);

        let no_distribution = make_scan(
            "SeriesScanNoDistribution",
            time_ranges(&[25_000]),
            false,
            None,
            false,
            1,
        );
        let adaptive_no_distribution = ParallelizeScan
            .optimize(no_distribution.clone(), &auto_config)
            .unwrap();
        let adaptive_scan = adaptive_no_distribution
            .downcast_ref::<RegionScanExec>()
            .unwrap();
        assert_eq!(
            adaptive_scan
                .properties()
                .output_partitioning()
                .partition_count(),
            4
        );
        assert_eq!(adaptive_scan.scanner_target_partitions(), 4);
        let explicit_no_distribution = ParallelizeScan
            .optimize(no_distribution, &explicit_config)
            .unwrap();
        let explicit_scan = explicit_no_distribution
            .downcast_ref::<RegionScanExec>()
            .unwrap();
        assert_eq!(
            explicit_scan
                .properties()
                .output_partitioning()
                .partition_count(),
            8
        );
        assert_eq!(explicit_scan.scanner_target_partitions(), 8);

        let multi_input = UnionExec::try_new(vec![
            make_scan("SeriesScan", time_ranges(&[100]), false, None, false, 1),
            make_scan("SeriesScan", time_ranges(&[100]), false, None, false, 1),
        ])
        .unwrap();
        assert!(single_input_region_scan(&multi_input).is_none());
        let plan = ParallelizeScan.optimize(multi_input, &auto_config).unwrap();
        let mut series_partitions = Vec::new();
        plan.apply(|node| {
            if let Some(scan) = node.downcast_ref::<RegionScanExec>() {
                series_partitions.push(scan.properties().output_partitioning().partition_count());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert_eq!(series_partitions, vec![8, 8]);
    }

    #[test]
    fn test_full_physical_optimizer_pipeline_three_shapes() {
        use datafusion::physical_plan::displayable;
        use datafusion::physical_plan::repartition::RepartitionExec;
        use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;

        use crate::options::QueryOptions;
        use crate::query_engine::QueryEngineState;

        let engine_state = QueryEngineState::new(
            catalog::memory::new_memory_catalog_manager().unwrap(),
            None,
            None,
            None,
            None,
            None,
            false,
            common_base::Plugins::default(),
            QueryOptions::default(),
        );
        let mut session = engine_state.session_state();
        *session.config_mut() = session.config().clone().with_target_partitions(8);
        let config = session.config().options().clone();
        let run_pipeline = |mut plan: Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
            for rule in session.physical_optimizers() {
                plan = rule.optimize(plan, &config).unwrap();
            }
            plan
        };

        // Shape 1: Small scan without residual FilterExec (`ORDER BY ts DESC LIMIT 10`, 500 rows)
        // -> leaf P = 1 and full plan eliminates SortPreservingMergeExec and CoalescePartitionsExec.
        let small_sorted = Arc::new(
            sort_by(
                unassigned_log_region_scan(time_ranges(&[200, 300]), ScanReadPolicy::Default),
                Column::new("ts", 1),
                true,
            )
            .with_fetch(Some(10)),
        );
        let optimized_shape1 = run_pipeline(small_sorted);
        let rendered1 = displayable(optimized_shape1.as_ref())
            .indent(true)
            .to_string();
        assert!(
            !rendered1.contains("SortPreservingMergeExec")
                && !rendered1.contains("CoalescePartitionsExec"),
            "small single-partition scan must avoid merge/coalesce operators:\n{rendered1}"
        );
        let mut leaf_partitions = Vec::new();
        optimized_shape1
            .apply(|node| {
                if let Some(scan) = node.downcast_ref::<RegionScanExec>() {
                    leaf_partitions.push(scan.properties().output_partitioning().partition_count());
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(leaf_partitions, vec![1]);

        // Shape 2a: Filtered time-index TopK with R > T (12 ranges x 2,048 rows = 24,576 rows,
        // M = 8,192, T = 8, 0 SST files) -> auto leaves P = C = 3, deals newest 3 ranges first,
        // keeps one global heap, and inserts no RoundRobinBatch.
        const TOPK_RANGES: usize = 12;
        let topk_ranges = time_ranges(&[2_048; TOPK_RANGES]);
        let expected_topk_p = (TOPK_RANGES * 2_048)
            .div_ceil(DEFAULT_MIN_ROWS_PER_SCAN_PARTITION)
            .min(TOPK_RANGES)
            .clamp(1, 8);
        assert_eq!(expected_topk_p, 3);
        let multi_range_topk = Arc::new(
            sort_by(
                body_is_not_null(unassigned_log_region_scan(
                    topk_ranges,
                    ScanReadPolicy::Default,
                )),
                Column::new("ts", 1),
                true,
            )
            .with_fetch(Some(10)),
        );
        let optimized_shape2a = run_pipeline(multi_range_topk);
        let mut topk_leaf_p = 0;
        let mut has_spm = false;
        let mut has_single_heap_coalesce = false;
        let mut has_repartition_in_2a = false;
        optimized_shape2a
            .apply(|node| {
                if let Some(scan) = node.downcast_ref::<RegionScanExec>() {
                    topk_leaf_p = scan.properties().output_partitioning().partition_count();
                    let firsts: Vec<_> = scan
                        .get_uncollapsed_partition_ranges()
                        .iter()
                        .map(|p| p[0].identifier)
                        .collect();
                    let mut sorted_firsts = firsts;
                    sorted_firsts.sort_unstable();
                    assert_eq!(
                        sorted_firsts,
                        (TOPK_RANGES - expected_topk_p..TOPK_RANGES).collect::<Vec<_>>(),
                        "newest {expected_topk_p} ranges must lead each partition"
                    );
                }
                if node.is::<RepartitionExec>() {
                    has_repartition_in_2a = true;
                }
                if node.is::<SortPreservingMergeExec>() {
                    has_spm = true;
                }
                if let Some(sort) = node.downcast_ref::<SortExec>()
                    && !sort.preserve_partitioning()
                {
                    has_single_heap_coalesce = true;
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(topk_leaf_p, expected_topk_p);
        assert!(!has_repartition_in_2a);
        assert!(has_spm && has_single_heap_coalesce);

        // Shape 2c: Filtered time-index TopK with R > T but tiny rows (12 ranges x 10 rows)
        // -> auto keeps P = 1 with the newest range leading and no RoundRobinBatch.
        let tiny_topk = Arc::new(
            sort_by(
                body_is_not_null(unassigned_log_region_scan(
                    time_ranges(&[10; 12]),
                    ScanReadPolicy::Default,
                )),
                Column::new("ts", 1),
                true,
            )
            .with_fetch(Some(10)),
        );
        let optimized_tiny_topk = run_pipeline(tiny_topk);
        let mut tiny_topk_leaf_p = 0;
        let mut tiny_round_robin = false;
        optimized_tiny_topk
            .apply(|node| {
                if let Some(scan) = node.downcast_ref::<RegionScanExec>() {
                    tiny_topk_leaf_p = scan.properties().output_partitioning().partition_count();
                    assert_eq!(scan.get_uncollapsed_partition_ranges()[0][0].identifier, 11);
                }
                if let Some(repart) = node.downcast_ref::<RepartitionExec>()
                    && matches!(repart.partitioning(), Partitioning::RoundRobinBatch(_))
                {
                    tiny_round_robin = true;
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(tiny_topk_leaf_p, 1);
        assert!(!tiny_round_robin);

        // Shape 2b: Small filtered time-index TopK (1 range x 500 rows, R <= T) -> leaf scan shrinks to P = 1.
        let small_filtered_topk = Arc::new(
            sort_by(
                body_is_not_null(unassigned_log_region_scan(
                    time_ranges(&[500]),
                    ScanReadPolicy::Default,
                )),
                Column::new("ts", 1),
                true,
            )
            .with_fetch(Some(10)),
        );
        let optimized_shape2b = run_pipeline(small_filtered_topk);
        let mut small_topk_leaf_p = 0;
        optimized_shape2b
            .apply(|node| {
                if let Some(scan) = node.downcast_ref::<RegionScanExec>() {
                    small_topk_leaf_p = scan.properties().output_partitioning().partition_count();
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(small_topk_leaf_p, 1);

        // Shape 3: Residual FilterExec over an Absent-statistics scan (100 rows, non-append)
        // -> leaf RegionScanExec shrinks to P = 1 and no RoundRobinBatch is inserted.
        let filtered_absent = body_is_not_null(unassigned_log_region_scan(
            time_ranges(&[100]),
            ScanReadPolicy::Default,
        ));
        let optimized_shape3 = run_pipeline(filtered_absent);
        let mut shape3_leaf_p = 0;
        let mut has_round_robin = false;
        optimized_shape3
            .apply(|node| {
                if let Some(scan) = node.downcast_ref::<RegionScanExec>() {
                    shape3_leaf_p = scan.properties().output_partitioning().partition_count();
                }
                if let Some(repart) = node.downcast_ref::<RepartitionExec>()
                    && matches!(repart.partitioning(), Partitioning::RoundRobinBatch(_))
                {
                    has_round_robin = true;
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(shape3_leaf_p, 1);
        assert!(!has_round_robin);
    }
}
