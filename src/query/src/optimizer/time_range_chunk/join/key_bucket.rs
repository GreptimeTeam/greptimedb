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

//! Serial join-key bucket execution of a complete FE join subtree.
//!
//! [`try_wrap`] starts from a `FinalPartitioned` aggregation with its partial
//! aggregation or a single-partition `Single` aggregation over a join of two
//! remote stages. It proves the grouping key is the first primary key both sides
//! match on and asks its caller for the interior cut points of that key; without
//! a cut point the plan is unchanged.
//! [`try_wrap_with_budget`] is the production caller: it places the cut points
//! from the bucket inputs the two stages resolved and the query's memory budget.
//! Every bucket is rebuilt as a real final aggregation plan with fresh remote
//! stages, with a real filter above each remote scan. Each bucket is coalesced
//! into one partition and the buckets are combined by a native `UnionExec`; a
//! shared throttle drains them one at a time. Every remote leaf stays visible,
//! so plan metrics and terminal region watermarks see every bucket directly.
//!
//! A partitioned join may also be chunked by time via [`try_wrap_join`]; a
//! `CollectLeft` join rebuilt for a `Single` aggregation becomes partitioned
//! inside its bucket and keeps its whole time range. Each bucket rebuilds the
//! join with a fresh `HashJoinExecBuilder`, so buckets never share its build
//! state.

mod cost;

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::sanity_checker::SanityCheckPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{HashJoinExec, HashJoinExecBuilder, PartitionMode};
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, ReplaceChildrenOptions,
};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, Result as DfResult, ScalarValue, internal_err};
use datafusion_expr::{Expr, Filter, LogicalPlan, TableScan};
use store_api::region_engine::FirstKeyRange;
use store_api::storage::ScanReadPolicy;

use super::{
    JoinGroupKey, RemoteKeyColumn, RemoteSide, analyze_remote_side, find_join_candidate_with_mode,
    find_join_group_key, flow_watermark_guard, join_merge_scans, join_on_raw_time_index,
    join_segments, same_join_output_partitioning, try_wrap_join,
};
use crate::dist_plan::MergeScanExec;
use crate::optimizer::time_range_chunk::key_range;
use crate::optimizer::time_range_chunk::throttle::ThrottleExec;
use crate::optimizer::time_range_chunk::{MAX_SEGMENTS, reject_none, same_partitioning};
use crate::options::{TimeRangeChunkOptions, scan_read_policy};

/// Name of the join-key bucket plan in messages.
const KEY_BUCKET_EXEC_NAME: &str = "TimeRangeJoinKeyBucketExec";

/// Rejection log site of the join-key bucket rule.
const REJECT_SITE: &str = "fe_key";

macro_rules! reject_key {
    ($step:expr) => {
        return reject_none(REJECT_SITE, $step, line!())
    };
}

/// What a bucket chooser sees of the proven plan besides the join group key.
pub(super) struct BucketShape<'a> {
    /// The final or single-stage aggregation the buckets replace.
    pub(super) aggregate: &'a AggregateExec,
    /// The join's build side, which reads a remote stage.
    pub(super) left: &'a MergeScanExec,
    /// The join's probe side, which reads the other remote stage.
    pub(super) right: &'a MergeScanExec,
    /// The time segments one bucket actually runs in, `1` when the time-range rule is off or
    /// cannot split this join's range.
    pub(super) segments: usize,
}

/// Wraps the final aggregation of a join subtree so it runs one join-key bucket
/// at a time in one partition.
///
/// `choose_cuts` receives the proven join group key and the [shape](BucketShape)
/// of the rest of the proven plan, and returns the interior cut points of the
/// key's buckets. It is called once, and no cut point keeps the original plan.
///
/// The plan stays unwrapped unless one `FinalPartitioned` or `Single` aggregation
/// over a join of two remote stages carries that key, the two stages pass the checks
/// the time-range rule already makes, and every bucket rebuilds into a plan that
/// runs that bucket's two stages with the same schema and ordering. Anything
/// above the aggregation is kept, but a node that keeps only some of its rows,
/// or that skips rows by their order, rules the aggregation out.
///
/// The buckets replace the aggregation, so nothing above it is dropped and the
/// returned plan is checked as a whole.
pub(super) fn try_wrap(
    physical_plan: &Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
    choose_cuts: impl FnOnce(&JoinGroupKey, &BucketShape<'_>) -> Vec<ScalarValue>,
) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(candidate) = find_final_aggregate(physical_plan)? else {
        reject_key!("final_aggregate");
    };
    let Some(key) = find_join_group_key(&candidate)? else {
        reject_key!("final_group_key");
    };
    let Some(sources) = join_sources(&candidate)? else {
        reject_key!("join_sources");
    };
    let (Some(left_merge), Some(right_merge)) = (
        sources.left_leaf.downcast_ref::<MergeScanExec>(),
        sources.right_leaf.downcast_ref::<MergeScanExec>(),
    ) else {
        reject_key!("join_merge_scan");
    };
    let Some(aggregate) = candidate.downcast_ref::<AggregateExec>() else {
        reject_key!("final_aggregate_kind");
    };
    let Some(join) = sources.join.downcast_ref::<HashJoinExec>() else {
        reject_key!("join_kind");
    };
    let shape = BucketShape {
        aggregate,
        left: left_merge,
        right: right_merge,
        segments: bucket_time_segments(&sources, config),
    };
    let cuts = choose_cuts(&key, &shape);
    if !bucket_cuts_are_usable(&cuts, &key.left.data_type) {
        reject_key!("bucket_cuts");
    }
    let convert_collect_left = *join.partition_mode() == PartitionMode::CollectLeft;
    let time_chunk = shape.segments > 1
        && bucket_time_chunk_enabled(join, config)
        && time_chunk_fits(&sources.left_side, cuts.len() + 1);
    // The bucket count above was estimated from `shape.segments`. If the time
    // split cannot actually run, running whole buckets would understate their
    // build memory, so keep the original plan instead.
    if shape.segments > 1 && !time_chunk {
        reject_key!("bucket_time_chunk_fits");
    }
    let bucket_count = cuts.len() + 1;
    let mut bucket_outputs = Vec::with_capacity(bucket_count);
    for bucket in 0..bucket_count {
        let Some(plan) = plan_bucket(
            &candidate,
            &sources,
            &key,
            &cuts,
            bucket,
            convert_collect_left,
            time_chunk,
            config,
        )?
        else {
            reject_key!("bucket_time_chunk");
        };
        if plan.schema() != candidate.schema()
            || plan.output_ordering() != candidate.output_ordering()
            || plan.pipeline_behavior() != candidate.pipeline_behavior()
            || plan.boundedness() != candidate.boundedness()
        {
            reject_key!("bucket_plan_properties");
        }
        let coalesced: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(plan));
        if coalesced.schema() != candidate.schema()
            || coalesced.pipeline_behavior() != candidate.pipeline_behavior()
            || coalesced.boundedness() != candidate.boundedness()
        {
            reject_key!("bucket_output_properties");
        }
        bucket_outputs.push(coalesced);
    }
    let union = match UnionExec::try_new(bucket_outputs) {
        Ok(union) => union,
        Err(_) => reject_key!("bucket_union"),
    };
    if union.schema() != candidate.schema()
        || union.pipeline_behavior() != candidate.pipeline_behavior()
        || union.boundedness() != candidate.boundedness()
    {
        reject_key!("bucket_union_properties");
    }
    let wrapped: Arc<dyn ExecutionPlan> = Arc::new(ThrottleExec::new(union, 1));
    if wrapped.schema() != candidate.schema()
        || wrapped.pipeline_behavior() != candidate.pipeline_behavior()
        || wrapped.boundedness() != candidate.boundedness()
    {
        reject_key!("wrapped_properties");
    }
    let target = Arc::clone(&candidate);
    let transformed = physical_plan
        .clone()
        .transform_up(|node| {
            if Arc::ptr_eq(&node, &target) {
                Ok(Transformed::yes(Arc::clone(&wrapped)))
            } else {
                Ok(Transformed::no(node))
            }
        })?
        .data;
    if transformed.schema() != physical_plan.schema() {
        reject_key!("transformed_schema");
    }
    if transformed.output_ordering() != physical_plan.output_ordering() {
        reject_key!("transformed_ordering");
    }
    match SanityCheckPlan::new().optimize(transformed, config) {
        Ok(checked) => Ok(Some(checked)),
        Err(_) => reject_key!("sanity_check_plan"),
    }
}

/// Wraps the join-key buckets the query's finite memory budget justifies.
///
/// The bucket count comes from the plan's own figures: the row bound of the build stage's scan,
/// the row bound and key hints of both stages, the build schema, the final aggregation, and the
/// time segments a bucket runs in. A plan outside the shape, one whose stages resolved no bucket
/// input, and one whose estimate already fits the budget all stay unchanged.
pub(crate) fn try_wrap_with_budget(
    physical_plan: &Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    try_wrap(physical_plan, config, |key, shape| {
        bucket_cuts(key, shape, config)
    })
}

/// The interior cut points of the buckets `config`'s budget justifies over the key.
///
/// The build side is the join's left input and the probe side its right one. A hint is
/// non-exhaustive, so the range a bucket set is cut from covers both stages' hints instead of
/// either one, and nothing clamps it to an estimate. No bucket input, no hint on both stages, or
/// an estimate that already fits leaves no cut point.
fn bucket_cuts(
    key: &JoinGroupKey,
    shape: &BucketShape<'_>,
    config: &ConfigOptions,
) -> Vec<ScalarValue> {
    let Some(budget) = config
        .extensions
        .get::<TimeRangeChunkOptions>()
        .and_then(|options| options.bucket_budget_bytes)
    else {
        return Vec::new();
    };
    let (Some(build), Some(probe)) = (
        shape.left.bucket_plan_input(),
        shape.right.bucket_plan_input(),
    ) else {
        return Vec::new();
    };
    let Some((min, max)) = hinted_key_range(
        &key.left.data_type,
        &key.right.data_type,
        build.first_key_range.as_ref(),
        probe.first_key_range.as_ref(),
    ) else {
        return Vec::new();
    };
    let build_schema = shape.left.schema();
    let buckets = cost::bucket_count(
        build.scan_bounds.max_rows,
        probe.scan_bounds.max_rows,
        build_schema.as_ref(),
        shape.aggregate,
        shape.segments,
        budget,
    );
    key_range::key_cuts(&min, &max, buckets)
}

/// The key range both stages hint at, widened to cover both, or `None` unless each of them carries
/// a valid hint of its own key type.
fn hinted_key_range(
    left_type: &DataType,
    right_type: &DataType,
    left: Option<&FirstKeyRange>,
    right: Option<&FirstKeyRange>,
) -> Option<(ScalarValue, ScalarValue)> {
    let (left, right) = (left?, right?);
    if !hint_matches_key(left, left_type) || !hint_matches_key(right, right_type) {
        return None;
    }
    let min = if right.min < left.min {
        right.min.clone()
    } else {
        left.min.clone()
    };
    let max = if right.max > left.max {
        right.max.clone()
    } else {
        left.max.clone()
    };
    Some((min, max))
}

/// Whether `hint` is a valid hint of key values of `data_type`.
///
/// A scan exposes a string primary key dictionary encoded, and a hint of it carries the decoded
/// logical values, so a `Utf8` key matches a `Utf8` hint.
fn hint_matches_key(hint: &FirstKeyRange, data_type: &DataType) -> bool {
    hint.is_valid() && hint.min.data_type() == *data_type && hint.max.data_type() == *data_type
}

/// The number of time segments one bucket of this join actually runs in.
///
/// A bucket splits its own range the way the time-range rule does, so this is the split that rule
/// would make: `1` when it is configured off, cannot split the shared range, or does not match
/// this join.
fn bucket_time_segments(sources: &JoinSources, config: &ConfigOptions) -> usize {
    let Some(join) = sources.join.downcast_ref::<HashJoinExec>() else {
        return 1;
    };
    let range = sources.left_side.range;
    if !bucket_time_chunk_enabled(join, config)
        || range != sources.right_side.range
        || !join_on_raw_time_index(join, &sources.left_side, &sources.right_side).unwrap_or(false)
    {
        return 1;
    }
    join_segments(range.0, range.1, sources.left_side.ts_unit).map_or(1, |segments| segments.len())
}

/// Whether a bucket of `join` may also be split into time segments by the time-range rule.
///
/// A `CollectLeft` join is rebuilt as partitioned inside its bucket for a `Single`
/// aggregation, but still runs its whole time range: only a join that was planned
/// partitioned is chunked in time.
fn bucket_time_chunk_enabled(join: &HashJoinExec, config: &ConfigOptions) -> bool {
    *join.partition_mode() == PartitionMode::Partitioned && time_chunk_enabled(config)
}

/// Whether a bucket may also be split into time segments.
///
/// The time-range rule is configured on its own, so with it off a bucket runs its whole range as one
/// aggregation: pure key bucketing.
fn time_chunk_enabled(config: &ConfigOptions) -> bool {
    config
        .extensions
        .get::<TimeRangeChunkOptions>()
        .is_some_and(|options| options.join)
}

/// Whether each bucket may also be split into the time segments of `side`.
///
/// A bucket splits its own remote range the way the time-range rule does, so the two split keys
/// together must stay within [`MAX_SEGMENTS`] parts: past that the buckets run whole instead of
/// planning a time by key product.
fn time_chunk_fits(side: &RemoteSide, bucket_count: usize) -> bool {
    match join_segments(side.range.0, side.range.1, side.ts_unit) {
        Some(segments) => segments.len() <= 1 || segments.len() * bucket_count <= MAX_SEGMENTS,
        None => false,
    }
}

/// The one final aggregation of `plan` that can be bucketed by a join key.
fn find_final_aggregate(plan: &Arc<dyn ExecutionPlan>) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    let mut candidates = Vec::with_capacity(1);
    collect_final_aggregates(plan, &mut candidates);
    if candidates.is_empty() {
        reject_key!("final_aggregate_missing");
    }
    if candidates.len() > 1 {
        reject_key!("final_aggregate_multiple");
    }
    Ok(candidates.pop())
}

/// Collects the final aggregations of `plan` that no row-limiting node sits above.
fn collect_final_aggregates(
    plan: &Arc<dyn ExecutionPlan>,
    candidates: &mut Vec<Arc<dyn ExecutionPlan>>,
) {
    if limits_rows(plan) {
        return;
    }
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>()
        && matches!(
            aggregate.mode(),
            AggregateMode::FinalPartitioned | AggregateMode::Single
        )
    {
        candidates.push(Arc::clone(plan));
    }
    for child in plan.children() {
        collect_final_aggregates(child, candidates);
    }
}

/// Whether `node` keeps only some of the rows it reads, chosen by their order.
///
/// Any node that took a fetch limit keeps the first rows it happened to see, so bucketing below it
/// changes which rows survive; so does a limit that only skips rows.
fn limits_rows(node: &Arc<dyn ExecutionPlan>) -> bool {
    node.fetch().is_some()
        || node
            .downcast_ref::<GlobalLimitExec>()
            .is_some_and(|limit| limit.skip() > 0)
}

/// The two remote stages under a join and what they read.
struct JoinSources {
    join: Arc<dyn ExecutionPlan>,
    left_leaf: Arc<dyn ExecutionPlan>,
    right_leaf: Arc<dyn ExecutionPlan>,
    left_side: RemoteSide,
    right_side: RemoteSide,
}

/// Proves that both children of the one join under `plan` are remote stages the
/// time-range rule can rebuild, and returns them with the plan each one reads.
fn join_sources(plan: &Arc<dyn ExecutionPlan>) -> DfResult<Option<JoinSources>> {
    let single = plan
        .downcast_ref::<AggregateExec>()
        .is_some_and(|aggregate| *aggregate.mode() == AggregateMode::Single);
    let Some(candidate) = find_join_candidate_with_mode(plan, single)? else {
        reject_key!("join_candidate");
    };
    let Some((left_leaf, right_leaf)) = join_merge_scans(&candidate) else {
        reject_key!("join_leaves");
    };
    if shares_stage(&left_leaf, &right_leaf) {
        reject_key!("join_shared_stage");
    }
    let (Some(left_merge), Some(right_merge)) = (
        left_leaf.downcast_ref::<MergeScanExec>(),
        right_leaf.downcast_ref::<MergeScanExec>(),
    ) else {
        reject_key!("join_not_merge_scan");
    };
    if !left_merge.children().is_empty()
        || !right_merge.children().is_empty()
        || left_merge.table_progress().is_some()
        || right_merge.table_progress().is_some()
    {
        reject_key!("merge_children_or_progress");
    }
    if left_merge.is_flow_sink_scan() || right_merge.is_flow_sink_scan() {
        reject_key!("flow_sink_scan");
    }
    let left_ctx = left_merge.query_context();
    let right_ctx = right_merge.query_context();
    if !Arc::ptr_eq(left_ctx, right_ctx) {
        reject_key!("query_context_mismatch");
    }
    if scan_read_policy(left_ctx) != ScanReadPolicy::Default {
        reject_key!("scan_read_policy");
    }
    if flow_watermark_guard(left_ctx).is_none() {
        reject_key!("flow_query_extensions");
    }
    if left_merge.regions().is_empty() || right_merge.regions().is_empty() {
        reject_key!("empty_regions");
    }
    let Some(left_side) = analyze_remote_side(left_merge.remote_input())? else {
        reject_key!("left_remote_side");
    };
    let Some(right_side) = analyze_remote_side(right_merge.remote_input())? else {
        reject_key!("right_remote_side");
    };
    if left_side.ts_unit != right_side.ts_unit || left_side.ts_data_type != right_side.ts_data_type
    {
        reject_key!("side_ts_mismatch");
    }
    Ok(Some(JoinSources {
        join: candidate,
        left_leaf,
        right_leaf,
        left_side,
        right_side,
    }))
}

/// Whether a join runs one stage on both sides, which cannot be cut into two independent sides.
///
/// One shared stage would take one bucket's filter for both sides, so the other side's rows would
/// be filtered by a bucket they do not belong to.
fn shares_stage(left: &Arc<dyn ExecutionPlan>, right: &Arc<dyn ExecutionPlan>) -> bool {
    Arc::ptr_eq(left, right)
}

/// Whether `cuts` are the interior cut points of `buckets` over a key of `data_type`.
fn bucket_cuts_are_usable(cuts: &[ScalarValue], data_type: &DataType) -> bool {
    !cuts.is_empty()
        && cuts.len() < MAX_SEGMENTS
        && cuts
            .iter()
            .all(|cut| !cut.is_null() && cut.data_type() == *data_type)
        && cuts.windows(2).all(|pair| pair[0] < pair[1])
}

/// Rebuilds the whole final aggregation for one key bucket.
#[allow(clippy::too_many_arguments)]
fn plan_bucket(
    candidate: &Arc<dyn ExecutionPlan>,
    sources: &JoinSources,
    key: &JoinGroupKey,
    cuts: &[ScalarValue],
    bucket: usize,
    convert_collect_left: bool,
    time_chunk: bool,
    config: &ConfigOptions,
) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    let left_plan = bucket_remote_plan(&sources.left_side, &key.left, cuts, bucket)?;
    let right_plan = bucket_remote_plan(&sources.right_side, &key.right, cuts, bucket)?;
    let (Some(left_merge), Some(right_merge)) = (
        sources.left_leaf.downcast_ref::<MergeScanExec>(),
        sources.right_leaf.downcast_ref::<MergeScanExec>(),
    ) else {
        return internal_err!("{KEY_BUCKET_EXEC_NAME} template leaf is not a merge scan");
    };
    let left_leaf: Arc<dyn ExecutionPlan> = Arc::new(left_merge.with_remote_input(left_plan)?);
    let right_leaf: Arc<dyn ExecutionPlan> = Arc::new(right_merge.with_remote_input(right_plan)?);
    let tree = rebuild_bucket_tree(
        candidate,
        &sources.left_leaf,
        &sources.right_leaf,
        &left_leaf,
        &right_leaf,
        convert_collect_left,
    )?;
    // A bucket may also be chunked in time by the join rule; the rebuilt tree
    // already carries the bucket's remote filter, and the time windows keep it.
    // The caller estimated build memory from the time segments, so a bucket
    // that cannot be split as expected must not run whole under that estimate.
    if time_chunk {
        try_wrap_join(&tree, config)
    } else {
        Ok(Some(tree))
    }
}

/// Rebuilds `template` for one key bucket with fresh nodes and both replacement leaves.
///
/// Every node is rebuilt instead of sharing execution state with the original
/// plan or another bucket. A `CollectLeft` join allowed only for a `Single`
/// aggregation over two single-partition sides becomes `Partitioned`: one
/// partition satisfies a hash distribution, and the fresh builder never shares
/// the join's build state across buckets.
fn rebuild_bucket_tree(
    template: &Arc<dyn ExecutionPlan>,
    left_leaf: &Arc<dyn ExecutionPlan>,
    right_leaf: &Arc<dyn ExecutionPlan>,
    fresh_left: &Arc<dyn ExecutionPlan>,
    fresh_right: &Arc<dyn ExecutionPlan>,
    convert_collect_left: bool,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    if Arc::ptr_eq(template, left_leaf) {
        return Ok(Arc::clone(fresh_left));
    }
    if Arc::ptr_eq(template, right_leaf) {
        return Ok(Arc::clone(fresh_right));
    }
    let children = template.children();
    if children.is_empty() {
        return internal_err!(
            "{KEY_BUCKET_EXEC_NAME} join template node {} has no children",
            template.name()
        );
    }
    let mut rebuilt_children = Vec::with_capacity(children.len());
    for child in children {
        rebuilt_children.push(rebuild_bucket_tree(
            child,
            left_leaf,
            right_leaf,
            fresh_left,
            fresh_right,
            convert_collect_left,
        )?);
    }
    let join = template.downcast_ref::<HashJoinExec>();
    let converted = join.is_some_and(|join| {
        convert_collect_left && *join.partition_mode() == PartitionMode::CollectLeft
    });
    let rebuilt = match join {
        // A rebuilt join records its own build memory and hash table, so no bucket adds its peak to
        // the next one's and no bucket shares another's build future.
        Some(join) => {
            if rebuilt_children.len() != 2 {
                return internal_err!(
                    "{KEY_BUCKET_EXEC_NAME} join template has {} children",
                    rebuilt_children.len()
                );
            }
            let mut children = rebuilt_children.into_iter();
            let left = children.next().expect("checked two children");
            let right = children.next().expect("checked two children");
            let mode = if converted {
                PartitionMode::Partitioned
            } else {
                *join.partition_mode()
            };
            HashJoinExecBuilder::new(left, right, join.on().to_vec(), *join.join_type())
                .with_projection_ref(join.projection.clone())
                .with_partition_mode(mode)
                .with_null_equality(join.null_equality())
                .with_null_aware(join.null_aware)
                .with_fetch(join.fetch())
                .build_exec()?
        }
        None => template.clone().replace_children(
            rebuilt_children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?,
    };
    // A partial aggregation only repeats the partitioning of its input, and masks a hash key its
    // output drops as `UnKnownColumn`, which is unequal even to itself: its output is compared by
    // structure like the join's, while its own input keeps the exact comparison.
    let partial_aggregate = template
        .downcast_ref::<AggregateExec>()
        .is_some_and(|aggregate| *aggregate.mode() == AggregateMode::Partial);
    let partitioned = if join.is_some() || partial_aggregate {
        if converted {
            rebuilt.output_partitioning().partition_count() == 1
                && template.output_partitioning().partition_count() == 1
        } else {
            same_join_output_partitioning(
                rebuilt.output_partitioning(),
                template.output_partitioning(),
            )
        }
    } else {
        same_partitioning(
            rebuilt.output_partitioning(),
            template.output_partitioning(),
        )
    };
    if rebuilt.schema() != template.schema()
        || !partitioned
        || rebuilt.output_ordering() != template.output_ordering()
        || rebuilt.pipeline_behavior() != template.pipeline_behavior()
        || rebuilt.boundedness() != template.boundedness()
    {
        return internal_err!(
            "{KEY_BUCKET_EXEC_NAME} rebuilt bucket node {} changed its properties",
            template.name()
        );
    }
    Ok(rebuilt)
}

/// Inserts the filter of `bucket` over the one table scan of a remote plan, and
/// proves the stage still runs as it was planned.
fn bucket_remote_plan(
    side: &RemoteSide,
    key: &RemoteKeyColumn,
    cuts: &[ScalarValue],
    bucket: usize,
) -> DfResult<LogicalPlan> {
    let plan = bucket_filtered_plan(&side.remote_plan, &side.scan, key.scan_index, cuts, bucket)?;
    if MergeScanExec::encode_plan(&plan).is_err() {
        return internal_err!("{KEY_BUCKET_EXEC_NAME} key bucket remote plan cannot be encoded");
    }
    if analyze_remote_side(&plan)?.is_none() {
        return internal_err!(
            "{KEY_BUCKET_EXEC_NAME} key bucket remote plan left the remote shape"
        );
    }
    Ok(plan)
}

/// Rewrites `remote` so a real filter of `bucket` sits above its table scan and below everything
/// the scan feeds.
///
/// The filter is an ordinary logical `Filter`, not an entry in the scan's filter list: the scan
/// keeps the time range that the remote stage was planned for, and the remote plan keeps its
/// context, so the time-range rule can still split the same range afterwards.
fn bucket_filtered_plan(
    remote: &LogicalPlan,
    scan: &TableScan,
    key_index: usize,
    cuts: &[ScalarValue],
    bucket: usize,
) -> DfResult<LogicalPlan> {
    let (qualifier, field) = scan.projected_schema.qualified_field(key_index);
    let column = Expr::Column(match qualifier {
        Some(qualifier) => Column::new(Some(qualifier.clone()), field.name().as_str()),
        None => Column::new_unqualified(field.name().as_str()),
    });
    let Some(predicate) = key_range::bucket_predicate(column, cuts, bucket) else {
        return internal_err!("{KEY_BUCKET_EXEC_NAME} key bucket {bucket} has no filter");
    };
    let mut replaced = 0usize;
    let transformed = remote
        .clone()
        .transform_up(|node| {
            if matches!(&node, LogicalPlan::TableScan(candidate) if *candidate == *scan) {
                replaced += 1;
                let filter = Filter::try_new(predicate.clone(), Arc::new(node))?;
                return Ok(Transformed::yes(LogicalPlan::Filter(filter)));
            }
            Ok(Transformed::no(node))
        })?
        .data;
    if replaced != 1 {
        return internal_err!("{KEY_BUCKET_EXEC_NAME} replaced {replaced} scans of a remote plan");
    }
    if transformed.schema() != remote.schema() {
        return internal_err!("{KEY_BUCKET_EXEC_NAME} key bucket filter changed a remote schema");
    }
    Ok(transformed)
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{Field, Schema, SchemaRef, TimeUnit as ArrowTimeUnit};
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::Column as PhysicalColumn;
    use datafusion::physical_plan::Partitioning;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::coop::CooperativeExec;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::joins::{HashJoinExecBuilder, PartitionMode};
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion_common::tree_node::TreeNodeRecursion;
    use datafusion_expr::{
        JoinType, LogicalPlanBuilder, LogicalTableSource, Operator, binary_expr,
    };

    use super::*;

    fn utf8_cut(value: &str) -> ScalarValue {
        ScalarValue::Utf8(Some(value.to_string()))
    }

    /// A remote scan of `t` that reads the key `k` and the time index `ts`.
    fn remote_scan() -> TableScan {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new(
                "ts",
                DataType::Timestamp(ArrowTimeUnit::Millisecond, None),
                false,
            ),
        ]));
        let time_filter = binary_expr(
            Expr::Column(Column::from_name("ts")),
            Operator::GtEq,
            Expr::Literal(ScalarValue::TimestampMillisecond(Some(1000), None), None),
        );
        let source = Arc::new(LogicalTableSource::new(schema));
        let plan =
            LogicalPlanBuilder::scan_with_filters("t", source, Some(vec![0, 1]), vec![time_filter])
                .unwrap()
                .build()
                .unwrap();
        let LogicalPlan::TableScan(scan) = plan else {
            panic!("expected a table scan");
        };
        scan
    }

    /// A schema with the join key `k` and a second column `v` a wrong partitioning could pick.
    fn stage_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int32, true),
        ]))
    }

    fn stage(schema: &SchemaRef) -> Arc<dyn ExecutionPlan> {
        Arc::new(EmptyExec::new(Arc::clone(schema)))
    }

    /// A column of the input's own schema, which each side of a join resolves for itself.
    fn column_of(input: &Arc<dyn ExecutionPlan>, index: usize) -> Arc<dyn PhysicalExpr> {
        Arc::new(PhysicalColumn::new(
            input.schema().field(index).name(),
            index,
        ))
    }

    fn repartitioned(
        input: Arc<dyn ExecutionPlan>,
        keys: &[usize],
        partitions: usize,
    ) -> Arc<dyn ExecutionPlan> {
        let keys = keys.iter().map(|index| column_of(&input, *index)).collect();
        let partitioning = Partitioning::Hash(keys, partitions);
        Arc::new(RepartitionExec::try_new(input, partitioning).unwrap())
    }

    fn partitioned_join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        on: &[(usize, usize)],
    ) -> Arc<dyn ExecutionPlan> {
        let on = on
            .iter()
            .map(|(left_index, right_index)| {
                (
                    column_of(&left, *left_index),
                    column_of(&right, *right_index),
                )
            })
            .collect();
        HashJoinExecBuilder::new(left, right, on, JoinType::Inner)
            .with_partition_mode(PartitionMode::Partitioned)
            .build_exec()
            .unwrap()
    }

    #[test]
    fn test_bucket_filter_sits_above_the_scan_and_keeps_the_time_range() {
        let scan = remote_scan();
        let remote = LogicalPlanBuilder::from(LogicalPlan::TableScan(scan.clone()))
            .project(vec![Expr::Column(Column::from_name("k"))])
            .unwrap()
            .build()
            .unwrap();

        let cuts = vec![utf8_cut("m")];
        let filtered = bucket_filtered_plan(&remote, &scan, 0, &cuts, 1).unwrap();

        let rendered = filtered.display_indent().to_string();
        let projection = rendered.find("Projection").expect("a projection");
        let filter = rendered.find("Filter").expect("a filter");
        let scan_at = rendered.find("TableScan").expect("a table scan");
        assert!(projection < filter && filter < scan_at, "{rendered}");
        assert!(rendered.contains("\"m\""), "{rendered}");

        let mut filtered_scan = None;
        filtered
            .apply(|node| {
                if let LogicalPlan::TableScan(table_scan) = node {
                    filtered_scan = Some(table_scan.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        let filtered_scan = filtered_scan.expect("a table scan");
        assert_eq!(filtered_scan.filters, scan.filters);
        assert_eq!(filtered.schema(), remote.schema());
    }

    #[test]
    fn test_bucket_cuts_must_be_typed_and_ordered() {
        assert!(bucket_cuts_are_usable(
            &[utf8_cut("m"), utf8_cut("z")],
            &DataType::Utf8
        ));
        assert!(!bucket_cuts_are_usable(&[], &DataType::Utf8));
        assert!(!bucket_cuts_are_usable(
            &[utf8_cut("z"), utf8_cut("m")],
            &DataType::Utf8
        ));
        assert!(!bucket_cuts_are_usable(
            &[ScalarValue::Utf8(None)],
            &DataType::Utf8
        ));
        assert!(!bucket_cuts_are_usable(
            &[ScalarValue::Int64(Some(1))],
            &DataType::Utf8
        ));
        assert!(!bucket_cuts_are_usable(&[utf8_cut("m")], &DataType::Int64));
    }

    #[test]
    fn test_one_stage_cannot_be_both_sides_of_a_bucket() {
        let schema = stage_schema();
        let shared = stage(&schema);
        assert!(shares_stage(&shared, &shared));
        assert!(shares_stage(&shared, &Arc::clone(&shared)));
        assert!(!shares_stage(&shared, &stage(&schema)));
    }

    #[test]
    fn test_row_limiting_nodes_are_not_bucketable() {
        let schema = stage_schema();
        let input = stage(&schema);
        assert!(!limits_rows(&input));

        let coalesced = Arc::new(CoalescePartitionsExec::new(Arc::clone(&input)));
        let coalesced_input: Arc<dyn ExecutionPlan> = coalesced;
        assert!(!limits_rows(&coalesced_input));

        // A coalescing node that took the plan's limit keeps the first rows it happened to see.
        let fetch_one: Arc<dyn ExecutionPlan> =
            Arc::new(CoalescePartitionsExec::new(Arc::clone(&input)).with_fetch(Some(1)));
        assert!(limits_rows(&fetch_one));

        // A limit that only skips rows picks them by their order just the same.
        let skipped: Arc<dyn ExecutionPlan> =
            Arc::new(GlobalLimitExec::new(Arc::clone(&input), 3, None));
        assert!(limits_rows(&skipped));
        let kept: Arc<dyn ExecutionPlan> =
            Arc::new(GlobalLimitExec::new(Arc::clone(&input), 0, None));
        assert!(!limits_rows(&kept));
    }

    fn int_hint(min: i64, max: i64) -> FirstKeyRange {
        FirstKeyRange::new(ScalarValue::Int64(Some(min)), ScalarValue::Int64(Some(max)))
            .expect("an ordered hint")
    }

    #[test]
    fn test_hinted_key_range_covers_both_stages() {
        let (left, right) = (int_hint(3, 9), int_hint(1, 7));
        let (int64, utf8) = (DataType::Int64, DataType::Utf8);
        assert_eq!(
            hinted_key_range(&int64, &int64, Some(&left), Some(&right)),
            Some((ScalarValue::Int64(Some(1)), ScalarValue::Int64(Some(9))))
        );
        // A hint only one stage carries places no bucket.
        assert_eq!(hinted_key_range(&int64, &int64, Some(&left), None), None);
        // Neither does a hint of another type than the key the buckets filter on.
        assert_eq!(
            hinted_key_range(&utf8, &int64, Some(&left), Some(&right)),
            None
        );
        assert_eq!(
            hinted_key_range(&int64, &utf8, Some(&left), Some(&right)),
            None
        );
    }

    #[test]
    fn test_hinted_key_range_takes_a_valid_string_hint_of_the_key() {
        // A dictionary-encoded string key is bucketed by its logical values, which a hint carries.
        let hint = |min: &str, max: &str| {
            FirstKeyRange::new(
                ScalarValue::Utf8(Some(min.to_string())),
                ScalarValue::Utf8(Some(max.to_string())),
            )
            .expect("an ordered hint")
        };
        assert_eq!(
            hinted_key_range(
                &DataType::Utf8,
                &DataType::Utf8,
                Some(&hint("m", "z")),
                Some(&hint("a", "q"))
            ),
            Some((utf8_cut("a"), utf8_cut("z")))
        );
        // An inverted hint of the supported type is not valid, so it places no bucket.
        let inverted = FirstKeyRange {
            min: ScalarValue::Utf8(Some("z".to_string())),
            max: ScalarValue::Utf8(Some("a".to_string())),
        };
        assert_eq!(
            hinted_key_range(
                &DataType::Utf8,
                &DataType::Utf8,
                Some(&inverted),
                Some(&inverted)
            ),
            None
        );
    }

    fn join_with_mode(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        on: &[(usize, usize)],
        mode: PartitionMode,
    ) -> Arc<dyn ExecutionPlan> {
        let on = on
            .iter()
            .map(|(left_index, right_index)| {
                (
                    column_of(&left, *left_index),
                    column_of(&right, *right_index),
                )
            })
            .collect();
        HashJoinExecBuilder::new(left, right, on, JoinType::Inner)
            .with_partition_mode(mode)
            .build_exec()
            .unwrap()
    }

    fn collect_left_join(
        schema: &SchemaRef,
    ) -> (
        Arc<dyn ExecutionPlan>,
        Arc<dyn ExecutionPlan>,
        Arc<dyn ExecutionPlan>,
    ) {
        let left_leaf = stage(schema);
        let right_leaf = stage(schema);
        let left: Arc<dyn ExecutionPlan> = Arc::new(CooperativeExec::new(Arc::clone(&left_leaf)));
        let right: Arc<dyn ExecutionPlan> = Arc::new(CooperativeExec::new(Arc::clone(&right_leaf)));
        let join = join_with_mode(left, right, &[(0, 0)], PartitionMode::CollectLeft);
        (join, left_leaf, right_leaf)
    }

    #[test]
    fn test_collect_left_bucket_join_is_rebuilt_partitioned_with_fresh_leaves() {
        let schema = stage_schema();
        let (join, left_leaf, right_leaf) = collect_left_join(&schema);
        let fresh_left = stage(&schema);
        let fresh_right = stage(&schema);
        let rebuilt = rebuild_bucket_tree(
            &join,
            &left_leaf,
            &right_leaf,
            &fresh_left,
            &fresh_right,
            true,
        )
        .unwrap();
        let rebuilt_join = rebuilt.downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(*rebuilt_join.partition_mode(), PartitionMode::Partitioned);
        assert_eq!(rebuilt.output_partitioning().partition_count(), 1);
        assert!(!Arc::ptr_eq(&join, &rebuilt));
        let mut leaves = 0usize;
        rebuilt
            .apply(|node| {
                if Arc::ptr_eq(node, &fresh_left) || Arc::ptr_eq(node, &fresh_right) {
                    leaves += 1;
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(leaves, 2);

        let kept = rebuild_bucket_tree(
            &join,
            &left_leaf,
            &right_leaf,
            &stage(&schema),
            &stage(&schema),
            false,
        )
        .unwrap();
        assert_eq!(
            *kept
                .downcast_ref::<HashJoinExec>()
                .unwrap()
                .partition_mode(),
            PartitionMode::CollectLeft
        );
    }

    #[test]
    fn test_time_chunking_is_not_stacked_on_collect_left_buckets() {
        let schema = stage_schema();
        let (join, _, _) = collect_left_join(&schema);
        let join = join.downcast_ref::<HashJoinExec>().unwrap();
        let mut config = ConfigOptions::default();
        config.extensions.insert(TimeRangeChunkOptions {
            join: true,
            group_key_bucket: true,
            bucket_budget_bytes: None,
        });
        assert!(!bucket_time_chunk_enabled(join, &config));

        let partitioned = partitioned_join(
            repartitioned(stage(&schema), &[0], 1),
            repartitioned(stage(&schema), &[0], 1),
            &[(0, 0)],
        );
        assert!(bucket_time_chunk_enabled(
            partitioned.downcast_ref::<HashJoinExec>().unwrap(),
            &config,
        ));
    }
}
