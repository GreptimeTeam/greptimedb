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
//! The rewritten [`KeyBucketSourceExec`] has a single output partition and runs
//! one bucket at a time: each bucket rebuilds the aggregation, the join, and
//! both remote stages, with a real filter above each remote scan. A partitioned
//! join may also be chunked by time via [`try_wrap_join`]; a `CollectLeft` join
//! keeps its whole time range.
//!
//! The plan keeps one template and the cut points only. One execution runs every
//! bucket in order and proves the region watermarks of both stages at the end of
//! the last one, so the figures and the proofs of a cancelled or failed run are
//! never reported. The nodes a bucket rebuilt report their figures on the
//! template node they replaced, including the join and repartitions an inner
//! time-range wrapper rebuilt from them.

mod cost;

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::datatypes::{DataType, SchemaRef};
use common_recordbatch::adapter::CollectedNodeMetrics;
use common_telemetry::info;
use datafusion::config::ConfigOptions;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::sanity_checker::SanityCheckPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream,
    execute_stream,
};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result as DfResult, ScalarValue, internal_err};
use datafusion_expr::{Expr, Filter, LogicalPlan, TableScan};
use futures::StreamExt;
use store_api::region_engine::FirstKeyRange;
use store_api::storage::ScanReadPolicy;

use super::{
    ChunkNodeMetrics, JoinGroupKey, RemoteKeyColumn, RemoteSide, analyze_remote_side,
    find_join_candidate_with_mode, find_join_group_key, flow_watermark_guard, fresh_join_leaf,
    join_merge_scans, join_on_raw_time_index, join_segments, refresh_join_leaves,
    same_join_output_partitioning, try_wrap_join,
};
use crate::dist_plan::MergeScanExec;
use crate::optimizer::time_range_chunk::key_range;
use crate::optimizer::time_range_chunk::{
    MAX_SEGMENTS, TimeRangeChunkSourceExec, reject_none, same_partitioning,
};
use crate::options::{TimeRangeChunkOptions, scan_read_policy};

/// Name of the join-key bucket wrapper in plans and messages.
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
/// The wrapper replaces the aggregation, so nothing above it is dropped and the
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
    let buckets = KeyBuckets::new(Arc::clone(&candidate), sources, key, cuts, config.clone());

    for bucket in 0..buckets.bucket_count() {
        let planned = buckets.source.plan_bucket(bucket)?;
        if planned.plan.schema() != candidate.schema()
            || planned.plan.output_ordering() != candidate.output_ordering()
        {
            reject_key!("bucket_plan_properties");
        }
        bucket_leaves(&planned.plan, &planned.left_leaf, &planned.right_leaf)?;
    }

    let wrapped: Arc<dyn ExecutionPlan> =
        Arc::new(KeyBucketSourceExec::new(buckets, candidate.schema()));
    let wrapper = Arc::clone(&wrapped);
    let target = Arc::clone(&candidate);
    let transformed = physical_plan
        .clone()
        .transform_up(|node| {
            if Arc::ptr_eq(&node, &target) {
                Ok(Transformed::yes(Arc::clone(&wrapper)))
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
    Ok(Some(SanityCheckPlan::new().optimize(transformed, config)?))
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
    if *join.partition_mode() != PartitionMode::Partitioned
        || !time_chunk_enabled(config)
        || range != sources.right_side.range
        || !join_on_raw_time_index(join, &sources.left_side, &sources.right_side).unwrap_or(false)
    {
        return 1;
    }
    join_segments(range.0, range.1, sources.left_side.ts_unit).map_or(1, |segments| segments.len())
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

/// The two remote stages under a join, what they read, and the watermark proof they need.
struct JoinSources {
    join: Arc<dyn ExecutionPlan>,
    left_leaf: Arc<dyn ExecutionPlan>,
    right_leaf: Arc<dyn ExecutionPlan>,
    left_side: RemoteSide,
    right_side: RemoteSide,
    guard_region_watermark: bool,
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
    let Some(guard_region_watermark) = flow_watermark_guard(left_ctx) else {
        reject_key!("flow_query_extensions");
    };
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
        guard_region_watermark,
    }))
}

/// Whether a join runs one stage on both sides, which cannot be cut into two independent sides.
///
/// One shared stage would take one bucket's filter for both sides, so the other side's rows would
/// be filtered by a bucket they do not belong to.
fn shares_stage(left: &Arc<dyn ExecutionPlan>, right: &Arc<dyn ExecutionPlan>) -> bool {
    Arc::ptr_eq(left, right)
}

/// Whether two stages read the same regions in the same query context.
fn same_stage(left: &Arc<dyn ExecutionPlan>, right: &Arc<dyn ExecutionPlan>) -> bool {
    let (Some(left), Some(right)) = (
        left.downcast_ref::<MergeScanExec>(),
        right.downcast_ref::<MergeScanExec>(),
    ) else {
        return false;
    };
    left.regions() == right.regions() && Arc::ptr_eq(left.query_context(), right.query_context())
}

/// The partitioning the join repartitions each of its two inputs into.
fn join_input_partitioning(
    join: &Arc<dyn ExecutionPlan>,
) -> Option<(&Partitioning, &Partitioning)> {
    let join = join.downcast_ref::<HashJoinExec>()?;
    let left = join.left().downcast_ref::<RepartitionExec>()?;
    let right = join.right().downcast_ref::<RepartitionExec>()?;
    Some((left.partitioning(), right.partitioning()))
}

/// Whether two joins produce the same rows from the same sides: the same equality pairs over the
/// same join shape.
fn same_join_equality(left: &Arc<dyn ExecutionPlan>, right: &Arc<dyn ExecutionPlan>) -> bool {
    let (Some(left), Some(right)) = (
        left.downcast_ref::<HashJoinExec>(),
        right.downcast_ref::<HashJoinExec>(),
    ) else {
        return false;
    };
    left.on() == right.on()
        && left.projection == right.projection
        && left.null_equality() == right.null_equality()
        && left.null_aware == right.null_aware
        && *left.join_type() == *right.join_type()
        && *left.partition_mode() == *right.partition_mode()
}

/// Whether a rebuilt join is the join the cuts were planned against, down to how it distributes it.
///
/// A partitioned hash join emits a row only where the two matching rows landed in the same partition
/// of each side, so two inputs repartitioned into different counts lose rows instead of failing, and
/// each side must keep the keys and count of the side it replaces.
///
/// The two sides read different schemas, so the same keys sit at different column positions and their
/// partitionings are not comparable with each other: `ON ts = ts, host = host` is repartitioned by
/// `ts@0, host@1` on one side and by `host@0, ts@1` on the other. Only the partition count has to
/// agree across sides.
fn same_join_repartitioning(
    rebuilt: &Arc<dyn ExecutionPlan>,
    current: &Arc<dyn ExecutionPlan>,
) -> bool {
    if !same_join_equality(rebuilt, current)
        || rebuilt.children().len() != 2
        || current.children().len() != 2
    {
        return false;
    }
    if rebuilt
        .downcast_ref::<HashJoinExec>()
        .is_some_and(|join| *join.partition_mode() == PartitionMode::CollectLeft)
    {
        return rebuilt.children().into_iter().zip(current.children()).all(
            |(rebuilt_child, current_child)| {
                rebuilt_child.output_partitioning().partition_count() == 1
                    && current_child.output_partitioning().partition_count() == 1
                    && same_partitioning(
                        rebuilt_child.output_partitioning(),
                        current_child.output_partitioning(),
                    )
            },
        );
    }
    let (Some((rebuilt_left, rebuilt_right)), Some((current_left, current_right))) = (
        join_input_partitioning(rebuilt),
        join_input_partitioning(current),
    ) else {
        return false;
    };
    rebuilt_left.partition_count() == rebuilt_right.partition_count()
        && same_join_output_partitioning(rebuilt_left, current_left)
        && same_join_output_partitioning(rebuilt_right, current_right)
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

/// One key bucket's plan, the nodes it runs, and the two stages it reads.
struct BucketPlan {
    plan: Arc<dyn ExecutionPlan>,
    nodes: BucketNodes,
    left_leaf: Arc<dyn ExecutionPlan>,
    right_leaf: Arc<dyn ExecutionPlan>,
    /// The time-range wrapper the bucket runs inside, when it is chunked in time as well.
    time_chunks: Option<Arc<dyn ExecutionPlan>>,
}

/// A template node and the node that ran it for one key bucket.
type BucketNodes = Vec<(Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>)>;

/// The parts of a bucketed join that outlive one bucket and one execution.
struct BucketSource {
    template: Arc<dyn ExecutionPlan>,
    join: Arc<dyn ExecutionPlan>,
    left_leaf: Arc<dyn ExecutionPlan>,
    right_leaf: Arc<dyn ExecutionPlan>,
    key: JoinGroupKey,
    left_side: RemoteSide,
    right_side: RemoteSide,
    cuts: Vec<ScalarValue>,
    /// Whether a bucket is split into time segments as well.
    time_chunk: bool,
    guard_region_watermark: bool,
    config: ConfigOptions,
}

impl BucketSource {
    fn bucket_count(&self) -> usize {
        self.cuts.len() + 1
    }

    fn cuts_display(&self) -> String {
        self.cuts
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Rebuilds the whole final aggregation for one key bucket.
    fn plan_bucket(&self, bucket: usize) -> DfResult<BucketPlan> {
        let left_plan = bucket_remote_plan(&self.left_side, &self.key.left, &self.cuts, bucket)?;
        let right_plan = bucket_remote_plan(&self.right_side, &self.key.right, &self.cuts, bucket)?;
        let (Some(left_merge), Some(right_merge)) = (
            self.left_leaf.downcast_ref::<MergeScanExec>(),
            self.right_leaf.downcast_ref::<MergeScanExec>(),
        ) else {
            return internal_err!("{KEY_BUCKET_EXEC_NAME} template leaf is not a merge scan");
        };
        // A bucket reports the local figures of a stage into the template stage it replaces, while
        // its remote sub-stage metrics and watermark proof stay bucket-local and are absorbed after
        // the bucket ends.
        let left_leaf: Arc<dyn ExecutionPlan> =
            Arc::new(left_merge.with_segment_remote_input(left_plan)?);
        let right_leaf: Arc<dyn ExecutionPlan> =
            Arc::new(right_merge.with_segment_remote_input(right_plan)?);
        let tree = instantiate_bucket(
            &self.template,
            &self.left_leaf,
            &self.right_leaf,
            &left_leaf,
            &right_leaf,
        )?;
        // A bucket that holds more than one time segment is chunked in time by the join rule, which
        // refuses a range it cannot split and then leaves the bucket as one aggregation.
        let plan = if self.time_chunk {
            match try_wrap_join(&tree, &self.config)? {
                Some(wrapped) => wrapped,
                None => tree,
            }
        } else {
            tree
        };
        // The time rule rebuilds the nodes above the join it wraps, so the nodes this bucket built are
        // not the nodes that run: they are read back from the plan, looking through the wrapper.
        let nodes = align_nodes(&self.template, &plan)?;
        let time_chunks = find_time_chunks(&plan)?;
        Ok(BucketPlan {
            plan,
            nodes,
            left_leaf,
            right_leaf,
            time_chunks,
        })
    }
}

/// Rebuilds `template` for one key bucket, with `fresh_left` and `fresh_right` as its two leaves.
fn instantiate_bucket(
    template: &Arc<dyn ExecutionPlan>,
    left_leaf: &Arc<dyn ExecutionPlan>,
    right_leaf: &Arc<dyn ExecutionPlan>,
    fresh_left: &Arc<dyn ExecutionPlan>,
    fresh_right: &Arc<dyn ExecutionPlan>,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    if Arc::ptr_eq(template, left_leaf) || Arc::ptr_eq(template, right_leaf) {
        let fresh = if Arc::ptr_eq(template, left_leaf) {
            fresh_left
        } else {
            fresh_right
        };
        return Ok(Arc::clone(fresh));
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
        rebuilt_children.push(instantiate_bucket(
            child,
            left_leaf,
            right_leaf,
            fresh_left,
            fresh_right,
        )?);
    }
    let join = template.downcast_ref::<HashJoinExec>();
    let rebuilt = match join {
        // A rebuilt join records its own build memory and hash table, so no bucket adds its peak to
        // the next one's.
        Some(join) => join
            .builder()
            .with_new_children(rebuilt_children)?
            .reset_state()
            .build_exec()?,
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
        same_join_output_partitioning(
            rebuilt.output_partitioning(),
            template.output_partitioning(),
        )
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

/// The two remote stages `plan` runs, left first, checked against the stages the bucket built.
///
/// A plan that runs one stage twice, or runs a stage this bucket did not build, cannot report the
/// proofs and figures of the bucket it ended.
fn bucket_leaves(
    plan: &Arc<dyn ExecutionPlan>,
    left_leaf: &Arc<dyn ExecutionPlan>,
    right_leaf: &Arc<dyn ExecutionPlan>,
) -> DfResult<(Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>)> {
    let mut leaves: Vec<Arc<dyn ExecutionPlan>> = Vec::with_capacity(2);
    plan.apply(|node| {
        if node.is::<MergeScanExec>() {
            leaves.push(Arc::clone(node));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if leaves.len() != 2 {
        return internal_err!(
            "{KEY_BUCKET_EXEC_NAME} a bucket plan runs {} remote stages",
            leaves.len()
        );
    }
    if !Arc::ptr_eq(&leaves[0], left_leaf) || !Arc::ptr_eq(&leaves[1], right_leaf) {
        return internal_err!("{KEY_BUCKET_EXEC_NAME} a bucket plan runs other remote stages");
    }
    Ok((Arc::clone(&leaves[0]), Arc::clone(&leaves[1])))
}

/// The time-range wrapper `plan` houses, if the bucket is chunked in time as well.
fn find_time_chunks(plan: &Arc<dyn ExecutionPlan>) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    let mut chunks = None;
    plan.apply(|node| {
        if node.is::<TimeRangeChunkSourceExec>() {
            chunks = Some(Arc::clone(node));
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(chunks)
}

/// Pairs every node of `template` with the node that runs it in `plan`.
///
/// The nodes a bucket rebuilt are not the nodes that run: the time rule rebuilds everything above the
/// join it wraps and puts a wrapper and its own rebuild of the join in its place. The pairs therefore
/// come from the plan itself, read against the template the cuts were planned on.
fn align_nodes(
    template: &Arc<dyn ExecutionPlan>,
    plan: &Arc<dyn ExecutionPlan>,
) -> DfResult<BucketNodes> {
    let mut nodes = Vec::with_capacity(8);
    align_node(template, plan, &mut nodes)?;
    Ok(nodes)
}

/// Pairs one template node with the node that runs it, going through the wrapper of a rebuilt join.
fn align_node(
    template: &Arc<dyn ExecutionPlan>,
    actual: &Arc<dyn ExecutionPlan>,
    nodes: &mut BucketNodes,
) -> DfResult<()> {
    if template.is::<HashJoinExec>()
        && !actual.is::<HashJoinExec>()
        && let Some(inner) = wrapped_join(actual)
    {
        return align_node(template, &inner, nodes);
    }
    nodes.push((Arc::clone(template), Arc::clone(actual)));
    let template_children = template.children();
    let actual_children = actual.children();
    if template_children.len() != actual_children.len() {
        return internal_err!(
            "{KEY_BUCKET_EXEC_NAME} bucket plan runs {} nodes where the template has {}",
            actual_children.len(),
            template_children.len()
        );
    }
    for (template_child, actual_child) in template_children.into_iter().zip(actual_children) {
        align_node(template_child, actual_child, nodes)?;
    }
    Ok(())
}

/// The join a time-range wrapper rebuilt, if `node` stands in for a join.
///
/// The wrapper sits under a throttle and drives one template, so a rebuilt join is reached by walking
/// down the single children of `node` until the wrapper, and taking the join it drives.
fn wrapped_join(node: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    let mut current = Arc::clone(node);
    loop {
        if current.is::<TimeRangeChunkSourceExec>() {
            let template = current.children().into_iter().next().map(Arc::clone);
            return template.filter(|template| template.is::<HashJoinExec>());
        }
        let children = current.children();
        if children.len() != 1 {
            return None;
        }
        current = Arc::clone(children[0]);
    }
}

/// Folds the figures the time-range wrapper of one bucket collected for the join and repartitions it
/// rebuilt into the nodes of the outer template, which is where a reader of the plan finds them.
///
/// The wrapper reports each of them once, so folding them in once adds every figure once.
fn fold_time_chunked_figures(
    node_metrics: &ChunkNodeMetrics,
    nodes: &BucketNodes,
    chunks: &Arc<dyn ExecutionPlan>,
) {
    let Some(chunks) = chunks.downcast_ref::<TimeRangeChunkSourceExec>() else {
        return;
    };
    for collected in chunks.node_metrics() {
        let Some((template_node, _)) = nodes
            .iter()
            .find(|(_, node)| Arc::ptr_eq(node, &collected.node))
        else {
            continue;
        };
        node_metrics.fold_collected(template_node, &collected.metrics);
    }
}

/// The bucket wrapper's plan: one template, the cut points, and the figures one execution recorded.
struct KeyBuckets {
    source: Arc<BucketSource>,
    /// Whether this wrapper started its one execution, so it cannot report the same proofs twice.
    started: AtomicBool,
    node_metrics: Arc<ChunkNodeMetrics>,
}

impl KeyBuckets {
    fn new(
        template: Arc<dyn ExecutionPlan>,
        sources: JoinSources,
        key: JoinGroupKey,
        cuts: Vec<ScalarValue>,
        config: ConfigOptions,
    ) -> Self {
        let time_chunk = sources
            .join
            .downcast_ref::<HashJoinExec>()
            .is_some_and(|join| *join.partition_mode() == PartitionMode::Partitioned)
            && time_chunk_enabled(&config)
            && time_chunk_fits(&sources.left_side, cuts.len() + 1);
        let source = BucketSource {
            template,
            join: sources.join,
            left_leaf: sources.left_leaf,
            right_leaf: sources.right_leaf,
            key,
            left_side: sources.left_side,
            right_side: sources.right_side,
            cuts,
            time_chunk,
            guard_region_watermark: sources.guard_region_watermark,
            config,
        };
        Self::from_source(Arc::new(source))
    }

    fn from_source(source: Arc<BucketSource>) -> Self {
        Self {
            source,
            started: AtomicBool::new(false),
            node_metrics: Arc::new(ChunkNodeMetrics::default()),
        }
    }

    fn template(&self) -> &Arc<dyn ExecutionPlan> {
        &self.source.template
    }

    fn bucket_count(&self) -> usize {
        self.source.bucket_count()
    }

    /// The figures the buckets recorded for the nodes of the final template.
    fn node_metrics(&self) -> Vec<CollectedNodeMetrics> {
        self.node_metrics.report()
    }

    /// Replaces the template, keeping the cut points and starting the proofs from zero.
    fn with_template(
        &self,
        template: Arc<dyn ExecutionPlan>,
        schema: &SchemaRef,
    ) -> DfResult<Self> {
        if template.schema() != *schema {
            return internal_err!("{KEY_BUCKET_EXEC_NAME} new template changed its schema");
        }
        let (Some(current_aggregate), Some(new_aggregate)) = (
            self.source.template.downcast_ref::<AggregateExec>(),
            template.downcast_ref::<AggregateExec>(),
        ) else {
            return internal_err!("{KEY_BUCKET_EXEC_NAME} new template is not an aggregate");
        };
        if current_aggregate.mode() != new_aggregate.mode() {
            return internal_err!("{KEY_BUCKET_EXEC_NAME} new template changed its aggregate mode");
        }
        let Some(key) = find_join_group_key(&template)? else {
            return internal_err!("{KEY_BUCKET_EXEC_NAME} new template has no join group key");
        };
        if key.left.scan != self.source.key.left.scan
            || key.left.scan_index != self.source.key.left.scan_index
            || key.left.output_index != self.source.key.left.output_index
            || key.left.data_type != self.source.key.left.data_type
            || key.right.scan != self.source.key.right.scan
            || key.right.scan_index != self.source.key.right.scan_index
            || key.right.output_index != self.source.key.right.output_index
            || key.right.data_type != self.source.key.right.data_type
        {
            return internal_err!("{KEY_BUCKET_EXEC_NAME} new template changed the join group key");
        }
        let Some(sources) = join_sources(&template)? else {
            return internal_err!("{KEY_BUCKET_EXEC_NAME} new template left the join shape");
        };
        if sources.left_side != self.source.left_side
            || sources.right_side != self.source.right_side
            || sources.guard_region_watermark != self.source.guard_region_watermark
        {
            return internal_err!("{KEY_BUCKET_EXEC_NAME} new template changed its remote stages");
        }
        if !same_stage(&sources.left_leaf, &self.source.left_leaf)
            || !same_stage(&sources.right_leaf, &self.source.right_leaf)
        {
            return internal_err!(
                "{KEY_BUCKET_EXEC_NAME} new template changed its remote regions or context"
            );
        }
        if !same_join_repartitioning(&sources.join, &self.source.join) {
            return internal_err!(
                "{KEY_BUCKET_EXEC_NAME} new template changed its join or its input partitioning"
            );
        }
        let fresh_left = fresh_join_leaf(&sources.left_leaf)?;
        let fresh_right = fresh_join_leaf(&sources.right_leaf)?;
        let refreshed = refresh_join_leaves(
            &template,
            &sources.left_leaf,
            &sources.right_leaf,
            Arc::clone(&fresh_left),
            Arc::clone(&fresh_right),
        )?;
        let source = BucketSource {
            template: refreshed,
            join: sources.join,
            left_leaf: fresh_left,
            right_leaf: fresh_right,
            key,
            left_side: sources.left_side,
            right_side: sources.right_side,
            cuts: self.source.cuts.clone(),
            time_chunk: self.source.time_chunk,
            guard_region_watermark: sources.guard_region_watermark,
            config: self.source.config.clone(),
        };
        Ok(Self::from_source(Arc::new(source)))
    }

    fn execute(
        &self,
        context: Arc<TaskContext>,
        metrics: &ExecutionPlanMetricsSet,
        schema: &SchemaRef,
    ) -> DfResult<SendableRecordBatchStream> {
        if self.started.swap(true, Ordering::AcqRel) {
            return internal_err!("{KEY_BUCKET_EXEC_NAME} executed twice");
        }
        let source = Arc::clone(&self.source);
        let node_metrics = Arc::clone(&self.node_metrics);
        let buckets_total = MetricBuilder::new(metrics).global_counter("key_buckets");
        let buckets_released = MetricBuilder::new(metrics).global_counter("key_buckets_released");
        let output_rows_total = MetricBuilder::new(metrics).global_counter("key_bucket_rows");
        buckets_total.add(source.bucket_count());
        let schema = Arc::clone(schema);

        let stream = async_stream::try_stream! {
            let bucket_count = source.bucket_count();
            // A bucket proves its own regions, and only a run that reached the last bucket can
            // report them: a failed or cancelled run leaves the stages unproved.
            let mut proved = source.guard_region_watermark;
            for bucket in 0..bucket_count {
                let bucket_plan = source.plan_bucket(bucket)?;
                let (left_leaf, right_leaf) = bucket_leaves(
                    &bucket_plan.plan,
                    &bucket_plan.left_leaf,
                    &bucket_plan.right_leaf,
                )?;
                let guard = node_metrics.begin_segment(bucket, &bucket_plan.nodes);
                let mut rows_total = 0usize;
                {
                    let mut bucket_stream =
                        execute_stream(Arc::clone(&bucket_plan.plan), context.clone())?;
                    while let Some(batch) = bucket_stream.next().await {
                        let batch = batch?;
                        let rows = batch.num_rows();
                        rows_total += rows;
                        output_rows_total.add(rows);
                        yield batch;
                    }
                }

                let mut bucket_proved = true;
                for (template_leaf, executed_leaf) in [
                    (&source.left_leaf, &left_leaf),
                    (&source.right_leaf, &right_leaf),
                ] {
                    let (Some(template_scan), Some(executed_scan)) = (
                        template_leaf.downcast_ref::<MergeScanExec>(),
                        executed_leaf.downcast_ref::<MergeScanExec>(),
                    ) else {
                        continue;
                    };
                    if !template_scan.absorb_sub_stage_metrics(executed_scan) {
                        bucket_proved = false;
                    }
                }
                if source.guard_region_watermark && !bucket_proved {
                    proved = false;
                }
                if let Some(chunks) = bucket_plan.time_chunks.as_ref() {
                    fold_time_chunked_figures(&node_metrics, &bucket_plan.nodes, chunks);
                }
                drop(guard);
                drop(bucket_plan);
                buckets_released.add(1);
                info!(
                    "{KEY_BUCKET_EXEC_NAME} join key bucket {}/{} released output_rows={rows_total}",
                    bucket + 1,
                    bucket_count,
                );
            }
            if proved {
                for leaf in [&source.left_leaf, &source.right_leaf] {
                    if let Some(scan) = leaf.downcast_ref::<MergeScanExec>() {
                        scan.mark_segments_complete();
                    }
                }
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// The plan properties of the bucket wrapper: the template's, in one output partition.
fn bucket_properties(template: &Arc<dyn ExecutionPlan>, schema: SchemaRef) -> Arc<PlanProperties> {
    let template_properties = template.properties();
    Arc::new(
        PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            template.pipeline_behavior(),
            template.boundedness(),
        )
        .with_scheduling_type(template_properties.scheduling_type)
        .with_evaluation_type(template_properties.evaluation_type),
    )
}

/// Serial join-key bucket wrapper over a complete final aggregation.
///
/// Its one child is the final aggregation it drives. Buckets run one at a time in its single output
/// partition, each rebuilding that subtree for one bucket of the join key.
pub(crate) struct KeyBucketSourceExec {
    buckets: KeyBuckets,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl KeyBucketSourceExec {
    fn new(buckets: KeyBuckets, schema: SchemaRef) -> Self {
        let properties = bucket_properties(buckets.template(), schema.clone());
        Self {
            buckets,
            schema,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    /// The figures the buckets recorded for the nodes of the final template it drives.
    pub(crate) fn node_metrics(&self) -> Vec<CollectedNodeMetrics> {
        self.buckets.node_metrics()
    }
}

impl fmt::Debug for KeyBucketSourceExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(self.name())
            .field("key_buckets", &self.buckets.bucket_count())
            .finish()
    }
}

impl DisplayAs for KeyBucketSourceExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{}: key_buckets={}, key_cuts=[{}]",
            self.name(),
            self.buckets.bucket_count(),
            self.buckets.source.cuts_display()
        )
    }
}

impl ExecutionPlan for KeyBucketSourceExec {
    fn name(&self) -> &str {
        KEY_BUCKET_EXEC_NAME
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![self.buckets.template()]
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
        if children.len() != 1 {
            return internal_err!(
                "{} expects one join template child, got {}",
                self.name(),
                children.len()
            );
        }
        let template = Arc::clone(&children[0]);
        let buckets = self.buckets.with_template(template, &self.schema)?;
        Ok(Arc::new(Self::new(buckets, self.schema.clone())))
    }

    fn reset_state(self: Arc<Self>) -> DfResult<Arc<dyn ExecutionPlan>> {
        let template = Arc::clone(self.buckets.template());
        self.replace_children(
            vec![template],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("{} invalid partition {partition}", self.name());
        }
        self.buckets.execute(context, &self.metrics, &self.schema)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{Field, Schema, TimeUnit as ArrowTimeUnit};
    use datafusion::physical_expr::expressions::Column as PhysicalColumn;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::joins::{HashJoinExecBuilder, PartitionMode};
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
    fn test_rebuilt_join_keeps_the_repartitioning_of_both_its_inputs() {
        let schema = stage_schema();
        let current = partitioned_join(
            repartitioned(stage(&schema), &[0], 2),
            repartitioned(stage(&schema), &[0], 2),
            &[(0, 0)],
        );
        let same = partitioned_join(
            repartitioned(stage(&schema), &[0], 2),
            repartitioned(stage(&schema), &[0], 2),
            &[(0, 0)],
        );
        assert!(same_join_repartitioning(&same, &current));

        // One side repartitioned by another key of the same count: the matching rows no longer meet.
        let crossed = partitioned_join(
            repartitioned(stage(&schema), &[0], 2),
            repartitioned(stage(&schema), &[1], 2),
            &[(0, 0)],
        );
        assert!(!same_join_repartitioning(&crossed, &current));

        // Both sides moved to another key: consistent, but not the join the cuts were planned on.
        let moved = partitioned_join(
            repartitioned(stage(&schema), &[1], 2),
            repartitioned(stage(&schema), &[1], 2),
            &[(0, 0)],
        );
        assert!(!same_join_repartitioning(&moved, &current));

        // Another partition count.
        let divided = partitioned_join(
            repartitioned(stage(&schema), &[0], 4),
            repartitioned(stage(&schema), &[0], 4),
            &[(0, 0)],
        );
        assert!(!same_join_repartitioning(&divided, &current));

        // Another equality pair.
        let reordered = partitioned_join(
            repartitioned(stage(&schema), &[0], 2),
            repartitioned(stage(&schema), &[0], 2),
            &[(1, 1)],
        );
        assert!(!same_join_repartitioning(&reordered, &current));
    }

    #[test]
    fn test_the_same_keys_in_another_column_order_are_the_same_partitioning() {
        // `ON ts = ts, host = host` over tables whose columns are ordered the other way around: each
        // side repartitions by its own indices, so the two partitionings are not comparable.
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::Int32, false),
            Field::new("host", DataType::Int32, false),
        ]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("host", DataType::Int32, false),
            Field::new("ts", DataType::Int32, false),
        ]));
        let on = [(0, 1), (1, 0)];
        // `ts` and `host` in that order are indices `0, 1` on the left and `1, 0` on the right.
        let current = partitioned_join(
            repartitioned(stage(&left_schema), &[0, 1], 2),
            repartitioned(stage(&right_schema), &[1, 0], 2),
            &on,
        );
        // An unchanged reset rebuilds exactly this, and must stay accepted.
        let reset = partitioned_join(
            repartitioned(stage(&left_schema), &[0, 1], 2),
            repartitioned(stage(&right_schema), &[1, 0], 2),
            &on,
        );
        assert!(same_join_repartitioning(&reset, &current));

        // The right side repartitioned by the other column order no longer matches its own template.
        let swapped = partitioned_join(
            repartitioned(stage(&left_schema), &[0, 1], 2),
            repartitioned(stage(&right_schema), &[0, 1], 2),
            &on,
        );
        assert!(!same_join_repartitioning(&swapped, &current));

        // A different count on both sides.
        let divided = partitioned_join(
            repartitioned(stage(&left_schema), &[0, 1], 4),
            repartitioned(stage(&right_schema), &[1, 0], 4),
            &on,
        );
        assert!(!same_join_repartitioning(&divided, &current));
    }

    #[test]
    fn test_nodes_are_aligned_from_the_plan_that_runs_not_from_the_rebuild() {
        let schema = stage_schema();
        let template = partitioned_join(
            repartitioned(stage(&schema), &[0], 2),
            repartitioned(stage(&schema), &[0], 2),
            &[(0, 0)],
        );
        // A bucket rebuilds the join and its two repartitions, so the nodes it built are new ones: only
        // the pair aligned from the plan points at what runs.
        let rebuilt = partitioned_join(
            repartitioned(stage(&schema), &[0], 2),
            repartitioned(stage(&schema), &[0], 2),
            &[(0, 0)],
        );
        let nodes = align_nodes(&template, &rebuilt).unwrap();

        // The join and both of its repartitions, then the two stages under them.
        assert_eq!(nodes.len(), 5);
        assert!(!Arc::ptr_eq(&template, &rebuilt));
        assert!(nodes.iter().any(|(template_node, node)| {
            template_node.is::<HashJoinExec>() && Arc::ptr_eq(node, &rebuilt)
        }));
        // Each repartition under the join is paired too, so its figures have a place to go.
        let rebuilt_join = rebuilt.downcast_ref::<HashJoinExec>().expect("a join");
        for child in rebuilt_join.children() {
            assert!(nodes.iter().any(|(_, node)| Arc::ptr_eq(node, child)));
        }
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
}
