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

//! Native scan partition rewrite for a validated aggregate candidate.
//!
//! [`try_native_wrap`] runs after the caller has accepted the candidate shape
//! and scan. It removes the hash and round-robin repartitions, keeps the
//! residual filters, remaps the original `SeqScan` partitions by time with one
//! visible unary node, and lets DataFusion's `CombinePartialFinalAggregate`
//! fold `Partial -> FinalPartitioned` into `SinglePartitioned`. It never
//! prepares or mutates the shared scanner; the caller wraps the result in a
//! throttle, substitutes it into the plan, and owns the final schema and
//! `SanityCheckPlan` checks.

use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef, TimeUnit as ArrowTimeUnit};
use arrow_schema::SortOptions;
use datafusion::config::ConfigOptions;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::Column as PhysicalColumn;
use datafusion::physical_expr::{
    Distribution, EquivalenceProperties, LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr,
    RangePartitioning, SplitPoint,
};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::combine_partial_final_agg::CombinePartialFinalAggregate;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream,
};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{Result as DfResult, ScalarValue, internal_err};
use store_api::region_engine::PartitionRange;
use table::table::scan::RegionScanExec;

use super::{PartitionTimeEnvelope, scan_request_eligible};

macro_rules! reject {
    ($step:expr) => {
        return super::reject_none($step, line!())
    };
}

/// Exposes the original scan's partitions in time order as a `Range(ts)`
/// partitioning while keeping the real scan as its visible child.
struct RangePartitionRemapExec {
    input: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    /// Projected column whose time-index semantics justify the range boundaries.
    ts_index: usize,
    /// Sorted output partition index -> original input partition index.
    partition_map: Vec<usize>,
    /// Original uncollapsed ranges, used to revalidate a replaced child.
    partitions: Vec<Vec<PartitionRange>>,
    properties: Arc<PlanProperties>,
}

impl RangePartitionRemapExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
        ts_index: usize,
        partition_map: Vec<usize>,
        partitions: Vec<Vec<PartitionRange>>,
        partitioning: Partitioning,
    ) -> Self {
        let properties = Self::properties_for(&input, schema.clone(), partitioning);
        Self {
            input,
            schema,
            ts_index,
            partition_map,
            partitions,
            properties,
        }
    }

    fn properties_for(
        input: &Arc<dyn ExecutionPlan>,
        schema: SchemaRef,
        partitioning: Partitioning,
    ) -> Arc<PlanProperties> {
        let input_properties = input.properties();
        // Deliberately no ordering in EquivalenceProperties: only the real
        // Range partitioning is declared, never a stream ordering.
        Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new(schema),
                partitioning,
                input.pipeline_behavior(),
                input.boundedness(),
            )
            .with_scheduling_type(input_properties.scheduling_type)
            .with_evaluation_type(input_properties.evaluation_type),
        )
    }
}

impl fmt::Debug for RangePartitionRemapExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(self.name())
            .field("partition_map", &self.partition_map)
            .finish()
    }
}

impl DisplayAs for RangePartitionRemapExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{}: partitions={}, map=[{}]",
            self.name(),
            self.partition_map.len(),
            self.partition_map
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

impl ExecutionPlan for RangePartitionRemapExec {
    fn name(&self) -> &str {
        "RangePartitionRemapExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[allow(deprecated)]
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!(
                "{} expects one scan child, got {}",
                self.name(),
                children.len()
            );
        }
        let new_scan = Arc::clone(&children[0]);
        let Some(scan) = new_scan.downcast_ref::<RegionScanExec>() else {
            return internal_err!("{} child is not a region scan", self.name());
        };
        // Equal Arrow schemas alone do not imply the same storage time index.
        if new_scan.schema() != self.schema
            || scan.time_index() != self.schema.field(self.ts_index).name().as_str()
            || new_scan.output_partitioning().partition_count() != self.partition_map.len()
            || new_scan.output_ordering().is_some()
            || scan.scanner_type() != "SeqScan"
            || !scan_request_eligible(scan)
            || scan.get_uncollapsed_partition_ranges() != self.partitions
        {
            return internal_err!("{} scan child changed", self.name());
        }
        let properties = Self::properties_for(
            &new_scan,
            self.schema.clone(),
            self.properties.output_partitioning().clone(),
        );
        Ok(Arc::new(Self {
            input: new_scan,
            schema: self.schema.clone(),
            ts_index: self.ts_index,
            partition_map: self.partition_map.clone(),
            partitions: self.partitions.clone(),
            properties,
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let Some(&source_partition) = self.partition_map.get(partition) else {
            return internal_err!("{} invalid partition {partition}", self.name());
        };
        if source_partition >= self.input.output_partitioning().partition_count() {
            return internal_err!(
                "{} source partition {source_partition} out of bounds",
                self.name()
            );
        }
        self.input.execute(source_partition, context)
    }
}

/// Native rewrite of an aggregate candidate accepted by the caller's guards.
///
/// Returns the combined `SinglePartitioned` aggregate or `None` when any
/// native precondition cannot be verified conservatively. The caller wraps it
/// in a throttle, substitutes it into the plan, and runs the final schema and
/// `SanityCheckPlan` checks; this function never prepares the scanner.
pub(super) fn try_native_wrap(
    candidate: &Arc<dyn ExecutionPlan>,
    partial_plan: &Arc<dyn ExecutionPlan>,
    scan_leaf: &Arc<dyn ExecutionPlan>,
    ts_index: usize,
    partitions: Vec<Vec<PartitionRange>>,
    envelopes: &[PartitionTimeEnvelope],
    config: &ConfigOptions,
) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    if envelopes.len() < 2 {
        reject!("native_partition_count");
    }
    let Some(partial_agg) = partial_plan.downcast_ref::<AggregateExec>() else {
        reject!("native_partial_not_aggregate");
    };
    let scan_schema = scan_leaf.schema();
    let Some(field) = scan_schema.fields().get(ts_index) else {
        reject!("native_ts_index");
    };
    if field.is_nullable() {
        reject!("native_ts_type");
    }
    let DataType::Timestamp(unit, _) = field.data_type() else {
        reject!("native_ts_type");
    };
    if envelopes
        .iter()
        .any(|envelope| ArrowTimeUnit::from(envelope.lo.unit()) != *unit)
    {
        reject!("native_ts_unit");
    }
    let key_expr: Arc<dyn PhysicalExpr> =
        Arc::new(PhysicalColumn::new(field.name().as_str(), ts_index));
    let Some(ordering) = LexOrdering::new(vec![PhysicalSortExpr::new(
        key_expr,
        SortOptions {
            descending: false,
            nulls_first: true,
        },
    )]) else {
        reject!("native_ordering");
    };
    // Split points use each subsequent sorted partition's lower bound, with
    // the timestamp type including its timezone.
    let mut split_points = Vec::with_capacity(envelopes.len() - 1);
    for envelope in envelopes.iter().skip(1) {
        let Some(scalar) = timestamp_split_point(envelope.lo.value(), field.data_type()) else {
            reject!("native_split_point");
        };
        split_points.push(SplitPoint::new(vec![scalar]));
    }
    let Ok(range_partitioning) = RangePartitioning::try_new(ordering, split_points) else {
        reject!("native_range_partitioning");
    };
    if range_partitioning.partition_count() != envelopes.len() {
        reject!("native_range_count");
    }

    let partition_map: Vec<usize> = envelopes
        .iter()
        .map(|envelope| envelope.scan_partition)
        .collect();
    let remap: Arc<dyn ExecutionPlan> = Arc::new(RangePartitionRemapExec::new(
        Arc::clone(scan_leaf),
        scan_schema.clone(),
        ts_index,
        partition_map,
        partitions,
        Partitioning::Range(range_partitioning),
    ));

    let Some(new_input) = rebuild_partial_input(partial_agg.input(), scan_leaf, &remap) else {
        reject!("native_input_chain");
    };
    if new_input.output_partitioning().partition_count() != envelopes.len() {
        reject!("native_input_partitions");
    }
    // Range(ts) satisfies KeyPartitioned(group keys) only when the timestamp is
    // one of the grouping keys (exact or subset); never rely on the final
    // sanity check to discover a wrong claim.
    let key_distribution = Distribution::KeyPartitioned(partial_agg.group_expr().input_exprs());
    if !new_input
        .output_partitioning()
        .satisfaction(&key_distribution, new_input.equivalence_properties(), true)
        .is_satisfied()
    {
        reject!("native_range_key_subset");
    }

    let Ok(new_partial) = Arc::clone(partial_plan).replace_children(
        vec![new_input],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    ) else {
        reject!("native_new_partial");
    };
    if !new_partial
        .downcast_ref::<AggregateExec>()
        .is_some_and(|agg| *agg.mode() == AggregateMode::Partial)
    {
        reject!("native_partial_shape");
    }
    let Ok(new_final) = Arc::clone(candidate).replace_children(
        vec![new_partial],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    ) else {
        reject!("native_new_final");
    };
    let Ok(combined) = CombinePartialFinalAggregate::new().optimize(new_final, config) else {
        reject!("native_combine");
    };
    if !combined
        .downcast_ref::<AggregateExec>()
        .is_some_and(|agg| *agg.mode() == AggregateMode::SinglePartitioned)
    {
        reject!("native_not_single_partitioned");
    }
    if combined.output_partitioning().partition_count() != envelopes.len() {
        reject!("native_combined_partitions");
    }
    Ok(Some(combined))
}

/// Rebuilds the partial aggregate input, dropping only round-robin
/// repartitions and keeping every residual filter.
fn rebuild_partial_input(
    plan: &Arc<dyn ExecutionPlan>,
    scan: &Arc<dyn ExecutionPlan>,
    remap: &Arc<dyn ExecutionPlan>,
) -> Option<Arc<dyn ExecutionPlan>> {
    if plan.is::<RegionScanExec>() {
        return Arc::ptr_eq(plan, scan).then(|| Arc::clone(remap));
    }
    if let Some(repartition) = plan.downcast_ref::<RepartitionExec>() {
        if matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_))
            && !repartition.preserve_order()
        {
            return rebuild_partial_input(repartition.input(), scan, remap);
        }
        return None;
    }
    let filter = plan.downcast_ref::<FilterExec>()?;
    if filter.fetch().is_some() || filter.projection().is_some() {
        return None;
    }
    let input = rebuild_partial_input(filter.input(), scan, remap)?;
    Arc::clone(plan)
        .replace_children(
            vec![input],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
        .ok()
}

/// Builds a split-point scalar with the timestamp column's exact unit and
/// timezone so the Range partitioning key matches the column type.
fn timestamp_split_point(value: i64, data_type: &DataType) -> Option<ScalarValue> {
    let DataType::Timestamp(unit, tz) = data_type else {
        return None;
    };
    let scalar = match unit {
        ArrowTimeUnit::Second => ScalarValue::TimestampSecond(Some(value), tz.clone()),
        ArrowTimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(value), tz.clone()),
        ArrowTimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(value), tz.clone()),
        ArrowTimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(value), tz.clone()),
    };
    let scalar_type = scalar.data_type();
    (&scalar_type == data_type).then_some(scalar)
}
